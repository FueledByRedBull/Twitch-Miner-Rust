mod metadata;
mod watch;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant as StdInstant;

use anyhow::Result;
use tm_domain::{ChannelScore, OffsetDateTime, Streamer};
use tm_observability::Event as DiscordEvent;
use tm_twitch::TwitchClient;

use crate::channel_yield::YieldTiers;
use crate::observability::AppObservability;
use crate::status::HealthTracker;
use crate::utilities::{run_until_stopped, sleep_or_stop, time_now};
use crate::watching::{minute_watcher_resume_gap, SpadeCacheEntry, StreakCandidate, WatchRotation};
use crate::MINUTE_WATCHER_REQUEST_TIMEOUT;

#[cfg(test)]
pub(crate) use metadata::{due_metadata_refreshes, refresh_watch_selection_metadata};
use metadata::{
    reap_metadata_refresh, refresh_watch_selection_metadata_inner, stop_metadata_refresh,
    MetadataRefreshHandle,
};
pub(crate) use watch::send_minute_watched_for_streamer;
#[cfg(test)]
pub(crate) use watch::{
    apply_live_stream_update, build_minute_watched_event, handle_minute_watched_info_error,
    resolve_spade_url, send_minute_watched_with_spade_cache, watch_metadata_defect,
};

// Comfortably above the 120-second batched refresh cadence, so this only fires
// when the refresh itself has stalled.
const MAX_WATCH_METADATA_AGE_SECONDS: i64 = 5 * 60;
const WATCH_REQUEST_FAILURE_THRESHOLD: u8 = 3;
// Shared connection failures can exclude every channel; allow retries after a minute
// instead of leaving all watch slots idle for an entire rotation window.
const WATCH_CHANNEL_BACKOFF_SECONDS: u64 = 60;
// Two rotation windows give Twitch time to deliver a point event while still
// allowing the watcher to move on from a channel that is visibly stuck.
const WATCHDOG_STALL_SECONDS: u64 = 2 * 15 * 60;
const WATCHDOG_CONTEXT_FRESH_SECONDS: i64 = 15 * 60;

struct MinuteWatcherContext {
    runtime: tm_runtime::RuntimeHandle,
    twitch: Arc<TwitchClient>,
    user_id: String,
    observability: AppObservability,
    health: HealthTracker,
    claim_coordinator: crate::drops::DropClaimCoordinator,
    reward_targets: Option<crate::rewards::SharedRewardTargets>,
    spade_urls: tokio::sync::Mutex<HashMap<String, SpadeCacheEntry>>,
}

struct MinuteWatcherState {
    watch_rotation: WatchRotation,
    selected_channel_ids: HashSet<String>,
    dispatch_order: Vec<String>,
    last_loop_at: tm_runtime::RuntimeTime,
    metadata_refresh: Option<MetadataRefreshHandle>,
    watch_failures: HashMap<String, WatchFailureState>,
    watchdog: WatchdogState,
    yield_tiers: YieldTiers,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct WatchFailureState {
    consecutive_requests: u8,
    backoff_until: Option<tm_runtime::RuntimeTime>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatchAttemptOutcome {
    Success,
    RequestFailure,
    Timeout,
}

#[derive(Debug, Default)]
struct WatchdogState {
    records: HashMap<String, WatchdogRecord>,
    selected_visits: HashMap<String, (String, OffsetDateTime)>,
    last_first_credit_alert: Option<StdInstant>,
}

#[derive(Debug)]
struct WatchdogRecord {
    broadcast_id: String,
    last_points_at: Option<OffsetDateTime>,
    stalled_since: Option<StdInstant>,
    awaiting_since: Option<StdInstant>,
    recovery_attempted: bool,
}

impl WatchdogState {
    fn select_visits(
        &mut self,
        streamers: &[Streamer],
        selected: &HashSet<String>,
        now: OffsetDateTime,
    ) {
        // Measurement interruptions reset timers, not the current selection's
        // identity. Only selection or broadcast changes start a new visit.
        self.selected_visits.retain(|id, _| selected.contains(id));
        self.records.retain(|id, _| selected.contains(id));
        for streamer in streamers
            .iter()
            .filter(|s| selected.contains(&s.channel_id))
        {
            let broadcast = streamer.stream.as_ref().map(|s| s.broadcast_id.as_str());
            let Some(broadcast) = broadcast.filter(|id| !id.trim().is_empty()) else {
                self.selected_visits.remove(&streamer.channel_id);
                self.records.remove(&streamer.channel_id);
                continue;
            };
            if self
                .selected_visits
                .get(&streamer.channel_id)
                .is_none_or(|(id, _)| id != broadcast)
            {
                self.selected_visits
                    .insert(streamer.channel_id.clone(), (broadcast.to_owned(), now));
                self.records.remove(&streamer.channel_id);
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn stalled_logins(
        &mut self,
        streamers: &[Streamer],
        selected_channel_ids: &HashSet<String>,
        watch_failures: &HashMap<String, WatchFailureState>,
        now: OffsetDateTime,
        measurement_available: bool,
        monotonic_now: StdInstant,
    ) -> Vec<(String, String)> {
        if !measurement_available {
            self.records.clear();
            return Vec::new();
        }
        let measurable_channel_ids = streamers
            .iter()
            .filter(|streamer| {
                selected_channel_ids.contains(&streamer.channel_id)
                    && streamer.is_online
                    && streamer.can_earn_channel_points()
                    && streamer
                        .stream
                        .as_ref()
                        .and_then(|stream| stream.last_update)
                        .is_some_and(|last_update| {
                            let age = (now - last_update).whole_seconds();
                            (0..=MAX_WATCH_METADATA_AGE_SECONDS).contains(&age)
                        })
                    && !watch_failures
                        .get(&streamer.username)
                        .is_some_and(|failure| {
                            failure.consecutive_requests > 0 || failure.backoff_until.is_some()
                        })
            })
            .map(|streamer| streamer.channel_id.as_str())
            .collect::<HashSet<_>>();
        self.records
            .retain(|channel_id, _| measurable_channel_ids.contains(channel_id.as_str()));

        let mut stalled = Vec::new();
        for streamer in streamers.iter().filter(|streamer| {
            selected_channel_ids.contains(&streamer.channel_id)
                && streamer.is_online
                && streamer.can_earn_channel_points()
        }) {
            let Some(stream) = streamer
                .stream
                .as_ref()
                .filter(|stream| !stream.broadcast_id.trim().is_empty())
            else {
                self.records.remove(&streamer.channel_id);
                continue;
            };
            let Some(stream_up_at) = stream.stream_up_at else {
                self.records.remove(&streamer.channel_id);
                continue;
            };
            let metadata_age = stream
                .last_update
                .map_or(i64::MAX, |last_update| (now - last_update).whole_seconds());
            if !(0..=MAX_WATCH_METADATA_AGE_SECONDS).contains(&metadata_age)
                || watch_failures
                    .get(&streamer.username)
                    .is_some_and(|failure| {
                        failure.consecutive_requests > 0 || failure.backoff_until.is_some()
                    })
            {
                self.records.remove(&streamer.channel_id);
                continue;
            }
            let points_at = streamer
                .last_server_confirmed_points_at
                .filter(|points_at| {
                    *points_at >= stream_up_at
                        && *points_at <= now
                        && self.selected_visits.get(&streamer.channel_id).is_some_and(
                            |(id, started)| id == &stream.broadcast_id && *points_at >= *started,
                        )
                });
            let context_at = streamer.last_context_observed_at.filter(|observed_at| {
                let age = (now - *observed_at).whole_seconds();
                (0..=WATCHDOG_CONTEXT_FRESH_SECONDS).contains(&age)
            });
            let record = self
                .records
                .entry(streamer.channel_id.clone())
                .or_insert_with(|| WatchdogRecord {
                    broadcast_id: stream.broadcast_id.clone(),
                    last_points_at: None,
                    stalled_since: None,
                    awaiting_since: None,
                    recovery_attempted: false,
                });

            if record.broadcast_id != stream.broadcast_id {
                record.broadcast_id.clone_from(&stream.broadcast_id);
                record.last_points_at = None;
                record.stalled_since = None;
                record.awaiting_since = None;
                record.recovery_attempted = false;
            }

            // A confirmed point event proves progress for this visit. A
            // context observation only proves that measurement is alive; it
            // must not reset a no-progress timer by itself.
            // Channels with no confirmed point event for the current visit
            // await first credit. The available drop payload has no per-channel
            // progress identity that could safely establish that baseline.
            if context_at.is_none() {
                record.awaiting_since = None;
                record.last_points_at = points_at;
                record.stalled_since = None;
                record.recovery_attempted = false;
                continue;
            }
            if points_at.is_none() {
                record.awaiting_since.get_or_insert(monotonic_now);
                record.last_points_at = None;
                record.stalled_since = None;
                record.recovery_attempted = false;
                continue;
            }
            record.awaiting_since = None;
            if record.last_points_at != points_at {
                record.last_points_at = points_at;
                record.stalled_since = Some(monotonic_now);
                record.recovery_attempted = false;
            } else if record.stalled_since.is_none() {
                record.stalled_since = Some(monotonic_now);
            }
            if !record.recovery_attempted
                && record.stalled_since.is_some_and(|started| {
                    monotonic_now
                        .checked_duration_since(started)
                        .is_some_and(|elapsed| {
                            elapsed >= std::time::Duration::from_secs(WATCHDOG_STALL_SECONDS)
                        })
                })
            {
                stalled.push((streamer.username.clone(), streamer.channel_id.clone()));
            }
        }
        stalled
    }

    fn progress(
        &self,
        channel_id: &str,
        broadcast_id: &str,
        now: StdInstant,
    ) -> (crate::status::WatchProgress, Option<u64>) {
        use crate::status::WatchProgress;
        let Some(record) = self
            .records
            .get(channel_id)
            .filter(|record| record.broadcast_id == broadcast_id)
        else {
            return (WatchProgress::MeasurementUnavailable, None);
        };
        let (since, waiting) = if let Some(since) = record.awaiting_since {
            (since, true)
        } else if let Some(since) = record.stalled_since {
            (since, false)
        } else {
            return (WatchProgress::MeasurementUnavailable, None);
        };
        let age = now.saturating_duration_since(since).as_secs();
        let progress = match (waiting, age >= WATCHDOG_STALL_SECONDS) {
            (true, false) => WatchProgress::AwaitingFirstCredit,
            (true, true) => WatchProgress::FirstCreditOverdue,
            (false, false) => WatchProgress::Earning,
            (false, true) => WatchProgress::Stalled,
        };
        (progress, Some(age))
    }

    fn mark_recovery_attempted(&mut self, channel_id: &str) {
        if let Some(record) = self.records.get_mut(channel_id) {
            record.recovery_attempted = true;
        }
    }

    fn first_credit_alert(&mut self, overdue: &[String], now: StdInstant) -> Option<String> {
        if overdue.is_empty()
            || self.last_first_credit_alert.is_some_and(|last| {
                now.saturating_duration_since(last).as_secs() < WATCHDOG_STALL_SECONDS
            })
        {
            return None;
        }
        self.last_first_credit_alert = Some(now);
        Some(format!(
            "No first channel-point credit observed for {}; check watch status and stream eligibility",
            overdue.join(", ")
        ))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WatchAction {
    Continue,
    Stop,
}

// Each argument is a separate handle owned elsewhere; a parameter struct would only rename them.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_minute_watcher_loop(
    stop: tokio::sync::watch::Receiver<bool>,
    runtime: tm_runtime::RuntimeHandle,
    twitch: Arc<TwitchClient>,
    user_id: String,
    observability: AppObservability,
    health: HealthTracker,
    claim_coordinator: crate::drops::DropClaimCoordinator,
    reward_targets: Option<crate::rewards::SharedRewardTargets>,
    work_dir: std::path::PathBuf,
) -> tokio::task::JoinHandle<()> {
    let context = MinuteWatcherContext {
        runtime,
        twitch,
        user_id,
        observability,
        health,
        claim_coordinator,
        reward_targets,
        spade_urls: tokio::sync::Mutex::new(HashMap::new()),
    };
    tokio::spawn(run_minute_watcher_loop(stop, context, work_dir))
}

async fn run_minute_watcher_loop(
    mut stop: tokio::sync::watch::Receiver<bool>,
    context: MinuteWatcherContext,
    work_dir: std::path::PathBuf,
) {
    let mut state = MinuteWatcherState {
        watch_rotation: WatchRotation::default(),
        selected_channel_ids: HashSet::new(),
        dispatch_order: Vec::new(),
        last_loop_at: time_now(),
        metadata_refresh: None,
        watch_failures: HashMap::new(),
        watchdog: WatchdogState::default(),
        yield_tiers: YieldTiers::new(work_dir),
    };
    while !*stop.borrow() {
        if run_minute_watcher_pass(&mut stop, &context, &mut state).await == WatchAction::Stop {
            break;
        }
    }
    stop_metadata_refresh(&mut state).await;
}

async fn run_minute_watcher_pass(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    context: &MinuteWatcherContext,
    state: &mut MinuteWatcherState,
) -> WatchAction {
    let now = time_now();
    context.health.activity("minute");
    let loop_gap = minute_watcher_resume_gap(state.last_loop_at, now);
    state.last_loop_at = now;
    let Some(watch_logins) = select_watch_logins(context, state, now).await else {
        return WatchAction::Stop;
    };
    let watch_logins = order_watch_requests(watch_logins, &mut state.dispatch_order);
    if watch_logins.is_empty() {
        context.health.success("minute");
        context.health.success("minute-watch");
        return if sleep_or_stop(stop, std::time::Duration::from_secs(20)).await {
            WatchAction::Stop
        } else {
            WatchAction::Continue
        };
    }
    if let Some(loop_gap) = loop_gap {
        context.spade_urls.lock().await.clear();
        let message = context
            .observability
            .minute_watcher_resume_message(loop_gap, watch_logins.len());
        tracing::warn!("{message}");
    }
    let interval = tm_domain::watch_interval(watch_logins.len());
    for (slot, login) in watch_logins {
        if *stop.borrow() {
            return WatchAction::Stop;
        }
        let (action, outcome) = watch_streamer_login(stop, context, &login, slot, interval).await;
        if let Some(outcome) = outcome {
            record_watch_attempt(&mut state.watch_failures, &login, outcome, time_now());
        }
        if action == WatchAction::Stop {
            return WatchAction::Stop;
        }
    }
    WatchAction::Continue
}

fn order_watch_requests(
    mut requests: Vec<(usize, String)>,
    previous: &mut Vec<String>,
) -> Vec<(usize, String)> {
    // Keep logical health slots while moving new channels ahead of retained
    // ones. Preserve that order next pass to avoid a second pacing shift.
    requests.sort_by_key(|(_, login)| {
        previous
            .iter()
            .position(|previous| previous == login)
            .map_or(0, |index| index + 1)
    });
    *previous = requests.iter().map(|(_, login)| login.clone()).collect();
    requests
}

fn is_manual_pin_eligible(
    streamer: &Streamer,
    game_exclusions: &[String],
    now: OffsetDateTime,
) -> bool {
    let earns_points = streamer.can_earn_channel_points() && !streamer.points_limit_reached();
    if !streamer.is_online || (!earns_points && !streamer.can_watch_drop_campaign()) {
        return false;
    }
    if streamer.discovered && !tm_domain::should_prioritize_streak(streamer, now) {
        return false;
    }
    if streamer
        .watch_suspended_until
        .is_some_and(|until| until > now)
    {
        return false;
    }
    if let Some(stream) = streamer.stream.as_ref() {
        let game = stream.game_name();
        if !game.is_empty()
            && game_exclusions
                .iter()
                .any(|excluded| excluded.eq_ignore_ascii_case(&game))
        {
            return false;
        }
    }
    true
}

#[allow(clippy::too_many_lines)]
async fn select_watch_logins(
    context: &MinuteWatcherContext,
    state: &mut MinuteWatcherState,
    now: tm_runtime::RuntimeTime,
) -> Option<Vec<(usize, String)>> {
    reap_metadata_refresh(context, state).await;
    let snapshot = snapshot_or_log(&context.runtime, "minute watcher snapshot failed").await?;
    if state.metadata_refresh.is_none() {
        let runtime = context.runtime.clone();
        let twitch = Arc::clone(&context.twitch);
        let streamers = snapshot.streamers.clone();
        let observability = context.observability.clone();
        let health = context.health.clone();
        let claim_coordinator = context.claim_coordinator.clone();
        state.metadata_refresh = Some(MetadataRefreshHandle::new(tokio::spawn(async move {
            refresh_watch_selection_metadata_inner(
                &runtime,
                &twitch,
                &streamers,
                &observability,
                now,
                Some(health),
                claim_coordinator,
            )
            .await
        })));
        context.health.activity("minute-metadata");
    }
    let mut target_logins = snapshot.watch_target_logins(now);
    if snapshot.manual_slot_pins.iter().any(Option::is_some) {
        // Explicit manual pins still take effect even when
        // `watch_one_stream_when_drops_active` truncates automatic targets to
        // a single Drop channel, provided the pinned channel is eligible.
        for pin_login in snapshot.manual_slot_pins.iter().flatten() {
            if target_logins.iter().any(|login| login == pin_login) {
                continue;
            }
            if snapshot
                .streamers
                .iter()
                .find(|streamer| &streamer.username == pin_login)
                .is_some_and(|streamer| {
                    is_manual_pin_eligible(streamer, &snapshot.game_exclusions, now)
                })
            {
                target_logins.push(pin_login.clone());
            }
        }
    }
    let eligible = available_watch_logins(target_logins, &mut state.watch_failures, now);
    let streak_candidates = promotable_streaks(&snapshot.streamers, &eligible, now);
    if let Some((login, channel_id)) = state
        .watchdog
        .stalled_logins(
            &snapshot.streamers,
            &state.selected_channel_ids,
            &state.watch_failures,
            now,
            context.health.pubsub_ready(),
            StdInstant::now(),
        )
        .into_iter()
        .next()
    {
        if state.watch_rotation.defer_stalled(&login) {
            state.watchdog.mark_recovery_attempted(&channel_id);
            tracing::warn!(
                task = "minute-watch",
                error_class = "progress-stalled",
                streamer = %login,
                recovery = "rotate-spare",
                "confirmed point progress stalled; rotating the watch slot"
            );
        }
    }
    let credit_times = snapshot
        .streamers
        .iter()
        .filter_map(|streamer| {
            let record = state.watchdog.records.get(&streamer.channel_id)?;
            (record.stalled_since.is_some() && !record.recovery_attempted)
                .then_some(record.last_points_at)
                .flatten()
                .map(|last| (streamer.username.clone(), last))
        })
        .collect();
    state.yield_tiers.refresh(StdInstant::now()).await;
    let campaign_logins = snapshot.campaign_watch_logins(now);
    let reward_logins = context
        .reward_targets
        .as_ref()
        .map(|shared| {
            let targets = shared.snapshot();
            tm_domain::reward_watch_logins(
                &snapshot.streamers,
                &targets,
                &snapshot.game_exclusions,
                now,
            )
        })
        .unwrap_or_default();
    let pinned_drop_covers_reward = campaign_logins
        .iter()
        .find(|login| eligible.iter().any(|candidate| candidate == *login))
        .is_some_and(|login| reward_logins.contains(login));
    let scores = eligible
        .iter()
        .filter_map(|login| {
            let streamer = snapshot
                .streamers
                .iter()
                .find(|streamer| &streamer.username == login)?;
            let tier = state.yield_tiers.tier(&streamer.channel_id);
            let boost_reward = !pinned_drop_covers_reward && reward_logins.contains(login);
            Some((
                login.clone(),
                ChannelScore::of(streamer, tier, now).with_reward_quest(boost_reward),
            ))
        })
        .collect::<HashMap<_, _>>();
    let selected = state.watch_rotation.select_with_manual_pins(
        &eligible,
        &campaign_logins,
        &reward_logins,
        &streak_candidates,
        &credit_times,
        &scores,
        &snapshot.manual_slot_pins,
        now,
    );
    let watch_slots = state.watch_rotation.slot_assignments(&selected);
    let selected_channel_ids = watch_slots
        .iter()
        .filter_map(|(_, login)| {
            snapshot
                .streamers
                .iter()
                .find(|streamer| &streamer.username == login)
        })
        .map(|streamer| streamer.channel_id.clone())
        .collect::<HashSet<_>>();
    state
        .watchdog
        .select_visits(&snapshot.streamers, &selected_channel_ids, now);
    context.health.set_watch_selection(
        &watch_slots
            .iter()
            .filter_map(|(slot, login)| {
                let (channel_index, streamer) = snapshot
                    .streamers
                    .iter()
                    .enumerate()
                    .find(|(_, streamer)| &streamer.username == login)?;
                let broadcast_id = streamer
                    .stream
                    .as_ref()
                    .map_or("", |stream| stream.broadcast_id.as_str());
                Some((
                    *slot,
                    channel_index,
                    streamer.channel_id.as_str(),
                    broadcast_id,
                    state.watch_rotation.selection_reason(login),
                ))
            })
            .collect::<Vec<_>>(),
    );
    let mut overdue = Vec::new();
    for (slot, login) in &watch_slots {
        if let Some(streamer) = snapshot
            .streamers
            .iter()
            .find(|streamer| &streamer.username == login)
        {
            context.health.watch_slot_measurement(
                *slot,
                streamer
                    .last_server_confirmed_points_at
                    .filter(|points_at| {
                        streamer
                            .stream
                            .as_ref()
                            .and_then(|stream| stream.stream_up_at)
                            .is_some_and(|start| *points_at >= start)
                    }),
                streamer.last_context_observed_at,
            );
            let (progress, age) = state.watchdog.progress(
                &streamer.channel_id,
                streamer
                    .stream
                    .as_ref()
                    .map_or("", |stream| stream.broadcast_id.as_str()),
                StdInstant::now(),
            );
            context.health.watch_slot_progress(*slot, progress, age);
            if progress == crate::status::WatchProgress::FirstCreditOverdue {
                overdue.push(format!(
                    "{} ({} minutes)",
                    context.observability.streamer_name(streamer),
                    age.unwrap_or_default() / 60,
                ));
            }
        }
    }
    if let Some(message) = state
        .watchdog
        .first_credit_alert(&overdue, StdInstant::now())
    {
        tracing::warn!(
            task = "minute-watch",
            error_class = "first-credit-overdue",
            "{message}"
        );
        context
            .observability
            .spawn_event(DiscordEvent::WatchStatus, message);
    }
    for released in watch_progress_resets(
        released_watch_channel_ids(&state.selected_channel_ids, &selected_channel_ids),
        &snapshot.streamers,
    ) {
        if let Err(error) = context.runtime.reset_watch_progress(released).await {
            tracing::warn!(%error, "watch slot release could not reset streak progress");
            return None;
        }
    }
    state.selected_channel_ids = selected_channel_ids;
    Some(watch_slots)
}

/// The eligible channels streak promotion may move to the front of the queue.
/// A discovered channel only ever takes a plain turn, so it is not one of them.
fn promotable_streaks(
    streamers: &[Streamer],
    eligible: &[String],
    now: OffsetDateTime,
) -> Vec<StreakCandidate> {
    eligible
        .iter()
        .filter_map(|login| {
            let streamer = streamers
                .iter()
                .find(|streamer| &streamer.username == login)?;
            let stream = streamer.stream.as_ref()?;
            (!streamer.discovered
                && tm_domain::should_prioritize_streak(streamer, now)
                && !stream.broadcast_id.trim().is_empty())
            .then(|| StreakCandidate {
                login: login.clone(),
                broadcast_id: stream.broadcast_id.clone(),
            })
        })
        .collect()
}

pub(crate) fn released_watch_channel_ids(
    previous: &HashSet<String>,
    selected: &HashSet<String>,
) -> Vec<String> {
    previous.difference(selected).cloned().collect()
}

/// The released channels whose watch progress starts over. A discovered channel
/// keeps its progress until the next broadcast: a reset would reopen its streak
/// budget, so it could keep taking slots from configured channels.
pub(crate) fn watch_progress_resets(released: Vec<String>, streamers: &[Streamer]) -> Vec<String> {
    released
        .into_iter()
        .filter(|channel_id| {
            !streamers
                .iter()
                .any(|streamer| streamer.discovered && &streamer.channel_id == channel_id)
        })
        .collect()
}

async fn snapshot_or_log(
    runtime: &tm_runtime::RuntimeHandle,
    message: &'static str,
) -> Option<tm_runtime::RuntimeState> {
    match runtime.state_snapshot().await {
        Ok(snapshot) => Some(snapshot),
        Err(error) => {
            tracing::warn!(%error, "{message}");
            None
        }
    }
}

async fn watch_streamer_login(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    context: &MinuteWatcherContext,
    login: &str,
    slot: usize,
    interval: std::time::Duration,
) -> (WatchAction, Option<WatchAttemptOutcome>) {
    let started = StdInstant::now();
    let Some(snapshot) =
        snapshot_or_log(&context.runtime, "minute watcher refresh snapshot failed").await
    else {
        context.health.watch_slot_activity(slot);
        return (WatchAction::Stop, None);
    };
    let Some(streamer) = snapshot
        .streamers
        .iter()
        .find(|streamer| streamer.username == login)
        .cloned()
    else {
        context.health.watch_slot_activity(slot);
        return (WatchAction::Continue, None);
    };
    if !streamer.is_online || streamer.channel_id.trim().is_empty() {
        context.health.watch_slot_activity(slot);
        return (WatchAction::Continue, None);
    }
    let Some(result) = run_until_stopped(
        stop,
        tokio::time::timeout(
            MINUTE_WATCHER_REQUEST_TIMEOUT,
            send_minute_watched_for_streamer(
                &context.runtime,
                &context.twitch,
                &context.spade_urls,
                &streamer,
                &context.user_id,
                &context.observability,
            ),
        ),
    )
    .await
    else {
        return (WatchAction::Stop, None);
    };
    let outcome = record_minute_watch_result(context, &streamer, slot, result);
    if matches!(outcome, WatchAttemptOutcome::Success)
        && streamer.can_watch_drop_campaign()
        && run_until_stopped(
            stop,
            crate::drops::check_drop_stall(
                &context.runtime,
                &context.twitch,
                &context.claim_coordinator,
                &context.observability,
                &streamer,
                streamer
                    .stream
                    .as_ref()
                    .map_or("", |stream| stream.broadcast_id.as_str()),
            ),
        )
        .await
        .is_none()
    {
        return (WatchAction::Stop, Some(outcome));
    }
    context
        .health
        .record_playback_ticks(context.twitch.playback_tick_counts());
    // Request work consumes the interval; an overrun starts a fresh attempt,
    // without accumulating missed ticks to replay.
    if sleep_or_stop(stop, interval.saturating_sub(started.elapsed())).await {
        (WatchAction::Stop, Some(outcome))
    } else {
        (WatchAction::Continue, Some(outcome))
    }
}

fn record_minute_watch_result(
    context: &MinuteWatcherContext,
    streamer: &Streamer,
    slot: usize,
    result: std::result::Result<Result<()>, tokio::time::error::Elapsed>,
) -> WatchAttemptOutcome {
    match result {
        Ok(Ok(())) => {
            context.health.success("minute");
            context.health.success("minute-watch");
            context.health.watch_slot_success(slot);
            WatchAttemptOutcome::Success
        }
        Ok(Err(error)) => {
            context.health.failure("minute-watch", "watch-request");
            context.health.watch_slot_failure(slot, "watch-request");
            tracing::warn!(task = "minute-watch", error_class = "watch-request", streamer = %streamer.username, error = %format!("{error:#}"), "minute watched failed");
            WatchAttemptOutcome::RequestFailure
        }
        Err(_) => {
            context.health.failure("minute-watch", "watch-timeout");
            context.health.watch_slot_failure(slot, "watch-timeout");
            tracing::warn!(
                task = "minute-watch",
                error_class = "watch-timeout",
                streamer = %streamer.username,
                timeout_seconds = MINUTE_WATCHER_REQUEST_TIMEOUT.as_secs(),
                "minute watched timed out"
            );
            WatchAttemptOutcome::Timeout
        }
    }
}

pub(crate) fn record_watch_attempt(
    failures: &mut HashMap<String, WatchFailureState>,
    login: &str,
    outcome: WatchAttemptOutcome,
    now: tm_runtime::RuntimeTime,
) {
    if outcome == WatchAttemptOutcome::Success {
        failures.remove(login);
        return;
    }
    let failure = failures.entry(login.to_string()).or_default();
    failure.consecutive_requests = failure.consecutive_requests.saturating_add(1);
    if outcome == WatchAttemptOutcome::Timeout
        || failure.consecutive_requests >= WATCH_REQUEST_FAILURE_THRESHOLD
    {
        failure.backoff_until =
            Some(now + std::time::Duration::from_secs(WATCH_CHANNEL_BACKOFF_SECONDS));
    }
}

pub(crate) fn available_watch_logins(
    eligible: Vec<String>,
    failures: &mut HashMap<String, WatchFailureState>,
    now: tm_runtime::RuntimeTime,
) -> Vec<String> {
    failures.retain(|login, failure| {
        eligible.contains(login) && failure.backoff_until.is_none_or(|until| now < until)
    });
    eligible
        .into_iter()
        .filter(|login| {
            failures
                .get(login)
                .is_none_or(|failure| failure.backoff_until.is_none())
        })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/watch_dispatch_tests.rs"]
mod watch_dispatch_tests;

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
#[path = "../../tests/unit/minute_watcher_tests.rs"]
mod tests;
