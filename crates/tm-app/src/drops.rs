use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use tm_config::{ConfigFile, DropAccountLink, DropPreferences};
use tm_domain::{DropWatchTarget, Streamer, DEFAULT_DROP_RANK};
use tm_observability::Event as DiscordEvent;
use tm_twitch::{DropCatalogCampaign, InventoryDrop, InventorySnapshot, TwitchClient};

use crate::observability::AppObservability;
use crate::rewards::{RewardCoordinator, SharedRewardTargets};
use crate::status::{anonymized_key, DropBenchStatus, DropDiagnosticsStatus, HealthTracker};

const UNKNOWN_CLAIM_RETRY_DELAY: Duration = Duration::from_secs(30 * 60);
const MAX_TRACKED_CLAIMS: usize = 256;
/// A channel that credits no Drop minutes for this long is benched.
const DROP_STALL_WINDOW: Duration = Duration::from_secs(20 * 60);
const DROP_STALL_CHECK_INTERVAL: Duration = Duration::from_secs(5 * 60);
const DROP_STALL_BENCH: Duration = Duration::from_secs(30 * 60);
/// A channel that keeps stalling, such as one whose campaign needs a subscription,
/// sits out twice as long each time, up to this long.
const DROP_STALL_MAX_BENCH: Duration = Duration::from_secs(4 * 60 * 60);

#[derive(Clone, Default)]
pub(crate) struct DropClaimCoordinator {
    state: Arc<Mutex<DropClaimState>>,
    account_link: DropAccountLink,
    preferences: Arc<Mutex<DropPreferences>>,
}

#[derive(Default)]
struct DropClaimState {
    in_flight: HashSet<String>,
    unknown: HashMap<String, Instant>,
    /// Twitch can keep listing a claimed Drop as unclaimed and complete and
    /// accept the claim again, so an accepted claim is never sent again.
    completed: HashMap<String, Instant>,
    last_reported_progress: Option<Instant>,
    announced_quarters: HashMap<String, i64>,
    watches: HashMap<String, DropChannelWatch>,
    benched: HashMap<String, Instant>,
    /// Benches a `(channel, campaign)` pair has served since it last earned a Drop minute.
    bench_strikes: HashMap<String, u32>,
    /// Highest total minutes observed per campaign in inventory, used to clear
    /// stale bench strikes whenever the campaign progresses on any channel.
    campaign_minutes: HashMap<String, i64>,
    /// Highest strike count already notified for a bench key so repeated
    /// re-benches at the same strike level do not spam notifications.
    notified_strikes: HashMap<String, u32>,
    /// Most recently chosen earnable Drop campaign ID for each channel.
    active_campaign_by_channel: HashMap<String, String>,
    /// Campaigns most recently offered per channel, used to keep unlinked
    /// campaign diagnostics stable across partial metadata refresh passes.
    offered_campaigns_by_channel: HashMap<String, Vec<String>>,
    /// Diagnostic warning keys currently active and already logged/notified so
    /// repeated metadata passes do not spam the operator.
    notified_diagnostics: HashSet<String>,
}

struct DropChannelWatch {
    progressed_at: Instant,
    checked_at: Instant,
    seen_at: Instant,
    minutes: Option<i64>,
}

struct DropClaimLease {
    state: Arc<Mutex<DropClaimState>>,
    drop_instance_id: String,
    resolved: bool,
}

impl DropClaimCoordinator {
    pub(crate) fn with_account_link_and_preferences(
        account_link: DropAccountLink,
        preferences: DropPreferences,
    ) -> Self {
        Self {
            account_link,
            preferences: Arc::new(Mutex::new(preferences)),
            ..Self::default()
        }
    }

    pub(crate) fn account_link(&self) -> DropAccountLink {
        self.account_link
    }

    pub(crate) fn preferences(&self) -> DropPreferences {
        crate::utilities::lock(&self.preferences).clone()
    }

    pub(crate) fn set_preferences(&self, preferences: DropPreferences) {
        *crate::utilities::lock(&self.preferences) = preferences;
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, DropClaimState> {
        crate::utilities::lock(&self.state)
    }

    /// Twitch pushed progress, so no Drop channel needs a stall check right now.
    pub(crate) fn record_reported_progress(&self, now: Instant) {
        self.locked().last_reported_progress = Some(now);
    }

    /// Returns the percentage to announce when progress reaches a new quarter of
    /// the Drop, so one Drop produces at most three status messages.
    pub(crate) fn progress_milestone(
        &self,
        drop_id: &str,
        current_minutes: i64,
        required_minutes: i64,
    ) -> Option<i64> {
        if required_minutes <= 0 || current_minutes >= required_minutes {
            return None;
        }
        let quarter = current_minutes.saturating_mul(4) / required_minutes;
        let mut state = self.locked();
        if state.announced_quarters.len() >= MAX_TRACKED_CLAIMS {
            state.announced_quarters.clear();
        }
        let announced = state
            .announced_quarters
            .entry(drop_id.to_string())
            .or_insert(0);
        if quarter <= *announced {
            return None;
        }
        *announced = quarter;
        Some(quarter * 25)
    }

    /// Whether a watched Drop channel should be asked about its session now.
    pub(crate) fn stall_check_due(&self, channel_id: &str, now: Instant) -> bool {
        let mut state = self.locked();
        let reported = state.last_reported_progress;
        let watch = state
            .watches
            .entry(channel_id.to_string())
            .or_insert(DropChannelWatch {
                progressed_at: now,
                checked_at: now,
                seen_at: now,
                minutes: None,
            });
        // A channel that left the watch set starts its window over on return.
        if now.duration_since(watch.seen_at) > DROP_STALL_CHECK_INTERVAL {
            watch.progressed_at = now;
            watch.checked_at = now;
            watch.minutes = None;
        }
        watch.seen_at = now;
        if reported.is_some_and(|at| now.duration_since(at) < DROP_STALL_CHECK_INTERVAL) {
            watch.progressed_at = now;
            watch.checked_at = now;
            return false;
        }
        if now.duration_since(watch.checked_at) < DROP_STALL_CHECK_INTERVAL {
            return false;
        }
        watch.checked_at = now;
        true
    }

    /// Records Twitch's answer and returns whether the channel was just benched.
    #[cfg(test)]
    pub(crate) fn observe_drop_session(
        &self,
        channel_id: &str,
        session: Option<&tm_twitch::DropSession>,
        now: Instant,
    ) -> bool {
        self.observe_drop_session_for_campaign(channel_id, None, session, now)
            .is_some()
    }

    /// Per-`(channel, campaign)` variant returning `(strikes, should_notify)` when
    /// a bench is newly applied. Notifications fire only on the first bench and
    /// on each strike escalation.
    pub(crate) fn observe_drop_session_for_campaign(
        &self,
        channel_id: &str,
        campaign_id: Option<&str>,
        session: Option<&tm_twitch::DropSession>,
        now: Instant,
    ) -> Option<(u32, bool)> {
        let mut state = self.locked();
        let watch = state.watches.get_mut(channel_id)?;
        let key = bench_key(channel_id, campaign_id);
        // Twitch credits one channel at a time; another channel's session says
        // nothing about this one.
        let credited_elsewhere = session
            .and_then(|session| session.channel_id.as_deref())
            .is_some_and(|credited| credited != channel_id);
        let minutes = session.map(|session| session.current_minutes);
        let changed = minutes.is_some() && minutes != watch.minutes;
        let earned = changed && watch.minutes.is_some() && !credited_elsewhere;
        if credited_elsewhere || changed {
            watch.progressed_at = now;
        }
        watch.minutes = minutes;
        let progressed_at = watch.progressed_at;
        if earned {
            state.bench_strikes.remove(&key);
            state.notified_strikes.remove(&key);
            state.bench_strikes.remove(channel_id);
            state.notified_strikes.remove(channel_id);
        }
        if now.duration_since(progressed_at) < DROP_STALL_WINDOW {
            return None;
        }
        state.watches.remove(channel_id);
        let strikes = state.bench_strikes.entry(key.clone()).or_insert(0);
        let bench = DROP_STALL_BENCH
            .saturating_mul(2_u32.saturating_pow(*strikes))
            .min(DROP_STALL_MAX_BENCH);
        *strikes = strikes.saturating_add(1);
        let current_strikes = *strikes;
        state.benched.insert(key.clone(), now + bench);
        let prev_notified = state.notified_strikes.get(&key).copied().unwrap_or(0);
        let should_notify = current_strikes > prev_notified;
        if should_notify {
            state.notified_strikes.insert(key, current_strikes);
        }
        Some((current_strikes, should_notify))
    }

    /// Resets bench strikes for any campaign whose total watched minutes in
    /// inventory increased (even if earned on a different channel).
    pub(crate) fn observe_inventory_progress(&self, drops: &[InventoryDrop]) {
        let mut totals: HashMap<&str, i64> = HashMap::new();
        for drop in drops {
            if !drop.campaign_id.is_empty() && drop.current_minutes_watched > 0 {
                *totals.entry(drop.campaign_id.as_str()).or_insert(0) +=
                    drop.current_minutes_watched;
            }
        }
        let mut state = self.locked();
        let mut progressed_campaigns = Vec::new();
        for (campaign_id, total) in totals {
            let entry = state
                .campaign_minutes
                .entry(campaign_id.to_string())
                .or_insert(total);
            if total > *entry {
                *entry = total;
                progressed_campaigns.push(campaign_id.to_string());
            }
        }
        for campaign_id in progressed_campaigns {
            let suffix = format!("\u{1f}{campaign_id}");
            state.bench_strikes.retain(|key, _| !key.ends_with(&suffix));
            state
                .notified_strikes
                .retain(|key, _| !key.ends_with(&suffix));
        }
    }

    pub(crate) fn set_active_campaign(&self, channel_id: &str, campaign_id: Option<String>) {
        let mut state = self.locked();
        match campaign_id.filter(|id| !id.trim().is_empty()) {
            Some(id) => {
                state
                    .active_campaign_by_channel
                    .insert(channel_id.to_string(), id);
            }
            None => {
                state.active_campaign_by_channel.remove(channel_id);
            }
        }
    }

    pub(crate) fn active_campaign(&self, channel_id: &str) -> Option<String> {
        self.locked()
            .active_campaign_by_channel
            .get(channel_id)
            .cloned()
    }

    /// Updates the cached list of Drop campaigns offered by `channel_id` so
    /// unlinked-campaign diagnostics stay stable across partial refresh passes.
    pub(crate) fn set_offered_campaigns(&self, channel_id: &str, campaigns: Vec<String>) {
        let mut state = self.locked();
        if campaigns.is_empty() {
            state.offered_campaigns_by_channel.remove(channel_id);
        } else {
            state
                .offered_campaigns_by_channel
                .insert(channel_id.to_string(), campaigns);
        }
    }

    /// Returns the union of Drop campaigns currently offered across `online_channel_ids`,
    /// pruning entries for channels that are no longer online/tracked.
    pub(crate) fn offered_campaigns_for(
        &self,
        online_channel_ids: &HashSet<&str>,
    ) -> HashSet<String> {
        let mut state = self.locked();
        state
            .offered_campaigns_by_channel
            .retain(|id, _| online_channel_ids.contains(id.as_str()));
        state
            .offered_campaigns_by_channel
            .values()
            .flatten()
            .cloned()
            .collect()
    }

    /// Reconciles active diagnostic warnings against previously notified keys:
    /// clears keys for resolved conditions so a recurrence warns again, and
    /// returns only newly appeared warnings without bursting on cap.
    pub(crate) fn take_new_diagnostic_warnings(
        &self,
        warnings: Vec<DropDiagnosticWarning>,
    ) -> Vec<DropDiagnosticWarning> {
        let active_keys: HashSet<&str> = warnings.iter().map(|w| w.key.as_str()).collect();
        let mut state = self.locked();
        state
            .notified_diagnostics
            .retain(|key| active_keys.contains(key.as_str()));
        let mut fresh = Vec::new();
        for warning in warnings {
            if state.notified_diagnostics.contains(&warning.key) {
                continue;
            }
            if state.notified_diagnostics.len() < MAX_TRACKED_CLAIMS {
                state.notified_diagnostics.insert(warning.key.clone());
                fresh.push(warning);
            }
        }
        fresh
    }

    pub(crate) fn is_benched(&self, channel_id: &str, now: Instant) -> bool {
        let mut state = self.locked();
        state.benched.retain(|_, until| *until > now);
        state.benched.contains_key(channel_id)
    }

    pub(crate) fn is_benched_for_campaign(
        &self,
        channel_id: &str,
        campaign_id: &str,
        now: Instant,
    ) -> bool {
        let mut state = self.locked();
        state.benched.retain(|_, until| *until > now);
        state.benched.contains_key(channel_id)
            || state
                .benched
                .contains_key(&bench_key(channel_id, Some(campaign_id)))
    }

    /// Anonymized snapshot of active bench cooldowns for `runtime-status.json`.
    pub(crate) fn benched_status(&self, now: Instant) -> Vec<DropBenchStatus> {
        let now_unix = crate::utilities::unix_now_secs();
        let mut state = self.locked();
        state.benched.retain(|_, until| *until > now);
        let mut entries: Vec<DropBenchStatus> = state
            .benched
            .iter()
            .map(|(key, until)| {
                let remaining = until.saturating_duration_since(now).as_secs();
                let (channel_id, campaign_id) = split_bench_key(key);
                DropBenchStatus {
                    channel: anonymized_key("chan", channel_id),
                    campaign: campaign_id.map(|id| anonymized_key("camp", id)),
                    until_unix: now_unix.saturating_add(remaining),
                    strikes: state.bench_strikes.get(key).copied().unwrap_or(1),
                }
            })
            .collect();
        entries.sort_by(|a, b| a.channel.cmp(&b.channel).then(a.campaign.cmp(&b.campaign)));
        entries
    }

    fn begin(&self, drop_instance_id: &str) -> Option<DropClaimLease> {
        let mut state = self.locked();
        state
            .unknown
            .retain(|_, started| started.elapsed() < UNKNOWN_CLAIM_RETRY_DELAY);
        if state.unknown.contains_key(drop_instance_id)
            || state.completed.contains_key(drop_instance_id)
            || state.in_flight.len() >= MAX_TRACKED_CLAIMS
            || !state.in_flight.insert(drop_instance_id.to_string())
        {
            return None;
        }
        Some(DropClaimLease {
            state: Arc::clone(&self.state),
            drop_instance_id: drop_instance_id.to_string(),
            resolved: false,
        })
    }

    fn mark_unknown(&self, drop_instance_id: &str) {
        let mut state = self.locked();
        remember_claim(&mut state.unknown, drop_instance_id, Instant::now());
    }

    fn confirm(&self, drop_instance_id: &str) {
        let mut state = self.locked();
        complete_claim(&mut state, drop_instance_id);
    }
}

fn complete_claim(state: &mut DropClaimState, drop_instance_id: &str) {
    state.unknown.remove(drop_instance_id);
    // A fresh claimed inventory is the authoritative reconciliation for a
    // prior successful/unknown mutation. Keep a completed tombstone so a
    // stale or wrong snapshot cannot replay it.
    remember_claim(&mut state.completed, drop_instance_id, Instant::now());
}

fn remember_claim(entries: &mut HashMap<String, Instant>, drop_instance_id: &str, now: Instant) {
    if entries.len() >= MAX_TRACKED_CLAIMS && !entries.contains_key(drop_instance_id) {
        if let Some(oldest) = entries
            .iter()
            .min_by_key(|(_, started)| **started)
            .map(|(drop_instance_id, _)| drop_instance_id.clone())
        {
            entries.remove(&oldest);
        }
    }
    entries.insert(drop_instance_id.to_string(), now);
}

impl Drop for DropClaimLease {
    fn drop(&mut self) {
        let mut state = crate::utilities::lock(&self.state);
        state.in_flight.remove(&self.drop_instance_id);
        if !self.resolved {
            remember_claim(&mut state.unknown, &self.drop_instance_id, Instant::now());
        }
    }
}

impl DropClaimLease {
    fn complete(&mut self) {
        self.resolved = true;
        let mut state = crate::utilities::lock(&self.state);
        complete_claim(&mut state, &self.drop_instance_id);
    }
}

pub(crate) async fn claim_startup_drops_if_enabled(
    config: &ConfigFile,
    streamers: &[Streamer],
    twitch: &TwitchClient,
    observability: &AppObservability,
) -> Result<()> {
    if !config.claim_drops_startup
        || !streamers
            .iter()
            .any(|streamer| streamer.settings.claim_drops)
    {
        return Ok(());
    }

    claim_available_drops(twitch, "startup", observability).await?;

    Ok(())
}

pub(crate) fn drop_is_claimable(drop: &InventoryDrop) -> bool {
    !drop.is_claimed
        && !drop.drop_instance_id.trim().is_empty()
        && drop.required_minutes_watched > 0
        && drop.current_minutes_watched >= drop.required_minutes_watched
}

pub(crate) struct DropLoopOptions {
    pub(crate) claim_drops: bool,
    pub(crate) track_rewards: bool,
    pub(crate) steer_rewards: bool,
    pub(crate) shared_reward_targets: Option<SharedRewardTargets>,
    pub(crate) username: String,
    pub(crate) wake: Option<Arc<tokio::sync::Notify>>,
}

pub(crate) fn spawn_drop_claim_loop(
    stop: tokio::sync::watch::Receiver<bool>,
    twitch: Arc<TwitchClient>,
    observability: AppObservability,
    health: HealthTracker,
    coordinator: DropClaimCoordinator,
    options: DropLoopOptions,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(30 * 60));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut stop = stop;
        let mut reward_coordinator = (options.track_rewards || options.steer_rewards).then(|| {
            RewardCoordinator::new(
                options.track_rewards,
                options.steer_rewards,
                options.shared_reward_targets,
            )
        });
        loop {
            let wake_fut = async {
                match options.wake.as_ref() {
                    Some(notify) => notify.notified().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                () = crate::utilities::stopped(&mut stop) => break,
                () = wake_fut => {
                    if options.claim_drops {
                        if let Err(error) = claim_available_drops_with_health(
                            twitch.as_ref(),
                            "manual",
                            &observability,
                            Some(&health),
                            &coordinator,
                        )
                        .await
                        {
                            tracing::warn!(task = "drop", error_class = "inventory-or-claim", %error, "manual drop claim failed");
                        }
                    }
                }
                _ = ticker.tick() => {
                    if options.claim_drops {
                        if let Err(error) =
                            claim_available_drops_with_health(
                                twitch.as_ref(),
                                "periodic",
                                &observability,
                                Some(&health),
                                &coordinator,
                        )
                        .await
                        {
                            tracing::warn!(task = "drop", error_class = "inventory-or-claim", %error, "periodic drop claim failed");
                        }
                    } else {
                        health.success("drop");
                    }
                    if let Some(rewards) = reward_coordinator.as_mut() {
                        rewards
                            .poll(twitch.as_ref(), &options.username, &observability, &health)
                            .await;
                    }
                }
            }
        }
    })
}

pub(crate) async fn claim_available_drops(
    twitch: &TwitchClient,
    mode: &str,
    observability: &AppObservability,
) -> Result<()> {
    claim_available_drops_with_health(
        twitch,
        mode,
        observability,
        None,
        &DropClaimCoordinator::default(),
    )
    .await
}

pub(crate) async fn claim_available_drops_with_health(
    twitch: &TwitchClient,
    mode: &str,
    observability: &AppObservability,
    health: Option<&HealthTracker>,
    coordinator: &DropClaimCoordinator,
) -> Result<()> {
    let inventory = match twitch
        .fetch_inventory_snapshot_typed()
        .await
        .with_context(|| format!("load {mode} drops inventory"))
    {
        Ok(drops) => drops,
        Err(error) => {
            if let Some(health) = health {
                health.failure("drop", "inventory-or-claim");
            }
            return Err(error);
        }
    };
    claim_inventory_drops_with_coordinator(
        twitch,
        mode,
        &inventory,
        observability,
        health,
        coordinator,
    )
    .await
}

/// Campaigns the account-link setting rules out, from whichever source listed them.
pub(crate) fn link_excluded_campaign_ids(
    snapshot: &InventorySnapshot,
    catalog: &[tm_twitch::DropCatalogCampaign],
    account_link: DropAccountLink,
) -> HashSet<String> {
    let id = |campaign: &tm_twitch::DropCatalogCampaign| campaign.id.clone();
    match account_link {
        DropAccountLink::All => HashSet::new(),
        DropAccountLink::Linked => snapshot
            .unlinked_campaign_ids
            .iter()
            .cloned()
            .chain(catalog.iter().filter(|c| c.is_unlinked()).filter_map(id))
            .collect(),
        DropAccountLink::None => snapshot
            .link_required_campaign_ids
            .iter()
            .cloned()
            .chain(catalog.iter().filter(|c| c.requires_link()).filter_map(id))
            .collect(),
    }
}

/// Asks Twitch whether this channel still earns Drop minutes, and takes it out
/// of Drop priority when it has stopped.
pub(crate) async fn check_drop_stall(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &TwitchClient,
    coordinator: &DropClaimCoordinator,
    observability: &AppObservability,
    streamer: &Streamer,
    broadcast_id: &str,
) {
    let now = Instant::now();
    if !coordinator.stall_check_due(&streamer.channel_id, now) {
        return;
    }
    let session = match twitch.fetch_drop_session_typed(&streamer.channel_id).await {
        Ok(session) => session,
        Err(error) => {
            tracing::warn!(error_class = "drop-session", %error, "drop session read failed");
            return;
        }
    };
    let active_campaign = coordinator.active_campaign(&streamer.channel_id);
    let Some((strikes, should_notify)) = coordinator.observe_drop_session_for_campaign(
        &streamer.channel_id,
        active_campaign.as_deref(),
        session.as_ref(),
        now,
    ) else {
        return;
    };
    let game_id = streamer
        .stream
        .as_ref()
        .and_then(|stream| stream.game_id.as_deref());
    if let Err(error) = runtime
        .set_drop_watch_target_if_current(&streamer.channel_id, broadcast_id, game_id, false, None)
        .await
    {
        tracing::warn!(error_class = "drop-session", %error, "drop bench update failed");
    }
    let name = observability.streamer_name(streamer);
    tracing::warn!(
        task = "drop",
        error_class = "drop-progress-stalled",
        strikes,
        "no Drop progress on {name}; trying other channels for now"
    );
    if should_notify {
        observability.spawn_event(
            DiscordEvent::DropStatus,
            format!("No Drop progress on {name} (strike {strikes}); trying other channels for now"),
        );
    }
}

#[cfg(test)]
pub(crate) async fn claim_inventory_drops(
    twitch: &TwitchClient,
    mode: &str,
    drops: &[InventoryDrop],
    observability: &AppObservability,
    health: Option<&HealthTracker>,
) -> Result<()> {
    let coordinator = DropClaimCoordinator::default();
    let inventory = InventorySnapshot {
        drops: drops.to_vec(),
        ..InventorySnapshot::default()
    };
    claim_inventory_drops_with_coordinator(
        twitch,
        mode,
        &inventory,
        observability,
        health,
        &coordinator,
    )
    .await
}

pub(crate) async fn claim_inventory_drops_with_coordinator(
    twitch: &TwitchClient,
    mode: &str,
    inventory: &InventorySnapshot,
    observability: &AppObservability,
    health: Option<&HealthTracker>,
    coordinator: &DropClaimCoordinator,
) -> Result<()> {
    if let Some(health) = health {
        health.record_drop_inventory(inventory);
    }
    let drops = &inventory.drops;
    for drop in drops {
        if drop.is_claimed {
            coordinator.confirm(&drop.drop_instance_id);
        }
    }
    if mode == "periodic" {
        for drop in drops
            .iter()
            .filter(|drop| !drop.is_claimed && drop.required_minutes_watched > 0)
        {
            let message = observability.drop_progress_message(drop);
            tracing::info!(operation = "drop_progress", "{message}");
        }
    }
    let mut failures = Vec::new();
    for drop in drops.iter().filter(|drop| drop_is_claimable(drop)) {
        let Some(mut lease) = coordinator.begin(&drop.drop_instance_id) else {
            continue;
        };
        let result = twitch
            .claim_drop(&drop.drop_instance_id)
            .await
            .with_context(|| format!("claim drop {}", drop.drop_instance_id));
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(error) => {
                coordinator.mark_unknown(&drop.drop_instance_id);
                if let Ok(reconciled) = twitch.fetch_inventory_typed().await {
                    if let Some(current) = reconciled.iter().find(|current| {
                        current.drop_instance_id == drop.drop_instance_id && current.is_claimed
                    }) {
                        lease.complete();
                        if let Some(health) = health {
                            health.record_drop_progress(current);
                            health.record_claim();
                        }
                        let message = observability.drop_claim_message(mode, drop);
                        tracing::info!(operation = "claim_drop_reconciled", "{message}");
                        observability
                            .send_event(DiscordEvent::DropClaim, &message)
                            .await;
                        continue;
                    }
                }
                failures.push(error);
                continue;
            }
        };
        lease.complete();
        if let Some(health) = health {
            let mut claimed = drop.clone();
            claimed.is_claimed = true;
            health.record_drop_progress(&claimed);
        }
        if outcome == tm_twitch::ClaimDropOutcome::AlreadyClaimed {
            // The inventory snapshot was stale: this request claimed nothing,
            // so it is neither counted nor announced.
            tracing::debug!(operation = "claim_drop", "drop was already claimed");
            continue;
        }
        if let Some(health) = health {
            health.record_claim();
        }
        let message = observability.drop_claim_message(mode, drop);
        tracing::info!(operation = "claim_drop", "{message}");
        observability
            .send_event(DiscordEvent::DropClaim, &message)
            .await;
    }
    if failures.is_empty() {
        if let Some(health) = health {
            health.success("drop");
        }
        Ok(())
    } else {
        if let Some(health) = health {
            health.failure("drop", "inventory-or-claim");
        }
        Err(anyhow!(
            "{} drop claim(s) failed: {}",
            failures.len(),
            failures
                .iter()
                .map(|error| format!("{error:#}"))
                .collect::<Vec<_>>()
                .join("; ")
        ))
    }
}

fn bench_key(channel_id: &str, campaign_id: Option<&str>) -> String {
    match campaign_id.filter(|id| !id.trim().is_empty()) {
        Some(campaign_id) => format!("{channel_id}\u{1f}{campaign_id}"),
        None => channel_id.to_string(),
    }
}

fn split_bench_key(key: &str) -> (&str, Option<&str>) {
    match key.split_once('\u{1f}') {
        Some((channel, campaign)) => (channel, Some(campaign)),
        None => (key, None),
    }
}

fn matches_campaign_entry(entry: &str, campaign_id: &str, campaign_name: Option<&str>) -> bool {
    let trimmed = entry.trim();
    if let Some(id_match) = trimmed
        .strip_prefix("id:")
        .or_else(|| trimmed.strip_prefix("ID:"))
    {
        return !campaign_id.is_empty() && id_match.trim().eq_ignore_ascii_case(campaign_id);
    }
    campaign_name.is_some_and(|name| !name.is_empty() && name.trim().eq_ignore_ascii_case(trimmed))
}

fn matches_reward_entry(entry: &str, reward_name: &str) -> bool {
    !reward_name.is_empty() && reward_name.trim().eq_ignore_ascii_case(entry.trim())
}

/// Campaign IDs excluded by `drop_preferences.campaign_exclude` or because
/// every reward in the campaign is excluded by `drop_preferences.reward_exclude`.
pub(crate) fn preference_excluded_campaign_ids(
    snapshot: &InventorySnapshot,
    catalog: &[DropCatalogCampaign],
    preferences: &DropPreferences,
) -> HashSet<String> {
    let mut excluded = HashSet::new();
    if !preferences.campaign_exclude.is_empty() {
        for drop in &snapshot.drops {
            if !drop.campaign_id.is_empty()
                && preferences.campaign_exclude.iter().any(|entry| {
                    matches_campaign_entry(entry, &drop.campaign_id, Some(&drop.campaign_name))
                })
            {
                excluded.insert(drop.campaign_id.clone());
            }
        }
        for campaign in catalog {
            let Some(id) = campaign.id.as_deref().filter(|id| !id.is_empty()) else {
                continue;
            };
            if preferences
                .campaign_exclude
                .iter()
                .any(|entry| matches_campaign_entry(entry, id, campaign.name.as_deref()))
            {
                excluded.insert(id.to_string());
            }
        }
    }
    if !preferences.reward_exclude.is_empty() {
        let mut by_campaign: HashMap<&str, Vec<&InventoryDrop>> = HashMap::new();
        for drop in &snapshot.drops {
            if !drop.campaign_id.is_empty() {
                by_campaign
                    .entry(drop.campaign_id.as_str())
                    .or_default()
                    .push(drop);
            }
        }
        for (campaign_id, drops) in by_campaign {
            if !drops.is_empty()
                && drops.iter().all(|drop| {
                    preferences
                        .reward_exclude
                        .iter()
                        .any(|entry| matches_reward_entry(entry, &drop.reward_name))
                })
            {
                excluded.insert(campaign_id.to_string());
            }
        }
    }
    excluded
}

pub(crate) fn drop_preference_rank(drop: &InventoryDrop, preferences: &DropPreferences) -> u16 {
    let campaign_rank = preferences
        .campaign_priority
        .iter()
        .position(|entry| {
            matches_campaign_entry(entry, &drop.campaign_id, Some(&drop.campaign_name))
        })
        .and_then(|idx| u16::try_from(idx).ok());
    let reward_rank = preferences
        .reward_priority
        .iter()
        .position(|entry| matches_reward_entry(entry, &drop.reward_name))
        .and_then(|idx| u16::try_from(idx).ok());
    match (campaign_rank, reward_rank) {
        (Some(a), Some(b)) => a.min(b),
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => DEFAULT_DROP_RANK,
    }
}

/// Channel availability is authoritative; inventory alone never makes a channel eligible.
#[cfg(test)]
pub(crate) fn channel_drop_target(
    drops: &[InventoryDrop],
    campaigns: &[String],
    excluded: &HashSet<String>,
    now: tm_domain::OffsetDateTime,
) -> (bool, Option<DropWatchTarget>) {
    channel_drop_target_with_preferences(
        drops,
        campaigns,
        excluded,
        &DropPreferences::default(),
        now,
    )
}

#[cfg(test)]
pub(crate) fn channel_drop_target_with_preferences(
    drops: &[InventoryDrop],
    campaigns: &[String],
    excluded: &HashSet<String>,
    preferences: &DropPreferences,
    now: tm_domain::OffsetDateTime,
) -> (bool, Option<DropWatchTarget>) {
    let (eligible, target, _) =
        channel_drop_target_with_campaign(drops, campaigns, excluded, preferences, now);
    (eligible, target)
}

pub(crate) fn channel_drop_target_with_campaign(
    drops: &[InventoryDrop],
    campaigns: &[String],
    excluded: &HashSet<String>,
    preferences: &DropPreferences,
    now: tm_domain::OffsetDateTime,
) -> (bool, Option<DropWatchTarget>, Option<String>) {
    let mut eligible = false;
    let mut best: Option<(DropWatchTarget, String)> = None;
    let mut fallback_campaign: Option<String> = None;
    for campaign in campaigns.iter().filter(|id| !excluded.contains(*id)) {
        if fallback_campaign.is_none() {
            fallback_campaign = Some(campaign.clone());
        }
        let all_rewards: Vec<_> = drops
            .iter()
            .filter(|drop| &drop.campaign_id == campaign)
            .collect();
        let rewards: Vec<_> = all_rewards
            .iter()
            .copied()
            .filter(|drop| {
                !preferences
                    .reward_exclude
                    .iter()
                    .any(|entry| matches_reward_entry(entry, &drop.reward_name))
            })
            .collect();
        // A campaign the channel offers but the inventory has not listed yet is
        // one the account has not started; finished ones are in `excluded`.
        eligible |= all_rewards.is_empty();
        let by_id: HashMap<&str, &InventoryDrop> = all_rewards
            .iter()
            .copied()
            .filter(|drop| !drop.id.is_empty())
            .map(|drop| (drop.id.as_str(), drop))
            .collect();
        eligible |= rewards.iter().any(|drop| {
            let prereq_state = precondition_state(drop, &by_id, preferences, now);
            !drop.is_claimed
                && !drop.subscription_required
                && prereq_state != PreconditionState::Unmet
                && prereq_state != PreconditionState::Blocked
                && prereq_state != PreconditionState::ReadyToClaim
                && drop.starts_at.is_none_or(|start| start <= now)
                && drop.ends_at.is_none_or(|end| {
                    end > now
                        && (end - now).whole_seconds()
                            >= drop
                                .required_minutes_watched
                                .saturating_sub(drop.current_minutes_watched)
                                .saturating_mul(60)
                })
                && drop.current_minutes_watched < drop.required_minutes_watched
                && (drop.starts_at.is_none()
                    || drop.ends_at.is_none()
                    || prereq_state == PreconditionState::Unknown)
        });
        for target in rewards.into_iter().filter_map(|drop| {
            if matches!(
                precondition_state(drop, &by_id, preferences, now),
                PreconditionState::Unmet
                    | PreconditionState::Blocked
                    | PreconditionState::ReadyToClaim
            ) {
                return None;
            }
            let rank = drop_preference_rank(drop, preferences);
            watch_target(drop, now).map(|target| target.with_rank(rank))
        }) {
            eligible = true;
            if best.as_ref().is_none_or(|(previous, _)| {
                (
                    target.rank,
                    target.urgency_tier(now),
                    target.ends_at,
                    target.remaining_minutes,
                ) < (
                    previous.rank,
                    previous.urgency_tier(now),
                    previous.ends_at,
                    previous.remaining_minutes,
                )
            }) {
                best = Some((target, campaign.clone()));
            }
        }
    }
    match best {
        Some((target, campaign_id)) => (eligible, Some(target), Some(campaign_id)),
        None => (
            eligible,
            None,
            if eligible { fallback_campaign } else { None },
        ),
    }
}

/// Unknown prerequisites or timing cannot establish a deadline priority.
pub(crate) fn watch_target(
    drop: &InventoryDrop,
    now: tm_domain::OffsetDateTime,
) -> Option<DropWatchTarget> {
    if drop.is_claimed
        || drop.subscription_required
        || drop.prerequisites_met != Some(true)
        || drop.current_minutes_watched < 0
        || drop.required_minutes_watched <= 0
        || drop.starts_at? > now
    {
        return None;
    }
    let target = DropWatchTarget::new(
        drop.ends_at?,
        drop.required_minutes_watched
            .saturating_sub(drop.current_minutes_watched),
        now,
    );
    target.feasible_at(now).then_some(target)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreconditionState {
    Met,
    Unknown,
    Unmet,
    ReadyToClaim,
    Blocked,
}

fn precondition_state(
    drop: &InventoryDrop,
    by_id: &HashMap<&str, &InventoryDrop>,
    preferences: &DropPreferences,
    now: tm_domain::OffsetDateTime,
) -> PreconditionState {
    if !drop.precondition_ids.is_empty() {
        let mut any_ready_to_claim = false;
        let mut any_unmet = false;
        let mut memo: HashMap<&str, bool> = HashMap::new();
        let mut stack: HashSet<&str> = HashSet::new();
        if !drop.id.is_empty() {
            stack.insert(drop.id.as_str());
        }
        for prereq_id in &drop.precondition_ids {
            if let Some(prereq) = by_id.get(prereq_id.as_str()).copied() {
                if prereq.is_claimed {
                    continue;
                }
                if drop_is_claimable(prereq) {
                    any_ready_to_claim = true;
                    continue;
                }
                if is_permanently_blocked(prereq, by_id, preferences, now, &mut stack, &mut memo) {
                    return PreconditionState::Blocked;
                }
                any_unmet = true;
            }
        }
        if any_ready_to_claim {
            return PreconditionState::ReadyToClaim;
        }
        if any_unmet {
            return PreconditionState::Unmet;
        }
    }
    match drop.prerequisites_met {
        Some(true) => PreconditionState::Met,
        Some(false) => PreconditionState::Unmet,
        None => PreconditionState::Unknown,
    }
}

fn is_permanently_blocked<'a>(
    drop: &'a InventoryDrop,
    by_id: &HashMap<&'a str, &'a InventoryDrop>,
    preferences: &DropPreferences,
    now: tm_domain::OffsetDateTime,
    stack: &mut HashSet<&'a str>,
    memo: &mut HashMap<&'a str, bool>,
) -> bool {
    if drop.is_claimed || drop_is_claimable(drop) {
        return false;
    }
    if !drop.id.is_empty() {
        if let Some(&cached) = memo.get(drop.id.as_str()) {
            return cached;
        }
        if !stack.insert(drop.id.as_str()) {
            return true;
        }
    }
    let blocked = if drop.subscription_required
        || preferences
            .reward_exclude
            .iter()
            .any(|entry| matches_reward_entry(entry, &drop.reward_name))
    {
        true
    } else if let Some(ends_at) = drop.ends_at {
        let remaining = drop
            .required_minutes_watched
            .saturating_sub(drop.current_minutes_watched)
            .max(0);
        ends_at <= now || (ends_at - now).whole_seconds() < remaining.saturating_mul(60)
    } else {
        false
    } || drop.precondition_ids.iter().any(|prereq_id| {
        by_id.get(prereq_id.as_str()).is_some_and(|prereq| {
            is_permanently_blocked(prereq, by_id, preferences, now, stack, memo)
        })
    });
    if !drop.id.is_empty() {
        stack.remove(drop.id.as_str());
        memo.insert(drop.id.as_str(), blocked);
    }
    blocked
}

/// Critical-path watch minutes required for `drop` plus the longest chain of
/// unclaimed ancestor prerequisites in the same campaign. Sibling prerequisites
/// progress concurrently from the same watch minutes, so `max` (not sum) gives
/// the minimum time required.
fn chain_remaining_minutes<'a>(
    drop: &'a InventoryDrop,
    by_id: &HashMap<&'a str, &'a InventoryDrop>,
    stack: &mut HashSet<&'a str>,
    memo: &mut HashMap<&'a str, i64>,
) -> i64 {
    if drop.is_claimed {
        return 0;
    }
    if !drop.id.is_empty() {
        if let Some(&cached) = memo.get(drop.id.as_str()) {
            return cached;
        }
        if !stack.insert(drop.id.as_str()) {
            return 0;
        }
    }
    let own = drop
        .required_minutes_watched
        .saturating_sub(drop.current_minutes_watched)
        .max(0);
    let longest_prereq = drop
        .precondition_ids
        .iter()
        .filter_map(|id| by_id.get(id.as_str()).copied())
        .map(|prereq| chain_remaining_minutes(prereq, by_id, stack, memo))
        .max()
        .unwrap_or(0);
    let total = own.saturating_add(longest_prereq);
    if !drop.id.is_empty() {
        stack.remove(drop.id.as_str());
        memo.insert(drop.id.as_str(), total);
    }
    total
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DropDiagnosticWarning {
    pub(crate) key: String,
    pub(crate) error_class: &'static str,
    pub(crate) message: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DropDiagnosticsReport {
    pub(crate) status: DropDiagnosticsStatus,
    pub(crate) warnings: Vec<DropDiagnosticWarning>,
}

/// Evaluates inventory, catalog, and channel-offered metadata for mathematically
/// unfinishable drops, unlinked game-account campaigns, and precondition-chain
/// blocks so operators receive actionable warnings instead of silent stalls.
#[allow(clippy::too_many_lines)]
pub(crate) fn analyze_drop_diagnostics(
    snapshot: &InventorySnapshot,
    catalog: &[DropCatalogCampaign],
    offered_campaigns: &HashSet<String>,
    account_link: DropAccountLink,
    preferences: &DropPreferences,
    anonymize: bool,
    now: tm_domain::OffsetDateTime,
) -> DropDiagnosticsReport {
    let mut report = DropDiagnosticsReport::default();

    let mut campaign_names: HashMap<&str, &str> = HashMap::new();
    for campaign in catalog {
        if let (Some(id), Some(name)) = (
            campaign.id.as_deref().filter(|id| !id.is_empty()),
            campaign.name.as_deref().filter(|name| !name.is_empty()),
        ) {
            campaign_names.insert(id, name);
        }
    }
    for drop in &snapshot.drops {
        if !drop.campaign_id.is_empty() && !drop.campaign_name.is_empty() {
            campaign_names
                .entry(drop.campaign_id.as_str())
                .or_insert(drop.campaign_name.as_str());
        }
    }

    let label_campaign = |campaign_id: &str| -> String {
        if !anonymize {
            if let Some(name) = campaign_names.get(campaign_id) {
                return (*name).to_string();
            }
        }
        anonymized_key("camp", campaign_id)
    };
    let label_drop = |drop: &InventoryDrop| -> String {
        if !anonymize && !drop.reward_name.trim().is_empty() {
            return drop.reward_name.trim().to_string();
        }
        let id = if drop.id.is_empty() {
            drop.drop_instance_id.as_str()
        } else {
            drop.id.as_str()
        };
        anonymized_key("drop", id)
    };

    // 1. Account-link awareness: warn only on unlinked campaigns the account
    // already started in inventory or that a watched channel is actively offering.
    let mut unlinked_ids: HashSet<&str> = snapshot
        .unlinked_campaign_ids
        .iter()
        .map(String::as_str)
        .filter(|id| !id.is_empty())
        .collect();
    for campaign in catalog {
        if campaign.is_unlinked() {
            if let Some(id) = campaign
                .id
                .as_deref()
                .filter(|id| !id.is_empty() && offered_campaigns.contains(*id))
            {
                unlinked_ids.insert(id);
            }
        }
    }
    let pref_excluded = preference_excluded_campaign_ids(snapshot, catalog, preferences);
    let link_excluded = link_excluded_campaign_ids(snapshot, catalog, account_link);
    let mut sorted_unlinked: Vec<&str> = unlinked_ids
        .into_iter()
        .filter(|id| !pref_excluded.contains(*id))
        .collect();
    sorted_unlinked.sort_unstable();
    match account_link {
        DropAccountLink::Linked => {
            report.status.unlinked_skipped = sorted_unlinked.len();
            for campaign_id in sorted_unlinked {
                let label = label_campaign(campaign_id);
                report.warnings.push(DropDiagnosticWarning {
                    key: format!("unlinked-skip:{campaign_id}"),
                    error_class: "drop-account-unlinked",
                    message: format!(
                        "Skipping Drop campaign {label}: game account is not linked on Twitch (drop_account_link = \"linked\")"
                    ),
                });
            }
        }
        DropAccountLink::All => {
            report.status.unlinked_farming = sorted_unlinked.len();
            for campaign_id in sorted_unlinked {
                let label = label_campaign(campaign_id);
                report.warnings.push(DropDiagnosticWarning {
                    key: format!("unlinked-farm:{campaign_id}"),
                    error_class: "drop-account-unlinked",
                    message: format!(
                        "Farming Drop campaign {label} while game account is unlinked on Twitch; link it before rewards expire"
                    ),
                });
            }
        }
        DropAccountLink::None => {}
    }

    // 2. Per-campaign feasibility and precondition-chain diagnostics.
    let mut by_campaign: HashMap<&str, Vec<&InventoryDrop>> = HashMap::new();
    for drop in &snapshot.drops {
        if !drop.campaign_id.is_empty()
            && !pref_excluded.contains(&drop.campaign_id)
            && !link_excluded.contains(&drop.campaign_id)
        {
            by_campaign
                .entry(drop.campaign_id.as_str())
                .or_default()
                .push(drop);
        }
    }
    let mut campaign_keys: Vec<&str> = by_campaign.keys().copied().collect();
    campaign_keys.sort_unstable();

    for campaign_id in campaign_keys {
        let Some(drops) = by_campaign.get(campaign_id) else {
            continue;
        };
        let by_id: HashMap<&str, &InventoryDrop> = drops
            .iter()
            .copied()
            .filter(|drop| !drop.id.is_empty())
            .map(|drop| (drop.id.as_str(), drop))
            .collect();
        for drop in drops {
            if drop.is_claimed
                || drop.subscription_required
                || drop.required_minutes_watched <= 0
                || preferences
                    .reward_exclude
                    .iter()
                    .any(|entry| matches_reward_entry(entry, &drop.reward_name))
            {
                continue;
            }
            if drop.starts_at.is_some_and(|start| start > now) {
                continue;
            }
            let drop_id_key = if drop.id.is_empty() {
                drop.drop_instance_id.as_str()
            } else {
                drop.id.as_str()
            };
            let state = precondition_state(drop, &by_id, preferences, now);
            match state {
                PreconditionState::ReadyToClaim => {
                    report.status.precondition_ready_to_claim += 1;
                    let drop_label = label_drop(drop);
                    let camp_label = label_campaign(campaign_id);
                    report.warnings.push(DropDiagnosticWarning {
                        key: format!("prereq-claim:{campaign_id}:{drop_id_key}"),
                        error_class: "drop-precondition-unclaimed",
                        message: format!(
                            "Drop {drop_label} ({camp_label}) is waiting for a completed prerequisite Drop to be claimed first"
                        ),
                    });
                    continue;
                }
                PreconditionState::Blocked => {
                    report.status.precondition_blocked += 1;
                    let drop_label = label_drop(drop);
                    let camp_label = label_campaign(campaign_id);
                    report.warnings.push(DropDiagnosticWarning {
                        key: format!("prereq-blocked:{campaign_id}:{drop_id_key}"),
                        error_class: "drop-precondition-blocked",
                        message: format!(
                            "Skipping Drop {drop_label} ({camp_label}): prerequisite Drop cannot be completed (expired, unfinishable, excluded, or requires subscription)"
                        ),
                    });
                    continue;
                }
                PreconditionState::Met | PreconditionState::Unmet | PreconditionState::Unknown => {}
            }

            if let Some(ends_at) = drop.ends_at {
                if ends_at > now {
                    let mut stack = HashSet::new();
                    let mut memo = HashMap::new();
                    let needed_minutes =
                        chain_remaining_minutes(drop, &by_id, &mut stack, &mut memo);
                    let seconds_left = (ends_at - now).whole_seconds();
                    if needed_minutes > 0 && seconds_left < needed_minutes.saturating_mul(60) {
                        report.status.unfinishable += 1;
                        let mins_left = seconds_left / 60;
                        let drop_label = label_drop(drop);
                        let camp_label = label_campaign(campaign_id);
                        report.warnings.push(DropDiagnosticWarning {
                            key: format!("unfinishable:{campaign_id}:{drop_id_key}"),
                            error_class: "drop-unfinishable",
                            message: format!(
                                "Skipping mathematically unfinishable Drop {drop_label} ({camp_label}): needs {needed_minutes}m, only {mins_left}m remain before deadline"
                            ),
                        });
                    }
                }
            }
        }
    }

    report
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::time::{Duration, Instant};

    #[test]
    fn account_link_setting_selects_which_campaigns_are_excluded() {
        use std::collections::HashSet;
        use tm_config::DropAccountLink;
        let snapshot = tm_twitch::InventorySnapshot {
            unlinked_campaign_ids: vec![String::from("unlinked")],
            link_required_campaign_ids: vec![String::from("unlinked"), String::from("linked")],
            ..tm_twitch::InventorySnapshot::default()
        };
        let excluded = |mode| super::link_excluded_campaign_ids(&snapshot, &[], mode);
        assert!(excluded(DropAccountLink::All).is_empty());
        assert_eq!(
            excluded(DropAccountLink::Linked),
            HashSet::from([String::from("unlinked")])
        );
        assert_eq!(
            excluded(DropAccountLink::None),
            HashSet::from([String::from("unlinked"), String::from("linked")])
        );
    }

    #[test]
    fn drop_stall_benches_a_channel_only_without_minute_progress() {
        let coordinator = super::DropClaimCoordinator::default();
        let start = Instant::now();
        let at = |minutes: u64| start + Duration::from_secs(minutes * 60);
        let session = |minutes: i64, channel: &str| tm_twitch::DropSession {
            channel_id: Some(channel.to_string()),
            current_minutes: minutes,
        };

        assert!(!coordinator.stall_check_due("a", at(0)));
        assert!(!coordinator.stall_check_due("a", at(1)));
        for (minute, minutes) in [(5, 10), (10, 15), (15, 15)] {
            assert!(coordinator.stall_check_due("a", at(minute)));
            assert!(!coordinator.observe_drop_session(
                "a",
                Some(&session(minutes, "a")),
                at(minute)
            ));
        }
        assert!(coordinator.stall_check_due("a", at(20)));
        // Credit going to another channel is not this channel's stall.
        assert!(!coordinator.observe_drop_session("a", Some(&session(15, "b")), at(20)));
        assert!(coordinator.stall_check_due("a", at(25)));
        assert!(!coordinator.observe_drop_session("a", None, at(25)));
        for minute in [30, 35] {
            assert!(coordinator.stall_check_due("a", at(minute)));
            assert!(!coordinator.observe_drop_session("a", None, at(minute)));
        }
        assert!(coordinator.stall_check_due("a", at(40)));
        assert!(coordinator.observe_drop_session("a", None, at(40)));
        assert!(coordinator.is_benched("a", at(41)));
        assert!(!coordinator.is_benched("a", at(71)));
    }

    #[test]
    fn drop_progress_announces_each_quarter_once() {
        let coordinator = super::DropClaimCoordinator::default();
        let milestone = |current| coordinator.progress_milestone("drop", current, 60);
        assert_eq!(milestone(5), None);
        assert_eq!(milestone(15), Some(25));
        assert_eq!(milestone(16), None);
        assert_eq!(milestone(45), Some(75));
        assert_eq!(milestone(30), None);
        assert_eq!(milestone(60), None);
        assert_eq!(coordinator.progress_milestone("zero", 1, 0), None);
    }

    #[test]
    fn repeated_stalls_double_the_bench_until_a_minute_is_earned() {
        let coordinator = super::DropClaimCoordinator::default();
        let start = Instant::now();
        let session = |minutes: i64| tm_twitch::DropSession {
            channel_id: Some(String::from("a")),
            current_minutes: minutes,
        };
        // Watches with no credit, checking every five minutes, until benched.
        let stall = |from: Instant| {
            let at = |step: u32| from + super::DROP_STALL_CHECK_INTERVAL * step;
            for step in 0..4 {
                coordinator.stall_check_due("a", at(step));
                assert!(!coordinator.observe_drop_session("a", None, at(step)));
            }
            coordinator.stall_check_due("a", at(4));
            assert!(coordinator.observe_drop_session("a", None, at(4)));
            at(4)
        };
        let minutes = |count: u64| Duration::from_secs(count * 60);

        let benched_at = stall(start);
        assert!(coordinator.is_benched("a", benched_at + minutes(29)));
        assert!(!coordinator.is_benched("a", benched_at + minutes(31)));

        let benched_at = stall(benched_at + minutes(31));
        assert!(coordinator.is_benched("a", benched_at + minutes(59)));
        assert!(!coordinator.is_benched("a", benched_at + minutes(61)));

        let mut benched_at = benched_at + minutes(61);
        for _ in 0..6 {
            benched_at = stall(benched_at) + super::DROP_STALL_MAX_BENCH;
        }
        benched_at = stall(benched_at);
        assert!(coordinator.is_benched("a", benched_at + minutes(239)));
        assert!(!coordinator.is_benched("a", benched_at + minutes(241)));

        // Earning a minute clears the record, so the next stall starts at 30 again.
        let back = benched_at + minutes(241);
        coordinator.stall_check_due("a", back);
        assert!(!coordinator.observe_drop_session("a", Some(&session(1)), back));
        assert!(!coordinator.observe_drop_session("a", Some(&session(2)), back + minutes(5)));
        let benched_at = stall(back + minutes(10));
        assert!(!coordinator.is_benched("a", benched_at + minutes(31)));
    }

    #[test]
    fn reported_drop_progress_skips_the_session_check() {
        let coordinator = super::DropClaimCoordinator::default();
        let start = Instant::now();
        assert!(!coordinator.stall_check_due("a", start));
        coordinator.record_reported_progress(start + Duration::from_secs(290));
        assert!(!coordinator.stall_check_due("a", start + Duration::from_secs(300)));
    }

    use super::DropClaimCoordinator;

    #[test]
    fn channel_target_obeys_availability_exclusions_and_deadlines() {
        use tm_domain::OffsetDateTime;
        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let reward = tm_twitch::InventoryDrop {
            campaign_id: "restricted".into(),
            starts_at: Some(now),
            ends_at: Some(now + std::time::Duration::from_secs(3600)),
            required_minutes_watched: 20,
            prerequisites_met: Some(true),
            ..Default::default()
        };
        let excluded = std::collections::HashSet::new();
        assert_eq!(
            super::channel_drop_target(std::slice::from_ref(&reward), &[], &excluded, now),
            (false, None)
        );
        let campaigns = vec!["restricted".to_string()];
        assert_eq!(
            super::channel_drop_target(&[], &campaigns, &excluded, now),
            (true, None)
        );
        let mut completed = reward.clone();
        completed.is_claimed = true;
        assert_eq!(
            super::channel_drop_target(&[completed], &campaigns, &excluded, now),
            (false, None)
        );
        assert!(super::channel_drop_target(
            std::slice::from_ref(&reward),
            &campaigns,
            &excluded,
            now
        )
        .1
        .is_some());
        let blocked = std::collections::HashSet::from(["restricted".to_string()]);
        assert_eq!(
            super::channel_drop_target(std::slice::from_ref(&reward), &campaigns, &blocked, now),
            (false, None)
        );
        let mut expired = reward.clone();
        expired.ends_at = Some(now);
        assert_eq!(
            super::channel_drop_target(&[expired], &campaigns, &excluded, now),
            (false, None)
        );
        let mut locked = reward;
        locked.prerequisites_met = Some(false);
        assert_eq!(
            super::channel_drop_target(&[locked.clone()], &campaigns, &excluded, now),
            (false, None)
        );
        locked.ends_at = None;
        assert_eq!(
            super::channel_drop_target(std::slice::from_ref(&locked), &campaigns, &excluded, now),
            (false, None)
        );
        locked.prerequisites_met = None;
        assert_eq!(
            super::channel_drop_target(&[locked], &campaigns, &excluded, now),
            (true, None)
        );
    }

    #[test]
    fn deadline_target_requires_feasible_earned_prerequisites_and_no_subscription() {
        use tm_domain::OffsetDateTime;
        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let mut drop = tm_twitch::InventoryDrop {
            starts_at: Some(now - std::time::Duration::from_secs(3600)),
            ends_at: Some(now + std::time::Duration::from_secs(1200)),
            required_minutes_watched: 30,
            current_minutes_watched: 10,
            prerequisites_met: Some(true),
            ..Default::default()
        };
        assert_eq!(
            super::watch_target(&drop, now).unwrap().remaining_minutes,
            20
        );
        assert!(!super::drop_is_claimable(&drop));
        drop.ends_at = Some(now + std::time::Duration::from_secs(1140));
        assert!(super::watch_target(&drop, now).is_none());
        drop.ends_at = Some(now + std::time::Duration::from_secs(3600));
        drop.prerequisites_met = Some(false);
        assert!(super::watch_target(&drop, now).is_none());
        drop.prerequisites_met = Some(true);
        drop.subscription_required = true;
        assert!(super::watch_target(&drop, now).is_none());
        drop.subscription_required = false;
        drop.is_claimed = true;
        assert!(super::watch_target(&drop, now).is_none());
        drop.is_claimed = false;
        drop.ends_at = None;
        assert!(super::watch_target(&drop, now).is_none());
    }

    #[test]
    fn coordinator_deduplicates_in_flight_claims_and_releases_after_completion() {
        let coordinator = DropClaimCoordinator::default();
        let mut lease = coordinator.begin("drop-1").expect("first claim owns lease");
        assert!(coordinator.begin("drop-1").is_none());
        lease.complete();
        drop(lease);
        assert!(coordinator.begin("drop-1").is_none());
        coordinator.confirm("drop-1");
        assert!(coordinator.begin("drop-1").is_none());
    }

    #[test]
    fn coordinator_does_not_resend_an_accepted_claim() {
        // A freshly booted host has no instant that far in the past.
        let Some(accepted) =
            std::time::Instant::now().checked_sub(std::time::Duration::from_secs(2 * 24 * 60 * 60))
        else {
            return;
        };
        let coordinator = DropClaimCoordinator::default();
        coordinator
            .state
            .lock()
            .expect("claim state")
            .completed
            .insert(String::from("drop-1"), accepted);
        assert!(coordinator.begin("drop-1").is_none());
    }

    #[test]
    fn coordinator_holds_unknown_outcome_until_reconciled() {
        let coordinator = DropClaimCoordinator::default();
        let lease = coordinator.begin("drop-unknown").expect("claim owns lease");
        coordinator.mark_unknown("drop-unknown");
        drop(lease);
        assert!(coordinator.begin("drop-unknown").is_none());
        coordinator.confirm("drop-unknown");
        assert!(coordinator.begin("drop-unknown").is_none());
    }

    #[test]
    fn coordinator_marks_an_aborted_claim_unknown() {
        let coordinator = DropClaimCoordinator::default();
        drop(coordinator.begin("drop-aborted").expect("claim owns lease"));
        assert!(coordinator.begin("drop-aborted").is_none());
    }

    #[test]
    fn drop_preferences_rank_and_exclude_campaigns_and_rewards() {
        use std::collections::HashSet;
        use tm_config::DropPreferences;
        use tm_domain::OffsetDateTime;

        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let make_drop =
            |cid: &str, cname: &str, rname: &str, ends_in_secs: u64| tm_twitch::InventoryDrop {
                campaign_id: cid.into(),
                campaign_name: cname.into(),
                reward_name: rname.into(),
                starts_at: Some(now - Duration::from_secs(60)),
                ends_at: Some(now + Duration::from_secs(ends_in_secs)),
                required_minutes_watched: 60,
                current_minutes_watched: 10,
                prerequisites_met: Some(true),
                ..Default::default()
            };
        let d1 = make_drop("c1", "Alpha Event", "Crate", 3600);
        let d2 = make_drop("c2", "Beta Event", "Rare Hat", 7200);
        let d3 = make_drop("c3", "Blocked Event", "Sticker", 3600);

        let prefs = DropPreferences {
            campaign_priority: vec![String::from("id:c2")],
            reward_priority: vec![String::from("rare hat")],
            campaign_exclude: vec![String::from("blocked event")],
            reward_exclude: vec![String::from("crate")],
        };

        let snapshot = tm_twitch::InventorySnapshot {
            drops: vec![d1.clone(), d2.clone(), d3.clone()],
            ..Default::default()
        };
        let excluded = super::preference_excluded_campaign_ids(&snapshot, &[], &prefs);
        assert!(excluded.contains("c3"), "excluded by campaign name");
        assert!(excluded.contains("c1"), "all rewards excluded");
        assert!(!excluded.contains("c2"));

        let (eligible, target) = super::channel_drop_target_with_preferences(
            &[d1, d2, d3],
            &["c1".into(), "c2".into(), "c3".into()],
            &HashSet::new(),
            &prefs,
            now,
        );
        assert!(eligible);
        let target = target.expect("target");
        assert_eq!(target.rank, 0);
    }

    #[test]
    fn per_campaign_bench_is_scoped_and_resets_on_inventory_progress() {
        let coordinator = DropClaimCoordinator::default();
        let start = Instant::now();
        let at = |mins: u64| start + Duration::from_secs(mins * 60);

        for step in 0..=4 {
            coordinator.stall_check_due("chan-1", at(step * 5));
            let res = coordinator.observe_drop_session_for_campaign(
                "chan-1",
                Some("camp-a"),
                None,
                at(step * 5),
            );
            if step < 4 {
                assert!(res.is_none());
            } else {
                assert_eq!(res, Some((1, true)));
            }
        }
        assert!(coordinator.is_benched_for_campaign("chan-1", "camp-a", at(25)));
        assert!(!coordinator.is_benched_for_campaign("chan-1", "camp-b", at(25)));
        let status = coordinator.benched_status(at(25));
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].strikes, 1);
        assert!(status[0].campaign.is_some());

        // Inventory progress on camp-a (from any channel) clears strike escalation.
        let inv1 = [tm_twitch::InventoryDrop {
            campaign_id: "camp-a".into(),
            current_minutes_watched: 5,
            ..Default::default()
        }];
        coordinator.observe_inventory_progress(&inv1);
        let inv2 = [tm_twitch::InventoryDrop {
            campaign_id: "camp-a".into(),
            current_minutes_watched: 10,
            ..Default::default()
        }];
        coordinator.observe_inventory_progress(&inv2);
        // After cooldown expires, next stall starts back at strike 1.
        for step in 0..=4 {
            let t = at(60 + step * 5);
            coordinator.stall_check_due("chan-1", t);
            let res =
                coordinator.observe_drop_session_for_campaign("chan-1", Some("camp-a"), None, t);
            if step == 4 {
                assert_eq!(res, Some((1, true)));
            }
        }
    }

    #[test]
    fn precondition_chains_and_unfinishable_drops_skip_dead_timers() {
        use std::collections::HashSet;
        use tm_config::{DropAccountLink, DropPreferences};
        use tm_domain::OffsetDateTime;

        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let make = |id: &str, camp: &str, name: &str, req: i64, cur: i64, ends_secs: u64| {
            tm_twitch::InventoryDrop {
                id: id.into(),
                campaign_id: camp.into(),
                campaign_name: camp.into(),
                drop_instance_id: format!("inst-{id}"),
                reward_name: name.into(),
                starts_at: Some(now - Duration::from_secs(600)),
                ends_at: Some(now + Duration::from_secs(ends_secs)),
                required_minutes_watched: req,
                current_minutes_watched: cur,
                prerequisites_met: Some(true),
                ..Default::default()
            }
        };

        // Drop A is complete & unclaimed; Drop B depends on Drop A.
        let drop_a_ready = make("a", "c-ready", "Tier 1", 30, 30, 7200);
        let mut drop_b_waiting = make("b", "c-ready", "Tier 2", 60, 0, 7200);
        drop_b_waiting.prerequisites_met = None;
        drop_b_waiting.precondition_ids = vec!["a".into()];
        let (eligible, target, _) = super::channel_drop_target_with_campaign(
            &[drop_a_ready.clone(), drop_b_waiting.clone()],
            &["c-ready".into()],
            &HashSet::new(),
            &DropPreferences::default(),
            now,
        );
        assert!(!eligible);
        assert!(target.is_none());

        // Drop C needs 40m (feasible in 60m); Drop D depends on C and needs 40m
        // (chain needs 80m > 60m left -> unfinishable!).
        let drop_c = make("c", "c-chain", "Part 1", 40, 0, 3600);
        let mut drop_d = make("d", "c-chain", "Part 2", 40, 0, 3600);
        drop_d.prerequisites_met = Some(false);
        drop_d.precondition_ids = vec!["c".into()];

        // Drop E requires sub; Drop F depends on E -> permanently blocked!
        let mut drop_e_sub = make("e", "c-blocked", "Sub Only", 15, 0, 7200);
        drop_e_sub.subscription_required = true;
        let mut drop_f_blocked = make("f", "c-blocked", "Locked Followup", 15, 0, 7200);
        drop_f_blocked.prerequisites_met = None;
        drop_f_blocked.precondition_ids = vec!["e".into()];
        let (blocked_eligible, _, _) = super::channel_drop_target_with_campaign(
            &[drop_e_sub.clone(), drop_f_blocked.clone()],
            &["c-blocked".into()],
            &HashSet::new(),
            &DropPreferences::default(),
            now,
        );
        assert!(!blocked_eligible);

        let snapshot = tm_twitch::InventorySnapshot {
            drops: vec![
                drop_a_ready,
                drop_b_waiting,
                drop_c,
                drop_d,
                drop_e_sub,
                drop_f_blocked,
            ],
            ..Default::default()
        };
        let report = super::analyze_drop_diagnostics(
            &snapshot,
            &[],
            &HashSet::new(),
            DropAccountLink::Linked,
            &DropPreferences::default(),
            false,
            now,
        );
        assert_eq!(report.status.precondition_ready_to_claim, 1);
        assert_eq!(report.status.precondition_blocked, 1);
        assert_eq!(report.status.unfinishable, 1);
    }

    #[test]
    fn unlinked_account_diagnostics_warn_only_on_relevant_campaigns() {
        use std::collections::HashSet;
        use tm_config::{DropAccountLink, DropPreferences};
        use tm_domain::OffsetDateTime;

        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let unlinked_camp = |id: &str, name: &str| tm_twitch::DropCatalogCampaign {
            id: Some(id.into()),
            name: Some(name.into()),
            game: None,
            status: Some("ACTIVE".into()),
            self_data: Some(tm_twitch::DropCampaignSelf {
                is_account_connected: Some(false),
            }),
            account_link_url: Some("https://example.invalid/link".into()),
        };
        let snapshot = tm_twitch::InventorySnapshot {
            unlinked_campaign_ids: vec!["c-unlinked-inv".into()],
            ..Default::default()
        };
        let catalog = vec![
            unlinked_camp("c-unlinked-offered", "Offered Unlinked"),
            unlinked_camp("c-unlinked-noise", "Random Game"),
        ];
        let offered = HashSet::from([String::from("c-unlinked-offered")]);
        let report = super::analyze_drop_diagnostics(
            &snapshot,
            &catalog,
            &offered,
            DropAccountLink::Linked,
            &DropPreferences::default(),
            false,
            now,
        );
        assert_eq!(report.status.unlinked_skipped, 2);
        assert_eq!(report.status.unlinked_farming, 0);
        assert!(!report
            .warnings
            .iter()
            .any(|w| w.key.contains("c-unlinked-noise")));

        let anon = super::analyze_drop_diagnostics(
            &snapshot,
            &catalog,
            &offered,
            DropAccountLink::All,
            &DropPreferences::default(),
            true,
            now,
        );
        assert_eq!(anon.status.unlinked_farming, 2);
        assert!(anon
            .warnings
            .iter()
            .all(|w| !w.message.contains("Offered Unlinked")));
    }

    #[test]
    fn shared_ancestors_and_sibling_prerequisites_use_dag_critical_path() {
        use std::collections::HashSet;
        use tm_config::{DropAccountLink, DropPreferences};
        use tm_domain::OffsetDateTime;

        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let make = |id: &str, camp: &str, req: i64, cur: i64, ends_mins: u64, prereqs: &[&str]| {
            tm_twitch::InventoryDrop {
                id: id.into(),
                campaign_id: camp.into(),
                campaign_name: camp.into(),
                reward_name: id.into(),
                starts_at: Some(now - Duration::from_secs(600)),
                ends_at: Some(now + Duration::from_secs(ends_mins * 60)),
                required_minutes_watched: req,
                current_minutes_watched: cur,
                prerequisites_met: Some(prereqs.is_empty()),
                precondition_ids: prereqs.iter().map(|s| (*s).to_string()).collect(),
                ..Default::default()
            }
        };

        // Transitive DAG: T3 lists [T1, T2] where T2 lists [T1] — NOT a cycle!
        let t1 = make("t1", "dag", 30, 10, 300, &[]);
        let t2 = make("t2", "dag", 30, 0, 300, &["t1"]);
        let t3 = make("t3", "dag", 30, 0, 300, &["t1", "t2"]);

        // Sibling prerequisites: A (60m) and B (60m) progress concurrently, D needs 30m
        // -> critical path is 60 + 30 = 90m <= 100m remaining (feasible!).
        let a = make("a", "sib", 60, 0, 100, &[]);
        let b = make("b", "sib", 60, 0, 100, &[]);
        let d = make("d", "sib", 30, 0, 100, &["a", "b"]);

        let snapshot = tm_twitch::InventorySnapshot {
            drops: vec![t1, t2, t3, a, b, d],
            ..Default::default()
        };
        let report = super::analyze_drop_diagnostics(
            &snapshot,
            &[],
            &HashSet::new(),
            DropAccountLink::Linked,
            &DropPreferences::default(),
            false,
            now,
        );
        assert_eq!(report.status.precondition_blocked, 0);
        assert_eq!(report.status.unfinishable, 0);

        // Diagnostic alert reconciliation drops resolved keys and re-alerts if they recur.
        let coordinator = DropClaimCoordinator::default();
        let w = || super::DropDiagnosticWarning {
            key: "unlinked:camp-1".into(),
            error_class: "drop-account-unlinked",
            message: "msg".into(),
        };
        assert_eq!(coordinator.take_new_diagnostic_warnings(vec![w()]).len(), 1);
        assert_eq!(coordinator.take_new_diagnostic_warnings(vec![w()]).len(), 0);
        // Condition clears:
        assert_eq!(coordinator.take_new_diagnostic_warnings(vec![]).len(), 0);
        // Condition recurs -> notifies again:
        assert_eq!(coordinator.take_new_diagnostic_warnings(vec![w()]).len(), 1);
    }
}
