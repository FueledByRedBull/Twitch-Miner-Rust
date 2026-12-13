use std::fmt::Write as _;
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard};
use std::time::Duration;

use anyhow::Result;
use tm_config::{AppPaths, ConfigFile};
use tm_domain::{format_channel_points, format_drop_progress, progress_percent, Streamer};
use tm_irc::{ChatEventKind, ChatLogger};
use tm_net::NetworkPolicy;
use tm_observability::{
    discord_message, new_discord_webhook, should_send_discord_event, Anonymizer, DiscordClient,
    DiscordSettings, Event as DiscordEvent,
};
use tm_twitch::InventoryDrop;

use crate::alarms::DailyReport;
use crate::ledger::{LedgerHandle, LedgerRecord};

const DISCORD_RATE_LIMIT_RETRIES: u32 = 2;
const DISCORD_MAX_RETRY_WAIT: Duration = Duration::from_secs(30);

/// The settings a config reload replaces. Every clone of [`AppObservability`] shares one
/// copy, so a reload is visible to all of them at once.
#[derive(Clone, Default)]
struct LiveSettings {
    discord: Option<tm_observability::DiscordWebhook>,
    webhook: Option<tm_observability::DiscordWebhook>,
    emoji: bool,
    show_claimed_bonus: bool,
    show_game: bool,
}

#[derive(Clone)]
pub(crate) struct AppObservability {
    live: Arc<RwLock<LiveSettings>>,
    pub(crate) discord_client: DiscordClient,
    anonymizer: Arc<Mutex<Anonymizer>>,
    anonymize_logs: bool,
    pending_tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    notification_slots: Arc<tokio::sync::Semaphore>,
    timezone: Option<tm_observability::Timezone>,
    ledger: Option<LedgerHandle>,
    account_label: Option<String>,
    web_events: Option<tokio::sync::broadcast::Sender<tm_web::WebEvent>>,
}

#[derive(Clone, Default)]
// These independent presentation/privacy flags mirror config fields. Named fields avoid
// positional-boolean mistakes without inventing enums for simple on/off policy.
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct AppObservabilitySettings {
    pub(crate) anonymize_logs: bool,
    pub(crate) emoji: bool,
    pub(crate) show_claimed_bonus: bool,
    pub(crate) show_game: bool,
    pub(crate) timezone: Option<tm_observability::Timezone>,
}

impl AppObservability {
    pub(crate) fn new(
        discord: Option<tm_observability::DiscordWebhook>,
        discord_client: DiscordClient,
        settings: AppObservabilitySettings,
    ) -> Self {
        Self {
            live: Arc::new(RwLock::new(LiveSettings {
                discord,
                webhook: None,
                emoji: settings.emoji,
                show_claimed_bonus: settings.show_claimed_bonus,
                show_game: settings.show_game,
            })),
            discord_client,
            anonymizer: Arc::new(Mutex::new(Anonymizer::new(settings.anonymize_logs))),
            anonymize_logs: settings.anonymize_logs,
            pending_tasks: Arc::new(Mutex::new(Vec::new())),
            notification_slots: Arc::new(tokio::sync::Semaphore::new(128)),
            timezone: settings.timezone,
            ledger: None,
            account_label: None,
            web_events: None,
        }
    }

    pub(crate) fn with_account_label(mut self, label: impl Into<String>) -> Self {
        self.account_label = Some(label.into());
        self
    }

    pub(crate) fn with_web_events(
        mut self,
        tx: tokio::sync::broadcast::Sender<tm_web::WebEvent>,
    ) -> Self {
        self.web_events = Some(tx);
        self
    }

    #[must_use]
    pub(crate) fn with_ledger(mut self, ledger: LedgerHandle) -> Self {
        self.ledger = Some(ledger);
        self
    }

    #[must_use]
    pub(crate) fn with_webhook(self, webhook: Option<tm_observability::DiscordWebhook>) -> Self {
        self.write_live().webhook = webhook;
        self
    }

    /// Replaces the notifier targets and filters and the presentation flags that a
    /// config reload may change, for this handle and every clone of it.
    pub(crate) fn apply_live_config(&self, config: &ConfigFile) {
        *self.write_live() = live_settings(config);
    }

    pub(crate) fn show_claimed_bonus(&self) -> bool {
        self.live().show_claimed_bonus
    }

    pub(crate) fn anonymize_logs(&self) -> bool {
        self.anonymize_logs
    }

    fn live(&self) -> RwLockReadGuard<'_, LiveSettings> {
        self.live
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_live(&self) -> std::sync::RwLockWriteGuard<'_, LiveSettings> {
        self.live
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn streamer_name(&self, streamer: &Streamer) -> String {
        let mut anonymizer = self.lock_anonymizer();
        anonymizer.streamer_name(streamer)
    }

    fn anonymized(&self) -> bool {
        self.lock_anonymizer().enabled()
    }

    pub(crate) fn streamer_label(&self, streamer: &Streamer) -> String {
        let mut anonymizer = self.lock_anonymizer();
        let username = anonymizer.streamer_name(streamer);
        let channel_id = if anonymizer.enabled() {
            "[hidden]"
        } else {
            streamer.channel_id.as_str()
        };
        let channel_points = anonymizer.pseudo_channel_points(streamer);
        format!(
            "Streamer(username={username}, channel_id={channel_id}, channel_points={channel_points})"
        )
    }

    fn decorate(&self, emoji: &str, message: String) -> String {
        if self.live().emoji {
            format!("{emoji} {message}")
        } else {
            message
        }
    }

    fn lock_anonymizer(&self) -> MutexGuard<'_, Anonymizer> {
        match self.anonymizer.lock() {
            Ok(anonymizer) => anonymizer,
            Err(poisoned) => {
                tracing::warn!("anonymizer lock poisoned");
                poisoned.into_inner()
            }
        }
    }

    pub(crate) fn online_message(&self, streamer: &Streamer) -> String {
        let mut message = format!("{} is Online!", self.streamer_label(streamer));
        if self.live().show_game {
            if let Some(game_name) = streamer_game_name(streamer) {
                message.push_str(" | Playing: ");
                message.push_str(&game_name);
            }
        }
        self.append_streak_context(&mut message, streamer);
        self.decorate("🥳", message)
    }

    pub(crate) fn offline_message(&self, streamer: &Streamer) -> String {
        let mut message = format!("{} is Offline!", self.streamer_label(streamer));
        self.append_streak_context(&mut message, streamer);
        self.decorate("😴", message)
    }

    fn append_streak_context(&self, message: &mut String, streamer: &Streamer) {
        let Some(stream) = streamer.stream.as_ref() else {
            return;
        };
        message.push_str(if stream.watch_streak_missing {
            " | streak missing true"
        } else {
            " | streak missing false"
        });
        if let Some(count) = stream.watch_streak_count {
            let _ = write!(message, " | streak length {count}");
        }
        if self.anonymized() {
            return;
        }
        for (label, value) in [
            ("expires at", stream.watch_streak_expires_at),
            ("observed online at", stream.stream_up_at),
            ("streak resolved at", stream.watch_streak_resolved_at),
        ] {
            if let Some(value) = value {
                let value = tm_observability::format_timestamp(
                    value.into(),
                    self.timezone.as_ref(),
                    "%Y-%m-%d %H:%M:%S %:z",
                );
                let _ = write!(message, " | {label} {value}");
            }
        }
    }

    pub(crate) fn game_change_message(
        &self,
        streamer: &Streamer,
        previous: &str,
        current: &str,
    ) -> Option<String> {
        if !self.live().show_game {
            return None;
        }
        let previous = previous.trim();
        let current = current.trim();
        if previous.is_empty() || current.is_empty() || previous.eq_ignore_ascii_case(current) {
            return None;
        }
        Some(self.decorate(
            "🎮",
            format!("{} now playing: {}!", self.streamer_name(streamer), current),
        ))
    }

    pub(crate) fn points_earned_message(
        &self,
        streamer: &Streamer,
        earned: i64,
        reason: &str,
    ) -> String {
        let reason = reason.trim().to_uppercase();
        let mut message = format!(
            "{} {} - Reason: {}",
            signed_points(earned),
            self.streamer_label(streamer),
            reason
        );
        if self.live().show_game && reason == "WATCH" {
            if let Some(game_name) = streamer_game_name(streamer) {
                message.push_str(" | Game: ");
                message.push_str(&game_name);
            }
        }
        self.decorate("🚀", message)
    }

    /// Appends an accepted reward to the earnings ledger, when one is running.
    pub(crate) fn record_reward(
        &self,
        streamer: &Streamer,
        earned: i64,
        reason: &str,
        balance: i64,
    ) {
        let Some(ledger) = self.ledger.as_ref() else {
            return;
        };
        let now = u64::try_from(crate::utilities::time_now().unix_timestamp()).unwrap_or_default();
        ledger.record(LedgerRecord::new(
            now,
            &streamer.channel_id,
            &streamer.username,
            reason,
            earned,
            (balance > 0).then_some(balance),
            streamer_game_name(streamer),
        ));
    }

    pub(crate) fn earnings_stall_message(
        &self,
        window_points: i64,
        rate: f64,
        baseline: f64,
        from_history: bool,
    ) -> String {
        let source = if from_history {
            "your last 14 days"
        } else {
            "the default for the watched slots"
        };
        self.decorate(
            "📉",
            format!(
                "Points earnings stalled: {window_points} points in the last 2 hours ({rate:.0}/hour), below 40% of the usual {baseline:.0}/hour ({source})"
            ),
        )
    }

    pub(crate) fn earnings_recovered_message(
        &self,
        window_points: i64,
        rate: f64,
        baseline: f64,
    ) -> String {
        self.decorate(
            "📈",
            format!(
                "Points earnings recovered: {window_points} points in the last 2 hours ({rate:.0}/hour) against a usual {baseline:.0}/hour"
            ),
        )
    }

    pub(crate) fn config_reload_message(&self, line: &str) -> String {
        self.decorate("🔄", line.to_string())
    }

    /// The one message that skips anonymization, for the URL and the code only:
    /// the login cannot be finished without them, and nothing else in it
    /// identifies the account.
    pub(crate) fn device_login_message(
        &self,
        verification_uri: &str,
        user_code: &str,
        expires_in: Duration,
    ) -> String {
        let prefix = self
            .account_label
            .as_deref()
            .map(|label| format!("[account {label}] "))
            .unwrap_or_default();
        self.decorate(
            "🔑",
            format!(
                "{prefix}Twitch device login needed: open {verification_uri} and enter code {user_code}. The code expires in {} minutes.",
                expires_in.as_secs() / 60
            ),
        )
    }

    pub(crate) fn drops_stall_message(&self) -> String {
        self.decorate(
            "📦",
            String::from(
                "Drops stalled: a Drop channel has been watched for 3 hours and no Drop minutes advanced",
            ),
        )
    }

    pub(crate) fn drops_recovered_message(&self) -> String {
        self.decorate("📦", String::from("Drop minutes are advancing again"))
    }

    pub(crate) fn daily_report_message(
        &self,
        report: &DailyReport,
        drop_minutes: Option<i64>,
    ) -> String {
        let reasons = report
            .by_reason
            .iter()
            .map(|(reason, points)| format!("{reason} {points}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut message = format!(
            "Daily report for {}: {} points from {} rewards ({reasons})",
            report.label, report.total_points, report.rewards
        );
        if !report.top_channels.is_empty() {
            let mut anonymizer = self.lock_anonymizer();
            let channels = report
                .top_channels
                .iter()
                .map(|(channel, points)| format!("{} {points}", anonymizer.name(channel)))
                .collect::<Vec<_>>()
                .join(", ");
            let _ = write!(message, " | Top channels: {channels}");
        }
        if let Some(minutes) = drop_minutes {
            let _ = write!(message, " | Unclaimed Drop minutes in inventory: {minutes}");
        }
        self.decorate("🗓", message)
    }

    pub(crate) fn join_raid_message(&self, from: &str, target_login: &str) -> String {
        let from = one_line(from);
        let target_login = {
            let mut anonymizer = self.lock_anonymizer();
            anonymizer.name(&one_line(target_login))
        };
        self.decorate("🎭", format!("Joining raid from {from} to {target_login}"))
    }

    pub(crate) fn prediction_label(&self, event: &tm_domain::PredictionEvent) -> String {
        let anonymize = self.lock_anonymizer().enabled();
        let event_id = if anonymize {
            "[hidden]"
        } else {
            event.event_id.as_str()
        };
        let title = if anonymize {
            "[hidden]".to_string()
        } else {
            one_line(&event.title)
        };
        format!("EventPrediction(event_id={event_id}, title=\"{title}\")")
    }

    pub(crate) fn prediction_wait_message(
        &self,
        event: &tm_domain::PredictionEvent,
        wait: Duration,
    ) -> String {
        self.decorate(
            "⏰",
            format!(
                "Place the bet after: {:.2}s for: {}",
                wait.as_secs_f64(),
                self.prediction_label(event)
            ),
        )
    }

    pub(crate) fn prediction_start_message(&self, event: &tm_domain::PredictionEvent) -> String {
        self.decorate(
            "🍀",
            format!(
                "Going to complete bet for {} owned by {}",
                self.prediction_label(event),
                self.streamer_label(&event.streamer)
            ),
        )
    }

    pub(crate) fn prediction_placed_message(
        &self,
        event: &tm_domain::PredictionEvent,
        decision: &tm_domain::PredictionDecision,
    ) -> String {
        let outcome = event.decision_outcome();
        let outcome_label = outcome.map_or_else(
            || event.decision_label(),
            |outcome| {
                format!(
                    "{} ({}), Points: {}, Users: {} ({:.2}%), Odds: {:.2} ({:.2}%)",
                    one_line(&outcome.title),
                    outcome.color.to_uppercase(),
                    format_channel_points(outcome.total_points),
                    format_channel_points(outcome.total_users),
                    outcome.percentage_users,
                    outcome.odds,
                    outcome.odds_percentage
                )
            },
        );
        self.decorate(
            "🍀",
            format!(
                "Place {} channel points on: {outcome_label}",
                format_channel_points(decision.amount)
            ),
        )
    }

    pub(crate) fn prediction_result_message(
        &self,
        event_id: &str,
        title: &str,
        result: &str,
    ) -> String {
        let anonymize = self.lock_anonymizer().enabled();
        let event_id = if anonymize { "[hidden]" } else { event_id };
        let title = if anonymize {
            "[hidden]".to_string()
        } else {
            one_line(title)
        };
        let result = if anonymize {
            "[hidden]".to_string()
        } else {
            one_line(result)
        };
        self.decorate(
            "📊",
            format!("EventPrediction(event_id={event_id}, title=\"{title}\") - Result: {result}"),
        )
    }

    pub(crate) fn chat_presence_message(&self, join: bool, streamer_name: &str) -> String {
        let action = if join { "Join" } else { "Leave" };
        self.decorate("💬", format!("{action} IRC Chat: {streamer_name}"))
    }

    pub(crate) fn bonus_claim_message(&self, streamer: &Streamer, startup: bool) -> String {
        let prefix = if startup {
            "Claimed startup bonus"
        } else {
            "Claimed bonus"
        };
        self.decorate(
            "🎁",
            format!("{prefix} → {}", self.streamer_label(streamer)),
        )
    }

    pub(crate) fn drop_claim_message(&self, mode: &str, drop: &InventoryDrop) -> String {
        self.decorate(
            "🎁",
            format!(
                "Claimed drop → {} | Campaign: {} | Progress: {} ({}%) | Mode: {}",
                drop.reward_name,
                drop.campaign_name,
                format_drop_progress(drop.current_minutes_watched, drop.required_minutes_watched),
                progress_percent(drop.current_minutes_watched, drop.required_minutes_watched),
                mode.to_uppercase()
            ),
        )
    }

    pub(crate) fn drop_progress_message(&self, drop: &InventoryDrop) -> String {
        let hidden = self.anonymized();
        let reward = if hidden {
            "[hidden]"
        } else {
            drop.reward_name.as_str()
        };
        let campaign = if hidden {
            "[hidden]"
        } else {
            drop.campaign_name.as_str()
        };
        self.decorate(
            "📦",
            format!(
                "Drop progress → {reward} | Campaign: {campaign} | Progress: {} ({}%)",
                format_drop_progress(drop.current_minutes_watched, drop.required_minutes_watched),
                progress_percent(drop.current_minutes_watched, drop.required_minutes_watched),
            ),
        )
    }

    pub(crate) fn minute_watcher_resume_message(
        &self,
        gap: Duration,
        active_streamers: usize,
    ) -> String {
        self.decorate(
            "⏸",
            format!(
                "Minute watcher resumed after {} without activity; system sleep or OS suspension is likely ({} active streamer(s))",
                format_resume_gap(gap),
                active_streamers
            ),
        )
    }

    pub(crate) fn start_session_message(&self, session_id: &str) -> String {
        self.decorate("💣", format!("Start session: '{session_id}'"))
    }

    pub(crate) fn loading_streamers_message(&self, count: usize) -> String {
        self.decorate(
            "🤓",
            format!("Loading data for {count} streamers. Please wait ..."),
        )
    }

    pub(crate) fn loaded_streamers_message(&self, count: usize, elapsed: Duration) -> String {
        self.decorate(
            "✅",
            format!(
                "{count} Streamer loaded! ({:.1} seconds)",
                elapsed.as_secs_f64()
            ),
        )
    }

    /// Whether a configured notifier would send `event`, given its event filter.
    pub(crate) fn delivers(&self, event: DiscordEvent) -> bool {
        let live = self.live();
        let delivered = [live.discord.as_ref(), live.webhook.as_ref()]
            .into_iter()
            .flatten()
            .any(|target| should_send_discord_event(target, Some(event)));
        delivered
    }

    pub(crate) async fn send_event(&self, event: DiscordEvent, message: &str) {
        if let Some(tx) = &self.web_events {
            let _ = tx.send(tm_web::WebEvent {
                event: format!("{event:?}"),
                message: one_line(message),
                timestamp_unix: crate::utilities::unix_now_secs(),
            });
        }
        let (discord, webhook) = {
            let live = self.live();
            (live.discord.clone(), live.webhook.clone())
        };
        send_discord_event(discord.as_ref(), &self.discord_client, event, message).await;
        send_webhook_event(webhook.as_ref(), &self.discord_client, event, message).await;
    }

    pub(crate) fn spawn_event(&self, event: DiscordEvent, message: String) {
        let Ok(permit) = self.notification_slots.clone().try_acquire_owned() else {
            tracing::warn!(
                task = "observability",
                error_class = "notification-queue-full",
                "dropping notification because the bounded queue is full"
            );
            return;
        };
        let this = self.clone();
        let task = tokio::spawn(async move {
            let _permit = permit;
            this.send_event(event, &message).await;
        });
        self.track_task(task);
    }

    pub(crate) fn track_task(&self, task: tokio::task::JoinHandle<()>) {
        match self.pending_tasks.lock() {
            Ok(mut pending) => {
                pending.retain(|task| !task.is_finished());
                pending.push(task);
            }
            Err(poisoned) => {
                tracing::warn!("observability task list lock poisoned");
                let mut pending = poisoned.into_inner();
                pending.retain(|task| !task.is_finished());
                pending.push(task);
            }
        }
    }

    pub(crate) async fn shutdown_pending_tasks(&self) {
        let tasks = match self.pending_tasks.lock() {
            Ok(mut pending) => std::mem::take(&mut *pending),
            Err(poisoned) => {
                tracing::warn!("observability task list lock poisoned");
                let mut pending = poisoned.into_inner();
                std::mem::take(&mut *pending)
            }
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        for task in tasks {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            await_observability_task(task, remaining).await;
        }
    }
}

async fn await_observability_task(mut task: tokio::task::JoinHandle<()>, grace: Duration) {
    match tokio::time::timeout(grace, &mut task).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::warn!(%error, "observability task failed while stopping");
        }
        Err(_) => {
            tracing::warn!("observability task exceeded grace period; aborting");
            task.abort();
            let _ = task.await;
        }
    }
}

fn live_settings(config: &ConfigFile) -> LiveSettings {
    LiveSettings {
        discord: new_discord_webhook(&DiscordSettings {
            webhook_api: config.discord.webhook_api.clone(),
            events: config.discord.events.clone(),
        }),
        webhook: new_discord_webhook(&DiscordSettings {
            webhook_api: config.webhook.url.clone(),
            events: config.webhook.events.clone(),
        }),
        emoji: config.emojis,
        show_claimed_bonus: config.show_claimed_bonus_msg,
        show_game: config.show_game,
    }
}

/// The startup warning for `notify_device_login` when no notifier would send it.
pub(crate) fn device_login_delivery_warning(
    config: &ConfigFile,
    observability: &AppObservability,
) -> Option<&'static str> {
    (config.notify_device_login && !observability.delivers(DiscordEvent::DeviceLogin)).then_some(
        "notify_device_login is enabled but no configured notifier delivers DEVICE_LOGIN; configure discord or webhook and allow DEVICE_LOGIN in its events",
    )
}

pub(crate) fn build_observability(
    config: &ConfigFile,
    network: &NetworkPolicy,
) -> Result<AppObservability> {
    let live = live_settings(config);
    let discord_client = DiscordClient::with_client(
        network
            .http_client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()?,
    );
    Ok(AppObservability::new(
        live.discord,
        discord_client,
        AppObservabilitySettings {
            anonymize_logs: config.privacy.anonymize_logs,
            emoji: config.emojis,
            show_claimed_bonus: config.show_claimed_bonus_msg,
            show_game: config.show_game,
            timezone: config
                .timezone
                .as_deref()
                .and_then(tm_observability::parse_timezone),
        },
    )
    .with_webhook(live.webhook))
}

pub(crate) async fn log_startup(
    requested_paths: &AppPaths,
    active_paths: &AppPaths,
    summary: &tm_runtime::RuntimeSummary,
    session_id: &str,
    observability: &AppObservability,
) {
    tracing::debug!(
        session_id = %session_id,
        work_dir = %active_paths.work_dir.display(),
        config_path = %active_paths.config_path.display(),
        configured_streamers = summary.configured_streamers,
        follower_mode = summary.follower_mode,
        "bootstrap complete"
    );
    observability.spawn_event(
        DiscordEvent::Startup,
        format!(
            "Start session: '{}' | configured_streamers={} follower_mode={}",
            session_id, summary.configured_streamers, summary.follower_mode
        ),
    );
    if active_paths.config_path != requested_paths.config_path {
        tracing::info!(
            requested_config_path = %requested_paths.config_path.display(),
            active_config_path = %active_paths.config_path.display(),
            "using fallback user config directory"
        );
    }
}

pub(crate) fn log_session_summary(
    summary: &tm_runtime::SessionSummary,
    session_id: &str,
    log_path: Option<&std::path::Path>,
    observability: &AppObservability,
) {
    tracing::info!(
        operation = "run",
        report_line = true,
        "{}",
        observability.decorate("🛑", format!("End session '{session_id}'"))
    );
    if let Some(log_path) = log_path {
        let log_path = privacy_safe_log_path(observability.anonymized(), log_path);
        tracing::info!(
            operation = "run",
            report_line = true,
            "{}",
            observability.decorate("📄", format!("Logs file: {log_path}"))
        );
    }
    tracing::info!(
        operation = "run",
        report_line = true,
        "{}",
        observability.decorate("⌛", format!("Duration {}", summary.duration))
    );

    for prediction in &summary.predictions {
        let mut lines = vec![
            observability.decorate("📊", prediction.bet_settings_line.clone()),
            observability.decorate("📊", prediction.event_line.clone()),
            format!("\t\t{}", prediction.streamer_line),
            format!("\t\t{}", prediction.bet_line),
        ];
        lines.extend(
            prediction
                .outcome_lines
                .iter()
                .map(|line| format!("\t\t{line}")),
        );
        lines.push(format!("\t\t{}", prediction.result_line));
        tracing::info!(
            operation = "prediction_report",
            report_line = true,
            "{}",
            lines.join("\n")
        );
    }

    tracing::info!(
        operation = "run",
        report_line = true,
        "{}",
        observability.decorate("📊", summary.total_points_line.clone())
    );
    for streamer in &summary.streamers {
        let streamer_line = format!(
            "Streamer(username={}, channel_id={}, channel_points={}), {}",
            streamer.username,
            streamer.channel_id,
            streamer.current_points,
            streamer.total_points_line
        );
        let history = if streamer.history_lines.is_empty() {
            String::from("No point history")
        } else {
            streamer.history_lines.join(", ")
        };
        tracing::info!(
            operation = "session_report",
            report_line = true,
            "{}\n{}",
            observability.decorate("🤖", streamer_line),
            observability.decorate("💰", history)
        );
    }
}

pub(crate) async fn send_discord_event(
    discord: Option<&tm_observability::DiscordWebhook>,
    client: &DiscordClient,
    event: DiscordEvent,
    message: &str,
) {
    let Some(discord) = discord else {
        return;
    };
    let Some(message) = discord_message(discord, message, Some(event)) else {
        return;
    };
    let mut attempts_left = DISCORD_RATE_LIMIT_RETRIES;
    loop {
        match client.send(&discord.webhook_api, &message).await {
            Ok(()) => return,
            Err(tm_observability::ObservabilityError::DiscordRateLimited { retry_after })
                if attempts_left > 0 && retry_after <= DISCORD_MAX_RETRY_WAIT =>
            {
                attempts_left -= 1;
                tokio::time::sleep(retry_after).await;
            }
            Err(error) => {
                let error_class = match error {
                    // The webhook is gone, so every later event fails the same way.
                    tm_observability::ObservabilityError::DiscordStatus(
                        reqwest::StatusCode::UNAUTHORIZED
                        | reqwest::StatusCode::FORBIDDEN
                        | reqwest::StatusCode::NOT_FOUND,
                    ) => "webhook-rejected",
                    tm_observability::ObservabilityError::DiscordRateLimited { .. } => {
                        "rate-limited"
                    }
                    _ => "delivery-failed",
                };
                tracing::warn!(error_class, "failed to send discord event");
                return;
            }
        }
    }
}

pub(crate) async fn send_webhook_event(
    webhook: Option<&tm_observability::DiscordWebhook>,
    client: &DiscordClient,
    event: DiscordEvent,
    message: &str,
) {
    let Some(webhook) = webhook else {
        return;
    };
    let Some(message) = discord_message(webhook, message, Some(event)) else {
        return;
    };
    if client
        .send_webhook(&webhook.webhook_api, event, &message)
        .await
        .is_err()
    {
        tracing::warn!(
            error_class = "webhook-delivery-failed",
            "failed to send webhook event"
        );
    }
}

pub(crate) fn streamer_game_name(streamer: &Streamer) -> Option<String> {
    streamer
        .stream
        .as_ref()
        .and_then(|stream| stream.game.as_ref())
        .and_then(|game| {
            game.display_name
                .as_deref()
                .or(game.name.as_deref())
                .map(str::trim)
        })
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

fn one_line(value: &str) -> String {
    value.replace(['\r', '\n', '\"'], " ").trim().to_string()
}

pub(crate) fn signed_points(amount: i64) -> String {
    let sign = if amount >= 0 { "+" } else { "-" };
    format!("{sign}{} →", format_channel_points(amount.abs()))
}

pub(crate) fn format_resume_gap(gap: Duration) -> String {
    let seconds = gap.as_secs();
    let hours = seconds / 3_600;
    let minutes = (seconds % 3_600) / 60;
    let secs = seconds % 60;
    if hours > 0 {
        format!("{hours}h {minutes}m {secs}s")
    } else if minutes > 0 {
        format!("{minutes}m {secs}s")
    } else {
        format!("{secs}s")
    }
}

pub(crate) struct TracingChatLogger {
    pub(crate) observability: AppObservability,
    pub(crate) health: crate::status::HealthTracker,
}

impl ChatLogger for TracingChatLogger {
    fn activity(&mut self) {
        self.health.success("chat");
    }

    fn printf(&mut self, message: &str) {
        let message = privacy_safe_chat_message(
            self.observability.anonymized(),
            "chat message [hidden]",
            message,
        );
        tracing::info!("{message}");
    }

    fn errorf(&mut self, message: &str) {
        let message = privacy_safe_chat_message(
            self.observability.anonymized(),
            "chat error [details hidden]",
            message,
        );
        tracing::error!("{message}");
    }

    fn emoji_eventf(&mut self, _emoji: &str, event: ChatEventKind, message: &str) {
        let message = privacy_safe_chat_message(
            self.observability.anonymized(),
            "chat mention [hidden]",
            message,
        );
        tracing::info!("{message}");
        if matches!(event, ChatEventKind::Mention) {
            self.observability
                .spawn_event(DiscordEvent::ChatMention, message);
        }
    }
}

fn privacy_safe_chat_message(anonymized: bool, redacted: &str, raw: &str) -> String {
    if anonymized {
        redacted.to_string()
    } else {
        raw.to_string()
    }
}

fn privacy_safe_log_path(anonymized: bool, path: &std::path::Path) -> String {
    if anonymized {
        String::from("[hidden]")
    } else {
        path.display().to_string()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use tm_net::NetworkPolicy;

    use super::{
        await_observability_task, build_observability, privacy_safe_chat_message,
        privacy_safe_log_path, AppObservability, AppObservabilitySettings, ConfigFile,
        DiscordEvent, TracingChatLogger,
    };
    use tm_irc::{ChatEventKind, ChatLogger};
    use tm_observability::DiscordClient;

    #[tokio::test]
    async fn webhook_posts_the_event_name_and_message_as_json() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buffer = [0_u8; 4096];
            let read = stream.read(&mut buffer).unwrap();
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .unwrap();
            String::from_utf8_lossy(&buffer[..read]).to_string()
        });
        let client = tm_observability::DiscordClient::new(Duration::from_secs(5)).unwrap();
        client
            .send_webhook(
                &format!("http://{address}/hook"),
                tm_observability::Event::DropClaim,
                "done",
            )
            .await
            .unwrap();
        let request = server.join().unwrap();
        assert!(request.contains(r#""event":"DROP_CLAIM""#));
        assert!(request.contains(r#""message":"done""#));
    }

    #[tokio::test]
    async fn discord_event_waits_out_a_rate_limit_and_retries() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for response in [
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0.01\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n",
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buffer = [0_u8; 4096];
                let _ = stream.read(&mut buffer).unwrap();
                stream.write_all(response.as_bytes()).unwrap();
            }
        });
        let webhook = tm_observability::DiscordWebhook {
            webhook_api: format!("http://{address}/hook"),
            events: vec![tm_observability::Event::DropClaim],
        };
        super::send_discord_event(
            Some(&webhook),
            &tm_observability::DiscordClient::new(Duration::from_secs(5)).unwrap(),
            tm_observability::Event::DropClaim,
            "done",
        )
        .await;
        server.join().unwrap();
    }

    fn test_observability(anonymized: bool) -> anyhow::Result<AppObservability> {
        Ok(AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1))?,
            AppObservabilitySettings {
                anonymize_logs: anonymized,
                ..AppObservabilitySettings::default()
            },
        ))
    }

    #[tokio::test]
    async fn timed_out_observability_tasks_are_aborted() {
        let task = tokio::spawn(async { std::future::pending::<()>().await });
        await_observability_task(task, std::time::Duration::ZERO).await;
    }

    #[tokio::test]
    async fn anonymized_chat_logger_does_not_retain_raw_callback_text() -> anyhow::Result<()> {
        let observability = test_observability(true)?;
        let mut logger = TracingChatLogger {
            observability: observability.clone(),
            health: crate::status::HealthTracker::default(),
        };

        assert!(observability.anonymized());
        logger.printf("secret-user at #secret-channel wrote: secret-message");
        logger.errorf("chat #secret-channel authentication failed");
        logger.emoji_eventf(
            "",
            ChatEventKind::Mention,
            "secret-user at #secret-channel wrote: secret-message",
        );
        assert_eq!(
            privacy_safe_chat_message(true, "chat message [hidden]", "secret-message"),
            "chat message [hidden]"
        );
        assert_eq!(
            privacy_safe_chat_message(false, "chat message [hidden]", "public-message"),
            "public-message"
        );
        assert_eq!(
            privacy_safe_log_path(true, std::path::Path::new("C:/Users/secret/miner.log")),
            "[hidden]"
        );
        observability.shutdown_pending_tasks().await;
        Ok(())
    }

    #[test]
    fn a_config_reload_swaps_live_settings_for_every_clone() {
        let first = build_observability(&ConfigFile::default(), &NetworkPolicy::direct()).unwrap();
        let second = first.clone();
        assert!(second.show_claimed_bonus());
        assert!(second.live().discord.is_none());
        let config = ConfigFile {
            emojis: false,
            show_claimed_bonus_msg: false,
            show_game: false,
            discord: tm_config::DiscordConfig {
                webhook_api: String::from("https://discord.com/api/webhooks/1/token"),
                events: vec![String::from("STARTUP")],
            },
            webhook: tm_config::WebhookConfig {
                url: String::from("https://ntfy.example/topic"),
                events: Vec::new(),
            },
            ..ConfigFile::default()
        };

        first.apply_live_config(&config);

        for observability in [&first, &second] {
            assert_eq!(observability.config_reload_message("x"), "x");
            assert!(!observability.show_claimed_bonus());
            let live = observability.live();
            assert!(!live.show_game);
            assert_eq!(
                live.discord.as_ref().map(|webhook| webhook.events.clone()),
                Some(vec![DiscordEvent::Startup])
            );
            assert!(live.webhook.is_some());
        }
    }

    #[test]
    fn readers_never_see_a_half_applied_reload() {
        let observability =
            build_observability(&ConfigFile::default(), &NetworkPolicy::direct()).unwrap();
        let writer = observability.clone();
        let on = ConfigFile {
            emojis: true,
            show_game: true,
            ..ConfigFile::default()
        };
        let off = ConfigFile {
            emojis: false,
            show_game: false,
            ..on.clone()
        };
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flip = {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    writer.apply_live_config(&off);
                    writer.apply_live_config(&on);
                }
            })
        };

        for _ in 0..20_000 {
            let live = observability.live();
            assert_eq!(live.emoji, live.show_game);
        }

        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        flip.join().unwrap();
    }

    #[tokio::test]
    async fn build_observability_webhook_does_not_follow_http_redirects() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let target_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let target_addr = target_listener.local_addr().unwrap();
        let target_hits = Arc::new(AtomicUsize::new(0));
        let (target_stop_tx, mut target_stop_rx) = tokio::sync::watch::channel(false);
        let target_hits_bg = Arc::clone(&target_hits);
        let target_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = target_stop_rx.changed() => {
                        if changed.is_err() || *target_stop_rx.borrow() {
                            break;
                        }
                    }
                    accepted = target_listener.accept() => {
                        if let Ok((mut stream, _)) = accepted {
                            target_hits_bg.fetch_add(1, Ordering::SeqCst);
                            let _ = stream
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                        }
                    }
                }
            }
        });

        let primary_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let primary_addr = primary_listener.local_addr().unwrap();
        let primary_hits = Arc::new(AtomicUsize::new(0));
        let primary_hits_bg = Arc::clone(&primary_hits);
        let redirect_location = format!("http://{target_addr}/redirected");
        let primary_handle = tokio::spawn(async move {
            if let Ok((mut stream, _)) = primary_listener.accept().await {
                primary_hits_bg.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0_u8; 4096];
                let _ = stream.read(&mut buf).await;
                let response = format!(
                    "HTTP/1.1 302 Found\r\nLocation: {redirect_location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        let mut config = ConfigFile::default();
        config.webhook.url = format!("http://{primary_addr}/hook");
        config.webhook.events = vec![String::from("DROP_CLAIM")];

        let observability = build_observability(&config, &NetworkPolicy::direct()).unwrap();
        observability
            .send_event(DiscordEvent::DropClaim, "redirect check")
            .await;

        let _ = primary_handle.await;
        let _ = target_stop_tx.send(true);
        let _ = target_handle.await;

        assert_eq!(primary_hits.load(Ordering::SeqCst), 1);
        assert_eq!(target_hits.load(Ordering::SeqCst), 0);
    }
}
