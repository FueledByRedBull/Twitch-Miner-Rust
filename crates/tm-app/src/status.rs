use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use tm_net::NetworkPolicy;
use tm_runtime::{RuntimeMetrics, RuntimeMetricsSnapshot};
use tm_twitch::{InventoryDrop, InventorySnapshot};

use crate::build_info;

pub(crate) const STATUS_FILE_NAME: &str = "runtime-status.json";
pub(crate) const STATUS_SCHEMA_VERSION: u8 = 6;
const MAX_HEARTBEAT_AGE_SECONDS: u64 = 120;
const MAX_CONSECUTIVE_FAILURES: u32 = 5;
pub(crate) const MAX_COUNTER_VALUE: u64 = 1_000_000_000;
const MAX_WATCH_SLOTS: usize = 2;
const MAX_WATCH_SLOT_AGE_SECONDS: u64 = 10 * 60;
const MAX_ACCOUNT_RESTARTING_SECONDS: u64 = 15 * 60;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct TaskStatus {
    pub(crate) name: String,
    pub(crate) last_success_unix: u64,
    pub(crate) last_activity_unix: u64,
    pub(crate) consecutive_failures: u32,
    pub(crate) stale_after_seconds: u64,
    pub(crate) last_error_class: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct AccountSummary {
    pub(crate) id: String,
    pub(crate) state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) heartbeat_at_unix: Option<u64>,
    pub(crate) restarts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) restarting_since_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_exit_class: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct RuntimeStatus {
    pub(crate) schema_version: u8,
    pub(crate) state: String,
    pub(crate) started_at_unix: u64,
    pub(crate) heartbeat_at_unix: u64,
    pub(crate) version: String,
    pub(crate) revision: String,
    pub(crate) target: String,
    pub(crate) tasks: Vec<TaskStatus>,
    pub(crate) counters: StatusCounters,
    pub(crate) watch_slots: Vec<WatchSlotStatus>,
    pub(crate) runtime_metrics: RuntimeMetricsSnapshot,
    pub(crate) eventsub: Option<tm_pubsub::EventSubSetupReport>,
    pub(crate) pubsub: Option<tm_pubsub::PubSubSetupReport>,
    #[serde(default)]
    pub(crate) prediction_journal: Option<crate::prediction_journal::JournalCapacity>,
    /// Absent from files written by earlier releases, and ignored by their readers, so the schema version stays.
    #[serde(default)]
    pub(crate) earnings: crate::earnings::EarningsStatus,
    /// Absent from files written by earlier releases, like `earnings`.
    #[serde(default)]
    pub(crate) config_reload: crate::reload::ConfigReloadStatus,
    /// Absent from files written by earlier releases, like `earnings`.
    #[serde(default)]
    pub(crate) network: NetworkStatus,
    /// Benched `(channel, campaign)` Drop stall cooldowns (anonymized keys only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) drops_benched: Vec<DropBenchStatus>,
    /// Aggregated Drop feasibility, account-link, and precondition warnings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) drop_diagnostics: Option<DropDiagnosticsStatus>,
    /// Status of the opt-in external Client-Integrity renewal helper and Twitch refusal metrics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) integrity_helper: Option<IntegrityHelperStatus>,
    /// Global Twitch badge/quest tracking and optional slot steering summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rewards: Option<RewardsStatus>,
    /// Per-account supervisor summaries when running in opt-in multi-account mode.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) accounts: Vec<AccountSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct DropBenchStatus {
    pub(crate) channel: String,
    pub(crate) campaign: Option<String>,
    pub(crate) until_unix: u64,
    pub(crate) strikes: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct DropDiagnosticsStatus {
    #[serde(default)]
    pub(crate) unfinishable: usize,
    #[serde(default)]
    pub(crate) unlinked_skipped: usize,
    #[serde(default)]
    pub(crate) unlinked_farming: usize,
    #[serde(default)]
    pub(crate) precondition_blocked: usize,
    #[serde(default)]
    pub(crate) precondition_ready_to_claim: usize,
}

impl DropDiagnosticsStatus {
    pub(crate) const fn is_empty(&self) -> bool {
        self.unfinishable == 0
            && self.unlinked_skipped == 0
            && self.unlinked_farming == 0
            && self.precondition_blocked == 0
            && self.precondition_ready_to_claim == 0
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct IntegrityHelperStatus {
    pub(crate) configured: bool,
    pub(crate) renewals: u64,
    #[serde(default)]
    pub(crate) refusals: u64,
    #[serde(default)]
    pub(crate) consecutive_failures: u32,
    pub(crate) last_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_error_class: Option<String>,
    pub(crate) last_run_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_refusal_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_refusal_operation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) token_expires_at_unix: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct RewardInProgressStatus {
    pub(crate) campaign_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) percent: Option<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct RewardsStatus {
    pub(crate) tracked: usize,
    pub(crate) in_progress: Vec<RewardInProgressStatus>,
    pub(crate) completed_today: u64,
    pub(crate) badges_owned: usize,
    #[serde(default)]
    pub(crate) steering_enabled: bool,
    #[serde(default)]
    pub(crate) steering_targets: usize,
}

/// Whether a proxy carries the connections, and its protocol. The address and
/// credentials are never reported.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct NetworkStatus {
    pub(crate) proxy_in_use: bool,
    pub(crate) proxy_scheme: Option<String>,
}

impl From<&NetworkPolicy> for NetworkStatus {
    fn from(policy: &NetworkPolicy) -> Self {
        let scheme = policy.proxy_scheme();
        Self {
            proxy_in_use: scheme.is_some(),
            proxy_scheme: scheme.map(|scheme| scheme.to_string()),
        }
    }
}

impl RuntimeStatus {
    fn for_support_bundle(mut self) -> Self {
        self.earnings = self.earnings.without_points();
        self.config_reload = self.config_reload.without_channels();
        if let Some(rewards) = self.rewards.as_mut() {
            for entry in &mut rewards.in_progress {
                entry.name = None;
            }
        }
        self
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub(crate) struct StatusCounters {
    pub(crate) claims: u64,
    pub(crate) bets: u64,
    pub(crate) reconnects: u64,
    pub(crate) successful_refreshes: u64,
    pub(crate) last_error_class: Option<String>,
    #[serde(default)]
    pub(crate) drop_progress: Vec<DropProgressSnapshot>,
    /// Successful playback ticks in this session that ran the full preflight.
    #[serde(default)]
    pub(crate) playback_full_preflights: u64,
    /// Successful playback ticks in this session that reused a cached playlist.
    #[serde(default)]
    pub(crate) playback_cached_ticks: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct DropProgressSnapshot {
    pub(crate) drop_key: String,
    pub(crate) reward_name: String,
    pub(crate) campaign_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) game_name: String,
    pub(crate) current_minutes_watched: i64,
    pub(crate) required_minutes_watched: i64,
    pub(crate) is_claimed: bool,
    pub(crate) observed_at_unix: u64,
    pub(crate) last_progress_increase_unix: Option<u64>,
    #[serde(skip)]
    campaign_id: String,
    #[serde(skip)]
    benefit_ids: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WatchProgress {
    #[default]
    MeasurementUnavailable,
    AwaitingFirstCredit,
    FirstCreditOverdue,
    Earning,
    Stalled,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct WatchSlotStatus {
    #[serde(default)]
    progress: WatchProgress,
    #[serde(default)]
    progress_age_seconds: Option<u64>,
    slot: usize,
    channel_index: Option<usize>,
    channel_key: Option<String>,
    broadcast_key: Option<String>,
    last_server_confirmed_points_unix: Option<u64>,
    last_context_observed_unix: Option<u64>,
    pub(crate) selected: bool,
    selection_reason: Option<String>,
    last_activity_unix: u64,
    last_accepted_watch_unix: Option<u64>,
    consecutive_failures: u32,
    last_error_class: Option<String>,
}

#[derive(Clone, Default)]
pub(crate) struct HealthTracker {
    tasks: Arc<Mutex<BTreeMap<String, TaskStatus>>>,
    counters: Arc<Mutex<StatusCounters>>,
    eventsub: Arc<Mutex<Option<tm_pubsub::EventSubSetupReport>>>,
    pubsub: Arc<Mutex<Option<tm_pubsub::PubSubSetupReport>>>,
    watch_slots: Arc<Mutex<Vec<WatchSlotStatus>>>,
    prediction_journal: Arc<Mutex<Option<crate::prediction_journal::PredictionPlacementJournal>>>,
    earnings: crate::earnings::EarningsTracker,
    reload: crate::reload::ReloadStatusTracker,
    network: Arc<Mutex<NetworkStatus>>,
    drops_benched: Arc<Mutex<Vec<DropBenchStatus>>>,
    drop_diagnostics: Arc<Mutex<Option<DropDiagnosticsStatus>>>,
    integrity_helper: Arc<Mutex<Option<IntegrityHelperStatus>>>,
    rewards: Arc<Mutex<Option<RewardsStatus>>>,
}

impl HealthTracker {
    pub(crate) fn set_drops_benched(&self, benched: Vec<DropBenchStatus>) {
        *crate::utilities::lock(&self.drops_benched) = benched;
    }

    pub(crate) fn set_drop_diagnostics(&self, diagnostics: DropDiagnosticsStatus) {
        *crate::utilities::lock(&self.drop_diagnostics) =
            (!diagnostics.is_empty()).then_some(diagnostics);
    }

    pub(crate) fn set_integrity_helper_status(&self, status: IntegrityHelperStatus) {
        *crate::utilities::lock(&self.integrity_helper) = Some(status);
    }

    pub(crate) fn sync_integrity_diagnostics(
        &self,
        configured: bool,
        diag: &tm_twitch::IntegrityDiagnostics,
    ) {
        if !configured && diag.refusals == 0 {
            return;
        }
        let mut guard = crate::utilities::lock(&self.integrity_helper);
        let status = guard.get_or_insert_with(|| IntegrityHelperStatus {
            configured,
            ..IntegrityHelperStatus::default()
        });
        status.configured = configured;
        status.refusals = diag.refusals.min(MAX_COUNTER_VALUE);
        status.last_refusal_unix = diag.last_refusal_unix;
        status
            .last_refusal_operation
            .clone_from(&diag.last_refusal_operation);
        status.token_expires_at_unix = diag.token_expires_at_unix;
        if !configured && diag.refusals > 0 && status.last_outcome.is_none() {
            status.last_outcome = Some(String::from("unconfigured"));
        }
    }

    pub(crate) fn record_integrity_helper_result(
        &self,
        outcome: &str,
        renewed: bool,
        error_class: Option<&str>,
        token_expires_at_unix: Option<u64>,
    ) -> u32 {
        let mut guard = crate::utilities::lock(&self.integrity_helper);
        let status = guard.get_or_insert_with(|| IntegrityHelperStatus {
            configured: true,
            ..IntegrityHelperStatus::default()
        });
        status.configured = true;
        if renewed {
            status.renewals = status.renewals.saturating_add(1).min(MAX_COUNTER_VALUE);
            status.consecutive_failures = 0;
            status.last_error_class = None;
            status.token_expires_at_unix = token_expires_at_unix;
        } else if let Some(class) = error_class {
            status.consecutive_failures = status.consecutive_failures.saturating_add(1);
            status.last_error_class = Some(class.to_string());
        }
        status.last_outcome = Some(outcome.to_string());
        status.last_run_unix = Some(unix_now_infallible());
        status.consecutive_failures
    }

    pub(crate) fn set_rewards_status(&self, status: RewardsStatus) {
        *crate::utilities::lock(&self.rewards) = Some(status);
    }
    pub(crate) fn set_network(&self, policy: &NetworkPolicy) {
        *crate::utilities::lock(&self.network) = NetworkStatus::from(policy);
    }

    pub(crate) fn set_journal(
        &self,
        journal: crate::prediction_journal::PredictionPlacementJournal,
    ) {
        *crate::utilities::lock(&self.prediction_journal) = Some(journal);
    }

    pub(crate) fn register(&self, name: &'static str, stale_after: std::time::Duration) {
        let now = unix_now_infallible();
        self.lock_tasks().insert(
            name.to_string(),
            TaskStatus {
                name: name.to_string(),
                last_success_unix: now,
                last_activity_unix: now,
                consecutive_failures: 0,
                stale_after_seconds: stale_after.as_secs(),
                last_error_class: None,
            },
        );
    }

    pub(crate) fn success(&self, name: &'static str) {
        if let Some(task) = self.lock_tasks().get_mut(name) {
            let now = unix_now_infallible();
            task.last_success_unix = now;
            task.last_activity_unix = now;
            task.consecutive_failures = 0;
            task.last_error_class = None;
        }
    }

    pub(crate) fn activity(&self, name: &'static str) {
        if let Some(task) = self.lock_tasks().get_mut(name) {
            task.last_activity_unix = unix_now_infallible();
        }
    }

    pub(crate) fn failure(&self, name: &'static str, error_class: &'static str) {
        if let Some(task) = self.lock_tasks().get_mut(name) {
            task.last_activity_unix = unix_now_infallible();
            task.consecutive_failures = task.consecutive_failures.saturating_add(1);
            task.last_error_class = Some(error_class.to_string());
        }
        let mut counters = crate::utilities::lock(&self.counters);
        counters.last_error_class = Some(error_class.to_string());
        if matches!(name, "eventsub" | "pubsub")
            && matches!(
                error_class,
                "connection-closed"
                    | "connection-error"
                    | "connection-reset"
                    | "connection-task"
                    | "reconnect"
            )
        {
            counters.reconnects = counters.reconnects.saturating_add(1).min(MAX_COUNTER_VALUE);
        }
    }

    pub(crate) fn record_claim(&self) {
        self.increment(|counters| &mut counters.claims);
    }

    pub(crate) fn record_bet(&self) {
        self.increment(|counters| &mut counters.bets);
    }

    pub(crate) fn record_playback_ticks(&self, (full_preflights, cached_ticks): (u64, u64)) {
        let mut counters = crate::utilities::lock(&self.counters);
        counters.playback_full_preflights = full_preflights.min(MAX_COUNTER_VALUE);
        counters.playback_cached_ticks = cached_ticks.min(MAX_COUNTER_VALUE);
    }

    pub(crate) fn record_refresh(&self) {
        self.increment(|counters| &mut counters.successful_refreshes);
    }

    pub(crate) fn record_eventsub_setup(&self, report: tm_pubsub::EventSubSetupReport) {
        *crate::utilities::lock(&self.eventsub) = Some(report);
    }

    pub(crate) fn record_pubsub_setup(&self, report: tm_pubsub::PubSubSetupReport) {
        *crate::utilities::lock(&self.pubsub) = Some(report);
    }

    pub(crate) fn record_pubsub_acknowledgement(&self, topic_class: &str) -> bool {
        self.with_pubsub_capability(topic_class, |capability| {
            capability.acknowledged_topics = capability
                .acknowledged_topics
                .saturating_add(1)
                .min(capability.configured_topics);
            if capability.acknowledged_topics == capability.configured_topics {
                capability.failure_class = None;
            }
        });
        self.pubsub_ready()
    }

    pub(crate) fn record_pubsub_message(&self, topic_class: &str) {
        self.with_pubsub_capability(topic_class, |capability| {
            capability.last_message_unix = Some(unix_now_infallible());
        });
    }

    pub(crate) fn record_pubsub_failure(&self, topic_class: &str, failure_class: &str) {
        self.with_pubsub_capability(topic_class, |capability| {
            capability.failure_class = Some(failure_class.to_string());
        });
    }

    pub(crate) fn record_pubsub_disconnect(
        &self,
        topic_class: &str,
        acknowledged_topics: usize,
        failure_class: &str,
    ) {
        self.with_pubsub_capability(topic_class, |capability| {
            capability.acknowledged_topics = capability
                .acknowledged_topics
                .saturating_sub(acknowledged_topics);
            capability.reconnects = capability.reconnects.saturating_add(1);
            capability.failure_class = Some(failure_class.to_string());
        });
    }

    pub(crate) fn pubsub_ready(&self) -> bool {
        self.pubsub_snapshot().is_some_and(|report| {
            !report.capabilities.is_empty()
                && report.capabilities.iter().all(|capability| {
                    capability.acknowledged_topics == capability.configured_topics
                        && capability.failure_class.is_none()
                })
        })
    }

    fn with_pubsub_capability(
        &self,
        topic_class: &str,
        update: impl FnOnce(&mut tm_pubsub::PubSubCapabilityStatus),
    ) {
        let mut report = self
            .pubsub
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(capability) = report.as_mut().and_then(|report| {
            report
                .capabilities
                .iter_mut()
                .find(|capability| capability.topic_class == topic_class)
        }) {
            update(capability);
        }
    }

    pub(crate) fn record_drop_inventory(&self, inventory: &InventorySnapshot) {
        let keys: std::collections::HashSet<_> =
            inventory.drops.iter().map(stable_drop_key).collect();
        let now = unix_now_infallible();
        let mut counters = crate::utilities::lock(&self.counters);
        counters.drop_progress.retain_mut(|entry| {
            if keys.contains(&entry.drop_key) {
                return true;
            }
            // Twitch may move a completed reward directly out of the progress list.
            // Require a fresh explicit award for every benefit, never disappearance alone.
            let awarded = !entry.benefit_ids.is_empty()
                && entry.benefit_ids.iter().all(|id| {
                    inventory.claimed_rewards.iter().any(|reward| {
                        let Ok(earned) = u64::try_from(reward.earned_at.unix_timestamp()) else {
                            return false;
                        };
                        reward.campaign_id == entry.campaign_id
                            && reward.benefit_id == *id
                            && earned <= now
                            && (entry.is_claimed || earned >= entry.observed_at_unix)
                    })
                });
            if awarded {
                entry.is_claimed = true;
                entry.observed_at_unix = now;
            }
            awarded
        });
        for drop in &inventory.drops {
            Self::update_drop_progress(&mut counters, drop);
        }
    }

    pub(crate) fn record_drop_progress(&self, drop: &InventoryDrop) {
        let mut counters = crate::utilities::lock(&self.counters);
        Self::update_drop_progress(&mut counters, drop);
    }

    fn update_drop_progress(counters: &mut StatusCounters, drop: &InventoryDrop) {
        let now = unix_now_infallible();
        let drop_key = stable_drop_key(drop);
        let previous_progress_increase = counters
            .drop_progress
            .iter()
            .find(|existing| existing.drop_key == drop_key)
            .and_then(|existing| {
                (drop.current_minutes_watched > existing.current_minutes_watched)
                    .then_some(now)
                    .or(existing.last_progress_increase_unix)
            });
        let snapshot = DropProgressSnapshot {
            drop_key,
            reward_name: drop.reward_name.clone(),
            campaign_name: drop.campaign_name.clone(),
            game_name: drop.game_name.clone(),
            current_minutes_watched: drop.current_minutes_watched.max(0),
            required_minutes_watched: drop.required_minutes_watched.max(0),
            is_claimed: drop.is_claimed,
            observed_at_unix: now,
            last_progress_increase_unix: previous_progress_increase,
            campaign_id: drop.campaign_id.clone(),
            benefit_ids: drop.benefit_ids.clone(),
        };
        if let Some(existing) = counters
            .drop_progress
            .iter_mut()
            .find(|existing| existing.drop_key == snapshot.drop_key)
        {
            let claimed = existing.is_claimed;
            *existing = snapshot;
            existing.is_claimed |= claimed;
        } else {
            counters.drop_progress.push(snapshot);
        }
    }

    pub(crate) fn earnings(&self) -> crate::earnings::EarningsTracker {
        self.earnings.clone()
    }

    pub(crate) fn reload(&self) -> crate::reload::ReloadStatusTracker {
        self.reload.clone()
    }

    pub(crate) fn selected_watch_slots(&self) -> u32 {
        let selected = self
            .watch_slots_snapshot()
            .iter()
            .filter(|slot| slot.selected)
            .count();
        u32::try_from(selected).unwrap_or(u32::MAX)
    }

    /// Whether a slot is currently held by the Drop campaign pin.
    pub(crate) fn drop_target_selected(&self) -> bool {
        self.watch_slots_snapshot().iter().any(|slot| {
            slot.selected && slot.selection_reason.as_deref() == Some("campaign-priority")
        })
    }

    /// Minutes watched across Drops that are not yet claimed, or `None` before
    /// any inventory has been read.
    pub(crate) fn unclaimed_drop_minutes(&self) -> Option<i64> {
        let counters = self.counters_snapshot();
        (!counters.drop_progress.is_empty()).then(|| {
            counters
                .drop_progress
                .iter()
                .filter(|drop| !drop.is_claimed)
                .map(|drop| drop.current_minutes_watched)
                .sum()
        })
    }

    pub(crate) fn set_watch_selection(
        &self,
        selected: &[(usize, usize, &str, &str, &'static str)],
    ) {
        let mut slots = self
            .watch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous = slots.clone();
        for slot in slots.iter_mut() {
            slot.selected = false;
            slot.selection_reason = None;
            slot.progress = WatchProgress::MeasurementUnavailable;
            slot.progress_age_seconds = None;
        }
        for (slot, channel_index, channel_id, broadcast_id, reason) in selected {
            let Some(status) = watch_slot_mut(&mut slots, *slot) else {
                continue;
            };
            let channel_key = anonymized_key("channel", channel_id);
            let broadcast_key = anonymized_key("broadcast", broadcast_id);
            let channel_changed = status.channel_key.as_deref() != Some(channel_key.as_str());
            if channel_changed {
                if let Some(previous) = previous.iter().find(|previous| {
                    previous.channel_key.as_deref() == Some(channel_key.as_str())
                        && previous.broadcast_key.as_deref() == Some(broadcast_key.as_str())
                }) {
                    status.last_activity_unix = previous.last_activity_unix;
                    status.last_accepted_watch_unix = previous.last_accepted_watch_unix;
                    status.consecutive_failures = previous.consecutive_failures;
                    status
                        .last_error_class
                        .clone_from(&previous.last_error_class);
                    status.last_server_confirmed_points_unix =
                        previous.last_server_confirmed_points_unix;
                    status.last_context_observed_unix = previous.last_context_observed_unix;
                } else {
                    let now = unix_now_infallible();
                    status.last_activity_unix = now;
                    status.last_accepted_watch_unix = None;
                    status.last_server_confirmed_points_unix = None;
                    status.last_context_observed_unix = None;
                    status.consecutive_failures = 0;
                    status.last_error_class = None;
                }
            } else if status.broadcast_key.as_deref() != Some(broadcast_key.as_str()) {
                status.last_activity_unix = unix_now_infallible();
                status.last_accepted_watch_unix = None;
                status.last_server_confirmed_points_unix = None;
                status.last_context_observed_unix = None;
                status.consecutive_failures = 0;
                status.last_error_class = None;
            }
            status.channel_index = Some(*channel_index);
            status.channel_key = Some(channel_key);
            status.broadcast_key = Some(broadcast_key);
            status.selected = true;
            status.selection_reason = Some((*reason).to_string());
        }
    }

    pub(crate) fn watch_slot_measurement(
        &self,
        slot: usize,
        last_server_confirmed_points_at: Option<tm_domain::OffsetDateTime>,
        last_context_observed_at: Option<tm_domain::OffsetDateTime>,
    ) {
        let mut slots = self
            .watch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(status) = watch_slot_mut(&mut slots, slot) {
            if let Some(timestamp) = last_server_confirmed_points_at {
                status.last_server_confirmed_points_unix =
                    u64::try_from(timestamp.unix_timestamp()).ok();
            }
            if let Some(timestamp) = last_context_observed_at {
                status.last_context_observed_unix = u64::try_from(timestamp.unix_timestamp()).ok();
            }
        }
    }

    pub(crate) fn watch_slot_progress(
        &self,
        slot: usize,
        progress: WatchProgress,
        age: Option<u64>,
    ) {
        let mut slots = self
            .watch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(status) = watch_slot_mut(&mut slots, slot) {
            status.progress = progress;
            status.progress_age_seconds = age;
        }
    }

    pub(crate) fn watch_slot_activity(&self, slot: usize) {
        let mut slots = self
            .watch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(status) = watch_slot_mut(&mut slots, slot) {
            status.last_activity_unix = unix_now_infallible();
        }
    }

    pub(crate) fn watch_slot_success(&self, slot: usize) {
        let mut slots = self
            .watch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(status) = watch_slot_mut(&mut slots, slot) {
            let now = unix_now_infallible();
            status.last_activity_unix = now;
            status.last_accepted_watch_unix = Some(now);
            status.consecutive_failures = 0;
            status.last_error_class = None;
        }
    }

    pub(crate) fn watch_slot_failure(&self, slot: usize, error_class: &'static str) {
        let mut slots = self
            .watch_slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(status) = watch_slot_mut(&mut slots, slot) {
            status.last_activity_unix = unix_now_infallible();
            status.consecutive_failures = status
                .consecutive_failures
                .saturating_add(1)
                .min(MAX_CONSECUTIVE_FAILURES);
            status.last_error_class = Some(error_class.to_string());
        }
    }

    fn increment(&self, selector: impl FnOnce(&mut StatusCounters) -> &mut u64) {
        let mut counters = crate::utilities::lock(&self.counters);
        let value = selector(&mut counters);
        *value = value.saturating_add(1).min(MAX_COUNTER_VALUE);
    }

    fn snapshot(&self) -> Vec<TaskStatus> {
        self.lock_tasks().values().cloned().collect()
    }

    #[cfg(test)]
    pub(crate) fn task_consecutive_failures(&self, name: &str) -> Option<u32> {
        self.lock_tasks()
            .get(name)
            .map(|task| task.consecutive_failures)
    }

    #[cfg(test)]
    pub(crate) fn successful_refreshes(&self) -> u64 {
        self.counters_snapshot().successful_refreshes
    }

    fn counters_snapshot(&self) -> StatusCounters {
        crate::utilities::lock(&self.counters).clone()
    }

    fn eventsub_snapshot(&self) -> Option<tm_pubsub::EventSubSetupReport> {
        crate::utilities::lock(&self.eventsub).clone()
    }

    pub(crate) fn pubsub_snapshot(&self) -> Option<tm_pubsub::PubSubSetupReport> {
        crate::utilities::lock(&self.pubsub).clone()
    }

    fn watch_slots_snapshot(&self) -> Vec<WatchSlotStatus> {
        crate::utilities::lock(&self.watch_slots).clone()
    }

    fn lock_tasks(&self) -> MutexGuard<'_, BTreeMap<String, TaskStatus>> {
        crate::utilities::lock(&self.tasks)
    }
}

#[derive(Clone)]
pub(crate) struct StatusReporter {
    path: PathBuf,
    started_at_unix: u64,
    health: HealthTracker,
    metrics: Arc<RuntimeMetrics>,
}

impl StatusReporter {
    pub(crate) fn ready(
        work_dir: &Path,
        health: HealthTracker,
        metrics: Arc<RuntimeMetrics>,
    ) -> Result<Self> {
        let reporter = Self {
            path: work_dir.join(STATUS_FILE_NAME),
            started_at_unix: unix_now()?,
            health,
            metrics,
        };
        reporter.supervision_heartbeat()?;
        Ok(reporter)
    }

    #[cfg(test)]
    pub(crate) fn heartbeat(&self) -> Result<()> {
        let (status, now) = self.publish_heartbeat()?;
        validate_status(&status, now)
    }

    pub(crate) fn supervision_heartbeat(&self) -> Result<()> {
        let (status, now) = self.publish_heartbeat()?;
        validate_status_for_supervision(&status, now)
    }

    pub(crate) fn build_status(&self, now: u64) -> Result<RuntimeStatus> {
        Ok(RuntimeStatus {
            schema_version: STATUS_SCHEMA_VERSION,
            state: String::from("ready"),
            started_at_unix: self.started_at_unix,
            heartbeat_at_unix: now,
            version: String::from(build_info::VERSION),
            revision: String::from(build_info::GIT_REVISION),
            target: String::from(build_info::TARGET),
            tasks: self.health.snapshot(),
            counters: self.health.counters_snapshot(),
            watch_slots: self.health.watch_slots_snapshot(),
            runtime_metrics: self.metrics.snapshot(),
            eventsub: self.health.eventsub_snapshot(),
            pubsub: self.health.pubsub_snapshot(),
            prediction_journal: self
                .health
                .prediction_journal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
                .map(crate::prediction_journal::PredictionPlacementJournal::capacity)
                .transpose()?,
            earnings: self.health.earnings.status(now),
            config_reload: self.health.reload.status(),
            network: crate::utilities::lock(&self.health.network).clone(),
            drops_benched: crate::utilities::lock(&self.health.drops_benched).clone(),
            drop_diagnostics: crate::utilities::lock(&self.health.drop_diagnostics).clone(),
            integrity_helper: crate::utilities::lock(&self.health.integrity_helper).clone(),
            rewards: crate::utilities::lock(&self.health.rewards).clone(),
            accounts: Vec::new(),
        })
    }

    fn publish_heartbeat(&self) -> Result<(RuntimeStatus, u64)> {
        let now = unix_now()?;
        let status = self.build_status(now)?;
        atomic_json_write(&self.path, &status)?;
        Ok((status, now))
    }
}

pub(crate) fn check_health(work_dir: &Path) -> Result<()> {
    let path = work_dir.join(STATUS_FILE_NAME);
    let status = read_status(&path)?;
    validate_status(&status, unix_now()?)
}

pub(crate) fn print_status(work_dir: &Path) -> Result<()> {
    let status = read_status(&work_dir.join(STATUS_FILE_NAME))?;
    println!("{}", serde_json::to_string_pretty(&status)?);
    Ok(())
}

#[derive(Serialize)]
struct SupportBundle {
    schema_version: u8,
    generated_at_unix: u64,
    version: &'static str,
    revision: &'static str,
    target: &'static str,
    runtime_status: Option<RuntimeStatus>,
    config_exists: bool,
    config_size_bytes: Option<u64>,
    cookie_file_count: usize,
    log_file_count: usize,
    session_key: &'static str,
}

pub(crate) fn write_support_bundle(work_dir: &Path, destination: &Path) -> Result<()> {
    let config_path = work_dir.join("config.json");
    let session_key =
        match tm_auth::resolve_session_key(work_dir, tm_auth::KeyAccess::ReadOnly, false) {
            Ok((_, source)) => source.as_str(),
            Err(_) => "invalid",
        };
    let bundle = SupportBundle {
        schema_version: 1,
        generated_at_unix: unix_now()?,
        version: build_info::VERSION,
        revision: build_info::GIT_REVISION,
        target: build_info::TARGET,
        runtime_status: read_status(&work_dir.join(STATUS_FILE_NAME))
            .ok()
            .map(RuntimeStatus::for_support_bundle),
        config_exists: config_path.is_file(),
        config_size_bytes: fs::metadata(config_path).ok().map(|value| value.len()),
        cookie_file_count: count_files(&work_dir.join("cookies")),
        log_file_count: count_files(&work_dir.join("log")),
        session_key,
    };
    if let Some(parent) = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    atomic_json_write(destination, &bundle)
}

pub(crate) fn read_status(path: &Path) -> Result<RuntimeStatus> {
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
}

pub(crate) fn validate_status(status: &RuntimeStatus, now: u64) -> Result<()> {
    validate_common_status(status, now, false)?;
    if let Some(pubsub) = &status.pubsub {
        for capability in &pubsub.capabilities {
            if capability.acknowledged_topics != capability.configured_topics
                || capability.failure_class.is_some()
            {
                return Err(anyhow!(
                    "pubsub capability {} is degraded ({}/{})",
                    capability.topic_class,
                    capability.acknowledged_topics,
                    capability.configured_topics
                ));
            }
        }
    }
    Ok(())
}

fn validate_status_for_supervision(status: &RuntimeStatus, now: u64) -> Result<()> {
    // Retry loops remain visible as degraded to --health, but active retries must not
    // terminate the process. Unexpected task exits are supervised separately.
    validate_common_status(status, now, true)
}

fn validate_common_status(status: &RuntimeStatus, now: u64, supervision: bool) -> Result<()> {
    if status.schema_version != STATUS_SCHEMA_VERSION {
        return Err(anyhow!("runtime status is not ready"));
    }
    if status.accounts.is_empty() {
        if status.state != "ready" {
            return Err(anyhow!("runtime status is not ready"));
        }
    } else {
        if status.state != "ready" && status.state != "degraded" {
            return Err(anyhow!("runtime status is not ready"));
        }
        let mut any_ready = false;
        for account in &status.accounts {
            match account.state.as_str() {
                "ready" => any_ready = true,
                "restarting" => {
                    let since = account
                        .restarting_since_unix
                        .unwrap_or(status.started_at_unix);
                    let elapsed = now.saturating_sub(since);
                    if elapsed > MAX_ACCOUNT_RESTARTING_SECONDS {
                        return Err(anyhow!(
                            "account {} has been restarting for {}s",
                            account.id,
                            elapsed
                        ));
                    }
                }
                other => {
                    return Err(anyhow!(
                        "account {} is not ready (state: {other})",
                        account.id
                    ));
                }
            }
        }
        if !any_ready {
            return Err(anyhow!("no supervised account is ready"));
        }
    }
    let age = now.saturating_sub(status.heartbeat_at_unix);
    if age > MAX_HEARTBEAT_AGE_SECONDS {
        return Err(anyhow!("runtime status is stale ({age}s old)"));
    }
    for task in &status.tasks {
        let task_timestamp = if supervision {
            task.last_activity_unix
        } else {
            task.last_success_unix
        };
        let task_age = now.saturating_sub(task_timestamp);
        if task_age > task.stale_after_seconds {
            return Err(anyhow!(
                "runtime task {} is {} ({task_age}s old)",
                task.name,
                if supervision { "inactive" } else { "stale" }
            ));
        }
        if !supervision && task.consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            return Err(anyhow!(
                "runtime task {} has {} consecutive failures",
                task.name,
                task.consecutive_failures
            ));
        }
    }
    for slot in &status.watch_slots {
        if !slot.selected {
            continue;
        }
        let age = now.saturating_sub(slot.last_activity_unix);
        if age > MAX_WATCH_SLOT_AGE_SECONDS {
            return Err(anyhow!("watch slot {} is stale ({age}s old)", slot.slot));
        }
        if !supervision && slot.consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            return Err(anyhow!(
                "watch slot {} has {} consecutive failures",
                slot.slot,
                slot.consecutive_failures
            ));
        }
    }
    Ok(())
}

fn count_files(path: &Path) -> usize {
    fs::read_dir(path)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
        .count()
}

fn watch_slot_mut(slots: &mut Vec<WatchSlotStatus>, slot: usize) -> Option<&mut WatchSlotStatus> {
    if slot >= MAX_WATCH_SLOTS {
        return None;
    }
    while slots.len() <= slot {
        let index = slots.len();
        slots.push(WatchSlotStatus {
            progress: WatchProgress::MeasurementUnavailable,
            progress_age_seconds: None,
            slot: index,
            channel_index: None,
            channel_key: None,
            broadcast_key: None,
            last_server_confirmed_points_unix: None,
            last_context_observed_unix: None,
            selected: false,
            selection_reason: None,
            last_activity_unix: unix_now_infallible(),
            last_accepted_watch_unix: None,
            consecutive_failures: 0,
            last_error_class: None,
        });
    }
    slots.get_mut(slot)
}

fn stable_drop_key(drop: &InventoryDrop) -> String {
    // The raw drop instance is required for the claim mutation but is viewer
    // scoped. Keep status output useful without publishing that identifier.
    anonymized_key_parts(
        "drop",
        [
            &drop.campaign_name,
            &drop.reward_name,
            &drop.required_minutes_watched.to_string(),
            if drop.id.is_empty() {
                &drop.drop_instance_id
            } else {
                &drop.id
            },
            &drop.campaign_id,
        ],
    )
}

pub(crate) fn anonymized_key(prefix: &str, value: &str) -> String {
    anonymized_key_parts(prefix, [value])
}

fn anonymized_key_parts<const N: usize>(prefix: &str, parts: [&str; N]) -> String {
    let mut hash = 14_695_981_039_346_656_037_u64;
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            hash ^= u64::from(b':');
            hash = hash.wrapping_mul(1_099_511_628_211);
        }
        for byte in part.bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(1_099_511_628_211);
        }
    }
    format!("{prefix}-{hash:016x}")
}

pub(crate) fn atomic_json_write(path: &Path, value: &impl Serialize) -> Result<()> {
    let payload = serde_json::to_vec_pretty(value)?;
    tm_fs::write_private_atomic(path, &payload, tm_fs::Durability::File)
        .with_context(|| format!("write {}", path.display()))
}

pub(crate) fn unix_now() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|error| anyhow!("system clock predates Unix epoch: {error}"))
}

pub(crate) fn unix_now_infallible() -> u64 {
    crate::utilities::unix_now_secs()
}

#[cfg(test)]
#[path = "../tests/unit/status_tests.rs"]
mod tests;
