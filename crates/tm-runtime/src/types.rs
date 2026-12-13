use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};
use tm_domain::{
    ActiveMultiplier, CommunityGoal, OffsetDateTime, PredictionEvent, Streamer, WatchPriority,
};

use crate::RuntimeEffect;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSummary {
    pub configured_streamers: usize,
    pub follower_mode: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeState {
    pub started_at: OffsetDateTime,
    pub follower_mode: bool,
    pub watch_priorities: Vec<WatchPriority>,
    pub game_priority: Vec<String>,
    pub game_exclusions: Vec<String>,
    pub manual_slot_pins: [Option<String>; 2],
    pub streamers: Vec<Streamer>,
    pub initial_points: HashMap<String, i64>,
    pub predictions: HashMap<String, PredictionEvent>,
    pub pending_prediction_winners: HashMap<String, String>,
    /// Channels removed by a config reload, kept so the session summary still counts their points.
    pub retired_streamers: Vec<Streamer>,
    pub processed_prediction_ids: VecDeque<String>,
    pub completed_predictions: VecDeque<PredictionEvent>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ContextUpdate {
    pub channel_id: String,
    pub channel_points_enabled: Option<bool>,
    pub balance: i64,
    pub expected_request_generation: u64,
    pub expected_balance_revision: u64,
    pub observed_at: tm_domain::OffsetDateTime,
    pub active_multipliers: Vec<ActiveMultiplier>,
    pub community_goals: Vec<CommunityGoal>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContextRequestToken {
    pub request_generation: u64,
    pub balance_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamUpdate {
    pub channel_id: String,
    pub id: String,
    pub title: String,
    pub game_name: String,
    pub game_id: Option<String>,
    pub viewers_count: u32,
    pub tags: Vec<String>,
    pub expected_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSummary {
    pub duration: String,
    pub total_points_line: String,
    pub streamers: Vec<StreamerSummary>,
    pub predictions: Vec<PredictionSummary>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventApplication {
    pub effects: Vec<RuntimeEffect>,
    pub changed: bool,
}

impl EventApplication {
    #[must_use]
    pub const fn unchanged() -> Self {
        Self {
            effects: Vec::new(),
            changed: false,
        }
    }

    #[must_use]
    pub const fn changed(effects: Vec<RuntimeEffect>) -> Self {
        Self {
            effects,
            changed: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamerSummary {
    pub channel_id: String,
    pub username: String,
    pub current_points: String,
    pub total_points_line: String,
    pub history_lines: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredictionSummary {
    pub event_line: String,
    pub streamer_line: String,
    pub bet_settings_line: String,
    pub bet_line: String,
    pub outcome_lines: Vec<String>,
    pub result_line: String,
}

/// A validated configuration change for the reducer to apply as one step.
///
/// Every network call that could fail, such as resolving a new channel,
/// happens before this is built, so applying it cannot fail halfway.
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigReload {
    pub watch_priorities: Vec<WatchPriority>,
    pub game_priority: Vec<String>,
    pub game_exclusions: Vec<String>,
    pub follower_mode: bool,
    /// New settings for tracked channels, keyed by channel id.
    pub settings: HashMap<String, tm_domain::StreamerSettings>,
    /// Resolved channels to start tracking.
    pub add: Vec<Streamer>,
    /// Channel ids to stop tracking.
    pub remove: Vec<String>,
}

/// What a [`ConfigReload`] changed, as channel ids.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfigReloadOutcome {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    /// Channels kept because a prediction placement on them is not settled.
    pub deferred: Vec<String>,
}

/// Compact per-channel projection used by the Web UI dashboard and slot
/// controls, avoiding deep clones of prediction history, retired streamers,
/// or raw playback payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct WebStreamerView {
    pub username: String,
    pub channel_id: String,
    pub channel_points: i64,
    pub is_online: bool,
    pub discovered: bool,
    pub game_name: String,
    pub has_active_drop_campaign: bool,
    pub drop_watch_target: Option<tm_domain::DropWatchTarget>,
    pub watch_streak_missing: bool,
    pub last_server_confirmed_points_at: Option<OffsetDateTime>,
    pub last_context_observed_at: Option<OffsetDateTime>,
}

/// Narrow runtime snapshot for [`crate::RuntimeHandle::web_dashboard_snapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebDashboardSnapshot {
    pub manual_slot_pins: [Option<String>; 2],
    pub streamers: Vec<WebStreamerView>,
}
