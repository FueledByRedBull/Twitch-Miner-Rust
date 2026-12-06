// Domain settings mirror the stable config/wire shape, and display/progress ratios intentionally
// convert bounded counters to f64. Keep these schema/formatting exceptions at the module boundary.
#![allow(clippy::struct_excessive_bools)]

use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use time::OffsetDateTime;

const STREAM_UPDATE_INTERVAL: time::Duration = time::Duration::seconds(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum FollowersOrder {
    #[default]
    #[serde(rename = "DESC")]
    Desc,
    #[serde(rename = "ASC")]
    Asc,
}

impl FollowersOrder {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Asc => "ASC",
            Self::Desc => "DESC",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum Strategy {
    #[serde(rename = "MOST_VOTED")]
    MostVoted,
    #[serde(rename = "HIGH_ODDS")]
    HighOdds,
    #[serde(rename = "PERCENTAGE")]
    Percentage,
    #[serde(rename = "SMART_MONEY")]
    SmartMoney,
    #[default]
    #[serde(rename = "SMART")]
    Smart,
    #[serde(rename = "NUMBER_1")]
    Number1,
    #[serde(rename = "NUMBER_2")]
    Number2,
    #[serde(rename = "NUMBER_3")]
    Number3,
    #[serde(rename = "NUMBER_4")]
    Number4,
    #[serde(rename = "NUMBER_5")]
    Number5,
    #[serde(rename = "NUMBER_6")]
    Number6,
    #[serde(rename = "NUMBER_7")]
    Number7,
    #[serde(rename = "NUMBER_8")]
    Number8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum DelayMode {
    #[serde(rename = "FROM_START")]
    FromStart,
    #[default]
    #[serde(rename = "FROM_END")]
    FromEnd,
    #[serde(rename = "PERCENTAGE")]
    Percentage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum IrcMode {
    #[serde(rename = "ALWAYS")]
    Always,
    #[serde(rename = "NEVER")]
    Never,
    #[default]
    #[serde(rename = "ONLINE")]
    Online,
    #[serde(rename = "OFFLINE")]
    Offline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Condition {
    #[serde(rename = "GT")]
    Gt,
    #[serde(rename = "LT")]
    Lt,
    #[serde(rename = "GTE")]
    Gte,
    #[serde(rename = "LTE")]
    Lte,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutcomeKey {
    #[serde(rename = "PERCENTAGE_USERS")]
    PercentageUsers,
    #[serde(rename = "ODDS")]
    Odds,
    #[serde(rename = "ODDS_PERCENTAGE")]
    OddsPercentage,
    #[serde(rename = "TOP_POINTS")]
    TopPoints,
    #[serde(rename = "TOTAL_USERS")]
    TotalUsers,
    #[serde(rename = "TOTAL_POINTS")]
    TotalPoints,
    #[serde(rename = "DECISION_USERS")]
    DecisionUsers,
    #[serde(rename = "DECISION_POINTS")]
    DecisionPoints,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FilterCondition {
    pub by: OutcomeKey,
    #[serde(rename = "where")]
    pub condition: Condition,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BetSettings {
    pub strategy: Strategy,
    pub percentage: Option<u32>,
    pub percentage_gap: Option<u32>,
    pub max_points: Option<u32>,
    pub minimum_points: Option<u32>,
    pub stealth_mode: Option<bool>,
    pub deduct_stake_on_place: Option<bool>,
    pub filter_condition: Option<FilterCondition>,
    pub delay: Option<f64>,
    pub delay_mode: DelayMode,
}

impl Default for BetSettings {
    fn default() -> Self {
        Self {
            strategy: Strategy::Smart,
            percentage: Some(5),
            percentage_gap: Some(20),
            max_points: Some(50_000),
            minimum_points: Some(0),
            stealth_mode: Some(false),
            deduct_stake_on_place: Some(true),
            filter_condition: None,
            delay: Some(6.0),
            delay_mode: DelayMode::FromEnd,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct StreamerSettings {
    pub make_predictions: bool,
    pub follow_raid: bool,
    pub farm_drops: bool,
    pub claim_drops: bool,
    pub single_watcher_during_drops: bool,
    pub claim_moments: bool,
    pub watch_streak: bool,
    pub watch_streak_vod_recovery: bool,
    pub community_goals: bool,
    /// Stops spending watch slots on points once the known balance reaches this.
    #[serde(default)]
    pub points_limit: Option<i64>,
    pub bet: BetSettings,
    #[serde(rename = "chat_presence")]
    pub irc_mode: IrcMode,
}

impl StreamerSettings {
    /// The settings of a channel found by category discovery: it may only
    /// collect a watch streak, so everything that spends points, joins events
    /// or lets a Drop campaign influence the miner is off.
    #[must_use]
    pub fn for_discovered(&self) -> Self {
        Self {
            make_predictions: false,
            follow_raid: false,
            farm_drops: false,
            claim_drops: false,
            single_watcher_during_drops: false,
            claim_moments: false,
            watch_streak: true,
            watch_streak_vod_recovery: false,
            community_goals: false,
            points_limit: None,
            irc_mode: IrcMode::Never,
            ..self.clone()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct ActiveMultiplier {
    pub factor: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct HistoryEntry {
    pub count: u32,
    pub amount: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Game {
    pub display_name: Option<String>,
    pub name: Option<String>,
}

impl Game {
    #[must_use]
    pub fn from_name(name: &str) -> Self {
        let value = (!name.trim().is_empty()).then(|| name.to_string());
        Self {
            display_name: value.clone(),
            name: value,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Stream {
    pub broadcast_id: String,
    pub title: String,
    pub game: Option<Game>,
    pub game_id: Option<String>,
    pub drops_tags: bool,
    #[serde(skip)]
    pub drop_campaign_eligible: Option<bool>,
    #[serde(skip)]
    pub drop_watch_target: Option<DropWatchTarget>,
    pub viewers_count: u32,
    pub payload: Vec<serde_json::Value>,
    pub watch_streak_missing: bool,
    #[serde(skip)]
    pub watch_streak_count: Option<u32>,
    #[serde(skip)]
    pub watch_streak_resolved_at: Option<OffsetDateTime>,
    #[serde(skip)]
    pub watch_streak_expires_at: Option<OffsetDateTime>,
    #[serde(skip)]
    pub streak_carryover_until: Option<OffsetDateTime>,
    pub minute_watched: f64,
    pub stream_up_at: Option<OffsetDateTime>,
    pub last_update: Option<OffsetDateTime>,
    pub last_minute_update: Option<OffsetDateTime>,
}

impl Default for Stream {
    fn default() -> Self {
        Self {
            broadcast_id: String::new(),
            title: String::new(),
            game: None,
            game_id: None,
            drops_tags: false,
            drop_campaign_eligible: None,
            drop_watch_target: None,
            viewers_count: 0,
            payload: Vec::new(),
            watch_streak_missing: true,
            watch_streak_count: None,
            watch_streak_resolved_at: None,
            watch_streak_expires_at: None,
            streak_carryover_until: None,
            minute_watched: 0.0,
            stream_up_at: None,
            last_update: None,
            last_minute_update: None,
        }
    }
}

impl Stream {
    // This method is the single atomic application boundary for one Twitch stream metadata record.
    // Keeping the source fields visible avoids another public wrapper type with no separate policy.
    #[allow(clippy::too_many_arguments)]
    pub fn update(
        &mut self,
        broadcast_id: impl Into<String>,
        title: impl Into<String>,
        game: Game,
        game_id: Option<String>,
        tag_ids: &[String],
        viewers: u32,
        drop_id: &str,
        now: OffsetDateTime,
    ) {
        self.broadcast_id = broadcast_id.into();
        self.title = title.into().trim().to_string();
        self.game_id = game_id.filter(|value| !value.trim().is_empty());
        self.drops_tags = tag_ids.iter().any(|tag| tag == drop_id)
            && (game.display_name.is_some() || game.name.is_some());
        self.game = Some(game);
        self.viewers_count = viewers;
        self.last_update = Some(now);
    }

    #[must_use]
    pub fn update_required_at(&self, now: OffsetDateTime) -> bool {
        self.update_age_at(now)
            .is_none_or(|age| age >= STREAM_UPDATE_INTERVAL)
    }

    /// Old enough to be refreshed together with a channel that requires it.
    /// At half the interval, channels that started out of step share one
    /// refresh after a single round.
    #[must_use]
    pub fn update_joinable_at(&self, now: OffsetDateTime) -> bool {
        self.update_age_at(now)
            .is_none_or(|age| age >= STREAM_UPDATE_INTERVAL / 2)
    }

    /// Whether other channels should join this one's refresh. One that has
    /// failed past this point retries alone, or it would double the refreshes
    /// of every healthy channel.
    #[must_use]
    pub fn update_leads_others_at(&self, now: OffsetDateTime) -> bool {
        self.update_age_at(now).is_some_and(|age| {
            (STREAM_UPDATE_INTERVAL..STREAM_UPDATE_INTERVAL * 3 / 2).contains(&age)
        })
    }

    fn update_age_at(&self, now: OffsetDateTime) -> Option<time::Duration> {
        self.last_update.map(|last_update| now - last_update)
    }

    pub fn update_minute_watched(&mut self, now: OffsetDateTime, maximum_continuous_seconds: i64) {
        if let Some(last_minute_update) = self.last_minute_update {
            let elapsed = now - last_minute_update;
            if elapsed > time::Duration::ZERO
                && elapsed <= time::Duration::seconds(maximum_continuous_seconds)
            {
                self.minute_watched += elapsed.as_seconds_f64() / 60.0;
            }
        }
        self.last_minute_update = Some(now);
    }

    pub fn apply_watch_streak_milestone(
        &mut self,
        value: Option<u32>,
        resolved_at: OffsetDateTime,
        expires_at: Option<OffsetDateTime>,
    ) {
        self.watch_streak_missing = false;
        self.watch_streak_count = value;
        self.watch_streak_resolved_at = Some(resolved_at);
        self.watch_streak_expires_at = expires_at;
    }

    pub fn mark_watch_streak_resolved(&mut self, resolved_at: OffsetDateTime) {
        self.watch_streak_missing = false;
        self.watch_streak_resolved_at = Some(resolved_at);
    }

    pub fn reset_watch_progress(&mut self) {
        self.minute_watched = 0.0;
        self.last_minute_update = None;
    }

    #[must_use]
    pub const fn has_active_drop_campaign(&self) -> bool {
        matches!(self.drop_campaign_eligible, Some(true))
    }

    pub fn encode_payload(&self) -> Result<HashMap<String, String>, serde_json::Error> {
        let raw = serde_json::to_vec(&self.payload)?;
        let mut result = HashMap::new();
        result.insert(
            String::from("data"),
            base64::engine::general_purpose::STANDARD.encode(raw),
        );
        Ok(result)
    }

    #[must_use]
    pub fn game_name(&self) -> String {
        self.game
            .as_ref()
            .and_then(|game| {
                game.display_name
                    .as_ref()
                    .or(game.name.as_ref())
                    .map(|value| value.trim().to_string())
            })
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct CommunityGoal {
    pub id: String,
    pub title: String,
    pub is_in_stock: bool,
    pub points_contributed: i64,
    pub amount_needed: i64,
    pub per_stream_user_maximum_contribution: i64,
    pub status: String,
}

impl CommunityGoal {
    #[must_use]
    pub fn amount_left(&self) -> i64 {
        self.amount_needed - self.points_contributed
    }

    #[must_use]
    pub fn is_active(&self) -> bool {
        !self.id.trim().is_empty()
            && self.is_in_stock
            && matches!(
                self.status.trim().to_ascii_uppercase().as_str(),
                "ACTIVE" | "STARTED"
            )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct Streamer {
    pub username: String,
    pub channel_id: String,
    pub channel_points: i64,
    pub settings: StreamerSettings,
    pub is_online: bool,
    pub presence_known: bool,
    pub online_at: Option<OffsetDateTime>,
    pub offline_at: Option<OffsetDateTime>,
    #[serde(skip)]
    pub last_stream_ended_at: Option<OffsetDateTime>,
    #[serde(skip)]
    pub watch_suspended_until: Option<OffsetDateTime>,
    /// Found by `streak_discovery_games` rather than configured. Never persisted.
    #[serde(skip)]
    pub discovered: bool,
    pub stream: Option<Stream>,
    pub points_init: bool,
    /// `None` means Twitch did not provide the optional capability marker.
    /// Only an explicit `Some(false)` disables point work.
    #[serde(default)]
    pub channel_points_enabled: Option<bool>,
    pub active_multipliers: Vec<ActiveMultiplier>,
    pub last_raid_id: String,
    #[serde(skip)]
    pub processed_claim_ids: VecDeque<String>,
    #[serde(skip)]
    pub processed_moment_ids: VecDeque<String>,
    #[serde(skip)]
    pub processed_point_event_keys: VecDeque<String>,
    #[serde(skip)]
    pub stream_update_generation: u64,
    #[serde(skip)]
    pub context_request_generation: u64,
    #[serde(skip)]
    pub context_balance_revision: u64,
    #[serde(skip)]
    pub last_server_confirmed_points_at: Option<OffsetDateTime>,
    #[serde(skip)]
    pub last_context_observed_at: Option<OffsetDateTime>,
    pub history: HashMap<String, HistoryEntry>,
    pub community_goals: HashMap<String, CommunityGoal>,
}

impl Streamer {
    /// Returns when the runtime last accepted a server-confirmed WATCH gain.
    ///
    /// This is an observation timestamp for the watcher watchdog. It is kept
    /// separate from [`Stream::last_minute_update`], which records a successful
    /// local watch request and therefore cannot prove that Twitch credited the
    /// account.
    #[must_use]
    pub const fn last_server_confirmed_points_at(&self) -> Option<OffsetDateTime> {
        self.last_server_confirmed_points_at
    }

    /// Returns when the runtime last accepted a current context response.
    ///
    /// A context observation is useful to distinguish a healthy account with
    /// no new points from a context request that has stopped completing.
    #[must_use]
    pub const fn last_context_observed_at(&self) -> Option<OffsetDateTime> {
        self.last_context_observed_at
    }

    #[must_use]
    pub fn has_active_multipliers(&self) -> bool {
        !self.active_multipliers.is_empty()
    }

    #[must_use]
    pub fn total_multiplier(&self) -> f64 {
        self.active_multipliers.iter().map(|item| item.factor).sum()
    }

    #[must_use]
    pub fn prediction_window_seconds(&self, prediction_window: f64) -> f64 {
        let delay = self.settings.bet.delay.unwrap_or_default();
        match self.settings.bet.delay_mode {
            DelayMode::FromStart => delay.min(prediction_window),
            DelayMode::FromEnd => (prediction_window - delay).max(0.0),
            DelayMode::Percentage => prediction_window * delay,
        }
    }

    pub fn apply_channel_points_context(
        &mut self,
        balance: i64,
        active_multipliers: &[ActiveMultiplier],
        community_goals: &[CommunityGoal],
    ) {
        self.apply_channel_points_context_with_status(
            Some(true),
            balance,
            active_multipliers,
            community_goals,
        );
    }

    pub fn apply_channel_points_context_with_status(
        &mut self,
        channel_points_enabled: Option<bool>,
        balance: i64,
        active_multipliers: &[ActiveMultiplier],
        community_goals: &[CommunityGoal],
    ) {
        self.apply_channel_points_context_with_status_if_balance(
            None,
            channel_points_enabled,
            balance,
            active_multipliers,
            community_goals,
        );
    }

    pub fn apply_channel_points_context_with_status_if_balance(
        &mut self,
        expected_balance: Option<i64>,
        channel_points_enabled: Option<bool>,
        balance: i64,
        active_multipliers: &[ActiveMultiplier],
        community_goals: &[CommunityGoal],
    ) -> bool {
        let balance_is_current =
            expected_balance.is_none_or(|expected| self.channel_points == expected);
        self.apply_channel_points_context_with_status_if_allowed(
            balance_is_current,
            channel_points_enabled,
            balance,
            active_multipliers,
            community_goals,
        )
    }

    pub fn apply_channel_points_context_with_status_if_allowed(
        &mut self,
        balance_is_current: bool,
        channel_points_enabled: Option<bool>,
        balance: i64,
        active_multipliers: &[ActiveMultiplier],
        community_goals: &[CommunityGoal],
    ) -> bool {
        let balance = balance.max(0);
        if balance_is_current {
            if self.channel_points != balance {
                self.processed_point_event_keys
                    .retain(|key| key.starts_with("source:") || key.starts_with("prediction:"));
            }
            self.channel_points = balance;
        }
        self.active_multipliers.clear();
        self.active_multipliers
            .extend_from_slice(active_multipliers);
        self.community_goals = community_goals
            .iter()
            .cloned()
            .map(|goal| (goal.id.clone(), goal))
            .collect();
        self.channel_points_enabled = channel_points_enabled;
        self.points_init = true;
        balance_is_current
    }

    #[must_use]
    pub fn can_earn_channel_points(&self) -> bool {
        self.channel_points_enabled != Some(false)
    }

    /// Whether the known balance has reached the channel's `points_limit`.
    /// An unknown balance never counts as reached.
    #[must_use]
    pub fn points_limit_reached(&self) -> bool {
        self.points_init
            && self
                .settings
                .points_limit
                .is_some_and(|limit| self.channel_points >= limit)
    }

    #[must_use]
    pub fn can_watch_drop_campaign(&self) -> bool {
        self.settings.farm_drops
            && self
                .stream
                .as_ref()
                .is_some_and(Stream::has_active_drop_campaign)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn assert_f64_eq(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < f64::EPSILON);
    }

    #[test]
    fn bet_defaults_match_go() {
        let bet = BetSettings::default();
        assert_eq!(bet.strategy, Strategy::Smart);
        assert_eq!(bet.percentage, Some(5));
        assert_eq!(bet.percentage_gap, Some(20));
        assert_eq!(bet.max_points, Some(50_000));
        assert_eq!(bet.minimum_points, Some(0));
        assert_eq!(bet.stealth_mode, Some(false));
        assert_eq!(bet.deduct_stake_on_place, Some(true));
        assert_eq!(bet.delay_mode, DelayMode::FromEnd);
        assert_eq!(bet.delay, Some(6.0));
    }

    #[test]
    fn streamer_defaults_propagate() {
        let streamer = StreamerSettings::default();
        assert_eq!(streamer.bet.strategy, Strategy::Smart);
        assert_eq!(streamer.bet.delay, Some(6.0));
        assert_eq!(streamer.irc_mode, IrcMode::Online);
    }

    #[test]
    fn multipliers_sum() {
        let streamer = Streamer {
            active_multipliers: vec![
                ActiveMultiplier { factor: 1.5 },
                ActiveMultiplier { factor: 2.0 },
            ],
            ..Streamer::default()
        };
        assert!(streamer.has_active_multipliers());
        assert_f64_eq(streamer.total_multiplier(), 3.5);
    }

    #[test]
    fn streamer_applies_channel_points_context() {
        let mut streamer = Streamer::default();
        streamer.apply_channel_points_context(
            -50,
            &[ActiveMultiplier { factor: 1.5 }],
            &[CommunityGoal {
                id: String::from("goal-1"),
                title: String::from("Goal"),
                is_in_stock: true,
                points_contributed: 5,
                amount_needed: 10,
                per_stream_user_maximum_contribution: 5,
                status: String::from("STARTED"),
            }],
        );

        assert_eq!(streamer.channel_points, 0);
        assert_eq!(
            streamer.active_multipliers,
            vec![ActiveMultiplier { factor: 1.5 }]
        );
        assert!(streamer.community_goals.contains_key("goal-1"));
        assert!(streamer.points_init);
    }

    #[test]
    fn community_goal_active_matches_runtime_rules() {
        assert!(CommunityGoal {
            id: String::from("goal-1"),
            title: String::from("Goal"),
            is_in_stock: true,
            points_contributed: 0,
            amount_needed: 10,
            per_stream_user_maximum_contribution: 5,
            status: String::from("STARTED"),
        }
        .is_active());
        assert!(!CommunityGoal {
            id: String::new(),
            title: String::from("Goal"),
            is_in_stock: true,
            points_contributed: 0,
            amount_needed: 10,
            per_stream_user_maximum_contribution: 5,
            status: String::from("STARTED"),
        }
        .is_active());
    }

    #[test]
    fn prediction_window_modes() {
        let mut streamer = Streamer::default();
        streamer.settings.bet.delay = Some(2.0);
        streamer.settings.bet.delay_mode = DelayMode::FromStart;
        assert_f64_eq(streamer.prediction_window_seconds(5.0), 2.0);

        streamer.settings.bet.delay_mode = DelayMode::FromEnd;
        assert_f64_eq(streamer.prediction_window_seconds(5.0), 3.0);

        streamer.settings.bet.delay_mode = DelayMode::Percentage;
        streamer.settings.bet.delay = Some(0.5);
        assert_f64_eq(streamer.prediction_window_seconds(10.0), 5.0);
    }

    #[test]
    fn stream_helpers() {
        let now = datetime!(2026-03-27 06:00 UTC);
        let mut stream = Stream::default();
        assert!(stream.update_required_at(now));
        stream.update(
            "id",
            "title",
            Game {
                display_name: Some(String::from("Game")),
                name: None,
            },
            Some(String::from("game-id")),
            &[String::from("drop-tag")],
            100,
            "drop-tag",
            now,
        );
        assert_eq!(stream.title, "title");
        assert_eq!(stream.game_id.as_deref(), Some("game-id"));
        assert_eq!(stream.broadcast_id, "id");
        assert!(stream.drops_tags);
        assert!(!stream.update_required_at(now));
    }

    #[test]
    fn stream_updates_join_at_one_minute_and_are_required_at_two() {
        let now = datetime!(2026-03-27 06:00 UTC);
        let ages = |seconds| {
            let stream = Stream {
                last_update: Some(now - time::Duration::seconds(seconds)),
                ..Stream::default()
            };
            (
                stream.update_joinable_at(now),
                stream.update_required_at(now),
                stream.update_leads_others_at(now),
            )
        };
        assert_eq!(ages(59), (false, false, false));
        assert_eq!(ages(60), (true, false, false));
        assert_eq!(ages(119), (true, false, false));
        assert_eq!(ages(120), (true, true, true));
        assert_eq!(ages(179), (true, true, true));
        assert_eq!(ages(180), (true, true, false));
        assert!(Stream::default().update_joinable_at(now));
        assert!(!Stream::default().update_leads_others_at(now));
    }

    #[test]
    fn stream_watch_progress_counts_only_bounded_positive_intervals() {
        let now = datetime!(2026-03-27 06:00 UTC);
        let mut stream = Stream {
            minute_watched: 3.0,
            last_minute_update: Some(now - time::Duration::seconds(20)),
            ..Stream::default()
        };
        let maximum_interval_seconds = 40;

        stream.update_minute_watched(now, maximum_interval_seconds);
        assert_f64_eq(stream.minute_watched, 10.0 / 3.0);

        stream.update_minute_watched(now + time::Duration::seconds(40), maximum_interval_seconds);
        assert_f64_eq(stream.minute_watched, 4.0);

        stream.update_minute_watched(now + time::Duration::minutes(5), maximum_interval_seconds);
        assert_f64_eq(stream.minute_watched, 4.0);
        assert_eq!(
            stream.last_minute_update,
            Some(now + time::Duration::minutes(5))
        );

        stream.update_minute_watched(now + time::Duration::minutes(4), maximum_interval_seconds);
        assert_f64_eq(stream.minute_watched, 4.0);
        assert_eq!(
            stream.last_minute_update,
            Some(now + time::Duration::minutes(4))
        );

        stream.reset_watch_progress();
        assert_f64_eq(stream.minute_watched, 0.0);
        assert!(stream.last_minute_update.is_none());
    }

    #[test]
    fn stream_game_name_prefers_display_name() {
        let mut stream = Stream::default();
        assert_eq!(stream.game_name(), "");
        stream.game = Some(Game {
            display_name: Some(String::from("My Game")),
            name: None,
        });
        assert_eq!(stream.game_name(), "My Game");
        stream.game = Some(Game {
            display_name: None,
            name: Some(String::from("Other")),
        });
        assert_eq!(stream.game_name(), "Other");
    }
}

/// Default rank for Drop targets not explicitly listed in user `drop_preferences`.
pub const DEFAULT_DROP_RANK: u16 = u16::MAX;

/// Coarse slack urgency bucket for Drop campaigns so expiring-soon targets
/// outrank distant ones without causing minute-by-minute ping-pong thrashing
/// between equal-deadline channels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DropUrgencyTier {
    /// Two hours or less of spare time before the reward becomes infeasible.
    Critical = 0,
    /// Up to 12 hours of spare time.
    Urgent = 1,
    /// Up to 48 hours of spare time.
    Soon = 2,
    /// More than 48 hours of spare time.
    Normal = 3,
}

/// A currently earnable reward on this channel, validated against its campaign.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DropWatchTarget {
    pub ends_at: OffsetDateTime,
    pub remaining_minutes: i64,
    pub observed_at: OffsetDateTime,
    /// Explicit user priority rank from `drop_preferences` (`0` = highest,
    /// [`DEFAULT_DROP_RANK`] = unlisted).
    pub rank: u16,
}

impl DropWatchTarget {
    #[must_use]
    pub const fn new(
        ends_at: OffsetDateTime,
        remaining_minutes: i64,
        observed_at: OffsetDateTime,
    ) -> Self {
        Self {
            ends_at,
            remaining_minutes,
            observed_at,
            rank: DEFAULT_DROP_RANK,
        }
    }

    #[must_use]
    pub const fn with_rank(mut self, rank: u16) -> Self {
        self.rank = rank;
        self
    }

    /// Spare seconds remaining after subtracting the required watch minutes.
    #[must_use]
    pub fn slack_seconds(self, now: OffsetDateTime) -> i64 {
        (self.ends_at - now)
            .whole_seconds()
            .saturating_sub(self.remaining_minutes.saturating_mul(60))
    }

    /// Coarse urgency tier derived from [`Self::slack_seconds`].
    #[must_use]
    pub fn urgency_tier(self, now: OffsetDateTime) -> DropUrgencyTier {
        let slack = self.slack_seconds(now);
        if slack <= 2 * 60 * 60 {
            DropUrgencyTier::Critical
        } else if slack <= 12 * 60 * 60 {
            DropUrgencyTier::Urgent
        } else if slack <= 48 * 60 * 60 {
            DropUrgencyTier::Soon
        } else {
            DropUrgencyTier::Normal
        }
    }

    #[must_use]
    pub fn feasible_at(self, now: OffsetDateTime) -> bool {
        self.remaining_minutes > 0
            && now >= self.observed_at
            && now - self.observed_at <= time::Duration::minutes(10)
            && self.slack_seconds(now) >= 0
    }
}
