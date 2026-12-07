//! Pure mining-domain types and decision logic.
//!
//! This crate has no transport, runtime, filesystem, or application dependency.
//! Its prediction, watch-selection, formatting, and settlement functions are
//! deterministic for the same validated inputs.

pub mod events;
pub mod formatting;
pub mod prediction;
pub mod rewards;
pub mod types;
pub mod watch;

pub use events::{
    CommunityGoalKind, MinerEvent, PlaybackType, PredictionChannelKind, PredictionUserKind,
};
pub use formatting::{
    format_channel_points, format_drop_progress, format_duration, format_points_with_suffix,
    progress_percent,
};
pub use prediction::{
    select_outcome, PredictionDecision, PredictionEvent, PredictionOutcome, PredictionSettlement,
    MAX_PREDICTION_POINTS,
};
pub use rewards::{
    active_reward_watch_targets, diff_reward_snapshots, reward_watch_logins, EarnedBadge,
    RewardCampaignSummary, RewardChange, RewardGroupGoal, RewardGroupProgress,
    RewardProgressSnapshot, RewardWatchTarget,
};
pub use time::OffsetDateTime;
pub use types::{
    ActiveMultiplier, BetSettings, CommunityGoal, Condition, DelayMode, DropUrgencyTier,
    DropWatchTarget, FilterCondition, FollowersOrder, Game, HistoryEntry, IrcMode, OutcomeKey,
    Strategy, Stream, Streamer, StreamerSettings, DEFAULT_DROP_RANK,
};
pub use watch::{
    default_watch_priorities, normalize_game_list, normalize_streamer_list, parse_watch_priorities,
    parse_watch_priority, pick_streamers_to_watch, should_join_chat, should_prioritize_streak,
    streak_priority_limit, watch_interval, ChannelScore, WatchPriority,
};
