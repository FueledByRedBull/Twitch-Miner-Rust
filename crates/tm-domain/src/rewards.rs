//! Pure domain types and diff logic for global Twitch badge and quest tracking.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::types::Streamer;

/// Summary of an active Twitch reward/quest campaign.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewardCampaignSummary {
    pub id: String,
    pub name: String,
    pub is_sitewide: bool,
    pub game_name: Option<String>,
    pub starts_at: Option<OffsetDateTime>,
    pub ends_at: Option<OffsetDateTime>,
    pub groups: Vec<RewardGroupGoal>,
}

/// One watch-minute or subscription goal inside a reward campaign.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewardGroupGoal {
    pub id: String,
    pub minute_watched_goal: i64,
    pub subs_goal: i64,
    pub reward_names: Vec<String>,
}

/// Account progress on one reward group inside a campaign.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewardGroupProgress {
    pub campaign_id: String,
    pub group_id: String,
    pub status: String,
    pub current_minutes_watched: i64,
    pub goal_minutes: i64,
}

impl RewardGroupProgress {
    /// Progress percentage clamped to `0..=100`, or `None` when the goal is not
    /// minute-based.
    #[must_use]
    pub fn percent(&self) -> Option<u8> {
        if self.goal_minutes <= 0 {
            return None;
        }
        let clamped = self.current_minutes_watched.clamp(0, self.goal_minutes);
        let pct = clamped.saturating_mul(100) / self.goal_minutes;
        u8::try_from(pct.clamp(0, 100)).ok()
    }

    /// Completed 25% quarter (`0..=4`), or `None` when not minute-based.
    #[must_use]
    pub fn quarter(&self) -> Option<u8> {
        if self.goal_minutes <= 0 {
            return None;
        }
        let clamped = self.current_minutes_watched.clamp(0, self.goal_minutes);
        let q = clamped.saturating_mul(4) / self.goal_minutes;
        u8::try_from(q.clamp(0, 4)).ok()
    }
}

/// One global badge owned by the account.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EarnedBadge {
    pub set_id: String,
    pub version: String,
    pub title: String,
}

impl EarnedBadge {
    #[must_use]
    pub fn key(&self) -> String {
        format!("{}:{}", self.set_id, self.version)
    }
}

/// Normalized snapshot of reward/quest progress and owned badges.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewardProgressSnapshot {
    pub in_progress: Vec<RewardGroupProgress>,
    pub completed_campaign_ids: BTreeSet<String>,
    pub earned_badges: Vec<EarnedBadge>,
}

/// One noteworthy change between two consecutive [`RewardProgressSnapshot`]s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewardChange {
    QuestStarted {
        campaign_id: String,
        group_id: String,
    },
    QuestProgress {
        campaign_id: String,
        group_id: String,
        percent: u8,
    },
    QuestCompleted {
        campaign_id: String,
    },
    BadgeEarned {
        badge: EarnedBadge,
    },
}

/// Computes deterministic notification-worthy changes between `previous` and
/// `current`. Callers should seed `previous` from the first observation so
/// startup does not flood notifications for pre-existing badges or progress.
#[must_use]
pub fn diff_reward_snapshots(
    previous: &RewardProgressSnapshot,
    current: &RewardProgressSnapshot,
) -> Vec<RewardChange> {
    let mut changes = Vec::new();

    let prev_groups: BTreeMap<(&str, &str), &RewardGroupProgress> = previous
        .in_progress
        .iter()
        .map(|group| ((group.campaign_id.as_str(), group.group_id.as_str()), group))
        .collect();

    for group in &current.in_progress {
        let key = (group.campaign_id.as_str(), group.group_id.as_str());
        match prev_groups.get(&key) {
            None => {
                changes.push(RewardChange::QuestStarted {
                    campaign_id: group.campaign_id.clone(),
                    group_id: group.group_id.clone(),
                });
            }
            Some(old) => {
                if let (Some(old_q), Some(new_q)) = (old.quarter(), group.quarter()) {
                    if new_q > old_q && new_q < 4 {
                        changes.push(RewardChange::QuestProgress {
                            campaign_id: group.campaign_id.clone(),
                            group_id: group.group_id.clone(),
                            percent: new_q.saturating_mul(25),
                        });
                    }
                }
            }
        }
    }

    for campaign_id in current
        .completed_campaign_ids
        .difference(&previous.completed_campaign_ids)
    {
        changes.push(RewardChange::QuestCompleted {
            campaign_id: campaign_id.clone(),
        });
    }

    let prev_badges: BTreeSet<String> = previous
        .earned_badges
        .iter()
        .map(EarnedBadge::key)
        .collect();
    for badge in &current.earned_badges {
        if !prev_badges.contains(&badge.key()) {
            changes.push(RewardChange::BadgeEarned {
                badge: badge.clone(),
            });
        }
    }

    changes
}

/// An active, watch-minute-earnable global reward/quest campaign that can still
/// be completed before its deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RewardWatchTarget {
    pub campaign_id: String,
    pub is_sitewide: bool,
    pub game_name: Option<String>,
    pub ends_at: Option<OffsetDateTime>,
    pub remaining_minutes: i64,
}

impl RewardWatchTarget {
    /// Whether enough time remains before `ends_at` to finish `remaining_minutes`.
    #[must_use]
    pub fn feasible_at(&self, now: OffsetDateTime) -> bool {
        if self.remaining_minutes <= 0 {
            return false;
        }
        self.ends_at.is_none_or(|ends_at| {
            ends_at > now
                && (ends_at - now).whole_seconds() >= self.remaining_minutes.saturating_mul(60)
        })
    }

    /// Whether `streamer` is playing a game eligible for this reward target.
    #[must_use]
    pub fn matches_game(&self, stream_game_name: &str) -> bool {
        if self.is_sitewide {
            return true;
        }
        let Some(required) = self
            .game_name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
        else {
            return false;
        };
        let playing = stream_game_name.trim();
        !playing.is_empty() && playing.eq_ignore_ascii_case(required)
    }
}

/// Computes active, mathematically finishable watch-minute reward targets sorted
/// by earliest deadline, then shortest remaining watch time, then campaign ID.
///
/// Subscription-gated groups (`subs_goal > 0`) and already completed or
/// unfinishable campaigns are skipped.
#[must_use]
pub fn active_reward_watch_targets(
    campaigns: &[RewardCampaignSummary],
    progress: &RewardProgressSnapshot,
    now: OffsetDateTime,
) -> Vec<RewardWatchTarget> {
    let progress_by_key: BTreeMap<(&str, &str), &RewardGroupProgress> = progress
        .in_progress
        .iter()
        .map(|entry| ((entry.campaign_id.as_str(), entry.group_id.as_str()), entry))
        .collect();

    let mut targets = Vec::new();
    for campaign in campaigns {
        if campaign.id.trim().is_empty() || progress.completed_campaign_ids.contains(&campaign.id) {
            continue;
        }
        if campaign.starts_at.is_some_and(|start| start > now) {
            continue;
        }
        if campaign.ends_at.is_some_and(|end| end <= now) {
            continue;
        }
        if !campaign.is_sitewide
            && campaign
                .game_name
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
        {
            continue;
        }
        let mut best_remaining: Option<i64> = None;
        for group in &campaign.groups {
            if group.minute_watched_goal <= 0 || group.subs_goal > 0 {
                continue;
            }
            let current = match progress_by_key.get(&(campaign.id.as_str(), group.id.as_str())) {
                Some(entry) => {
                    if matches!(
                        entry.status.trim().to_ascii_uppercase().as_str(),
                        "COMPLETED" | "CLAIMED"
                    ) {
                        continue;
                    }
                    entry.current_minutes_watched.max(0)
                }
                None => 0,
            };
            let remaining = group.minute_watched_goal.saturating_sub(current);
            if remaining <= 0 {
                continue;
            }
            let candidate = RewardWatchTarget {
                campaign_id: campaign.id.clone(),
                is_sitewide: campaign.is_sitewide,
                game_name: campaign.game_name.clone(),
                ends_at: campaign.ends_at,
                remaining_minutes: remaining,
            };
            if candidate.feasible_at(now) && best_remaining.is_none_or(|prev| remaining < prev) {
                best_remaining = Some(remaining);
            }
        }
        if let Some(remaining_minutes) = best_remaining {
            targets.push(RewardWatchTarget {
                campaign_id: campaign.id.clone(),
                is_sitewide: campaign.is_sitewide,
                game_name: campaign.game_name.clone(),
                ends_at: campaign.ends_at,
                remaining_minutes,
            });
        }
    }

    targets.sort_by(|left, right| {
        left.ends_at
            .is_none()
            .cmp(&right.ends_at.is_none())
            .then_with(|| left.ends_at.cmp(&right.ends_at))
            .then_with(|| left.remaining_minutes.cmp(&right.remaining_minutes))
            .then_with(|| left.campaign_id.cmp(&right.campaign_id))
    });
    targets
}

/// Ordered logins of online, non-discovered, non-suspended configured channels
/// that can advance at least one feasible game-specific [`RewardWatchTarget`].
///
/// Sitewide quests already earn minutes from whichever channel is being watched,
/// so they intentionally return no steering candidates rather than locking a
/// watch slot away from fair rotation for no gain.
#[must_use]
pub fn reward_watch_logins(
    streamers: &[Streamer],
    targets: &[RewardWatchTarget],
    game_exclusions: &[String],
    now: OffsetDateTime,
) -> Vec<String> {
    let ordered_targets: Vec<&RewardWatchTarget> = targets
        .iter()
        .filter(|target| !target.is_sitewide && target.feasible_at(now))
        .collect();
    if ordered_targets.is_empty() {
        return Vec::new();
    }
    let excluded: HashSet<String> = game_exclusions
        .iter()
        .map(|game| game.trim().to_ascii_lowercase())
        .filter(|game| !game.is_empty())
        .collect();

    let mut seen = HashSet::new();
    let mut logins = Vec::new();
    for target in ordered_targets {
        for streamer in streamers {
            if !streamer.is_online
                || streamer.discovered
                || streamer
                    .watch_suspended_until
                    .is_some_and(|until| until > now)
                || seen.contains(&streamer.username)
            {
                continue;
            }
            let game = streamer
                .stream
                .as_ref()
                .map(crate::types::Stream::game_name)
                .unwrap_or_default();
            let game_lower = game.trim().to_ascii_lowercase();
            if !game_lower.is_empty() && excluded.contains(&game_lower) {
                continue;
            }
            if target.matches_game(&game) && seen.insert(streamer.username.clone()) {
                logins.push(streamer.username.clone());
            }
        }
    }
    logins
}

#[cfg(test)]
#[path = "../tests/unit/rewards_tests.rs"]
mod tests;
