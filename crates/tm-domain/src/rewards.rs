//! Pure domain types and diff logic for global Twitch badge and quest tracking.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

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

#[cfg(test)]
#[path = "../tests/unit/rewards_tests.rs"]
mod tests;
