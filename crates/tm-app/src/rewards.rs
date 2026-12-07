//! Global Twitch badge and quest progress tracking and opt-in slot steering.
//!
//! Rides the existing 30-minute `drop` task cadence when opt-in
//! `track_rewards` or `steer_rewards` is enabled. Performs read-only GQL
//! queries only and never issues badge-selection or track-selection mutations.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tm_domain::{
    active_reward_watch_targets, diff_reward_snapshots, RewardCampaignSummary, RewardChange,
    RewardProgressSnapshot, RewardWatchTarget,
};
use tm_observability::Event as DiscordEvent;
use tm_twitch::TwitchClient;

use crate::observability::AppObservability;
use crate::status::{HealthTracker, RewardInProgressStatus, RewardsStatus};

const REWARD_CAMPAIGNS_CACHE_TTL: Duration = Duration::from_secs(6 * 60 * 60);

/// Shared list of active, mathematically finishable watch-minute reward targets
/// published by [`RewardCoordinator`] and read by the minute watcher when
/// opt-in `steer_rewards` is enabled.
#[derive(Clone, Default)]
pub(crate) struct SharedRewardTargets(Arc<Mutex<Vec<RewardWatchTarget>>>);

impl SharedRewardTargets {
    pub(crate) fn set(&self, targets: Vec<RewardWatchTarget>) {
        *crate::utilities::lock(&self.0) = targets;
    }

    pub(crate) fn snapshot(&self) -> Vec<RewardWatchTarget> {
        crate::utilities::lock(&self.0).clone()
    }
}

#[derive(Default)]
pub(crate) struct RewardCoordinator {
    campaigns: Vec<RewardCampaignSummary>,
    campaigns_fetched_at: Option<Instant>,
    previous: Option<RewardProgressSnapshot>,
    completed_today: u64,
    track_rewards: bool,
    steer_rewards: bool,
    shared_targets: Option<SharedRewardTargets>,
}

impl RewardCoordinator {
    pub(crate) fn new(
        track_rewards: bool,
        steer_rewards: bool,
        shared_targets: Option<SharedRewardTargets>,
    ) -> Self {
        Self {
            track_rewards,
            steer_rewards,
            shared_targets,
            ..Self::default()
        }
    }
    pub(crate) async fn poll(
        &mut self,
        twitch: &TwitchClient,
        login: &str,
        observability: &AppObservability,
        health: &HealthTracker,
    ) {
        self.refresh_campaigns_if_due(twitch).await;
        let goal_lookup = build_goal_lookup(&self.campaigns);
        let snapshot = match twitch
            .fetch_reward_progress_typed(login, &goal_lookup)
            .await
        {
            Ok(snapshot) => snapshot,
            Err(error) => {
                tracing::warn!(
                    task = "drop",
                    error_class = "reward-progress",
                    %error,
                    "reward progress refresh failed"
                );
                return;
            }
        };

        let campaign_names: HashMap<&str, &str> = self
            .campaigns
            .iter()
            .map(|c| (c.id.as_str(), c.name.as_str()))
            .collect();

        if self.track_rewards {
            if let Some(previous) = self.previous.as_ref() {
                let changes = diff_reward_snapshots(previous, &snapshot);
                emit_changes(
                    &mut self.completed_today,
                    changes,
                    &campaign_names,
                    observability,
                )
                .await;
            }
        }

        let in_progress =
            build_in_progress_status(&snapshot, &campaign_names, observability.anonymize_logs());
        let steering_targets = self.update_steering_targets(&snapshot);
        health.set_rewards_status(RewardsStatus {
            tracked: self.campaigns.len(),
            in_progress,
            completed_today: self.completed_today,
            badges_owned: snapshot.earned_badges.len(),
            steering_enabled: self.steer_rewards,
            steering_targets,
        });
        self.previous = Some(snapshot);
    }

    async fn refresh_campaigns_if_due(&mut self, twitch: &TwitchClient) {
        let now = Instant::now();
        let needs_catalog = self
            .campaigns_fetched_at
            .is_none_or(|at| now.duration_since(at) >= REWARD_CAMPAIGNS_CACHE_TTL);
        if !needs_catalog {
            return;
        }
        match twitch.fetch_reward_campaigns_typed().await {
            Ok(campaigns) => {
                self.campaigns = campaigns;
                self.campaigns_fetched_at = Some(now);
            }
            Err(error) => {
                tracing::warn!(
                    task = "drop",
                    error_class = "reward-campaigns",
                    %error,
                    "reward campaigns refresh failed"
                );
            }
        }
    }

    fn update_steering_targets(&self, snapshot: &RewardProgressSnapshot) -> usize {
        if !self.steer_rewards {
            return 0;
        }
        let targets =
            active_reward_watch_targets(&self.campaigns, snapshot, crate::utilities::time_now());
        // Only game-specific quests actually steer a watch slot; sitewide quests
        // progress on any watched channel automatically.
        let count = targets.iter().filter(|target| !target.is_sitewide).count();
        if let Some(shared) = self.shared_targets.as_ref() {
            shared.set(targets);
        }
        count
    }
}

fn build_goal_lookup(campaigns: &[RewardCampaignSummary]) -> HashMap<(String, String), i64> {
    campaigns
        .iter()
        .flat_map(|campaign| {
            campaign.groups.iter().map(|group| {
                (
                    (campaign.id.clone(), group.id.clone()),
                    group.minute_watched_goal,
                )
            })
        })
        .collect()
}

fn build_in_progress_status(
    snapshot: &RewardProgressSnapshot,
    campaign_names: &HashMap<&str, &str>,
    anonymize: bool,
) -> Vec<RewardInProgressStatus> {
    snapshot
        .in_progress
        .iter()
        .map(|group| {
            let name = if anonymize {
                None
            } else {
                campaign_names
                    .get(group.campaign_id.as_str())
                    .copied()
                    .filter(|name| !name.is_empty())
                    .map(ToString::to_string)
            };
            RewardInProgressStatus {
                campaign_key: crate::status::anonymized_key("quest", &group.campaign_id),
                name,
                percent: group.percent(),
            }
        })
        .collect()
}

async fn emit_changes(
    completed_today: &mut u64,
    changes: Vec<RewardChange>,
    campaign_names: &HashMap<&str, &str>,
    observability: &AppObservability,
) {
    for change in changes {
        match change {
            RewardChange::QuestStarted { campaign_id, .. } => {
                let label = format_campaign_label(
                    &campaign_id,
                    campaign_names.get(campaign_id.as_str()).copied(),
                    observability.anonymize_logs(),
                );
                tracing::info!(operation = "reward_progress", "Quest started: {label}");
            }
            RewardChange::QuestProgress {
                campaign_id,
                percent,
                ..
            } => {
                let label = format_campaign_label(
                    &campaign_id,
                    campaign_names.get(campaign_id.as_str()).copied(),
                    observability.anonymize_logs(),
                );
                let message = format!("Quest {label} reached {percent}%");
                tracing::info!(operation = "reward_progress", "{message}");
                observability
                    .send_event(DiscordEvent::RewardProgress, &message)
                    .await;
            }
            RewardChange::QuestCompleted { campaign_id } => {
                *completed_today = completed_today.saturating_add(1);
                let label = format_campaign_label(
                    &campaign_id,
                    campaign_names.get(campaign_id.as_str()).copied(),
                    observability.anonymize_logs(),
                );
                let message = format!("Quest completed: {label}");
                tracing::info!(operation = "reward_progress", "{message}");
                observability
                    .send_event(DiscordEvent::RewardProgress, &message)
                    .await;
            }
            RewardChange::BadgeEarned { badge } => {
                let title = if badge.title.is_empty() {
                    badge.key()
                } else {
                    badge.title.clone()
                };
                let message = format!("Earned Twitch badge: {title}");
                tracing::info!(operation = "badge_earned", "{message}");
                observability
                    .send_event(DiscordEvent::BadgeEarned, &message)
                    .await;
            }
        }
    }
}

fn format_campaign_label(campaign_id: &str, name: Option<&str>, anonymize: bool) -> String {
    if !anonymize {
        if let Some(name) = name.filter(|name| !name.trim().is_empty()) {
            return name.to_string();
        }
    }
    crate::status::anonymized_key("quest", campaign_id)
}
