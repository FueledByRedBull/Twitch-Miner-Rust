//! Global Twitch badge and quest progress tracking.
//!
//! Rides the existing 30-minute `drop` task cadence when opt-in
//! `track_rewards` is enabled. Performs read-only GQL queries only and never
//! issues badge-selection or track-selection mutations.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use tm_domain::{
    diff_reward_snapshots, RewardCampaignSummary, RewardChange, RewardProgressSnapshot,
};
use tm_observability::Event as DiscordEvent;
use tm_twitch::TwitchClient;

use crate::observability::AppObservability;
use crate::status::{HealthTracker, RewardInProgressStatus, RewardsStatus};

const REWARD_CAMPAIGNS_CACHE_TTL: Duration = Duration::from_secs(6 * 60 * 60);

#[derive(Default)]
pub(crate) struct RewardCoordinator {
    campaigns: Vec<RewardCampaignSummary>,
    campaigns_fetched_at: Option<Instant>,
    previous: Option<RewardProgressSnapshot>,
    completed_today: u64,
}

impl RewardCoordinator {
    pub(crate) async fn poll(
        &mut self,
        twitch: &TwitchClient,
        login: &str,
        observability: &AppObservability,
        health: &HealthTracker,
    ) {
        let now = Instant::now();
        let needs_catalog = self
            .campaigns_fetched_at
            .is_none_or(|at| now.duration_since(at) >= REWARD_CAMPAIGNS_CACHE_TTL);
        if needs_catalog {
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

        let goal_lookup: HashMap<(String, String), i64> = self
            .campaigns
            .iter()
            .flat_map(|campaign| {
                campaign.groups.iter().map(|group| {
                    (
                        (campaign.id.clone(), group.id.clone()),
                        group.minute_watched_goal,
                    )
                })
            })
            .collect();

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

        let anonymize = observability.anonymize_logs();
        let in_progress = snapshot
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
            .collect();

        health.set_rewards_status(RewardsStatus {
            tracked: self.campaigns.len(),
            in_progress,
            completed_today: self.completed_today,
            badges_owned: snapshot.earned_badges.len(),
        });
        self.previous = Some(snapshot);
    }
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
