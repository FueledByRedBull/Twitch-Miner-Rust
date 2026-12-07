use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use tm_domain::{OffsetDateTime, Streamer};
use tm_twitch::TwitchClient;

use super::watch::{
    apply_live_stream_update, handle_minute_watched_info_error, log_stream_presence_changes,
};
use super::{MinuteWatcherContext, MinuteWatcherState};
use crate::observability::{streamer_game_name, AppObservability};
use crate::status::HealthTracker;
use crate::WATCH_SELECTION_REFRESH_CONCURRENCY;

pub(super) struct MetadataRefreshHandle {
    handle: tokio::task::JoinHandle<usize>,
}

impl MetadataRefreshHandle {
    pub(super) fn new(handle: tokio::task::JoinHandle<usize>) -> Self {
        Self { handle }
    }

    pub(super) fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }

    fn abort(&self) {
        self.handle.abort();
    }

    async fn wait(mut self) -> std::result::Result<usize, tokio::task::JoinError> {
        std::pin::Pin::new(&mut self.handle).await
    }
}

impl Drop for MetadataRefreshHandle {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub(super) async fn reap_metadata_refresh(
    context: &MinuteWatcherContext,
    state: &mut MinuteWatcherState,
) {
    if !state
        .metadata_refresh
        .as_ref()
        .is_some_and(MetadataRefreshHandle::is_finished)
    {
        return;
    }
    let Some(handle) = state.metadata_refresh.take() else {
        return;
    };
    match handle.wait().await {
        Ok(0) => context.health.success("minute-metadata"),
        Ok(failures) => {
            context
                .health
                .failure("minute-metadata", "metadata-refresh");
            tracing::warn!(
                task = "minute-metadata",
                error_class = "metadata-refresh",
                failures,
                "watch selection metadata refresh failed"
            );
        }
        Err(error) => {
            context.health.failure("minute-metadata", "metadata-task");
            tracing::warn!(
                task = "minute-metadata",
                error_class = "metadata-task",
                %error,
                "watch selection metadata refresh task failed"
            );
        }
    }
}

pub(super) async fn stop_metadata_refresh(state: &mut MinuteWatcherState) {
    if let Some(handle) = state.metadata_refresh.take() {
        handle.abort();
        let _ = handle.wait().await;
    }
}

#[cfg(test)]
pub(crate) async fn refresh_watch_selection_metadata(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &Arc<TwitchClient>,
    streamers: &[Streamer],
    observability: &AppObservability,
    now: tm_runtime::RuntimeTime,
) -> usize {
    refresh_watch_selection_metadata_inner(
        runtime,
        twitch,
        streamers,
        observability,
        now,
        None,
        crate::drops::DropClaimCoordinator::default(),
    )
    .await
}

/// Channels to refresh in this pass. With Drops on, a pass with work reads the
/// whole Drops inventory, so when one channel comes due the others join it instead
/// of coming due one pass later and paying for another inventory read.
pub(crate) fn due_metadata_refreshes(
    streamers: &[Streamer],
    now: tm_runtime::RuntimeTime,
) -> Vec<&Streamer> {
    let refreshable: Vec<&Streamer> = streamers
        .iter()
        .filter(|streamer| streamer.is_online && !streamer.channel_id.trim().is_empty())
        .collect();
    let others_join = refreshable
        .iter()
        .filter_map(|streamer| streamer.stream.as_ref())
        .any(|stream| stream.update_leads_others_at(now));
    refreshable
        .into_iter()
        .filter(|streamer| {
            streamer.stream.as_ref().is_none_or(|stream| {
                stream.update_required_at(now) || (others_join && stream.update_joinable_at(now))
            })
        })
        .collect()
}

#[allow(clippy::too_many_lines)]
pub(super) async fn refresh_watch_selection_metadata_inner(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &Arc<TwitchClient>,
    streamers: &[Streamer],
    observability: &AppObservability,
    now: tm_runtime::RuntimeTime,
    health: Option<HealthTracker>,
    claim_coordinator: crate::drops::DropClaimCoordinator,
) -> usize {
    let mut failures = 0_usize;
    let mut refreshes = tokio::task::JoinSet::new();
    let should_claim_drops = streamers
        .iter()
        .any(|streamer| streamer.settings.claim_drops);
    // `None` when the inventory read failed: eligibility then keeps its
    // previous value, because a failed read is not evidence of no rewards.
    let mut inventory_drops = None;
    let mut diagnostics_inputs: Option<(
        tm_twitch::InventorySnapshot,
        Vec<tm_twitch::DropCatalogCampaign>,
        tm_config::DropPreferences,
    )> = None;
    let due = due_metadata_refreshes(streamers, now);
    let excluded_campaign_ids = Arc::new(
        if due
            .iter()
            .any(|streamer| streamer.settings.farm_drops || should_claim_drops)
        {
            match twitch.fetch_inventory_snapshot_typed().await {
                Ok(snapshot) => {
                    if !should_claim_drops {
                        if let Some(health) = health.as_ref() {
                            health.record_drop_inventory(&snapshot);
                        }
                    }
                    if should_claim_drops {
                        if let Err(error) = crate::drops::claim_inventory_drops_with_coordinator(
                            twitch,
                            "prompt",
                            &snapshot,
                            observability,
                            health.as_ref(),
                            &claim_coordinator,
                        )
                        .await
                        {
                            failures += 1;
                            tracing::warn!(
                                error_class = "prompt-drop-claim",
                                %error,
                                "prompt drop claim failed"
                            );
                        }
                    }
                    inventory_drops = Some(snapshot.drops.clone());
                    claim_coordinator.observe_inventory_progress(&snapshot.drops);
                    if let Some(health) = health.as_ref() {
                        health.set_drops_benched(
                            claim_coordinator.benched_status(std::time::Instant::now()),
                        );
                    }
                    let preferences = claim_coordinator.preferences();
                    let catalog = drop_catalog_for_link_check(
                        twitch,
                        claim_coordinator.account_link(),
                        !preferences.campaign_exclude.is_empty(),
                    )
                    .await;
                    let link_excluded = crate::drops::link_excluded_campaign_ids(
                        &snapshot,
                        &catalog,
                        claim_coordinator.account_link(),
                    );
                    let pref_excluded = crate::drops::preference_excluded_campaign_ids(
                        &snapshot,
                        &catalog,
                        &preferences,
                    );
                    let mut excluded = excluded_drop_campaign_ids(&snapshot);
                    excluded.extend(link_excluded);
                    excluded.extend(pref_excluded);
                    diagnostics_inputs = Some((snapshot, catalog, preferences));
                    excluded
                }
                Err(error) => {
                    failures += 1;
                    if let Some(health) = health.as_ref() {
                        health.failure("drop", "inventory-or-claim");
                    }
                    tracing::warn!(
                        error_class = "campaign-inventory",
                        %error,
                        "drop campaign inventory refresh failed"
                    );
                    HashSet::new()
                }
            }
        } else {
            HashSet::new()
        },
    );
    let inventory_drops = Arc::new(inventory_drops);
    for streamer in due {
        while refreshes.len() >= WATCH_SELECTION_REFRESH_CONCURRENCY {
            if let Some(result) = refreshes.join_next().await {
                failures += usize::from(log_watch_selection_refresh_result(result));
            }
        }

        let runtime = runtime.clone();
        let twitch = Arc::clone(twitch);
        let observability = observability.clone();
        let streamer = streamer.clone();
        let excluded_campaign_ids = Arc::clone(&excluded_campaign_ids);
        let claim_coordinator = claim_coordinator.clone();
        let inventory_drops = Arc::clone(&inventory_drops);
        refreshes.spawn(async move {
            let previous_game = streamer_game_name(&streamer);
            let Some(mut expected_generation) = runtime
                .begin_stream_update(streamer.channel_id.clone())
                .await?
            else {
                return Ok::<_, anyhow::Error>(());
            };
            let (streamer, info) = match twitch.fetch_stream_info(&streamer.username).await {
                Ok(info) => (streamer, info),
                Err(error) => {
                    let Some(recovered_streamer) = handle_minute_watched_info_error(
                        &runtime,
                        &twitch,
                        &streamer,
                        &observability,
                        now,
                        error,
                    )
                    .await?
                    else {
                        return Ok(());
                    };
                    let Some(generation) = runtime
                        .begin_stream_update(recovered_streamer.channel_id.clone())
                        .await?
                    else {
                        return Ok(());
                    };
                    expected_generation = generation;
                    let info = twitch
                        .fetch_stream_info(&recovered_streamer.username)
                        .await
                        .with_context(|| {
                            format!(
                                "refresh stream info after channel rename for {}",
                                recovered_streamer.username
                            )
                        })?;
                    (recovered_streamer, info)
                }
            };
            apply_live_stream_update(
                &runtime,
                &streamer,
                &info,
                &observability,
                now,
                expected_generation,
            )
            .await?;
            if let Some(inventory_drops) = inventory_drops.as_deref() {
                refresh_drop_campaign_eligibility(
                    &runtime,
                    &twitch,
                    &streamer,
                    &info,
                    &excluded_campaign_ids,
                    inventory_drops,
                    now,
                    &claim_coordinator,
                )
                .await?;
            }
            log_stream_presence_changes(
                &observability,
                &streamer,
                previous_game.as_deref(),
                &info.game_name,
            );
            Ok::<_, anyhow::Error>(())
        });
    }

    while let Some(result) = refreshes.join_next().await {
        failures += usize::from(log_watch_selection_refresh_result(result));
    }

    if let Some((snapshot, catalog, preferences)) = diagnostics_inputs {
        let online_ids: HashSet<&str> = streamers
            .iter()
            .filter(|s| s.is_online && s.settings.farm_drops && !s.channel_id.is_empty())
            .map(|s| s.channel_id.as_str())
            .collect();
        let offered = claim_coordinator.offered_campaigns_for(&online_ids);
        let report = crate::drops::analyze_drop_diagnostics(
            &snapshot,
            &catalog,
            &offered,
            claim_coordinator.account_link(),
            &preferences,
            observability.anonymize_logs(),
            now,
        );
        if let Some(health) = health.as_ref() {
            health.set_drop_diagnostics(report.status);
        }
        for warning in claim_coordinator.take_new_diagnostic_warnings(report.warnings) {
            tracing::warn!(
                task = "drop",
                error_class = warning.error_class,
                "{}",
                warning.message
            );
            observability.spawn_event(tm_observability::Event::DropStatus, warning.message);
        }
    }

    failures
}

/// The catalog is the only source for campaigns the account has not started, but
/// Twitch can withhold it, so the inventory's link data still applies without it.
async fn drop_catalog_for_link_check(
    twitch: &TwitchClient,
    account_link: tm_config::DropAccountLink,
    need_names: bool,
) -> Vec<tm_twitch::DropCatalogCampaign> {
    if account_link == tm_config::DropAccountLink::All && !need_names {
        return Vec::new();
    }
    twitch
        .fetch_drop_catalog_typed()
        .await
        .unwrap_or_else(|error| {
            tracing::debug!(error_class = "drop-catalog", %error, "drop catalog unavailable");
            Vec::new()
        })
}

fn excluded_drop_campaign_ids(snapshot: &tm_twitch::InventorySnapshot) -> HashSet<String> {
    // A finished campaign can leave the in-progress list, so a claimed reward
    // with no remaining inventory row also means there is nothing left to earn.
    let in_progress: HashSet<&str> = snapshot
        .drops
        .iter()
        .map(|drop| drop.campaign_id.as_str())
        .collect();
    let finished = snapshot
        .claimed_rewards
        .iter()
        .filter(|reward| !in_progress.contains(reward.campaign_id.as_str()))
        .map(|reward| reward.campaign_id.clone());
    snapshot
        .completed_campaign_ids
        .iter()
        .cloned()
        .chain(snapshot.subscription_only_campaign_ids.iter().cloned())
        .chain(finished)
        .collect()
}

fn log_watch_selection_refresh_result(
    result: std::result::Result<Result<()>, tokio::task::JoinError>,
) -> bool {
    match result {
        Ok(Ok(())) => false,
        Ok(Err(error)) => {
            tracing::warn!(
                task = "minute",
                error_class = "metadata-refresh",
                %error,
                "watch selection refresh failed"
            );
            true
        }
        Err(error) => {
            tracing::warn!(
                task = "minute",
                error_class = "metadata-refresh",
                %error,
                "watch selection refresh task failed"
            );
            true
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn refresh_drop_campaign_eligibility(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &TwitchClient,
    streamer: &Streamer,
    info: &tm_twitch::StreamInfo,
    excluded_campaign_ids: &HashSet<String>,
    inventory_drops: &[tm_twitch::InventoryDrop],
    now: OffsetDateTime,
    claim_coordinator: &crate::drops::DropClaimCoordinator,
) -> Result<()> {
    if !streamer.settings.farm_drops {
        return Ok(());
    }

    let now_instant = std::time::Instant::now();
    let has_game = !info.game_name.trim().is_empty()
        && info
            .game_id
            .as_deref()
            .is_some_and(|game_id| !game_id.trim().is_empty());
    if !has_game || claim_coordinator.is_benched(&streamer.channel_id, now_instant) {
        if !has_game {
            claim_coordinator.set_offered_campaigns(&streamer.channel_id, Vec::new());
        }
        runtime
            .set_drop_campaign_eligibility_if_current(
                streamer.channel_id.clone(),
                info.id.clone(),
                info.game_id.clone(),
                false,
            )
            .await?;
        return Ok(());
    }

    let campaign_ids = twitch
        .fetch_available_drop_campaigns_typed(&streamer.channel_id)
        .await
        .with_context(|| {
            format!(
                "refresh drop campaign eligibility for {}",
                streamer.username
            )
        })?;
    claim_coordinator.set_offered_campaigns(
        &streamer.channel_id,
        campaign_ids
            .iter()
            .filter(|id| !id.trim().is_empty())
            .cloned()
            .collect(),
    );
    let active_campaigns: Vec<String> = campaign_ids
        .into_iter()
        .filter(|campaign_id| {
            !claim_coordinator.is_benched_for_campaign(
                &streamer.channel_id,
                campaign_id,
                now_instant,
            )
        })
        .collect();
    let preferences = claim_coordinator.preferences();
    let (eligible, target, chosen_campaign) = crate::drops::channel_drop_target_with_campaign(
        inventory_drops,
        &active_campaigns,
        excluded_campaign_ids,
        &preferences,
        now,
    );
    claim_coordinator.set_active_campaign(&streamer.channel_id, chosen_campaign);
    runtime
        .set_drop_watch_target_if_current(
            &streamer.channel_id,
            &info.id,
            info.game_id.as_deref(),
            eligible,
            target,
        )
        .await?;
    Ok(())
}
