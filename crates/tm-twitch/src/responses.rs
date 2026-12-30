use std::collections::{BTreeSet, HashMap};

use serde::de::DeserializeOwned;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tm_domain::{
    EarnedBadge, RewardCampaignSummary, RewardGroupGoal, RewardGroupProgress,
    RewardProgressSnapshot,
};

use crate::types::{
    campaign_is_unlinked, campaign_requires_link, ArchivedVideo, ArchivedVideosData,
    AvailableDropsData, ChannelPointsContext, ClaimBonusOutcome, ClaimDropOutcome,
    ClaimedDropReward, CommunityGoalContributionData, DropCatalogCampaign, DropCatalogData,
    FollowersData, GameDirectoryData, GqlResponse, InventoryData, InventoryDrop, InventorySnapshot,
    RecentClip, RecentClipsData, RewardCampaignsData, RewardListData, RewardProgressData,
    StreamInfo, StreamInfoData, TwitchClientError, UserContributionData, WatchStreakMilestone,
};

pub(crate) fn is_persisted_query_not_found(payload: &serde_json::Value) -> bool {
    payload
        .get("errors")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|errors| {
            errors.iter().any(|error| {
                error.get("message").and_then(serde_json::Value::as_str)
                    == Some("PersistedQueryNotFound")
            })
        })
}

/// Twitch reports a missing or rejected Client-Integrity token as a GraphQL
/// error whose message contains "integrity" (e.g. "failed integrity check").
pub(crate) fn is_integrity_message(message: &str) -> bool {
    message.to_ascii_lowercase().contains("integrity")
}

pub(crate) fn decode_gql_data<T>(
    payload: &serde_json::Value,
    context: &'static str,
) -> Result<T, TwitchClientError>
where
    T: DeserializeOwned,
{
    if is_persisted_query_not_found(payload) {
        return Err(TwitchClientError::PersistedQueryNotFound {
            operation: context.to_string(),
        });
    }
    let response: GqlResponse<T> = serde_json::from_value(payload.clone()).map_err(|error| {
        TwitchClientError::ProtocolDecode {
            context: context.to_string(),
            detail: error.to_string(),
            shape: redacted_response_shape(payload),
        }
    })?;
    if let Some(errors) = response.errors.filter(|errors| !errors.is_empty()) {
        if errors
            .iter()
            .any(|error| error.message.as_deref().is_some_and(is_integrity_message))
        {
            return Err(TwitchClientError::IntegrityRequired {
                context: context.to_string(),
            });
        }
        return Err(TwitchClientError::GqlErrors {
            context: context.to_string(),
            errors: format!("{} error(s)", errors.len()),
        });
    }
    response.data.ok_or(TwitchClientError::MissingField("data"))
}

/// Twitch reports a refused bet (for example a locked event or too few points)
/// inside `data.makePrediction.error` with no top-level GraphQL error.
pub(crate) fn validate_make_prediction_response(
    response: crate::types::MakePredictionData,
) -> Result<(), TwitchClientError> {
    let Some(error) = response.make_prediction.and_then(|payload| payload.error) else {
        return Ok(());
    };
    // Only a short upper-case enum code is echoed; anything else is withheld.
    let code = error
        .code
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code.bytes().all(|b| b.is_ascii_uppercase() || b == b'_')
        })
        .unwrap_or_else(|| String::from("UNKNOWN"));
    Err(TwitchClientError::MutationRejected {
        context: String::from("MakePrediction"),
        detail: format!("prediction rejected: {code}"),
    })
}

pub(crate) fn validate_typed_claim_bonus_response(
    response: crate::types::ClaimBonusData,
) -> Result<ClaimBonusOutcome, TwitchClientError> {
    let claim = response
        .claim
        .ok_or(TwitchClientError::MissingField("data.claimCommunityPoints"))?;
    if claim
        .error
        .as_ref()
        .and_then(|error| error.message.as_deref())
        .is_some_and(|message| !message.trim().is_empty())
    {
        return Err(TwitchClientError::MutationRejected {
            context: String::from("ClaimCommunityPoints"),
            detail: String::from("claim bonus response reported an error"),
        });
    }
    match claim
        .status
        .as_deref()
        .map(|status| status.trim().to_uppercase())
        .as_deref()
    {
        Some("SUCCESS") | None => Ok(ClaimBonusOutcome::Claimed),
        Some("ALREADY_CLAIMED") => Ok(ClaimBonusOutcome::AlreadyClaimed),
        Some(_) => Err(TwitchClientError::MutationRejected {
            context: String::from("ClaimCommunityPoints"),
            detail: String::from("unexpected claim bonus status"),
        }),
    }
}

pub(crate) fn validate_typed_claim_drop_response(
    response: crate::types::ClaimDropData,
) -> Result<ClaimDropOutcome, TwitchClientError> {
    let status =
        response
            .claim
            .and_then(|claim| claim.status)
            .ok_or(TwitchClientError::MissingField(
                "data.claimDropRewards.status",
            ))?;
    match status.trim().to_uppercase().as_str() {
        "ELIGIBLE_FOR_ALL" => Ok(ClaimDropOutcome::EligibleForAll),
        "DROP_INSTANCE_ALREADY_CLAIMED" => Ok(ClaimDropOutcome::AlreadyClaimed),
        status => Err(TwitchClientError::MutationRejected {
            context: String::from("DropsPage_ClaimDropRewards"),
            // The status is a bounded protocol enum, not user data or a response payload.
            // Include it to make operator diagnostics actionable without leaking raw JSON.
            detail: format!("unexpected drop claim status {status}"),
        }),
    }
}

pub(crate) fn validate_typed_community_goal_response(
    response: CommunityGoalContributionData,
) -> Result<(), TwitchClientError> {
    let contribution = response
        .contribution
        .ok_or(TwitchClientError::MissingField(
            "data.contributeCommunityPointsCommunityGoal",
        ))?;
    if contribution
        .error
        .is_some_and(|error| !error.trim().is_empty())
    {
        return Err(TwitchClientError::MutationRejected {
            context: String::from("ContributeCommunityPointsCommunityGoal"),
            detail: String::from("community goal response reported an error"),
        });
    }
    Ok(())
}

fn redacted_response_shape(payload: &serde_json::Value) -> String {
    match payload {
        serde_json::Value::Object(fields) => format!(
            "object(fields={}, has_data={}, has_errors={})",
            fields.len(),
            fields.contains_key("data"),
            fields.contains_key("errors")
        ),
        serde_json::Value::Array(items) => format!("array(length={})", items.len()),
        serde_json::Value::Null => String::from("null"),
        serde_json::Value::Bool(_) => String::from("boolean"),
        serde_json::Value::Number(_) => String::from("number"),
        serde_json::Value::String(_) => String::from("string"),
    }
}

pub(crate) fn channel_points_context_from_typed(
    data: crate::types::ChannelPointsData,
) -> Result<ChannelPointsContext, TwitchClientError> {
    let channel = data
        .community
        .ok_or(TwitchClientError::MissingField("data.community"))?
        .channel
        .ok_or(TwitchClientError::MissingField("data.community.channel"))?;
    let crate::types::ChannelPointsChannel {
        self_data,
        settings,
    } = channel;
    let channel_points_enabled = settings.as_ref().and_then(|settings| settings.is_enabled);
    let points = self_data
        .as_ref()
        .and_then(|self_data| self_data.points.as_ref());
    let balance = points
        .and_then(|points| points.balance)
        .or_else(|| (channel_points_enabled == Some(false)).then_some(0))
        .ok_or(TwitchClientError::MissingField(
            "data.community.channel.self.communityPoints.balance",
        ))?;
    let claim_id = points.and_then(|points| {
        points
            .available_claim
            .as_ref()
            .and_then(|claim| claim.id.clone())
    });
    let active_multipliers = points
        .map(|points| points.active_multipliers.clone())
        .unwrap_or_default();
    let community_goals = settings
        .filter(|_| channel_points_enabled != Some(false))
        .map(|settings| {
            settings
                .goals
                .iter()
                .cloned()
                .map(|goal| {
                    let id = goal.id.filter(|id| !id.trim().is_empty()).ok_or(
                        TwitchClientError::MissingField(
                            "data.community.channel.communityPointsSettings.goals.id",
                        ),
                    )?;
                    let points_contributed = goal.points_contributed.ok_or(
                        TwitchClientError::MissingField(
                            "data.community.channel.communityPointsSettings.goals.pointsContributed",
                        ),
                    )?;
                    let amount_needed = goal.amount_needed.ok_or(
                        TwitchClientError::MissingField(
                            "data.community.channel.communityPointsSettings.goals.amountNeeded",
                        ),
                    )?;
                    let per_stream_user_maximum_contribution = goal
                        .per_stream_user_maximum_contribution
                        .ok_or(TwitchClientError::MissingField(
                            "data.community.channel.communityPointsSettings.goals.perStreamUserMaximumContribution",
                        ))?;
                    if points_contributed < 0 {
                        return Err(TwitchClientError::InvalidField(
                            "data.community.channel.communityPointsSettings.goals.pointsContributed",
                        ));
                    }
                    if amount_needed < 0 {
                        return Err(TwitchClientError::InvalidField(
                            "data.community.channel.communityPointsSettings.goals.amountNeeded",
                        ));
                    }
                    if per_stream_user_maximum_contribution < 0 {
                        return Err(TwitchClientError::InvalidField(
                            "data.community.channel.communityPointsSettings.goals.perStreamUserMaximumContribution",
                        ));
                    }
                    Ok(tm_domain::CommunityGoal {
                        id,
                        title: goal.title.unwrap_or_default(),
                        is_in_stock: goal.is_in_stock,
                        points_contributed,
                        amount_needed,
                        per_stream_user_maximum_contribution,
                        status: goal.status.unwrap_or_default(),
                    })
                })
                .collect::<Result<Vec<_>, TwitchClientError>>()
        })
        .transpose()?
        .unwrap_or_default();

    Ok(ChannelPointsContext {
        balance,
        channel_points_enabled,
        claim_id,
        active_multiplier_count: active_multipliers.len(),
        active_multipliers,
        community_goals,
    })
}

pub(crate) fn stream_info_from_typed(
    data: StreamInfoData,
) -> Result<StreamInfo, TwitchClientError> {
    let user = data
        .user
        .ok_or(TwitchClientError::MissingField("data.user"))?;
    let stream = user
        .stream
        .ok_or(TwitchClientError::MissingField("data.user.stream"))?;
    let id = stream
        .id
        .ok_or(TwitchClientError::MissingField("data.user.stream.id"))?;
    let settings = user.broadcast_settings;
    let title = settings
        .as_ref()
        .and_then(|settings| settings.title.clone())
        .unwrap_or_default();
    let game = settings.and_then(|settings| settings.game);
    let game_name = game
        .as_ref()
        .and_then(|game| game.display_name.as_ref().or(game.name.as_ref()))
        .cloned()
        .unwrap_or_default();
    let game_id = game.and_then(|game| game.id);
    let tags = stream.tags.into_iter().filter_map(|tag| tag.id).collect();
    let created_at = stream
        .created_at
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok());

    Ok(StreamInfo {
        id,
        title,
        game_name,
        game_id,
        viewers_count: u32::try_from(stream.viewers_count.unwrap_or_default()).unwrap_or(u32::MAX),
        tags,
        created_at,
    })
}

pub(crate) fn watch_streak_milestone_from_typed(
    data: RewardListData,
) -> Result<Option<WatchStreakMilestone>, TwitchClientError> {
    let Some(envelope) = data
        .channel
        .and_then(|channel| channel.self_data)
        .and_then(|self_data| self_data.watch_streak_milestone)
    else {
        return Ok(None);
    };
    let Some(milestone) = envelope.milestone else {
        return Ok(None);
    };
    let Some(timestamp) = milestone
        .achievement_timestamp
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    else {
        return Ok(None);
    };
    let achievement_timestamp = OffsetDateTime::parse(timestamp, &Rfc3339).map_err(|_| {
        TwitchClientError::InvalidField(
            "data.channel.self.watchStreakMilestone.watchStreakMilestone.achievementTimestamp",
        )
    })?;
    let value = milestone
        .value
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(str::parse::<u32>)
        .transpose()
        .map_err(|_| {
            TwitchClientError::InvalidField(
                "data.channel.self.watchStreakMilestone.watchStreakMilestone.value",
            )
        })?;
    let expires_at = envelope
        .expires_at
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .map(|value| OffsetDateTime::parse(value, &Rfc3339))
        .transpose()
        .map_err(|_| {
            TwitchClientError::InvalidField("data.channel.self.watchStreakMilestone.expiresAt")
        })?;
    let missed_broadcast_ids = envelope
        .missed_streams
        .map(|streams| {
            streams
                .into_iter()
                .flat_map(|stream| stream.broadcast_identifiers)
                .map(|identifier| {
                    required_text(
                        identifier.id,
                        "data.channel.self.watchStreakMilestone.missedStreams.broadcastIdentifiers.id",
                    )
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    Ok(Some(WatchStreakMilestone {
        value,
        achievement_timestamp,
        expires_at,
        missed_broadcast_ids,
    }))
}

pub(crate) fn archived_videos_from_typed(
    data: ArchivedVideosData,
) -> Result<Vec<ArchivedVideo>, TwitchClientError> {
    let Some(user) = data.user else {
        return Ok(Vec::new());
    };
    let Some(videos) = user.videos else {
        return Ok(Vec::new());
    };
    videos
        .edges
        .into_iter()
        // GraphQL can retain an edge with a null node when that individual VOD
        // is unavailable. Keep validating every present node strictly so an
        // actual field-contract drift still fails the canary.
        .filter_map(|edge| edge.node)
        .map(|node| {
            let id = required_text(node.id, "data.user.videos.edges.node.id")?;
            let length_seconds = u32::try_from(node.length_seconds.ok_or(
                TwitchClientError::MissingField("data.user.videos.edges.node.lengthSeconds"),
            )?)
            .map_err(|_| {
                TwitchClientError::InvalidField("data.user.videos.edges.node.lengthSeconds")
            })?;
            let broadcast_id = node
                .broadcast_identifier
                .and_then(|identifier| identifier.id)
                .filter(|value| !value.trim().is_empty());
            Ok(ArchivedVideo {
                id,
                broadcast_id,
                length_seconds,
            })
        })
        .collect()
}

/// The cursor of the page after this one, if Twitch says there is one.
pub(crate) fn next_clips_cursor(data: &RecentClipsData) -> Option<String> {
    let clips = data.user.as_ref()?.clips.as_ref()?;
    clips
        .page_info
        .as_ref()
        .filter(|page_info| page_info.has_next_page)?;
    clips
        .edges
        .last()?
        .cursor
        .clone()
        .filter(|cursor| !cursor.is_empty())
}

pub(crate) fn recent_clips_from_typed(
    data: RecentClipsData,
) -> Result<Vec<RecentClip>, TwitchClientError> {
    let Some(user) = data.user else {
        return Ok(Vec::new());
    };
    let Some(clips) = user.clips else {
        return Ok(Vec::new());
    };
    clips
        .edges
        .into_iter()
        .map(|edge| {
            let node = edge.node.ok_or(TwitchClientError::MissingField(
                "data.user.clips.edges.node",
            ))?;
            let duration_seconds = node
                .duration_seconds
                .ok_or(TwitchClientError::MissingField(
                    "data.user.clips.edges.node.durationSeconds",
                ))?;
            if !duration_seconds.is_finite() || duration_seconds <= 0.0 {
                return Err(TwitchClientError::InvalidField(
                    "data.user.clips.edges.node.durationSeconds",
                ));
            }
            Ok(RecentClip {
                id: required_text(node.id, "data.user.clips.edges.node.id")?,
                slug: required_text(node.slug, "data.user.clips.edges.node.slug")?,
                url: required_text(node.url, "data.user.clips.edges.node.url")?,
                duration_seconds,
                broadcast_id: node
                    .broadcast_identifier
                    .and_then(|identifier| identifier.id)
                    .filter(|value| !value.trim().is_empty()),
            })
        })
        .collect()
}

fn required_text(value: Option<String>, field: &'static str) -> Result<String, TwitchClientError> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or(TwitchClientError::MissingField(field))
}

/// An unknown game slug answers with a null game, which is simply no channels.
pub(crate) fn game_directory_logins_from_typed(data: GameDirectoryData) -> Vec<String> {
    data.game
        .and_then(|game| game.streams)
        .map_or_else(Vec::new, |streams| streams.edges)
        .into_iter()
        .filter_map(|edge| edge.node?.broadcaster?.login)
        .filter(|login| !login.trim().is_empty())
        .collect()
}

pub(crate) fn drop_catalog_from_typed(
    data: DropCatalogData,
) -> Result<Vec<DropCatalogCampaign>, TwitchClientError> {
    data.current_user
        .ok_or(TwitchClientError::MissingField("data.currentUser"))?
        .campaigns
        .ok_or(TwitchClientError::DropCatalogWithheld)
}

pub(crate) fn available_drop_campaign_ids_from_typed(
    data: AvailableDropsData,
) -> Result<Vec<String>, TwitchClientError> {
    // Twitch returns a null channel/campaign list when the channel has no
    // currently available drops. The Go reference treats that shape as an
    // empty result, while entries in a present list still require valid IDs.
    let Some(channel) = data.channel else {
        return Ok(Vec::new());
    };
    let Some(campaigns) = channel.campaigns else {
        return Ok(Vec::new());
    };
    let mut ids = Vec::new();
    for campaign in campaigns {
        let id = campaign.id.filter(|id| !id.trim().is_empty()).ok_or(
            TwitchClientError::MissingField("data.channel.viewerDropCampaigns.id"),
        )?;
        // Inventory must still establish an unfinished reward when this metadata is absent.
        if campaign.drops.is_none_or(|drops| {
            drops.iter().any(|drop| {
                drop.required_subs.is_none_or(|subs| subs == 0)
                    && drop.required_minutes.is_none_or(|minutes| minutes > 0)
            })
        }) {
            ids.push(id);
        }
    }
    Ok(ids)
}

pub(crate) fn user_contributions_from_typed(
    data: UserContributionData,
) -> Result<Vec<(String, i64)>, TwitchClientError> {
    let contributions = data
        .user
        .ok_or(TwitchClientError::MissingField("data.user"))?
        .channel
        .ok_or(TwitchClientError::MissingField("data.user.channel"))?
        .self_data
        .ok_or(TwitchClientError::MissingField("data.user.channel.self"))?
        .community_points
        .ok_or(TwitchClientError::MissingField(
            "data.user.channel.self.communityPoints",
        ))?
        .contributions;
    contributions
        .into_iter()
        .map(|item| {
            let goal = item.goal.ok_or(TwitchClientError::MissingField(
                "data.user.channel.self.communityPoints.goalContributions.goal",
            ))?;
            let id = goal.id.filter(|id| !id.trim().is_empty()).ok_or(
                TwitchClientError::MissingField(
                    "data.user.channel.self.communityPoints.goalContributions.goal.id",
                ),
            )?;
            let points = item.points.ok_or(TwitchClientError::MissingField(
                "data.user.channel.self.communityPoints.goalContributions.userPointsContributedThisStream",
            ))?;
            if points < 0 {
                return Err(TwitchClientError::InvalidField(
                    "data.user.channel.self.communityPoints.goalContributions.userPointsContributedThisStream",
                ));
            }
            Ok((id, points))
        })
        .collect()
}

pub(crate) fn followers_page_from_typed(
    data: FollowersData,
) -> Result<crate::types::FollowersPage, TwitchClientError> {
    let follows = data
        .user
        .ok_or(TwitchClientError::MissingField("data.user"))?
        .follows
        .ok_or(TwitchClientError::MissingField("data.user.follows"))?;
    let edges = follows
        .edges
        .ok_or(TwitchClientError::MissingField("data.user.follows.edges"))?;
    let cursor = edges.last().and_then(|edge| edge.cursor.clone());
    let logins = edges
        .into_iter()
        .filter_map(|edge| edge.node.and_then(|node| node.login))
        .map(|login| login.to_lowercase())
        .collect();
    let page_info = follows.page_info.ok_or(TwitchClientError::MissingField(
        "data.user.follows.pageInfo",
    ))?;
    Ok(crate::types::FollowersPage {
        logins,
        has_next_page: page_info.has_next_page,
        cursor,
    })
}

pub(crate) fn inventory_snapshot_from_typed(
    data: InventoryData,
) -> Result<InventorySnapshot, TwitchClientError> {
    let inventory = data
        .current_user
        .ok_or(TwitchClientError::MissingField("data.currentUser"))?
        .inventory
        .ok_or(TwitchClientError::MissingField(
            "data.currentUser.inventory",
        ))?;
    let mut snapshot = InventorySnapshot {
        claimed_rewards: inventory
            .earned_rewards
            .into_iter()
            .flat_map(|rewards| rewards.edges)
            .filter_map(|edge| {
                let reward = edge.node?;
                if reward.status.as_deref() != Some("CLAIMED") {
                    return None;
                }
                let campaign_id = reward.campaign?.id;
                let benefit_id = reward.item?.id;
                if campaign_id.trim().is_empty() || benefit_id.trim().is_empty() {
                    return None;
                }
                let earned_at =
                    OffsetDateTime::parse(reward.earned_at.as_deref()?, &Rfc3339).ok()?;
                Some(ClaimedDropReward {
                    campaign_id,
                    benefit_id,
                    earned_at,
                })
            })
            .collect(),
        ..InventorySnapshot::default()
    };
    for campaign in inventory.campaigns.unwrap_or_default() {
        let campaign_complete = !campaign.drops.is_empty()
            && campaign.drops.iter().all(|drop| {
                drop.self_data
                    .as_ref()
                    .and_then(|progress| progress.is_claimed)
                    == Some(true)
            });
        if campaign_complete {
            if let Some(id) = campaign
                .id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
            {
                snapshot.completed_campaign_ids.push(id.to_owned());
            }
        }
        let campaign_subscription_only = campaign.drops.iter().any(|drop| {
            drop.self_data
                .as_ref()
                .and_then(|progress| progress.is_claimed)
                != Some(true)
        }) && campaign
            .drops
            .iter()
            .filter(|drop| {
                drop.self_data
                    .as_ref()
                    .and_then(|progress| progress.is_claimed)
                    != Some(true)
            })
            .all(|drop| drop.required_subs.is_some_and(|required| required > 0));
        if campaign_subscription_only {
            if let Some(id) = campaign
                .id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
            {
                snapshot.subscription_only_campaign_ids.push(id.to_owned());
            }
        }
        if let Some(id) = campaign
            .id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            if campaign_is_unlinked(campaign.self_data.as_ref()) {
                snapshot.unlinked_campaign_ids.push(id.to_owned());
            }
            if campaign_requires_link(campaign.account_link_url.as_deref()) {
                snapshot.link_required_campaign_ids.push(id.to_owned());
            }
        }
        snapshot.drops.extend(inventory_campaign_drops(campaign)?);
    }
    snapshot.completed_campaign_ids.sort_unstable();
    snapshot.completed_campaign_ids.dedup();
    snapshot.subscription_only_campaign_ids.sort_unstable();
    snapshot.subscription_only_campaign_ids.dedup();
    Ok(snapshot)
}

fn inventory_campaign_drops(
    campaign: crate::types::InventoryCampaign,
) -> Result<Vec<InventoryDrop>, TwitchClientError> {
    let mut drops = Vec::new();
    let claimed_ids: std::collections::HashSet<_> = campaign
        .drops
        .iter()
        .filter(|drop| drop.self_data.as_ref().and_then(|p| p.is_claimed) == Some(true))
        .filter_map(|drop| drop.id.clone())
        .collect();
    let campaign_name = campaign.name.or(campaign.display_name).unwrap_or_default();
    let game_name = campaign
        .game
        .as_ref()
        .and_then(crate::types::DropCatalogGame::resolved_name)
        .unwrap_or_default()
        .to_string();
    for drop in campaign.drops {
        let Some(self_data) = drop.self_data else {
            continue;
        };
        let drop_instance_id = self_data.drop_instance_id.unwrap_or_default();
        let id = drop.id.unwrap_or_default();
        if id.trim().is_empty() && drop_instance_id.trim().is_empty() {
            continue;
        }
        let required_minutes_watched = drop
            .required_minutes_watched
            .or(drop.required_progress)
            .ok_or(TwitchClientError::MissingField(
                "data.currentUser.inventory.timeBasedDrops.requiredMinutesWatched",
            ))?;
        let is_claimed = self_data.is_claimed.ok_or(TwitchClientError::MissingField(
            "data.currentUser.inventory.timeBasedDrops.self.isClaimed",
        ))?;
        let parse_date = |value: Option<&str>| {
            value.and_then(|value| {
                time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
                    .ok()
            })
        };
        let precondition_ids: Vec<String> = drop
            .precondition_drops
            .as_ref()
            .map(|requirements| {
                requirements
                    .iter()
                    .map(|p| p.id.trim())
                    .filter(|id| !id.is_empty())
                    .map(ToString::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let prerequisites_met = self_data.has_preconditions_met.or_else(|| {
            drop.precondition_drops
                .as_ref()
                .map(|requirements| requirements.iter().all(|p| claimed_ids.contains(&p.id)))
        });
        drops.push(InventoryDrop {
            id,
            campaign_id: campaign.id.clone().unwrap_or_default(),
            // A partial benefit set cannot prove that the entire reward was awarded.
            benefit_ids: drop
                .benefit_edges
                .unwrap_or_default()
                .into_iter()
                .map(|edge| edge.benefit?.id.filter(|id| !id.trim().is_empty()))
                .collect::<Option<Vec<_>>>()
                .unwrap_or_default(),
            starts_at: parse_date(drop.start_at.as_deref().or(campaign.start_at.as_deref())),
            ends_at: parse_date(drop.end_at.as_deref().or(campaign.end_at.as_deref())),
            prerequisites_met,
            precondition_ids,
            subscription_required: drop.required_subs.is_some_and(|n| n > 0),
            drop_instance_id,
            reward_name: drop
                .name
                .or_else(|| drop.benefit.and_then(|benefit| benefit.name))
                .unwrap_or_default(),
            campaign_name: campaign_name.clone(),
            game_name: game_name.clone(),
            current_minutes_watched: self_data
                .current_minutes_watched
                .or(self_data.current_progress)
                .unwrap_or_default(),
            required_minutes_watched,
            is_claimed,
        });
    }
    Ok(drops)
}

const MAX_REWARD_CAMPAIGNS: usize = 500;
const MAX_REWARD_GROUPS_PER_CAMPAIGN: usize = 64;
const MAX_EARNED_BADGES: usize = 5_000;

pub(crate) fn payload_has_integrity_error(payload: &serde_json::Value) -> bool {
    payload
        .get("errors")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|errors| {
            errors.iter().any(|error| {
                error
                    .get("message")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(is_integrity_message)
            })
        })
}

pub(crate) fn reward_campaigns_from_typed(
    data: RewardCampaignsData,
) -> Result<Vec<RewardCampaignSummary>, TwitchClientError> {
    let campaigns = data.campaigns.unwrap_or_default();
    if campaigns.len() > MAX_REWARD_CAMPAIGNS {
        return Err(TwitchClientError::InvalidField(
            "data.rewardCampaignsAvailableToUser",
        ));
    }
    let mut out = Vec::with_capacity(campaigns.len());
    for campaign in campaigns {
        let id = required_text(campaign.id, "data.rewardCampaignsAvailableToUser.id")?;
        let name = campaign.name.unwrap_or_default().trim().to_string();
        let parse_dt =
            |raw: Option<&str>| raw.and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok());
        let raw_groups = campaign.reward_groups.unwrap_or_default();
        if raw_groups.len() > MAX_REWARD_GROUPS_PER_CAMPAIGN {
            return Err(TwitchClientError::InvalidField(
                "data.rewardCampaignsAvailableToUser.rewardGroups",
            ));
        }
        let mut groups = Vec::with_capacity(raw_groups.len());
        for group in raw_groups {
            let group_id = required_text(
                group.id,
                "data.rewardCampaignsAvailableToUser.rewardGroups.id",
            )?;
            let req = group.unlock_requirements;
            let minute_watched_goal = req
                .as_ref()
                .and_then(|r| r.minute_watched_goal)
                .unwrap_or(0)
                .max(0);
            let subs_goal = req.as_ref().and_then(|r| r.subs_goal).unwrap_or(0).max(0);
            let reward_names = group
                .rewards
                .unwrap_or_default()
                .into_iter()
                .filter_map(|item| item.name.map(|n| n.trim().to_string()))
                .filter(|name| !name.is_empty())
                .collect();
            groups.push(RewardGroupGoal {
                id: group_id,
                minute_watched_goal,
                subs_goal,
                reward_names,
            });
        }
        out.push(RewardCampaignSummary {
            id,
            name,
            is_sitewide: campaign.is_sitewide.unwrap_or(false),
            game_name: campaign
                .game
                .and_then(|g| g.display_name)
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty()),
            starts_at: parse_dt(campaign.starts_at.as_deref()),
            ends_at: parse_dt(campaign.ends_at.as_deref()),
            groups,
        });
    }
    Ok(out)
}

pub(crate) fn reward_progress_from_typed<S: std::hash::BuildHasher>(
    data: RewardProgressData,
    goal_lookup: &HashMap<(String, String), i64, S>,
) -> Result<RewardProgressSnapshot, TwitchClientError> {
    let mut in_progress = Vec::new();
    let mut completed_campaign_ids = BTreeSet::new();

    if let Some(inventory) = data.current_user.and_then(|user| user.inventory) {
        let campaigns = inventory.in_progress.unwrap_or_default();
        if campaigns.len() > MAX_REWARD_CAMPAIGNS {
            return Err(TwitchClientError::InvalidField(
                "data.currentUser.inventory.viewerRewardDropCampaignsInProgress",
            ));
        }
        for campaign in campaigns {
            let campaign_id = required_text(
                campaign.id,
                "data.currentUser.inventory.viewerRewardDropCampaignsInProgress.id",
            )?;
            let groups = campaign.reward_groups.unwrap_or_default();
            if groups.len() > MAX_REWARD_GROUPS_PER_CAMPAIGN {
                return Err(TwitchClientError::InvalidField(
                    "data.currentUser.inventory.viewerRewardDropCampaignsInProgress.rewardGroups",
                ));
            }
            for group in groups {
                let group_id = required_text(
                    group.id,
                    "data.currentUser.inventory.viewerRewardDropCampaignsInProgress.rewardGroups.id",
                )?;
                let self_data = group.self_data;
                let status = self_data
                    .as_ref()
                    .and_then(|s| s.status.as_deref())
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let current_minutes_watched = self_data
                    .as_ref()
                    .and_then(|s| s.current_minutes_watched)
                    .unwrap_or(0)
                    .max(0);
                let goal_minutes = goal_lookup
                    .get(&(campaign_id.clone(), group_id.clone()))
                    .copied()
                    .unwrap_or(0);
                in_progress.push(RewardGroupProgress {
                    campaign_id: campaign_id.clone(),
                    group_id,
                    status,
                    current_minutes_watched,
                    goal_minutes,
                });
            }
        }
        let completed = inventory.completed.unwrap_or_default();
        if completed.len() > MAX_REWARD_CAMPAIGNS {
            return Err(TwitchClientError::InvalidField(
                "data.currentUser.inventory.completedRewardCampaigns",
            ));
        }
        for item in completed {
            let id = required_text(
                item.id,
                "data.currentUser.inventory.completedRewardCampaigns.id",
            )?;
            completed_campaign_ids.insert(id);
        }
    }

    let mut earned_badges = Vec::new();
    if let Some(badges) = data.channel_viewer.and_then(|viewer| viewer.earned_badges) {
        if badges.len() > MAX_EARNED_BADGES {
            return Err(TwitchClientError::InvalidField(
                "data.channelViewer.earnedBadges",
            ));
        }
        for badge in badges {
            let set_id = required_text(badge.set_id, "data.channelViewer.earnedBadges.setID")?;
            let version = required_text(badge.version, "data.channelViewer.earnedBadges.version")?;
            let title = badge.title.unwrap_or_default().trim().to_string();
            earned_badges.push(EarnedBadge {
                set_id,
                version,
                title,
            });
        }
    }

    Ok(RewardProgressSnapshot {
        in_progress,
        completed_campaign_ids,
        earned_badges,
    })
}

/// Parses a raw GraphQL JSON payload for `RewardCampaigns`. Exposed for tests
/// and fuzz targets.
pub fn parse_reward_campaigns_json(
    payload: &serde_json::Value,
) -> Result<Vec<RewardCampaignSummary>, TwitchClientError> {
    let data: RewardCampaignsData = decode_gql_data(payload, "RewardCampaigns")?;
    reward_campaigns_from_typed(data)
}

/// Parses a raw GraphQL JSON payload for `RewardProgress`. Exposed for tests
/// and fuzz targets.
pub fn parse_reward_progress_json<S: std::hash::BuildHasher>(
    payload: &serde_json::Value,
    goal_lookup: &HashMap<(String, String), i64, S>,
) -> Result<RewardProgressSnapshot, TwitchClientError> {
    let data: RewardProgressData = decode_gql_data(payload, "RewardProgress")?;
    reward_progress_from_typed(data, goal_lookup)
}
