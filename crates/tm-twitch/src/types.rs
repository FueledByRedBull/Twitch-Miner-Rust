use std::collections::BTreeMap;
use std::fmt;

use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tm_domain::{ActiveMultiplier, CommunityGoal, OffsetDateTime};

use crate::{GQL_URL, PLAYBACK_URL, TWITCH_URL};

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TwitchContractError {
    #[error("build id not found")]
    BuildIdNotFound,
    #[error("settings script not found")]
    SettingsScriptNotFound,
    #[error("primary spade_url JSON string not found in settings script")]
    SpadeUrlNotFound,
    #[error("primary spade_url value is not a valid JSON string")]
    InvalidSpadeUrlString,
}

#[derive(Debug, Error)]
pub enum TwitchClientError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("playback request failed for {context}: {failure:?}")]
    PlaybackRequest {
        context: &'static str,
        failure: TwitchFailureClass,
    },
    #[error("remote request failed for {context}: {failure:?}")]
    RemoteRequest {
        context: &'static str,
        failure: TwitchFailureClass,
    },
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("protocol response decode failed for {context}: {detail} ({shape})")]
    ProtocolDecode {
        context: String,
        detail: String,
        shape: String,
    },
    #[error("twitch contract error: {0}")]
    Contract(#[from] TwitchContractError),
    #[error("unexpected status {status} for {context}")]
    UnexpectedStatus {
        status: StatusCode,
        context: &'static str,
    },
    #[error("missing response field: {0}")]
    MissingField(&'static str),
    #[error("response body exceeded its size limit")]
    ResponseTooLarge,
    /// Twitch answered with a null campaign list instead of an empty one, which
    /// it does for sessions it will not show the catalog to. That is not "no
    /// campaigns" and must not be read as one.
    #[error("twitch withheld the Drop campaign catalog from this session")]
    DropCatalogWithheld,
    #[error("invalid response field: {0}")]
    InvalidField(&'static str),
    #[error("graphql errors for {context}: {errors}")]
    GqlErrors { context: String, errors: String },
    #[error("persisted query not found for {operation}")]
    PersistedQueryNotFound { operation: String },
    #[error("mutation rejected for {context}: {detail}")]
    MutationRejected { context: String, detail: String },
    /// Twitch refused the request for a missing or rejected Client-Integrity
    /// token. The miner cannot mint one: tokens minted outside a browser are
    /// flagged as bots, so this is reported rather than retried.
    #[error("twitch integrity check failed for {context}")]
    IntegrityRequired { context: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TwitchFailureClass {
    Unauthorized,
    RateLimited,
    ServerError,
    Timeout,
    ConnectionReset,
    PersistedQueryNotFound,
    IntegrityRequired,
    Other,
}

impl TwitchClientError {
    #[must_use]
    pub fn failure_class(&self) -> TwitchFailureClass {
        match self {
            Self::UnexpectedStatus { status, .. } if *status == StatusCode::UNAUTHORIZED => {
                TwitchFailureClass::Unauthorized
            }
            Self::UnexpectedStatus { status, .. } if *status == StatusCode::TOO_MANY_REQUESTS => {
                TwitchFailureClass::RateLimited
            }
            Self::UnexpectedStatus { status, .. } if status.is_server_error() => {
                TwitchFailureClass::ServerError
            }
            Self::Http(error) if error.is_timeout() => TwitchFailureClass::Timeout,
            Self::Http(error) if error.is_connect() || error.is_request() => {
                TwitchFailureClass::ConnectionReset
            }
            Self::PlaybackRequest { failure, .. } | Self::RemoteRequest { failure, .. } => *failure,
            Self::PersistedQueryNotFound { .. } => TwitchFailureClass::PersistedQueryNotFound,
            Self::IntegrityRequired { .. } => TwitchFailureClass::IntegrityRequired,
            _ => TwitchFailureClass::Other,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GqlPersistedQuery {
    pub version: u8,
    #[serde(rename = "sha256Hash")]
    pub sha256_hash: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GqlPersistedExtensions {
    #[serde(rename = "persistedQuery")]
    pub persisted_query: GqlPersistedQuery,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GqlPersistedOperation {
    #[serde(rename = "operationName")]
    pub operation_name: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<&'static str>,
    pub variables: serde_json::Value,
    pub extensions: GqlPersistedExtensions,
}

impl GqlPersistedOperation {
    #[must_use]
    pub fn new(
        operation_name: &'static str,
        sha256_hash: &'static str,
        variables: serde_json::Value,
    ) -> Self {
        Self {
            operation_name,
            query: None,
            variables,
            extensions: GqlPersistedExtensions {
                persisted_query: GqlPersistedQuery {
                    version: 1,
                    sha256_hash,
                },
            },
        }
    }

    #[must_use]
    pub fn with_query(mut self, query: &'static str) -> Self {
        self.query = Some(query);
        self
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct MinuteWatchedRequest {
    pub url: String,
    pub content_type: String,
    pub user_agent: String,
    pub body: String,
}

#[derive(Clone, PartialEq, Eq)]
pub struct GqlRequest {
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChannelPointsContext {
    pub balance: i64,
    /// `Some(false)` means the channel cannot earn points. `None` means Twitch
    /// omitted this optional capability marker and is retained as unknown.
    pub channel_points_enabled: Option<bool>,
    pub claim_id: Option<String>,
    pub active_multiplier_count: usize,
    pub active_multipliers: Vec<ActiveMultiplier>,
    pub community_goals: Vec<CommunityGoal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamInfo {
    pub id: String,
    pub title: String,
    pub game_name: String,
    pub game_id: Option<String>,
    pub viewers_count: u32,
    pub tags: Vec<String>,
    pub created_at: Option<tm_domain::OffsetDateTime>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchStreakMilestone {
    pub value: Option<u32>,
    pub achievement_timestamp: OffsetDateTime,
    pub expires_at: Option<OffsetDateTime>,
    pub missed_broadcast_ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivedVideo {
    pub id: String,
    pub broadcast_id: Option<String>,
    pub length_seconds: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecentClip {
    pub id: String,
    pub slug: String,
    pub url: String,
    pub duration_seconds: f64,
    pub broadcast_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GqlResponse<T> {
    pub(crate) data: Option<T>,
    #[serde(default)]
    pub(crate) errors: Option<Vec<GqlError>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GqlError {
    pub(crate) message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserIdData {
    pub(crate) user: Option<UserIdUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserIdUser {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserLoginData {
    pub(crate) user: Option<UserLoginUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserLoginUser {
    pub(crate) id: Option<String>,
    pub(crate) login: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct LiveStatusData {
    pub(crate) user: Option<LiveStatusUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct LiveStatusUser {
    pub(crate) stream: Option<LiveStatusStream>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct LiveStatusStream {
    pub(crate) _id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ChannelPointsData {
    pub(crate) community: Option<CommunityData>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CommunityData {
    pub(crate) channel: Option<ChannelPointsChannel>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ChannelPointsChannel {
    #[serde(rename = "self")]
    pub(crate) self_data: Option<ChannelSelfData>,
    #[serde(rename = "communityPointsSettings")]
    pub(crate) settings: Option<CommunityPointsSettings>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ChannelSelfData {
    #[serde(rename = "communityPoints")]
    pub(crate) points: Option<CommunityPointsData>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CommunityPointsData {
    pub(crate) balance: Option<i64>,
    #[serde(rename = "availableClaim")]
    pub(crate) available_claim: Option<AvailableClaim>,
    #[serde(rename = "activeMultipliers", default)]
    pub(crate) active_multipliers: Vec<ActiveMultiplier>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AvailableClaim {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CommunityPointsSettings {
    #[serde(rename = "isEnabled", default)]
    pub(crate) is_enabled: Option<bool>,
    #[serde(default)]
    pub(crate) goals: Vec<ProtocolCommunityGoal>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ProtocolCommunityGoal {
    pub(crate) id: Option<String>,
    pub(crate) title: Option<String>,
    #[serde(alias = "isInStock", default)]
    pub(crate) is_in_stock: bool,
    #[serde(alias = "pointsContributed")]
    pub(crate) points_contributed: Option<i64>,
    #[serde(alias = "amountNeeded", alias = "goal_amount")]
    pub(crate) amount_needed: Option<i64>,
    #[serde(
        alias = "perStreamUserMaximumContribution",
        alias = "per_stream_maximum_user_contribution"
    )]
    pub(crate) per_stream_user_maximum_contribution: Option<i64>,
    pub(crate) status: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct StreamInfoData {
    pub(crate) user: Option<StreamInfoUser>,
}

#[derive(Clone, Deserialize)]
pub(crate) struct PlaybackAccessTokenData {
    #[serde(rename = "streamPlaybackAccessToken")]
    pub(crate) stream_playback_access_token: Option<PlaybackAccessToken>,
}

#[derive(Clone, Deserialize)]
pub(crate) struct PlaybackAccessToken {
    pub(crate) signature: String,
    pub(crate) value: String,
}

impl fmt::Debug for MinuteWatchedRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MinuteWatchedRequest")
            .field("url", &"<redacted>")
            .field("content_type", &self.content_type)
            .field("user_agent", &self.user_agent)
            .field("body", &"<redacted>")
            .finish()
    }
}

impl fmt::Debug for GqlRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names = self.headers.keys().collect::<Vec<_>>();
        formatter
            .debug_struct("GqlRequest")
            .field("url", &"<redacted>")
            .field("header_names", &header_names)
            .field("body", &"<redacted>")
            .finish()
    }
}

impl fmt::Debug for PlaybackAccessTokenData {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PlaybackAccessTokenData")
            .field(
                "has_stream_playback_access_token",
                &self.stream_playback_access_token.is_some(),
            )
            .finish()
    }
}

impl fmt::Debug for PlaybackAccessToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PlaybackAccessToken")
            .field("signature", &"<redacted>")
            .field("value", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct StreamInfoUser {
    #[serde(rename = "broadcastSettings")]
    pub(crate) broadcast_settings: Option<BroadcastSettings>,
    pub(crate) stream: Option<ProtocolStream>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct BroadcastSettings {
    pub(crate) title: Option<String>,
    pub(crate) game: Option<ProtocolGame>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ProtocolGame {
    pub(crate) id: Option<String>,
    #[serde(rename = "displayName")]
    pub(crate) display_name: Option<String>,
    pub(crate) name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ProtocolStream {
    pub(crate) id: Option<String>,
    #[serde(rename = "createdAt")]
    pub(crate) created_at: Option<String>,
    #[serde(rename = "viewersCount")]
    pub(crate) viewers_count: Option<u64>,
    #[serde(default)]
    pub(crate) tags: Vec<ProtocolTag>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RewardListData {
    pub(crate) channel: Option<RewardListChannel>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RewardListChannel {
    #[serde(rename = "self")]
    pub(crate) self_data: Option<RewardListSelf>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RewardListSelf {
    #[serde(rename = "watchStreakMilestone")]
    pub(crate) watch_streak_milestone: Option<WatchStreakMilestoneEnvelope>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WatchStreakMilestoneEnvelope {
    #[serde(rename = "watchStreakMilestone")]
    pub(crate) milestone: Option<WatchStreakMilestoneData>,
    #[serde(rename = "expiresAt")]
    pub(crate) expires_at: Option<String>,
    #[serde(rename = "missedStreams")]
    pub(crate) missed_streams: Option<Vec<MissedStream>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct MissedStream {
    #[serde(rename = "broadcastIdentifiers", default)]
    pub(crate) broadcast_identifiers: Vec<BroadcastIdentifier>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WatchStreakMilestoneData {
    pub(crate) value: Option<String>,
    #[serde(rename = "achievementTimestamp")]
    pub(crate) achievement_timestamp: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ArchivedVideosData {
    pub(crate) user: Option<ArchivedVideosUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ArchivedVideosUser {
    pub(crate) videos: Option<ArchivedVideosConnection>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ArchivedVideosConnection {
    #[serde(default)]
    pub(crate) edges: Vec<ArchivedVideoEdge>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ArchivedVideoEdge {
    pub(crate) node: Option<ArchivedVideoNode>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ArchivedVideoNode {
    pub(crate) id: Option<String>,
    #[serde(rename = "broadcastIdentifier")]
    pub(crate) broadcast_identifier: Option<BroadcastIdentifier>,
    #[serde(rename = "lengthSeconds")]
    pub(crate) length_seconds: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct BroadcastIdentifier {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecentClipsData {
    pub(crate) user: Option<RecentClipsUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecentClipsUser {
    pub(crate) clips: Option<RecentClipsConnection>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecentClipsConnection {
    #[serde(default)]
    pub(crate) edges: Vec<RecentClipEdge>,
    #[serde(rename = "pageInfo", default)]
    pub(crate) page_info: Option<RecentClipsPageInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecentClipsPageInfo {
    #[serde(rename = "hasNextPage", default)]
    pub(crate) has_next_page: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecentClipEdge {
    #[serde(default)]
    pub(crate) cursor: Option<String>,
    pub(crate) node: Option<RecentClipNode>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RecentClipNode {
    pub(crate) id: Option<String>,
    pub(crate) slug: Option<String>,
    pub(crate) url: Option<String>,
    #[serde(rename = "durationSeconds")]
    pub(crate) duration_seconds: Option<f64>,
    #[serde(rename = "broadcastIdentifier")]
    pub(crate) broadcast_identifier: Option<BroadcastIdentifier>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ProtocolTag {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FollowersData {
    pub(crate) user: Option<FollowersUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FollowersUser {
    pub(crate) follows: Option<FollowersConnection>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FollowersConnection {
    pub(crate) edges: Option<Vec<FollowerEdge>>,
    #[serde(rename = "pageInfo")]
    pub(crate) page_info: Option<PageInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FollowerEdge {
    pub(crate) cursor: Option<String>,
    pub(crate) node: Option<FollowerNode>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct FollowerNode {
    pub(crate) login: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PageInfo {
    #[serde(rename = "hasNextPage", default)]
    pub(crate) has_next_page: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryData {
    #[serde(rename = "currentUser")]
    pub(crate) current_user: Option<InventoryUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryUser {
    pub(crate) inventory: Option<InventoryState>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryState {
    #[serde(rename = "dropCampaignsInProgress")]
    pub(crate) campaigns: Option<Vec<InventoryCampaign>>,
    #[serde(rename = "earnedDropRewards")]
    pub(crate) earned_rewards: Option<EarnedDropRewards>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct EarnedDropRewards {
    pub(crate) edges: Vec<EarnedDropRewardEdge>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct EarnedDropRewardEdge {
    pub(crate) node: Option<EarnedDropReward>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct EarnedDropReward {
    pub(crate) item: Option<DropPrecondition>,
    pub(crate) campaign: Option<DropPrecondition>,
    pub(crate) status: Option<String>,
    #[serde(rename = "earnedAt")]
    pub(crate) earned_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryCampaign {
    #[serde(rename = "startAt", default)]
    pub(crate) start_at: Option<String>,
    #[serde(rename = "endAt", default)]
    pub(crate) end_at: Option<String>,
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(rename = "displayName", default)]
    pub(crate) display_name: Option<String>,
    #[serde(default)]
    pub(crate) game: Option<DropCatalogGame>,
    #[serde(rename = "timeBasedDrops", default)]
    pub(crate) drops: Vec<InventoryTimeDrop>,
    #[serde(rename = "self", default)]
    pub(crate) self_data: Option<DropCampaignSelf>,
    #[serde(rename = "accountLinkURL", default)]
    pub(crate) account_link_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DropCampaignSelf {
    #[serde(rename = "isAccountConnected", default)]
    pub is_account_connected: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryTimeDrop {
    #[serde(default)]
    pub(crate) id: Option<String>,
    #[serde(rename = "startAt", default)]
    pub(crate) start_at: Option<String>,
    #[serde(rename = "endAt", default)]
    pub(crate) end_at: Option<String>,
    #[serde(rename = "preconditionDrops", default)]
    pub(crate) precondition_drops: Option<Vec<DropPrecondition>>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    pub(crate) benefit: Option<InventoryBenefit>,
    #[serde(rename = "benefitEdges")]
    pub(crate) benefit_edges: Option<Vec<InventoryBenefitEdge>>,
    #[serde(rename = "self")]
    pub(crate) self_data: Option<InventoryDropSelf>,
    #[serde(rename = "requiredMinutesWatched", default)]
    pub(crate) required_minutes_watched: Option<i64>,
    #[serde(rename = "requiredProgress", default)]
    pub(crate) required_progress: Option<i64>,
    #[serde(rename = "requiredSubs", default)]
    pub(crate) required_subs: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropPrecondition {
    pub(crate) id: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryBenefit {
    pub(crate) id: Option<String>,
    pub(crate) name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryBenefitEdge {
    pub(crate) benefit: Option<InventoryBenefit>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct InventoryDropSelf {
    #[serde(rename = "hasPreconditionsMet", default)]
    pub(crate) has_preconditions_met: Option<bool>,
    #[serde(rename = "dropInstanceID")]
    pub(crate) drop_instance_id: Option<String>,
    #[serde(rename = "currentMinutesWatched", default)]
    pub(crate) current_minutes_watched: Option<i64>,
    #[serde(rename = "currentProgress", default)]
    pub(crate) current_progress: Option<i64>,
    #[serde(rename = "isClaimed")]
    pub(crate) is_claimed: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropSessionData {
    #[serde(rename = "currentUser")]
    pub(crate) current_user: Option<DropSessionUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropSessionUser {
    #[serde(rename = "dropCurrentSession")]
    pub(crate) session: Option<DropSessionNode>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropSessionNode {
    pub(crate) channel: Option<DropSessionChannel>,
    #[serde(rename = "currentMinutesWatched")]
    pub(crate) current_minutes_watched: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropSessionChannel {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GameDirectoryData {
    pub(crate) game: Option<GameDirectoryGame>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GameDirectoryGame {
    pub(crate) streams: Option<GameDirectoryStreams>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GameDirectoryStreams {
    pub(crate) edges: Vec<GameDirectoryEdge>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GameDirectoryEdge {
    pub(crate) node: Option<GameDirectoryNode>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GameDirectoryNode {
    pub(crate) broadcaster: Option<GameDirectoryBroadcaster>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GameDirectoryBroadcaster {
    pub(crate) login: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropCatalogData {
    #[serde(rename = "currentUser")]
    pub(crate) current_user: Option<DropCatalogUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropCatalogUser {
    #[serde(rename = "dropCampaigns")]
    pub(crate) campaigns: Option<Vec<DropCatalogCampaign>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct DropCatalogGame {
    #[serde(rename = "displayName", default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

impl DropCatalogGame {
    #[must_use]
    pub fn resolved_name(&self) -> Option<&str> {
        self.display_name
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .or_else(|| {
                self.name
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
            })
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct DropCatalogCampaign {
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub game: Option<DropCatalogGame>,
    pub status: Option<String>,
    #[serde(rename = "self", default)]
    pub self_data: Option<DropCampaignSelf>,
    #[serde(rename = "accountLinkURL", default)]
    pub account_link_url: Option<String>,
}

impl DropCatalogCampaign {
    #[must_use]
    pub fn is_unlinked(&self) -> bool {
        campaign_is_unlinked(self.self_data.as_ref())
    }

    #[must_use]
    pub fn requires_link(&self) -> bool {
        campaign_requires_link(self.account_link_url.as_deref())
    }
}

pub(crate) fn campaign_is_unlinked(self_data: Option<&DropCampaignSelf>) -> bool {
    self_data.and_then(|data| data.is_account_connected) == Some(false)
}

pub(crate) fn campaign_requires_link(account_link_url: Option<&str>) -> bool {
    account_link_url.is_some_and(|url| !url.trim().is_empty())
}

/// The Drop session Twitch is currently crediting for this account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropSession {
    pub channel_id: Option<String>,
    pub current_minutes: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AvailableDropsData {
    pub(crate) channel: Option<AvailableDropsChannel>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AvailableDropsChannel {
    #[serde(rename = "viewerDropCampaigns")]
    pub(crate) campaigns: Option<Vec<AvailableDropCampaign>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AvailableDropCampaign {
    pub(crate) id: Option<String>,
    #[serde(rename = "timeBasedDrops")]
    pub(crate) drops: Option<Vec<AvailableWatchReward>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct AvailableWatchReward {
    #[serde(rename = "requiredSubs")]
    pub(crate) required_subs: Option<i64>,
    #[serde(rename = "requiredMinutesWatched")]
    pub(crate) required_minutes: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ViewerDropsDashboard {
    /// Twitch changes this experimental dashboard shape frequently. The
    /// envelope is typed while unknown fields are intentionally retained for
    /// forward compatibility and are never logged.
    #[serde(flatten)]
    pub fields: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContributionData {
    pub(crate) user: Option<UserContributionUser>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContributionUser {
    pub(crate) channel: Option<UserContributionChannel>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContributionChannel {
    #[serde(rename = "self")]
    pub(crate) self_data: Option<UserContributionSelf>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContributionSelf {
    #[serde(rename = "communityPoints")]
    pub(crate) community_points: Option<UserContributionPoints>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContributionPoints {
    #[serde(rename = "goalContributions", default)]
    pub(crate) contributions: Vec<UserContribution>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContribution {
    pub(crate) goal: Option<UserContributionGoal>,
    #[serde(rename = "userPointsContributedThisStream")]
    pub(crate) points: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UserContributionGoal {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub(crate) struct EmptyMutationData {}

#[derive(Debug, Clone, Deserialize, Default)]
pub(crate) struct MakePredictionData {
    #[serde(rename = "makePrediction")]
    pub(crate) make_prediction: Option<MakePredictionPayload>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct MakePredictionPayload {
    pub(crate) error: Option<MakePredictionError>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct MakePredictionError {
    pub(crate) code: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClaimBonusData {
    #[serde(rename = "claimCommunityPoints")]
    pub(crate) claim: Option<ClaimBonusMutation>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClaimBonusMutation {
    pub(crate) status: Option<String>,
    pub(crate) error: Option<MutationError>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClaimDropData {
    #[serde(rename = "claimDropRewards")]
    pub(crate) claim: Option<ClaimDropMutation>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClaimDropMutation {
    pub(crate) status: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CommunityGoalContributionData {
    #[serde(rename = "contributeCommunityPointsCommunityGoal")]
    pub(crate) contribution: Option<CommunityGoalContributionMutation>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CommunityGoalContributionMutation {
    pub(crate) error: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct MutationError {
    pub(crate) message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowersPage {
    pub logins: Vec<String>,
    pub has_next_page: bool,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntegrityDiagnostics {
    pub refusals: u64,
    pub last_refusal_unix: Option<u64>,
    pub last_refusal_operation: Option<String>,
    pub token_expires_at_unix: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InventoryDrop {
    pub id: String,
    pub campaign_id: String,
    pub benefit_ids: Vec<String>,
    pub starts_at: Option<time::OffsetDateTime>,
    pub ends_at: Option<time::OffsetDateTime>,
    pub prerequisites_met: Option<bool>,
    pub precondition_ids: Vec<String>,
    pub subscription_required: bool,
    pub drop_instance_id: String,
    pub reward_name: String,
    pub campaign_name: String,
    pub game_name: String,
    pub current_minutes_watched: i64,
    pub required_minutes_watched: i64,
    pub is_claimed: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InventorySnapshot {
    pub drops: Vec<InventoryDrop>,
    pub completed_campaign_ids: Vec<String>,
    pub subscription_only_campaign_ids: Vec<String>,
    pub unlinked_campaign_ids: Vec<String>,
    pub link_required_campaign_ids: Vec<String>,
    pub claimed_rewards: Vec<ClaimedDropReward>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedDropReward {
    pub campaign_id: String,
    pub benefit_id: String,
    pub earned_at: time::OffsetDateTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimBonusOutcome {
    Claimed,
    AlreadyClaimed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimDropOutcome {
    EligibleForAll,
    AlreadyClaimed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwitchEndpoints {
    pub twitch_url: String,
    pub gql_url: String,
    pub playback_url: String,
}

impl Default for TwitchEndpoints {
    fn default() -> Self {
        Self {
            twitch_url: TWITCH_URL.to_string(),
            gql_url: GQL_URL.to_string(),
            playback_url: PLAYBACK_URL.to_string(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RewardCampaignsData {
    #[serde(rename = "rewardCampaignsAvailableToUser", default)]
    pub(crate) campaigns: Option<Vec<RawRewardCampaign>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardCampaign {
    pub(crate) id: Option<String>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(rename = "startsAt", default)]
    pub(crate) starts_at: Option<String>,
    #[serde(rename = "endsAt", default)]
    pub(crate) ends_at: Option<String>,
    #[serde(rename = "isSitewide", default)]
    pub(crate) is_sitewide: Option<bool>,
    #[serde(default)]
    pub(crate) game: Option<DropCatalogGame>,
    #[serde(rename = "rewardGroups", default)]
    pub(crate) reward_groups: Option<Vec<RawRewardGroup>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardGroup {
    pub(crate) id: Option<String>,
    #[serde(rename = "unlockRequirements", default)]
    pub(crate) unlock_requirements: Option<RawRewardUnlockRequirements>,
    #[serde(default)]
    pub(crate) rewards: Option<Vec<RawRewardItem>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardUnlockRequirements {
    #[serde(rename = "minuteWatchedGoal", default)]
    pub(crate) minute_watched_goal: Option<i64>,
    #[serde(rename = "subsGoal", default)]
    pub(crate) subs_goal: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardItem {
    #[serde(default)]
    pub(crate) name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RewardProgressData {
    #[serde(rename = "currentUser", default)]
    pub(crate) current_user: Option<RawRewardProgressUser>,
    #[serde(rename = "channelViewer", default)]
    pub(crate) channel_viewer: Option<RawChannelViewer>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardProgressUser {
    #[serde(default)]
    pub(crate) inventory: Option<RawRewardProgressInventory>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardProgressInventory {
    #[serde(rename = "viewerRewardDropCampaignsInProgress", default)]
    pub(crate) in_progress: Option<Vec<RawRewardInProgressCampaign>>,
    #[serde(rename = "completedRewardCampaigns", default)]
    pub(crate) completed: Option<Vec<RawCompletedRewardCampaign>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardInProgressCampaign {
    pub(crate) id: Option<String>,
    #[serde(rename = "rewardGroups", default)]
    pub(crate) reward_groups: Option<Vec<RawRewardGroupProgress>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardGroupProgress {
    pub(crate) id: Option<String>,
    #[serde(rename = "self", default)]
    pub(crate) self_data: Option<RawRewardGroupSelf>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawRewardGroupSelf {
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(rename = "currentMinutesWatched", default)]
    pub(crate) current_minutes_watched: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawCompletedRewardCampaign {
    pub(crate) id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawChannelViewer {
    #[serde(rename = "earnedBadges", default)]
    pub(crate) earned_badges: Option<Vec<RawEarnedBadge>>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawEarnedBadge {
    #[serde(rename = "setID", default)]
    pub(crate) set_id: Option<String>,
    #[serde(default)]
    pub(crate) version: Option<String>,
    #[serde(default)]
    pub(crate) title: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_playback_and_request_secrets() {
        let minute = MinuteWatchedRequest {
            url: "https://usher.example/playlist?token=secret-playback".into(),
            content_type: "application/json".into(),
            user_agent: "test-agent".into(),
            body: "secret-minute-body".into(),
        };
        let gql = GqlRequest {
            url: "https://gql.example".into(),
            headers: BTreeMap::from([(
                String::from("Authorization"),
                String::from("OAuth secret-auth-token"),
            )]),
            body: "secret-gql-body".into(),
        };
        let playback = PlaybackAccessToken {
            signature: "secret-signature".into(),
            value: "secret-playback-token".into(),
        };
        let data = PlaybackAccessTokenData {
            stream_playback_access_token: Some(playback.clone()),
        };
        let output = format!("{minute:?} {gql:?} {playback:?} {data:?}");

        for secret in [
            "secret-playback",
            "secret-minute-body",
            "secret-auth-token",
            "secret-gql-body",
            "secret-signature",
            "secret-playback-token",
        ] {
            assert!(!output.contains(secret), "debug leaked {secret}");
        }
        assert!(output.contains("<redacted>"));
    }
}
