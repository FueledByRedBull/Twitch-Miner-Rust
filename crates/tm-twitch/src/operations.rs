use serde_json::{json, Value};

use crate::types::GqlPersistedOperation;

const CHANNEL_POINTS_CONTEXT_QUERY: &str = "query ChannelPointsContext($channelLogin: String!) { community: user(login: $channelLogin) { channel { self { communityPoints { balance availableClaim { id } activeMultipliers { factor } } } communityPointsSettings { isEnabled goals { id title isInStock pointsContributed amountNeeded perStreamUserMaximumContribution status } } } } }";
const PLAYBACK_ACCESS_TOKEN_QUERY: &str = "query PlaybackAccessToken($login: String!, $isLive: Boolean!, $vodID: ID!, $isVod: Boolean!, $playerType: String!, $platform: String!) { streamPlaybackAccessToken(channelName: $login, params: {platform: $platform, playerBackend: \"mediaplayer\", playerType: $playerType}) @include(if: $isLive) { value signature __typename } videoPlaybackAccessToken(id: $vodID, params: {platform: $platform, playerBackend: \"mediaplayer\", playerType: $playerType}) @include(if: $isVod) { value signature __typename } }";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistedOperationContract {
    pub operation_name: &'static str,
    pub sha256_hash: &'static str,
    pub read_only: bool,
}

const OP_GET_ID_FROM_LOGIN: PersistedOperationContract = PersistedOperationContract {
    operation_name: "GetIDFromLogin",
    sha256_hash: "94e82a7b1e3c21e186daa73ee2afc4b8f23bade1fbbff6fe8ac133f50a2f58ca",
    read_only: true,
};
const OP_CHANNEL_FOLLOWS: PersistedOperationContract = PersistedOperationContract {
    operation_name: "ChannelFollows",
    sha256_hash: "eecf815273d3d949e5cf0085cc5084cd8a1b5b7b6f7990cf43cb0beadf546907",
    read_only: true,
};
const OP_CHANNEL_POINTS_CONTEXT: PersistedOperationContract = PersistedOperationContract {
    operation_name: "ChannelPointsContext",
    sha256_hash: "374314de591e69925fce3ddc2bcf085796f56ebb8cad67a0daa3165c03adc345",
    read_only: true,
};
const OP_IS_STREAM_LIVE: PersistedOperationContract = PersistedOperationContract {
    operation_name: "WithIsStreamLiveQuery",
    sha256_hash: "04e46329a6786ff3a81c01c50bfa5d725902507a0deb83b0edbf7abe7a3716ea",
    read_only: true,
};
const OP_STREAM_INFO_OVERLAY: PersistedOperationContract = PersistedOperationContract {
    operation_name: "VideoPlayerStreamInfoOverlayChannel",
    sha256_hash: "e785b65ff71ad7b363b34878335f27dd9372869ad0c5740a130b9268bcdbe7e7",
    read_only: true,
};
const OP_PLAYBACK_ACCESS_TOKEN: PersistedOperationContract = PersistedOperationContract {
    operation_name: "PlaybackAccessToken",
    sha256_hash: "2261fa3d1bca5600e62abfacd4bd9a62c5aeca2c5a7a03ddde2b9870f1b7eb57",
    read_only: true,
};
const OP_REWARD_LIST: PersistedOperationContract = PersistedOperationContract {
    operation_name: "RewardList",
    sha256_hash: "0b1471876d7647993731b9e3c6a13bf304c67fb31d07f06a945d42286ee377c4",
    read_only: true,
};
const OP_RECENT_ARCHIVED_VIDEOS: PersistedOperationContract = PersistedOperationContract {
    operation_name: "FilterableVideoTower_Videos",
    sha256_hash: "67004f7881e65c297936f32c75246470629557a393788fb5a69d6d9a25a8fd5f",
    read_only: true,
};
const OP_RECENT_CLIPS: PersistedOperationContract = PersistedOperationContract {
    operation_name: "ClipsCards__User",
    sha256_hash: "1cd671bfa12cec480499c087319f26d21925e9695d1f80225aae6a4354f23088",
    read_only: true,
};
const OP_CLAIM_COMMUNITY_POINTS: PersistedOperationContract = PersistedOperationContract {
    operation_name: "ClaimCommunityPoints",
    sha256_hash: "46aaeebe02c99afdf4fc97c7c0cba964124bf6b0af229395f1f6d1feed05b3d0",
    read_only: false,
};
const OP_COMMUNITY_MOMENT_CLAIM: PersistedOperationContract = PersistedOperationContract {
    operation_name: "CommunityMomentCallout_Claim",
    sha256_hash: "e2d67415aead910f7f9ceb45a77b750a1e1d9622c936d832328a0689e054db62",
    read_only: false,
};
const OP_JOIN_RAID: PersistedOperationContract = PersistedOperationContract {
    operation_name: "JoinRaid",
    sha256_hash: "c6a332a86d1087fbbb1a8623aa01bd1313d2386e7c63be60fdb2d1901f01a4ae",
    read_only: false,
};
const OP_MAKE_PREDICTION: PersistedOperationContract = PersistedOperationContract {
    operation_name: "MakePrediction",
    sha256_hash: "b44682ecc88358817009f20e69d75081b1e58825bb40aa53d5dbadcc17c881d8",
    read_only: false,
};
const OP_INVENTORY: PersistedOperationContract = PersistedOperationContract {
    operation_name: "Inventory",
    sha256_hash: "8337eb8541b314040b0edde0c09c5c7a2783ba1960aa9edfbf3bac16d0fec404",
    read_only: true,
};
const OP_VIEWER_DROPS_DASHBOARD: PersistedOperationContract = PersistedOperationContract {
    operation_name: "ViewerDropsDashboard",
    sha256_hash: "5a4da2ab3d5b47c9f9ce864e727b2cb346af1e3ea8b897fe8f704a97ff017619",
    read_only: true,
};
const OP_CLAIM_DROP_REWARDS: PersistedOperationContract = PersistedOperationContract {
    operation_name: "DropsPage_ClaimDropRewards",
    sha256_hash: "a455deea71bdc9015b78eb49f4acfbce8baa7ccbedd28e549bb025bd0f751930",
    read_only: false,
};
const OP_DROPS_HIGHLIGHT_AVAILABLE: PersistedOperationContract = PersistedOperationContract {
    operation_name: "DropsHighlightService_AvailableDrops",
    sha256_hash: "782dad0f032942260171d2d80a654f88bdd0c5a9dddc392e9bc92218a0f42d20",
    read_only: true,
};
const OP_DROP_CURRENT_SESSION: PersistedOperationContract = PersistedOperationContract {
    operation_name: "DropCurrentSessionContext",
    sha256_hash: "4d06b702d25d652afb9ef835d2a550031f1cf762b193523a92166f40ea3d142b",
    read_only: true,
};
const OP_DIRECTORY_PAGE_GAME: PersistedOperationContract = PersistedOperationContract {
    operation_name: "DirectoryPage_Game",
    sha256_hash: "86bcceb4e8b1a51256ff8eed8bd8aae4acacf80d737efe904f84f3aeadf8cafd",
    read_only: true,
};
const OP_USER_POINTS_CONTRIBUTION: PersistedOperationContract = PersistedOperationContract {
    operation_name: "UserPointsContribution",
    sha256_hash: "23ff2c2d60708379131178742327ead913b93b1bd6f665517a6d9085b73f661f",
    read_only: true,
};
const OP_CONTRIBUTE_COMMUNITY_GOAL: PersistedOperationContract = PersistedOperationContract {
    operation_name: "ContributeCommunityPointsCommunityGoal",
    sha256_hash: "5774f0ea5d89587d73021a2e03c3c44777d903840c608754a1be519f51e37bb6",
    read_only: false,
};

pub const PERSISTED_OPERATION_CONTRACTS: &[PersistedOperationContract] = &[
    OP_GET_ID_FROM_LOGIN,
    OP_CHANNEL_FOLLOWS,
    OP_CHANNEL_POINTS_CONTEXT,
    OP_IS_STREAM_LIVE,
    OP_STREAM_INFO_OVERLAY,
    OP_PLAYBACK_ACCESS_TOKEN,
    OP_REWARD_LIST,
    OP_RECENT_ARCHIVED_VIDEOS,
    OP_RECENT_CLIPS,
    OP_CLAIM_COMMUNITY_POINTS,
    OP_COMMUNITY_MOMENT_CLAIM,
    OP_JOIN_RAID,
    OP_MAKE_PREDICTION,
    OP_INVENTORY,
    OP_VIEWER_DROPS_DASHBOARD,
    OP_CLAIM_DROP_REWARDS,
    OP_DROPS_HIGHLIGHT_AVAILABLE,
    OP_DROP_CURRENT_SESSION,
    OP_DIRECTORY_PAGE_GAME,
    OP_USER_POINTS_CONTRIBUTION,
    OP_CONTRIBUTE_COMMUNITY_GOAL,
];

fn persisted(contract: PersistedOperationContract, variables: Value) -> GqlPersistedOperation {
    GqlPersistedOperation::new(contract.operation_name, contract.sha256_hash, variables)
}

#[must_use]
pub fn get_id_from_login(login: &str) -> GqlPersistedOperation {
    persisted(OP_GET_ID_FROM_LOGIN, json!({ "login": login }))
}

#[must_use]
pub fn channel_follows(limit: u32, order: &str) -> GqlPersistedOperation {
    persisted(
        OP_CHANNEL_FOLLOWS,
        json!({ "limit": limit, "order": order }),
    )
}

#[must_use]
pub fn channel_points_context(channel_login: &str) -> GqlPersistedOperation {
    persisted(
        OP_CHANNEL_POINTS_CONTEXT,
        json!({ "channelLogin": channel_login }),
    )
}

#[must_use]
pub(crate) fn channel_points_context_fallback(channel_login: &str) -> GqlPersistedOperation {
    channel_points_context(channel_login).with_query(CHANNEL_POINTS_CONTEXT_QUERY)
}

#[must_use]
pub fn is_stream_live(channel_id: &str) -> GqlPersistedOperation {
    persisted(OP_IS_STREAM_LIVE, json!({ "id": channel_id }))
}

#[must_use]
pub fn stream_info_overlay(channel_login: &str) -> GqlPersistedOperation {
    persisted(
        OP_STREAM_INFO_OVERLAY,
        json!({ "channel": channel_login.to_lowercase() }),
    )
}

#[must_use]
pub fn playback_access_token(channel_login: &str) -> GqlPersistedOperation {
    persisted(
        OP_PLAYBACK_ACCESS_TOKEN,
        json!({
            "isLive": true,
            "isVod": false,
            "login": channel_login.to_lowercase(),
            "playerType": "site",
            "platform": "web",
            "vodID": ""
        }),
    )
}

#[must_use]
pub(crate) fn playback_access_token_fallback(channel_login: &str) -> GqlPersistedOperation {
    playback_access_token(channel_login).with_query(PLAYBACK_ACCESS_TOKEN_QUERY)
}

#[must_use]
pub fn reward_list(channel_id: &str) -> GqlPersistedOperation {
    persisted(
        OP_REWARD_LIST,
        json!({
            "channelID": channel_id,
            "shouldIncludeAllSuspendedStreaks": false
        }),
    )
}

#[must_use]
pub fn recent_archived_videos(channel_login: &str) -> GqlPersistedOperation {
    persisted(
        OP_RECENT_ARCHIVED_VIDEOS,
        json!({
            "broadcastType": "ARCHIVE",
            "channelOwnerLogin": channel_login.to_lowercase(),
            "includePreviewBlur": false,
            "limit": 7,
            "videoSort": "TIME"
        }),
    )
}

#[must_use]
pub fn recent_clips(
    channel_login: &str,
    filter: &str,
    cursor: Option<&str>,
) -> GqlPersistedOperation {
    persisted(
        OP_RECENT_CLIPS,
        json!({
            "criteria": { "filter": filter },
            "cursor": cursor,
            "limit": 20,
            "login": channel_login.to_lowercase()
        }),
    )
}

#[must_use]
pub fn claim_community_points(channel_id: &str, claim_id: &str) -> GqlPersistedOperation {
    persisted(
        OP_CLAIM_COMMUNITY_POINTS,
        json!({ "input": { "channelID": channel_id, "claimID": claim_id } }),
    )
}

#[must_use]
pub fn community_moment_claim(moment_id: &str) -> GqlPersistedOperation {
    persisted(
        OP_COMMUNITY_MOMENT_CLAIM,
        json!({ "input": { "momentID": moment_id } }),
    )
}

#[must_use]
pub fn join_raid(raid_id: &str) -> GqlPersistedOperation {
    persisted(OP_JOIN_RAID, json!({ "input": { "raidID": raid_id } }))
}

#[must_use]
pub fn make_prediction(
    event_id: &str,
    outcome_id: &str,
    points: i64,
    transaction_id: &str,
) -> GqlPersistedOperation {
    persisted(
        OP_MAKE_PREDICTION,
        json!({
            "input": {
                "eventID": event_id,
                "outcomeID": outcome_id,
                "points": points,
                "transactionID": transaction_id
            }
        }),
    )
}

#[must_use]
pub fn inventory() -> GqlPersistedOperation {
    persisted(OP_INVENTORY, json!({ "fetchRewardCampaigns": true }))
}

#[must_use]
pub fn viewer_drops_dashboard() -> GqlPersistedOperation {
    persisted(
        OP_VIEWER_DROPS_DASHBOARD,
        json!({ "fetchRewardCampaigns": true }),
    )
}

#[must_use]
pub fn claim_drop_rewards(drop_instance_id: &str) -> GqlPersistedOperation {
    persisted(
        OP_CLAIM_DROP_REWARDS,
        json!({ "input": { "dropInstanceID": drop_instance_id } }),
    )
}

#[must_use]
pub fn drops_highlight_service_available(channel_id: &str) -> GqlPersistedOperation {
    persisted(
        OP_DROPS_HIGHLIGHT_AVAILABLE,
        json!({ "channelID": channel_id }),
    )
}

#[must_use]
pub fn drop_current_session(channel_id: &str) -> GqlPersistedOperation {
    persisted(
        OP_DROP_CURRENT_SESSION,
        json!({ "channelID": channel_id, "channelLogin": "" }),
    )
}

/// Live channels of a game that have Drops enabled, most viewed first.
#[must_use]
pub fn drops_enabled_game_directory(slug: &str, limit: u32) -> GqlPersistedOperation {
    game_directory(slug, limit, &["DROPS_ENABLED"])
}

/// Live channels of a game with no filter, most viewed first. It is the same
/// persisted operation as the Drops directory with an empty `systemFilters`.
#[must_use]
pub fn live_game_directory(slug: &str, limit: u32) -> GqlPersistedOperation {
    game_directory(slug, limit, &[])
}

fn game_directory(slug: &str, limit: u32, system_filters: &[&str]) -> GqlPersistedOperation {
    persisted(
        OP_DIRECTORY_PAGE_GAME,
        json!({
            "limit": limit,
            "slug": slug,
            "imageWidth": 50,
            "includeCostreaming": false,
            "options": {
                "broadcasterLanguages": [],
                "freeformTags": null,
                "includeRestricted": ["SUB_ONLY_LIVE"],
                "recommendationsContext": { "platform": "web" },
                "sort": "VIEWER_COUNT",
                "systemFilters": system_filters,
                "tags": [],
                "requestID": "JIRA-VXP-2397",
            },
            "sortTypeIsRecency": false,
        }),
    )
}

#[must_use]
pub fn user_points_contribution(channel_login: &str) -> GqlPersistedOperation {
    persisted(
        OP_USER_POINTS_CONTRIBUTION,
        json!({ "channelLogin": channel_login }),
    )
}

#[must_use]
pub fn contribute_community_goal(
    amount: i64,
    channel_id: &str,
    goal_id: &str,
    transaction_id: &str,
) -> GqlPersistedOperation {
    persisted(
        OP_CONTRIBUTE_COMMUNITY_GOAL,
        json!({
            "input": {
                "amount": amount,
                "channelID": channel_id,
                "goalID": goal_id,
                "transactionID": transaction_id
            }
        }),
    )
}

const REWARD_CAMPAIGNS_QUERY: &str = "query RewardCampaigns { rewardCampaignsAvailableToUser { id name startsAt endsAt isSitewide game { id displayName } rewardGroups { id unlockRequirements { minuteWatchedGoal subsGoal } rewards { id name } } } }";
const REWARD_PROGRESS_QUERY: &str = "query RewardProgress($login: String!) { currentUser { inventory { viewerRewardDropCampaignsInProgress { id rewardGroups { id self { status currentMinutesWatched } } } completedRewardCampaigns { id } } } channelViewer(userLogin: $login, channelLogin: $login) { earnedBadges { setID version title } } }";

/// Read-only raw GraphQL query for active global reward/quest campaigns.
#[must_use]
pub fn reward_campaigns_query() -> Value {
    json!({
        "operationName": "RewardCampaigns",
        "query": REWARD_CAMPAIGNS_QUERY,
        "variables": {}
    })
}

/// Read-only raw GraphQL query for account reward-group progress and earned
/// global badges.
#[must_use]
pub fn reward_progress_query(login: &str) -> Value {
    json!({
        "operationName": "RewardProgress",
        "query": REWARD_PROGRESS_QUERY,
        "variables": { "login": login.to_lowercase() }
    })
}
