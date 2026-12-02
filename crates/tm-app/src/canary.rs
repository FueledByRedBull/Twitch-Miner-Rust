use std::path::Path;

use anyhow::{anyhow, Result};
use tm_auth::SessionKey;
use tm_config::ConfigFile;
use tm_domain::Streamer;
use tm_net::NetworkPolicy;
use tm_pubsub::{
    build_topic_batches, EventSubClient, EventSubClientSettings, EventSubConnectionEvent,
    EventSubSetupReport, PubSubClient, PubSubConnectionEvent,
};
use tm_twitch::{TwitchClient, TwitchClientError, TwitchEndpoints, TwitchFailureClass};

use crate::bootstrap::{load_and_validate_existing_session, DEFAULT_USER_AGENT};

#[derive(Debug)]
struct CanaryCheckError {
    stage: &'static str,
    source: anyhow::Error,
}

impl CanaryCheckError {
    fn new(stage: &'static str, source: impl Into<anyhow::Error>) -> Self {
        Self {
            stage,
            source: source.into(),
        }
    }
}

fn canary_step<T, E>(
    stage: &'static str,
    result: std::result::Result<T, E>,
) -> std::result::Result<T, CanaryCheckError>
where
    E: Into<anyhow::Error>,
{
    result.map_err(|error| CanaryCheckError::new(stage, error))
}

pub(crate) async fn run_read_only_canary(
    config: &ConfigFile,
    work_dir: &Path,
    http_client: reqwest::Client,
    network: &NetworkPolicy,
    session_key: Option<&SessionKey>,
) -> Result<()> {
    match tokio::time::timeout(
        std::time::Duration::from_secs(90),
        run_read_only_canary_inner(config, work_dir, http_client, network, session_key),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(anyhow!("canary failed: {}", canary_failure_message(&error))),
        Err(_) => Err(anyhow!("canary failed: overall:timeout")),
    }
}

async fn run_read_only_canary_inner(
    config: &ConfigFile,
    work_dir: &Path,
    http_client: reqwest::Client,
    network: &NetworkPolicy,
    session_key: Option<&SessionKey>,
) -> std::result::Result<(), CanaryCheckError> {
    let context = prepare_canary(config, work_dir, http_client, network, session_key).await?;
    let read_checks = run_canary_read_checks(config, &context).await?;
    run_canary_transport_checks(&context).await?;

    tracing::info!(
        read_operations = if read_checks.stream_info_checked {
            17
        } else {
            15
        },
        stream_info_applicable = read_checks.stream_info_checked,
        playback_preflight_applicable = read_checks.playback_checked,
        own_channel_id_present = !context.own_channel_id.is_empty(),
        "credential-safe Twitch canary passed"
    );
    Ok(())
}

struct CanaryContext {
    twitch: TwitchClient,
    own_channel_id: String,
    target: String,
    target_channel_id: String,
    prediction_eventsub_authorized: bool,
    tracked: Vec<Streamer>,
}

struct CanaryReadChecks {
    stream_info_checked: bool,
    playback_checked: bool,
}

async fn prepare_canary(
    config: &ConfigFile,
    work_dir: &Path,
    http_client: reqwest::Client,
    network: &NetworkPolicy,
    session_key: Option<&SessionKey>,
) -> std::result::Result<CanaryContext, CanaryCheckError> {
    let session = canary_step(
        "session",
        load_and_validate_existing_session(config, work_dir, http_client.clone(), session_key)
            .await,
    )?;
    let auth_token = session.auth_token().ok_or_else(|| {
        CanaryCheckError::new(
            "session-token",
            anyhow!("validated canary session has no auth token"),
        )
    })?;
    let twitch = TwitchClient::with_network(
        http_client,
        auth_token,
        DEFAULT_USER_AGENT,
        session.cookie_header_for_host("twitch.tv"),
        TwitchEndpoints::default(),
        network,
    );
    let prediction_eventsub_authorized = prediction_eventsub_authorized(&session);

    let own_channel_id = canary_step(
        "own-channel-id",
        twitch.fetch_channel_id(&config.username).await,
    )?;
    let target = canary_target(config).to_string();
    let target_channel_id =
        canary_step("target-channel-id", twitch.fetch_channel_id(&target).await)?;
    let _ = canary_step(
        "target-login-by-id",
        twitch.fetch_channel_login_by_id(&target_channel_id).await,
    )?;
    let base_settings = tm_config::build_base_streamer_settings(config);
    let override_settings =
        tm_config::build_override_settings(&base_settings, &config.streamer_overrides);
    let tracked = resolve_canary_streamers(
        config,
        &twitch,
        &target,
        &target_channel_id,
        &base_settings,
        &override_settings,
    )
    .await?;
    Ok(CanaryContext {
        twitch,
        own_channel_id,
        target,
        target_channel_id,
        prediction_eventsub_authorized,
        tracked,
    })
}

async fn run_canary_read_checks(
    config: &ConfigFile,
    context: &CanaryContext,
) -> std::result::Result<CanaryReadChecks, CanaryCheckError> {
    let _ = canary_step(
        "followers",
        context
            .twitch
            .fetch_followers(1, config.followers_order.as_str())
            .await,
    )?;
    let _ = canary_step(
        "channel-points-context",
        context
            .twitch
            .fetch_channel_points_context(&context.target)
            .await,
    )?;
    let _ = canary_step(
        "watch-streak-reward-list",
        context
            .twitch
            .fetch_watch_streak_milestone(&context.target_channel_id)
            .await,
    )?;
    let _ = canary_step(
        "archived-videos",
        context
            .twitch
            .fetch_recent_archived_videos(&context.target)
            .await,
    )?;
    let _ = canary_step(
        "recent-clips",
        context.twitch.fetch_recent_clips(&context.target).await,
    )?;
    let target_is_live = canary_step(
        "stream-live",
        context
            .twitch
            .is_stream_live(&context.target_channel_id)
            .await,
    )?;
    // The overlay operation validly returns `stream: null` while a channel is
    // offline. Match the runtime path and validate its live-only fields only
    // when Twitch reports that the target is currently live.
    let stream_info_checked = canary_step(
        "stream-info",
        fetch_stream_info_if_live(&context.twitch, &context.target, target_is_live).await,
    )?;
    let playback_checked = canary_step(
        "playback-preflight",
        prime_playback_if_live(&context.twitch, &context.target, target_is_live).await,
    )?;
    let inventory = canary_step("inventory", context.twitch.fetch_inventory_typed().await)?;
    tracing::info!(
        "Drops inventory metadata: rewards={} timed={} prerequisites={} partial={} feasible={}",
        inventory.len(),
        inventory
            .iter()
            .filter(|drop| drop.starts_at.is_some() && drop.ends_at.is_some())
            .count(),
        inventory
            .iter()
            .filter(|drop| drop.prerequisites_met.is_some())
            .count(),
        inventory
            .iter()
            .filter(|drop| !drop.is_claimed
                && drop.current_minutes_watched < drop.required_minutes_watched)
            .count(),
        inventory
            .iter()
            .filter(
                |drop| crate::drops::watch_target(drop, tm_domain::OffsetDateTime::now_utc())
                    .is_some()
            )
            .count(),
    );
    check_drop_catalog(context.twitch.fetch_drop_catalog_typed().await)?;
    let _ = canary_step(
        "available-drops",
        context
            .twitch
            .fetch_available_drop_campaigns_typed(&context.target_channel_id)
            .await,
    )?;
    let _ = canary_step(
        "points-contribution",
        context
            .twitch
            .fetch_user_points_contribution_typed(&context.target)
            .await,
    )?;
    check_game_directories(&context.twitch).await?;
    Ok(CanaryReadChecks {
        stream_info_checked,
        playback_checked,
    })
}

// Both directory filters back discovery (Drops games and streak games). An
// empty list is a valid answer; only the contract is checked.
async fn check_game_directories(
    twitch: &TwitchClient,
) -> std::result::Result<(), CanaryCheckError> {
    let _ = canary_step(
        "directory-drops",
        twitch
            .fetch_drops_enabled_channels_typed(CANARY_DIRECTORY_GAME, 1)
            .await,
    )?;
    let live = canary_step(
        "directory-live",
        twitch
            .fetch_live_channels_typed(CANARY_DIRECTORY_GAME, 1)
            .await,
    )?;
    // This directory is never empty, so an empty answer means the query broke.
    if live.is_empty() {
        return Err(CanaryCheckError::new(
            "directory-live",
            anyhow!("no live channels in {CANARY_DIRECTORY_GAME}"),
        ));
    }
    Ok(())
}

// Twitch decides per session whether to show the catalog, so a withheld one says
// nothing about the query contract. Every other error still fails the canary.
fn check_drop_catalog<T>(
    result: std::result::Result<T, TwitchClientError>,
) -> std::result::Result<(), CanaryCheckError> {
    match result {
        Err(TwitchClientError::DropCatalogWithheld) => {
            tracing::warn!("Twitch withheld the Drop campaign catalog from this session");
            Ok(())
        }
        result => canary_step("drops-dashboard", result).map(|_| ()),
    }
}

async fn run_canary_transport_checks(
    context: &CanaryContext,
) -> std::result::Result<(), CanaryCheckError> {
    canary_step(
        "eventsub",
        run_eventsub_canary(
            &context.twitch,
            &context.own_channel_id,
            context.prediction_eventsub_authorized,
            &context.tracked,
        )
        .await,
    )?;
    canary_step(
        "pubsub",
        run_pubsub_canary(
            &context.twitch,
            &context.own_channel_id,
            &context.tracked,
            CanaryTransport::PubSub,
        )
        .await,
    )?;
    canary_step(
        "hermes",
        run_pubsub_canary(
            &context.twitch,
            &context.own_channel_id,
            &context.tracked,
            CanaryTransport::Hermes,
        )
        .await,
    )?;
    Ok(())
}

/// A popular category, so the directory checks exercise a real result page.
const CANARY_DIRECTORY_GAME: &str = "just-chatting";

#[derive(Clone, Copy)]
enum CanaryTransport {
    PubSub,
    /// The fallback the runtime moves to when `PubSub` keeps failing.
    Hermes,
}

impl CanaryTransport {
    fn name(self) -> &'static str {
        match self {
            Self::PubSub => "PubSub",
            Self::Hermes => "Hermes",
        }
    }
}

fn prediction_eventsub_authorized(session: &tm_auth::AuthSession) -> bool {
    session.has_any_scope(&["channel:read:predictions", "channel:manage:predictions"])
}

fn canary_target(config: &ConfigFile) -> &str {
    config
        .streamers
        .first()
        .map_or(config.username.as_str(), String::as_str)
}

async fn resolve_canary_streamers(
    config: &ConfigFile,
    twitch: &TwitchClient,
    primary_login: &str,
    primary_channel_id: &str,
    base_settings: &tm_domain::StreamerSettings,
    override_settings: &std::collections::HashMap<String, tm_domain::StreamerSettings>,
) -> std::result::Result<Vec<Streamer>, CanaryCheckError> {
    let targets = if config.streamers.is_empty() {
        vec![config.username.clone()]
    } else {
        config.streamers.clone()
    };
    let mut tracked = Vec::with_capacity(targets.len());
    let mut seen = std::collections::HashSet::new();
    for login in targets {
        let normalized = login.trim().to_lowercase();
        if normalized.is_empty() || !seen.insert(normalized.clone()) {
            continue;
        }
        let channel_id = if normalized == primary_login.trim().to_lowercase() {
            primary_channel_id.to_string()
        } else {
            canary_step("tracked-channel-id", twitch.fetch_channel_id(&login).await)?
        };
        tracked.push(Streamer {
            username: login,
            channel_id,
            settings: override_settings
                .get(&normalized)
                .cloned()
                .unwrap_or_else(|| base_settings.clone()),
            ..Streamer::default()
        });
    }
    if tracked.is_empty() {
        return Err(CanaryCheckError::new(
            "tracked-streamers",
            anyhow!("canary has no valid tracked streamers"),
        ));
    }
    Ok(tracked)
}

async fn fetch_stream_info_if_live(
    twitch: &TwitchClient,
    target: &str,
    target_is_live: bool,
) -> std::result::Result<bool, TwitchClientError> {
    if !target_is_live {
        return Ok(false);
    }
    let _ = twitch.fetch_stream_info(target).await?;
    Ok(true)
}

async fn prime_playback_if_live(
    twitch: &TwitchClient,
    target: &str,
    target_is_live: bool,
) -> std::result::Result<bool, TwitchClientError> {
    if !target_is_live {
        return Ok(false);
    }
    twitch.prime_live_playback(target, "", false).await?;
    Ok(true)
}

fn canary_failure_message(error: &CanaryCheckError) -> String {
    format!("{}:{}", error.stage, canary_failure_class(&error.source))
}

async fn run_eventsub_canary(
    twitch: &TwitchClient,
    own_channel_id: &str,
    prediction_eventsub_authorized: bool,
    tracked: &[Streamer],
) -> Result<()> {
    let mut settings = EventSubClientSettings::with_network(
        tm_twitch::CLIENT_ID,
        twitch.auth_token(),
        twitch.network(),
    )?;
    settings.allow_prediction_scope_fallback = false;
    settings.authorized_prediction_broadcaster_id =
        prediction_eventsub_authorized.then(|| own_channel_id.to_string());
    settings.verify_subscriptions = true;
    let client = EventSubClient::new(settings);
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    let tracked = tracked.to_vec();
    let task = tokio::spawn(async move { client.connect_and_listen(&tracked, sender).await });
    let result = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let mut setup_verified = false;
        while let Some(message) = receiver.recv().await {
            match message {
                EventSubConnectionEvent::Setup(report) => {
                    validate_eventsub_canary_report(&report)?;
                    setup_verified = true;
                }
                EventSubConnectionEvent::Heartbeat if setup_verified => {
                    return Ok::<(), anyhow::Error>(());
                }
                EventSubConnectionEvent::Heartbeat | EventSubConnectionEvent::Event(_) => {}
            }
        }
        Err(anyhow!(
            "EventSub closed before welcome/subscription confirmation"
        ))
    })
    .await;
    task.abort();
    let _ = task.await;
    match result {
        Ok(result) => result,
        Err(_) => Err(anyhow!("EventSub handshake timeout")),
    }
}

fn validate_eventsub_canary_report(report: &EventSubSetupReport) -> Result<()> {
    if report.planned_subscriptions == 0
        || report.active_subscriptions != report.planned_subscriptions
        || report.failed_subscriptions != 0
        || !report.verified
        || report.capabilities.iter().any(|capability| {
            capability.active_subscription_types != capability.planned_subscription_types
        })
    {
        return Err(anyhow!("EventSub subscription verification failed"));
    }
    Ok(())
}

async fn run_pubsub_canary(
    twitch: &TwitchClient,
    user_id: &str,
    tracked: &[Streamer],
    transport: CanaryTransport,
) -> Result<()> {
    let name = transport.name();
    let topic_batches = build_topic_batches(user_id, tracked)?;
    if topic_batches.is_empty() {
        return Err(anyhow!("{name} canary has no configured topics"));
    }

    let expected_acknowledgements = topic_batches.iter().map(Vec::len).sum::<usize>();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(32);
    let auth_token = twitch.auth_token().to_string();
    let mut tasks = tokio::task::JoinSet::new();
    for topics in topic_batches {
        let sender = sender.clone();
        let auth_token = auth_token.clone();
        let tracked = tracked.to_vec();
        let network = twitch.network().clone();
        tasks.spawn(async move {
            match transport {
                CanaryTransport::PubSub => {
                    PubSubClient::with_network(network)
                        .connect_topics_and_listen(&topics, &auth_token, None, &tracked, sender)
                        .await
                }
                CanaryTransport::Hermes => {
                    tm_pubsub::connect_hermes_topics_and_listen(
                        &network,
                        &format!(
                            "{}?clientId={}",
                            tm_pubsub::HERMES_WEBSOCKET_URL,
                            tm_twitch::CLIENT_ID
                        ),
                        &topics,
                        &auth_token,
                        &tracked,
                        sender,
                    )
                    .await
                }
            }
        });
    }
    drop(sender);
    let result = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let mut acknowledged = 0_usize;
        loop {
            tokio::select! {
                message = receiver.recv() => match message {
                    Some(PubSubConnectionEvent::ListenAcknowledged { .. }) => {
                        acknowledged += 1;
                        if acknowledged == expected_acknowledgements {
                            return Ok(());
                        }
                    }
                    Some(PubSubConnectionEvent::ResponseError { .. }) => {
                        return Err(anyhow!("{name} LISTEN rejected"));
                    }
                    Some(PubSubConnectionEvent::Heartbeat | PubSubConnectionEvent::Event(_)) => {}
                    None => return Err(anyhow!("{name} closed before LISTEN confirmation")),
                },
                result = tasks.join_next() => {
                    return match result {
                        Some(Ok(Ok(()))) => Err(anyhow!("{name} closed before LISTEN confirmation")),
                        Some(Ok(Err(_))) => Err(anyhow!("{name} connection failed")),
                        Some(Err(_)) => Err(anyhow!("{name} connection task failed")),
                        None => Err(anyhow!("{name} connections ended before LISTEN confirmation")),
                    };
                }
            }
        }
    })
    .await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    match result {
        Ok(result) => result,
        Err(_) => Err(anyhow!("{name} LISTEN timeout")),
    }
}

// Explicit closures keep the two concrete error types visible at this privacy boundary.
#[allow(clippy::redundant_closure_for_method_calls)]
fn canary_failure_class(error: &anyhow::Error) -> &'static str {
    if let Some(error) = error.downcast_ref::<TwitchClientError>() {
        return match error.failure_class() {
            TwitchFailureClass::Unauthorized => "unauthorized",
            TwitchFailureClass::RateLimited => "rate-limited",
            TwitchFailureClass::ServerError => "server-error",
            TwitchFailureClass::Timeout => "timeout",
            TwitchFailureClass::ConnectionReset => "connection-reset",
            TwitchFailureClass::PersistedQueryNotFound => "persisted-query-not-found",
            TwitchFailureClass::IntegrityRequired => "integrity-required",
            TwitchFailureClass::Other => "contract-or-shape",
        };
    }
    if error.chain().any(|cause| cause.is::<reqwest::Error>()) {
        return "network";
    }
    if error
        .chain()
        .any(|cause| cause.is::<tm_auth::AuthClientError>())
    {
        return "auth";
    }
    "canary-check"
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verified_eventsub_report() -> EventSubSetupReport {
        EventSubSetupReport {
            planned_subscriptions: 1,
            active_subscriptions: 1,
            failed_subscriptions: 0,
            overflow_streamers: 0,
            total_cost: 1,
            max_total_cost: 10,
            verified: true,
            capabilities: vec![tm_pubsub::EventSubStreamerCapability {
                streamer_index: 0,
                presence_source: String::from("eventsub+gql-polling"),
                prediction_source: String::from("pubsub-compatibility"),
                raid_source: String::from("disabled"),
                planned_subscription_types: vec![String::from("stream.online")],
                active_subscription_types: vec![String::from("stream.online")],
                skipped_subscription_types: Vec::new(),
                failure_class: None,
            }],
        }
    }

    #[test]
    fn canary_failure_message_keeps_only_fixed_stage_and_failure_class() {
        let error = CanaryCheckError::new(
            "inventory",
            TwitchClientError::MissingField("sensitive-response-field"),
        );

        let message = canary_failure_message(&error);

        assert_eq!(message, "inventory:contract-or-shape");
        assert!(!message.contains("sensitive-response-field"));
    }

    #[test]
    fn only_a_withheld_drop_catalog_passes_without_a_result() {
        assert!(check_drop_catalog(Ok(())).is_ok());
        assert!(check_drop_catalog::<()>(Err(TwitchClientError::DropCatalogWithheld)).is_ok());

        let error = check_drop_catalog::<()>(Err(TwitchClientError::MissingField("data")));
        assert_eq!(
            error.err().map(|error| canary_failure_message(&error)),
            Some(String::from("drops-dashboard:contract-or-shape"))
        );
    }

    #[test]
    fn canary_failure_classes_are_stable_and_privacy_safe() {
        for (failure, expected) in [
            (TwitchFailureClass::Unauthorized, "unauthorized"),
            (TwitchFailureClass::RateLimited, "rate-limited"),
            (TwitchFailureClass::ServerError, "server-error"),
            (TwitchFailureClass::Timeout, "timeout"),
            (TwitchFailureClass::ConnectionReset, "connection-reset"),
            (
                TwitchFailureClass::PersistedQueryNotFound,
                "persisted-query-not-found",
            ),
            (TwitchFailureClass::IntegrityRequired, "integrity-required"),
            (TwitchFailureClass::Other, "contract-or-shape"),
        ] {
            let error = anyhow::Error::new(TwitchClientError::RemoteRequest {
                context: "canary-test",
                failure,
            });
            assert_eq!(canary_failure_class(&error), expected);
        }

        let auth = anyhow::Error::new(tm_auth::AuthClientError::MissingAccessToken);
        assert_eq!(canary_failure_class(&auth), "auth");
        assert_eq!(
            canary_failure_class(&anyhow!("local failure")),
            "canary-check"
        );

        let apq = CanaryCheckError::new(
            "inventory",
            TwitchClientError::PersistedQueryNotFound {
                operation: "Inventory".to_string(),
            },
        );
        let message = canary_failure_message(&apq);
        assert_eq!(message, "inventory:persisted-query-not-found");
        assert!(!message.contains("Inventory"));
    }

    #[test]
    fn canary_target_and_prediction_scope_follow_operator_configuration() {
        let mut config = ConfigFile {
            username: String::from("primary"),
            ..ConfigFile::default()
        };
        assert_eq!(canary_target(&config), "primary");
        config.streamers = vec![String::from("first"), String::from("second")];
        assert_eq!(canary_target(&config), "first");

        let mut session = tm_auth::AuthSession::new("primary", tm_auth::CookieStore::new());
        assert!(!prediction_eventsub_authorized(&session));
        session.set_scopes(["channel:read:predictions"]);
        assert!(prediction_eventsub_authorized(&session));
        session.set_scopes(["channel:manage:predictions"]);
        assert!(prediction_eventsub_authorized(&session));
    }

    #[tokio::test]
    async fn canary_streamer_resolution_normalizes_deduplicates_and_rejects_empty_input() {
        let twitch = TwitchClient::with_client(reqwest::Client::new(), "token", "canary-test");
        let base_settings = tm_domain::StreamerSettings {
            farm_drops: true,
            ..tm_domain::StreamerSettings::default()
        };
        let override_settings = tm_domain::StreamerSettings {
            claim_moments: true,
            ..tm_domain::StreamerSettings::default()
        };
        let overrides =
            std::collections::HashMap::from([(String::from("primary"), override_settings.clone())]);
        let config = ConfigFile {
            username: String::from("Primary"),
            streamers: vec![
                String::from(" Primary "),
                String::from("primary"),
                String::new(),
            ],
            ..ConfigFile::default()
        };

        let resolved = resolve_canary_streamers(
            &config,
            &twitch,
            "primary",
            "42",
            &base_settings,
            &overrides,
        )
        .await;
        assert!(resolved.is_ok());
        let resolved = resolved.unwrap_or_default();
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].channel_id, "42");
        assert_eq!(resolved[0].settings, override_settings);

        let fallback_config = ConfigFile {
            username: String::from("Primary"),
            streamers: Vec::new(),
            ..ConfigFile::default()
        };
        let fallback = resolve_canary_streamers(
            &fallback_config,
            &twitch,
            "primary",
            "42",
            &base_settings,
            &std::collections::HashMap::new(),
        )
        .await;
        assert!(fallback.is_ok());
        let fallback = fallback.unwrap_or_default();
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].settings, base_settings);

        let empty_config = ConfigFile {
            username: String::from("Primary"),
            streamers: vec![String::new(), String::from("   ")],
            ..ConfigFile::default()
        };
        let error = resolve_canary_streamers(
            &empty_config,
            &twitch,
            "primary",
            "42",
            &base_settings,
            &std::collections::HashMap::new(),
        )
        .await;
        assert_eq!(
            error.err().map(|error| error.stage),
            Some("tracked-streamers")
        );
    }

    #[tokio::test]
    async fn offline_to_live_race_does_not_require_live_only_stream_info() {
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::new(),
            "token",
            "ua",
            tm_twitch::TwitchEndpoints {
                twitch_url: String::from("http://127.0.0.1:9"),
                gql_url: String::from("http://127.0.0.1:9"),
                ..tm_twitch::TwitchEndpoints::default()
            },
        );

        assert!(matches!(
            fetch_stream_info_if_live(&twitch, "fixture", false).await,
            Ok(false)
        ));
        assert!(matches!(
            prime_playback_if_live(&twitch, "fixture", false).await,
            Ok(false)
        ));
    }

    #[test]
    fn eventsub_canary_requires_complete_verified_setup() {
        let mut report = verified_eventsub_report();

        assert!(validate_eventsub_canary_report(&report).is_ok());
        report.planned_subscriptions = 0;
        assert!(validate_eventsub_canary_report(&report).is_err());
        report = verified_eventsub_report();
        report.active_subscriptions = 0;
        assert!(validate_eventsub_canary_report(&report).is_err());
        report = verified_eventsub_report();
        report.failed_subscriptions = 1;
        assert!(validate_eventsub_canary_report(&report).is_err());
        report = verified_eventsub_report();
        report.verified = false;
        assert!(validate_eventsub_canary_report(&report).is_err());
        report = verified_eventsub_report();
        report.capabilities[0].active_subscription_types.clear();
        assert!(validate_eventsub_canary_report(&report).is_err());
    }
}
