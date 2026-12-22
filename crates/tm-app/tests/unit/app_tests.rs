#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::env;
    use std::fs;
    use std::io::{self, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant as StdInstant};

    use crate::bootstrap::{
        env_has_value, has_override, import_session_token, load_config_with_fallback_using,
        load_or_login_session_with_auth_client, load_or_login_session_with_auth_client_and_retry,
        normalized_username, preview_config_with_fallback, should_fallback_to_user_config,
        validate_app_config, validate_timezone_override, TimezoneValidation,
        READ_ONLY_FILE_SYSTEM_ERROR,
    };
    use crate::context::{
        collect_context_refresh_results, record_context_refresh_health, refresh_snapshot_streamers,
        ContextRefreshSummary,
    };
    use crate::drops::{
        claim_available_drops, claim_inventory_drops, claim_inventory_drops_with_coordinator,
        drop_is_claimable, DropClaimCoordinator,
    };
    use crate::minute_watcher::{
        available_watch_logins, build_minute_watched_event, due_metadata_refreshes,
        handle_minute_watched_info_error, record_watch_attempt, refresh_watch_selection_metadata,
        released_watch_channel_ids, resolve_spade_url, send_minute_watched_for_streamer,
        send_minute_watched_with_spade_cache, watch_metadata_defect, watch_progress_resets,
        WatchAttemptOutcome, WatchFailureState,
    };
    use crate::observability::{
        format_resume_gap, streamer_game_name, AppObservability, AppObservabilitySettings,
    };
    use crate::pubsub::pubsub_reconnect_delay;
    use crate::runtime_effects::{
        evaluate_prediction, handle_claim_bonus_effect, maybe_skip_prediction_for_balance,
        prediction_wait_duration, stealth_offset_from_entropy, RuntimeEffectContext,
    };
    use crate::startup::{bootstrap_runtime_state, build_canary_logger_settings, load_targets};
    use crate::status::HealthTracker;
    use crate::utilities::new_session_id;
    use crate::watching::{minute_watcher_resume_gap, CachedSpadeUrl, SpadeCacheEntry};
    use crate::{build_runtime, Cli};
    use clap::Parser;
    use reqwest::StatusCode;
    use tm_auth::{AuthEndpoints, AuthSession, CookieStore, TokenPollOutcome, TwitchAuthClient};
    use tm_config::{AppPaths, ConfigError, ConfigFile};
    use tm_domain::{
        BetSettings, Condition, DelayMode, FilterCondition, Game, OffsetDateTime, OutcomeKey,
        PredictionDecision, PredictionEvent, PredictionOutcome, Stream, Streamer,
    };
    use tm_observability::DiscordClient;
    use tm_twitch::{InventoryDrop, TwitchClient, TwitchEndpoints};

    fn ts(seconds: i64) -> tm_runtime::RuntimeTime {
        OffsetDateTime::from_unix_timestamp(seconds).unwrap()
    }

    fn prediction_fixture(event_id: &str, streamer: Streamer) -> PredictionEvent {
        PredictionEvent {
            streamer,
            event_id: event_id.to_string(),
            title: String::from("Prediction"),
            status: String::from("ACTIVE"),
            created_at: ts(0),
            window_seconds: 30.0,
            outcomes: vec![PredictionOutcome {
                id: "outcome-1".into(),
                title: String::from("Outcome"),
                ..PredictionOutcome::default()
            }],
            decision: PredictionDecision::default(),
            bet_placed: false,
            bet_confirmed: false,
            result_type: String::new(),
            result_string: String::new(),
        }
    }

    fn prediction_effect_context(
        streamers: Vec<Streamer>,
        predictions: Vec<PredictionEvent>,
    ) -> (tm_runtime::RuntimeHandle, RuntimeEffectContext) {
        let mut state = tm_runtime::RuntimeState::from_targets(&ConfigFile::default(), &[], ts(0));
        state.streamers = streamers;
        state.predictions.extend(
            predictions
                .into_iter()
                .map(|event| (event.event_id.clone(), event)),
        );
        let runtime = tm_runtime::spawn_runtime_state(state);
        let context = RuntimeEffectContext::new(
            runtime.clone(),
            Arc::new(TwitchClient::with_client(
                reqwest::Client::new(),
                "token",
                "ua",
            )),
            String::from("user-1"),
            test_observability(),
            HealthTracker::default(),
        );
        (runtime, context)
    }

    async fn evaluate_prediction_ids(context: &RuntimeEffectContext, event_ids: &[&str]) {
        for event_id in event_ids {
            evaluate_prediction(context, event_id).await.unwrap();
        }
    }

    fn unique_temp_dir() -> PathBuf {
        env::temp_dir().join(format!(
            "tm-app-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn fixture_json(name: &str) -> String {
        fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../tests/fixtures")
                .join(name),
        )
        .unwrap()
    }

    fn bonus_streak_streamer() -> Streamer {
        Streamer {
            username: String::from("bonus-streak"),
            channel_id: String::from("701"),
            is_online: true,
            channel_points_enabled: Some(true),
            settings: tm_domain::StreamerSettings {
                watch_streak: true,
                ..tm_domain::StreamerSettings::default()
            },
            stream: Some(Stream {
                broadcast_id: String::from("broadcast-1"),
                stream_up_at: Some(ts(1)),
                watch_streak_missing: true,
                ..Stream::default()
            }),
            ..Streamer::default()
        }
    }

    fn bonus_streak_milestone_response() -> String {
        serde_json::json!({
            "data": {
                "channel": {
                    "self": {
                        "watchStreakMilestone": {
                            "watchStreakMilestone": {
                                "value": "5",
                                "achievementTimestamp": "2026-08-27T10:30:00Z"
                            },
                            "expiresAt": "2099-08-28T10:30:00Z",
                            "missedStreams": []
                        }
                    }
                }
            }
        })
        .to_string()
    }

    #[tokio::test]
    async fn bonus_claim_retries_unsent_connection_failure_but_keeps_unknown_outcome_reserved() {
        for connect_failure in [true, false] {
            let (mut endpoints, requests, server) =
                spawn_json_response_server(if connect_failure {
                    Vec::new()
                } else {
                    vec![String::from("{}")]
                });
            if connect_failure {
                let closed = TcpListener::bind("127.0.0.1:0").unwrap();
                endpoints.gql_url = format!("http://{}/gql", closed.local_addr().unwrap());
                drop(closed);
            }
            let twitch = TwitchClient::with_client_and_endpoints(
                reqwest::Client::new(),
                "token",
                "ua",
                endpoints,
            );
            let mut state =
                tm_runtime::RuntimeState::from_targets(&ConfigFile::default(), &[], ts(0));
            state.streamers = vec![Streamer {
                username: "alice".into(),
                channel_id: "701".into(),
                ..Streamer::default()
            }];
            let runtime = tm_runtime::spawn_runtime_state(state);
            let event = tm_domain::MinerEvent::ClaimAvailable {
                channel_id: "701".into(),
                claim_id: "claim-1".into(),
            };
            assert_eq!(
                runtime
                    .apply_event(event.clone(), ts(1))
                    .await
                    .unwrap()
                    .len(),
                1
            );
            let error = handle_claim_bonus_effect(
                &runtime,
                &twitch,
                "user-1",
                "701",
                "claim-1",
                &test_observability(),
                &HealthTracker::default(),
            )
            .await
            .unwrap_err();
            if connect_failure {
                assert!(
                    matches!(error.downcast_ref::<tm_twitch::TwitchClientError>(), Some(tm_twitch::TwitchClientError::Http(error)) if error.is_connect())
                );
            }
            server.join().unwrap();
            assert_eq!(
                requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|request| request.starts_with("POST "))
                    .count(),
                usize::from(!connect_failure)
            );
            assert_eq!(
                runtime
                    .apply_event(event.clone(), ts(2))
                    .await
                    .unwrap()
                    .len(),
                usize::from(connect_failure)
            );
            if connect_failure {
                let (endpoints, _, server) = spawn_json_response_server(vec![fixture_json(
                    "twitch.claim_bonus_success.json",
                )]);
                let twitch = TwitchClient::with_client_and_endpoints(
                    reqwest::Client::new(),
                    "token",
                    "ua",
                    endpoints,
                );
                handle_claim_bonus_effect(
                    &runtime,
                    &twitch,
                    "user-1",
                    "701",
                    "claim-1",
                    &test_observability(),
                    &HealthTracker::default(),
                )
                .await
                .unwrap();
                server.join().unwrap();
                assert!(runtime.apply_event(event, ts(3)).await.unwrap().is_empty());
            }
        }
    }

    async fn run_bonus_claim(
        streamer: Streamer,
        milestone_response: Option<String>,
    ) -> (Streamer, Vec<String>) {
        let mut responses = vec![fixture_json("twitch.claim_bonus_success.json")];
        responses.extend(milestone_response);
        let (endpoints, requests, server) = spawn_json_response_server(responses);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::new(),
            "token",
            "ua",
            endpoints,
        );
        let mut state = tm_runtime::RuntimeState::from_targets(&ConfigFile::default(), &[], ts(0));
        state.streamers = vec![streamer];
        let runtime = tm_runtime::spawn_runtime_state(state);

        handle_claim_bonus_effect(
            &runtime,
            &twitch,
            "user-1",
            "701",
            "claim-1",
            &test_observability(),
            &HealthTracker::default(),
        )
        .await
        .unwrap();
        server.join().unwrap();

        let streamer = runtime
            .state_snapshot()
            .await
            .unwrap()
            .streamers
            .into_iter()
            .next()
            .unwrap();
        let requests = requests.lock().unwrap().clone();
        (streamer, requests)
    }

    #[test]
    fn operator_cli_requires_explicit_config_json_and_status_modes() {
        let status = Cli::try_parse_from(["tm-app", "--status"]).unwrap();
        assert!(status.status);
        assert!(!status.json);

        let config_json = Cli::try_parse_from(["tm-app", "--check-config", "--json"]).unwrap();
        assert!(config_json.check_config);
        assert!(config_json.json);

        assert!(Cli::try_parse_from(["tm-app", "--json"]).is_err());
        assert!(Cli::try_parse_from(["tm-app", "--status", "--check-config"]).is_err());
    }

    #[test]
    fn prediction_stealth_entropy_maps_to_every_bounded_offset() {
        assert_eq!(
            (0..10).map(stealth_offset_from_entropy).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 1, 2, 3, 4, 5]
        );
    }

    #[test]
    fn runtime_builder_preserves_the_multithread_scheduler() {
        let runtime = build_runtime().unwrap();
        assert_eq!(
            runtime.handle().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        );
    }

    #[test]
    fn canary_logger_never_opens_a_log_file() {
        let config = ConfigFile {
            save_logs: true,
            ..ConfigFile::default()
        };

        assert!(!build_canary_logger_settings(&config).save);
    }

    #[test]
    fn earnings_cli_takes_window_grouping_and_json_but_only_alone() {
        let defaults = Cli::try_parse_from(["tm-app", "--earnings"]).unwrap();
        assert!(defaults.earnings && !defaults.json);
        assert_eq!((defaults.days, defaults.by), (None, None));

        let full = Cli::try_parse_from([
            "tm-app",
            "--earnings",
            "--days",
            "30",
            "--by",
            "channel",
            "--json",
        ])
        .unwrap();
        assert_eq!(full.days, Some(30));
        assert_eq!(full.by, Some(crate::earnings::EarningsGrouping::Channel));
        assert!(full.json);

        for rejected in [
            vec!["--days", "3"],
            vec!["--by", "day"],
            vec!["--earnings", "--days", "0"],
            vec!["--earnings", "--by", "week"],
            vec!["--earnings", "--status"],
            vec!["--earnings", "--check-config"],
            vec!["--earnings", "--health"],
            vec!["--earnings", "--canary"],
        ] {
            let args = std::iter::once("tm-app").chain(rejected.iter().copied());
            assert!(Cli::try_parse_from(args).is_err(), "{rejected:?}");
        }
    }

    #[test]
    fn json_log_format_reaches_the_logger_settings() {
        let mut config = ConfigFile::default();
        assert!(!crate::startup::build_logger_settings(&config).json);
        config.log_format = tm_config::LogFormat::Json;
        assert!(crate::startup::build_logger_settings(&config).json);
        assert!(build_canary_logger_settings(&config).json);
    }

    fn read_http_request(stream: &mut TcpStream) -> String {
        tm_testkit::read_http_request(stream)
    }

    fn http_response(status: &str, body: &str) -> Vec<u8> {
        tm_testkit::json_response(status, body)
    }

    fn empty_http_response(status: &str) -> Vec<u8> {
        tm_testkit::empty_response(status)
    }

    fn spawn_auth_server() -> (AuthEndpoints, thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let mut requests = Vec::new();
            for index in 0..4 {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_http_request(&mut stream);
                requests.push(request);
                let response = match index {
                    0 => http_response(
                        "200 OK",
                        r#"{"device_code":"device-code","user_code":"ABCD","interval":0,"expires_in":60}"#,
                    ),
                    1 => http_response(
                        "400 Bad Request",
                        r#"{"status":400,"message":"authorization_pending"}"#,
                    ),
                    2 => http_response("200 OK", r#"{"access_token":"token-123"}"#),
                    3 => http_response(
                        "200 OK",
                        r#"{"login":"tester","user_id":"user-123","scopes":["channel:read:predictions"]}"#,
                    ),
                    _ => unreachable!(),
                };
                stream.write_all(&response).unwrap();
            }
            requests
        });

        (
            AuthEndpoints {
                device_code_url: format!("http://{address}/oauth2/device"),
                token_url: format!("http://{address}/oauth2/token"),
                validate_url: format!("http://{address}/oauth2/validate"),
            },
            handle,
        )
    }

    fn spawn_auth_validation_server(
        responses: Vec<Vec<u8>>,
    ) -> (
        AuthEndpoints,
        Arc<Mutex<Vec<String>>>,
        thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let handle = thread::spawn(move || {
            for response in responses {
                let (mut stream, _) = listener.accept().unwrap();
                recorded
                    .lock()
                    .unwrap()
                    .push(read_http_request(&mut stream));
                stream.write_all(&response).unwrap();
            }
        });
        let validate_url = format!("http://{address}/oauth2/validate");
        (
            AuthEndpoints {
                device_code_url: validate_url.clone(),
                token_url: validate_url.clone(),
                validate_url,
            },
            requests,
            handle,
        )
    }

    fn spawn_twitch_server(
        expected_requests: usize,
    ) -> (
        TwitchEndpoints,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = std::sync::Arc::clone(&requests);
        let handle = thread::spawn(move || {
            for _ in 0..expected_requests {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_http_request(&mut stream);
                recorded.lock().unwrap().push(request.clone());
                let response = if request.starts_with("GET / ") {
                    http_response(
                        "200 OK",
                        r#"<!doctype html><script>window.__twilightBuildID = "ef928475-9403-42f2-8a34-55784bd08e16"</script>"#,
                    )
                } else if request.contains(r#""operationName":"ChannelFollows""#) {
                    http_response(
                        "200 OK",
                        r#"{"data":{"user":{"follows":{"edges":[{"node":{"login":"alice"},"cursor":"cursor-1"},{"node":{"login":"bob"},"cursor":"cursor-2"}],"pageInfo":{"hasNextPage":false}}}}}"#,
                    )
                } else if request.contains(r#""operationName":"GetIDFromLogin""#) {
                    http_response("200 OK", r#"{"data":{"user":{"id":"100"}}}"#)
                } else if request.contains(r#""operationName":"ChannelPointsContext""#) {
                    http_response(
                        "200 OK",
                        &fixture_json("twitch.channel_points_context.json"),
                    )
                } else if request.contains(r#""operationName":"ClaimCommunityPoints""#) {
                    http_response(
                        "200 OK",
                        r#"{"data":{"claimCommunityPoints":{"balance":1550}}}"#,
                    )
                } else if request.contains(r#""operationName":"WithIsStreamLiveQuery""#) {
                    http_response(
                        "200 OK",
                        r#"{"data":{"user":{"stream":{"id":"stream-1"}}}}"#,
                    )
                } else if request
                    .contains(r#""operationName":"VideoPlayerStreamInfoOverlayChannel""#)
                {
                    http_response("200 OK", &fixture_json("twitch.stream_info.json"))
                } else if request.contains(r#""operationName":"PlaybackAccessToken""#) {
                    http_response(
                        "200 OK",
                        r#"{"data":{"streamPlaybackAccessToken":{"signature":"sig","value":"token"}}}"#,
                    )
                } else if request.starts_with("GET /hls/") {
                    http_response(
                        "200 OK",
                        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1,CODECS=\"avc1.4d401e,mp4a.40.2\",RESOLUTION=640x360\n/variant.m3u8\n",
                    )
                } else if request.starts_with("GET /variant.m3u8") {
                    http_response("200 OK", "#EXTM3U\n#EXTINF:2,\n/segment.ts\n")
                } else if request.starts_with("HEAD /segment.ts") {
                    empty_http_response("200 OK")
                } else if request.contains(r#""operationName":"RewardList""#) {
                    http_response("200 OK", &fixture_json("twitch.reward_list.json"))
                } else {
                    panic!("unexpected request: {request}");
                };
                stream.write_all(&response).unwrap();
            }
        });

        (
            TwitchEndpoints {
                twitch_url: format!("http://{address}"),
                gql_url: format!("http://{address}/gql"),
                playback_url: format!("http://{address}/hls/"),
            },
            requests,
            handle,
        )
    }

    fn spawn_partial_context_refresh_server() -> (TwitchEndpoints, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let mut bob_failed = false;
            for _ in 0..5 {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_http_request(&mut stream);
                let response = if request.starts_with("GET / ") {
                    http_response(
                        "200 OK",
                        r#"<!doctype html><script>window.__twilightBuildID = "ef928475-9403-42f2-8a34-55784bd08e16"</script>"#,
                    )
                } else if request.contains(r#""channelLogin":"bob""#) && !bob_failed {
                    bob_failed = true;
                    http_response("400 Bad Request", r#"{"error":"expected test failure"}"#)
                } else {
                    let balance = if request.contains(r#""channelLogin":"alice""#) {
                        1111
                    } else {
                        assert!(request.contains(r#""channelLogin":"bob""#));
                        2222
                    };
                    http_response(
                        "200 OK",
                        &serde_json::json!({
                            "data": {
                                "community": {
                                    "channel": {
                                        "self": {
                                            "communityPoints": {
                                                "balance": balance,
                                                "availableClaim": null,
                                                "activeMultipliers": []
                                            }
                                        },
                                        "communityPointsSettings": {"isEnabled": true, "goals": []}
                                    }
                                }
                            }
                        })
                        .to_string(),
                    )
                };
                stream.write_all(&response).unwrap();
            }
        });
        (
            TwitchEndpoints {
                twitch_url: format!("http://{address}"),
                gql_url: format!("http://{address}/gql"),
                playback_url: format!("http://{address}/hls/"),
            },
            server,
        )
    }

    fn spawn_disabled_points_server(streamers: usize) -> (TwitchEndpoints, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            for _ in 0..=3 * streamers {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_http_request(&mut stream);
                let response = if request.starts_with("GET / ") {
                    http_response(
                        "200 OK",
                        r#"<!doctype html><script>window.__twilightBuildID = "ef928475-9403-42f2-8a34-55784bd08e16"</script>"#,
                    )
                } else if request.contains(r#""operationName":"GetIDFromLogin""#) {
                    http_response("200 OK", r#"{"data":{"user":{"id":"100"}}}"#)
                } else if request.contains(r#""operationName":"ChannelPointsContext""#) {
                    http_response(
                        "200 OK",
                        r#"{"data":{"community":{"channel":{"self":{"communityPoints":null},"communityPointsSettings":{"isEnabled":false,"goals":[]}}}}}"#,
                    )
                } else if request.contains(r#""operationName":"WithIsStreamLiveQuery""#) {
                    http_response("200 OK", r#"{"data":{"user":{"stream":null}}}"#)
                } else {
                    panic!("unexpected request: {request}");
                };
                stream.write_all(&response).unwrap();
            }
        });
        (
            TwitchEndpoints {
                twitch_url: format!("http://{address}"),
                gql_url: format!("http://{address}/gql"),
                playback_url: format!("http://{address}/hls/"),
            },
            server,
        )
    }

    fn spawn_status_server(
        statuses: Vec<&'static str>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = std::sync::Arc::clone(&requests);
        let handle = thread::spawn(move || {
            for status in statuses {
                let (mut stream, _) = listener.accept().unwrap();
                let request = read_http_request(&mut stream);
                recorded.lock().unwrap().push(request);
                stream.write_all(&empty_http_response(status)).unwrap();
            }
        });
        (format!("http://{address}/spade"), requests, handle)
    }

    fn spawn_json_response_server(
        responses: Vec<String>,
    ) -> (
        TwitchEndpoints,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let requests = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = std::sync::Arc::clone(&requests);
        let handle = thread::spawn(move || {
            let mut responses = std::collections::VecDeque::from(responses);
            let mut playback_remaining = 0_usize;
            loop {
                let wait_started = std::time::Instant::now();
                let wait_limit = if responses.is_empty() && playback_remaining == 0 {
                    Duration::from_millis(250)
                } else {
                    Duration::from_secs(5)
                };
                let (mut stream, _) = loop {
                    match listener.accept() {
                        Ok(connection) => break connection,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            if wait_started.elapsed() >= wait_limit {
                                return;
                            }
                            thread::sleep(Duration::from_millis(10));
                        }
                        Err(error) => panic!("accept json test request failed: {error}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                let request = read_http_request(&mut stream);
                recorded.lock().unwrap().push(request);
                let latest_request = recorded.lock().unwrap().last().cloned().unwrap_or_default();
                let response = if latest_request.starts_with("GET / ") {
                    http_response(
                        "200 OK",
                        r#"<!doctype html><script>window.__twilightBuildID = "ef928475-9403-42f2-8a34-55784bd08e16"</script>"#,
                    )
                } else if latest_request.contains(r#""operationName":"PlaybackAccessToken""#) {
                    playback_remaining = 3;
                    http_response(
                        "200 OK",
                        r#"{"data":{"streamPlaybackAccessToken":{"signature":"sig","value":"token"}}}"#,
                    )
                } else if latest_request.starts_with("GET /hls/") {
                    playback_remaining = playback_remaining.saturating_sub(1);
                    http_response(
                        "200 OK",
                        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1,CODECS=\"avc1.4d401e,mp4a.40.2\",RESOLUTION=640x360\n/variant.m3u8\n",
                    )
                } else if latest_request.starts_with("GET /variant.m3u8") {
                    playback_remaining = playback_remaining.saturating_sub(1);
                    http_response("200 OK", "#EXTM3U\n#EXTINF:2,\n/segment.ts\n")
                } else if latest_request.starts_with("HEAD /segment.ts") {
                    playback_remaining = playback_remaining.saturating_sub(1);
                    empty_http_response("200 OK")
                } else if latest_request.contains(r#""operationName":"ViewerDropsDashboard""#) {
                    http_response(
                        "200 OK",
                        r#"{"data":{"currentUser":{"dropCampaigns":null}}}"#,
                    )
                } else {
                    let body = responses.pop_front().unwrap();
                    http_response("200 OK", &body)
                };
                stream.write_all(&response).unwrap();
            }
        });
        (
            TwitchEndpoints {
                twitch_url: format!("http://{address}"),
                gql_url: format!("http://{address}/gql"),
                playback_url: format!("http://{address}/hls/"),
            },
            requests,
            handle,
        )
    }

    fn test_observability() -> AppObservability {
        AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        )
    }

    #[test]
    fn env_has_value_ignores_missing_and_blank_values() {
        let key = format!(
            "TM_APP_TEST_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        env::remove_var(&key);
        assert!(!env_has_value(&key));
        env::set_var(&key, "   ");
        assert!(!env_has_value(&key));
        env::set_var(&key, "value");
        assert!(env_has_value(&key));
        env::remove_var(&key);
    }

    #[test]
    fn cli_override_detection_matches_path_and_env_inputs() {
        let cli = Cli {
            config: None,
            data_dir: None,
            account: None,
            health: false,
            check_config: false,
            status: false,
            json: false,
            support_bundle: None,
            canary: false,
            import_token: false,
            earnings: false,
            days: None,
            by: None,
            auth_status: false,
            decrypt_session: false,
            hash_web_password: false,
        };
        assert!(!has_override(&cli));

        let cli = Cli {
            config: Some(PathBuf::from("config.json")),
            data_dir: None,
            account: None,
            health: false,
            check_config: false,
            status: false,
            json: false,
            support_bundle: None,
            canary: false,
            import_token: false,
            earnings: false,
            days: None,
            by: None,
            auth_status: false,
            decrypt_session: false,
            hash_web_password: false,
        };
        assert!(has_override(&cli));
    }

    #[test]
    fn should_fallback_to_user_config_matches_go_permission_cases() {
        let permission = io::Error::new(io::ErrorKind::PermissionDenied, "permission denied");
        assert!(should_fallback_to_user_config(&permission));

        let read_only = io::Error::from_raw_os_error(READ_ONLY_FILE_SYSTEM_ERROR);
        assert!(should_fallback_to_user_config(&read_only));

        let missing = io::Error::new(io::ErrorKind::NotFound, "missing");
        assert!(!should_fallback_to_user_config(&missing));
    }

    #[test]
    fn config_fallback_switches_active_work_dir_and_config_path() {
        let requested_dir = unique_temp_dir();
        let fallback_dir = unique_temp_dir();
        fs::create_dir_all(&requested_dir).unwrap();

        let requested_paths = AppPaths {
            work_dir: requested_dir.clone(),
            config_path: requested_dir.join("config.json"),
        };
        let loaded = load_config_with_fallback_using(
            &requested_paths,
            false,
            || Some(fallback_dir.clone()),
            |path| {
                if path == requested_paths.config_path {
                    return Err(ConfigError::Io(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "read only",
                    )));
                }
                if path == fallback_dir.join("config.json") {
                    return Ok(ConfigFile {
                        username: String::from("tester"),
                        ..ConfigFile::default()
                    });
                }
                panic!("unexpected config path: {}", path.display());
            },
        )
        .unwrap();

        assert_eq!(loaded.active_paths.work_dir, fallback_dir);
        assert_eq!(
            loaded.active_paths.config_path,
            fallback_dir.join("config.json")
        );
        assert_eq!(loaded.config.username, "tester");

        fs::remove_dir_all(&requested_dir).unwrap();
        fs::remove_dir_all(&fallback_dir).unwrap();
    }

    #[test]
    fn config_fallback_handles_io_operation_permission_denied() {
        let requested_dir = unique_temp_dir();
        let fallback_dir = unique_temp_dir();
        fs::create_dir_all(&requested_dir).unwrap();

        let requested_paths = AppPaths {
            work_dir: requested_dir.clone(),
            config_path: requested_dir.join("config.json"),
        };
        let loaded = load_config_with_fallback_using(
            &requested_paths,
            false,
            || Some(fallback_dir.clone()),
            |path| {
                if path == requested_paths.config_path {
                    return Err(ConfigError::io_operation(
                        "setting private permissions (0600) on config file",
                        path,
                        io::Error::new(io::ErrorKind::PermissionDenied, "operation not permitted"),
                    ));
                }
                if path == fallback_dir.join("config.json") {
                    return Ok(ConfigFile {
                        username: String::from("tester"),
                        ..ConfigFile::default()
                    });
                }
                panic!("unexpected config path: {}", path.display());
            },
        )
        .unwrap();

        assert_eq!(loaded.active_paths.work_dir, fallback_dir);
        assert_eq!(
            loaded.active_paths.config_path,
            fallback_dir.join("config.json")
        );

        fs::remove_dir_all(&requested_dir).unwrap();
        fs::remove_dir_all(&fallback_dir).unwrap();
    }

    #[test]
    fn canary_config_preview_does_not_persist_migration() {
        let requested_dir = unique_temp_dir();
        fs::create_dir_all(&requested_dir).unwrap();
        let config_path = requested_dir.join("config.json");
        let original = br#"{"username":"tester"}"#;
        fs::write(&config_path, original).unwrap();
        let requested_paths = AppPaths {
            work_dir: requested_dir.clone(),
            config_path: config_path.clone(),
        };

        let loaded = preview_config_with_fallback(&requested_paths, true).unwrap();

        assert_eq!(loaded.config.username, "tester");
        assert_eq!(fs::read(&config_path).unwrap(), original);
        assert!(!config_path.with_extension("json.bak").exists());

        fs::remove_dir_all(&requested_dir).unwrap();
    }

    #[test]
    fn new_session_id_is_stable_shape() {
        let session_id = new_session_id();
        assert!(session_id.contains('-'));
        assert!(!session_id.ends_with('-'));
    }

    #[test]
    fn normalized_username_rejects_default_placeholder() {
        for username in ["", "   ", "your-twitch-username"] {
            assert_eq!(
                normalized_username(username).unwrap_err().to_string(),
                "config.username must be set to a Twitch username"
            );
        }
        assert!(normalized_username("../alice").is_err());
        assert!(normalized_username("alice-bob").is_err());
        assert_eq!(normalized_username(" Alice ").unwrap(), "alice");
    }

    #[test]
    fn app_config_validation_matches_startup_username_rules() {
        for username in ["alice-bob", "../alice", "CON", "a:b", "álîçé"] {
            let config = ConfigFile {
                username: username.to_string(),
                ..ConfigFile::default()
            };
            assert!(validate_app_config(&config).is_err(), "accepted {username}");
        }

        let config = ConfigFile {
            username: String::from(" Alice_123 "),
            ..ConfigFile::default()
        };
        assert!(validate_app_config(&config).is_ok());
    }

    #[test]
    fn drop_is_claimable_requires_unclaimed_completed_drop() {
        let claimable = InventoryDrop {
            drop_instance_id: "drop-1".into(),
            reward_name: "Reward".into(),
            campaign_name: "Campaign".into(),
            current_minutes_watched: 60,
            required_minutes_watched: 60,
            is_claimed: false,
            ..InventoryDrop::default()
        };
        assert!(drop_is_claimable(&claimable));

        let claimed = InventoryDrop {
            is_claimed: true,
            ..claimable.clone()
        };
        assert!(!drop_is_claimable(&claimed));

        let incomplete = InventoryDrop {
            current_minutes_watched: 59,
            ..claimable.clone()
        };
        assert!(!drop_is_claimable(&incomplete));

        let missing_requirement = InventoryDrop {
            required_minutes_watched: 0,
            current_minutes_watched: 0,
            ..claimable
        };
        assert!(!drop_is_claimable(&missing_requirement));
    }

    #[test]
    fn streamer_game_name_prefers_display_name() {
        let streamer = Streamer {
            stream: Some(tm_domain::Stream {
                game: Some(Game {
                    display_name: Some(String::from("VALORANT")),
                    name: Some(String::from("valorant")),
                }),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        };
        assert_eq!(
            streamer_game_name(&streamer),
            Some(String::from("VALORANT"))
        );
    }

    #[test]
    fn observability_online_message_includes_game_when_enabled() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                show_claimed_bonus: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );
        let streamer = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            channel_points: 1_250,
            stream: Some(tm_domain::Stream {
                game: Some(Game {
                    display_name: Some(String::from("VALORANT")),
                    name: Some(String::from("valorant")),
                }),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        };

        assert_eq!(
            observability.online_message(&streamer),
            "🥳 Streamer(username=alice, channel_id=100, channel_points=1250) is Online! | Playing: VALORANT | streak missing true"
        );
    }

    #[test]
    fn observability_presence_messages_include_privacy_safe_streak_context() {
        let config = ConfigFile {
            timezone: Some(String::from("Europe/Athens")),
            privacy: tm_config::PrivacyConfig {
                anonymize_logs: false,
            },
            ..ConfigFile::default()
        };
        let visible =
            crate::observability::build_observability(&config, &tm_net::NetworkPolicy::direct())
                .unwrap();
        let private = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                anonymize_logs: true,
                ..AppObservabilitySettings::default()
            },
        );
        let expires_at = ts(400);
        let observed_online_at = ts(100);
        let resolved_at = ts(200);
        let streamer = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            stream: Some(tm_domain::Stream {
                watch_streak_missing: false,
                watch_streak_count: Some(7),
                watch_streak_expires_at: Some(expires_at),
                stream_up_at: Some(observed_online_at),
                watch_streak_resolved_at: Some(resolved_at),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        };

        let online = visible.online_message(&streamer);
        let offline = visible.offline_message(&streamer);
        for expected in [
            "streak missing false",
            "streak length 7",
            "expires at 1970-01-01 02:06:40 +02:00",
            "observed online at 1970-01-01 02:01:40 +02:00",
            "streak resolved at 1970-01-01 02:03:20 +02:00",
        ] {
            assert!(online.contains(expected));
            assert!(offline.contains(expected));
        }

        let anonymized = private.online_message(&streamer);
        assert!(anonymized.contains("streak missing false | streak length 7"));
        for hidden in [expires_at, observed_online_at, resolved_at] {
            assert!(!anonymized.contains(&hidden.to_string()));
        }
        assert!(!anonymized.contains(" at "));
    }

    #[test]
    fn observability_game_change_requires_enabled_distinct_games() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                show_claimed_bonus: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );
        let streamer = Streamer {
            username: String::from("alice"),
            ..Streamer::default()
        };

        assert_eq!(
            observability.game_change_message(&streamer, "Just Chatting", "VALORANT"),
            Some(String::from("🎮 alice now playing: VALORANT!"))
        );
        assert_eq!(
            observability.game_change_message(&streamer, "VALORANT", "valorant"),
            None
        );
    }

    #[test]
    fn observability_points_message_matches_sample_shape() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );
        let streamer = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            channel_points: 1_250,
            stream: Some(tm_domain::Stream {
                game: Some(Game {
                    display_name: Some(String::from("VALORANT")),
                    name: Some(String::from("valorant")),
                }),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        };

        assert_eq!(
            observability.points_earned_message(&streamer, 10, "watch"),
            "🚀 +10 → Streamer(username=alice, channel_id=100, channel_points=1250) - Reason: WATCH | Game: VALORANT"
        );
    }

    #[test]
    fn observability_claim_messages_are_styled() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                show_claimed_bonus: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );
        let streamer = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            channel_points: 1_250,
            ..Streamer::default()
        };

        assert_eq!(
            observability.bonus_claim_message(&streamer, false),
            "🎁 Claimed bonus → Streamer(username=alice, channel_id=100, channel_points=1250)"
        );
        assert_eq!(
            observability.bonus_claim_message(&streamer, true),
            "🎁 Claimed startup bonus → Streamer(username=alice, channel_id=100, channel_points=1250)"
        );
    }

    #[test]
    fn observability_startup_messages_are_styled() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                show_claimed_bonus: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );

        assert_eq!(
            observability.start_session_message("session-123"),
            "💣 Start session: 'session-123'"
        );
        assert_eq!(
            observability.loading_streamers_message(16),
            "🤓 Loading data for 16 streamers. Please wait ..."
        );
        assert_eq!(
            observability.loaded_streamers_message(16, Duration::from_millis(20_500)),
            "✅ 16 Streamer loaded! (20.5 seconds)"
        );
    }

    #[test]
    fn python_style_messages_remain_redacted_in_privacy_mode() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                anonymize_logs: true,
                emoji: true,
                show_claimed_bonus: true,
                show_game: true,
                timezone: tm_observability::parse_timezone("Europe/Athens"),
            },
        );
        let streamer = Streamer {
            username: String::from("private-user"),
            channel_id: String::from("private-channel-id"),
            channel_points: 42_424,
            ..Streamer::default()
        };
        let event = PredictionEvent {
            streamer: streamer.clone(),
            event_id: String::from("private-event-id"),
            title: String::from("private title"),
            status: String::from("ACTIVE"),
            created_at: ts(1),
            window_seconds: 30.0,
            outcomes: Vec::new(),
            decision: tm_domain::PredictionDecision::default(),
            bet_placed: false,
            bet_confirmed: false,
            result_type: String::new(),
            result_string: String::new(),
        };

        let rendered = format!(
            "{} {} {} {}",
            observability.streamer_label(&streamer),
            observability.prediction_label(&event),
            observability.prediction_result_message(
                &event.event_id,
                &event.title,
                "WIN, Gained: +100"
            ),
            observability.join_raid_message("Streamer1", "private-raid-target\nforged")
        );
        for private in [
            "private-user",
            "private-channel-id",
            "private-event-id",
            "private title",
            "42_424",
            "42424",
            "Gained: +100",
            "private-raid-target",
            "forged",
        ] {
            assert!(!rendered.contains(private));
        }
        assert!(rendered.contains("Streamer(username=Streamer1, channel_id=[hidden]"));
        assert!(rendered.contains("event_id=[hidden]"));
    }

    #[test]
    fn observability_drop_claim_message_is_styled() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                show_claimed_bonus: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );
        let drop = InventoryDrop {
            drop_instance_id: String::from("drop-1"),
            reward_name: String::from("60 min."),
            campaign_name: String::from("Crimson Desert Drops #2"),
            current_minutes_watched: 61,
            required_minutes_watched: 60,
            is_claimed: false,
            ..InventoryDrop::default()
        };

        assert_eq!(
            observability.drop_claim_message("periodic", &drop),
            "🎁 Claimed drop → 60 min. | Campaign: Crimson Desert Drops #2 | Progress: 61/60 (101%) | Mode: PERIODIC"
        );
    }

    #[test]
    fn drop_progress_message_is_typed_and_privacy_aware() {
        let observability = AppObservability::new(
            None,
            DiscordClient::new(std::time::Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                anonymize_logs: true,
                show_claimed_bonus: true,
                show_game: true,
                ..AppObservabilitySettings::default()
            },
        );
        let drop = InventoryDrop {
            drop_instance_id: String::from("private-id"),
            reward_name: String::from("private-reward"),
            campaign_name: String::from("private-campaign"),
            current_minutes_watched: 15,
            required_minutes_watched: 60,
            is_claimed: false,
            ..InventoryDrop::default()
        };

        let message = observability.drop_progress_message(&drop);
        assert!(message.contains("Progress: 15/60 (25%)"));
        assert!(!message.contains("private"));
    }

    #[test]
    fn minute_watcher_resume_gap_uses_threshold() {
        assert_eq!(minute_watcher_resume_gap(ts(0), ts(599)), None);
        assert_eq!(
            minute_watcher_resume_gap(ts(0), ts(600)),
            Some(Duration::from_secs(600))
        );
        assert_eq!(format_resume_gap(Duration::from_secs(6_123)), "1h 42m 3s");
    }

    #[test]
    fn channel_local_watch_failures_back_off_without_hiding_recovery() {
        let eligible = vec![String::from("a"), String::from("b")];
        let mut failures = HashMap::<String, WatchFailureState>::new();

        for _ in 0..2 {
            record_watch_attempt(
                &mut failures,
                "a",
                WatchAttemptOutcome::RequestFailure,
                ts(0),
            );
        }
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(0)),
            eligible
        );
        record_watch_attempt(
            &mut failures,
            "a",
            WatchAttemptOutcome::RequestFailure,
            ts(0),
        );
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(59)),
            ["b"]
        );
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(60)),
            eligible
        );

        record_watch_attempt(&mut failures, "a", WatchAttemptOutcome::Timeout, ts(1_000));
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(1_001)),
            ["b"]
        );
        record_watch_attempt(&mut failures, "a", WatchAttemptOutcome::Success, ts(1_001));
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(1_001)),
            eligible
        );

        record_watch_attempt(&mut failures, "a", WatchAttemptOutcome::Timeout, ts(2_000));
        assert_eq!(
            available_watch_logins(vec![String::from("b")], &mut failures, ts(2_001)),
            ["b"]
        );
        assert!(failures.is_empty());
    }

    #[test]
    fn shared_watch_outage_retries_all_channels_within_one_minute() {
        let eligible = vec![String::from("a"), String::from("b"), String::from("c")];
        let mut failures = HashMap::<String, WatchFailureState>::new();
        for cycle in [0, 60] {
            for login in &eligible {
                for _ in 0..3 {
                    record_watch_attempt(
                        &mut failures,
                        login,
                        WatchAttemptOutcome::RequestFailure,
                        ts(cycle),
                    );
                }
            }
            assert!(
                available_watch_logins(eligible.clone(), &mut failures, ts(cycle + 59)).is_empty()
            );
            assert_eq!(
                available_watch_logins(eligible.clone(), &mut failures, ts(cycle + 60)),
                eligible
            );
        }
        for login in &eligible {
            record_watch_attempt(&mut failures, login, WatchAttemptOutcome::Success, ts(120));
        }
        assert!(failures.is_empty());
        record_watch_attempt(&mut failures, "a", WatchAttemptOutcome::Timeout, ts(120));
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(179)),
            ["b", "c"]
        );
        assert_eq!(
            available_watch_logins(eligible.clone(), &mut failures, ts(180)),
            eligible
        );
    }

    #[test]
    fn pubsub_reconnect_delay_distinguishes_requested_and_generic_retries() {
        let reconnect_requested = Ok(Err(tm_pubsub::PubSubError::ReconnectRequested));
        let generic_failure = Ok(Err(tm_pubsub::PubSubError::PongTimeout));
        let clean_close = Ok(Ok(()));

        assert_eq!(
            pubsub_reconnect_delay(&reconnect_requested, 0, 1, 1),
            Some(Duration::from_secs(11))
        );
        assert_eq!(
            pubsub_reconnect_delay(&generic_failure, 0, 1, 1),
            Some(Duration::from_secs(16))
        );
        assert_eq!(
            pubsub_reconnect_delay(&clean_close, 0, 1, 1),
            Some(Duration::from_secs(11))
        );
        assert_eq!(
            pubsub_reconnect_delay(&generic_failure, 0, 1, 6),
            Some(Duration::from_secs(300))
        );
    }

    #[test]
    fn pubsub_retry_backoff_is_monotonic_and_capped_across_connection_shapes() {
        let generic_failure = Ok(Err(tm_pubsub::PubSubError::PongTimeout));
        for connection_index in 0..=10 {
            for topic_count in [1, 10, 50] {
                let mut previous = Duration::ZERO;
                for attempt in 1..=100 {
                    let delay = pubsub_reconnect_delay(
                        &generic_failure,
                        connection_index,
                        topic_count,
                        attempt,
                    )
                    .expect("generic failures always retry");
                    assert!(delay >= previous);
                    assert!(delay <= Duration::from_secs(300));
                    previous = delay;
                }
            }
        }
    }

    #[test]
    fn requested_reconnects_resume_promptly_but_back_off_when_repeated() {
        let requested = Ok(Err(tm_pubsub::PubSubError::ReconnectRequested));
        let closed = Ok(Ok(()));
        for connection in 0..=10 {
            for topics in [1, 3, 50] {
                let initial = pubsub_reconnect_delay(&requested, connection, topics, 0).unwrap();
                assert!((5..=11).contains(&initial.as_secs()));
                for attempt in 1..=100 {
                    let delay = pubsub_reconnect_delay(&requested, connection, topics, attempt);
                    assert_eq!(
                        delay,
                        pubsub_reconnect_delay(&closed, connection, topics, attempt)
                    );
                    assert!(delay.unwrap() <= Duration::from_secs(300));
                    if attempt >= 5 {
                        assert!(delay.unwrap() > initial);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn pubsub_join_failures_retry_unless_the_task_was_cancelled() {
        let cancelled_task = tokio::spawn(std::future::pending::<()>());
        cancelled_task.abort();
        let cancelled = Err(cancelled_task.await.unwrap_err());
        assert_eq!(pubsub_reconnect_delay(&cancelled, 0, 1, 1), None);

        let panicked_task = tokio::spawn(async {
            panic!("join-error fixture");
        });
        let panicked = Err(panicked_task.await.unwrap_err());
        assert!(pubsub_reconnect_delay(&panicked, 0, 1, 1).is_some());
    }

    #[test]
    fn timezone_validation_accepts_iana_names() {
        assert_eq!(
            validate_timezone_override(Some("Europe/Athens")),
            Some(TimezoneValidation::Valid(String::from("Europe/Athens")))
        );
        assert_eq!(
            validate_timezone_override(Some("not/a-timezone")),
            Some(TimezoneValidation::Invalid(String::from("not/a-timezone")))
        );
        assert_eq!(validate_timezone_override(Some("auto")), None);
    }

    #[test]
    fn prediction_wait_duration_uses_streamer_delay_settings() {
        let streamer = Streamer {
            settings: tm_domain::StreamerSettings {
                bet: BetSettings {
                    delay_mode: DelayMode::FromEnd,
                    delay: Some(15.0),
                    ..BetSettings::default()
                },
                ..tm_domain::StreamerSettings::default()
            },
            ..Streamer::default()
        };
        let event = PredictionEvent {
            streamer,
            event_id: String::from("event-1"),
            title: String::from("Prediction"),
            status: String::from("ACTIVE"),
            created_at: ts(0),
            window_seconds: 100.0,
            outcomes: vec![PredictionOutcome::default()],
            decision: PredictionDecision::default(),
            bet_placed: false,
            bet_confirmed: false,
            result_type: String::new(),
            result_string: String::new(),
        };

        assert_eq!(
            prediction_wait_duration(&event, ts(10)),
            Duration::from_secs(75)
        );
    }

    #[test]
    fn prediction_wait_duration_fails_safe_for_invalid_delay_values() {
        let mut event = PredictionEvent {
            streamer: Streamer::default(),
            event_id: String::from("event-1"),
            title: String::from("Prediction"),
            status: String::from("ACTIVE"),
            created_at: ts(0),
            window_seconds: 100.0,
            outcomes: vec![PredictionOutcome::default()],
            decision: PredictionDecision::default(),
            bet_placed: false,
            bet_confirmed: false,
            result_type: String::new(),
            result_string: String::new(),
        };

        for (delay_mode, delay) in [
            (DelayMode::FromStart, -1.0),
            (DelayMode::Percentage, f64::INFINITY),
            (DelayMode::Percentage, f64::NEG_INFINITY),
        ] {
            event.streamer.settings.bet.delay_mode = delay_mode;
            event.streamer.settings.bet.delay = Some(delay);
            assert_eq!(prediction_wait_duration(&event, ts(10)), Duration::ZERO);
        }
    }

    #[tokio::test]
    async fn load_targets_uses_mocked_followers_in_follower_mode() {
        let (endpoints, requests, server) = spawn_twitch_server(2);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let config = ConfigFile::default();

        let targets = load_targets(&config, &twitch).await.unwrap();
        assert_eq!(targets, vec![String::from("alice"), String::from("bob")]);

        server.join().unwrap();
        let requests = requests.lock().unwrap();
        assert!(requests.iter().any(|request| request.starts_with("GET / ")));
        assert!(requests
            .iter()
            .any(|request| request.contains(r#""operationName":"ChannelFollows""#)));
    }

    #[tokio::test]
    async fn bootstrap_runtime_state_claims_startup_bonus_in_manual_mode() {
        let (endpoints, requests, server) = spawn_twitch_server(7);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let observability = test_observability();
        let config = ConfigFile {
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut streak_cache = crate::streak_cache::StreakCache::default();

        let state = bootstrap_runtime_state(
            &config,
            &twitch,
            Some("user-1"),
            ts(0),
            &observability,
            &mut streak_cache,
        )
        .await
        .unwrap();

        server.join().unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(state.streamers.len(), 1);
        assert_eq!(state.streamers[0].channel_id, "100");
        assert_eq!(state.streamers[0].channel_points, 1234);
        assert!(requests
            .iter()
            .any(|request| request.contains(r#""operationName":"ClaimCommunityPoints""#)));
    }

    #[tokio::test]
    async fn bootstrap_keeps_confirmed_disabled_channel_without_point_work() {
        let (endpoints, server) = spawn_disabled_points_server(1);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let config = ConfigFile {
            streamers: vec![String::from("disabled")],
            ..ConfigFile::default()
        };
        let mut streak_cache = crate::streak_cache::StreakCache::default();

        let state = bootstrap_runtime_state(
            &config,
            &twitch,
            Some("user-1"),
            ts(0),
            &test_observability(),
            &mut streak_cache,
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(state.streamers.len(), 1);
        assert_eq!(state.streamers[0].channel_points_enabled, Some(false));
        assert_eq!(state.streamers[0].channel_points, 0);
        assert!(!state.streamers[0].is_online);
    }

    #[tokio::test]
    async fn bootstrap_keeps_one_streamer_per_channel_id() {
        // The old and new login of a renamed channel resolve to the same id.
        let (endpoints, server) = spawn_disabled_points_server(2);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let config = ConfigFile {
            streamers: vec![String::from("oldname"), String::from("newname")],
            ..ConfigFile::default()
        };
        let mut streak_cache = crate::streak_cache::StreakCache::default();

        let state = bootstrap_runtime_state(
            &config,
            &twitch,
            Some("user-1"),
            ts(0),
            &test_observability(),
            &mut streak_cache,
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(state.streamers.len(), 1);
        assert_eq!(state.streamers[0].username, "oldname");
    }

    #[tokio::test]
    async fn mocked_login_and_bootstrap_flow_rehydrates_session_into_twitch_client() {
        let temp_dir = unique_temp_dir();
        fs::create_dir_all(&temp_dir).unwrap();

        let (auth_endpoints, auth_server) = spawn_auth_server();
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            auth_endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client(
            &config,
            &temp_dir,
            &auth_client,
            None,
            &test_observability(),
        )
        .await
        .unwrap();
        assert_eq!(session.auth_token(), Some("token-123"));
        assert_eq!(session.user_id(), Some("user-123"));
        assert!(session.has_scope("channel:read:predictions"));
        let reloaded = AuthSession::load_from_dir(&temp_dir, "tester", None).unwrap();
        assert_eq!(reloaded.auth_token(), session.auth_token());
        assert_eq!(reloaded.user_id(), session.user_id());
        assert_eq!(
            reloaded.cookie_header_for_host("gql.twitch.tv"),
            session.cookie_header_for_host("gql.twitch.tv")
        );

        let (twitch_endpoints, requests, twitch_server) = spawn_twitch_server(8);
        let twitch = TwitchClient::with_client_and_cookie_header_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            session.auth_token().unwrap(),
            "ua",
            session.cookie_header_for_host("twitch.tv"),
            twitch_endpoints,
        );

        let mut streak_cache = crate::streak_cache::StreakCache::default();
        let state = bootstrap_runtime_state(
            &config,
            &twitch,
            session.user_id(),
            ts(0),
            &test_observability(),
            &mut streak_cache,
        )
        .await
        .unwrap();

        auth_server.join().unwrap();
        twitch_server.join().unwrap();
        assert_eq!(state.streamers[0].username, "alice");
        assert!(
            !state.streamers[0]
                .stream
                .as_ref()
                .unwrap()
                .watch_streak_missing
        );
        assert_eq!(
            session.cookie_header_for_host("gql.twitch.tv").as_deref(),
            Some("auth-token=token-123; persistent=user-123")
        );
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request.contains(r#""operationName":"ChannelPointsContext""#)));

        fs::remove_dir_all(&temp_dir).unwrap();
    }

    #[tokio::test]
    async fn saved_session_validation_recovers_without_device_login_after_transient_failure() {
        let directory = tempfile::tempdir().unwrap();
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("saved-token");
        stored.save_to_dir(directory.path(), None).unwrap();

        let responses = vec![
            Vec::new(),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-123","scopes":["channel:read:predictions"]}"#,
            ),
        ];
        let (endpoints, requests, server) = spawn_auth_validation_server(responses);
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client_and_retry(
            &config,
            directory.path(),
            &auth_client,
            Duration::ZERO,
            Duration::ZERO,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("saved-token"));
        assert_eq!(session.user_id(), Some("user-123"));
        assert_eq!(requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn imported_token_is_validated_and_saved() {
        let directory = tempfile::tempdir().unwrap();
        let responses = vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-456","client_id":"other","scopes":[]}"#,
            ),
        ];
        let (endpoints, requests, server) = spawn_auth_validation_server(responses);
        let auth_client =
            TwitchAuthClient::with_client_and_endpoints(reqwest::Client::new(), endpoints);
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        assert!(
            import_session_token(&config, directory.path(), &auth_client, "rejected\n", None)
                .await
                .is_err()
        );
        assert!(AuthSession::load_from_dir(directory.path(), "tester", None).is_err());
        assert!(
            import_session_token(&config, directory.path(), &auth_client, "", None)
                .await
                .is_err()
        );

        import_session_token(
            &config,
            directory.path(),
            &auth_client,
            "oauth:abc123\n",
            None,
        )
        .await
        .unwrap();
        server.join().unwrap();

        assert!(requests.lock().unwrap()[1].contains("OAuth abc123"));
        let saved = AuthSession::load_from_dir(directory.path(), "tester", None).unwrap();
        assert_eq!(saved.auth_token(), Some("abc123"));
        assert_eq!(saved.user_id(), Some("user-456"));
    }

    #[tokio::test]
    async fn rejected_saved_session_is_refreshed_before_device_login() {
        let directory = tempfile::tempdir().unwrap();
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("expired-token");
        stored.set_refresh_token("old-refresh");
        stored.save_to_dir(directory.path(), None).unwrap();

        let responses = vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"access_token":"fresh-token","refresh_token":"new-refresh"}"#,
            ),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-456","scopes":[]}"#,
            ),
        ];
        let (endpoints, requests, server) = spawn_auth_validation_server(responses);
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client_and_retry(
            &config,
            directory.path(),
            &auth_client,
            Duration::ZERO,
            Duration::ZERO,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("fresh-token"));
        assert_eq!(session.refresh_token(), Some("new-refresh"));
        let header = session.cookie_header_for_host("www.twitch.tv").unwrap();
        assert!(!header.contains("refresh"));
        assert!(requests.lock().unwrap()[1].contains("grant_type=refresh_token"));
        let saved = AuthSession::load_from_dir(directory.path(), "tester", None).unwrap();
        assert_eq!(saved.auth_token(), Some("fresh-token"));
        assert_eq!(saved.refresh_token(), Some("new-refresh"));
    }

    #[tokio::test]
    async fn rejected_saved_session_falls_back_to_device_login() {
        let directory = tempfile::tempdir().unwrap();
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("expired-token");
        stored.save_to_dir(directory.path(), None).unwrap();

        let responses = vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"device_code":"device-code","user_code":"ABCD","interval":0,"expires_in":60}"#,
            ),
            http_response(
                "400 Bad Request",
                r#"{"status":400,"message":"authorization_pending"}"#,
            ),
            http_response("200 OK", r#"{"access_token":"fresh-token"}"#),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-456","scopes":["channel:read:predictions"]}"#,
            ),
        ];
        let (endpoints, requests, server) = spawn_auth_validation_server(responses);
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            betting_make_predictions: true,
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client_and_retry(
            &config,
            directory.path(),
            &auth_client,
            Duration::ZERO,
            Duration::ZERO,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("fresh-token"));
        assert_eq!(session.user_id(), Some("user-456"));
        assert!(session.has_scope("channel:read:predictions"));
        assert_eq!(requests.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn saved_session_without_auth_token_falls_back_to_device_login() {
        let directory = tempfile::tempdir().unwrap();
        AuthSession::new("tester", CookieStore::new())
            .save_to_dir(directory.path(), None)
            .unwrap();

        let (auth_endpoints, auth_server) = spawn_auth_server();
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            auth_endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client(
            &config,
            directory.path(),
            &auth_client,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        auth_server.join().unwrap();
        assert_eq!(session.auth_token(), Some("token-123"));
        assert_eq!(session.user_id(), Some("user-123"));
    }

    #[tokio::test]
    async fn corrupted_saved_session_falls_back_to_device_login() {
        let directory = tempfile::tempdir().unwrap();
        let cookies_dir = directory.path().join("cookies");
        fs::create_dir_all(&cookies_dir).unwrap();
        fs::write(cookies_dir.join("tester.json"), b"{not-json").unwrap();

        let (auth_endpoints, auth_server) = spawn_auth_server();
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            auth_endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client(
            &config,
            directory.path(),
            &auth_client,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        auth_server.join().unwrap();
        assert_eq!(session.auth_token(), Some("token-123"));
        assert_eq!(session.user_id(), Some("user-123"));
    }

    #[tokio::test]
    async fn expired_device_code_stops_before_polling_for_access_token() {
        let directory = tempfile::tempdir().unwrap();
        let (endpoints, requests, server) = spawn_auth_validation_server(vec![http_response(
            "200 OK",
            r#"{"device_code":"device-code","user_code":"ABCD","interval":0,"expires_in":0}"#,
        )]);
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let error = load_or_login_session_with_auth_client_and_retry(
            &config,
            directory.path(),
            &auth_client,
            Duration::ZERO,
            Duration::ZERO,
            None,
            &test_observability(),
        )
        .await
        .unwrap_err();

        assert!(error
            .to_string()
            .contains("device code expired before authorization"));
        server.join().unwrap();
        assert_eq!(requests.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn refresh_snapshot_streamers_updates_runtime_context() {
        let (endpoints, requests, server) = spawn_twitch_server(3);
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            ..Streamer::default()
        }];
        let runtime = tm_runtime::spawn_runtime_state(state);

        refresh_snapshot_streamers(
            &runtime,
            &twitch,
            "user-1",
            &test_observability(),
            &HealthTracker::default(),
        )
        .await
        .unwrap();

        let snapshot = runtime.state_snapshot().await.unwrap();
        server.join().unwrap();
        assert_eq!(snapshot.streamers[0].channel_points, 1234);
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request.contains(r#""operationName":"ClaimCommunityPoints""#)));
    }

    #[tokio::test]
    async fn partial_context_refresh_retains_success_and_recovers_task_health() {
        let (endpoints, server) = spawn_partial_context_refresh_server();
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        twitch.update_client_version().await.unwrap();

        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice"), String::from("bob")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![
            Streamer {
                username: String::from("alice"),
                channel_id: String::from("100"),
                ..Streamer::default()
            },
            Streamer {
                username: String::from("bob"),
                channel_id: String::from("200"),
                ..Streamer::default()
            },
        ];
        let runtime = tm_runtime::spawn_runtime_state(state);
        let health = HealthTracker::default();
        health.register("context", Duration::from_secs(10 * 60));
        let observability = test_observability();

        let first =
            refresh_snapshot_streamers(&runtime, &twitch, "user-1", &observability, &health).await;
        assert!(first.is_err());
        record_context_refresh_health(&health, "context", &first);
        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(snapshot.streamers[0].channel_points, 1111);
        assert_eq!(snapshot.streamers[1].channel_points, 0);
        assert_eq!(health.task_consecutive_failures("context"), Some(1));
        assert_eq!(health.successful_refreshes(), 0);

        let second =
            refresh_snapshot_streamers(&runtime, &twitch, "user-1", &observability, &health).await;
        assert!(second.is_ok());
        record_context_refresh_health(&health, "context", &second);
        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(snapshot.streamers[0].channel_points, 1111);
        assert_eq!(snapshot.streamers[1].channel_points, 2222);
        assert_eq!(health.task_consecutive_failures("context"), Some(0));
        assert_eq!(health.successful_refreshes(), 1);

        server.join().unwrap();
    }

    #[tokio::test]
    async fn context_refresh_collection_reports_panics_after_draining_siblings() {
        let sibling_completed = Arc::new(AtomicBool::new(false));
        let mut refreshes = tokio::task::JoinSet::new();
        let completed = Arc::clone(&sibling_completed);
        refreshes.spawn(async move {
            tokio::task::yield_now().await;
            completed.store(true, Ordering::SeqCst);
            (String::from("alice"), Ok(()))
        });
        refreshes.spawn(async {
            (
                String::from("bob"),
                Err(anyhow::anyhow!("expected refresh failure")),
            )
        });
        refreshes.spawn(async {
            panic!("expected refresh panic");
        });

        let mut summary = ContextRefreshSummary::default();
        collect_context_refresh_results(&mut refreshes, &mut summary).await;
        let error = summary.into_result().unwrap_err();

        assert!(sibling_completed.load(Ordering::SeqCst));
        assert_eq!(
            error.to_string(),
            "2 of 3 streamer context refreshes failed"
        );
    }

    #[tokio::test]
    async fn refresh_snapshot_streamers_deduplicates_pubsub_and_context_claim_ids() {
        let (endpoints, requests, server) = spawn_twitch_server(4);
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            ..Streamer::default()
        }];
        let runtime = tm_runtime::spawn_runtime_state(state);
        let health = HealthTracker::default();
        let observability = test_observability();

        let pubsub_effects = runtime
            .apply_event(
                tm_runtime::MinerEvent::ClaimAvailable {
                    channel_id: String::from("100"),
                    claim_id: String::from("claim-1"),
                },
                ts(1),
            )
            .await
            .unwrap();
        let effect_context = crate::runtime_effects::RuntimeEffectContext::new(
            runtime.clone(),
            twitch.clone(),
            String::from("user-1"),
            observability.clone(),
            health.clone(),
        );
        crate::runtime_effects::execute_runtime_effects(&effect_context, pubsub_effects)
            .await
            .unwrap();

        for _ in 0..2 {
            refresh_snapshot_streamers(&runtime, &twitch, "user-1", &observability, &health)
                .await
                .unwrap();
        }

        server.join().unwrap();
        let channel_points = runtime.state_snapshot().await.unwrap().streamers[0].channel_points;
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.contains(r#""operationName":"ClaimCommunityPoints""#))
                .count(),
            1
        );
        assert_eq!(channel_points, 1234);
    }

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn refresh_watch_selection_metadata_updates_candidate_choice() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![
            fixture_json("twitch.inventory.json"),
            fixture_json("twitch.stream_info.json"),
            fixture_json("twitch.available_drop_campaigns.json"),
        ]);
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![
                String::from("alice"),
                String::from("bob"),
                String::from("carol"),
            ],
            watch_priority: vec![String::from("ORDER")],
            game_exclude: vec![String::from("game name")],
            ..ConfigFile::default()
        };
        let now = ts(300);
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![
            Streamer {
                username: String::from("alice"),
                channel_id: String::from("100"),
                is_online: true,
                presence_known: true,
                online_at: Some(ts(0)),
                settings: tm_domain::StreamerSettings {
                    farm_drops: true,
                    ..tm_domain::StreamerSettings::default()
                },
                stream: Some(tm_domain::Stream {
                    game: Some(Game::from_name("Chess")),
                    last_update: Some(ts(0)),
                    ..tm_domain::Stream::default()
                }),
                ..Streamer::default()
            },
            Streamer {
                username: String::from("bob"),
                channel_id: String::from("200"),
                is_online: true,
                presence_known: true,
                online_at: Some(ts(0)),
                stream: Some(tm_domain::Stream {
                    game: Some(Game::from_name("Chess")),
                    last_update: Some(now),
                    ..tm_domain::Stream::default()
                }),
                ..Streamer::default()
            },
            Streamer {
                username: String::from("carol"),
                channel_id: String::from("300"),
                is_online: true,
                presence_known: true,
                online_at: Some(ts(0)),
                stream: Some(tm_domain::Stream {
                    game: Some(Game::from_name("Chess")),
                    last_update: Some(now),
                    ..tm_domain::Stream::default()
                }),
                ..Streamer::default()
            },
        ];
        let runtime = tm_runtime::spawn_runtime_state(state);

        assert_eq!(
            runtime
                .state_snapshot()
                .await
                .unwrap()
                .watch_target_logins(now),
            vec![
                String::from("alice"),
                String::from("bob"),
                String::from("carol")
            ]
        );

        let stale_streamer = runtime.state_snapshot().await.unwrap().streamers[0].clone();
        refresh_watch_selection_metadata(
            &runtime,
            &twitch,
            &[stale_streamer],
            &test_observability(),
            now,
        )
        .await;

        let snapshot = runtime.state_snapshot().await.unwrap();
        let request_count_after_refresh = requests.lock().unwrap().len();
        refresh_watch_selection_metadata(
            &runtime,
            &twitch,
            &snapshot.streamers,
            &test_observability(),
            now,
        )
        .await;
        server.join().unwrap();
        assert_eq!(
            snapshot.watch_target_logins(now),
            vec![String::from("bob"), String::from("carol")]
        );
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .and_then(|stream| stream.game.as_ref())
                .and_then(|game| game.display_name.clone()),
            Some(String::from("Game Name"))
        );
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .and_then(|stream| stream.game_id.as_deref()),
            Some("game-1")
        );
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .and_then(|stream| stream.drop_campaign_eligible),
            Some(true)
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), request_count_after_refresh);
        assert!(requests
            .iter()
            .any(|request| request
                .contains(r#""operationName":"VideoPlayerStreamInfoOverlayChannel""#)));
        assert!(requests
            .iter()
            .any(|request| request.contains(r#""operationName":"Inventory""#)));
        assert!(requests
            .iter()
            .any(|request| request
                .contains(r#""operationName":"DropsHighlightService_AvailableDrops""#)));
    }

    #[tokio::test]
    async fn campaign_refresh_failure_preserves_still_applicable_known_result() {
        let (endpoints, _requests, server) = spawn_json_response_server(vec![
            fixture_json("twitch.inventory.json"),
            fixture_json("twitch.stream_info.json"),
            String::from(r#"{"errors":[{"message":"temporary"}]}"#),
        ]);
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        let now = ts(300);
        let state = tm_runtime::RuntimeState {
            started_at: ts(0),
            follower_mode: false,
            watch_priorities: vec![tm_domain::WatchPriority::Drops],
            game_priority: Vec::new(),
            game_exclusions: Vec::new(),
            manual_slot_pins: [None, None],
            streamers: vec![Streamer {
                username: String::from("alice"),
                channel_id: String::from("100"),
                is_online: true,
                presence_known: true,
                online_at: Some(ts(0)),
                settings: tm_domain::StreamerSettings {
                    farm_drops: true,
                    ..tm_domain::StreamerSettings::default()
                },
                stream: Some(tm_domain::Stream {
                    broadcast_id: String::from("stream-1"),
                    game: Some(Game::from_name("Game Name")),
                    drop_campaign_eligible: Some(true),
                    last_update: Some(ts(0)),
                    ..tm_domain::Stream::default()
                }),
                ..Streamer::default()
            }],
            initial_points: std::collections::HashMap::new(),
            predictions: std::collections::HashMap::new(),
            processed_prediction_ids: std::collections::VecDeque::new(),
            completed_predictions: std::collections::VecDeque::new(),
            pending_prediction_winners: std::collections::HashMap::new(),
            retired_streamers: Vec::new(),
        };
        let runtime = tm_runtime::spawn_runtime_state(state);
        let streamer = runtime.state_snapshot().await.unwrap().streamers[0].clone();

        refresh_watch_selection_metadata(
            &runtime,
            &twitch,
            &[streamer],
            &test_observability(),
            now,
        )
        .await;

        server.join().unwrap();
        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .and_then(|stream| stream.drop_campaign_eligible),
            Some(true)
        );
        assert_eq!(
            snapshot.watch_target_logins(now),
            vec![String::from("alice")]
        );
    }

    #[tokio::test]
    async fn inventory_refresh_failure_preserves_known_drop_eligibility() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![
            String::from(r#"{"errors":[{"message":"temporary"}]}"#),
            fixture_json("twitch.stream_info.json"),
        ]);
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        let now = ts(300);
        let state = tm_runtime::RuntimeState {
            started_at: ts(0),
            follower_mode: false,
            watch_priorities: vec![tm_domain::WatchPriority::Drops],
            game_priority: Vec::new(),
            game_exclusions: Vec::new(),
            manual_slot_pins: [None, None],
            streamers: vec![Streamer {
                username: String::from("alice"),
                channel_id: String::from("100"),
                is_online: true,
                presence_known: true,
                online_at: Some(ts(0)),
                settings: tm_domain::StreamerSettings {
                    farm_drops: true,
                    ..tm_domain::StreamerSettings::default()
                },
                stream: Some(tm_domain::Stream {
                    broadcast_id: String::from("stream-1"),
                    game: Some(Game::from_name("Game Name")),
                    drop_campaign_eligible: Some(true),
                    last_update: Some(ts(0)),
                    ..tm_domain::Stream::default()
                }),
                ..Streamer::default()
            }],
            initial_points: std::collections::HashMap::new(),
            predictions: std::collections::HashMap::new(),
            processed_prediction_ids: std::collections::VecDeque::new(),
            completed_predictions: std::collections::VecDeque::new(),
            pending_prediction_winners: std::collections::HashMap::new(),
            retired_streamers: Vec::new(),
        };
        let runtime = tm_runtime::spawn_runtime_state(state);
        let streamer = runtime.state_snapshot().await.unwrap().streamers[0].clone();

        refresh_watch_selection_metadata(
            &runtime,
            &twitch,
            &[streamer],
            &test_observability(),
            now,
        )
        .await;

        server.join().unwrap();
        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .and_then(|stream| stream.drop_campaign_eligible),
            Some(true)
        );
        assert_eq!(
            snapshot.watch_target_logins(now),
            vec![String::from("alice")]
        );
        assert!(!requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request
                .contains(r#""operationName":"DropsHighlightService_AvailableDrops""#)));
    }

    #[test]
    fn metadata_refreshes_settle_into_one_pass_per_interval() {
        let channel = |id: &str, updated: i64| Streamer {
            username: id.to_string(),
            channel_id: id.to_string(),
            is_online: true,
            stream: Some(tm_domain::Stream {
                last_update: Some(ts(updated)),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        };
        // Four channels come due on four consecutive 20-second passes.
        let mut streamers: Vec<Streamer> = ["a", "b", "c", "d"]
            .iter()
            .zip([0, 20, 40, 60])
            .map(|(id, updated)| channel(id, updated))
            .collect();
        let offline = Streamer {
            is_online: false,
            ..channel("offline", 0)
        };
        let unidentified = Streamer {
            channel_id: String::new(),
            ..channel("unidentified", 0)
        };
        streamers.extend([offline, unidentified]);

        assert_eq!(
            simulate_metadata_passes(&mut streamers, None),
            [120, 240, 360, 480, 600].map(|now| (now, String::from("a,b,c,d")))
        );
    }

    #[test]
    fn a_channel_that_keeps_failing_does_not_refresh_the_others_early() {
        let mut streamers: Vec<Streamer> = ["healthy", "failing"]
            .iter()
            .map(|id| Streamer {
                username: (*id).to_string(),
                channel_id: (*id).to_string(),
                is_online: true,
                stream: Some(tm_domain::Stream {
                    last_update: Some(ts(0)),
                    ..tm_domain::Stream::default()
                }),
                ..Streamer::default()
            })
            .collect();
        let healthy: Vec<i64> = simulate_metadata_passes(&mut streamers, Some("failing"))
            .into_iter()
            .filter(|(_, due)| due.contains("healthy"))
            .map(|(now, _)| now)
            .collect();
        assert_eq!(healthy, [120, 240, 360, 480, 600]);
    }

    fn simulate_metadata_passes(
        streamers: &mut [Streamer],
        failing: Option<&str>,
    ) -> Vec<(i64, String)> {
        let mut passes = Vec::new();
        for now in (80..=600).step_by(20) {
            let due: Vec<String> = due_metadata_refreshes(streamers, ts(now))
                .iter()
                .map(|streamer| streamer.username.clone())
                .collect();
            if due.is_empty() {
                continue;
            }
            for streamer in streamers.iter_mut() {
                if due.contains(&streamer.username) && failing != Some(streamer.username.as_str()) {
                    streamer.stream.as_mut().unwrap().last_update = Some(ts(now));
                }
            }
            passes.push((now, due.join(",")));
        }
        passes
    }

    #[test]
    fn excluded_campaigns_do_not_pin_but_unstarted_ones_do() {
        let excluded = std::collections::HashSet::from([
            String::from("campaign-complete"),
            String::from("campaign-subscription-only"),
        ]);

        assert!(!crate::drops::channel_drop_target(&[], &[], &excluded, ts(0)).0);
        assert!(
            !crate::drops::channel_drop_target(
                &[],
                &["campaign-1".into()],
                &std::collections::HashSet::from(["campaign-1".into()]),
                ts(0)
            )
            .0
        );
        assert!(
            crate::drops::channel_drop_target(&[], &["new-campaign".into()], &excluded, ts(0)).0
        );
    }

    #[tokio::test]
    async fn claim_available_drops_rejects_invalid_claim_status() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![
            serde_json::json!({
                "data": {
                    "currentUser": {
                        "inventory": {
                            "dropCampaignsInProgress": [{
                                "name": "Campaign",
                                "timeBasedDrops": [{
                                    "name": "Reward",
                                    "requiredMinutesWatched": 60,
                                    "self": {
                                        "dropInstanceID": "drop-1",
                                        "currentMinutesWatched": 60,
                                        "isClaimed": false
                                    }
                                }]
                            }]
                        }
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "claimDropRewards": {
                        "status": "INELIGIBLE"
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "currentUser": {
                        "inventory": {
                            "dropCampaignsInProgress": [{
                                "name": "Campaign",
                                "timeBasedDrops": [{
                                    "name": "Reward",
                                    "requiredMinutesWatched": 60,
                                    "self": {
                                        "dropInstanceID": "drop-1",
                                        "currentMinutesWatched": 60,
                                        "isClaimed": false
                                    }
                                }]
                            }]
                        }
                    }
                }
            })
            .to_string(),
        ]);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );

        let error = claim_available_drops(&twitch, "periodic", &test_observability())
            .await
            .unwrap_err();

        server.join().unwrap();
        assert!(
            error.chain().any(|cause| cause
                .to_string()
                .contains("unexpected drop claim status INELIGIBLE")),
            "{error:?}"
        );
        assert_eq!(requests.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn claim_failure_is_accepted_when_inventory_reconciliation_confirms_claim() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![
            serde_json::json!({
                "data": {
                    "currentUser": {
                        "inventory": {
                            "dropCampaignsInProgress": [{
                                "name": "Campaign",
                                "timeBasedDrops": [{
                                    "name": "Reward",
                                    "requiredMinutesWatched": 60,
                                    "self": {
                                        "dropInstanceID": "drop-reconciled",
                                        "currentMinutesWatched": 60,
                                        "isClaimed": false
                                    }
                                }]
                            }]
                        }
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "claimDropRewards": {
                        "status": "INELIGIBLE"
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "currentUser": {
                        "inventory": {
                            "dropCampaignsInProgress": [{
                                "name": "Campaign",
                                "timeBasedDrops": [{
                                    "name": "Reward",
                                    "requiredMinutesWatched": 60,
                                    "self": {
                                        "dropInstanceID": "drop-reconciled",
                                        "currentMinutesWatched": 60,
                                        "isClaimed": true
                                    }
                                }]
                            }]
                        }
                    }
                }
            })
            .to_string(),
        ]);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );

        claim_available_drops(&twitch, "periodic", &test_observability())
            .await
            .unwrap();

        server.join().unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.contains(r#""dropInstanceID":"drop-reconciled"#))
                .count(),
            1
        );
        assert_eq!(requests.len(), 4);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn claim_available_drops_continues_after_one_claim_fails() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![
            serde_json::json!({
                "data": {
                    "currentUser": {
                        "inventory": {
                            "dropCampaignsInProgress": [{
                                "name": "Campaign",
                                "timeBasedDrops": [
                                    {
                                        "name": "Broken reward",
                                        "requiredMinutesWatched": 60,
                                        "self": {
                                            "dropInstanceID": "drop-broken",
                                            "currentMinutesWatched": 60,
                                            "isClaimed": false
                                        }
                                    },
                                    {
                                        "name": "Good reward",
                                        "requiredMinutesWatched": 60,
                                        "self": {
                                            "dropInstanceID": "drop-good",
                                            "currentMinutesWatched": 60,
                                            "isClaimed": false
                                        }
                                    }
                                ]
                            }]
                        }
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "claimDropRewards": {
                        "status": "INELIGIBLE"
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "currentUser": {
                        "inventory": {
                            "dropCampaignsInProgress": [{
                                "name": "Campaign",
                                "timeBasedDrops": [{
                                    "name": "Broken reward",
                                    "requiredMinutesWatched": 60,
                                    "self": {
                                        "dropInstanceID": "drop-broken",
                                        "currentMinutesWatched": 60,
                                        "isClaimed": false
                                    }
                                }, {
                                    "name": "Good reward",
                                    "requiredMinutesWatched": 60,
                                    "self": {
                                        "dropInstanceID": "drop-good",
                                        "currentMinutesWatched": 60,
                                        "isClaimed": false
                                    }
                                }]
                            }]
                        }
                    }
                }
            })
            .to_string(),
            serde_json::json!({
                "data": {
                    "claimDropRewards": {
                        "status": "ELIGIBLE_FOR_ALL"
                    }
                }
            })
            .to_string(),
        ]);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );

        let error = claim_available_drops(&twitch, "periodic", &test_observability())
            .await
            .unwrap_err();

        server.join().unwrap();
        assert!(
            error
                .chain()
                .any(|cause| cause.to_string().contains("drop-broken")),
            "{error:?}"
        );
        let requests = requests.lock().unwrap();
        assert!(requests
            .iter()
            .any(|request| request.contains(r#""dropInstanceID":"drop-broken""#)));
        assert!(requests
            .iter()
            .any(|request| request.contains(r#""dropInstanceID":"drop-good""#)));
    }

    #[tokio::test]
    async fn inventory_award_confirms_a_removed_drop_without_replaying_a_claim() {
        let health = HealthTracker::default();
        let coordinator = DropClaimCoordinator::default();
        let directory = tempfile::tempdir().unwrap();
        let reporter = crate::status::StatusReporter::ready(
            directory.path(),
            health.clone(),
            Arc::new(tm_runtime::RuntimeMetrics::default()),
        )
        .unwrap();
        let mut responses: Vec<serde_json::Value> =
            serde_json::from_str(&fixture_json("twitch.inventory_awarded.json")).unwrap();
        let mut first_key = serde_json::Value::Null;
        for (index, response) in responses.iter_mut().enumerate() {
            if index == 1 {
                let now = OffsetDateTime::now_utc();
                response["data"]["currentUser"]["inventory"]["earnedDropRewards"]["edges"][0]
                    ["node"]["earnedAt"] = format!(
                    "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
                    now.year(),
                    u8::from(now.month()),
                    now.day(),
                    now.hour(),
                    now.minute(),
                    now.second()
                )
                .into();
            }
            let (endpoints, requests, server) =
                spawn_json_response_server(vec![response.to_string()]);
            let twitch = TwitchClient::with_client_and_endpoints(
                reqwest::Client::new(),
                "token",
                "ua",
                endpoints,
            );
            let snapshot = twitch.fetch_inventory_snapshot_typed().await.unwrap();
            claim_inventory_drops_with_coordinator(
                &twitch,
                "prompt",
                &snapshot,
                &test_observability(),
                Some(&health),
                &coordinator,
            )
            .await
            .unwrap();
            server.join().unwrap();
            assert!(requests
                .lock()
                .unwrap()
                .iter()
                .all(|request| !request.contains("DropsPage_ClaimDropRewards")));
            reporter.heartbeat().unwrap();
            let text =
                fs::read_to_string(directory.path().join(crate::status::STATUS_FILE_NAME)).unwrap();
            let status: serde_json::Value = serde_json::from_str(&text).unwrap();
            let drops = status["counters"]["drop_progress"].as_array().unwrap();
            assert_eq!(
                drops.len(),
                1,
                "the server-confirmed award must retain its observed drop"
            );
            assert_eq!(
                drops[0]["current_minutes_watched"], 59,
                "do not invent a watch-minute observation"
            );
            assert_eq!(drops[0]["is_claimed"], index == 1);
            assert_eq!(
                status["counters"]["claims"], 0,
                "an observed award is not our claim mutation"
            );
            assert!(!text.contains("campaign-synthetic"));
            assert!(!text.contains("benefit-synthetic"));
            if index == 0 {
                first_key = drops[0]["drop_key"].clone();
            } else {
                assert_eq!(drops[0]["drop_key"], first_key);
            }
        }
    }

    #[tokio::test]
    async fn prompt_drop_claim_uses_the_existing_inventory_snapshot() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![serde_json::json!({
            "data": {"claimDropRewards": {"status": "ELIGIBLE_FOR_ALL"}}
        })
        .to_string()]);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let health = HealthTracker::default();
        health.register("drop", Duration::from_secs(60));
        claim_inventory_drops(
            &twitch,
            "prompt",
            &[InventoryDrop {
                drop_instance_id: String::from("drop-prompt"),
                reward_name: String::from("Reward"),
                campaign_name: String::from("Campaign"),
                current_minutes_watched: 60,
                required_minutes_watched: 60,
                is_claimed: false,
                ..InventoryDrop::default()
            }],
            &test_observability(),
            Some(&health),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request.contains(r#""dropInstanceID":"drop-prompt""#)));
        assert_eq!(health.task_consecutive_failures("drop"), Some(0));
    }

    #[tokio::test]
    async fn already_claimed_drop_is_not_counted_as_a_new_claim() {
        let (endpoints, _requests, server) = spawn_json_response_server(vec![serde_json::json!({
            "data": {"claimDropRewards": {"status": "DROP_INSTANCE_ALREADY_CLAIMED"}}
        })
        .to_string()]);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let health = HealthTracker::default();
        health.register("drop", Duration::from_secs(60));
        claim_inventory_drops(
            &twitch,
            "prompt",
            &[InventoryDrop {
                drop_instance_id: String::from("drop-stale"),
                reward_name: String::from("Reward"),
                campaign_name: String::from("Campaign"),
                current_minutes_watched: 60,
                required_minutes_watched: 60,
                is_claimed: false,
                ..InventoryDrop::default()
            }],
            &test_observability(),
            Some(&health),
        )
        .await
        .unwrap();

        server.join().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let reporter = crate::status::StatusReporter::ready(
            directory.path(),
            health,
            std::sync::Arc::new(tm_runtime::RuntimeMetrics::default()),
        )
        .unwrap();
        reporter.heartbeat().unwrap();
        let status =
            fs::read_to_string(directory.path().join(crate::status::STATUS_FILE_NAME)).unwrap();
        assert!(status.contains("\"claims\": 0"), "{status}");
        assert!(status.contains("\"is_claimed\": true"), "{status}");
    }

    #[tokio::test]
    async fn completed_claim_is_not_replayed_from_a_stale_inventory_snapshot() {
        let (endpoints, requests, server) = spawn_json_response_server(vec![serde_json::json!({
            "data": {"claimDropRewards": {"status": "ELIGIBLE_FOR_ALL"}}
        })
        .to_string()]);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let coordinator = DropClaimCoordinator::default();
        let inventory = tm_twitch::InventorySnapshot {
            drops: vec![InventoryDrop {
                drop_instance_id: String::from("drop-stale"),
                reward_name: String::from("Reward"),
                campaign_name: String::from("Campaign"),
                current_minutes_watched: 60,
                required_minutes_watched: 60,
                is_claimed: false,
                ..InventoryDrop::default()
            }],
            ..tm_twitch::InventorySnapshot::default()
        };
        claim_inventory_drops_with_coordinator(
            &twitch,
            "prompt",
            &inventory,
            &test_observability(),
            None,
            &coordinator,
        )
        .await
        .unwrap();
        claim_inventory_drops_with_coordinator(
            &twitch,
            "prompt",
            &inventory,
            &test_observability(),
            None,
            &coordinator,
        )
        .await
        .unwrap();

        server.join().unwrap();
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.contains(r#""dropInstanceID":"drop-stale"#))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn disabled_drop_minute_watch_succeeds_without_local_point_progress() {
        let (endpoints, requests, twitch_server) = spawn_twitch_server(5);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let (spade_url, _spade_requests, spade_server) =
            spawn_status_server(vec!["204 No Content"]);
        let spade_urls = tokio::sync::Mutex::new(HashMap::from([(
            String::from("alice"),
            SpadeCacheEntry::Ready(CachedSpadeUrl {
                url: spade_url,
                fetched_at: StdInstant::now(),
            }),
        )]));
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            is_online: true,
            channel_points_enabled: Some(false),
            settings: tm_domain::StreamerSettings {
                farm_drops: true,
                ..tm_domain::StreamerSettings::default()
            },
            stream: Some(tm_domain::Stream {
                broadcast_id: String::from("stream-1"),
                title: String::from("Title"),
                game: Some(Game::from_name("Game Name")),
                game_id: Some(String::from("42")),
                viewers_count: 1,
                drop_campaign_eligible: Some(true),
                stream_up_at: Some(tm_domain::OffsetDateTime::now_utc()),
                // Fresh enough that the send path reuses the snapshot instead of
                // refreshing stream info inline.
                last_update: Some(tm_domain::OffsetDateTime::now_utc()),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        }];
        let runtime = tm_runtime::spawn_runtime_state(state);

        let mut snapshot = runtime.state_snapshot().await.unwrap();
        let streamer = snapshot.streamers.remove(0);
        send_minute_watched_for_streamer(
            &runtime,
            &twitch,
            &spade_urls,
            &streamer,
            "user-1",
            &test_observability(),
        )
        .await
        .unwrap();

        let snapshot = runtime.state_snapshot().await.unwrap();
        twitch_server.join().unwrap();
        spade_server.join().unwrap();
        assert!(snapshot.streamers[0].is_online);
        assert!(snapshot.streamers[0]
            .stream
            .as_ref()
            .and_then(|stream| stream.last_minute_update)
            .is_none());
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .map(|stream| stream.minute_watched),
            Some(0.0)
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert!(!requests
            .iter()
            .any(|request| request
                .contains(r#""operationName":"VideoPlayerStreamInfoOverlayChannel""#)));
    }

    #[tokio::test]
    async fn disabled_drop_minute_watch_stops_when_refresh_clears_campaign() {
        let (endpoints, requests, twitch_server) = spawn_twitch_server(2);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let spade_urls = tokio::sync::Mutex::new(HashMap::new());
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            is_online: true,
            presence_known: true,
            channel_points_enabled: Some(false),
            settings: tm_domain::StreamerSettings {
                farm_drops: true,
                ..tm_domain::StreamerSettings::default()
            },
            stream: Some(tm_domain::Stream {
                broadcast_id: String::from("stale-stream"),
                drop_campaign_eligible: Some(true),
                last_update: Some(
                    tm_domain::OffsetDateTime::now_utc() - Duration::from_secs(30 * 60),
                ),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        }];
        let runtime = tm_runtime::spawn_runtime_state(state);
        let streamer = runtime.state_snapshot().await.unwrap().streamers.remove(0);

        send_minute_watched_for_streamer(
            &runtime,
            &twitch,
            &spade_urls,
            &streamer,
            "user-1",
            &test_observability(),
        )
        .await
        .unwrap();

        twitch_server.join().unwrap();
        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .and_then(|stream| stream.drop_campaign_eligible),
            None
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(!requests
            .iter()
            .any(|request| request.contains(r#""operationName":"PlaybackAccessToken""#)));
    }

    #[test]
    fn watch_metadata_defect_reports_missing_and_stale_snapshots() {
        let now = tm_domain::OffsetDateTime::now_utc();
        let mut streamer = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            ..Streamer::default()
        };
        assert_eq!(
            watch_metadata_defect(&streamer, now),
            Some("missing stream metadata")
        );

        streamer.stream = Some(tm_domain::Stream {
            last_update: Some(now),
            ..tm_domain::Stream::default()
        });
        assert_eq!(
            watch_metadata_defect(&streamer, now),
            Some("missing broadcast id")
        );

        streamer.stream = Some(tm_domain::Stream {
            broadcast_id: String::from("stream-1"),
            last_update: Some(now - Duration::from_secs(5 * 60 + 1)),
            ..tm_domain::Stream::default()
        });
        assert_eq!(
            watch_metadata_defect(&streamer, now),
            Some("stale stream metadata")
        );

        streamer.stream = Some(tm_domain::Stream {
            broadcast_id: String::from("stream-1"),
            last_update: Some(now - Duration::from_secs(60)),
            ..tm_domain::Stream::default()
        });
        assert_eq!(watch_metadata_defect(&streamer, now), None);
        streamer.stream.as_mut().unwrap().last_update = Some(now + Duration::from_secs(60));
        assert_eq!(
            watch_metadata_defect(&streamer, now),
            Some("stale stream metadata")
        );
    }

    #[tokio::test]
    async fn minute_watched_recovers_once_when_the_snapshot_is_stale() {
        let (endpoints, requests, twitch_server) = spawn_twitch_server(6);
        let twitch = TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        );
        let (spade_url, _spade_requests, spade_server) =
            spawn_status_server(vec!["204 No Content"]);
        let spade_urls = tokio::sync::Mutex::new(HashMap::from([(
            String::from("alice"),
            SpadeCacheEntry::Ready(CachedSpadeUrl {
                url: spade_url,
                fetched_at: StdInstant::now(),
            }),
        )]));
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            is_online: true,
            presence_known: true,
            // The batched refresh stalled, so the cached broadcast is unusable.
            stream: Some(tm_domain::Stream {
                broadcast_id: String::from("stale-stream"),
                last_update: Some(
                    tm_domain::OffsetDateTime::now_utc() - Duration::from_secs(30 * 60),
                ),
                ..tm_domain::Stream::default()
            }),
            ..Streamer::default()
        }];
        let runtime = tm_runtime::spawn_runtime_state(state);

        let mut snapshot = runtime.state_snapshot().await.unwrap();
        let streamer = snapshot.streamers.remove(0);
        send_minute_watched_for_streamer(
            &runtime,
            &twitch,
            &spade_urls,
            &streamer,
            "user-1",
            &test_observability(),
        )
        .await
        .unwrap();

        let snapshot = runtime.state_snapshot().await.unwrap();
        twitch_server.join().unwrap();
        spade_server.join().unwrap();
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .map(|stream| stream.broadcast_id.as_str()),
            Some("stream-1")
        );
        assert!(snapshot.streamers[0]
            .stream
            .as_ref()
            .and_then(|stream| stream.last_minute_update)
            .is_some());
        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request
                    .contains(r#""operationName":"VideoPlayerStreamInfoOverlayChannel""#))
                .count(),
            1
        );
    }

    #[test]
    fn minute_watched_drop_metadata_depends_on_farming_not_claiming() {
        let stream = tm_domain::Stream {
            broadcast_id: String::from("broadcast-1"),
            title: String::from("Title"),
            game: Some(Game::from_name("Game Name")),
            game_id: Some(String::from("42")),
            viewers_count: 1,
            ..tm_domain::Stream::default()
        };
        let mut streamer = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            settings: tm_domain::StreamerSettings {
                farm_drops: true,
                claim_drops: false,
                ..tm_domain::StreamerSettings::default()
            },
            ..Streamer::default()
        };

        let farming = build_minute_watched_event(&streamer, &stream, "user-1");
        assert_eq!(farming["properties"]["broadcast_id"], "broadcast-1");
        assert_eq!(farming["properties"]["location"], "channel");
        assert_eq!(farming["properties"]["game"], "Game Name");
        assert_eq!(farming["properties"]["game_id"], "42");

        streamer.settings.farm_drops = false;
        streamer.settings.claim_drops = true;
        let claiming_only = build_minute_watched_event(&streamer, &stream, "user-1");
        assert!(claiming_only["properties"].get("game").is_none());
        assert!(claiming_only["properties"].get("game_id").is_none());
    }

    #[test]
    fn watch_selection_reports_only_released_channel_ids() {
        let previous = HashSet::from([String::from("channel-a"), String::from("channel-b")]);
        let selected = HashSet::from([String::from("channel-b"), String::from("channel-c")]);

        assert_eq!(
            released_watch_channel_ids(&previous, &selected),
            vec![String::from("channel-a")]
        );
    }

    #[test]
    fn a_discovered_channel_keeps_its_streak_budget_spent_when_released() {
        let streamer = |channel_id: &str, discovered| Streamer {
            channel_id: channel_id.to_string(),
            discovered,
            ..Streamer::default()
        };
        let streamers = [streamer("found", true), streamer("configured", false)];

        assert_eq!(
            watch_progress_resets(
                vec![
                    String::from("found"),
                    String::from("configured"),
                    String::from("removed"),
                ],
                &streamers,
            ),
            vec![String::from("configured"), String::from("removed")]
        );
    }

    #[tokio::test]
    async fn minute_watcher_recovers_channel_rename_by_stable_id() {
        let (endpoints, requests, twitch_server) = spawn_json_response_server(vec![
            String::from(r#"{"data":{"user":null}}"#),
            fixture_json("twitch.stream_live.online.json"),
            String::from(r#"{"data":{"user":{"id":"100","login":"new_login"}}}"#),
            fixture_json("twitch.stream_info.json"),
        ]);
        let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "token",
            "ua",
            endpoints,
        ));
        let mut state = tm_runtime::RuntimeState::from_targets(
            &ConfigFile::default(),
            &[String::from("old-login")],
            ts(0),
        );
        state.streamers = vec![Streamer {
            username: String::from("old-login"),
            channel_id: String::from("100"),
            channel_points: 500,
            is_online: true,
            presence_known: true,
            online_at: Some(ts(0)),
            settings: tm_domain::StreamerSettings {
                farm_drops: false,
                ..tm_domain::StreamerSettings::default()
            },
            stream: Some(tm_domain::Stream::default()),
            ..Streamer::default()
        }];
        state.initial_points = HashMap::from([(String::from("old-login"), 500)]);
        let runtime = tm_runtime::spawn_runtime_state(state);
        let streamer = runtime.state_snapshot().await.unwrap().streamers[0].clone();

        refresh_watch_selection_metadata(
            &runtime,
            &twitch,
            &[streamer],
            &test_observability(),
            ts(300),
        )
        .await;

        twitch_server.join().unwrap();
        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(snapshot.streamers[0].username, "new_login");
        assert_eq!(snapshot.initial_points.get("new_login"), Some(&500));
        assert_eq!(
            snapshot.streamers[0]
                .stream
                .as_ref()
                .map(|stream| stream.broadcast_id.as_str()),
            Some("stream-1")
        );
        let requests = requests.lock().unwrap();
        assert!(requests
            .iter()
            .any(|request| request.contains(r#""operationName":"ResolveLoginById""#)));
        assert!(requests
            .iter()
            .any(|request| request
                .contains(r#""operationName":"VideoPlayerStreamInfoOverlayChannel""#)));
    }

    #[tokio::test]
    async fn device_token_poll_distinguishes_pending_slow_down_and_success() {
        let responses = vec![
            http_response("400 Bad Request", r#"{"error":"authorization_pending"}"#),
            http_response("400 Bad Request", r#"{"error":"slow_down"}"#),
            http_response("200 OK", r#"{"access_token":"secret-token"}"#),
        ];
        let (endpoints, _, server) = spawn_auth_validation_server(responses);
        let client = TwitchAuthClient::with_client_and_endpoints(reqwest::Client::new(), endpoints);

        assert_eq!(
            client.poll_access_token("device", "code").await.unwrap(),
            TokenPollOutcome::Pending
        );
        assert_eq!(
            client.poll_access_token("device", "code").await.unwrap(),
            TokenPollOutcome::SlowDown
        );
        assert!(matches!(
            client.poll_access_token("device", "code").await.unwrap(),
            TokenPollOutcome::AccessToken(tokens) if tokens.access_token == "secret-token"
        ));
        server.join().unwrap();
    }

    #[tokio::test]
    async fn validated_cookie_backup_restores_a_corrupted_primary() {
        let directory = tempfile::tempdir().unwrap();
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("backup-token");
        stored.save_to_dir(directory.path(), None).unwrap();
        stored.set_auth_token("newer-token");
        stored.save_to_dir(directory.path(), None).unwrap();
        let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
        fs::write(&primary, b"{not-json").unwrap();

        let responses = vec![http_response(
            "200 OK",
            r#"{"login":"tester","user_id":"user-123","scopes":[]}"#,
        )];
        let (endpoints, requests, server) = spawn_auth_validation_server(responses);
        let auth_client =
            TwitchAuthClient::with_client_and_endpoints(reqwest::Client::new(), endpoints);
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client_and_retry(
            &config,
            directory.path(),
            &auth_client,
            Duration::ZERO,
            Duration::ZERO,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(requests.lock().unwrap().len(), 1);
        assert_eq!(session.auth_token(), Some("backup-token"));
        assert_eq!(
            AuthSession::load_from_dir(directory.path(), "tester", None)
                .unwrap()
                .auth_token(),
            Some("backup-token")
        );
    }

    #[tokio::test]
    async fn rejected_cookie_backup_reauthorizes_without_restoring_it() {
        let directory = tempfile::tempdir().unwrap();
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("expired-backup-token");
        stored.save_to_dir(directory.path(), None).unwrap();
        stored.set_auth_token("newer-token");
        stored.save_to_dir(directory.path(), None).unwrap();
        let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
        fs::write(primary, b"{not-json").unwrap();

        let responses = vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"device_code":"device-code","user_code":"ABCD","interval":0,"expires_in":60}"#,
            ),
            http_response("200 OK", r#"{"access_token":"fresh-token"}"#),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-456","scopes":[]}"#,
            ),
        ];
        let (endpoints, requests, server) = spawn_auth_validation_server(responses);
        let auth_client =
            TwitchAuthClient::with_client_and_endpoints(reqwest::Client::new(), endpoints);
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        let session = load_or_login_session_with_auth_client_and_retry(
            &config,
            directory.path(),
            &auth_client,
            Duration::ZERO,
            Duration::ZERO,
            None,
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(requests.lock().unwrap().len(), 4);
        assert_eq!(session.auth_token(), Some("fresh-token"));
    }

    #[tokio::test]
    async fn minute_watcher_marks_offline_only_after_a_confirmed_liveness_result() {
        let online = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            is_online: true,
            ..Streamer::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&ConfigFile::default(), &[], ts(0));
        state.streamers = vec![online.clone()];
        let runtime = tm_runtime::spawn_runtime_state(state);
        let original_error = || tm_twitch::TwitchClientError::MissingField("data.user.stream");

        let (offline_endpoints, _, offline_server) =
            spawn_json_response_server(vec![String::from(r#"{"data":{"user":{"stream":null}}}"#)]);
        let offline_client = TwitchClient::with_client_and_endpoints(
            reqwest::Client::new(),
            "token",
            "ua",
            offline_endpoints,
        );
        let result = handle_minute_watched_info_error(
            &runtime,
            &offline_client,
            &online,
            &test_observability(),
            ts(1),
            original_error(),
        )
        .await
        .unwrap();
        offline_server.join().unwrap();
        assert!(result.is_none());
        assert!(!runtime.state_snapshot().await.unwrap().streamers[0].is_online);

        runtime
            .set_presence(String::from("100"), true, ts(2))
            .await
            .unwrap();
        let (error_endpoints, _, error_server) = spawn_json_response_server(vec![String::from(
            r#"{"errors":[{"message":"expected test failure"}]}"#,
        )]);
        let error_client = TwitchClient::with_client_and_endpoints(
            reqwest::Client::new(),
            "token",
            "ua",
            error_endpoints,
        );
        let result = handle_minute_watched_info_error(
            &runtime,
            &error_client,
            &online,
            &test_observability(),
            ts(3),
            original_error(),
        )
        .await;
        error_server.join().unwrap();
        assert!(result.is_err());
        assert!(runtime.state_snapshot().await.unwrap().streamers[0].is_online);
    }

    #[tokio::test]
    async fn spade_cache_retries_with_fresh_url_after_failure() {
        let spade_urls = tokio::sync::Mutex::new(HashMap::new());
        let fetches = Arc::new(AtomicUsize::new(0));
        let sent_urls = Arc::new(Mutex::new(Vec::<String>::new()));

        let status = send_minute_watched_with_spade_cache(
            &spade_urls,
            "alice",
            {
                let fetches = Arc::clone(&fetches);
                move |_login| {
                    let fetches = Arc::clone(&fetches);
                    async move {
                        let next = fetches.fetch_add(1, Ordering::SeqCst) + 1;
                        Ok::<_, std::io::Error>(format!("https://spade-{next}.example"))
                    }
                }
            },
            {
                let sent_urls = Arc::clone(&sent_urls);
                move |spade_url| {
                    let sent_urls = Arc::clone(&sent_urls);
                    let spade_url = spade_url.clone();
                    async move {
                        sent_urls.lock().unwrap().push(spade_url);
                        if sent_urls.lock().unwrap().len() == 1 {
                            Ok(StatusCode::BAD_REQUEST)
                        } else {
                            Ok(StatusCode::NO_CONTENT)
                        }
                    }
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        assert_eq!(
            sent_urls.lock().unwrap().as_slice(),
            ["https://spade-1.example", "https://spade-2.example"]
        );
    }

    #[tokio::test]
    async fn spade_cache_recovers_from_unauthorized_rate_limit_and_server_errors() {
        for failure in [
            StatusCode::UNAUTHORIZED,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            let cache = tokio::sync::Mutex::new(HashMap::new());
            let fetches = Arc::new(AtomicUsize::new(0));
            let sends = Arc::new(AtomicUsize::new(0));
            let status = send_minute_watched_with_spade_cache(
                &cache,
                "alice",
                {
                    let fetches = Arc::clone(&fetches);
                    move |_login| {
                        let attempt = fetches.fetch_add(1, Ordering::SeqCst) + 1;
                        async move {
                            Ok::<_, std::io::Error>(format!("https://spade-{attempt}.example"))
                        }
                    }
                },
                {
                    let sends = Arc::clone(&sends);
                    move |_url| {
                        let attempt = sends.fetch_add(1, Ordering::SeqCst);
                        async move {
                            Ok::<_, std::io::Error>(if attempt == 0 {
                                failure
                            } else {
                                StatusCode::NO_CONTENT
                            })
                        }
                    }
                },
            )
            .await
            .unwrap();
            assert_eq!(status, StatusCode::NO_CONTENT);
            assert_eq!(fetches.load(Ordering::SeqCst), 2);
            assert_eq!(sends.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn spade_cache_allows_duplicate_refreshes_without_stranding_cache() {
        let spade_urls = tokio::sync::Mutex::new(HashMap::new());
        let fetches = Arc::new(AtomicUsize::new(0));

        let (first, second) = tokio::join!(
            resolve_spade_url(&spade_urls, "alice", false, {
                let fetches = Arc::clone(&fetches);
                move |_login| {
                    let fetches = Arc::clone(&fetches);
                    async move {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        fetches.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, std::io::Error>(String::from("https://spade.example"))
                    }
                }
            }),
            resolve_spade_url(&spade_urls, "alice", false, {
                let fetches = Arc::clone(&fetches);
                move |_login| {
                    let fetches = Arc::clone(&fetches);
                    async move {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        fetches.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, std::io::Error>(String::from("https://spade.example"))
                    }
                }
            })
        );

        assert_eq!(first.unwrap(), "https://spade.example");
        assert_eq!(second.unwrap(), "https://spade.example");
        assert_eq!(fetches.load(Ordering::SeqCst), 2);

        let cached = resolve_spade_url(&spade_urls, "alice", false, |_login| async {
            panic!("a completed cache entry should be reused");
            #[allow(unreachable_code)]
            Ok::<_, std::io::Error>(String::new())
        })
        .await
        .unwrap();
        assert_eq!(cached, "https://spade.example");
    }

    #[tokio::test]
    async fn cancelled_spade_refresh_leaves_no_inflight_sentinel() {
        let spade_urls = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let started = Arc::new(tokio::sync::Notify::new());
        let task_started = Arc::clone(&started);
        let task_cache = Arc::clone(&spade_urls);
        let task = tokio::spawn(async move {
            resolve_spade_url(&task_cache, "alice", false, move |_login| {
                let task_started = Arc::clone(&task_started);
                async move {
                    task_started.notify_one();
                    std::future::pending::<std::result::Result<String, std::io::Error>>().await
                }
            })
            .await
        });
        started.notified().await;
        task.abort();
        assert!(task.await.is_err());

        let recovered = resolve_spade_url(&spade_urls, "alice", false, |_login| async {
            Ok::<_, std::io::Error>(String::from("https://recovered.example"))
        })
        .await
        .unwrap();
        assert_eq!(recovered, "https://recovered.example");
    }

    #[tokio::test]
    async fn record_prediction_placed_can_skip_balance_deduction() {
        let config = ConfigFile {
            username: String::from("tester"),
            streamers: vec![String::from("alice")],
            ..ConfigFile::default()
        };
        let mut state = tm_runtime::RuntimeState::from_targets(&config, &config.streamers, ts(0));
        state.streamers = vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            channel_points: 1_000,
            ..Streamer::default()
        }];
        state.predictions.insert(
            String::from("event-1"),
            PredictionEvent {
                streamer: state.streamers[0].clone(),
                event_id: String::from("event-1"),
                title: String::from("Prediction"),
                status: String::from("ACTIVE"),
                created_at: ts(0),
                window_seconds: 30.0,
                outcomes: vec![PredictionOutcome {
                    id: "a".into(),
                    title: String::from("Alpha"),
                    color: String::from("blue"),
                    ..PredictionOutcome::default()
                }],
                decision: PredictionDecision::default(),
                bet_placed: false,
                bet_confirmed: false,
                result_type: String::new(),
                result_string: String::new(),
            },
        );
        let runtime = tm_runtime::spawn_runtime_state(state);

        runtime
            .record_prediction_placed(
                "event-1",
                PredictionDecision {
                    choice: Some(0),
                    outcome_id: "a".into(),
                    amount: 250,
                },
                false,
            )
            .await
            .unwrap();

        let snapshot = runtime.state_snapshot().await.unwrap();
        assert_eq!(snapshot.streamers[0].channel_points, 1_000);
        assert_eq!(snapshot.predictions["event-1"].decision.amount, 250);
    }

    #[tokio::test]
    async fn prediction_evaluation_handles_terminal_and_structural_skip_cases() {
        let mut settings = tm_domain::StreamerSettings::default();
        settings.bet.minimum_points = None;
        let active = Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            channel_points: 1_000,
            settings,
            ..Streamer::default()
        };
        let mut terminal = prediction_fixture("terminal", active.clone());
        terminal.bet_placed = true;
        let mut settled = prediction_fixture("settled", active.clone());
        settled.result_type = String::from("WIN");
        let mut inactive = prediction_fixture("inactive", active.clone());
        inactive.status = String::from("RESOLVED");
        let missing_streamer = prediction_fixture(
            "missing-streamer",
            Streamer {
                channel_id: String::from("999"),
                ..Streamer::default()
            },
        );
        let mut no_outcome = prediction_fixture("no-outcome", active.clone());
        no_outcome.outcomes.clear();
        let (runtime, context) = prediction_effect_context(
            vec![active],
            vec![terminal, settled, inactive, missing_streamer, no_outcome],
        );

        evaluate_prediction_ids(
            &context,
            &[
                "unknown",
                "terminal",
                "settled",
                "inactive",
                "missing-streamer",
                "no-outcome",
            ],
        )
        .await;

        let snapshot = runtime.state_snapshot().await.unwrap();
        assert!(snapshot.predictions.contains_key("terminal"));
        assert!(snapshot.predictions.contains_key("settled"));
        for event_id in ["inactive", "missing-streamer", "no-outcome"] {
            assert!(!snapshot.predictions.contains_key(event_id));
        }
    }

    #[tokio::test]
    async fn prediction_evaluation_removes_safe_financial_and_filter_skips() {
        let low_balance = Streamer {
            username: String::from("low-balance"),
            channel_id: String::from("200"),
            channel_points: 1,
            ..Streamer::default()
        };
        let minimum = Streamer {
            username: String::from("minimum"),
            channel_id: String::from("300"),
            channel_points: 50,
            settings: tm_domain::StreamerSettings {
                bet: BetSettings {
                    minimum_points: Some(100),
                    ..BetSettings::default()
                },
                ..tm_domain::StreamerSettings::default()
            },
            ..Streamer::default()
        };
        let mut filtered_settings = tm_domain::StreamerSettings::default();
        filtered_settings.bet.minimum_points = None;
        filtered_settings.bet.filter_condition = Some(FilterCondition {
            by: OutcomeKey::TotalUsers,
            condition: Condition::Gt,
            value: Some(1.0),
        });
        let filtered = Streamer {
            username: String::from("filtered"),
            channel_id: String::from("400"),
            channel_points: 1_000,
            settings: filtered_settings,
            ..Streamer::default()
        };
        let (runtime, context) = prediction_effect_context(
            vec![low_balance.clone(), minimum.clone(), filtered.clone()],
            vec![
                prediction_fixture("low-amount", low_balance),
                prediction_fixture("minimum-skip", minimum),
                prediction_fixture("filter-skip", filtered),
            ],
        );

        evaluate_prediction_ids(&context, &["low-amount", "minimum-skip", "filter-skip"]).await;

        let snapshot = runtime.state_snapshot().await.unwrap();
        for event_id in ["low-amount", "minimum-skip", "filter-skip"] {
            assert!(!snapshot.predictions.contains_key(event_id));
        }
    }

    #[tokio::test]
    async fn delayed_point_effects_stop_after_channel_points_are_disabled() {
        let disabled = Streamer {
            username: String::from("disabled"),
            channel_id: String::from("700"),
            channel_points: 1_000,
            channel_points_enabled: Some(false),
            ..Streamer::default()
        };
        let (runtime, context) = prediction_effect_context(
            vec![disabled.clone()],
            vec![prediction_fixture("disabled-prediction", disabled.clone())],
        );

        evaluate_prediction(&context, "disabled-prediction")
            .await
            .unwrap();
        handle_claim_bonus_effect(
            &runtime,
            &context.twitch,
            "user-1",
            "700",
            "claim-1",
            &context.observability,
            &context.health,
        )
        .await
        .unwrap();
        send_minute_watched_for_streamer(
            &runtime,
            &context.twitch,
            &tokio::sync::Mutex::new(HashMap::new()),
            &disabled,
            "user-1",
            &context.observability,
        )
        .await
        .unwrap();

        let snapshot = runtime.state_snapshot().await.unwrap();
        assert!(!snapshot.predictions.contains_key("disabled-prediction"));
    }

    #[tokio::test]
    async fn confirmed_bonus_reconciles_a_fresh_typed_streak_milestone() {
        let (streamer, requests) = run_bonus_claim(
            bonus_streak_streamer(),
            Some(bonus_streak_milestone_response()),
        )
        .await;
        let stream = streamer.stream.as_ref().unwrap();
        assert!(!stream.watch_streak_missing);
        assert_eq!(stream.watch_streak_count, Some(5));
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.contains(r#""operationName":"RewardList""#))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn bonus_streak_reconciliation_keeps_pending_and_read_failure_state() {
        for milestone_response in [
            bonus_streak_milestone_response(),
            String::from(r#"{"errors":[{"message":"temporary"}]}"#),
        ] {
            let mut streamer = bonus_streak_streamer();
            streamer.stream.as_mut().unwrap().stream_up_at = Some(ts(2_000_000_000));
            let (streamer, requests) = run_bonus_claim(streamer, Some(milestone_response)).await;

            assert!(streamer.stream.as_ref().unwrap().watch_streak_missing);
            assert_eq!(
                requests
                    .iter()
                    .filter(|request| request.contains(r#""operationName":"RewardList""#))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn bonus_streak_reconciliation_skips_resolved_disabled_and_offline_streams() {
        let mut resolved = bonus_streak_streamer();
        resolved.stream.as_mut().unwrap().watch_streak_missing = false;
        let mut disabled = bonus_streak_streamer();
        disabled.settings.watch_streak = false;
        let mut offline = bonus_streak_streamer();
        offline.is_online = false;

        for streamer in [resolved, disabled, offline] {
            let (_streamer, requests) = run_bonus_claim(streamer, None).await;
            assert_eq!(
                requests
                    .iter()
                    .filter(|request| request.contains(r#""operationName":"ClaimCommunityPoints""#))
                    .count(),
                1
            );
            assert!(requests
                .iter()
                .all(|request| !request.contains(r#""operationName":"RewardList""#)));
        }
    }

    #[tokio::test]
    async fn prediction_minimum_balance_boundary_is_strictly_greater_than() {
        let settings = tm_domain::StreamerSettings {
            bet: BetSettings {
                minimum_points: Some(100),
                ..BetSettings::default()
            },
            ..tm_domain::StreamerSettings::default()
        };
        let above = Streamer {
            username: String::from("above"),
            channel_id: String::from("500"),
            channel_points: 101,
            settings: settings.clone(),
            ..Streamer::default()
        };
        let equal = Streamer {
            username: String::from("equal"),
            channel_id: String::from("600"),
            channel_points: 100,
            settings,
            ..Streamer::default()
        };
        let above_event = prediction_fixture("above-minimum", above.clone());
        let equal_event = prediction_fixture("equal-minimum", equal.clone());
        let (runtime, context) = prediction_effect_context(
            vec![above.clone(), equal.clone()],
            vec![above_event, equal_event],
        );

        assert!(!maybe_skip_prediction_for_balance(
            &runtime,
            "above-minimum",
            &above,
            &context.observability,
        )
        .await
        .unwrap());
        assert!(maybe_skip_prediction_for_balance(
            &runtime,
            "equal-minimum",
            &equal,
            &context.observability,
        )
        .await
        .unwrap());

        let snapshot = runtime.state_snapshot().await.unwrap();
        assert!(snapshot.predictions.contains_key("above-minimum"));
        assert!(!snapshot.predictions.contains_key("equal-minimum"));
    }

    const SESSION_KEY_HEX: &str =
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const OTHER_SESSION_KEY_HEX: &str =
        "ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100";
    const DEVICE_LOGIN_URL: &str = "https://www.twitch.tv/activate";

    fn session_key(hex: &str) -> tm_auth::SessionKey {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.key");
        fs::write(&path, hex).unwrap();
        tm_auth::SessionKey::from_file(&path).unwrap()
    }

    fn contains_text(haystack: &[u8], needle: &str) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
    }

    fn tester_config(notify_device_login: bool) -> ConfigFile {
        ConfigFile {
            username: String::from("tester"),
            notify_device_login,
            ..ConfigFile::default()
        }
    }

    fn auth_client_for(endpoints: AuthEndpoints) -> TwitchAuthClient {
        TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        )
    }

    /// A local notifier endpoint that records every request it receives.
    struct WebhookSink {
        url: String,
        requests: Arc<Mutex<Vec<String>>>,
        stop: Arc<AtomicBool>,
        thread: thread::JoinHandle<()>,
    }

    impl WebhookSink {
        fn spawn() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let url = format!("http://{}/hook", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let stop = Arc::new(AtomicBool::new(false));
            let thread = {
                let requests = Arc::clone(&requests);
                let stop = Arc::clone(&stop);
                thread::spawn(move || {
                    while !stop.load(Ordering::SeqCst) {
                        if let Ok((mut stream, _)) = listener.accept() {
                            stream.set_nonblocking(false).unwrap();
                            let request = read_http_request(&mut stream);
                            requests.lock().unwrap().push(request);
                            stream
                                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                                .unwrap();
                        } else {
                            thread::sleep(Duration::from_millis(5));
                        }
                    }
                })
            };
            Self {
                url,
                requests,
                stop,
                thread,
            }
        }

        fn observability(&self, anonymize_logs: bool) -> AppObservability {
            observability_with_webhook(&self.url, anonymize_logs)
        }

        fn finish(self) -> Vec<String> {
            self.stop.store(true, Ordering::SeqCst);
            self.thread.join().unwrap();
            let requests = self.requests.lock().unwrap().clone();
            requests
        }
    }

    fn observability_with_webhook(url: &str, anonymize_logs: bool) -> AppObservability {
        AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(2)).unwrap(),
            AppObservabilitySettings {
                anonymize_logs,
                ..AppObservabilitySettings::default()
            },
        )
        .with_webhook(Some(tm_observability::DiscordWebhook {
            webhook_api: url.to_string(),
            events: Vec::new(),
        }))
    }

    fn request_body(request: &str) -> serde_json::Value {
        serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap()
    }

    fn expired_session(directory: &Path, key: Option<&tm_auth::SessionKey>) {
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("expired-token");
        stored.save_to_dir(directory, key).unwrap();
    }

    fn device_login_responses(validation: &str) -> Vec<Vec<u8>> {
        vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"device_code":"private-device-code-xyz","user_code":"WXYZ-1234","interval":0,"expires_in":900}"#,
            ),
            http_response("200 OK", r#"{"access_token":"fresh-token"}"#),
            http_response("200 OK", validation),
        ]
    }

    async fn login_with(
        directory: &Path,
        endpoints: AuthEndpoints,
        config: &ConfigFile,
        key: Option<&tm_auth::SessionKey>,
        observability: &AppObservability,
    ) -> anyhow::Result<AuthSession> {
        load_or_login_session_with_auth_client_and_retry(
            config,
            directory,
            &auth_client_for(endpoints),
            Duration::ZERO,
            Duration::ZERO,
            key,
            observability,
        )
        .await
    }

    #[test]
    fn device_login_message_holds_only_the_url_the_code_and_the_expiry() {
        for anonymize_logs in [false, true] {
            let observability = AppObservability::new(
                None,
                DiscordClient::new(Duration::from_secs(1)).unwrap(),
                AppObservabilitySettings {
                    anonymize_logs,
                    ..AppObservabilitySettings::default()
                },
            );
            assert_eq!(
                observability.device_login_message(
                    DEVICE_LOGIN_URL,
                    "WXYZ-1234",
                    Duration::from_secs(900)
                ),
                "Twitch device login needed: open https://www.twitch.tv/activate and enter code WXYZ-1234. The code expires in 15 minutes."
            );
        }
        let emoji = AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings {
                emoji: true,
                ..AppObservabilitySettings::default()
            },
        );
        assert!(emoji
            .device_login_message(DEVICE_LOGIN_URL, "WXYZ-1234", Duration::from_secs(60))
            .starts_with("🔑 Twitch device login needed"));
    }

    #[tokio::test]
    async fn device_login_is_sent_to_the_notifier_only_when_enabled() {
        for (notify, anonymize_logs) in [(false, false), (true, false), (true, true)] {
            let directory = tempfile::tempdir().unwrap();
            expired_session(directory.path(), None);
            let sink = WebhookSink::spawn();
            let observability = sink.observability(anonymize_logs);
            let (endpoints, _, server) = spawn_auth_validation_server(device_login_responses(
                r#"{"login":"tester","user_id":"user-456","scopes":[]}"#,
            ));

            let session = login_with(
                directory.path(),
                endpoints,
                &tester_config(notify),
                None,
                &observability,
            )
            .await
            .unwrap();
            observability.shutdown_pending_tasks().await;
            server.join().unwrap();
            let requests = sink.finish();

            assert_eq!(session.auth_token(), Some("fresh-token"));
            if !notify {
                assert!(requests.is_empty(), "{requests:?}");
                continue;
            }
            assert_eq!(requests.len(), 1, "{requests:?}");
            let body = request_body(&requests[0]);
            assert_eq!(body["event"], "DEVICE_LOGIN");
            assert_eq!(
                body["message"],
                "Twitch device login needed: open https://www.twitch.tv/activate and enter code WXYZ-1234. The code expires in 15 minutes."
            );
            for private in [
                "private-device-code-xyz",
                "tester",
                "expired-token",
                "fresh-token",
                "user-456",
            ] {
                assert!(!requests[0].contains(private), "{private}");
            }
        }
    }

    #[tokio::test]
    async fn a_notifier_that_never_answers_does_not_delay_the_login() {
        let directory = tempfile::tempdir().unwrap();
        expired_session(directory.path(), None);
        // Accepts the connection and then says nothing until the test ends.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/hook", listener.local_addr().unwrap());
        let attempted = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let silent = {
            let attempted = Arc::clone(&attempted);
            let release = Arc::clone(&release);
            thread::spawn(move || {
                let (_stream, _) = listener.accept().unwrap();
                attempted.store(true, Ordering::SeqCst);
                while !release.load(Ordering::SeqCst) {
                    thread::sleep(Duration::from_millis(5));
                }
            })
        };
        let observability = AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(60)).unwrap(),
            AppObservabilitySettings::default(),
        )
        .with_webhook(Some(tm_observability::DiscordWebhook {
            webhook_api: url,
            events: Vec::new(),
        }));
        let (endpoints, _, server) = spawn_auth_validation_server(device_login_responses(
            r#"{"login":"tester","user_id":"user-456","scopes":[]}"#,
        ));

        let started = StdInstant::now();
        let session = login_with(
            directory.path(),
            endpoints,
            &tester_config(true),
            None,
            &observability,
        )
        .await
        .unwrap();

        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(session.auth_token(), Some("fresh-token"));
        server.join().unwrap();
        // The send was started in the background, and the login did not wait for it.
        for _ in 0..400 {
            if attempted.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(attempted.load(Ordering::SeqCst));
        release.store(true, Ordering::SeqCst);
        silent.join().unwrap();
    }

    #[tokio::test]
    async fn a_failed_notification_does_not_stop_the_login() {
        let directory = tempfile::tempdir().unwrap();
        expired_session(directory.path(), None);
        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/hook", closed.local_addr().unwrap());
        drop(closed);
        let observability = observability_with_webhook(&url, false);
        let (endpoints, _, server) = spawn_auth_validation_server(device_login_responses(
            r#"{"login":"tester","user_id":"user-456","scopes":[]}"#,
        ));

        let session = login_with(
            directory.path(),
            endpoints,
            &tester_config(true),
            None,
            &observability,
        )
        .await
        .unwrap();
        observability.shutdown_pending_tasks().await;

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("fresh-token"));
        let saved = AuthSession::load_from_dir(directory.path(), "tester", None).unwrap();
        assert_eq!(saved.auth_token(), Some("fresh-token"));
    }

    #[tokio::test]
    async fn a_successful_refresh_sends_no_device_login() {
        let directory = tempfile::tempdir().unwrap();
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("expired-token");
        stored.set_refresh_token("old-refresh");
        stored.save_to_dir(directory.path(), None).unwrap();
        let sink = WebhookSink::spawn();
        let observability = sink.observability(false);
        let (endpoints, requests, server) = spawn_auth_validation_server(vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"access_token":"fresh-token","refresh_token":"new-refresh"}"#,
            ),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-456","scopes":[]}"#,
            ),
        ]);

        let session = login_with(
            directory.path(),
            endpoints,
            &tester_config(true),
            None,
            &observability,
        )
        .await
        .unwrap();
        observability.shutdown_pending_tasks().await;

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("fresh-token"));
        assert!(requests.lock().unwrap()[1].contains("grant_type=refresh_token"));
        assert!(sink.finish().is_empty());
    }

    #[tokio::test]
    async fn a_device_login_for_another_account_never_replaces_the_saved_session() {
        for key in [None, Some(session_key(SESSION_KEY_HEX))] {
            let directory = tempfile::tempdir().unwrap();
            expired_session(directory.path(), key.as_ref());
            let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
            let before = fs::read(&primary).unwrap();
            let sink = WebhookSink::spawn();
            let observability = sink.observability(false);
            let (endpoints, _, server) = spawn_auth_validation_server(device_login_responses(
                r#"{"login":"someone_else","user_id":"user-999","scopes":[]}"#,
            ));

            let error = login_with(
                directory.path(),
                endpoints,
                &tester_config(true),
                key.as_ref(),
                &observability,
            )
            .await
            .unwrap_err();
            observability.shutdown_pending_tasks().await;

            server.join().unwrap();
            let text = format!("{error:#}");
            assert!(
                text.contains(
                    "validated token belongs to Twitch login 'someone_else', expected 'tester'"
                ),
                "{text}"
            );
            assert!(text.contains("the saved session was not changed"), "{text}");
            assert!(!text.contains("fresh-token"), "{text}");
            assert_eq!(fs::read(&primary).unwrap(), before);
            assert!(!primary.with_extension("json.bak").exists());
            sink.finish();
        }
    }

    #[tokio::test]
    async fn an_expired_device_code_notifies_once_and_fails() {
        let directory = tempfile::tempdir().unwrap();
        expired_session(directory.path(), None);
        let sink = WebhookSink::spawn();
        let observability = sink.observability(false);
        let (endpoints, requests, server) = spawn_auth_validation_server(vec![
            http_response("401 Unauthorized", r#"{"status":401}"#),
            http_response(
                "200 OK",
                r#"{"device_code":"private-device-code-xyz","user_code":"WXYZ-1234","interval":0,"expires_in":0}"#,
            ),
        ]);

        let error = login_with(
            directory.path(),
            endpoints,
            &tester_config(true),
            None,
            &observability,
        )
        .await
        .unwrap_err();
        observability.shutdown_pending_tasks().await;

        server.join().unwrap();
        assert!(error
            .to_string()
            .contains("device code expired before authorization"));
        assert_eq!(requests.lock().unwrap().len(), 2);
        assert_eq!(sink.finish().len(), 1);
    }

    #[test]
    fn startup_warns_only_when_no_notifier_would_deliver_device_login() {
        use crate::observability::device_login_delivery_warning;

        let webhook = |events: &[tm_observability::Event]| {
            test_observability().with_webhook(Some(tm_observability::DiscordWebhook {
                webhook_api: String::from("http://127.0.0.1:9/hook"),
                events: events.to_vec(),
            }))
        };
        let enabled = tester_config(true);
        let disabled = tester_config(false);

        assert!(
            device_login_delivery_warning(&enabled, &test_observability())
                .unwrap()
                .contains("DEVICE_LOGIN")
        );
        assert!(device_login_delivery_warning(&disabled, &test_observability()).is_none());
        assert!(device_login_delivery_warning(&disabled, &webhook(&[])).is_none());
        assert!(device_login_delivery_warning(&enabled, &webhook(&[])).is_none());
        assert!(device_login_delivery_warning(
            &enabled,
            &webhook(&[tm_observability::Event::DeviceLogin])
        )
        .is_none());
        assert!(device_login_delivery_warning(
            &enabled,
            &webhook(&[tm_observability::Event::Startup])
        )
        .is_some());

        // Each target filters on its own: Discord alone can deliver it.
        let discord = AppObservability::new(
            Some(tm_observability::DiscordWebhook {
                webhook_api: String::from("https://discord.com/api/webhooks/1/token"),
                events: vec![tm_observability::Event::DeviceLogin],
            }),
            DiscordClient::new(Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings::default(),
        );
        assert!(device_login_delivery_warning(&enabled, &discord).is_none());
        let discord = discord.with_webhook(Some(tm_observability::DiscordWebhook {
            webhook_api: String::from("http://127.0.0.1:9/hook"),
            events: vec![tm_observability::Event::Startup],
        }));
        assert!(device_login_delivery_warning(&enabled, &discord).is_none());
    }

    #[test]
    fn auth_commands_are_immediate_and_exclusive() {
        let status = Cli::try_parse_from(["tm-app", "--auth-status", "--json"]).unwrap();
        assert!(status.auth_status && status.json);
        assert!(Cli::try_parse_from(["tm-app", "--auth-status"]).is_ok());
        let decrypt = Cli::try_parse_from(["tm-app", "--decrypt-session"]).unwrap();
        assert!(decrypt.decrypt_session && !decrypt.json);

        for rejected in [
            vec!["--decrypt-session", "--json"],
            vec!["--auth-status", "--decrypt-session"],
            vec!["--auth-status", "--status"],
            vec!["--auth-status", "--check-config"],
            vec!["--auth-status", "--earnings"],
            vec!["--auth-status", "--canary"],
            vec!["--auth-status", "--import-token"],
            vec!["--decrypt-session", "--health"],
            vec!["--decrypt-session", "--import-token"],
        ] {
            let args = std::iter::once("tm-app").chain(rejected.iter().copied());
            assert!(Cli::try_parse_from(args).is_err(), "{rejected:?}");
        }
    }

    #[tokio::test]
    async fn a_plaintext_session_is_encrypted_by_the_first_start_with_a_key() {
        let directory = tempfile::tempdir().unwrap();
        let key = session_key(SESSION_KEY_HEX);
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("plaintext-marker-one");
        stored.save_to_dir(directory.path(), None).unwrap();
        stored.set_auth_token("plaintext-marker-two");
        stored.save_to_dir(directory.path(), None).unwrap();
        let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
        let backup = primary.with_extension("json.bak");
        let (endpoints, _, server) = spawn_auth_validation_server(vec![http_response(
            "200 OK",
            r#"{"login":"tester","user_id":"user-1","scopes":[]}"#,
        )]);

        let session = login_with(
            directory.path(),
            endpoints,
            &tester_config(false),
            Some(&key),
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("plaintext-marker-two"));
        for path in [&primary, &backup] {
            let bytes = fs::read(path).unwrap();
            assert!(tm_auth::is_encrypted_session(&bytes), "{}", path.display());
            assert!(!contains_text(&bytes, "plaintext-marker"));
        }
        let reloaded = AuthSession::load_from_dir(directory.path(), "tester", Some(&key)).unwrap();
        assert_eq!(reloaded.auth_token(), Some("plaintext-marker-two"));
        assert!(matches!(
            AuthSession::load_from_dir(directory.path(), "tester", None),
            Err(tm_auth::AuthSessionError::EncryptedWithoutKey)
        ));
    }

    #[tokio::test]
    async fn an_encrypted_session_starts_with_the_right_key() {
        let directory = tempfile::tempdir().unwrap();
        let key = session_key(SESSION_KEY_HEX);
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("encrypted-token");
        stored.save_to_dir(directory.path(), Some(&key)).unwrap();
        let (endpoints, requests, server) = spawn_auth_validation_server(vec![http_response(
            "200 OK",
            r#"{"login":"tester","user_id":"user-1","scopes":[]}"#,
        )]);

        let session = login_with(
            directory.path(),
            endpoints,
            &tester_config(false),
            Some(&key),
            &test_observability(),
        )
        .await
        .unwrap();

        server.join().unwrap();
        assert_eq!(session.auth_token(), Some("encrypted-token"));
        assert!(requests.lock().unwrap()[0].contains("OAuth encrypted-token"));
        let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
        assert!(tm_auth::is_encrypted_session(&fs::read(primary).unwrap()));
    }

    #[tokio::test]
    async fn an_unreadable_encrypted_session_stops_the_start_without_login_or_overwrite() {
        let right = session_key(SESSION_KEY_HEX);
        let wrong = session_key(OTHER_SESSION_KEY_HEX);
        // (key supplied, whether to modify the file first, text the error must carry)
        for (supplied, modify, expected) in [
            (Some(&wrong), false, "could not be decrypted"),
            (None, false, "TCPM_COOKIE_KEY_FILE"),
            (Some(&right), true, "could not be decrypted"),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let mut stored = AuthSession::new("tester", CookieStore::new());
            stored.set_auth_token("encrypted-token");
            stored.save_to_dir(directory.path(), Some(&right)).unwrap();
            stored.set_auth_token("newer-token");
            stored.save_to_dir(directory.path(), Some(&right)).unwrap();
            let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
            let backup = primary.with_extension("json.bak");
            if modify {
                let mut bytes = fs::read(&primary).unwrap();
                let last = bytes.len() - 1;
                bytes[last] ^= 0x01;
                fs::write(&primary, bytes).unwrap();
            }
            let primary_before = fs::read(&primary).unwrap();
            let backup_before = fs::read(&backup).unwrap();
            let (endpoints, requests, server) = spawn_auth_validation_server(Vec::new());

            let error = login_with(
                directory.path(),
                endpoints,
                &tester_config(true),
                supplied,
                &test_observability(),
            )
            .await
            .unwrap_err();

            server.join().unwrap();
            let text = format!("{error:#}");
            assert!(text.contains(expected), "{text}");
            assert!(!text.contains(SESSION_KEY_HEX), "{text}");
            assert!(requests.lock().unwrap().is_empty());
            assert_eq!(fs::read(&primary).unwrap(), primary_before);
            assert_eq!(fs::read(&backup).unwrap(), backup_before);
        }
    }

    #[tokio::test]
    async fn the_canary_reads_an_encrypted_session_and_never_rewrites_it() {
        use crate::bootstrap::load_and_validate_existing_session_with_auth_client;

        let key = session_key(SESSION_KEY_HEX);
        let config = tester_config(false);
        for (stored_with, supplied, loads) in [
            (Some(&key), Some(&key), true),
            (Some(&key), None, false),
            (None, Some(&key), true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let mut stored = AuthSession::new("tester", CookieStore::new());
            stored.set_auth_token("canary-token");
            stored.save_to_dir(directory.path(), stored_with).unwrap();
            let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
            let before = fs::read(&primary).unwrap();
            let (endpoints, _, server) = spawn_auth_validation_server(if loads {
                vec![http_response(
                    "200 OK",
                    r#"{"login":"tester","user_id":"user-1","scopes":["chat:read"]}"#,
                )]
            } else {
                Vec::new()
            });

            let result = load_and_validate_existing_session_with_auth_client(
                &config,
                directory.path(),
                &auth_client_for(endpoints),
                supplied,
            )
            .await;

            server.join().unwrap();
            assert_eq!(result.is_ok(), loads, "{result:?}");
            if let Ok(session) = result {
                assert_eq!(session.auth_token(), Some("canary-token"));
                assert!(session.has_scope("chat:read"));
            }
            assert_eq!(fs::read(&primary).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn an_imported_token_is_saved_encrypted_and_never_replaces_an_unreadable_session() {
        let key = session_key(SESSION_KEY_HEX);
        let wrong = session_key(OTHER_SESSION_KEY_HEX);
        let config = tester_config(false);
        let validation = || {
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-456","client_id":"other","scopes":[]}"#,
            )
        };

        let directory = tempfile::tempdir().unwrap();
        let (endpoints, _, server) = spawn_auth_validation_server(vec![validation()]);
        import_session_token(
            &config,
            directory.path(),
            &auth_client_for(endpoints),
            "oauth:imported-token\n",
            Some(&key),
        )
        .await
        .unwrap();
        server.join().unwrap();
        let primary = tm_auth::cookie_file_path(directory.path(), "tester").unwrap();
        let bytes = fs::read(&primary).unwrap();
        assert!(tm_auth::is_encrypted_session(&bytes));
        assert!(!contains_text(&bytes, "imported-token"));
        let saved = AuthSession::load_from_dir(directory.path(), "tester", Some(&key)).unwrap();
        assert_eq!(saved.auth_token(), Some("imported-token"));

        for supplied in [Some(&wrong), None] {
            let (endpoints, _, server) = spawn_auth_validation_server(vec![validation()]);
            let error = import_session_token(
                &config,
                directory.path(),
                &auth_client_for(endpoints),
                "oauth:replacement\n",
                supplied,
            )
            .await
            .unwrap_err();
            server.join().unwrap();
            assert!(format!("{error:#}").contains("TCPM_COOKIE_KEY_FILE"));
            assert_eq!(fs::read(&primary).unwrap(), bytes);
        }
    }

    #[test]
    fn the_support_bundle_counts_encrypted_session_files_and_exposes_nothing_from_them() {
        let directory = tempfile::tempdir().unwrap();
        let key = session_key(SESSION_KEY_HEX);
        let mut stored = AuthSession::new("tester", CookieStore::new());
        stored.set_auth_token("bundle-token-marker");
        stored.save_to_dir(directory.path(), Some(&key)).unwrap();
        stored.set_auth_token("newer-token-marker");
        stored.save_to_dir(directory.path(), Some(&key)).unwrap();
        let destination = directory.path().join("support.json");

        crate::status::write_support_bundle(directory.path(), &destination).unwrap();

        let bundle = fs::read_to_string(destination).unwrap();
        let value: serde_json::Value = serde_json::from_str(&bundle).unwrap();
        assert_eq!(value["cookie_file_count"], 2);
        for secret in ["bundle-token-marker", "newer-token-marker", SESSION_KEY_HEX] {
            assert!(!bundle.contains(secret));
        }
    }

    #[test]
    fn a_session_key_file_shared_with_others_is_warned_about_once() {
        use crate::bootstrap::warn_if_key_file_is_shared;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("session.key");
        fs::write(&path, SESSION_KEY_HEX).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let key = tm_auth::SessionKey::from_file(&path).unwrap();
        let mut warnings = Vec::new();
        warn_if_key_file_is_shared(Some(&key), |message| warnings.push(message.to_string()));
        warn_if_key_file_is_shared(None, |message| warnings.push(message.to_string()));
        assert!(warnings.is_empty());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            let shared = tm_auth::SessionKey::from_file(&path).unwrap();
            warn_if_key_file_is_shared(Some(&shared), |message| warnings.push(message.to_string()));
            assert_eq!(warnings.len(), 1);
            assert!(warnings[0].contains("TCPM_COOKIE_KEY_FILE"));
            assert!(!warnings[0].contains(SESSION_KEY_HEX));
        }
    }

    #[tokio::test]
    async fn work_in_progress_ends_when_shutdown_is_requested() {
        let (stop_sender, mut stop) = tokio::sync::watch::channel(false);
        let started = tokio::time::Instant::now();
        let stopper = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            stop_sender.send(true).unwrap();
            stop_sender
        });
        let output =
            crate::utilities::run_until_stopped(&mut stop, std::future::pending::<()>()).await;
        assert!(output.is_none());
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(stopper.await.unwrap());
    }

    #[tokio::test]
    async fn work_finishes_normally_without_shutdown() {
        let (_stop_sender, mut stop) = tokio::sync::watch::channel(false);
        let output = crate::utilities::run_until_stopped(&mut stop, async { 7 }).await;
        assert_eq!(output, Some(7));
    }

    #[tokio::test]
    async fn work_does_not_start_after_shutdown_was_requested() {
        let (stop_sender, mut stop) = tokio::sync::watch::channel(false);
        stop_sender.send(true).unwrap();
        let started = AtomicBool::new(false);
        let output = crate::utilities::run_until_stopped(&mut stop, async {
            started.store(true, Ordering::SeqCst);
        })
        .await;
        assert!(output.is_none());
        assert!(!started.load(Ordering::SeqCst));
    }

    #[test]
    fn placeholder_username_validates_only_when_web_ui_is_enabled() {
        let pw_hash = tm_auth::hash_password_with_iterations(
            b"web-test-secret",
            tm_auth::WEB_PBKDF2_MIN_ITERATIONS,
        )
        .unwrap();
        for username in ["", "your-twitch-username"] {
            let mut disabled = ConfigFile {
                username: username.to_string(),
                ..ConfigFile::default()
            };
            disabled.web_ui.enabled = false;
            assert!(
                validate_app_config(&disabled).is_err(),
                "placeholder {username:?} must fail when web_ui.enabled = false"
            );

            let mut enabled = ConfigFile {
                username: username.to_string(),
                ..ConfigFile::default()
            };
            enabled.web_ui.enabled = true;
            enabled.web_ui.password_hash.clone_from(&pw_hash);
            assert!(
                validate_app_config(&enabled).is_ok(),
                "placeholder {username:?} should pass when web_ui.enabled = true"
            );
        }

        let mut invalid_enabled = ConfigFile {
            username: String::from("bad-user!"),
            ..ConfigFile::default()
        };
        invalid_enabled.web_ui.enabled = true;
        invalid_enabled.web_ui.password_hash = pw_hash;
        assert!(validate_app_config(&invalid_enabled).is_err());
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn try_load_valid_or_refreshed_session_handles_missing_invalid_refreshed_and_encrypted() {
        use crate::bootstrap::try_load_valid_or_refreshed_session_with_retry;

        let dir = tempfile::tempdir().unwrap();
        let config = ConfigFile {
            username: String::from("tester"),
            ..ConfigFile::default()
        };

        // 1. Missing session -> Ok(None)
        let (endpoints, _req, server) = spawn_auth_validation_server(vec![]);
        let client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        assert!(try_load_valid_or_refreshed_session_with_retry(
            &config,
            dir.path(),
            &client,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap()
        .is_none());
        server.join().unwrap();

        // 2. Corrupted cookie store -> Ok(None)
        let cookies_dir = dir.path().join("cookies");
        fs::create_dir_all(&cookies_dir).unwrap();
        fs::write(cookies_dir.join("tester.json"), b"{bad-json").unwrap();
        let (endpoints, _req, server) = spawn_auth_validation_server(vec![]);
        let client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        assert!(try_load_valid_or_refreshed_session_with_retry(
            &config,
            dir.path(),
            &client,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap()
        .is_none());
        server.join().unwrap();

        // 3. Definitively rejected without refresh -> Ok(None)
        let mut session = AuthSession::new("tester", CookieStore::new());
        session.set_auth_token("stale-token");
        session.save_to_dir(dir.path(), None).unwrap();
        let (endpoints, _req, server) =
            spawn_auth_validation_server(vec![empty_http_response("401 Unauthorized")]);
        let client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        assert!(try_load_valid_or_refreshed_session_with_retry(
            &config,
            dir.path(),
            &client,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap()
        .is_none());
        server.join().unwrap();

        // 4. Rejected token with refresh_token -> refreshes cleanly and returns Ok(Some)
        session.set_refresh_token("refresh-1");
        session.save_to_dir(dir.path(), None).unwrap();
        let (endpoints, _req, server) = spawn_auth_validation_server(vec![
            empty_http_response("401 Unauthorized"),
            http_response(
                "200 OK",
                r#"{"access_token":"new-tok","refresh_token":"refresh-2"}"#,
            ),
            http_response(
                "200 OK",
                r#"{"login":"tester","user_id":"user-99","scopes":[]}"#,
            ),
        ]);
        let client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        let refreshed = try_load_valid_or_refreshed_session_with_retry(
            &config,
            dir.path(),
            &client,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(refreshed.auth_token(), Some("new-tok"));
        assert_eq!(refreshed.refresh_token(), Some("refresh-2"));
        server.join().unwrap();

        // 5. Encrypted session without key -> Err
        let key_path = dir.path().join("tmp.key");
        fs::write(&key_path, SESSION_KEY_HEX).unwrap();
        let key = tm_auth::SessionKey::from_file(&key_path).unwrap();
        refreshed.save_to_dir(dir.path(), Some(&key)).unwrap();
        let (endpoints, _req, server) = spawn_auth_validation_server(vec![]);
        let client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            endpoints,
        );
        assert!(try_load_valid_or_refreshed_session_with_retry(
            &config,
            dir.path(),
            &client,
            Duration::ZERO,
            Duration::ZERO,
            None,
        )
        .await
        .is_err());
        server.join().unwrap();
    }
}
