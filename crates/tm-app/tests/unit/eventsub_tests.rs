use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use super::{
    classify_eventsub_error, eventsub_reconnect_delay, listen_once, poll_presence_fallback,
    process_eventsub_message, record_connection_result, update_presence_fallback,
    EventSubTaskContext,
};
use reqwest::StatusCode;
use tm_domain::Streamer;
use tm_observability::DiscordClient;
use tm_pubsub::{
    EventSubConnectionEvent, EventSubError, EventSubSetupReport, EventSubStreamerCapability,
    EventSubTimeoutStage,
};
use tm_twitch::{TwitchClient, TwitchEndpoints};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::observability::{AppObservability, AppObservabilitySettings};
use crate::runtime_effects::RuntimeEffectContext;
use crate::status::HealthTracker;

struct TestWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for TestWriter {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn test_observability() -> anyhow::Result<AppObservability> {
    Ok(AppObservability::new(
        None,
        DiscordClient::new(Duration::from_secs(1))?,
        AppObservabilitySettings {
            show_game: true,
            ..AppObservabilitySettings::default()
        },
    ))
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> anyhow::Result<()> {
    let mut request = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        let read = stream.read(&mut buffer).await?;
        assert!(read > 0, "HTTP request ended before its body was complete");
        request.extend_from_slice(&buffer[..read]);
        let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") else {
            continue;
        };
        let headers = String::from_utf8_lossy(&request[..header_end]);
        let content_length = headers
            .lines()
            .find_map(|line| {
                line.strip_prefix("content-length: ")
                    .or_else(|| line.strip_prefix("Content-Length: "))
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or_default();
        if request.len() >= header_end + 4 + content_length {
            return Ok(());
        }
    }
}

#[test]
fn reconnect_backoff_is_bounded() {
    assert_eq!(eventsub_reconnect_delay(1).as_secs(), 10);
    assert_eq!(eventsub_reconnect_delay(20).as_secs(), 300);
}

#[test]
fn a_ninety_second_outage_costs_fewer_than_five_failures() {
    let mut attempt_at = Duration::ZERO;
    let mut failures = 0;
    while attempt_at < Duration::from_secs(90) {
        failures += 1;
        attempt_at += eventsub_reconnect_delay(failures);
    }
    assert_eq!(failures, 4);
}

#[test]
fn reconnect_backoff_is_monotonic_and_capped_for_all_attempts() {
    let mut previous = Duration::ZERO;
    for attempt in 1..=100 {
        let delay = eventsub_reconnect_delay(attempt);
        assert!(delay >= previous);
        assert!(delay <= Duration::from_secs(300));
        previous = delay;
    }
}

#[test]
fn errors_are_classified_without_payloads() {
    let error = EventSubError::HttpStatus {
        status: StatusCode::TOO_MANY_REQUESTS,
        context: "test",
    };
    assert_eq!(classify_eventsub_error(&error), "rate-limited");
    assert_eq!(
        classify_eventsub_error(&EventSubError::Timeout(EventSubTimeoutStage::Welcome)),
        "welcome-timeout"
    );
    assert_eq!(
        classify_eventsub_error(&EventSubError::KeepaliveTimeout),
        "keepalive-timeout"
    );
    assert_eq!(
        classify_eventsub_error(&EventSubError::Protocol("test")),
        "protocol"
    );
}

#[test]
fn every_eventsub_failure_class_has_a_stable_redacted_label() {
    let http_error = reqwest::Client::new()
        .get("http://[::1")
        .build()
        .expect_err("malformed loopback URL should produce a request error");
    let json_error = serde_json::from_str::<serde_json::Value>("not-json").unwrap_err();
    let cases = [
        (
            EventSubError::HttpStatus {
                status: StatusCode::UNAUTHORIZED,
                context: "test",
            },
            "unauthorized",
        ),
        (
            EventSubError::HttpStatus {
                status: StatusCode::FORBIDDEN,
                context: "test",
            },
            "unauthorized",
        ),
        (
            EventSubError::HttpStatus {
                status: StatusCode::TOO_MANY_REQUESTS,
                context: "test",
            },
            "rate-limited",
        ),
        (
            EventSubError::HttpStatus {
                status: StatusCode::BAD_GATEWAY,
                context: "test",
            },
            "server-error",
        ),
        (
            EventSubError::HttpStatus {
                status: StatusCode::BAD_REQUEST,
                context: "test",
            },
            "http-status",
        ),
        (EventSubError::Http(http_error), "http-error"),
        (
            EventSubError::Timeout(EventSubTimeoutStage::WebSocketConnect),
            "connect-timeout",
        ),
        (
            EventSubError::Timeout(EventSubTimeoutStage::Welcome),
            "welcome-timeout",
        ),
        (
            EventSubError::Timeout(EventSubTimeoutStage::SessionSetup),
            "setup-timeout",
        ),
        (
            EventSubError::Timeout(EventSubTimeoutStage::CreateSubscription),
            "subscription-create-timeout",
        ),
        (
            EventSubError::Timeout(EventSubTimeoutStage::ListSubscriptions),
            "subscription-list-timeout",
        ),
        (EventSubError::KeepaliveTimeout, "keepalive-timeout"),
        (
            EventSubError::Revoked {
                reason: String::from("test"),
            },
            "revoked",
        ),
        (
            EventSubError::ReconnectRequested {
                reconnect_url: String::from("wss://test"),
            },
            "reconnect",
        ),
        (EventSubError::Json(json_error), "protocol"),
        (EventSubError::Protocol("test"), "protocol"),
        (EventSubError::Timestamp, "protocol"),
        (EventSubError::NoSubscriptions, "no-subscriptions"),
    ];

    for (error, expected) in cases {
        assert_eq!(classify_eventsub_error(&error), expected);
    }
}

#[tokio::test]
async fn connection_results_record_each_recovery_class_and_stop_cancellation() {
    let health = HealthTracker::default();
    health.register("eventsub", Duration::from_secs(60));

    let mut failure_attempt = 0;
    assert!(record_connection_result(
        Ok(Ok(())),
        &health,
        &mut failure_attempt
    ));
    assert_eq!(failure_attempt, 1);
    assert_eq!(health.task_consecutive_failures("eventsub"), Some(1));

    assert!(record_connection_result(
        Ok(Err(EventSubError::Revoked {
            reason: String::from("test"),
        })),
        &health,
        &mut failure_attempt,
    ));
    assert_eq!(health.task_consecutive_failures("eventsub"), Some(2));

    assert!(record_connection_result(
        Ok(Err(EventSubError::NoSubscriptions)),
        &health,
        &mut failure_attempt,
    ));
    assert!(record_connection_result(
        Err(tokio::spawn(async { panic!("synthetic eventsub failure") })
            .await
            .expect_err("panic should be represented as a join error")),
        &health,
        &mut failure_attempt,
    ));

    let cancelled_task = tokio::spawn(std::future::pending::<()>());
    cancelled_task.abort();
    let cancelled = cancelled_task
        .await
        .expect_err("aborted task should be represented as a join error");
    assert!(!record_connection_result(
        Err(cancelled),
        &health,
        &mut failure_attempt,
    ));
}

#[test]
fn reconnect_warning_includes_the_class_and_sanitized_error_cause() {
    let output = Arc::new(Mutex::new(Vec::new()));
    let writer_output = Arc::clone(&output);
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || TestWriter(Arc::clone(&writer_output)))
        .finish();
    let health = HealthTracker::default();
    let mut failure_attempt = 0;

    tracing::subscriber::with_default(subscriber, || {
        assert!(record_connection_result(
            Ok(Err(EventSubError::Protocol("prediction payload rejected"))),
            &health,
            &mut failure_attempt,
        ));
    });

    let output = output
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let output = String::from_utf8_lossy(&output);
    assert!(output.contains("error_class=\"protocol\""));
    assert!(output.contains("eventsub protocol error: prediction payload rejected"));
}

#[test]
fn setup_report_updates_only_polling_fallback_indices() {
    let (sender, receiver) = tokio::sync::watch::channel(Vec::new());
    let message = EventSubConnectionEvent::Setup(Box::new(EventSubSetupReport {
        planned_subscriptions: 2,
        active_subscriptions: 2,
        failed_subscriptions: 0,
        overflow_streamers: 1,
        total_cost: 2,
        max_total_cost: 10,
        verified: false,
        capabilities: vec![
            EventSubStreamerCapability {
                streamer_index: 0,
                presence_source: String::from("eventsub+gql-polling"),
                prediction_source: String::from("disabled"),
                raid_source: String::from("disabled"),
                planned_subscription_types: Vec::new(),
                active_subscription_types: Vec::new(),
                skipped_subscription_types: Vec::new(),
                failure_class: None,
            },
            EventSubStreamerCapability {
                streamer_index: 1,
                presence_source: String::from("gql-polling"),
                prediction_source: String::from("pubsub-compatibility"),
                raid_source: String::from("disabled"),
                planned_subscription_types: Vec::new(),
                active_subscription_types: Vec::new(),
                skipped_subscription_types: Vec::new(),
                failure_class: Some(String::from("capacity-overflow")),
            },
        ],
    }));

    update_presence_fallback(&sender, &message);

    assert_eq!(*receiver.borrow(), vec![1]);
}

#[tokio::test]
async fn setup_heartbeat_and_closed_queue_preserve_eventsub_recovery() -> anyhow::Result<()> {
    let config = tm_config::ConfigFile {
        streamers: vec![String::from("alice")],
        ..tm_config::ConfigFile::default()
    };
    let mut state = tm_runtime::RuntimeState::from_targets(
        &config,
        &config.streamers,
        tm_domain::OffsetDateTime::UNIX_EPOCH,
    );
    state.streamers[0].channel_id = String::from("100");
    let runtime = tm_runtime::spawn_runtime_state(state);
    let health = HealthTracker::default();
    health.register("eventsub", Duration::from_secs(60));
    health.failure("eventsub", "connection-reset");
    let (fallback_tx, fallback_rx) = tokio::sync::watch::channel(vec![0]);
    let mut context = EventSubTaskContext {
        effects: RuntimeEffectContext::new(
            runtime,
            Arc::new(TwitchClient::with_client_and_endpoints(
                reqwest::Client::new(),
                "token",
                "user-agent",
                TwitchEndpoints::default(),
            )),
            String::from("viewer-1"),
            test_observability()?,
            health.clone(),
        ),
        auth_token: String::from("token"),
        tracked_streamers: vec![Streamer {
            username: String::from("alice"),
            channel_id: String::from("100"),
            ..Streamer::default()
        }],
        prediction_eventsub_authorized: false,
        fallback_tx,
    };

    let setup = EventSubConnectionEvent::Setup(Box::new(EventSubSetupReport {
        planned_subscriptions: 1,
        active_subscriptions: 1,
        failed_subscriptions: 0,
        overflow_streamers: 0,
        total_cost: 1,
        max_total_cost: 10,
        verified: true,
        capabilities: vec![EventSubStreamerCapability {
            streamer_index: 0,
            presence_source: String::from("eventsub+gql-polling"),
            prediction_source: String::from("disabled"),
            raid_source: String::from("disabled"),
            planned_subscription_types: vec![String::from("stream.online")],
            active_subscription_types: vec![String::from("stream.online")],
            skipped_subscription_types: Vec::new(),
            failure_class: None,
        }],
    }));
    assert!(!process_eventsub_message(&context, setup).await);
    assert_eq!(*fallback_rx.borrow(), Vec::<usize>::new());
    assert_eq!(health.task_consecutive_failures("eventsub"), Some(0));

    health.failure("eventsub", "keepalive-timeout");
    assert!(!process_eventsub_message(&context, EventSubConnectionEvent::Heartbeat).await);
    assert_eq!(health.task_consecutive_failures("eventsub"), Some(0));
    // No subscriptions exits before networking and closes the event queue.
    // That closure must not hide the completed connection task from select.
    context.tracked_streamers.clear();
    let (_sender, mut stop) = tokio::sync::watch::channel(false);
    let mut attempts = 0;
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        listen_once(&mut stop, &context, &mut attempts),
    )
    .await
    .expect("closed queue must allow connection completion")
    .expect("connection should finish without shutdown");
    assert!(matches!(result, Ok(Err(EventSubError::NoSubscriptions))));
    assert!(record_connection_result(result, &health, &mut attempts));
    assert_eq!(attempts, 1);
    Ok(())
}

#[tokio::test]
async fn presence_fallback_poll_applies_live_transition_once() -> anyhow::Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        for index in 0..3 {
            let (mut stream, _) = listener.accept().await?;
            read_http_request(&mut stream).await?;
            let body = if index == 0 {
                r#"<!doctype html><script>window.__twilightBuildID = "ef928475-9403-42f2-8a34-55784bd08e16"</script>"#
            } else {
                r#"{"data":{"user":{"stream":{"id":"stream-1"}}}}"#
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await?;
        }
        Ok::<(), anyhow::Error>(())
    });
    let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
        reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?,
        "token",
        "ua",
        TwitchEndpoints {
            twitch_url: format!("http://{address}"),
            gql_url: format!("http://{address}/gql"),
            ..TwitchEndpoints::default()
        },
    ));
    let config = tm_config::ConfigFile {
        streamers: vec![String::from("tester")],
        ..tm_config::ConfigFile::default()
    };
    let mut state = tm_runtime::RuntimeState::from_targets(
        &config,
        &config.streamers,
        tm_domain::OffsetDateTime::UNIX_EPOCH,
    );
    state.streamers[0] = Streamer {
        username: String::from("tester"),
        channel_id: String::from("100"),
        ..Streamer::default()
    };
    let runtime = tm_runtime::spawn_runtime_state(state);
    let health = HealthTracker::default();
    health.register("presence-poll", Duration::from_secs(60));

    assert!(twitch.is_stream_live("100").await?);

    poll_presence_fallback(
        &runtime,
        &twitch,
        &runtime.state_snapshot().await?.streamers,
        &[0],
        &test_observability()?,
        &health,
    )
    .await;

    assert!(runtime.state_snapshot().await?.streamers[0].is_online);
    server.await??;
    Ok(())
}

#[tokio::test]
async fn presence_fallback_counts_one_failed_cycle_not_each_streamer() -> anyhow::Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let address = listener.local_addr()?;
    let server: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
        loop {
            let (mut stream, _) = match listener.accept().await {
                Ok(connection) => connection,
                Err(error) => return Err(error.into()),
            };
            read_http_request(&mut stream).await?;
            stream
                .write_all(
                    b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await?;
        }
    });
    let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
        reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?,
        "token",
        "ua",
        TwitchEndpoints {
            twitch_url: format!("http://{address}"),
            gql_url: format!("http://{address}/gql"),
            ..TwitchEndpoints::default()
        },
    ));
    let tracked_streamers = (0..9)
        .map(|index| Streamer {
            username: format!("streamer-{index}"),
            channel_id: format!("channel-{index}"),
            ..Streamer::default()
        })
        .collect::<Vec<_>>();
    let runtime = tm_runtime::spawn_runtime_state(tm_runtime::RuntimeState::from_targets(
        &tm_config::ConfigFile::default(),
        &[],
        tm_domain::OffsetDateTime::UNIX_EPOCH,
    ));
    let health = HealthTracker::default();
    health.register("presence-poll", Duration::from_secs(60));

    poll_presence_fallback(
        &runtime,
        &twitch,
        &tracked_streamers,
        &(0..tracked_streamers.len()).collect::<Vec<_>>(),
        &test_observability()?,
        &health,
    )
    .await;

    assert_eq!(health.task_consecutive_failures("presence-poll"), Some(1));
    server.abort();
    Ok(())
}
