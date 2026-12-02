use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{
    classify_pubsub_connection_result, configured_pubsub_classes, failed_pubsub_setup_report,
    handle_pubsub_message, pubsub_error_class, pubsub_event_topic_class, spawn_pubsub_event_task,
    spawn_pubsub_loop, PredictionPlacementJournal, PubSubConnectionOutcome, PubSubEventContext,
    PubSubTaskContext, QueuedRuntimeEffects, SupervisedPubSubEvent,
};
use tm_pubsub::{
    CommunityGoalKind, MinerEvent, PlaybackType, PredictionChannelKind, PredictionUserKind,
};

use crate::observability::{AppObservability, AppObservabilitySettings};
use crate::runtime_effects::RuntimeEffectContext;
use crate::status::HealthTracker;

fn test_observability() -> AppObservability {
    AppObservability::new(
        None,
        tm_observability::DiscordClient::new(Duration::from_secs(1)).unwrap(),
        AppObservabilitySettings::default(),
    )
}

fn test_runtime() -> tm_runtime::RuntimeHandle {
    tm_runtime::spawn_runtime_state(tm_runtime::RuntimeState::from_targets(
        &tm_config::ConfigFile::default(),
        &[],
        tm_domain::OffsetDateTime::UNIX_EPOCH,
    ))
}

fn test_effects(
    runtime: tm_runtime::RuntimeHandle,
    health: &HealthTracker,
) -> RuntimeEffectContext {
    RuntimeEffectContext::new(
        runtime,
        Arc::new(tm_twitch::TwitchClient::with_client_and_endpoints(
            reqwest::Client::new(),
            "token",
            "user-agent",
            tm_twitch::TwitchEndpoints::default(),
        )),
        String::from("viewer-1"),
        test_observability(),
        health.clone(),
    )
}

#[tokio::test]
async fn stopped_effect_worker_discards_queued_mutations() {
    let runtime = test_runtime();
    let context = test_effects(runtime.clone(), &HealthTracker::default());
    let (_stop_tx, stop) = tokio::sync::watch::channel(true);
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    sender
        .send(QueuedRuntimeEffects {
            enqueued_at: Instant::now(),
            effects: vec![tm_runtime::RuntimeEffect::ClaimBonus {
                channel_id: String::from("channel"),
                claim_id: String::from("claim"),
            }],
        })
        .await
        .unwrap();
    drop(sender);
    super::spawn_pubsub_effect_task(stop, context, receiver)
        .await
        .unwrap();
    assert_eq!(runtime.metrics_handle().snapshot().effects_started, 0);
}

fn error_cases() -> Vec<(tm_pubsub::PubSubError, &'static str)> {
    vec![
        (tm_pubsub::PubSubError::MissingUserId, "configuration"),
        (
            tm_pubsub::PubSubError::InvalidPayload(
                serde_json::from_str::<serde_json::Value>("not-json").unwrap_err(),
            ),
            "protocol",
        ),
        (
            tm_pubsub::PubSubError::InvalidText(String::from_utf8(vec![0xff]).unwrap_err()),
            "protocol",
        ),
        (tm_pubsub::PubSubError::Protocol("test"), "protocol"),
        (
            tm_pubsub::PubSubError::EventChannelClosed,
            "event-channel-closed",
        ),
        (tm_pubsub::PubSubError::ReconnectRequested, "reconnect"),
        (
            tm_pubsub::PubSubError::BadAuth {
                cookie_file: String::from("private-cookie"),
            },
            "bad-auth",
        ),
        (tm_pubsub::PubSubError::PongTimeout, "pong-timeout"),
        (tm_pubsub::PubSubError::ConnectTimeout, "connect-timeout"),
    ]
}

#[test]
fn requested_reconnect_is_counted_until_fresh_listen_acknowledgement() {
    let topics = vec![String::from("community-points-user-v1.viewer")];
    let result = Ok(Err(tm_pubsub::PubSubError::ReconnectRequested));

    let outcome = classify_pubsub_connection_result(&result, 1, &topics, 1);

    assert!(matches!(outcome, PubSubConnectionOutcome::Reconnect(_)));
}

#[test]
fn pubsub_error_classes_are_stable_and_payload_free() {
    for (error, expected) in error_cases() {
        assert_eq!(pubsub_error_class(&error), expected);
    }
}

#[test]
fn configured_topics_collapse_to_sorted_capability_classes() {
    let topics = vec![
        String::from("raid.100"),
        String::from("video-playback-by-id.100"),
        String::from("raid.101"),
        String::from("community-points-user-v1.user"),
    ];
    assert_eq!(
        configured_pubsub_classes(&topics),
        vec![
            String::from("points-user"),
            String::from("presence"),
            String::from("raid"),
        ]
    );
}

#[test]
fn every_transport_event_maps_to_its_health_topic_class() {
    let prediction = tm_domain::PredictionEvent {
        streamer: tm_domain::Streamer::default(),
        event_id: String::from("event"),
        title: String::from("test"),
        status: String::from("ACTIVE"),
        created_at: tm_domain::OffsetDateTime::UNIX_EPOCH,
        window_seconds: 30.0,
        outcomes: Vec::new(),
        decision: tm_domain::PredictionDecision::default(),
        bet_placed: false,
        bet_confirmed: false,
        result_type: String::new(),
        result_string: String::new(),
    };
    let events = [
        (
            MinerEvent::PointsEarned {
                channel_id: String::from("100"),
                earned: 1,
                reason: String::from("watch"),
                balance: 2,
                source_id: None,
            },
            "points-user",
        ),
        (
            MinerEvent::ClaimAvailable {
                channel_id: String::from("100"),
                claim_id: String::from("claim"),
            },
            "points-user",
        ),
        (
            MinerEvent::Playback {
                channel_id: String::from("100"),
                kind: PlaybackType::StreamUp,
            },
            "presence",
        ),
        (
            MinerEvent::Raid {
                channel_id: String::from("100"),
                raid_id: String::from("raid"),
                target_login: String::from("target"),
            },
            "raid",
        ),
        (
            MinerEvent::Moment {
                channel_id: String::from("100"),
                moment_id: String::from("moment"),
            },
            "moments",
        ),
        (
            MinerEvent::PredictionChannel {
                kind: PredictionChannelKind::EventCreated,
                event: Box::new(prediction.clone()),
                winning_outcome_id: None,
            },
            "prediction-channel",
        ),
        (
            MinerEvent::PredictionUser {
                event_id: String::from("event"),
                kind: PredictionUserKind::PredictionMade,
                result: None,
            },
            "prediction-user",
        ),
        (
            MinerEvent::CommunityGoal {
                channel_id: String::from("100"),
                kind: CommunityGoalKind::Created,
                goal: None,
                goal_id: None,
            },
            "community-goals",
        ),
    ];

    for (event, expected) in events {
        assert_eq!(pubsub_event_topic_class(&event), expected);
    }
}

#[test]
fn failed_setup_report_preserves_non_capacity_failure_shape() {
    let report = failed_pubsub_setup_report(&tm_pubsub::PubSubError::MissingUserId);
    assert_eq!(report.total_topics, 0);
    assert_eq!(report.capabilities.len(), 1);
    assert_eq!(report.capabilities[0].configured_topics, 1);
    assert_eq!(
        report.capabilities[0].failure_class.as_deref(),
        Some("configuration")
    );
}

#[tokio::test]
async fn connection_outcomes_distinguish_exit_and_reconnect_paths() {
    let topics = vec![String::from("raid.100")];
    let reconnect = classify_pubsub_connection_result(
        &Ok(Err(tm_pubsub::PubSubError::ReconnectRequested)),
        1,
        &topics,
        1,
    );
    assert!(matches!(reconnect, PubSubConnectionOutcome::Reconnect(_)));

    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let cancelled_task = task.await.expect_err("abort should produce a join error");
    assert!(matches!(
        classify_pubsub_connection_result(&Err(cancelled_task), 1, &topics, 1),
        PubSubConnectionOutcome::Exit
    ));
}

#[tokio::test]
async fn connection_loss_and_listen_ack_restore_pubsub_health_by_class() {
    let runtime = test_runtime();
    let observability = test_observability();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    health.record_pubsub_setup(tm_pubsub::PubSubSetupReport {
        connection_count: 1,
        total_topics: 2,
        capabilities: vec![
            tm_pubsub::PubSubCapabilityStatus {
                topic_class: String::from("points-user"),
                configured_topics: 1,
                acknowledged_topics: 1,
                last_message_unix: None,
                reconnects: 0,
                failure_class: None,
            },
            tm_pubsub::PubSubCapabilityStatus {
                topic_class: String::from("raid"),
                configured_topics: 1,
                acknowledged_topics: 1,
                last_message_unix: None,
                reconnects: 0,
                failure_class: None,
            },
        ],
    });
    let (effect_sender, _effects) = tokio::sync::mpsc::channel(1);

    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::ConnectionLost {
                acknowledged_by_class: HashMap::from([(String::from("points-user"), 1)]),
                configured_classes: vec![String::from("points-user"), String::from("raid")],
                failure_class: "connection-reset",
            },
        )
        .await
    );
    assert_eq!(health.task_consecutive_failures("pubsub"), Some(1));
    assert!(!health.pubsub_ready());

    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(
                tm_pubsub::PubSubConnectionEvent::ListenAcknowledged {
                    topic_class: String::from("points-user"),
                },
            ),
        )
        .await
    );
    assert!(!health.pubsub_ready());
    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(
                tm_pubsub::PubSubConnectionEvent::ListenAcknowledged {
                    topic_class: String::from("raid"),
                },
            ),
        )
        .await
    );
    assert!(health.pubsub_ready());
    assert_eq!(health.task_consecutive_failures("pubsub"), Some(0));

    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(tm_pubsub::PubSubConnectionEvent::ResponseError {
                nonce: Some(String::from("nonce")),
                topic_class: Some(String::from("raid")),
            }),
        )
        .await
    );
    assert_eq!(health.task_consecutive_failures("pubsub"), Some(1));
    assert_eq!(
        health.pubsub_snapshot().unwrap().capabilities[1]
            .failure_class
            .as_deref(),
        Some("listen-rejected")
    );
}

#[tokio::test]
async fn setup_failure_records_configuration_classification_and_report() {
    let runtime = test_runtime();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    let context = PubSubTaskContext {
        effects: test_effects(runtime, &health),
        auth_token: String::from("token"),
        user_id: String::new(),
        username: String::from("tester"),
        tracked_streamers: Vec::new(),
        drop_events: None,
    };
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(true);

    spawn_pubsub_loop(stop_rx, context)
        .await
        .expect("setup failure should be handled by the supervised task");

    assert_eq!(health.task_consecutive_failures("pubsub"), Some(1));
    let report = health
        .pubsub_snapshot()
        .expect("setup report should be recorded");
    assert_eq!(report.connection_count, 0);
    assert_eq!(report.total_topics, 0);
    assert_eq!(report.capabilities.len(), 1);
    assert_eq!(report.capabilities[0].configured_topics, 1);
    assert_eq!(
        report.capabilities[0].failure_class.as_deref(),
        Some("configuration")
    );
}

#[tokio::test]
async fn successful_setup_records_capabilities_before_stop_shutdown() {
    let runtime = test_runtime();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    let context = PubSubTaskContext {
        effects: test_effects(runtime, &health),
        auth_token: String::from("token"),
        user_id: String::from("viewer-1"),
        username: String::from("tester"),
        tracked_streamers: Vec::new(),
        drop_events: None,
    };
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(true);

    spawn_pubsub_loop(stop_rx, context)
        .await
        .expect("a pre-stopped transport should shut down cleanly");

    assert_eq!(health.task_consecutive_failures("pubsub"), Some(0));
    let report = health
        .pubsub_snapshot()
        .expect("setup report should be recorded");
    assert_eq!(report.connection_count, 1);
    assert_eq!(report.total_topics, 1);
    assert_eq!(report.capabilities.len(), 1);
    assert_eq!(report.capabilities[0].topic_class, "points-user");
    assert_eq!(report.capabilities[0].configured_topics, 1);
    assert_eq!(report.capabilities[0].acknowledged_topics, 0);
}

#[tokio::test]
async fn heartbeat_marks_ready_and_empty_effects_do_not_touch_closed_queues() {
    let runtime = test_runtime();
    let observability = test_observability();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    health.record_pubsub_setup(tm_pubsub::PubSubSetupReport {
        connection_count: 1,
        total_topics: 1,
        capabilities: vec![tm_pubsub::PubSubCapabilityStatus {
            topic_class: String::from("points-user"),
            configured_topics: 1,
            acknowledged_topics: 1,
            last_message_unix: None,
            reconnects: 0,
            failure_class: None,
        }],
    });
    let (effect_sender, effect_receiver) = tokio::sync::mpsc::channel(1);
    drop(effect_receiver);

    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(tm_pubsub::PubSubConnectionEvent::Heartbeat),
        )
        .await
    );
    assert_eq!(health.task_consecutive_failures("pubsub"), Some(0));

    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(tm_pubsub::PubSubConnectionEvent::Event(Box::new(
                MinerEvent::ClaimAvailable {
                    channel_id: String::from("unknown"),
                    claim_id: String::from("claim"),
                },
            ))),
        )
        .await
    );
}

#[tokio::test]
async fn response_error_without_topic_class_degrades_transport_without_capability_mutation() {
    let runtime = test_runtime();
    let observability = test_observability();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    health.record_pubsub_setup(tm_pubsub::PubSubSetupReport {
        connection_count: 1,
        total_topics: 1,
        capabilities: vec![tm_pubsub::PubSubCapabilityStatus {
            topic_class: String::from("points-user"),
            configured_topics: 1,
            acknowledged_topics: 0,
            last_message_unix: None,
            reconnects: 0,
            failure_class: None,
        }],
    });
    let (effect_sender, _effects) = tokio::sync::mpsc::channel(1);

    assert!(
        !handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(tm_pubsub::PubSubConnectionEvent::ResponseError {
                nonce: None,
                topic_class: None,
            }),
        )
        .await
    );
    assert_eq!(health.task_consecutive_failures("pubsub"), Some(1));
    assert_eq!(
        health.pubsub_snapshot().unwrap().capabilities[0]
            .failure_class
            .as_deref(),
        None
    );
}

#[tokio::test]
async fn closed_nonempty_effect_queue_stops_event_processing() {
    let config = tm_config::ConfigFile {
        streamers: vec![String::from("tester")],
        ..tm_config::ConfigFile::default()
    };
    let mut state =
        tm_runtime::RuntimeState::from_config(&config, tm_domain::OffsetDateTime::UNIX_EPOCH);
    state.streamers[0].channel_id = String::from("100");
    state.streamers[0].channel_points_enabled = Some(true);
    let runtime = tm_runtime::spawn_runtime_state(state);
    let observability = test_observability();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    let (effect_sender, effect_receiver) = tokio::sync::mpsc::channel(1);
    drop(effect_receiver);

    assert!(
        handle_pubsub_message(
            &runtime,
            &observability,
            &effect_sender,
            &health,
            SupervisedPubSubEvent::Transport(tm_pubsub::PubSubConnectionEvent::Event(Box::new(
                MinerEvent::ClaimAvailable {
                    channel_id: String::from("100"),
                    claim_id: String::from("claim"),
                }
            ),)),
        )
        .await
    );
}

#[tokio::test]
async fn full_effect_queue_can_be_stopped_without_waiting_for_capacity() {
    let config = tm_config::ConfigFile {
        streamers: vec![String::from("tester")],
        ..tm_config::ConfigFile::default()
    };
    let mut state =
        tm_runtime::RuntimeState::from_config(&config, tm_domain::OffsetDateTime::UNIX_EPOCH);
    state.streamers[0].channel_id = String::from("100");
    state.streamers[0].channel_points_enabled = Some(true);
    let runtime = tm_runtime::spawn_runtime_state(state);
    let observability = test_observability();
    let health = HealthTracker::default();
    health.register("pubsub", Duration::from_secs(60));
    let (effect_sender, mut effect_receiver) = tokio::sync::mpsc::channel(1);
    effect_sender
        .send(QueuedRuntimeEffects {
            enqueued_at: Instant::now(),
            effects: vec![tm_runtime::RuntimeEffect::ClaimBonus {
                channel_id: String::from("100"),
                claim_id: String::from("already-queued"),
            }],
        })
        .await
        .unwrap();
    let (prediction_sender, _prediction_receiver) = tokio::sync::mpsc::channel(1);
    let (event_sender, event_receiver) = tokio::sync::mpsc::channel(1);
    let (stop_sender, stop_receiver) = tokio::sync::watch::channel(false);
    let event_context = PubSubEventContext {
        runtime: runtime.clone(),
        observability,
        health,
        journal: PredictionPlacementJournal::memory(),
        account_id: String::from("test-account"),
        drop_events: None,
    };
    let task = spawn_pubsub_event_task(
        stop_receiver,
        event_context,
        event_receiver,
        effect_sender,
        prediction_sender,
    );
    event_sender
        .send(SupervisedPubSubEvent::Transport(
            tm_pubsub::PubSubConnectionEvent::Event(Box::new(MinerEvent::ClaimAvailable {
                channel_id: String::from("100"),
                claim_id: String::from("blocked"),
            })),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    stop_sender.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("full effect queue must observe shutdown")
        .expect("event task must shut down cleanly");
    assert!(effect_receiver.try_recv().is_ok());
}
