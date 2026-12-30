use super::{
    atomic_json_write, check_health, validate_status, validate_status_for_supervision,
    write_support_bundle, HealthTracker, NetworkStatus, RuntimeMetrics, RuntimeMetricsSnapshot,
    RuntimeStatus, StatusCounters, StatusReporter, TaskStatus, STATUS_FILE_NAME,
    STATUS_SCHEMA_VERSION,
};
use tm_observability::{init_tracing, LoggerSettings, TracingInitOptions};
use tm_twitch::{ClaimedDropReward, InventoryDrop, InventorySnapshot};

#[test]
fn ready_status_passes_health_check() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let health = HealthTracker::default();
    health.register("minute", std::time::Duration::from_secs(60));
    let reporter = StatusReporter::ready(
        directory.path(),
        health,
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    reporter.heartbeat()?;
    check_health(directory.path())?;
    assert!(directory.path().join(STATUS_FILE_NAME).is_file());
    Ok(())
}

#[test]
fn missing_status_fails_health_check() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    assert!(check_health(directory.path()).is_err());
    Ok(())
}

#[test]
fn journal_capacity_is_reported_without_identities_or_health_failure() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let journal = crate::prediction_journal::PredictionPlacementJournal::open(directory.path())?;
    let request = crate::prediction_journal::PredictionPlacementRequest {
        account_id: "private-account",
        channel_id: "private-channel",
        event_id: "private-event",
        choice: Some(0),
        outcome_id: "private-outcome",
        amount: 10,
        reserved_at_unix_seconds: 1,
    };
    assert!(journal.reserve(&request)?);
    let health = HealthTracker::default();
    health.set_journal(journal.clone());
    let reporter = StatusReporter::ready(
        directory.path(),
        health,
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    let (status, _) = reporter.publish_heartbeat()?;
    let serialized = serde_json::to_string(&status)?;
    assert!(!serialized.contains("private-"));
    let capacity = status
        .prediction_journal
        .ok_or_else(|| anyhow::anyhow!("missing journal capacity"))?;
    assert_eq!(capacity.unresolved_count, 1);
    assert_eq!(capacity.retained_count, 0);
    assert_eq!(
        capacity.bytes as u64,
        std::fs::metadata(directory.path().join("prediction-placements.json"))?.len()
    );
    let oversized = "x".repeat(256 * 1024);
    assert!(journal
        .reserve(&crate::prediction_journal::PredictionPlacementRequest {
            event_id: &oversized,
            ..request
        })
        .is_err());
    reporter.heartbeat()?;
    assert!(reporter
        .publish_heartbeat()?
        .0
        .prediction_journal
        .is_some_and(|capacity| capacity.capacity_blocked));
    journal.confirm(request.account_id, request.channel_id, request.event_id)?;
    reporter.heartbeat()?;
    let (status, _) = reporter.publish_heartbeat()?;
    assert_eq!(
        status
            .prediction_journal
            .map(|capacity| capacity.retained_count),
        Some(1)
    );
    Ok(())
}

#[test]
fn stale_or_repeatedly_failing_tasks_fail_health() {
    let mut status = RuntimeStatus {
        schema_version: STATUS_SCHEMA_VERSION,
        state: String::from("ready"),
        started_at_unix: 1,
        heartbeat_at_unix: 100,
        version: String::from("test"),
        revision: String::from("test"),
        target: String::from("test"),
        tasks: vec![TaskStatus {
            name: String::from("pubsub"),
            last_success_unix: 1,
            last_activity_unix: 100,
            consecutive_failures: 0,
            stale_after_seconds: 10,
            last_error_class: None,
        }],
        counters: StatusCounters::default(),
        watch_slots: Vec::new(),
        runtime_metrics: RuntimeMetricsSnapshot::default(),
        eventsub: None,
        pubsub: None,
        prediction_journal: None,
        earnings: crate::earnings::EarningsStatus::default(),
        config_reload: crate::reload::ConfigReloadStatus::default(),
        network: NetworkStatus::default(),
        drops_benched: Vec::new(),
        drop_diagnostics: None,
        integrity_helper: None,
        rewards: None,
        accounts: Vec::new(),
    };
    assert!(validate_status(&status, 100).is_err());
    assert!(validate_status_for_supervision(&status, 100).is_ok());
    status.tasks[0].last_success_unix = 100;
    status.tasks[0].consecutive_failures = 5;
    assert!(validate_status(&status, 100).is_err());
    assert!(validate_status_for_supervision(&status, 100).is_ok());
    status.tasks[0].last_activity_unix = 1;
    assert!(validate_status_for_supervision(&status, 100).is_err());
}

#[test]
fn reporter_publishes_degraded_task_state_before_returning_an_error() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let health = HealthTracker::default();
    health.register("pubsub", std::time::Duration::from_secs(60));
    let reporter = StatusReporter::ready(
        directory.path(),
        health.clone(),
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    for _ in 0..5 {
        health.failure("pubsub", "connection-error");
    }

    assert!(reporter.heartbeat().is_err());
    reporter.supervision_heartbeat()?;
    assert!(check_health(directory.path()).is_err());
    Ok(())
}

#[test]
fn activity_refreshes_supervision_without_hiding_failures() {
    let health = HealthTracker::default();
    health.register("eventsub", std::time::Duration::from_secs(60));
    health.failure("eventsub", "welcome-timeout");
    {
        let mut tasks = health.lock_tasks();
        match tasks.get_mut("eventsub") {
            Some(task) => task.last_activity_unix = 0,
            None => panic!("registered EventSub task must exist"),
        }
    }

    health.activity("eventsub");

    let Some(task) = health
        .snapshot()
        .into_iter()
        .find(|task| task.name == "eventsub")
    else {
        panic!("EventSub task must remain in the health snapshot");
    };
    assert!(task.last_activity_unix > 0);
    assert_eq!(task.consecutive_failures, 1);
    assert_eq!(task.last_error_class.as_deref(), Some("welcome-timeout"));
}

#[test]
fn watch_slot_health_does_not_share_failures_between_slots() {
    let health = HealthTracker::default();
    health.set_watch_selection(&[
        (0, 0, "channel-a", "broadcast-a", "watch-order"),
        (1, 1, "channel-b", "broadcast-b", "fair-rotation"),
    ]);
    for _ in 0..4 {
        health.watch_slot_failure(1, "watch-timeout");
    }
    health.watch_slot_success(0);

    let slots = health.watch_slots_snapshot();
    assert_eq!(slots[0].consecutive_failures, 0);
    assert_eq!(slots[1].consecutive_failures, 4);
    assert_eq!(slots[1].last_error_class.as_deref(), Some("watch-timeout"));
}

#[test]
fn watch_slot_health_resets_when_the_broadcast_changes() -> anyhow::Result<()> {
    let health = HealthTracker::default();
    health.set_watch_selection(&[(0, 0, "channel-a", "broadcast-a", "watch-order")]);
    health.watch_slot_success(0);
    health.watch_slot_failure(0, "watch-timeout");
    health.watch_slot_progress(0, super::WatchProgress::FirstCreditOverdue, Some(1_800));
    let serialized = serde_json::to_value(&health.watch_slots_snapshot()[0])?;
    assert_eq!(serialized["progress"], "first_credit_overdue");
    assert_eq!(serialized["progress_age_seconds"], 1_800);
    health.set_watch_selection(&[(0, 0, "channel-a", "broadcast-b", "watch-order")]);

    let slot = &health.watch_slots_snapshot()[0];
    assert!(slot.last_accepted_watch_unix.is_none());
    assert_eq!(slot.consecutive_failures, 0);
    assert!(slot.broadcast_key.as_deref().is_some());
    assert_eq!(slot.progress, super::WatchProgress::MeasurementUnavailable);
    assert_eq!(slot.progress_age_seconds, None);
    Ok(())
}

#[test]
fn watch_slot_health_does_not_copy_a_new_broadcast_when_a_channel_moves_slots() {
    let health = HealthTracker::default();
    health.set_watch_selection(&[(0, 0, "channel-a", "broadcast-a", "watch-order")]);
    health.watch_slot_success(0);
    health.watch_slot_failure(0, "watch-timeout");

    health.set_watch_selection(&[(1, 0, "channel-a", "broadcast-b", "fair-rotation")]);

    let slots = health.watch_slots_snapshot();
    assert_eq!(slots[1].consecutive_failures, 0);
    assert!(slots[1].last_accepted_watch_unix.is_none());
    assert!(slots[1].last_server_confirmed_points_unix.is_none());
    assert!(slots[1].last_context_observed_unix.is_none());
}

#[test]
fn drop_progress_covers_current_inventory_without_historical_growth() {
    let health = HealthTracker::default();
    let mut inventory = InventorySnapshot {
        drops: (0..40)
            .map(|index| InventoryDrop {
                id: format!("drop-{index}"),
                current_minutes_watched: 1,
                required_minutes_watched: 60,
                ..Default::default()
            })
            .collect(),
        ..InventorySnapshot::default()
    };
    health.record_drop_inventory(&inventory);
    assert_eq!(health.counters_snapshot().drop_progress.len(), 40);
    inventory.drops[0].current_minutes_watched = 2;
    health.record_drop_inventory(&inventory);
    let progress = health.counters_snapshot().drop_progress;
    assert!(progress[0].last_progress_increase_unix.is_some());
    assert_ne!(progress[0].drop_key, "drop-0");
    assert!(progress.iter().all(|entry| entry.observed_at_unix > 0));
    inventory.drops.truncate(1);
    health.record_drop_inventory(&inventory);
    assert_eq!(health.counters_snapshot().drop_progress.len(), 1);
    health.record_drop_inventory(&InventorySnapshot::default());
    assert!(health.counters_snapshot().drop_progress.is_empty());
}

#[test]
fn removed_drop_requires_fresh_awards_for_every_exact_benefit() -> anyhow::Result<()> {
    let drop = InventoryDrop {
        id: "drop".into(),
        campaign_id: "campaign".into(),
        benefit_ids: vec!["one".into(), "two".into()],
        current_minutes_watched: 59,
        required_minutes_watched: 60,
        ..InventoryDrop::default()
    };
    let award = ClaimedDropReward {
        campaign_id: "campaign".into(),
        benefit_id: "one".into(),
        earned_at: tm_domain::OffsetDateTime::from_unix_timestamp(101)?,
    };
    let second = ClaimedDropReward {
        benefit_id: "two".into(),
        ..award.clone()
    };
    let cases = [
        (vec![], false),
        (vec![award.clone()], false),
        (
            vec![
                award.clone(),
                ClaimedDropReward {
                    campaign_id: "other".into(),
                    ..second.clone()
                },
            ],
            false,
        ),
        (
            vec![
                award.clone(),
                ClaimedDropReward {
                    benefit_id: "other".into(),
                    ..second.clone()
                },
            ],
            false,
        ),
        (
            vec![
                award.clone(),
                ClaimedDropReward {
                    earned_at: tm_domain::OffsetDateTime::from_unix_timestamp(99)?,
                    ..second.clone()
                },
            ],
            false,
        ),
        (
            vec![
                award.clone(),
                ClaimedDropReward {
                    earned_at: tm_domain::OffsetDateTime::now_utc()
                        + std::time::Duration::from_secs(3600),
                    ..second.clone()
                },
            ],
            false,
        ),
        (vec![award, second], true),
    ];
    for (claimed_rewards, expected) in cases {
        let health = HealthTracker::default();
        health.record_drop_progress(&drop);
        health
            .counters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drop_progress[0]
            .observed_at_unix = 100;
        let inventory = InventorySnapshot {
            claimed_rewards,
            ..InventorySnapshot::default()
        };
        health.record_drop_inventory(&inventory);
        let retained = health.counters_snapshot().drop_progress;
        assert_eq!(!retained.is_empty(), expected);
        if expected {
            assert!(retained[0].is_claimed);
            assert_eq!(retained[0].current_minutes_watched, 59);
            health.record_drop_inventory(&inventory);
            assert!(health.counters_snapshot().drop_progress[0].is_claimed);
            health.record_drop_inventory(&InventorySnapshot::default());
            assert!(health.counters_snapshot().drop_progress.is_empty());
        }
    }
    let health = HealthTracker::default();
    health.record_drop_progress(&InventoryDrop {
        benefit_ids: vec![],
        ..drop
    });
    health.record_drop_inventory(&InventorySnapshot::default());
    assert!(health.counters_snapshot().drop_progress.is_empty());
    Ok(())
}

#[test]
fn drop_identity_survives_claim_id_and_stale_inventory() {
    let health = HealthTracker::default();
    let mut drop = InventoryDrop {
        id: "reward-id".into(),
        campaign_id: "campaign-id".into(),
        current_minutes_watched: 10,
        required_minutes_watched: 30,
        ..Default::default()
    };
    health.record_drop_progress(&drop);
    drop.current_minutes_watched = 30;
    drop.drop_instance_id = "private-claim-id".into();
    drop.is_claimed = true;
    health.record_drop_progress(&drop);
    drop.is_claimed = false;
    health.record_drop_progress(&drop);
    let entries = health.counters_snapshot().drop_progress;
    assert_eq!(entries.len(), 1);
    assert!(entries[0].is_claimed);
    assert!(entries[0].last_progress_increase_unix.is_some());
    assert!(!entries[0].drop_key.contains("private-claim-id"));
}

#[test]
fn drop_progress_keeps_confirmed_increase_timestamp() {
    let health = HealthTracker::default();
    let mut drop = InventoryDrop {
        drop_instance_id: String::from("private-drop"),
        reward_name: String::from("reward"),
        campaign_name: String::from("campaign"),
        current_minutes_watched: 10,
        required_minutes_watched: 60,
        is_claimed: false,
        ..InventoryDrop::default()
    };
    health.record_drop_progress(&drop);
    assert!(health.counters_snapshot().drop_progress[0]
        .last_progress_increase_unix
        .is_none());
    drop.current_minutes_watched = 11;
    health.record_drop_progress(&drop);
    let first_increase = health.counters_snapshot().drop_progress[0].last_progress_increase_unix;
    assert!(first_increase.is_some());
    drop.current_minutes_watched = 9;
    health.record_drop_progress(&drop);
    assert_eq!(
        health.counters_snapshot().drop_progress[0].last_progress_increase_unix,
        first_increase
    );
}

#[test]
fn drop_progress_records_optional_game_name() -> anyhow::Result<()> {
    let health = HealthTracker::default();
    health.record_drop_progress(&InventoryDrop {
        drop_instance_id: String::from("drop-with-game"),
        reward_name: String::from("Drop 1"),
        campaign_name: String::from("Festive Token Store"),
        game_name: String::from("World of Tanks"),
        current_minutes_watched: 45,
        required_minutes_watched: 180,
        is_claimed: false,
        ..InventoryDrop::default()
    });
    health.record_drop_progress(&InventoryDrop {
        drop_instance_id: String::from("drop-no-game"),
        reward_name: String::from("Drop 2"),
        campaign_name: String::from("Legacy Campaign"),
        current_minutes_watched: 10,
        required_minutes_watched: 60,
        is_claimed: false,
        ..InventoryDrop::default()
    });

    let serialized = serde_json::to_value(health.counters_snapshot().drop_progress)?;
    let entries = serialized
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("drop_progress did not serialize as a JSON array"))?;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["game_name"], "World of Tanks");
    assert!(
        entries[1].get("game_name").is_none(),
        "empty game_name should be omitted for backward compatibility"
    );
    Ok(())
}

#[test]
fn status_counters_are_bounded_and_redacted() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let health = HealthTracker::default();
    health.record_claim();
    health.record_bet();
    health.record_refresh();
    health.failure("eventsub", "connection-reset");
    let reporter = StatusReporter::ready(
        directory.path(),
        health,
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    reporter.heartbeat()?;
    let status = std::fs::read_to_string(directory.path().join(STATUS_FILE_NAME))?;
    assert!(status.contains("\"claims\": 1"));
    assert!(status.contains("\"bets\": 1"));
    assert!(status.contains("connection-reset"));
    assert!(!status.contains("auth-token"));
    Ok(())
}

#[test]
fn status_tracks_pubsub_capability_without_topic_identifiers() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let health = HealthTracker::default();
    health.record_pubsub_setup(tm_pubsub::PubSubSetupReport {
        connection_count: 1,
        total_topics: 1,
        capabilities: vec![tm_pubsub::PubSubCapabilityStatus {
            topic_class: String::from("prediction-channel"),
            configured_topics: 1,
            acknowledged_topics: 0,
            last_message_unix: None,
            reconnects: 0,
            failure_class: None,
        }],
    });
    assert!(health.record_pubsub_acknowledgement("prediction-channel"));
    health.record_pubsub_message("prediction-channel");
    health.record_pubsub_disconnect("prediction-channel", 1, "connection-reset");
    assert!(!health.pubsub_ready());
    let degraded_reporter = StatusReporter::ready(
        directory.path(),
        health.clone(),
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    assert!(degraded_reporter.heartbeat().is_err());
    degraded_reporter.supervision_heartbeat()?;
    let degraded = std::fs::read_to_string(directory.path().join(STATUS_FILE_NAME))?;
    assert!(degraded.contains("connection-reset"));
    assert!(degraded.contains("\"acknowledged_topics\": 0"));

    assert!(health.record_pubsub_acknowledgement("prediction-channel"));
    let reporter = StatusReporter::ready(
        directory.path(),
        health,
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    reporter.heartbeat()?;

    let status = std::fs::read_to_string(directory.path().join(STATUS_FILE_NAME))?;
    assert!(status.contains("prediction-channel"));
    assert!(status.contains("\"acknowledged_topics\": 1"));
    assert!(status.contains("\"last_message_unix\":"));
    assert!(status.contains("\"reconnects\": 1"));
    assert!(!status.contains("channel-456"));
    assert!(!status.contains("auth-token"));
    Ok(())
}

#[test]
fn pubsub_failure_clears_only_after_every_disconnected_topic_is_reacknowledged() {
    let health = HealthTracker::default();
    health.record_pubsub_setup(tm_pubsub::PubSubSetupReport {
        connection_count: 1,
        total_topics: 2,
        capabilities: vec![tm_pubsub::PubSubCapabilityStatus {
            topic_class: String::from("prediction-channel"),
            configured_topics: 2,
            acknowledged_topics: 0,
            last_message_unix: None,
            reconnects: 0,
            failure_class: None,
        }],
    });

    assert!(!health.record_pubsub_acknowledgement("prediction-channel"));
    assert!(health.record_pubsub_acknowledgement("prediction-channel"));
    health.record_pubsub_disconnect("prediction-channel", 2, "connection-reset");
    assert!(!health.pubsub_ready());
    assert!(!health.record_pubsub_acknowledgement("prediction-channel"));
    assert!(health.record_pubsub_acknowledgement("prediction-channel"));
}

#[test]
fn status_atomic_write_replaces_files_and_cleans_failed_temporary_files() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join(STATUS_FILE_NAME);
    atomic_json_write(&path, &serde_json::json!({"old": true}))?;
    atomic_json_write(&path, &serde_json::json!({"new": true}))?;
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    assert_eq!(value["new"], true);

    let target_directory = directory.path().join("directory-target.json");
    std::fs::create_dir_all(&target_directory)?;
    assert!(atomic_json_write(&target_directory, &serde_json::json!({})).is_err());
    let temporary = directory
        .path()
        .join(format!(".directory-target.json.{}.tmp", std::process::id()));
    assert!(!temporary.exists());
    Ok(())
}

#[test]
fn privacy_canaries_do_not_escape_anonymized_outputs() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let markers = [
        "CANARY_USERNAME",
        "CANARY_CHANNEL_ID",
        "CANARY_BALANCE",
        "CANARY_AUTH_TOKEN",
        "CANARY_COOKIE",
        "CANARY_WEBHOOK",
        "CANARY_FILESYSTEM_PATH",
        "CANARY_CHAT_MESSAGE",
        "CANARY_RAW_PAYLOAD",
    ];
    init_tracing(&TracingInitOptions {
        settings: LoggerSettings {
            save: true,
            anonymize_logs: true,
            ..LoggerSettings::default()
        },
        base_dir: directory.path().to_path_buf(),
        username: markers[0].to_string(),
        timezone: None,
    })?;
    tracing::info!(
        operation = "privacy-canary",
        channel_id = markers[1],
        balance = markers[2],
        auth_token = markers[3],
        cookie = markers[4],
        webhook = markers[5],
        filesystem_path = markers[6],
        chat_message = markers[7],
        raw_payload = markers[8],
        "privacy canary"
    );
    std::fs::write(
        directory.path().join("config.json"),
        format!(r#"{{"private_config":"{}"}}"#, markers[3]),
    )?;
    std::fs::create_dir_all(directory.path().join("cookies"))?;
    std::fs::write(directory.path().join("cookies/fixture.json"), markers[4])?;
    std::fs::write(
        directory.path().join("log/fixture.log"),
        format!("Authorization: {}\n{}", markers[3], markers[5]),
    )?;
    let reporter = StatusReporter::ready(
        directory.path(),
        HealthTracker::default(),
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    reporter.heartbeat()?;
    let status_path = directory.path().join(STATUS_FILE_NAME);
    let log = std::fs::read_to_string(directory.path().join("log/miner.log"))?;
    let status = std::fs::read_to_string(&status_path)?;

    let destination = directory.path().join("support.json");
    write_support_bundle(directory.path(), &destination)?;
    let bundle = std::fs::read_to_string(destination)?;
    for marker in markers {
        assert!(!log.contains(marker));
        assert!(!status.contains(marker));
        assert!(!bundle.contains(marker));
    }
    assert!(!bundle.contains("Authorization"));
    assert!(!bundle.contains("raw_twitch_response"));
    assert!(bundle.contains("config_size_bytes"));
    assert!(bundle.contains("cookie_file_count"));
    assert!(bundle.contains("log_file_count"));
    Ok(())
}

#[test]
fn status_and_support_bundle_show_only_whether_and_how_a_proxy_is_used() -> anyhow::Result<()> {
    let proxy = "socks5h://proxy-user:proxy-secret@proxy-host.invalid:1080";
    let policy = tm_net::NetworkPolicy::from_setting(proxy)?;
    let directory = tempfile::tempdir()?;
    let health = HealthTracker::default();
    health.set_network(&policy);
    let reporter = StatusReporter::ready(
        directory.path(),
        health,
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    reporter.heartbeat()?;

    let status: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.path().join(STATUS_FILE_NAME))?)?;
    assert_eq!(
        status["network"],
        serde_json::json!({"proxy_in_use": true, "proxy_scheme": "socks5h"})
    );
    let destination = directory.path().join("support.json");
    write_support_bundle(directory.path(), &destination)?;
    let bundle = std::fs::read_to_string(destination)?;
    for text in [
        std::fs::read_to_string(directory.path().join(STATUS_FILE_NAME))?,
        bundle,
    ] {
        for secret in ["proxy-user", "proxy-secret", "proxy-host", "1080"] {
            assert!(!text.contains(secret), "{secret} leaked");
        }
        assert!(text.contains("socks5h"));
    }
    Ok(())
}

#[test]
fn a_direct_connection_and_older_status_files_report_no_proxy() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let reporter = StatusReporter::ready(
        directory.path(),
        HealthTracker::default(),
        std::sync::Arc::new(RuntimeMetrics::default()),
    )?;
    reporter.heartbeat()?;
    let path = directory.path().join(STATUS_FILE_NAME);
    let mut status: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    assert_eq!(
        status["network"],
        serde_json::json!({"proxy_in_use": false, "proxy_scheme": null})
    );

    status
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("status is not an object"))?
        .remove("network");
    std::fs::write(&path, serde_json::to_vec(&status)?)?;
    let parsed = super::read_status(&path)?;
    assert_eq!(parsed.network, NetworkStatus::default());
    assert_eq!(status["schema_version"], STATUS_SCHEMA_VERSION);
    Ok(())
}
