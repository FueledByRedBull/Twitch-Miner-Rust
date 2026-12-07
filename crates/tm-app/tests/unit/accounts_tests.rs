#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::time::Duration;

use clap::Parser;
use tm_config::AppPaths;
use tm_pubsub::{EventSubSetupReport, PubSubCapabilityStatus, PubSubSetupReport};

use super::*;
use crate::status::{validate_status, TaskStatus};
use crate::{build_check_config_report, Cli};

fn ready_child_status(
    now: u64,
    claims: u64,
    eventsub_active: usize,
    pubsub_ack: usize,
) -> RuntimeStatus {
    RuntimeStatus {
        schema_version: STATUS_SCHEMA_VERSION,
        state: String::from("ready"),
        started_at_unix: now - 100,
        heartbeat_at_unix: now,
        version: String::from("0.4.0"),
        revision: String::from("abc1234"),
        target: String::from("test"),
        tasks: vec![TaskStatus {
            name: String::from("eventsub"),
            last_success_unix: now,
            last_activity_unix: now,
            consecutive_failures: 0,
            stale_after_seconds: 600,
            last_error_class: None,
        }],
        counters: StatusCounters {
            claims,
            bets: 1,
            reconnects: 2,
            successful_refreshes: 3,
            ..StatusCounters::default()
        },
        watch_slots: Vec::new(),
        runtime_metrics: RuntimeMetricsSnapshot {
            processed_events: 10,
            max_queue_depth: 4,
            ..RuntimeMetricsSnapshot::default()
        },
        eventsub: Some(EventSubSetupReport {
            planned_subscriptions: 2,
            active_subscriptions: eventsub_active,
            failed_subscriptions: 0,
            overflow_streamers: 0,
            total_cost: 2,
            max_total_cost: 10,
            verified: true,
            capabilities: Vec::new(),
        }),
        pubsub: Some(PubSubSetupReport {
            connection_count: 1,
            total_topics: 3,
            capabilities: vec![PubSubCapabilityStatus {
                topic_class: String::from("community-points"),
                configured_topics: 3,
                acknowledged_topics: pubsub_ack,
                last_message_unix: Some(now),
                reconnects: 1,
                failure_class: None,
            }],
        }),
        prediction_journal: None,
        earnings: EarningsStatus {
            session_points: Some(500),
            today_points: Some(1200),
            ..EarningsStatus::default()
        },
        config_reload: ConfigReloadStatus::default(),
        network: NetworkStatus {
            proxy_in_use: false,
            proxy_scheme: None,
        },
        drops_benched: Vec::new(),
        drop_diagnostics: None,
        integrity_helper: None,
        rewards: None,
        accounts: Vec::new(),
    }
}

#[test]
fn restart_backoff_doubles_and_caps_at_thirty_minutes() {
    assert_eq!(restart_backoff(1), Duration::from_secs(30));
    assert_eq!(restart_backoff(2), Duration::from_secs(60));
    assert_eq!(restart_backoff(3), Duration::from_secs(120));
    assert_eq!(restart_backoff(4), Duration::from_secs(240));
    assert_eq!(restart_backoff(8), Duration::from_secs(1800));
    assert_eq!(restart_backoff(100), Duration::from_secs(1800));
}

#[test]
fn merge_aggregate_status_sums_transports_counters_and_prefixes_tasks() {
    let now = 1_700_000_000;
    let main_sup = AccountSupervisorSnapshot {
        state: String::from("ready"),
        restarts: 0,
        restarting_since_unix: None,
        last_exit_class: None,
    };
    let alt_sup = AccountSupervisorSnapshot {
        state: String::from("ready"),
        restarts: 1,
        restarting_since_unix: None,
        last_exit_class: None,
    };
    let main_child = ready_child_status(now, 4, 2, 3);
    let alt_child = ready_child_status(now, 6, 2, 3);

    let merged = merge_aggregate_status(
        now - 200,
        now,
        &[
            ("main", &main_sup, Some(&main_child)),
            ("alt", &alt_sup, Some(&alt_child)),
        ],
    );

    assert_eq!(merged.state, "ready");
    assert_eq!(merged.accounts.len(), 2);
    assert_eq!(merged.counters.claims, 10);
    assert_eq!(merged.counters.bets, 2);
    assert_eq!(merged.earnings.session_points, Some(1000));
    assert_eq!(merged.earnings.today_points, Some(2400));
    let task_names: Vec<&str> = merged.tasks.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(task_names, vec!["main/eventsub", "alt/eventsub"]);
    let es = merged.eventsub.as_ref().unwrap();
    assert_eq!(es.planned_subscriptions, 4);
    assert_eq!(es.active_subscriptions, 4);
    assert!(es.verified);
    let ps = merged.pubsub.as_ref().unwrap();
    assert_eq!(ps.connection_count, 2);
    assert_eq!(ps.total_topics, 6);
    assert_eq!(ps.capabilities[0].configured_topics, 6);
    assert_eq!(ps.capabilities[0].acknowledged_topics, 6);
    assert!(validate_status(&merged, now).is_ok());
}

#[test]
fn multi_account_health_tolerates_brief_single_account_restart_but_fails_after_15_minutes() {
    let now = 1_700_000_000;
    let main_sup = AccountSupervisorSnapshot {
        state: String::from("ready"),
        restarts: 0,
        restarting_since_unix: None,
        last_exit_class: None,
    };
    let mut alt_sup = AccountSupervisorSnapshot {
        state: String::from("restarting"),
        restarts: 1,
        restarting_since_unix: Some(now - 300),
        last_exit_class: Some(String::from("auth")),
    };
    let main_child = ready_child_status(now, 4, 2, 3);
    let stale_alt_child = ready_child_status(now - 7200, 1, 2, 3);

    let brief = merge_aggregate_status(
        now - 1000,
        now,
        &[
            ("main", &main_sup, Some(&main_child)),
            ("alt", &alt_sup, Some(&stale_alt_child)),
        ],
    );
    assert_eq!(brief.state, "degraded");
    assert_eq!(brief.tasks.len(), 1);
    assert!(validate_status(&brief, now).is_ok());

    alt_sup.restarting_since_unix = Some(now - 901);
    let prolonged = merge_aggregate_status(
        now - 2000,
        now,
        &[
            ("main", &main_sup, Some(&main_child)),
            ("alt", &alt_sup, None),
        ],
    );
    assert!(validate_status(&prolonged, now).is_err());

    // If no account is ready at all, health fails immediately.
    let all_down = merge_aggregate_status(now - 1000, now, &[("alt", &alt_sup, None)]);
    assert!(validate_status(&all_down, now).is_err());
}

#[test]
fn account_cli_flag_matrix_enforces_allowed_targets() {
    for allowed in [
        ["tm-app", "--status", "--account", "main"],
        ["tm-app", "--health", "--account", "main"],
        ["tm-app", "--auth-status", "--account", "main"],
        ["tm-app", "--decrypt-session", "--account", "main"],
        ["tm-app", "--import-token", "--account", "main"],
        ["tm-app", "--earnings", "--account", "main"],
    ] {
        let parsed = Cli::try_parse_from(allowed);
        assert!(parsed.is_ok(), "expected allowed args {allowed:?} to parse");
        assert_eq!(parsed.unwrap().account.as_deref(), Some("main"));
    }

    // --account without one of the target commands must fail clap validation.
    assert!(Cli::try_parse_from(["tm-app", "--account", "main"]).is_err());
    assert!(Cli::try_parse_from(["tm-app", "--check-config", "--account", "main"]).is_err());
    assert!(Cli::try_parse_from(["tm-app", "--canary", "--account", "main"]).is_err());
}

#[test]
fn check_config_multi_account_validates_root_and_children_and_rejects_nesting() {
    let dir = tempfile::tempdir().unwrap();
    let paths = AppPaths {
        work_dir: dir.path().to_path_buf(),
        config_path: dir.path().join("config.json"),
    };
    fs::write(
        &paths.config_path,
        r#"{"config_schema_version":1,"accounts":["main","alt"],"streamers":["ignored_ch"]}"#,
    )
    .unwrap();
    let main_dir = paths.account("main").work_dir;
    let alt_dir = paths.account("alt").work_dir;
    fs::create_dir_all(&main_dir).unwrap();
    fs::create_dir_all(&alt_dir).unwrap();
    fs::write(
        main_dir.join("config.json"),
        r#"{"config_schema_version":1,"username":"alice"}"#,
    )
    .unwrap();
    fs::write(
        alt_dir.join("config.json"),
        r#"{"config_schema_version":1,"username":"bob"}"#,
    )
    .unwrap();

    let report = build_check_config_report(&paths).unwrap();
    assert_eq!(report["valid"], true);
    assert_eq!(report["schema_version"], 1);
    assert!(report["migration_required"].is_boolean());
    assert_eq!(report["accounts"].as_array().unwrap().len(), 2);
    assert!(report["warnings"][0]
        .as_str()
        .unwrap()
        .contains("streamers"));

    // Nested accounts inside an account config must fail.
    fs::write(
        alt_dir.join("config.json"),
        r#"{"config_schema_version":1,"accounts":["nested"]}"#,
    )
    .unwrap();
    let bad = build_check_config_report(&paths).unwrap();
    assert_eq!(bad["valid"], false);
    assert_eq!(bad["accounts"][1]["valid"], false);
    assert!(bad["accounts"][1]["error"]
        .as_str()
        .unwrap()
        .contains("nested"));
}
