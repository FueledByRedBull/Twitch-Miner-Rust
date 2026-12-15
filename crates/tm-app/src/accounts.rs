//! Opt-in in-process multi-account supervisor (`config.accounts`).
//!
//! Each configured account runs in complete directory isolation under
//! `<work_dir>/accounts/<id>/` with its own config, cookies, auto-generated
//! `session.key`, proxy policy, ledger, caches, and status file. The supervisor
//! isolates crashes and reauthorizations per account and publishes an aggregate
//! `runtime-status.json` at the root work directory.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant as StdInstant};

use anyhow::{anyhow, Result};
use tm_auth::KeyAccess;
use tm_config::{load_or_create_config, AppPaths, ConfigFile};
use tm_pubsub::{EventSubSetupReport, PubSubCapabilityStatus, PubSubSetupReport};
use tm_runtime::RuntimeMetricsSnapshot;
use tracing::Instrument;

use crate::bootstrap::{load_session_key_for, validate_account_config, LoadedConfig};
use crate::earnings::EarningsStatus;
use crate::reload::ConfigReloadStatus;
use crate::shutdown::wait_for_shutdown_signal;
use crate::status::{
    anonymized_key, atomic_json_write, read_status, unix_now, unix_now_infallible, AccountSummary,
    NetworkStatus, RuntimeStatus, StatusCounters, MAX_COUNTER_VALUE, STATUS_FILE_NAME,
    STATUS_SCHEMA_VERSION,
};
use crate::utilities::{lock, stopped};
use crate::{build_info, prepare_miner_for_account, run_prepared_miner_with_shutdown};

const RESTART_BACKOFF_BASE_SECONDS: u64 = 30;
const RESTART_BACKOFF_MAX_SECONDS: u64 = 30 * 60;
pub(crate) const HEALTHY_RESET_AFTER: Duration = Duration::from_secs(60 * 60);
pub(crate) const AGGREGATE_PUBLISH_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const AGGREGATE_CACHE_TTL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AccountSupervisorSnapshot {
    pub(crate) state: String,
    pub(crate) restarts: u64,
    pub(crate) restarting_since_unix: Option<u64>,
    pub(crate) last_exit_class: Option<String>,
}

impl Default for AccountSupervisorSnapshot {
    fn default() -> Self {
        Self {
            state: String::from("starting"),
            restarts: 0,
            restarting_since_unix: None,
            last_exit_class: None,
        }
    }
}

/// Exponential restart backoff: 30s -> 60s -> 120s -> ... capped at 30 minutes.
#[must_use]
pub(crate) fn restart_backoff(consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(10);
    let secs = RESTART_BACKOFF_BASE_SECONDS
        .saturating_mul(1_u64 << shift)
        .min(RESTART_BACKOFF_MAX_SECONDS);
    Duration::from_secs(secs)
}

/// Returns per-account mining keys set to non-default values in a multi-account
/// root config so `--check-config` can warn that they are ignored.
#[must_use]
pub(crate) fn ignored_root_mining_keys(config: &ConfigFile) -> Vec<&'static str> {
    let defaults = ConfigFile::default();
    let mut ignored = Vec::new();
    if !config.streamers.is_empty() {
        ignored.push("streamers");
    }
    if config.proxy != defaults.proxy {
        ignored.push("proxy");
    }
    if config.discord != defaults.discord {
        ignored.push("discord");
    }
    if config.webhook != defaults.webhook {
        ignored.push("webhook");
    }
    if config.drop_preferences != defaults.drop_preferences {
        ignored.push("drop_preferences");
    }
    if config.integrity_helper != defaults.integrity_helper {
        ignored.push("integrity_helper");
    }
    if config.track_rewards != defaults.track_rewards {
        ignored.push("track_rewards");
    }
    if config.steer_rewards != defaults.steer_rewards {
        ignored.push("steer_rewards");
    }
    ignored
}

#[allow(clippy::too_many_lines)]
#[must_use]
pub(crate) fn merge_aggregate_status(
    started_at_unix: u64,
    now: u64,
    accounts: &[(&str, &AccountSupervisorSnapshot, Option<&RuntimeStatus>)],
) -> RuntimeStatus {
    let mut all_ready = !accounts.is_empty();
    let mut tasks = Vec::new();
    let mut counters = StatusCounters::default();
    let mut runtime_metrics = RuntimeMetricsSnapshot::default();
    let mut earnings = EarningsStatus::default();
    let mut session_points_sum: Option<i64> = None;
    let mut today_points_sum: Option<i64> = None;
    let mut eventsub_sum: Option<EventSubSetupReport> = None;
    let mut pubsub_sum: Option<PubSubSetupReport> = None;
    let mut pubsub_caps: BTreeMap<String, PubSubCapabilityStatus> = BTreeMap::new();
    let mut summaries = Vec::with_capacity(accounts.len());
    let mut any_proxy = false;
    let mut proxy_scheme = None;

    for (id, sup, child) in accounts {
        let child_ready =
            sup.state == "ready" && child.is_some_and(|status| status.state == "ready");
        if !child_ready {
            all_ready = false;
        }
        summaries.push(AccountSummary {
            id: (*id).to_string(),
            state: sup.state.clone(),
            heartbeat_at_unix: child.map(|status| status.heartbeat_at_unix),
            restarts: sup.restarts,
            restarting_since_unix: sup.restarting_since_unix,
            last_exit_class: sup.last_exit_class.clone(),
        });

        let Some(status) = child.filter(|_| sup.state == "ready") else {
            continue;
        };

        for task in &status.tasks {
            let mut prefixed = task.clone();
            prefixed.name = format!("{id}/{}", task.name);
            tasks.push(prefixed);
        }

        counters.claims = counters
            .claims
            .saturating_add(status.counters.claims)
            .min(MAX_COUNTER_VALUE);
        counters.bets = counters
            .bets
            .saturating_add(status.counters.bets)
            .min(MAX_COUNTER_VALUE);
        counters.reconnects = counters
            .reconnects
            .saturating_add(status.counters.reconnects)
            .min(MAX_COUNTER_VALUE);
        counters.successful_refreshes = counters
            .successful_refreshes
            .saturating_add(status.counters.successful_refreshes)
            .min(MAX_COUNTER_VALUE);
        counters.playback_full_preflights = counters
            .playback_full_preflights
            .saturating_add(status.counters.playback_full_preflights)
            .min(MAX_COUNTER_VALUE);
        counters.playback_cached_ticks = counters
            .playback_cached_ticks
            .saturating_add(status.counters.playback_cached_ticks)
            .min(MAX_COUNTER_VALUE);
        if status.counters.last_error_class.is_some() {
            counters
                .last_error_class
                .clone_from(&status.counters.last_error_class);
        }

        runtime_metrics.processed_events = runtime_metrics
            .processed_events
            .saturating_add(status.runtime_metrics.processed_events);
        runtime_metrics.total_command_wait_micros = runtime_metrics
            .total_command_wait_micros
            .saturating_add(status.runtime_metrics.total_command_wait_micros);
        runtime_metrics.max_queue_depth = runtime_metrics
            .max_queue_depth
            .max(status.runtime_metrics.max_queue_depth);
        runtime_metrics.transport_events = runtime_metrics
            .transport_events
            .saturating_add(status.runtime_metrics.transport_events);
        runtime_metrics.total_transport_latency_micros = runtime_metrics
            .total_transport_latency_micros
            .saturating_add(status.runtime_metrics.total_transport_latency_micros);
        runtime_metrics.effects_started = runtime_metrics
            .effects_started
            .saturating_add(status.runtime_metrics.effects_started);
        runtime_metrics.total_effect_queue_latency_micros = runtime_metrics
            .total_effect_queue_latency_micros
            .saturating_add(status.runtime_metrics.total_effect_queue_latency_micros);

        if let Some(points) = status.earnings.session_points {
            session_points_sum = Some(session_points_sum.unwrap_or(0).saturating_add(points));
        }
        if let Some(points) = status.earnings.today_points {
            today_points_sum = Some(today_points_sum.unwrap_or(0).saturating_add(points));
        }
        earnings.ledger_dropped_writes = earnings
            .ledger_dropped_writes
            .saturating_add(status.earnings.ledger_dropped_writes);
        earnings.ledger_write_failures = earnings
            .ledger_write_failures
            .saturating_add(status.earnings.ledger_write_failures);
        earnings.earnings_stall |= status.earnings.earnings_stall;
        earnings.drops_stall |= status.earnings.drops_stall;

        if status.network.proxy_in_use {
            any_proxy = true;
            if proxy_scheme.is_none() {
                proxy_scheme.clone_from(&status.network.proxy_scheme);
            }
        }

        if let Some(es) = &status.eventsub {
            let acc = eventsub_sum.get_or_insert_with(|| EventSubSetupReport {
                planned_subscriptions: 0,
                active_subscriptions: 0,
                failed_subscriptions: 0,
                overflow_streamers: 0,
                total_cost: 0,
                max_total_cost: 0,
                verified: true,
                capabilities: Vec::new(),
            });
            acc.planned_subscriptions = acc
                .planned_subscriptions
                .saturating_add(es.planned_subscriptions);
            acc.active_subscriptions = acc
                .active_subscriptions
                .saturating_add(es.active_subscriptions);
            acc.failed_subscriptions = acc
                .failed_subscriptions
                .saturating_add(es.failed_subscriptions);
            acc.overflow_streamers = acc.overflow_streamers.saturating_add(es.overflow_streamers);
            acc.total_cost = acc.total_cost.saturating_add(es.total_cost);
            acc.max_total_cost = acc.max_total_cost.saturating_add(es.max_total_cost);
            acc.verified &= es.verified;
            acc.capabilities.extend(es.capabilities.iter().cloned());
        }

        if let Some(ps) = &status.pubsub {
            let acc = pubsub_sum.get_or_insert_with(|| PubSubSetupReport {
                connection_count: 0,
                total_topics: 0,
                capabilities: Vec::new(),
            });
            acc.connection_count = acc.connection_count.saturating_add(ps.connection_count);
            acc.total_topics = acc.total_topics.saturating_add(ps.total_topics);
            for cap in &ps.capabilities {
                let entry = pubsub_caps
                    .entry(cap.topic_class.clone())
                    .or_insert_with(|| PubSubCapabilityStatus {
                        topic_class: cap.topic_class.clone(),
                        configured_topics: 0,
                        acknowledged_topics: 0,
                        last_message_unix: None,
                        reconnects: 0,
                        failure_class: None,
                    });
                entry.configured_topics = entry
                    .configured_topics
                    .saturating_add(cap.configured_topics);
                entry.acknowledged_topics = entry
                    .acknowledged_topics
                    .saturating_add(cap.acknowledged_topics);
                entry.reconnects = entry.reconnects.saturating_add(cap.reconnects);
                entry.last_message_unix = match (entry.last_message_unix, cap.last_message_unix) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (a, b) => a.or(b),
                };
                if entry.failure_class.is_none() && cap.failure_class.is_some() {
                    entry.failure_class.clone_from(&cap.failure_class);
                }
            }
        }
    }

    if let Some(ps) = pubsub_sum.as_mut() {
        ps.capabilities = pubsub_caps.into_values().collect();
    }
    earnings.session_points = session_points_sum;
    earnings.today_points = today_points_sum;

    RuntimeStatus {
        schema_version: STATUS_SCHEMA_VERSION,
        state: String::from(if all_ready { "ready" } else { "degraded" }),
        started_at_unix,
        heartbeat_at_unix: now,
        version: String::from(build_info::VERSION),
        revision: String::from(build_info::GIT_REVISION),
        target: String::from(build_info::TARGET),
        tasks,
        counters,
        watch_slots: Vec::new(),
        runtime_metrics,
        eventsub: eventsub_sum,
        pubsub: pubsub_sum,
        prediction_journal: None,
        earnings,
        config_reload: ConfigReloadStatus::default(),
        network: NetworkStatus {
            proxy_in_use: any_proxy,
            proxy_scheme,
        },
        drops_benched: Vec::new(),
        drop_diagnostics: None,
        integrity_helper: None,
        rewards: None,
        accounts: summaries,
    }
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn run_accounts(root: LoadedConfig) -> Result<()> {
    let started_at_unix = unix_now()?;
    let account_ids = root.config.accounts.clone();
    if account_ids.is_empty() {
        return Err(anyhow!("run_accounts called with empty config.accounts"));
    }
    let anonymize_root = root.config.privacy.anonymize_logs;
    let root_paths = root.active_paths.clone();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (web_events_tx, _) = tokio::sync::broadcast::channel::<tm_web::WebEvent>(64);

    let state_map: Arc<Mutex<BTreeMap<String, AccountSupervisorSnapshot>>> = Arc::new(Mutex::new(
        account_ids
            .iter()
            .map(|id| (id.clone(), AccountSupervisorSnapshot::default()))
            .collect(),
    ));

    let aggregate_cache: Arc<Mutex<Option<(StdInstant, RuntimeStatus)>>> =
        Arc::new(Mutex::new(None));

    let compute_aggregate = {
        let state_map = Arc::clone(&state_map);
        let account_ids = account_ids.clone();
        let root_paths = root_paths.clone();
        let aggregate_cache = Arc::clone(&aggregate_cache);
        Arc::new(move || -> RuntimeStatus {
            let now = unix_now_infallible();
            let snapshots: Vec<(String, AccountSupervisorSnapshot)> = {
                let guard = lock(&state_map);
                account_ids
                    .iter()
                    .map(|id| {
                        let snap = guard.get(id).cloned().unwrap_or_default();
                        (id.clone(), snap)
                    })
                    .collect()
            };
            let children: Vec<Option<RuntimeStatus>> = snapshots
                .iter()
                .map(|(id, _)| {
                    read_status(&root_paths.account(id).work_dir.join(STATUS_FILE_NAME)).ok()
                })
                .collect();
            let inputs: Vec<(&str, &AccountSupervisorSnapshot, Option<&RuntimeStatus>)> = snapshots
                .iter()
                .zip(children.iter())
                .map(|((id, snap), child)| (id.as_str(), snap, child.as_ref()))
                .collect();
            let status = merge_aggregate_status(started_at_unix, now, &inputs);
            *lock(&aggregate_cache) = Some((StdInstant::now(), status.clone()));
            status
        })
    };

    let cached_aggregate = {
        let aggregate_cache = Arc::clone(&aggregate_cache);
        let compute_aggregate = Arc::clone(&compute_aggregate);
        Arc::new(move || -> RuntimeStatus {
            {
                let guard = lock(&aggregate_cache);
                if let Some((computed_at, status)) = &*guard {
                    if computed_at.elapsed() < AGGREGATE_CACHE_TTL {
                        return status.clone();
                    }
                }
            }
            compute_aggregate()
        })
    };

    let web_task = if root.config.web_ui.enabled {
        let status_fn = Arc::clone(&cached_aggregate);
        let backend: Arc<dyn tm_web::WebBackend> =
            Arc::new(crate::web::AppWebBackend::multi_account(
                Arc::new(move || {
                    serde_json::to_value(status_fn()).unwrap_or_else(|_| serde_json::json!({}))
                }),
                web_events_tx.clone(),
            ));
        crate::web::spawn_web_ui_task(&root.config.web_ui, backend, None, stop_rx.clone())?
    } else {
        None
    };

    let mut handles = Vec::with_capacity(account_ids.len());
    for id in &account_ids {
        let account_id = id.clone();
        let account_paths = root_paths.account(&account_id);
        let state_map = Arc::clone(&state_map);
        let stop_rx = stop_rx.clone();
        let web_events = root.config.web_ui.enabled.then(|| web_events_tx.clone());
        let span_id = if anonymize_root {
            anonymized_key("account", &account_id)
        } else {
            account_id.clone()
        };
        let span = tracing::info_span!("account", id = %span_id);
        let handle = tokio::spawn(
            async move {
                supervise_account(account_id, account_paths, state_map, stop_rx, web_events).await;
            }
            .instrument(span),
        );
        handles.push(handle);
    }

    let publish_aggregate = || {
        let aggregate = compute_aggregate();
        if let Err(error) =
            atomic_json_write(&root_paths.work_dir.join(STATUS_FILE_NAME), &aggregate)
        {
            tracing::warn!(operation = "accounts", %error, "failed to write aggregate runtime-status.json");
        }
    };

    publish_aggregate();
    let signal = wait_for_shutdown_signal();
    tokio::pin!(signal);
    let mut ticker = tokio::time::interval(AGGREGATE_PUBLISH_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let signal_result = loop {
        tokio::select! {
            result = &mut signal => break result,
            _ = ticker.tick() => {
                publish_aggregate();
            }
        }
    };

    tracing::info!(
        operation = "accounts",
        "shutdown requested; stopping all supervised accounts"
    );
    let _ = stop_tx.send(true);
    if let Some(task) = web_task {
        crate::shutdown::await_shutdown_task(crate::web::TASK_NAME, task).await;
    }
    for handle in handles {
        let _ = handle.await;
    }
    publish_aggregate();
    signal_result
}

async fn supervise_account(
    account_id: String,
    account_paths: AppPaths,
    state_map: Arc<Mutex<BTreeMap<String, AccountSupervisorSnapshot>>>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
    web_events: Option<tokio::sync::broadcast::Sender<tm_web::WebEvent>>,
) {
    let mut consecutive_failures: u32 = 0;
    loop {
        if *stop_rx.borrow() {
            update_snapshot(&state_map, &account_id, |snap| {
                snap.state = String::from("stopped");
                snap.restarting_since_unix = None;
            });
            return;
        }

        let started = StdInstant::now();
        let outcome = run_account_once(
            &account_id,
            &account_paths,
            &state_map,
            stop_rx.clone(),
            web_events.clone(),
        )
        .await;

        if *stop_rx.borrow() {
            update_snapshot(&state_map, &account_id, |snap| {
                snap.state = String::from("stopped");
                snap.restarting_since_unix = None;
            });
            return;
        }

        if started.elapsed() >= HEALTHY_RESET_AFTER {
            consecutive_failures = 0;
        }
        consecutive_failures = consecutive_failures.saturating_add(1);
        let exit_class = match outcome {
            Ok(()) => String::from("unexpected-exit"),
            Err(error) => {
                tracing::warn!(
                    operation = "accounts",
                    account = %account_id,
                    %error,
                    "supervised account exited; scheduling restart"
                );
                classify_exit_error(&error)
            }
        };
        let delay = restart_backoff(consecutive_failures);
        update_snapshot(&state_map, &account_id, |snap| {
            snap.state = String::from("restarting");
            snap.restarts = snap.restarts.saturating_add(1);
            if snap.restarting_since_unix.is_none() {
                snap.restarting_since_unix = Some(unix_now_infallible());
            }
            snap.last_exit_class = Some(exit_class);
        });

        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = stopped(&mut stop_rx) => {
                update_snapshot(&state_map, &account_id, |snap| {
                    snap.state = String::from("stopped");
                    snap.restarting_since_unix = None;
                });
                return;
            }
        }
    }
}

async fn run_account_once(
    account_id: &str,
    account_paths: &AppPaths,
    state_map: &Arc<Mutex<BTreeMap<String, AccountSupervisorSnapshot>>>,
    mut stop_rx: tokio::sync::watch::Receiver<bool>,
    web_events: Option<tokio::sync::broadcast::Sender<tm_web::WebEvent>>,
) -> Result<()> {
    tm_fs::create_private_dir(&account_paths.work_dir)?;
    let config = load_or_create_config(&account_paths.config_path)?;
    validate_account_config(&config)?;
    let network = config.proxy.network_policy()?;
    let (session_key, key_source) = load_session_key_for(
        &account_paths.work_dir,
        &config.username,
        KeyAccess::ReadOnly,
        |message| tracing::warn!(operation = "auth", account = %account_id, "{message}"),
    )?;
    let loaded = LoadedConfig {
        config,
        active_paths: account_paths.clone(),
    };
    let mut prepared = prepare_miner_for_account(
        loaded,
        session_key.as_ref(),
        key_source,
        &network,
        Some(account_id),
    )
    .await?;
    if let Some(tx) = web_events {
        prepared.observability = prepared.observability.with_web_events(tx);
    }
    update_snapshot(state_map, account_id, |snap| {
        snap.state = String::from("ready");
        snap.restarting_since_unix = None;
        snap.last_exit_class = None;
    });
    let shutdown = async move {
        stopped(&mut stop_rx).await;
        Ok(())
    };
    run_prepared_miner_with_shutdown(prepared, account_paths.clone(), shutdown, false).await
}

fn update_snapshot(
    state_map: &Arc<Mutex<BTreeMap<String, AccountSupervisorSnapshot>>>,
    account_id: &str,
    update: impl FnOnce(&mut AccountSupervisorSnapshot),
) {
    let mut guard = lock(state_map);
    if let Some(snap) = guard.get_mut(account_id) {
        update(snap);
    }
}

pub(crate) fn classify_exit_error(error: &anyhow::Error) -> String {
    let text = format!("{error:#}").to_ascii_lowercase();
    if text.contains("session") || text.contains("auth") || text.contains("login") {
        String::from("auth")
    } else if text.contains("config") {
        String::from("config")
    } else if text.contains("background task") {
        String::from("task-exit")
    } else {
        String::from("runtime-error")
    }
}

#[cfg(test)]
#[path = "../tests/unit/accounts_tests.rs"]
mod tests;
