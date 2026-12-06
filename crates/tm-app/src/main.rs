#![warn(clippy::unwrap_used, clippy::expect_used)]
//! Process composition for the Twitch Miner binary.
//!
//! `tm-app` is the executable boundary: it owns CLI modes, path/config loading,
//! tracing and authentication setup, Twitch client construction, runtime
//! bootstrap, background-task wiring, health/status publication, observability,
//! and signal-driven shutdown. Domain rules live in `tm-domain`, while mutable
//! mining state belongs to `tm-runtime`; transport and protocol details remain
//! in `tm-twitch`, `tm-pubsub`, and `tm-irc`.
//!
//! The normal path in [`run_cli`] resolves paths and handles immediate
//! health/status/earnings/config/support-bundle/auth-status/decrypt-session commands,
//! then loads and validates the config, prepares the work directory, and initializes tracing. It creates the
//! session/client, bootstraps streamer context, presence, and streak cache,
//! starts the `tm-runtime` state handle, spawns the background tasks, publishes ready
//! health, and waits for a signal or task failure. `--canary`
//! uses a config preview and a read-only canary instead of starting the miner.
//!
//! `tm-runtime` is the single writer for mutable mining state. `EventSub`, `PubSub`,
//! polling, watcher, chat, and cache loops communicate through its handle and
//! snapshots; reducers return typed effects rather than performing network I/O.
//! [`runtime_effects`] executes those runtime-approved effects (claims, raids,
//! community goals, prediction work, and observability) at the application
//! boundary, where point-changing mutations are not silently replayed.
//!
//! [`tasks::spawn_background_tasks`] registers and supervises `EventSub`, `PubSub`,
//! presence fallback, context refresh, minute watching, drops,
//! chat, streak-cache, earnings-alarm, config-reload, and optional streak-recovery loops.
//! [`shutdown`] watches signals and task liveness, broadcasts stop, joins with a
//! grace period, then closes the runtime state handle and records the session summary.
//!
//! For the next layer, read [`startup`] for state construction, [`tasks`] for
//! task wiring, [`eventsub`] and [`pubsub`] for transport adapters,
//! [`runtime_effects`] for effect execution, and `tm-runtime` for reducer and
//! effect contracts. The workspace map is in `docs/architecture.md`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant as StdInstant};

use anyhow::{anyhow, Context, Result};
use clap::{CommandFactory, FromArgMatches, Parser};
use tm_auth::{KeyAccess, SessionKey, SessionKeySource};
use tm_config::{resolve_app_paths_from_env, AppPaths, ConfigFile};
use tm_net::NetworkPolicy;
use tm_observability::{init_tracing, Event as DiscordEvent, TracingInitOptions};
use tm_twitch::{TwitchClient, TwitchEndpoints};

mod alarms;
mod auth_commands;
mod bootstrap;
mod canary;
mod channel_yield;
mod chat;
mod context;
mod discovery;
mod drops;
mod earnings;
mod eventsub;
mod identity_cache;
mod integrity_helper;
mod ledger;
mod minute_watcher;
mod observability;
mod prediction_journal;
mod pubsub;
mod reload;
mod rewards;
mod runtime_effects;
mod session_watch;
mod shutdown;
mod startup;
mod streak_cache;
mod streak_recovery;
mod tasks;
mod utilities;
mod watching;

use bootstrap::{
    build_http_client, has_override, import_session_token_with_auto_key, load_config_with_fallback,
    load_or_login_session, load_session_key_for, log_timezone_validation, prepare_work_dir,
    preview_config_with_fallback, validate_app_config, validate_timezone_override, LoadedConfig,
    DEFAULT_USER_AGENT,
};
use drops::claim_startup_drops_if_enabled;
use identity_cache::IdentityCache;
use observability::{
    build_observability, device_login_delivery_warning, log_session_summary, log_startup,
};
use shutdown::{shutdown_background_tasks, wait_for_shutdown_or_task_failure};
use startup::{
    bootstrap_runtime_state_with_identity_cache, build_canary_logger_settings,
    build_logger_settings,
};
use streak_cache::StreakCache;
use tasks::{spawn_background_tasks, BackgroundTaskParams, BackgroundTasks};
use utilities::{new_session_id, time_now};

mod build_info;
mod status;

const CONTEXT_REFRESH_CONCURRENCY: usize = 8;
const WATCH_SELECTION_REFRESH_CONCURRENCY: usize = 4;
const SPADE_URL_TTL: Duration = Duration::from_secs(15 * 60);
const MINUTE_WATCHER_REQUEST_TIMEOUT: Duration = Duration::from_secs(90);
const SHUTDOWN_TASK_GRACE_PERIOD: Duration = Duration::from_secs(5);

#[derive(Debug, Parser)]
// These booleans are the stable, mutually constrained flat CLI surface consumed
// by health checks and deployment scripts, not independent runtime policy.
#[allow(clippy::struct_excessive_bools)]
#[command(
    version = build_info::VERSION,
    group(clap::ArgGroup::new("json_target").args(["check_config", "earnings", "auth_status"]))
)]
/// Unofficial Twitch channel-points miner.
struct Cli {
    /// Configuration file [default: config.json in the data directory]
    #[arg(long)]
    config: Option<PathBuf>,
    /// Directory holding the configuration, session cookies, logs, and runtime state
    #[arg(long = "data-dir")]
    data_dir: Option<PathBuf>,
    /// Exit successfully only while the running miner's tasks are healthy
    #[arg(long, conflicts_with_all = ["status", "check_config", "support_bundle", "canary"])]
    health: bool,
    /// Validate the configuration and preview migrations without contacting Twitch
    #[arg(long, conflicts_with_all = ["health", "status", "support_bundle", "canary"])]
    check_config: bool,
    /// Print the running miner's sanitized status
    #[arg(long, conflicts_with = "check_config")]
    status: bool,
    /// Print the configuration check, earnings report, or session state as JSON (with --check-config, --earnings or --auth-status)
    #[arg(long, requires = "json_target")]
    json: bool,
    /// Summarize recorded point rewards from the earnings ledger, without contacting Twitch
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle", "canary", "import_token"])]
    earnings: bool,
    /// Days of history for --earnings (default 7)
    #[arg(long, value_name = "N", requires = "earnings", value_parser = clap::value_parser!(u32).range(1..=3650))]
    days: Option<u32>,
    /// How --earnings groups rewards (default day)
    #[arg(long, value_enum, requires = "earnings")]
    by: Option<earnings::EarningsGrouping>,
    /// Write a privacy-safe support file without cookies, configuration values, or logs
    #[arg(long, value_name = "PATH", conflicts_with_all = ["health", "status", "check_config", "canary"])]
    support_bundle: Option<PathBuf>,
    /// Run read-only live checks before a release; use a dedicated account
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle"])]
    canary: bool,
    /// Read a Twitch OAuth token from standard input, validate it, and save it as the session
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle", "canary"])]
    import_token: bool,
    /// Check the saved session once with Twitch and print its state, without changing it
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle", "canary", "import_token", "earnings", "decrypt_session"])]
    auth_status: bool,
    /// Rewrite the encrypted session file and its backup as plaintext for a rollback; needs the session key file
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle", "canary", "import_token", "earnings", "auth_status"])]
    decrypt_session: bool,
}

fn main() -> Result<()> {
    let version: &'static str = Box::leak(build_info::version_banner().into_boxed_str());
    let cli = Cli::from_arg_matches(&Cli::command().version(version).get_matches())?;
    build_runtime()?.block_on(run_cli(cli))
}

fn build_runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}

async fn run_cli(cli: Cli) -> Result<()> {
    let has_override = has_override(&cli);
    let requested_paths = resolve_app_paths_from_env(cli.config.clone(), cli.data_dir.clone())?;
    if let Some(result) = run_immediate_command(&cli, &requested_paths).await {
        return result;
    }
    let loaded_config = load_active_config(&cli, &requested_paths, has_override)?;
    let network = loaded_config.config.proxy.network_policy()?;
    let (session_key, key_source) = load_session_key_for(
        &loaded_config.active_paths.work_dir,
        &loaded_config.config.username,
        KeyAccess::ReadOnly,
        |message| tracing::warn!(operation = "auth", "{message}"),
    )?;
    if cli.canary {
        let http_client = build_http_client(&network)?;
        return canary::run_read_only_canary(
            &loaded_config.config,
            &loaded_config.active_paths.work_dir,
            http_client,
            &network,
            session_key.as_ref(),
        )
        .await;
    }
    if cli.import_token {
        let mut token = String::new();
        std::io::stdin()
            .read_line(&mut token)
            .context("read token from standard input")?;
        return import_session_token_with_auto_key(
            &loaded_config.config,
            &loaded_config.active_paths.work_dir,
            &tm_auth::TwitchAuthClient::with_client(build_http_client(&network)?),
            &token,
            |message| tracing::warn!(operation = "auth", "{message}"),
        )
        .await;
    }
    run_prepared_miner(
        prepare_miner(loaded_config, session_key.as_ref(), key_source, &network).await?,
        requested_paths,
    )
    .await
}

async fn run_immediate_command(cli: &Cli, paths: &AppPaths) -> Option<Result<()>> {
    if cli.health {
        return Some(status::check_health(&paths.work_dir));
    }
    if cli.status {
        return Some(status::print_status(&paths.work_dir));
    }
    if cli.earnings {
        return Some(earnings::print_earnings(
            &paths.work_dir,
            cli.days.unwrap_or(7),
            cli.by.unwrap_or(earnings::EarningsGrouping::Day),
            cli.json,
        ));
    }
    if cli.auth_status {
        return Some(auth_commands::print_auth_status(paths, cli.json).await);
    }
    if cli.decrypt_session {
        return Some(auth_commands::decrypt_session(paths));
    }
    if cli.check_config {
        return Some(check_config(&paths.config_path, cli.json));
    }
    cli.support_bundle.as_deref().map(|destination| {
        status::write_support_bundle(&paths.work_dir, destination)?;
        println!("support bundle written to {}", destination.display());
        Ok(())
    })
}

fn check_config(path: &std::path::Path, json: bool) -> Result<()> {
    let result = tm_config::preview_config(path).and_then(|preview| {
        validate_app_config(&preview.config)?;
        Ok(preview)
    });
    let preview = match result {
        Ok(preview) => preview,
        Err(error) if json => {
            println!(
                "{}",
                serde_json::json!({"valid": false, "error": error.to_string()})
            );
            return Err(error.into());
        }
        Err(error) => return Err(error.into()),
    };
    if json {
        println!(
            "{}",
            serde_json::json!({
                "valid": true,
                "schema_version": preview.config.config_schema_version,
                "migration_required": preview.migration_required
            })
        );
    } else {
        println!(
            "config valid; schema_version={}; migration_required={}",
            preview.config.config_schema_version, preview.migration_required
        );
    }
    Ok(())
}

fn load_active_config(
    cli: &Cli,
    requested_paths: &AppPaths,
    has_override: bool,
) -> Result<LoadedConfig> {
    let loaded_config = if cli.canary {
        preview_config_with_fallback(requested_paths, has_override)?
    } else {
        load_config_with_fallback(requested_paths, has_override)?
    };
    let LoadedConfig {
        config,
        active_paths,
    } = loaded_config;
    if cli.canary {
        std::env::set_current_dir(&active_paths.work_dir)?;
    } else {
        prepare_work_dir(&active_paths)?;
    }
    let timezone_validation = validate_timezone_override(config.timezone.as_deref());

    init_tracing(&TracingInitOptions {
        settings: if cli.canary {
            build_canary_logger_settings(&config)
        } else {
            build_logger_settings(&config)
        },
        base_dir: active_paths.work_dir.clone(),
        username: config.username.clone(),
        timezone: config.timezone.clone(),
    })?;
    log_timezone_validation(timezone_validation.as_ref());
    Ok(LoadedConfig {
        config,
        active_paths,
    })
}

struct PreparedMiner {
    config: ConfigFile,
    active_paths: AppPaths,
    observability: observability::AppObservability,
    session_id: String,
    auth_token: String,
    user_id: Option<String>,
    prediction_eventsub_authorized: bool,
    twitch: Arc<TwitchClient>,
    streak_cache: StreakCache,
    state: tm_runtime::RuntimeState,
}

#[allow(clippy::too_many_lines)] // Keep the ordered startup and state-loading steps together.
async fn prepare_miner(
    loaded_config: LoadedConfig,
    session_key: Option<&SessionKey>,
    key_source: SessionKeySource,
    network: &NetworkPolicy,
) -> Result<PreparedMiner> {
    let LoadedConfig {
        config,
        active_paths,
    } = loaded_config;
    let observability = build_observability(&config, network)?;
    if let Some(warning) = device_login_delivery_warning(&config, &observability) {
        tracing::warn!(operation = "auth", "{warning}");
    }
    let ignored = network
        .ignored_env_proxies(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()));
    if !ignored.is_empty() {
        tracing::warn!(
            operation = "run",
            "{} ignored: connecting directly because the proxy setting is empty; set it to use a proxy",
            ignored.join(", ")
        );
    }
    tracing::info!(
        operation = "run",
        "{} | {}",
        build_info::DISPLAY_NAME,
        build_info::version_banner()
    );
    tracing::info!(operation = "run", "{}", build_info::REPOSITORY_URL);

    let session_id = new_session_id();
    tracing::info!(
        operation = "run",
        "{}",
        observability.start_session_message(&session_id)
    );
    let started_at = time_now();
    let http_client = build_http_client(network)?;
    let session = load_or_login_session(
        &config,
        &active_paths.work_dir,
        http_client.clone(),
        session_key,
        &observability,
    )
    .await?;
    if key_source == SessionKeySource::None {
        let (auto_key, _) = load_session_key_for(
            &active_paths.work_dir,
            &config.username,
            KeyAccess::CreateIfMissing,
            |message| tracing::warn!(operation = "auth", "{message}"),
        )?;
        if let Some(auto_key) = auto_key.as_ref() {
            session.save_to_dir(&active_paths.work_dir, Some(auto_key))?;
        }
    }
    let auth_token = session
        .auth_token()
        .ok_or_else(|| anyhow!("missing auth token after login"))?
        .to_string();
    let user_id = session.user_id().map(str::to_string);
    let prediction_eventsub_authorized =
        session.has_any_scope(&["channel:read:predictions", "channel:manage:predictions"]);
    let twitch_cookie_header = session.cookie_header_for_host("twitch.tv");
    let twitch = Arc::new(TwitchClient::with_network(
        http_client,
        &auth_token,
        DEFAULT_USER_AGENT,
        twitch_cookie_header,
        TwitchEndpoints::default(),
        network,
    ));
    let mut streak_cache = if let Ok(cache) = StreakCache::load(&active_paths.work_dir, started_at)
    {
        cache
    } else {
        tracing::warn!(
            task = "streak-cache",
            error_class = "load",
            "streak cache unavailable; starting with an empty cache"
        );
        StreakCache::default()
    };
    let bootstrap_started = StdInstant::now();
    let mut identity_cache = IdentityCache::load(&active_paths.work_dir, started_at)
        .unwrap_or_else(|_| {
            tracing::warn!(
                task = "identity-cache",
                error_class = "load",
                "startup identity cache unavailable; resolving identities afresh"
            );
            IdentityCache::default()
        });
    let state = bootstrap_runtime_state_with_identity_cache(
        &config,
        &twitch,
        user_id.as_deref(),
        started_at,
        &observability,
        &mut streak_cache,
        &mut identity_cache,
    )
    .await?;
    if identity_cache
        .save(&active_paths.work_dir, time_now())
        .is_err()
    {
        tracing::warn!(
            task = "identity-cache",
            error_class = "write",
            "startup identity cache write failed"
        );
    }
    if streak_cache
        .save(&active_paths.work_dir, time_now())
        .is_err()
    {
        tracing::warn!(
            task = "streak-cache",
            error_class = "write",
            "initial streak cache write failed"
        );
    }
    claim_startup_drops_if_enabled(&config, &state.streamers, &twitch, &observability).await?;
    tracing::info!(
        operation = "run",
        "{}",
        observability.loaded_streamers_message(state.streamers.len(), bootstrap_started.elapsed())
    );
    Ok(PreparedMiner {
        config,
        active_paths,
        observability,
        session_id,
        auth_token,
        user_id,
        prediction_eventsub_authorized,
        twitch,
        streak_cache,
        state,
    })
}

async fn run_prepared_miner(prepared: PreparedMiner, requested_paths: AppPaths) -> Result<()> {
    let PreparedMiner {
        config,
        active_paths,
        observability,
        session_id,
        auth_token,
        user_id,
        prediction_eventsub_authorized,
        twitch,
        streak_cache,
        state,
    } = prepared;
    let runtime = tm_runtime::spawn_runtime_state(state);
    let initial_streamers = runtime.state_snapshot().await?.streamers;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let health = status::HealthTracker::default();
    health.set_network(twitch.network());
    let (ledger, ledger_task) = ledger::LedgerHandle::start(
        &active_paths.work_dir,
        utilities::configured_timezone(&config),
        stop_rx.clone(),
        health.earnings(),
    );
    observability.track_task(ledger_task);
    let observability = observability.with_ledger(ledger);
    let tasks = spawn_background_tasks(&BackgroundTaskParams {
        config: &config,
        config_path: &active_paths.config_path,
        stop_rx,
        runtime: &runtime,
        twitch: &twitch,
        auth_token: &auth_token,
        user_id: user_id.as_ref(),
        prediction_eventsub_authorized,
        initial_streamers: &initial_streamers,
        observability: &observability,
        health: &health,
        streak_cache: &streak_cache,
        work_dir: &active_paths.work_dir,
    })?;
    let status =
        status::StatusReporter::ready(&active_paths.work_dir, health, runtime.metrics_handle())?;
    let summary = runtime.runtime_summary().await?;

    log_startup(
        &requested_paths,
        &active_paths,
        &summary,
        &session_id,
        &observability,
    )
    .await;

    let runtime_failure = wait_for_shutdown_or_task_failure(&tasks, &status)
        .await
        .err();
    if let Some(error) = runtime_failure.as_ref() {
        tracing::error!(operation = "run", %error, session_id = %session_id, "runtime supervision requested shutdown");
    } else {
        tracing::info!(operation = "run", session_id = %session_id, "shutdown requested");
    }
    shutdown_background_tasks(stop_tx, tasks).await;
    tracing::info!(operation = "run", session_id = %session_id, "background tasks stopped");
    observability.shutdown_pending_tasks().await;
    let summary = runtime
        .shutdown(config.privacy.anonymize_logs, time_now())
        .await?;
    observability.spawn_event(
        DiscordEvent::Shutdown,
        format!("Ending session: '{session_id}'"),
    );
    observability.shutdown_pending_tasks().await;
    let log_path = config.save_logs.then(|| {
        tm_observability::log_file_path(
            &active_paths.work_dir,
            &config.username,
            config.privacy.anonymize_logs,
        )
    });
    log_session_summary(&summary, &session_id, log_path.as_deref(), &observability);
    if let Some(error) = runtime_failure {
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/app_tests.rs"]
mod app_tests;
