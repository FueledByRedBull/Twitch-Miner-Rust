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

mod accounts;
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
mod web;
mod web_supervisor;

use bootstrap::{
    build_http_client, has_override, import_session_token_with_auto_key, load_config_with_fallback,
    load_or_login_session, load_session_key_for, log_timezone_validation, prepare_work_dir,
    preview_config_with_fallback, validate_account_config, validate_app_config,
    validate_timezone_override, LoadedConfig, DEFAULT_USER_AGENT,
};
use drops::claim_startup_drops_if_enabled;
use identity_cache::IdentityCache;
use observability::{
    build_observability, device_login_delivery_warning, log_session_summary, log_startup,
};
use shutdown::{
    shutdown_background_tasks, wait_for_shutdown_or_task_failure, wait_for_shutdown_signal,
};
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
    group(clap::ArgGroup::new("json_target").args(["check_config", "earnings", "auth_status"])),
    group(clap::ArgGroup::new("account_target").args(["status", "health", "auth_status", "decrypt_session", "import_token", "earnings"]))
)]
/// Unofficial Twitch channel-points miner.
struct Cli {
    /// Configuration file [default: config.json in the data directory]
    #[arg(long)]
    config: Option<PathBuf>,
    /// Directory holding the configuration, session cookies, logs, and runtime state
    #[arg(long = "data-dir")]
    data_dir: Option<PathBuf>,
    /// Target one account under `accounts/<ID>/` (for --status, --health, --auth-status, --decrypt-session, --import-token, --earnings)
    #[arg(long, value_name = "ID", requires = "account_target")]
    account: Option<String>,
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
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle", "canary", "import_token", "earnings", "auth_status", "hash_web_password"])]
    decrypt_session: bool,
    /// Read a Web UI password from standard input and print its PBKDF2-SHA256 hash for config.json
    #[arg(long, conflicts_with_all = ["health", "status", "check_config", "support_bundle", "canary", "import_token", "earnings", "auth_status", "decrypt_session", "account"])]
    hash_web_password: bool,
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
    let mut requested_paths = resolve_app_paths_from_env(cli.config.clone(), cli.data_dir.clone())?;
    if let Some(account_id) = cli.account.as_deref() {
        if !tm_config::is_valid_account_id(account_id) {
            return Err(anyhow!(
                "--account must be 1-25 lowercase ASCII letters, digits, or underscores"
            ));
        }
        requested_paths = requested_paths.account(account_id);
    }
    if let Some(result) = run_immediate_command(&cli, &requested_paths).await {
        return result;
    }
    let loaded_config = load_active_config(&cli, &requested_paths, has_override)?;
    if loaded_config.config.web_ui.enabled && !cli.canary && !cli.import_token {
        return web_supervisor::run_web_managed_miner(loaded_config, requested_paths).await;
    }
    if !loaded_config.config.accounts.is_empty() {
        if cli.canary {
            return Err(anyhow!(
                "--canary cannot run against a multi-account root config; pass --data-dir pointing at accounts/<id>"
            ));
        }
        if cli.import_token {
            return Err(anyhow!(
                "--import-token on a multi-account root config requires --account <ID>"
            ));
        }
        return accounts::run_accounts(loaded_config).await;
    }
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
        prepare_miner_for_account(
            loaded_config,
            session_key.as_ref(),
            key_source,
            &network,
            None,
        )
        .await?,
        requested_paths,
    )
    .await
}

async fn run_immediate_command(cli: &Cli, paths: &AppPaths) -> Option<Result<()>> {
    if cli.hash_web_password {
        return Some(hash_web_password_from_stdin());
    }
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
        return Some(check_config(paths, cli.json));
    }
    cli.support_bundle.as_deref().map(|destination| {
        status::write_support_bundle(&paths.work_dir, destination)?;
        println!("support bundle written to {}", destination.display());
        Ok(())
    })
}

fn hash_web_password_from_stdin() -> Result<()> {
    let mut password = String::new();
    std::io::stdin()
        .read_line(&mut password)
        .context("read Web UI password from standard input")?;
    let trimmed = password.trim_end_matches(['\r', '\n']);
    let encoded = tm_auth::hash_password(trimmed.as_bytes())?;
    println!("{encoded}");
    Ok(())
}

fn check_config(paths: &AppPaths, json: bool) -> Result<()> {
    let report = build_check_config_report(paths);
    match report {
        Ok(value) => {
            let valid = value["valid"].as_bool().unwrap_or(false);
            if json {
                println!("{value}");
            } else {
                let schema_version = value["schema_version"].as_u64().unwrap_or(1);
                let migration_required = value["migration_required"].as_bool().unwrap_or(false);
                if valid {
                    println!(
                        "config valid; schema_version={schema_version}; migration_required={migration_required}"
                    );
                } else {
                    println!("config invalid; see account errors below");
                }
                if let Some(warnings) = value.get("warnings").and_then(serde_json::Value::as_array)
                {
                    for warning in warnings {
                        if let Some(text) = warning.as_str() {
                            eprintln!("warning: {text}");
                        }
                    }
                }
                if let Some(accounts) = value.get("accounts").and_then(serde_json::Value::as_array)
                {
                    for entry in accounts {
                        let id = entry["id"].as_str().unwrap_or("?");
                        if entry["valid"].as_bool().unwrap_or(false) {
                            println!(
                                "account {id}: valid; migration_required={}",
                                entry["migration_required"].as_bool().unwrap_or(false)
                            );
                        } else {
                            let err = entry["error"].as_str().unwrap_or("invalid");
                            eprintln!("account {id}: invalid ({err})");
                        }
                    }
                }
            }
            if valid {
                Ok(())
            } else {
                Err(anyhow!("one or more account configurations are invalid"))
            }
        }
        Err(error) if json => {
            println!(
                "{}",
                serde_json::json!({"valid": false, "error": error.to_string()})
            );
            Err(error)
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn build_check_config_report(paths: &AppPaths) -> Result<serde_json::Value> {
    let preview = tm_config::preview_config(&paths.config_path)?;
    validate_app_config(&preview.config)?;
    if preview.config.accounts.is_empty() {
        return Ok(serde_json::json!({
            "valid": true,
            "schema_version": preview.config.config_schema_version,
            "migration_required": preview.migration_required
        }));
    }

    let mut all_valid = true;
    let mut any_migration = preview.migration_required;
    let mut account_reports = Vec::with_capacity(preview.config.accounts.len());
    for id in &preview.config.accounts {
        let account_paths = paths.account(id);
        match tm_config::preview_config(&account_paths.config_path).and_then(|acc| {
            validate_account_config(&acc.config)?;
            Ok(acc)
        }) {
            Ok(acc) => {
                any_migration |= acc.migration_required;
                account_reports.push(serde_json::json!({
                    "id": id,
                    "valid": true,
                    "migration_required": acc.migration_required
                }));
            }
            Err(error) => {
                all_valid = false;
                account_reports.push(serde_json::json!({
                    "id": id,
                    "valid": false,
                    "migration_required": false,
                    "error": error.to_string()
                }));
            }
        }
    }

    let ignored = accounts::ignored_root_mining_keys(&preview.config);
    let mut report = serde_json::json!({
        "valid": all_valid,
        "schema_version": preview.config.config_schema_version,
        "migration_required": any_migration,
        "accounts": account_reports
    });
    if !ignored.is_empty() {
        report["warnings"] = serde_json::json!([format!(
            "root config keys ignored in multi-account mode: {}",
            ignored.join(", ")
        )]);
    }
    Ok(report)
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

pub(crate) struct PreparedMiner {
    pub(crate) config: ConfigFile,
    pub(crate) active_paths: AppPaths,
    pub(crate) observability: observability::AppObservability,
    session_id: String,
    auth_token: String,
    user_id: Option<String>,
    prediction_eventsub_authorized: bool,
    session_store_encrypted: bool,
    twitch: Arc<TwitchClient>,
    streak_cache: StreakCache,
    state: tm_runtime::RuntimeState,
}

pub(crate) fn build_account_observability(
    config: &ConfigFile,
    network: &NetworkPolicy,
    account_id: Option<&str>,
) -> Result<observability::AppObservability> {
    let base = build_observability(config, network)?;
    Ok(if let Some(id) = account_id {
        base.with_account_label(id)
    } else {
        base
    })
}

pub(crate) fn log_account_startup_banner(
    config: &ConfigFile,
    observability: &observability::AppObservability,
    network: &NetworkPolicy,
    session_id: &str,
) {
    if let Some(warning) = device_login_delivery_warning(config, observability) {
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
    tracing::info!(
        operation = "run",
        "{}",
        observability.start_session_message(session_id)
    );
}

#[allow(clippy::too_many_lines)] // Keep the ordered startup and state-loading steps together.
pub(crate) async fn prepare_miner_for_account(
    loaded_config: LoadedConfig,
    session_key: Option<&SessionKey>,
    key_source: SessionKeySource,
    network: &NetworkPolicy,
    account_id: Option<&str>,
) -> Result<PreparedMiner> {
    let observability = build_account_observability(&loaded_config.config, network, account_id)?;
    let session_id = new_session_id();
    log_account_startup_banner(&loaded_config.config, &observability, network, &session_id);
    let http_client = build_http_client(network)?;
    let session = load_or_login_session(
        &loaded_config.config,
        &loaded_config.active_paths.work_dir,
        http_client.clone(),
        session_key,
        &observability,
    )
    .await?;
    prepare_miner_from_session_with_endpoints(
        loaded_config,
        observability,
        session_id,
        http_client,
        session,
        session_key,
        key_source,
        network,
        TwitchEndpoints::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) async fn prepare_miner_from_session_with_endpoints(
    loaded_config: LoadedConfig,
    observability: observability::AppObservability,
    session_id: String,
    http_client: reqwest::Client,
    session: tm_auth::AuthSession,
    session_key: Option<&SessionKey>,
    key_source: SessionKeySource,
    network: &NetworkPolicy,
    twitch_endpoints: TwitchEndpoints,
) -> Result<PreparedMiner> {
    let LoadedConfig {
        config,
        active_paths,
    } = loaded_config;
    let started_at = time_now();
    let mut session_store_encrypted = session_key.is_some();
    if key_source == SessionKeySource::None {
        let (auto_key, _) = load_session_key_for(
            &active_paths.work_dir,
            &config.username,
            KeyAccess::CreateIfMissing,
            |message| tracing::warn!(operation = "auth", "{message}"),
        )?;
        if let Some(auto_key) = auto_key.as_ref() {
            session.save_to_dir(&active_paths.work_dir, Some(auto_key))?;
            session_store_encrypted = true;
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
        twitch_endpoints,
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
        session_store_encrypted,
        twitch,
        streak_cache,
        state,
    })
}

async fn run_prepared_miner(prepared: PreparedMiner, requested_paths: AppPaths) -> Result<()> {
    run_prepared_miner_with_shutdown(prepared, requested_paths, wait_for_shutdown_signal(), true)
        .await
}

#[derive(Clone)]
pub(crate) struct LiveAccountContext {
    pub(crate) runtime: tm_runtime::RuntimeHandle,
    pub(crate) status: status::StatusReporter,
    pub(crate) reload_wake: Arc<tokio::sync::Notify>,
    pub(crate) drops_wake: Option<Arc<tokio::sync::Notify>>,
    pub(crate) running_config: Arc<ConfigFile>,
    pub(crate) session_store_encrypted: bool,
}

pub(crate) struct AccountRuntimeHooks {
    pub(crate) web_events_tx: Option<tokio::sync::broadcast::Sender<tm_web::WebEvent>>,
    pub(crate) enable_web_wakes: bool,
    pub(crate) start_web_ui: bool,
    pub(crate) on_ready: Option<Box<dyn FnOnce(LiveAccountContext) + Send>>,
    pub(crate) on_shutdown: Option<Box<dyn FnOnce() + Send>>,
}

struct ShutdownHookGuard(Option<Box<dyn FnOnce() + Send>>);

impl ShutdownHookGuard {
    fn run_now(&mut self) {
        if let Some(cb) = self.0.take() {
            cb();
        }
    }
}

impl Drop for ShutdownHookGuard {
    fn drop(&mut self) {
        self.run_now();
    }
}

pub(crate) async fn run_prepared_miner_with_shutdown<F>(
    prepared: PreparedMiner,
    requested_paths: AppPaths,
    shutdown_signal: F,
    start_web_ui: bool,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    let enable_web_wakes = start_web_ui && prepared.config.web_ui.enabled;
    run_account_runtime_with_hooks(
        prepared,
        requested_paths,
        shutdown_signal,
        AccountRuntimeHooks {
            web_events_tx: None,
            enable_web_wakes,
            start_web_ui,
            on_ready: None,
            on_shutdown: None,
        },
    )
    .await
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn run_account_runtime_with_hooks<F>(
    prepared: PreparedMiner,
    requested_paths: AppPaths,
    shutdown_signal: F,
    hooks: AccountRuntimeHooks,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    let PreparedMiner {
        config,
        active_paths,
        observability,
        session_id,
        auth_token,
        user_id,
        prediction_eventsub_authorized,
        session_store_encrypted,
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
    let web_ui_enabled = hooks.start_web_ui && config.web_ui.enabled;
    let web_events_tx = hooks.web_events_tx.or_else(|| {
        web_ui_enabled.then(|| {
            let (tx, _) = tokio::sync::broadcast::channel::<tm_web::WebEvent>(64);
            tx
        })
    });
    let wakes_enabled = hooks.enable_web_wakes || web_ui_enabled;
    let reload_wake = wakes_enabled.then(|| Arc::new(tokio::sync::Notify::new()));
    let drops_wake = wakes_enabled.then(|| Arc::new(tokio::sync::Notify::new()));
    let observability = {
        let with_ledger = observability.with_ledger(ledger);
        if let Some(tx) = &web_events_tx {
            with_ledger.with_web_events(tx.clone())
        } else {
            with_ledger
        }
    };
    let mut tasks = spawn_background_tasks(&BackgroundTaskParams {
        config: &config,
        config_path: &active_paths.config_path,
        stop_rx: stop_rx.clone(),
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
        reload_wake: reload_wake.clone(),
        drops_wake: drops_wake.clone(),
    })?;
    let status = status::StatusReporter::ready(
        &active_paths.work_dir,
        health.clone(),
        runtime.metrics_handle(),
    )?;
    let drops_active = tasks.drop.is_some();
    let effective_drops_wake = if drops_active { drops_wake } else { None };
    if web_ui_enabled {
        if let Some(events_tx) = web_events_tx {
            let status_reader = status.clone();
            let backend: Arc<dyn tm_web::WebBackend> = Arc::new(
                web::AppWebBackend::single_account(web::AppWebBackendParams {
                    status_provider: Arc::new(move || {
                        status_reader
                            .build_status(status::unix_now_infallible())
                            .ok()
                            .and_then(|snapshot| serde_json::to_value(snapshot).ok())
                            .unwrap_or_else(|| serde_json::json!({}))
                    }),
                    runtime: runtime.clone(),
                    tokio_handle: tokio::runtime::Handle::current(),
                    work_dir: active_paths.work_dir.clone(),
                    config_path: active_paths.config_path.clone(),
                    running_config: Arc::new(config.clone()),
                    session_store_encrypted,
                    events_tx,
                    reload_wake: reload_wake.clone(),
                    drops_wake: effective_drops_wake.clone(),
                }),
            );
            tasks.web_ui = web::spawn_web_ui_task(&config.web_ui, backend, Some(health), stop_rx)?;
        }
    }
    let mut shutdown_guard = ShutdownHookGuard(hooks.on_shutdown);
    if let (Some(on_ready), Some(reload_wake)) = (hooks.on_ready, reload_wake) {
        on_ready(LiveAccountContext {
            runtime: runtime.clone(),
            status: status.clone(),
            reload_wake,
            drops_wake: effective_drops_wake,
            running_config: Arc::new(config.clone()),
            session_store_encrypted,
        });
    }
    let summary = runtime.runtime_summary().await?;

    log_startup(
        &requested_paths,
        &active_paths,
        &summary,
        &session_id,
        &observability,
    )
    .await;

    let runtime_failure = wait_for_shutdown_or_task_failure(&tasks, &status, shutdown_signal)
        .await
        .err();
    shutdown_guard.run_now();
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
