//! Web-first supervisor (`web_ui.enabled == true`): serves `tm-web` immediately
//! on startup, manages Twitch Device Code / Token Import authentication flows,
//! promotes single-account workspaces to multi-account on demand, and
//! supervises each account's `tm_runtime::RuntimeHandle` independently.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant as StdInstant};

use anyhow::{anyhow, Result};
use serde::Serialize;
use serde_json::Value;
use tm_auth::{
    cookie_file_path, normalize_username, AuthClientError, AuthEndpoints, AuthSession,
    AuthSessionError, CookieStore, IssuedTokens, KeyAccess, LoginValidation, SessionKeyError,
    SessionKeySource, TokenPollOutcome, TwitchAuthClient,
};
use tm_config::{
    load_or_create_config, preview_config, save_config_file, AppPaths, ConfigFile, ProxySetting,
};
use tm_net::NetworkPolicy;
use tm_twitch::{generate_device_id, TwitchEndpoints};
use tokio::sync::{broadcast, watch, Notify};
use tracing::Instrument;

use crate::accounts::{
    classify_exit_error, merge_aggregate_status, restart_backoff, AccountSupervisorSnapshot,
    AGGREGATE_CACHE_TTL, AGGREGATE_PUBLISH_INTERVAL, HEALTHY_RESET_AFTER,
};
use crate::bootstrap::{
    build_http_client, load_session_key_for, normalized_username, session_file_is_encrypted,
    try_load_valid_or_refreshed_session, validate_account_config, validate_app_config,
    LoadedConfig, DEFAULT_USER_AGENT,
};
use crate::shutdown::wait_for_shutdown_signal;
use crate::status::{
    anonymized_key, atomic_json_write, read_status, unix_now, unix_now_infallible, NetworkStatus,
    RuntimeStatus, StatusCounters, TaskStatus, STATUS_FILE_NAME, STATUS_SCHEMA_VERSION,
};
use crate::utilities::{lock, new_session_id, read_lock, stopped, write_lock};
use crate::web::{
    add_channel_for_target, build_channels, build_host_meta, cached_channel_points_24h,
    cached_earnings_series_json, extract_drop_progress, get_config_json_for_target,
    map_config_error, remove_channel_for_target, resolve_hostname, resolve_watch_slots,
    set_watch_slots_for_target, update_channel_override_for_target, update_config_json_for_target,
    validate_web_saved_account_config, validate_web_saved_config, AccountWebTarget,
    DashboardPayload, EarningsSeriesCache, Points24hCache,
};
use crate::{
    build_account_observability, build_info, log_account_startup_banner,
    prepare_miner_from_session_with_endpoints, run_account_runtime_with_hooks, AccountRuntimeHooks,
    LiveAccountContext,
};

const MAX_ACCOUNTS: usize = 8;
const DEVICE_AUTH_COOLDOWN: Duration = Duration::from_secs(5);
const NEW_ACCOUNT_TARGET: &str = "__new__";
const WEB_UI_STALE_SECONDS: u64 = 10 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SupervisorMode {
    Setup,
    Single,
    Multi,
}

impl SupervisorMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Setup => "setup",
            Self::Single => "single",
            Self::Multi => "multi",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct PublicAuthFlow {
    pub(crate) target: String,
    pub(crate) status: String,
    pub(crate) user_code: String,
    pub(crate) verification_uri: String,
    pub(crate) started_at_unix: u64,
    pub(crate) expires_at_unix: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) discovered_login: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) account_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
// Independent status/persistence booleans returned per account card in the Web API.
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct AccountCardInfo {
    pub(crate) id: String,
    pub(crate) username: String,
    pub(crate) state: String,
    pub(crate) paused: bool,
    pub(crate) has_saved_session: bool,
    pub(crate) session_encrypted: bool,
    pub(crate) proxy_in_use: bool,
    pub(crate) proxy_scheme: Option<String>,
    pub(crate) restarts: u64,
    pub(crate) restarting_since_unix: Option<u64>,
    pub(crate) last_exit_class: Option<String>,
    pub(crate) auth_error: Option<String>,
    pub(crate) heartbeat_at_unix: Option<u64>,
    pub(crate) session_points: Option<i64>,
    pub(crate) today_points: Option<i64>,
    pub(crate) channels_count: usize,
    pub(crate) watch_slots_active: Option<usize>,
    pub(crate) active_drops: Option<usize>,
    pub(crate) pending_auth: Option<PublicAuthFlow>,
}

struct ActiveAuthFlow {
    flow_id: u64,
    public: PublicAuthFlow,
    cancel_tx: watch::Sender<bool>,
}

#[derive(Default)]
struct AuthFlowStore {
    next_flow_id: u64,
    flows: BTreeMap<String, ActiveAuthFlow>,
    cooldowns: BTreeMap<String, StdInstant>,
    import_cooldowns: BTreeMap<String, StdInstant>,
}

struct AggregatePublisherHandle {
    stop_tx: watch::Sender<bool>,
    join_handle: tokio::task::JoinHandle<()>,
}

// Independent runtime/auth booleans for a single supervised account slot.
#[allow(clippy::struct_excessive_bools)]
pub(crate) struct ManagedAccountEntry {
    pub(crate) id: String,
    pub(crate) username: String,
    pub(crate) paths: AppPaths,
    pub(crate) state: String,
    pub(crate) paused: bool,
    pub(crate) restarts: u64,
    pub(crate) restarting_since_unix: Option<u64>,
    pub(crate) last_exit_class: Option<String>,
    pub(crate) auth_error: Option<String>,
    pub(crate) proxy_in_use: bool,
    pub(crate) proxy_scheme: Option<String>,
    pub(crate) has_saved_session: bool,
    pub(crate) session_encrypted: bool,
    pub(crate) channels_count: usize,
    pub(crate) live: Option<LiveAccountContext>,
    pub(crate) auth_wake: Arc<Notify>,
    pub(crate) config_write_lock: Arc<Mutex<()>>,
    pub(crate) points_24h_cache: Arc<Mutex<Points24hCache>>,
    pub(crate) earnings_series_cache: Arc<Mutex<EarningsSeriesCache>>,
    pub(crate) stop_tx: Option<watch::Sender<bool>>,
    pub(crate) join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl ManagedAccountEntry {
    fn new(id: String, username: String, paths: AppPaths, config: Option<&ConfigFile>) -> Self {
        let (proxy_in_use, proxy_scheme) = config
            .and_then(|cfg| cfg.proxy.network_policy().ok())
            .map_or((false, None), |policy| {
                let status = NetworkStatus::from(&policy);
                (status.proxy_in_use, status.proxy_scheme)
            });
        let has_saved_session =
            !username.is_empty() && session_file_exists(&paths.work_dir, &username);
        let session_encrypted =
            !username.is_empty() && session_file_is_encrypted(&paths.work_dir, &username);
        let channels_count = config.map_or(0, |cfg| cfg.streamers.len());
        Self {
            id,
            username,
            paths,
            state: String::from("starting"),
            paused: false,
            restarts: 0,
            restarting_since_unix: None,
            last_exit_class: None,
            auth_error: None,
            proxy_in_use,
            proxy_scheme,
            has_saved_session,
            session_encrypted,
            channels_count,
            live: None,
            auth_wake: Arc::new(Notify::new()),
            config_write_lock: Arc::new(Mutex::new(())),
            points_24h_cache: Arc::new(Mutex::new(None)),
            earnings_series_cache: Arc::new(Mutex::new(BTreeMap::new())),
            stop_tx: None,
            join_handle: None,
        }
    }

    fn snapshot(&self) -> AccountSupervisorSnapshot {
        AccountSupervisorSnapshot {
            state: self.state.clone(),
            restarts: self.restarts,
            restarting_since_unix: self.restarting_since_unix,
            last_exit_class: self.last_exit_class.clone(),
        }
    }
}

pub(crate) struct WebControlHub {
    pub(crate) root_paths: AppPaths,
    pub(crate) requested_paths: AppPaths,
    pub(crate) root_config: RwLock<ConfigFile>,
    pub(crate) mode: RwLock<SupervisorMode>,
    pub(crate) accounts: RwLock<BTreeMap<String, ManagedAccountEntry>>,
    auth_flows: Mutex<AuthFlowStore>,
    lifecycle_lock: tokio::sync::Mutex<()>,
    pub(crate) events_tx: broadcast::Sender<tm_web::WebEvent>,
    pub(crate) tokio_handle: tokio::runtime::Handle,
    pub(crate) auth_endpoints: AuthEndpoints,
    pub(crate) twitch_endpoints: TwitchEndpoints,
    pub(crate) global_stop_tx: watch::Sender<bool>,
    pub(crate) global_stop_rx: watch::Receiver<bool>,
    pub(crate) started_at_unix: u64,
    pub(crate) health: crate::status::HealthTracker,
    aggregate_cache: Mutex<Option<(StdInstant, RuntimeStatus)>>,
    aggregate_publisher: Mutex<Option<AggregatePublisherHandle>>,
    pub(crate) hostname: String,
}

impl WebControlHub {
    pub(crate) fn new(
        loaded: LoadedConfig,
        requested_paths: AppPaths,
        tokio_handle: tokio::runtime::Handle,
        auth_endpoints: AuthEndpoints,
        twitch_endpoints: TwitchEndpoints,
    ) -> Result<Arc<Self>> {
        let started_at_unix = unix_now()?;
        let (global_stop_tx, global_stop_rx) = watch::channel(false);
        let (events_tx, _) = broadcast::channel::<tm_web::WebEvent>(64);
        let root_paths = loaded.active_paths;
        let root_cfg = loaded.config;

        let (mode, entries) = if !root_cfg.accounts.is_empty() {
            let mut map = BTreeMap::new();
            for id in &root_cfg.accounts {
                let acct_paths = root_paths.account(id);
                let disk_cfg = preview_config(&acct_paths.config_path)
                    .ok()
                    .map(|preview| preview.config);
                let username = disk_cfg
                    .as_ref()
                    .map(|cfg| {
                        normalize_username(&cfg.username)
                            .unwrap_or_else(|_| cfg.username.trim().to_ascii_lowercase())
                    })
                    .unwrap_or_default();
                map.insert(
                    id.clone(),
                    ManagedAccountEntry::new(id.clone(), username, acct_paths, disk_cfg.as_ref()),
                );
            }
            (SupervisorMode::Multi, map)
        } else if !tm_config::is_placeholder_username(&root_cfg.username) {
            let username = normalize_username(&root_cfg.username)
                .map_err(|_| anyhow!("config.username must be a valid Twitch username"))?;
            let mut map = BTreeMap::new();
            map.insert(
                username.clone(),
                ManagedAccountEntry::new(
                    username.clone(),
                    username,
                    root_paths.clone(),
                    Some(&root_cfg),
                ),
            );
            (SupervisorMode::Single, map)
        } else {
            (SupervisorMode::Setup, BTreeMap::new())
        };

        Ok(Arc::new(Self {
            root_paths,
            requested_paths,
            root_config: RwLock::new(root_cfg),
            mode: RwLock::new(mode),
            accounts: RwLock::new(entries),
            auth_flows: Mutex::new(AuthFlowStore::default()),
            lifecycle_lock: tokio::sync::Mutex::new(()),
            events_tx,
            tokio_handle,
            auth_endpoints,
            twitch_endpoints,
            global_stop_tx,
            global_stop_rx,
            started_at_unix,
            health: crate::status::HealthTracker::default(),
            aggregate_cache: Mutex::new(None),
            aggregate_publisher: Mutex::new(None),
            hostname: resolve_hostname(),
        }))
    }

    pub(crate) fn current_mode(&self) -> SupervisorMode {
        *read_lock(&self.mode)
    }

    pub(crate) fn start_web_server(
        self: &Arc<Self>,
    ) -> Result<Option<tokio::task::JoinHandle<()>>> {
        let web_cfg = read_lock(&self.root_config).web_ui.clone();
        let backend: Arc<dyn tm_web::WebBackend> =
            Arc::new(crate::web::AppWebBackend::managed(Arc::clone(self)));
        crate::web::spawn_web_ui_task(
            &web_cfg,
            backend,
            Some(self.health.clone()),
            self.global_stop_rx.clone(),
        )
    }

    pub(crate) fn start_initial_supervision(self: &Arc<Self>) {
        let mode = self.current_mode();
        match mode {
            SupervisorMode::Setup => {
                self.publish_status_snapshot();
            }
            SupervisorMode::Single | SupervisorMode::Multi => {
                let ids: Vec<String> = read_lock(&self.accounts).keys().cloned().collect();
                for id in ids {
                    self.spawn_account_supervisor(&id);
                }
                if mode == SupervisorMode::Multi {
                    self.ensure_aggregate_publisher();
                }
                self.publish_status_snapshot();
            }
        }
    }

    pub(crate) async fn shutdown(self: &Arc<Self>) {
        let _ = self.global_stop_tx.send(true);
        self.stop_aggregate_publisher().await;

        let pending_cancels: Vec<watch::Sender<bool>> = {
            let store = lock(&self.auth_flows);
            store
                .flows
                .values()
                .map(|flow| flow.cancel_tx.clone())
                .collect()
        };
        for tx in pending_cancels {
            let _ = tx.send(true);
        }

        let handles: Vec<(
            String,
            Option<watch::Sender<bool>>,
            tokio::task::JoinHandle<()>,
        )> = {
            let mut accounts = write_lock(&self.accounts);
            accounts
                .iter_mut()
                .filter_map(|(id, entry)| {
                    let stop_tx = entry.stop_tx.take();
                    entry
                        .join_handle
                        .take()
                        .map(|handle| (id.clone(), stop_tx, handle))
                })
                .collect()
        };
        for (_, stop_tx, _) in &handles {
            if let Some(tx) = stop_tx {
                let _ = tx.send(true);
            }
        }
        for (_, _, handle) in handles {
            let _ = handle.await;
        }
        self.publish_status_snapshot();
    }

    fn spawn_account_supervisor(self: &Arc<Self>, account_id: &str) {
        let (stop_tx, stop_rx) = linked_stop(&self.global_stop_rx);
        let anonymize_root = read_lock(&self.root_config).privacy.anonymize_logs;
        let span_id = if anonymize_root {
            anonymized_key("account", account_id)
        } else {
            account_id.to_string()
        };
        let hub = Arc::clone(self);
        let id = account_id.to_string();
        let span = tracing::info_span!("account", id = %span_id);
        let handle = self.tokio_handle.spawn(
            async move {
                supervise_managed_account(hub, id, stop_rx).await;
            }
            .instrument(span),
        );
        let mut accounts = write_lock(&self.accounts);
        if let Some(entry) = accounts.get_mut(account_id) {
            entry.stop_tx = Some(stop_tx);
            entry.join_handle = Some(handle);
        } else {
            drop(accounts);
            handle.abort();
        }
    }

    fn ensure_aggregate_publisher(self: &Arc<Self>) {
        let mut guard = lock(&self.aggregate_publisher);
        if guard
            .as_ref()
            .is_some_and(|publisher| !publisher.join_handle.is_finished())
        {
            return;
        }
        let (stop_tx, mut stop_rx) = linked_stop(&self.global_stop_rx);
        let hub = Arc::clone(self);
        let join_handle = self.tokio_handle.spawn(async move {
            let mut ticker = tokio::time::interval(AGGREGATE_PUBLISH_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    () = stopped(&mut stop_rx) => return,
                    _ = ticker.tick() => {
                        hub.publish_status_snapshot();
                    }
                }
            }
        });
        *guard = Some(AggregatePublisherHandle {
            stop_tx,
            join_handle,
        });
    }

    async fn stop_aggregate_publisher(&self) {
        let handle = lock(&self.aggregate_publisher).take();
        if let Some(publisher) = handle {
            let _ = publisher.stop_tx.send(true);
            let _ = publisher.join_handle.await;
        }
    }

    fn build_setup_status(&self, now: u64) -> RuntimeStatus {
        build_synthetic_status(
            self.started_at_unix,
            now,
            "setup",
            NetworkStatus::default(),
            Vec::new(),
        )
    }

    fn compute_aggregate_status(&self, now: u64) -> RuntimeStatus {
        let root_cfg = read_lock(&self.root_config).clone();
        let accounts = read_lock(&self.accounts);
        let ordered_ids: Vec<String> = if root_cfg.accounts.is_empty() {
            accounts.keys().cloned().collect()
        } else {
            root_cfg
                .accounts
                .iter()
                .filter(|id| accounts.contains_key(*id))
                .cloned()
                .collect()
        };
        let snapshots: Vec<(String, AccountSupervisorSnapshot, Option<RuntimeStatus>)> =
            ordered_ids
                .iter()
                .filter_map(|id| {
                    let entry = accounts.get(id)?;
                    let sup = entry.snapshot();
                    let child = if let Some(live) = &entry.live {
                        live.status.build_status(now).ok()
                    } else {
                        read_status(&entry.paths.work_dir.join(STATUS_FILE_NAME)).ok()
                    };
                    Some((id.clone(), sup, child))
                })
                .collect();
        drop(accounts);
        let inputs: Vec<(&str, &AccountSupervisorSnapshot, Option<&RuntimeStatus>)> = snapshots
            .iter()
            .map(|(id, sup, child)| (id.as_str(), sup, child.as_ref()))
            .collect();
        let status = merge_aggregate_status(self.started_at_unix, now, &inputs);
        *lock(&self.aggregate_cache) = Some((StdInstant::now(), status.clone()));
        status
    }

    fn cached_aggregate_status(&self, now: u64) -> RuntimeStatus {
        {
            let guard = lock(&self.aggregate_cache);
            if let Some((computed_at, status)) = &*guard {
                if computed_at.elapsed() < AGGREGATE_CACHE_TTL {
                    return status.clone();
                }
            }
        }
        self.compute_aggregate_status(now)
    }

    fn invalidate_aggregate_cache(&self) {
        *lock(&self.aggregate_cache) = None;
    }

    pub(crate) fn publish_status_snapshot(&self) {
        let now = unix_now_infallible();
        let status = match self.current_mode() {
            SupervisorMode::Setup => Some(self.build_setup_status(now)),
            SupervisorMode::Single => {
                let accounts = read_lock(&self.accounts);
                accounts.values().next().and_then(|entry| {
                    if entry.live.is_some() {
                        // When live, the account's own StatusReporter writes root runtime-status.json.
                        None
                    } else {
                        Some(build_synthetic_status(
                            self.started_at_unix,
                            now,
                            &entry.state,
                            NetworkStatus {
                                proxy_in_use: entry.proxy_in_use,
                                proxy_scheme: entry.proxy_scheme.clone(),
                            },
                            Vec::new(),
                        ))
                    }
                })
            }
            SupervisorMode::Multi => Some(self.compute_aggregate_status(now)),
        };
        if let Some(status) = status {
            if let Err(error) =
                atomic_json_write(&self.root_paths.work_dir.join(STATUS_FILE_NAME), &status)
            {
                tracing::warn!(
                    operation = "web-supervisor",
                    %error,
                    "failed to write runtime-status.json"
                );
            }
        }
    }

    fn account_status_value(&self, entry: &ManagedAccountEntry, now: u64) -> Value {
        if let Some(live) = &entry.live {
            if let Ok(status) = live.status.build_status(now) {
                if let Ok(val) = serde_json::to_value(status) {
                    return val;
                }
            }
        }
        if entry.state == "ready" {
            if let Ok(status) = read_status(&entry.paths.work_dir.join(STATUS_FILE_NAME)) {
                if let Ok(val) = serde_json::to_value(status) {
                    return val;
                }
            }
        }
        let synthetic = build_synthetic_status(
            self.started_at_unix,
            now,
            &entry.state,
            NetworkStatus {
                proxy_in_use: entry.proxy_in_use,
                proxy_scheme: entry.proxy_scheme.clone(),
            },
            Vec::new(),
        );
        serde_json::to_value(synthetic).unwrap_or_else(|_| serde_json::json!({}))
    }

    pub(crate) fn status_json_for(&self, account: Option<&str>) -> Value {
        let now = unix_now_infallible();
        match (self.current_mode(), account) {
            (SupervisorMode::Setup, None) => serde_json::to_value(self.build_setup_status(now))
                .unwrap_or_else(|_| serde_json::json!({})),
            (SupervisorMode::Setup, Some(id)) => serde_json::json!({
                "error": format!("account {id:?} not found"),
                "state": "setup",
            }),
            (SupervisorMode::Single, None) => {
                let accounts = read_lock(&self.accounts);
                match accounts.values().next() {
                    Some(entry) => self.account_status_value(entry, now),
                    None => serde_json::to_value(self.build_setup_status(now))
                        .unwrap_or_else(|_| serde_json::json!({})),
                }
            }
            (SupervisorMode::Single | SupervisorMode::Multi, Some(id)) => {
                let accounts = read_lock(&self.accounts);
                match accounts.get(id) {
                    Some(entry) => self.account_status_value(entry, now),
                    None => serde_json::json!({
                        "error": format!("account {id:?} not found"),
                        "state": "unknown",
                    }),
                }
            }
            (SupervisorMode::Multi, None) => {
                serde_json::to_value(self.cached_aggregate_status(now))
                    .unwrap_or_else(|_| serde_json::json!({}))
            }
        }
    }

    fn build_account_cards(&self, now: u64) -> Vec<AccountCardInfo> {
        let root_cfg = read_lock(&self.root_config).clone();
        let pending_by_target: BTreeMap<String, PublicAuthFlow> = {
            let flows = lock(&self.auth_flows);
            flows
                .flows
                .iter()
                .map(|(k, v)| (k.clone(), v.public.clone()))
                .collect()
        };
        let accounts = read_lock(&self.accounts);
        let ordered_ids: Vec<String> = if root_cfg.accounts.is_empty() {
            accounts.keys().cloned().collect()
        } else {
            let mut ids: Vec<String> = root_cfg
                .accounts
                .iter()
                .filter(|id| accounts.contains_key(*id))
                .cloned()
                .collect();
            for id in accounts.keys() {
                if !ids.contains(id) {
                    ids.push(id.clone());
                }
            }
            ids
        };

        ordered_ids
            .into_iter()
            .filter_map(|id| {
                let entry = accounts.get(&id)?;
                let child = if let Some(live) = &entry.live {
                    live.status.build_status(now).ok()
                } else if entry.state == "ready" {
                    read_status(&entry.paths.work_dir.join(STATUS_FILE_NAME)).ok()
                } else {
                    None
                };
                let pending_auth = pending_by_target.get(&id).cloned();
                let watch_slots_active = child
                    .as_ref()
                    .map(|c| c.watch_slots.iter().filter(|slot| slot.selected).count());
                let active_drops = child.as_ref().map(|c| {
                    c.counters
                        .drop_progress
                        .iter()
                        .filter(|drop| !drop.is_claimed)
                        .count()
                });
                Some(AccountCardInfo {
                    id: entry.id.clone(),
                    username: entry.username.clone(),
                    state: entry.state.clone(),
                    paused: entry.paused,
                    has_saved_session: entry.has_saved_session,
                    session_encrypted: entry.session_encrypted,
                    proxy_in_use: entry.proxy_in_use,
                    proxy_scheme: entry.proxy_scheme.clone(),
                    restarts: entry.restarts,
                    restarting_since_unix: entry.restarting_since_unix,
                    last_exit_class: entry.last_exit_class.clone(),
                    auth_error: entry.auth_error.clone(),
                    heartbeat_at_unix: child.as_ref().map(|c| c.heartbeat_at_unix),
                    session_points: child.as_ref().and_then(|c| c.earnings.session_points),
                    today_points: child.as_ref().and_then(|c| c.earnings.today_points),
                    channels_count: entry.channels_count,
                    watch_slots_active,
                    active_drops,
                    pending_auth,
                })
            })
            .collect()
    }

    pub(crate) fn dashboard_json_for(
        &self,
        account: Option<&str>,
        recent_events: Vec<tm_web::WebEvent>,
    ) -> Value {
        let now_unix = unix_now_infallible();
        let mode = self.current_mode();
        let account_cards = self.build_account_cards(now_unix);
        let pending_new_auth = lock(&self.auth_flows)
            .flows
            .get(NEW_ACCOUNT_TARGET)
            .map(|flow| flow.public.clone());

        let selected_id: Option<String> = match (mode, account) {
            (SupervisorMode::Single, None) => read_lock(&self.accounts).keys().next().cloned(),
            (SupervisorMode::Single | SupervisorMode::Multi, Some(id)) => {
                let accounts = read_lock(&self.accounts);
                accounts.contains_key(id).then(|| id.to_string())
            }
            (SupervisorMode::Setup, _) | (SupervisorMode::Multi, None) => None,
        };

        if let Some(ref sel_id) = selected_id {
            if let Some(payload) = self.build_selected_dashboard_json(
                sel_id,
                mode,
                now_unix,
                &account_cards,
                pending_new_auth.as_ref(),
                &recent_events,
            ) {
                return payload;
            }
        }

        let status_val = self.status_json_for(None);
        let host = build_host_meta(&self.hostname, &status_val, now_unix, None);
        serde_json::to_value(DashboardPayload {
            status: status_val,
            mode: mode.as_str(),
            setup_required: mode == SupervisorMode::Setup,
            multi_account: mode == SupervisorMode::Multi,
            selected_account: None,
            selected_username: None,
            account_state: None,
            account_auth_error: None,
            accounts: account_cards,
            pending_new_auth,
            host,
            slot_pins: [None, None],
            watch_slots: Vec::new(),
            channels: Vec::new(),
            recent_events,
        })
        .unwrap_or_else(|_| serde_json::json!({}))
    }

    fn build_selected_dashboard_json(
        &self,
        sel_id: &str,
        mode: SupervisorMode,
        now_unix: u64,
        account_cards: &[AccountCardInfo],
        pending_new_auth: Option<&PublicAuthFlow>,
        recent_events: &[tm_web::WebEvent],
    ) -> Option<Value> {
        let selected_snapshot = {
            let accounts = read_lock(&self.accounts);
            accounts.get(sel_id).map(|entry| {
                let status_val = self.account_status_value(entry, now_unix);
                (
                    entry.username.clone(),
                    entry.state.clone(),
                    entry.auth_error.clone(),
                    entry.session_encrypted,
                    entry.paths.clone(),
                    Arc::clone(&entry.points_24h_cache),
                    entry.live.clone(),
                    status_val,
                )
            })
        }?;
        let (
            username,
            account_state,
            account_auth_error,
            session_encrypted,
            paths,
            points_cache,
            live_opt,
            status_val,
        ) = selected_snapshot;
        let points_24h = cached_channel_points_24h(&paths.work_dir, &points_cache, now_unix);
        if let Some(live) = live_opt {
            return Some(self.build_live_selected_dashboard_json(
                sel_id,
                &username,
                &account_state,
                account_auth_error,
                mode,
                now_unix,
                account_cards,
                pending_new_auth,
                recent_events,
                &points_24h,
                &live,
                status_val,
            ));
        }

        let disk_streamers = preview_config(&paths.config_path)
            .map(|p| p.config.streamers)
            .unwrap_or_default();
        let offline_views: Vec<tm_runtime::WebStreamerView> = disk_streamers
            .into_iter()
            .map(|login| tm_runtime::WebStreamerView {
                username: login,
                channel_id: String::new(),
                channel_points: 0,
                is_online: false,
                discovered: false,
                game_name: String::new(),
                has_active_drop_campaign: false,
                drop_watch_target: None,
                watch_streak_missing: false,
                last_server_confirmed_points_at: None,
                last_context_observed_at: None,
            })
            .collect();
        let channels = build_channels(&offline_views, &[], &points_24h, &[]);
        let host = build_host_meta(
            &self.hostname,
            &status_val,
            now_unix,
            Some(session_encrypted),
        );
        Some(
            serde_json::to_value(DashboardPayload {
                status: status_val,
                mode: mode.as_str(),
                setup_required: false,
                multi_account: mode == SupervisorMode::Multi,
                selected_account: Some(sel_id.to_string()),
                selected_username: Some(username),
                account_state: Some(account_state),
                account_auth_error,
                accounts: account_cards.to_vec(),
                pending_new_auth: pending_new_auth.cloned(),
                host,
                slot_pins: [None, None],
                watch_slots: Vec::new(),
                channels,
                recent_events: recent_events.to_vec(),
            })
            .unwrap_or_else(|_| serde_json::json!({})),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_live_selected_dashboard_json(
        &self,
        sel_id: &str,
        username: &str,
        account_state: &str,
        account_auth_error: Option<String>,
        mode: SupervisorMode,
        now_unix: u64,
        account_cards: &[AccountCardInfo],
        pending_new_auth: Option<&PublicAuthFlow>,
        recent_events: &[tm_web::WebEvent],
        points_24h: &BTreeMap<String, i64>,
        live: &LiveAccountContext,
        status_val: Value,
    ) -> Value {
        let snapshot = self
            .tokio_handle
            .block_on(live.runtime.web_dashboard_snapshot())
            .ok();
        let slot_pins = snapshot
            .as_ref()
            .map_or([None, None], |snap| snap.manual_slot_pins.clone());
        let resolved_slots = resolve_watch_slots(&status_val, snapshot.as_ref(), &slot_pins);
        let drop_progress = extract_drop_progress(&status_val);
        let channels = snapshot
            .as_ref()
            .map(|snap| {
                build_channels(&snap.streamers, &resolved_slots, points_24h, &drop_progress)
            })
            .unwrap_or_default();
        let host = build_host_meta(
            &self.hostname,
            &status_val,
            now_unix,
            Some(live.session_store_encrypted),
        );
        serde_json::to_value(DashboardPayload {
            status: status_val,
            mode: mode.as_str(),
            setup_required: false,
            multi_account: mode == SupervisorMode::Multi,
            selected_account: Some(sel_id.to_string()),
            selected_username: Some(username.to_string()),
            account_state: Some(account_state.to_string()),
            account_auth_error,
            accounts: account_cards.to_vec(),
            pending_new_auth: pending_new_auth.cloned(),
            host,
            slot_pins,
            watch_slots: resolved_slots,
            channels,
            recent_events: recent_events.to_vec(),
        })
        .unwrap_or_else(|_| serde_json::json!({}))
    }

    fn resolve_target_id(&self, account: Option<&str>) -> Result<String, tm_web::WebApiError> {
        let mode = self.current_mode();
        match (mode, account) {
            (SupervisorMode::Setup, Some(id)) => Err(tm_web::WebApiError::NotFound(format!(
                "account {id:?} not found"
            ))),
            (SupervisorMode::Setup, None) => Err(tm_web::WebApiError::Unavailable(String::from(
                "no Twitch account is configured yet; complete setup first",
            ))),
            (SupervisorMode::Single, None) => read_lock(&self.accounts)
                .keys()
                .next()
                .cloned()
                .ok_or_else(|| {
                    tm_web::WebApiError::Unavailable(String::from("no account configured"))
                }),
            (SupervisorMode::Single | SupervisorMode::Multi, Some(id)) => {
                if read_lock(&self.accounts).contains_key(id) {
                    Ok(id.to_string())
                } else {
                    Err(tm_web::WebApiError::NotFound(format!(
                        "account {id:?} not found"
                    )))
                }
            }
            (SupervisorMode::Multi, None) => Err(tm_web::WebApiError::Unavailable(String::from(
                "account query parameter is required in multi-account mode",
            ))),
        }
    }

    fn with_account_target<R>(
        &self,
        account: Option<&str>,
        op: impl FnOnce(&AccountWebTarget<'_>) -> Result<R, tm_web::WebApiError>,
    ) -> Result<(String, R), tm_web::WebApiError> {
        let id = self.resolve_target_id(account)?;
        let (paths, config_write_lock, earnings_series_cache, live) = {
            let accounts = read_lock(&self.accounts);
            let entry = accounts.get(&id).ok_or_else(|| {
                tm_web::WebApiError::NotFound(format!("account {id:?} not found"))
            })?;
            (
                entry.paths.clone(),
                Arc::clone(&entry.config_write_lock),
                Arc::clone(&entry.earnings_series_cache),
                entry.live.clone(),
            )
        };
        let validate_config_fn = match self.current_mode() {
            SupervisorMode::Multi => validate_web_saved_account_config,
            SupervisorMode::Single | SupervisorMode::Setup => validate_web_saved_config,
        };
        let target = AccountWebTarget {
            work_dir: &paths.work_dir,
            config_path: &paths.config_path,
            config_write_lock: &config_write_lock,
            earnings_series_cache: &earnings_series_cache,
            tokio_handle: &self.tokio_handle,
            runtime: live.as_ref().map(|ctx| &ctx.runtime),
            running_config: live.as_ref().map(|ctx| ctx.running_config.as_ref()),
            reload_wake: live.as_ref().map(|ctx| &ctx.reload_wake),
            validate_config_fn,
        };
        let result = op(&target)?;
        Ok((id, result))
    }

    pub(crate) fn earnings_json_for(
        &self,
        range: &str,
        account: Option<&str>,
    ) -> Result<Value, tm_web::WebApiError> {
        let now_unix = unix_now_infallible();
        let (_, value) = self.with_account_target(account, |target| {
            cached_earnings_series_json(
                target.work_dir,
                target.earnings_series_cache,
                range,
                now_unix,
            )
        })?;
        Ok(value)
    }

    pub(crate) fn request_for(
        &self,
        action: tm_web::WebAction,
        account: Option<&str>,
    ) -> Result<(), tm_web::WebActionError> {
        let id = self
            .resolve_target_id(account)
            .map_err(|err| tm_web::WebActionError::Unavailable(err.to_string()))?;
        let live = {
            let accounts = read_lock(&self.accounts);
            accounts.get(&id).and_then(|entry| entry.live.clone())
        };
        let Some(live) = live else {
            return Err(tm_web::WebActionError::Unavailable(format!(
                "account {id} is not currently running"
            )));
        };
        match action {
            tm_web::WebAction::ReloadConfig => {
                live.reload_wake.notify_one();
                Ok(())
            }
            tm_web::WebAction::ClaimDrops => match live.drops_wake {
                Some(wake) => {
                    wake.notify_one();
                    Ok(())
                }
                None => Err(tm_web::WebActionError::Unavailable(String::from(
                    "drop claim loop is not enabled for this configuration",
                ))),
            },
        }
    }

    pub(crate) fn set_watch_slots_for(
        &self,
        body: &Value,
        account: Option<&str>,
        recent_events: Vec<tm_web::WebEvent>,
    ) -> Result<Value, tm_web::WebApiError> {
        let id = self.resolve_target_id(account)?;
        let status_val = self.status_json_for(Some(&id));
        let (_, normalized) = self.with_account_target(Some(&id), |target| {
            set_watch_slots_for_target(target, body, &status_val)
        })?;
        Ok(serde_json::json!({
            "ok": true,
            "slot_pins": normalized,
            "dashboard": self.dashboard_json_for(Some(&id), recent_events),
        }))
    }

    pub(crate) fn get_config_json_for(
        &self,
        account: Option<&str>,
    ) -> Result<Value, tm_web::WebApiError> {
        let (_, value) = self.with_account_target(account, get_config_json_for_target)?;
        Ok(value)
    }

    pub(crate) fn update_config_json_for(
        &self,
        body: &Value,
        account: Option<&str>,
    ) -> Result<Value, tm_web::WebApiError> {
        let (id, (value, saved_cfg)) = self.with_account_target(account, |target| {
            update_config_json_for_target(target, body)
        })?;
        self.sync_entry_config_metadata(&id, &saved_cfg);
        Ok(value)
    }

    pub(crate) fn add_channel_for(
        &self,
        body: &Value,
        account: Option<&str>,
    ) -> Result<Value, tm_web::WebApiError> {
        let (id, (value, count)) =
            self.with_account_target(account, |target| add_channel_for_target(target, body))?;
        self.update_entry_channels_count(&id, count);
        Ok(value)
    }

    pub(crate) fn remove_channel_for(
        &self,
        login: &str,
        account: Option<&str>,
    ) -> Result<Value, tm_web::WebApiError> {
        let (id, (value, count)) =
            self.with_account_target(account, |target| remove_channel_for_target(target, login))?;
        self.update_entry_channels_count(&id, count);
        Ok(value)
    }

    pub(crate) fn update_channel_override_for(
        &self,
        login: &str,
        body: Value,
        account: Option<&str>,
    ) -> Result<Value, tm_web::WebApiError> {
        let (_, value) = self.with_account_target(account, |target| {
            update_channel_override_for_target(target, login, body)
        })?;
        Ok(value)
    }

    fn update_entry_channels_count(&self, id: &str, count: usize) {
        let mut accounts = write_lock(&self.accounts);
        if let Some(entry) = accounts.get_mut(id) {
            entry.channels_count = count;
        }
    }

    fn sync_entry_config_metadata(&self, id: &str, cfg: &ConfigFile) {
        let (proxy_in_use, proxy_scheme) =
            cfg.proxy
                .network_policy()
                .ok()
                .map_or((false, None), |policy| {
                    let status = NetworkStatus::from(&policy);
                    (status.proxy_in_use, status.proxy_scheme)
                });
        {
            let mut accounts = write_lock(&self.accounts);
            if let Some(entry) = accounts.get_mut(id) {
                entry.channels_count = cfg.streamers.len();
                entry.proxy_in_use = proxy_in_use;
                entry.proxy_scheme = proxy_scheme;
            }
        }
        if self.current_mode() == SupervisorMode::Single {
            *write_lock(&self.root_config) = cfg.clone();
        }
    }

    pub(crate) fn list_accounts(&self) -> Value {
        let now = unix_now_infallible();
        let mode = self.current_mode();
        let accounts = self.build_account_cards(now);
        let default_account = accounts.first().map(|a| a.id.clone());
        let pending_new_auth = lock(&self.auth_flows)
            .flows
            .get(NEW_ACCOUNT_TARGET)
            .map(|flow| flow.public.clone());
        serde_json::json!({
            "mode": mode.as_str(),
            "setup_required": mode == SupervisorMode::Setup,
            "multi_account": mode == SupervisorMode::Multi,
            "max_accounts": MAX_ACCOUNTS,
            "default_account": default_account,
            "accounts": accounts,
            "pending_new_auth": pending_new_auth,
        })
    }

    pub(crate) async fn start_account_arc(
        self: &Arc<Self>,
        account_id: &str,
    ) -> Result<Value, tm_web::WebApiError> {
        if !tm_config::is_valid_account_id(account_id) {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "invalid account id",
            )));
        }
        let _guard = self.lifecycle_lock.lock().await;
        let existing_handle = {
            let mut accounts = write_lock(&self.accounts);
            let Some(entry) = accounts.get_mut(account_id) else {
                return Err(tm_web::WebApiError::NotFound(format!(
                    "account {account_id:?} not found"
                )));
            };
            if !entry.paused
                && entry
                    .join_handle
                    .as_ref()
                    .is_some_and(|handle| !handle.is_finished())
            {
                return Ok(serde_json::json!({
                    "ok": true,
                    "id": account_id,
                    "state": entry.state,
                }));
            }
            if let Some(tx) = entry.stop_tx.take() {
                let _ = tx.send(true);
            }
            entry.join_handle.take()
        };
        if let Some(handle) = existing_handle {
            let _ = handle.await;
        }
        {
            let mut accounts = write_lock(&self.accounts);
            let Some(entry) = accounts.get_mut(account_id) else {
                return Err(tm_web::WebApiError::NotFound(format!(
                    "account {account_id:?} not found"
                )));
            };
            entry.paused = false;
            entry.state = String::from("starting");
            entry.restarting_since_unix = None;
            entry.last_exit_class = None;
            entry.auth_error = None;
        }
        self.spawn_account_supervisor(account_id);
        self.invalidate_aggregate_cache();
        self.publish_status_snapshot();
        Ok(serde_json::json!({
            "ok": true,
            "id": account_id,
            "state": "starting",
        }))
    }

    pub(crate) async fn stop_account_arc(
        self: &Arc<Self>,
        account_id: &str,
    ) -> Result<Value, tm_web::WebApiError> {
        if !tm_config::is_valid_account_id(account_id) {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "invalid account id",
            )));
        }
        let _guard = self.lifecycle_lock.lock().await;
        let (stop_tx, join_handle) = {
            let mut accounts = write_lock(&self.accounts);
            let Some(entry) = accounts.get_mut(account_id) else {
                return Err(tm_web::WebApiError::NotFound(format!(
                    "account {account_id:?} not found"
                )));
            };
            entry.paused = true;
            (entry.stop_tx.take(), entry.join_handle.take())
        };
        if let Some(tx) = stop_tx {
            let _ = tx.send(true);
        }
        if let Some(handle) = join_handle {
            let _ = handle.await;
        }
        {
            let mut accounts = write_lock(&self.accounts);
            if let Some(entry) = accounts.get_mut(account_id) {
                entry.paused = true;
                entry.state = String::from("paused");
                entry.restarting_since_unix = None;
                entry.live = None;
            }
        }
        self.invalidate_aggregate_cache();
        self.publish_status_snapshot();
        Ok(serde_json::json!({
            "ok": true,
            "id": account_id,
            "state": "paused",
        }))
    }

    pub(crate) async fn remove_account_arc(
        self: &Arc<Self>,
        account_id: &str,
        delete_data: bool,
    ) -> Result<Value, tm_web::WebApiError> {
        if !tm_config::is_valid_account_id(account_id) {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "invalid account id",
            )));
        }
        let _guard = self.lifecycle_lock.lock().await;

        let (stop_tx, join_handle) = {
            let mut accounts = write_lock(&self.accounts);
            let Some(entry) = accounts.get_mut(account_id) else {
                return Err(tm_web::WebApiError::NotFound(format!(
                    "account {account_id:?} not found"
                )));
            };
            (entry.stop_tx.take(), entry.join_handle.take())
        };
        self.cancel_pending_flow_for_target(account_id);
        if let Some(tx) = stop_tx {
            let _ = tx.send(true);
        }
        if let Some(handle) = join_handle {
            let _ = handle.await;
        }

        let current_mode = self.current_mode();
        let removed_entry = write_lock(&self.accounts)
            .remove(account_id)
            .ok_or_else(|| {
                tm_web::WebApiError::NotFound(format!("account {account_id:?} not found"))
            })?;

        let new_mode = match current_mode {
            SupervisorMode::Multi => {
                let mut root_cfg = preview_config(&self.root_paths.config_path)
                    .map_or_else(|_| read_lock(&self.root_config).clone(), |p| p.config);
                root_cfg.accounts.retain(|id| id != account_id);
                let transitioned_to_setup = root_cfg.accounts.is_empty();
                if transitioned_to_setup {
                    root_cfg.username.clear();
                }
                save_config_file(
                    &self.root_paths.config_path,
                    &root_cfg,
                    validate_web_saved_config,
                )
                .map_err(map_config_error)?;
                *write_lock(&self.root_config) = root_cfg;
                if transitioned_to_setup {
                    *write_lock(&self.mode) = SupervisorMode::Setup;
                }
                if delete_data {
                    tm_config::remove_account_data_dir(&self.root_paths, account_id)
                        .map_err(map_config_error)?;
                }
                if transitioned_to_setup {
                    self.stop_aggregate_publisher().await;
                    SupervisorMode::Setup
                } else {
                    SupervisorMode::Multi
                }
            }
            SupervisorMode::Single => {
                let mut root_cfg = preview_config(&self.root_paths.config_path)
                    .map_or_else(|_| read_lock(&self.root_config).clone(), |p| p.config);
                root_cfg.username.clear();
                root_cfg.accounts.clear();
                save_config_file(
                    &self.root_paths.config_path,
                    &root_cfg,
                    validate_web_saved_config,
                )
                .map_err(map_config_error)?;
                *write_lock(&self.root_config) = root_cfg;
                *write_lock(&self.mode) = SupervisorMode::Setup;
                if delete_data && !removed_entry.username.is_empty() {
                    remove_single_account_cookies(
                        &self.root_paths.work_dir,
                        &removed_entry.username,
                    )?;
                }
                SupervisorMode::Setup
            }
            SupervisorMode::Setup => SupervisorMode::Setup,
        };

        self.invalidate_aggregate_cache();
        self.publish_status_snapshot();
        let _ = self.events_tx.send(tm_web::WebEvent {
            event: String::from("account_removed"),
            message: format!("Removed account {account_id}"),
            timestamp_unix: unix_now_infallible(),
        });
        Ok(serde_json::json!({
            "ok": true,
            "removed": account_id,
            "delete_data": delete_data,
            "mode": new_mode.as_str(),
        }))
    }

    pub(crate) async fn start_device_auth(
        self: &Arc<Self>,
        body: Value,
    ) -> Result<Value, tm_web::WebApiError> {
        let req = parse_auth_request_body(&body, false)?;
        let target_key = req
            .account
            .as_deref()
            .unwrap_or(NEW_ACCOUNT_TARGET)
            .to_string();

        let (network, include_predictions) = self.validate_auth_inputs(&req)?;
        self.enforce_cooldown_and_cancel_pending(&target_key)?;

        let http_client =
            build_http_client(&network).map_err(|err| http_client_setup_error("auth", err))?;
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            http_client.clone(),
            self.auth_endpoints.clone(),
        );
        let device_id = generate_device_id();
        let scopes = tm_auth::device_flow_scope_for_eventsub(include_predictions);
        let prompt = auth_client
            .request_device_code_with_scope(&device_id, &scopes)
            .await
            .map_err(|err| map_auth_client_error(&err))?;

        let started_at_unix = unix_now_infallible();
        let expires_at_unix = started_at_unix.saturating_add(prompt.expires_in.as_secs());
        let public = PublicAuthFlow {
            target: target_key.clone(),
            status: String::from("pending"),
            user_code: prompt.user_code,
            verification_uri: prompt.verification_uri,
            started_at_unix,
            expires_at_unix,
            discovered_login: None,
            account_id: None,
            error: None,
        };
        let (cancel_tx, cancel_rx) = linked_stop(&self.global_stop_rx);
        let flow_id = self.register_auth_flow(&target_key, public.clone(), cancel_tx);

        let hub = Arc::clone(self);
        let poller_target = target_key;
        let device_code = prompt.device_code;
        let expires_in = prompt.expires_in;
        let initial_interval = prompt.interval;
        self.tokio_handle.spawn(async move {
            poll_device_auth_flow(
                hub,
                flow_id,
                poller_target,
                auth_client,
                device_id,
                device_code,
                initial_interval,
                expires_in,
                cancel_rx,
                req,
            )
            .await;
        });

        Ok(serde_json::json!({
            "ok": true,
            "flow": public,
        }))
    }

    fn enforce_cooldown_and_cancel_pending(
        &self,
        target_key: &str,
    ) -> Result<(), tm_web::WebApiError> {
        let prev_cancel_tx = {
            let mut store = lock(&self.auth_flows);
            if let Some(&last_started) = store.cooldowns.get(target_key) {
                let elapsed = last_started.elapsed();
                if elapsed < DEVICE_AUTH_COOLDOWN {
                    let retry_after_seconds = DEVICE_AUTH_COOLDOWN
                        .saturating_sub(elapsed)
                        .as_secs()
                        .max(1);
                    return Err(tm_web::WebApiError::RateLimited {
                        retry_after_seconds,
                    });
                }
            }
            store
                .cooldowns
                .insert(target_key.to_string(), StdInstant::now());
            store
                .flows
                .get(target_key)
                .filter(|flow| flow.public.status == "pending")
                .map(|flow| flow.cancel_tx.clone())
        };
        if let Some(cancel_tx) = prev_cancel_tx {
            let _ = cancel_tx.send(true);
        }
        Ok(())
    }

    fn enforce_import_cooldown(&self, target_key: &str) -> Result<(), tm_web::WebApiError> {
        let mut store = lock(&self.auth_flows);
        if let Some(&last_started) = store.import_cooldowns.get(target_key) {
            let elapsed = last_started.elapsed();
            if elapsed < DEVICE_AUTH_COOLDOWN {
                let retry_after_seconds = DEVICE_AUTH_COOLDOWN
                    .saturating_sub(elapsed)
                    .as_secs()
                    .max(1);
                return Err(tm_web::WebApiError::RateLimited {
                    retry_after_seconds,
                });
            }
        }
        store
            .import_cooldowns
            .insert(target_key.to_string(), StdInstant::now());
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn clear_import_cooldowns_for_test(&self) {
        lock(&self.auth_flows).import_cooldowns.clear();
    }

    fn register_auth_flow(
        &self,
        target_key: &str,
        public: PublicAuthFlow,
        cancel_tx: watch::Sender<bool>,
    ) -> u64 {
        let mut store = lock(&self.auth_flows);
        store.next_flow_id = store.next_flow_id.saturating_add(1);
        let flow_id = store.next_flow_id;
        if let Some(existing) = store.flows.get(target_key) {
            if existing.public.status == "pending" {
                let _ = existing.cancel_tx.send(true);
            }
        }
        store.flows.insert(
            target_key.to_string(),
            ActiveAuthFlow {
                flow_id,
                public,
                cancel_tx,
            },
        );
        flow_id
    }

    pub(crate) fn device_auth_status(&self, target: Option<&str>) -> Value {
        let key = target
            .filter(|s| !s.is_empty())
            .unwrap_or(NEW_ACCOUNT_TARGET);
        let flow = lock(&self.auth_flows)
            .flows
            .get(key)
            .map(|entry| entry.public.clone());
        serde_json::json!({ "flow": flow })
    }

    pub(crate) fn cancel_device_auth(&self, body: &Value) -> Result<Value, tm_web::WebApiError> {
        let target = match body.get("target").or_else(|| body.get("account")) {
            None | Some(Value::Null) => NEW_ACCOUNT_TARGET,
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    NEW_ACCOUNT_TARGET
                } else {
                    trimmed
                }
            }
            Some(_) => {
                return Err(tm_web::WebApiError::BadRequest(String::from(
                    "target must be a string",
                )));
            }
        };
        let cancelled = self.cancel_pending_flow_for_target(target);
        Ok(serde_json::json!({
            "ok": true,
            "cancelled": cancelled,
        }))
    }

    fn cancel_pending_flow_for_target(&self, target: &str) -> bool {
        let mut store = lock(&self.auth_flows);
        if let Some(flow) = store.flows.get_mut(target) {
            if flow.public.status == "pending" {
                let _ = flow.cancel_tx.send(true);
                flow.public.status = String::from("cancelled");
                return true;
            }
        }
        false
    }

    pub(crate) async fn import_auth_token(
        self: &Arc<Self>,
        body: Value,
    ) -> Result<Value, tm_web::WebApiError> {
        let req = parse_auth_request_body(&body, true)?;
        let token = req
            .token
            .as_deref()
            .ok_or_else(|| tm_web::WebApiError::BadRequest(String::from("token is required")))?;
        let (network, _) = self.validate_auth_inputs(&req)?;
        let target_key = req.account.as_deref().unwrap_or(NEW_ACCOUNT_TARGET);
        self.enforce_import_cooldown(target_key)?;

        let http_client =
            build_http_client(&network).map_err(|err| http_client_setup_error("auth", err))?;
        let auth_client =
            TwitchAuthClient::with_client_and_endpoints(http_client, self.auth_endpoints.clone());
        let device_id = generate_device_id();
        let validation = auth_client
            .validate_token_identity(token, &device_id, DEFAULT_USER_AGENT)
            .await
            .map_err(|err| map_auth_validation_error(&err))?;
        let client_id_warning = validation.client_id.as_deref() != Some(tm_twitch::CLIENT_ID);

        let tokens = IssuedTokens {
            access_token: token.to_string(),
            refresh_token: None,
        };
        let committed = self
            .commit_authenticated_session(
                req.account.as_deref(),
                req.account_id.as_deref(),
                req.proxy.as_deref(),
                req.copy_from.as_deref(),
                tokens,
                validation,
            )
            .await?;

        self.cancel_pending_flow_for_target(target_key);

        Ok(serde_json::json!({
            "ok": true,
            "account_id": committed.account_id,
            "login": committed.login,
            "mode": committed.mode,
            "promoted": committed.promoted,
            "client_id_warning": client_id_warning,
        }))
    }

    fn validate_auth_inputs(
        &self,
        req: &ParsedAuthRequest,
    ) -> Result<(NetworkPolicy, bool), tm_web::WebApiError> {
        if let Some(target_id) = req.account.as_deref() {
            if !tm_config::is_valid_account_id(target_id) {
                return Err(tm_web::WebApiError::BadRequest(String::from(
                    "invalid account id",
                )));
            }
            let accounts = read_lock(&self.accounts);
            let Some(entry) = accounts.get(target_id) else {
                return Err(tm_web::WebApiError::NotFound(format!(
                    "account {target_id:?} not found"
                )));
            };
            if let Some(proxy_raw) = req.proxy.as_deref() {
                tm_config::validate_web_proxy_url(proxy_raw).map_err(map_config_error)?;
            }
            let cfg = preview_config(&entry.paths.config_path)
                .map_or_else(|_| ConfigFile::default(), |p| p.config);
            let network = cfg.proxy.network_policy().map_err(map_config_error)?;
            let include_predictions = req
                .include_predictions
                .unwrap_or(cfg.betting_make_predictions);
            return Ok((network, include_predictions));
        }

        // New account validation
        let accounts = read_lock(&self.accounts);
        if accounts.len() >= MAX_ACCOUNTS {
            return Err(tm_web::WebApiError::Conflict(format!(
                "at most {MAX_ACCOUNTS} accounts are supported"
            )));
        }
        if let Some(custom_id) = req.account_id.as_deref() {
            if !tm_config::is_valid_account_id(custom_id) {
                return Err(tm_web::WebApiError::BadRequest(String::from(
                    "account_id must be 1-25 lowercase ASCII letters, digits, or underscores",
                )));
            }
            if accounts.contains_key(custom_id) {
                return Err(tm_web::WebApiError::Conflict(format!(
                    "account id {custom_id:?} is already in use"
                )));
            }
        }
        let template_predictions = if let Some(src_id) = req.copy_from.as_deref() {
            if !tm_config::is_valid_account_id(src_id) {
                return Err(tm_web::WebApiError::BadRequest(String::from(
                    "copy_from must be a valid account id",
                )));
            }
            let Some(src_entry) = accounts.get(src_id) else {
                return Err(tm_web::WebApiError::NotFound(format!(
                    "copy_from account {src_id:?} not found"
                )));
            };
            preview_config(&src_entry.paths.config_path)
                .map(|p| p.config.betting_make_predictions)
                .unwrap_or(false)
        } else {
            false
        };
        drop(accounts);

        let network = if let Some(proxy_raw) = req.proxy.as_deref() {
            tm_config::validate_web_proxy_url(proxy_raw).map_err(map_config_error)?;
            ProxySetting::from_setting(proxy_raw)
                .network_policy()
                .map_err(map_config_error)?
        } else if self.current_mode() == SupervisorMode::Setup {
            read_lock(&self.root_config)
                .proxy
                .network_policy()
                .map_err(map_config_error)?
        } else {
            ProxySetting::default()
                .network_policy()
                .map_err(map_config_error)?
        };

        let include_predictions = req.include_predictions.unwrap_or(template_predictions);
        Ok((network, include_predictions))
    }

    #[allow(clippy::too_many_lines)]
    async fn commit_authenticated_session(
        self: &Arc<Self>,
        target_account: Option<&str>,
        requested_account_id: Option<&str>,
        proxy: Option<&str>,
        copy_from: Option<&str>,
        tokens: IssuedTokens,
        validation: LoginValidation,
    ) -> Result<CommitAuthOutcome, tm_web::WebApiError> {
        let _guard = self.lifecycle_lock.lock().await;

        if let Some(target_id) = target_account {
            let (existing_username, existing_paths) = {
                let accounts = read_lock(&self.accounts);
                let Some(entry) = accounts.get(target_id) else {
                    return Err(tm_web::WebApiError::NotFound(format!(
                        "account {target_id:?} not found"
                    )));
                };
                (entry.username.clone(), entry.paths.clone())
            };
            if !validation.login.eq_ignore_ascii_case(&existing_username) {
                return Err(tm_web::WebApiError::BadRequest(format!(
                    "Signed in as @{}, expected @{} — switch Twitch account and try again",
                    validation.login, existing_username
                )));
            }
            let encrypted = save_authenticated_session(
                &existing_paths.work_dir,
                &existing_username,
                &tokens,
                &validation,
            )?;
            let (wake, restart_handles) = {
                let mut accounts = write_lock(&self.accounts);
                if let Some(entry) = accounts.get_mut(target_id) {
                    entry.auth_error = None;
                    entry.has_saved_session = true;
                    entry.session_encrypted = encrypted;
                    if !entry.paused && entry.live.is_some() {
                        entry.state = String::from("starting");
                        entry.restarting_since_unix = None;
                        entry.last_exit_class = None;
                        (None, Some((entry.stop_tx.take(), entry.join_handle.take())))
                    } else {
                        ((!entry.paused).then(|| Arc::clone(&entry.auth_wake)), None)
                    }
                } else {
                    (None, None)
                }
            };
            if let Some((stop_tx, join_handle)) = restart_handles {
                if let Some(tx) = stop_tx {
                    let _ = tx.send(true);
                }
                if let Some(handle) = join_handle {
                    let _ = handle.await;
                }
                {
                    let mut accounts = write_lock(&self.accounts);
                    if let Some(entry) = accounts.get_mut(target_id) {
                        entry.live = None;
                    }
                }
                self.spawn_account_supervisor(target_id);
            } else if let Some(wake) = wake {
                wake.notify_one();
            }
            self.invalidate_aggregate_cache();
            self.publish_status_snapshot();
            let _ = self.events_tx.send(tm_web::WebEvent {
                event: String::from("auth_completed"),
                message: format!("Twitch sign-in completed for @{existing_username}"),
                timestamp_unix: unix_now_infallible(),
            });
            return Ok(CommitAuthOutcome {
                account_id: target_id.to_string(),
                login: existing_username,
                mode: self.current_mode().as_str(),
                promoted: false,
            });
        }

        let current_mode = self.current_mode();
        if current_mode == SupervisorMode::Setup {
            let login = validation.login.clone();
            let encrypted = save_authenticated_session(
                &self.root_paths.work_dir,
                &login,
                &tokens,
                &validation,
            )?;

            let mut root_cfg = preview_config(&self.root_paths.config_path)
                .map_or_else(|_| read_lock(&self.root_config).clone(), |p| p.config);
            root_cfg.username.clone_from(&login);
            root_cfg.accounts.clear();
            if let Some(proxy_raw) = proxy {
                root_cfg.proxy = ProxySetting::from_setting(proxy_raw);
            }
            save_config_file(
                &self.root_paths.config_path,
                &root_cfg,
                validate_web_saved_config,
            )
            .map_err(map_config_error)?;

            *write_lock(&self.root_config) = root_cfg.clone();
            *write_lock(&self.mode) = SupervisorMode::Single;
            let mut entry = ManagedAccountEntry::new(
                login.clone(),
                login.clone(),
                self.root_paths.clone(),
                Some(&root_cfg),
            );
            entry.has_saved_session = true;
            entry.session_encrypted = encrypted;
            write_lock(&self.accounts).insert(login.clone(), entry);
            self.spawn_account_supervisor(&login);
            self.publish_status_snapshot();
            let _ = self.events_tx.send(tm_web::WebEvent {
                event: String::from("auth_completed"),
                message: format!("Connected Twitch account @{login}"),
                timestamp_unix: unix_now_infallible(),
            });
            return Ok(CommitAuthOutcome {
                account_id: login.clone(),
                login,
                mode: SupervisorMode::Single.as_str(),
                promoted: false,
            });
        }

        // Adding a 2nd+ account (`Single` -> `Multi` promotion, or already `Multi`)
        {
            let accounts = read_lock(&self.accounts);
            if accounts.len() >= MAX_ACCOUNTS {
                return Err(tm_web::WebApiError::Conflict(format!(
                    "at most {MAX_ACCOUNTS} accounts are supported"
                )));
            }
            if accounts
                .values()
                .any(|entry| entry.username.eq_ignore_ascii_case(&validation.login))
            {
                return Err(tm_web::WebApiError::Conflict(format!(
                    "Twitch account @{} is already connected",
                    validation.login
                )));
            }
        }

        let new_id = requested_account_id.map_or_else(|| validation.login.clone(), str::to_string);
        if !tm_config::is_valid_account_id(&new_id) {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "account_id must be 1-25 lowercase ASCII letters, digits, or underscores",
            )));
        }
        if read_lock(&self.accounts).contains_key(&new_id) {
            return Err(tm_web::WebApiError::Conflict(format!(
                "account id {new_id:?} is already in use"
            )));
        }

        // Read copy_from template BEFORE promotion so Single-mode paths still work.
        let template_cfg = if let Some(src_id) = copy_from {
            let src_paths = {
                let accounts = read_lock(&self.accounts);
                accounts
                    .get(src_id)
                    .map(|entry| entry.paths.clone())
                    .ok_or_else(|| {
                        tm_web::WebApiError::NotFound(format!(
                            "copy_from account {src_id:?} not found"
                        ))
                    })?
            };
            let cfg = preview_config(&src_paths.config_path)
                .map(|p| p.config)
                .map_err(map_config_error)?;
            Some(cfg)
        } else {
            None
        };

        let mut promoted = false;
        if current_mode == SupervisorMode::Single {
            let (primary_id, primary_paused, stop_tx, join_handle) = {
                let mut accounts = write_lock(&self.accounts);
                let Some((id, entry)) = accounts.iter_mut().next() else {
                    return Err(tm_web::WebApiError::Internal(String::from(
                        "single-account state missing primary entry",
                    )));
                };
                (
                    id.clone(),
                    entry.paused,
                    entry.stop_tx.take(),
                    entry.join_handle.take(),
                )
            };
            if let Some(tx) = stop_tx {
                let _ = tx.send(true);
            }
            if let Some(handle) = join_handle {
                let _ = handle.await;
            }
            {
                let mut accounts = write_lock(&self.accounts);
                if let Some(entry) = accounts.get_mut(&primary_id) {
                    entry.live = None;
                }
            }

            let promote_outcome = tm_config::promote_single_to_multi_account(
                &self.root_paths,
                &primary_id,
                validate_web_saved_config,
            )
            .map_err(map_config_error)?;
            migrate_earnings_ledger_dir(
                &self.root_paths.work_dir,
                &self.root_paths.account(&primary_id).work_dir,
            )?;

            *write_lock(&self.root_config) = promote_outcome.root_config;
            *write_lock(&self.mode) = SupervisorMode::Multi;
            {
                let mut accounts = write_lock(&self.accounts);
                if let Some(entry) = accounts.get_mut(&primary_id) {
                    entry.paths = self.root_paths.account(&primary_id);
                    if !primary_paused {
                        entry.state = String::from("starting");
                    }
                }
            }
            if !primary_paused {
                self.spawn_account_supervisor(&primary_id);
            }
            self.ensure_aggregate_publisher();
            promoted = true;
        }

        let new_cfg =
            tm_config::scaffold_new_account_config(template_cfg.as_ref(), &validation.login, proxy)
                .map_err(map_config_error)?;
        let new_paths = self.root_paths.account(&new_id);
        tm_fs::create_private_dir(&new_paths.work_dir).map_err(|err| {
            internal_storage_error("auth", "failed to create account directory", err)
        })?;
        save_config_file(
            &new_paths.config_path,
            &new_cfg,
            validate_web_saved_account_config,
        )
        .map_err(map_config_error)?;
        let encrypted = save_authenticated_session(
            &new_paths.work_dir,
            &validation.login,
            &tokens,
            &validation,
        )?;

        let mut root_cfg = preview_config(&self.root_paths.config_path)
            .map_or_else(|_| read_lock(&self.root_config).clone(), |p| p.config);
        if !root_cfg.accounts.contains(&new_id) {
            root_cfg.accounts.push(new_id.clone());
        }
        save_config_file(
            &self.root_paths.config_path,
            &root_cfg,
            validate_web_saved_config,
        )
        .map_err(map_config_error)?;
        *write_lock(&self.root_config) = root_cfg;

        let mut new_entry = ManagedAccountEntry::new(
            new_id.clone(),
            validation.login.clone(),
            new_paths,
            Some(&new_cfg),
        );
        new_entry.has_saved_session = true;
        new_entry.session_encrypted = encrypted;
        write_lock(&self.accounts).insert(new_id.clone(), new_entry);
        self.spawn_account_supervisor(&new_id);
        self.invalidate_aggregate_cache();
        self.publish_status_snapshot();
        let _ = self.events_tx.send(tm_web::WebEvent {
            event: String::from("auth_completed"),
            message: format!("Added Twitch account @{}", validation.login),
            timestamp_unix: unix_now_infallible(),
        });

        Ok(CommitAuthOutcome {
            account_id: new_id,
            login: validation.login,
            mode: SupervisorMode::Multi.as_str(),
            promoted,
        })
    }
}

struct CommitAuthOutcome {
    account_id: String,
    login: String,
    mode: &'static str,
    promoted: bool,
}

struct ParsedAuthRequest {
    account: Option<String>,
    account_id: Option<String>,
    proxy: Option<String>,
    copy_from: Option<String>,
    include_predictions: Option<bool>,
    token: Option<String>,
}

fn parse_optional_trimmed_string(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, tm_web::WebApiError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_string()))
        }
        Some(_) => Err(tm_web::WebApiError::BadRequest(format!(
            "'{key}' must be a string"
        ))),
    }
}

fn parse_auth_request_body(
    body: &Value,
    require_token: bool,
) -> Result<ParsedAuthRequest, tm_web::WebApiError> {
    let Some(obj) = body.as_object() else {
        return Err(tm_web::WebApiError::BadRequest(String::from(
            "request body must be a JSON object",
        )));
    };
    let account = match obj.get("account").or_else(|| obj.get("target")) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed == NEW_ACCOUNT_TARGET {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Some(_) => {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "'account' must be a string",
            )));
        }
    };
    let account_id = parse_optional_trimmed_string(obj, "account_id")?;
    let proxy = parse_optional_trimmed_string(obj, "proxy")?;
    let copy_from = parse_optional_trimmed_string(obj, "copy_from")?;
    let include_predictions = match obj.get("include_predictions") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(flag)) => Some(*flag),
        Some(_) => {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "'include_predictions' must be a boolean",
            )));
        }
    };
    let token = if require_token {
        let raw = obj
            .get("token")
            .and_then(Value::as_str)
            .ok_or_else(|| tm_web::WebApiError::BadRequest(String::from("token is required")))?;
        let trimmed = raw.trim();
        let cleaned = trimmed.strip_prefix("oauth:").unwrap_or(trimmed).trim();
        if cleaned.is_empty() {
            return Err(tm_web::WebApiError::BadRequest(String::from(
                "token must not be empty",
            )));
        }
        Some(cleaned.to_string())
    } else {
        None
    };

    Ok(ParsedAuthRequest {
        account,
        account_id,
        proxy,
        copy_from,
        include_predictions,
        token,
    })
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_device_tokens(
    hub: &WebControlHub,
    flow_id: u64,
    target_key: &str,
    auth_client: &TwitchAuthClient,
    device_id: &str,
    device_code: &str,
    initial_interval: Duration,
    expires_in: Duration,
    cancel_rx: &mut watch::Receiver<bool>,
) -> Option<IssuedTokens> {
    let started = tokio::time::Instant::now();
    let mut poll_interval = initial_interval;
    loop {
        if *cancel_rx.borrow() {
            update_auth_flow(hub, target_key, flow_id, |flow| {
                flow.status = String::from("cancelled");
            });
            return None;
        }
        if started.elapsed() >= expires_in {
            update_auth_flow(hub, target_key, flow_id, |flow| {
                flow.status = String::from("expired");
                flow.error = Some(String::from("device code expired before authorization"));
            });
            return None;
        }
        let poll_res = tokio::select! {
            res = auth_client.poll_access_token(device_id, device_code) => Some(res),
            () = stopped(cancel_rx) => None,
        };
        let Some(poll_res) = poll_res else {
            update_auth_flow(hub, target_key, flow_id, |flow| {
                flow.status = String::from("cancelled");
            });
            return None;
        };
        match poll_res {
            Ok(TokenPollOutcome::AccessToken(tokens)) => return Some(tokens),
            Ok(outcome @ (TokenPollOutcome::Pending | TokenPollOutcome::SlowDown)) => {
                poll_interval = outcome.next_interval(poll_interval);
            }
            Err(err) => {
                if is_terminal_poll_error(&err) {
                    let is_expired = matches!(
                        err,
                        AuthClientError::UnexpectedStatus {
                            status: reqwest::StatusCode::BAD_REQUEST,
                            ..
                        }
                    );
                    update_auth_flow(hub, target_key, flow_id, |flow| {
                        flow.status = String::from(if is_expired { "expired" } else { "failed" });
                        flow.error = Some(sanitize_auth_client_error(&err));
                    });
                    return None;
                }
                poll_interval = poll_interval.max(Duration::from_secs(2));
            }
        }
        if !poll_interval.is_zero() {
            tokio::select! {
                () = tokio::time::sleep(poll_interval) => {}
                () = stopped(cancel_rx) => {
                    update_auth_flow(hub, target_key, flow_id, |flow| {
                        flow.status = String::from("cancelled");
                    });
                    return None;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn poll_device_auth_flow(
    hub: Arc<WebControlHub>,
    flow_id: u64,
    target_key: String,
    auth_client: TwitchAuthClient,
    device_id: String,
    device_code: String,
    initial_interval: Duration,
    expires_in: Duration,
    mut cancel_rx: watch::Receiver<bool>,
    req: ParsedAuthRequest,
) {
    let Some(tokens) = wait_for_device_tokens(
        &hub,
        flow_id,
        &target_key,
        &auth_client,
        &device_id,
        &device_code,
        initial_interval,
        expires_in,
        &mut cancel_rx,
    )
    .await
    else {
        return;
    };

    if *cancel_rx.borrow() {
        update_auth_flow(&hub, &target_key, flow_id, |flow| {
            flow.status = String::from("cancelled");
        });
        return;
    }

    let validation = match auth_client
        .validate_token_identity(&tokens.access_token, &device_id, DEFAULT_USER_AGENT)
        .await
    {
        Ok(val) => val,
        Err(err) => {
            update_auth_flow(&hub, &target_key, flow_id, |flow| {
                flow.status = String::from("failed");
                flow.error = Some(sanitize_auth_client_error(&err));
            });
            return;
        }
    };

    if *cancel_rx.borrow() {
        update_auth_flow(&hub, &target_key, flow_id, |flow| {
            flow.status = String::from("cancelled");
        });
        return;
    }

    match hub
        .commit_authenticated_session(
            req.account.as_deref(),
            req.account_id.as_deref(),
            req.proxy.as_deref(),
            req.copy_from.as_deref(),
            tokens,
            validation,
        )
        .await
    {
        Ok(committed) => {
            update_auth_flow(&hub, &target_key, flow_id, |flow| {
                flow.status = String::from("completed");
                flow.discovered_login = Some(committed.login);
                flow.account_id = Some(committed.account_id);
                flow.error = None;
            });
        }
        Err(err) => {
            update_auth_flow(&hub, &target_key, flow_id, |flow| {
                flow.status = String::from("failed");
                flow.error = Some(err.to_string());
            });
        }
    }
}

fn update_auth_flow(
    hub: &WebControlHub,
    target_key: &str,
    flow_id: u64,
    update: impl FnOnce(&mut PublicAuthFlow),
) {
    let mut store = lock(&hub.auth_flows);
    if let Some(entry) = store.flows.get_mut(target_key) {
        if entry.flow_id == flow_id {
            update(&mut entry.public);
        }
    }
}

fn is_terminal_poll_error(err: &AuthClientError) -> bool {
    matches!(
        err,
        AuthClientError::UnexpectedStatus {
            status: reqwest::StatusCode::BAD_REQUEST
                | reqwest::StatusCode::UNAUTHORIZED
                | reqwest::StatusCode::FORBIDDEN,
            ..
        } | AuthClientError::MissingAccessToken
            | AuthClientError::Decode(_)
            | AuthClientError::ResponseTooLarge { .. }
    )
}

fn sanitize_auth_client_error(err: &AuthClientError) -> String {
    match err {
        AuthClientError::Http(_) => String::from("Twitch auth request failed"),
        other => other.to_string(),
    }
}

fn map_auth_client_error(err: &AuthClientError) -> tm_web::WebApiError {
    let msg = sanitize_auth_client_error(err);
    match err {
        AuthClientError::UnexpectedStatus { status, .. }
            if *status == reqwest::StatusCode::BAD_REQUEST
                || *status == reqwest::StatusCode::UNAUTHORIZED
                || *status == reqwest::StatusCode::FORBIDDEN =>
        {
            tm_web::WebApiError::BadRequest(msg)
        }
        _ => tm_web::WebApiError::Unavailable(msg),
    }
}

fn map_auth_validation_error(err: &AuthClientError) -> tm_web::WebApiError {
    let msg = sanitize_auth_client_error(err);
    match err {
        AuthClientError::UnexpectedStatus { status, .. }
            if *status == reqwest::StatusCode::BAD_REQUEST
                || *status == reqwest::StatusCode::UNAUTHORIZED
                || *status == reqwest::StatusCode::FORBIDDEN =>
        {
            tm_web::WebApiError::BadRequest(String::from("Twitch rejected the provided token"))
        }
        AuthClientError::MissingLogin | AuthClientError::MissingUserId => {
            tm_web::WebApiError::BadRequest(msg)
        }
        _ => tm_web::WebApiError::Unavailable(msg),
    }
}

fn http_client_setup_error(
    operation: &'static str,
    err: impl std::fmt::Display,
) -> tm_web::WebApiError {
    tracing::warn!(operation, %err, "HTTP client setup failed");
    tm_web::WebApiError::Internal(String::from("HTTP client setup failed"))
}

fn internal_storage_error(
    operation: &'static str,
    context: &'static str,
    err: impl std::fmt::Display,
) -> tm_web::WebApiError {
    tracing::warn!(operation, %err, "{context}");
    tm_web::WebApiError::Internal(String::from("internal storage error"))
}

fn logged_account_id(anonymize: bool, account_id: &str) -> Cow<'_, str> {
    if anonymize {
        Cow::Owned(anonymized_key("account", account_id))
    } else {
        Cow::Borrowed(account_id)
    }
}

fn save_authenticated_session(
    work_dir: &Path,
    username: &str,
    tokens: &IssuedTokens,
    validation: &LoginValidation,
) -> Result<bool, tm_web::WebApiError> {
    tm_fs::create_private_dir(work_dir).map_err(|err| {
        internal_storage_error("auth", "failed to prepare session directory", err)
    })?;
    let (session_key, key_source) =
        load_session_key_for(work_dir, username, KeyAccess::CreateIfMissing, |message| {
            tracing::warn!(operation = "auth", "{message}");
        })
        .map_err(|err| internal_storage_error("auth", "failed to load session key", err))?;

    let mut session = AuthSession::new(username, CookieStore::new());
    session.set_auth_token(&tokens.access_token);
    if let Some(refresh_token) = &tokens.refresh_token {
        session.set_refresh_token(refresh_token);
    }
    session.set_user_id(&validation.user_id);
    session.set_scopes(&validation.scopes);
    session
        .save_to_dir(work_dir, session_key.as_ref())
        .map_err(|err| internal_storage_error("auth", "failed to save session", err))?;

    Ok(session_key.is_some() && !matches!(key_source, SessionKeySource::PlaintextOptOut))
}

fn remove_single_account_cookies(
    work_dir: &Path,
    username: &str,
) -> Result<(), tm_web::WebApiError> {
    let path = cookie_file_path(work_dir, username)
        .map_err(|err| tm_web::WebApiError::BadRequest(err.to_string()))?;
    let backup = path.with_extension("json.bak");
    for candidate in [path, backup] {
        match std::fs::remove_file(&candidate) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(internal_storage_error(
                    "auth",
                    "failed to remove saved session file",
                    err,
                ));
            }
        }
    }
    Ok(())
}

fn session_file_exists(work_dir: &Path, username: &str) -> bool {
    let Ok(primary) = cookie_file_path(work_dir, username) else {
        return false;
    };
    primary.is_file() || primary.with_extension("json.bak").is_file()
}

fn build_synthetic_status(
    started_at_unix: u64,
    now: u64,
    state: &str,
    network: NetworkStatus,
    accounts: Vec<crate::status::AccountSummary>,
) -> RuntimeStatus {
    RuntimeStatus {
        schema_version: STATUS_SCHEMA_VERSION,
        state: state.to_string(),
        started_at_unix,
        heartbeat_at_unix: now,
        version: String::from(build_info::VERSION),
        revision: String::from(build_info::GIT_REVISION),
        target: String::from(build_info::TARGET),
        tasks: vec![TaskStatus {
            name: String::from(crate::web::TASK_NAME),
            last_success_unix: now,
            last_activity_unix: now,
            consecutive_failures: 0,
            stale_after_seconds: WEB_UI_STALE_SECONDS,
            last_error_class: None,
        }],
        counters: StatusCounters::default(),
        watch_slots: Vec::new(),
        runtime_metrics: tm_runtime::RuntimeMetricsSnapshot::default(),
        eventsub: None,
        pubsub: None,
        prediction_journal: None,
        earnings: crate::earnings::EarningsStatus::default(),
        config_reload: crate::reload::ConfigReloadStatus::default(),
        network,
        drops_benched: Vec::new(),
        drop_diagnostics: None,
        integrity_helper: None,
        rewards: None,
        accounts,
    }
}

fn linked_stop(
    parent_stop: &watch::Receiver<bool>,
) -> (watch::Sender<bool>, watch::Receiver<bool>) {
    let (stop_tx, stop_rx) = watch::channel(*parent_stop.borrow());
    let relay_tx = stop_tx.clone();
    let mut parent = parent_stop.clone();
    tokio::spawn(async move {
        loop {
            if *parent.borrow() {
                let _ = relay_tx.send(true);
                return;
            }
            tokio::select! {
                changed = parent.changed() => {
                    if changed.is_err() || *parent.borrow() {
                        let _ = relay_tx.send(true);
                        return;
                    }
                }
                () = relay_tx.closed() => return,
            }
        }
    });
    (stop_tx, stop_rx)
}

enum AccountAttemptOutcome {
    NeedsAuth {
        username: String,
        auth_error: Option<String>,
    },
    Stopped,
    Exited(Result<()>),
}

async fn park_account_needs_auth(
    hub: &WebControlHub,
    account_id: &str,
    account_paths: &AppPaths,
    username: &str,
    auth_error: Option<String>,
    auth_wake: &Notify,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool {
    {
        let mut accounts = write_lock(&hub.accounts);
        if let Some(entry) = accounts.get_mut(account_id) {
            entry.state = String::from("needs_auth");
            entry.restarting_since_unix = None;
            entry.last_exit_class = None;
            entry.auth_error = auth_error;
            entry.live = None;
            entry.has_saved_session = session_file_exists(&account_paths.work_dir, username);
        }
    }
    let _ = hub.events_tx.send(tm_web::WebEvent {
        event: String::from("auth_required"),
        message: format!("Twitch sign-in required for @{username}"),
        timestamp_unix: unix_now_infallible(),
    });
    hub.invalidate_aggregate_cache();
    hub.publish_status_snapshot();
    tokio::select! {
        () = auth_wake.notified() => true,
        () = stopped(stop_rx) => false,
    }
}

async fn supervise_managed_account(
    hub: Arc<WebControlHub>,
    account_id: String,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut consecutive_failures: u32 = 0;
    loop {
        if *stop_rx.borrow() {
            return;
        }
        let (account_paths, auth_wake, paused) = {
            let accounts = read_lock(&hub.accounts);
            let Some(entry) = accounts.get(&account_id) else {
                return;
            };
            (
                entry.paths.clone(),
                Arc::clone(&entry.auth_wake),
                entry.paused,
            )
        };
        if paused {
            return;
        }

        let started = StdInstant::now();
        let outcome =
            run_managed_account_once(&hub, &account_id, &account_paths, stop_rx.clone()).await;

        if *stop_rx.borrow() {
            return;
        }

        match outcome {
            AccountAttemptOutcome::Stopped => return,
            AccountAttemptOutcome::NeedsAuth {
                username,
                auth_error,
            } => {
                if !park_account_needs_auth(
                    &hub,
                    &account_id,
                    &account_paths,
                    &username,
                    auth_error,
                    &auth_wake,
                    &mut stop_rx,
                )
                .await
                {
                    return;
                }
                consecutive_failures = 0;
            }
            AccountAttemptOutcome::Exited(result) => {
                if started.elapsed() >= HEALTHY_RESET_AFTER {
                    consecutive_failures = 0;
                }
                consecutive_failures = consecutive_failures.saturating_add(1);
                let exit_class = match result {
                    Ok(()) => String::from("unexpected-exit"),
                    Err(error) => {
                        let anonymize = read_lock(&hub.root_config).privacy.anonymize_logs;
                        let logged_account = logged_account_id(anonymize, &account_id);
                        tracing::warn!(
                            operation = "web-supervisor",
                            account = %logged_account,
                            %error,
                            "supervised account exited; scheduling restart"
                        );
                        classify_exit_error(&error)
                    }
                };
                let delay = restart_backoff(consecutive_failures);
                {
                    let mut accounts = write_lock(&hub.accounts);
                    if let Some(entry) = accounts.get_mut(&account_id) {
                        entry.state = String::from("restarting");
                        entry.restarts = entry.restarts.saturating_add(1);
                        if entry.restarting_since_unix.is_none() {
                            entry.restarting_since_unix = Some(unix_now_infallible());
                        }
                        entry.last_exit_class = Some(exit_class);
                        entry.live = None;
                    }
                }
                hub.invalidate_aggregate_cache();
                hub.publish_status_snapshot();
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    () = auth_wake.notified() => {
                        consecutive_failures = 0;
                    }
                    () = stopped(&mut stop_rx) => return,
                }
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn run_managed_account_once(
    hub: &Arc<WebControlHub>,
    account_id: &str,
    account_paths: &AppPaths,
    mut stop_rx: watch::Receiver<bool>,
) -> AccountAttemptOutcome {
    if let Err(err) = tm_fs::create_private_dir(&account_paths.work_dir) {
        return AccountAttemptOutcome::Exited(Err(err.into()));
    }
    let config = match load_or_create_config(&account_paths.config_path) {
        Ok(cfg) => cfg,
        Err(err) => return AccountAttemptOutcome::Exited(Err(err.into())),
    };
    let mode = hub.current_mode();
    let validate_res = match mode {
        SupervisorMode::Multi => validate_account_config(&config),
        SupervisorMode::Single | SupervisorMode::Setup => validate_app_config(&config),
    };
    if let Err(err) = validate_res {
        return AccountAttemptOutcome::Exited(Err(err.into()));
    }
    let username = match normalized_username(&config.username) {
        Ok(name) => name,
        Err(err) => return AccountAttemptOutcome::Exited(Err(err)),
    };
    let network = match config.proxy.network_policy() {
        Ok(policy) => policy,
        Err(err) => return AccountAttemptOutcome::Exited(Err(err.into())),
    };
    let net_status = NetworkStatus::from(&network);
    let anonymize_logs =
        config.privacy.anonymize_logs || read_lock(&hub.root_config).privacy.anonymize_logs;
    let logged_account = logged_account_id(anonymize_logs, account_id);
    let (session_key, key_source) = match load_session_key_for(
        &account_paths.work_dir,
        &username,
        KeyAccess::ReadOnly,
        |message| tracing::warn!(operation = "auth", account = %logged_account, "{message}"),
    ) {
        Ok(res) => res,
        Err(err) => {
            if err.downcast_ref::<SessionKeyError>().is_some() {
                tracing::warn!(
                    operation = "auth",
                    account = %logged_account,
                    %err,
                    "saved session key is invalid or unreadable"
                );
                return AccountAttemptOutcome::NeedsAuth {
                    username,
                    auth_error: Some(String::from(
                        "saved session key is invalid or unreadable; sign in again",
                    )),
                };
            }
            return AccountAttemptOutcome::Exited(Err(err));
        }
    };

    {
        let mut accounts = write_lock(&hub.accounts);
        if let Some(entry) = accounts.get_mut(account_id) {
            entry.username.clone_from(&username);
            entry.proxy_in_use = net_status.proxy_in_use;
            entry.proxy_scheme.clone_from(&net_status.proxy_scheme);
            entry.session_encrypted = session_key.is_some()
                || session_file_is_encrypted(&account_paths.work_dir, &username);
            entry.has_saved_session = session_file_exists(&account_paths.work_dir, &username);
            entry.channels_count = config.streamers.len();
        }
    }

    let http_client = match build_http_client(&network) {
        Ok(client) => client,
        Err(err) => return AccountAttemptOutcome::Exited(Err(err)),
    };
    let auth_client = TwitchAuthClient::with_client_and_endpoints(
        http_client.clone(),
        hub.auth_endpoints.clone(),
    );

    let session_check = tokio::select! {
        res = try_load_valid_or_refreshed_session(
            &config,
            &account_paths.work_dir,
            &auth_client,
            session_key.as_ref(),
        ) => Some(res),
        () = stopped(&mut stop_rx) => None,
    };
    let Some(session_check) = session_check else {
        return AccountAttemptOutcome::Stopped;
    };
    let session = match session_check {
        Ok(Some(session)) => session,
        Ok(None) => {
            return AccountAttemptOutcome::NeedsAuth {
                username,
                auth_error: None,
            };
        }
        Err(err) => {
            if err.downcast_ref::<SessionKeyError>().is_some() {
                tracing::warn!(
                    operation = "auth",
                    account = %logged_account,
                    %err,
                    "saved session key is invalid or unreadable"
                );
                return AccountAttemptOutcome::NeedsAuth {
                    username,
                    auth_error: Some(String::from(
                        "saved session key is invalid or unreadable; sign in again",
                    )),
                };
            }
            if err.downcast_ref::<AuthSessionError>().is_some() {
                tracing::warn!(
                    operation = "auth",
                    account = %logged_account,
                    %err,
                    "saved session is expired or unreadable"
                );
                return AccountAttemptOutcome::NeedsAuth {
                    username,
                    auth_error: Some(String::from(
                        "saved session is expired or unreadable; sign in again",
                    )),
                };
            }
            return AccountAttemptOutcome::Exited(Err(err));
        }
    };

    let account_label = (mode == SupervisorMode::Multi).then_some(account_id);
    let observability = match build_account_observability(&config, &network, account_label) {
        Ok(obs) => obs,
        Err(err) => return AccountAttemptOutcome::Exited(Err(err)),
    };
    let session_id = new_session_id();
    log_account_startup_banner(&config, &observability, &network, &session_id);

    let loaded = LoadedConfig {
        config,
        active_paths: account_paths.clone(),
    };
    let prepared_opt = tokio::select! {
        res = prepare_miner_from_session_with_endpoints(
            loaded,
            observability,
            session_id,
            http_client,
            session,
            session_key.as_ref(),
            key_source,
            &network,
            hub.twitch_endpoints.clone(),
        ) => Some(res),
        () = stopped(&mut stop_rx) => None,
    };
    let Some(prepared_res) = prepared_opt else {
        return AccountAttemptOutcome::Stopped;
    };
    let prepared = match prepared_res {
        Ok(prepared) => prepared,
        Err(err) => return AccountAttemptOutcome::Exited(Err(err)),
    };

    let channels_count = prepared.state.streamers.len();
    let ready_hub = Arc::clone(hub);
    let ready_id = account_id.to_string();
    let shutdown_hub = Arc::clone(hub);
    let shutdown_id = account_id.to_string();

    let mut runtime_stop = stop_rx.clone();
    let shutdown_signal = async move {
        stopped(&mut runtime_stop).await;
        Ok(())
    };
    let requested_paths = if mode == SupervisorMode::Multi {
        account_paths.clone()
    } else {
        hub.requested_paths.clone()
    };

    let res = run_account_runtime_with_hooks(
        prepared,
        requested_paths,
        shutdown_signal,
        AccountRuntimeHooks {
            web_events_tx: Some(hub.events_tx.clone()),
            enable_web_wakes: true,
            start_web_ui: false,
            on_ready: Some(Box::new(move |live_ctx| {
                {
                    let mut accounts = write_lock(&ready_hub.accounts);
                    if let Some(entry) = accounts.get_mut(&ready_id) {
                        entry.state = String::from("ready");
                        entry.restarting_since_unix = None;
                        entry.last_exit_class = None;
                        entry.auth_error = None;
                        entry.has_saved_session = true;
                        entry.session_encrypted = live_ctx.session_store_encrypted;
                        entry.channels_count = channels_count;
                        entry.live = Some(live_ctx);
                    }
                }
                ready_hub.invalidate_aggregate_cache();
                ready_hub.publish_status_snapshot();
            })),
            on_shutdown: Some(Box::new(move || {
                let mut accounts = write_lock(&shutdown_hub.accounts);
                if let Some(entry) = accounts.get_mut(&shutdown_id) {
                    entry.live = None;
                }
            })),
        },
    )
    .await;

    AccountAttemptOutcome::Exited(res)
}

fn migrate_earnings_ledger_dir(
    src_root: &std::path::Path,
    dst_root: &std::path::Path,
) -> Result<(), tm_web::WebApiError> {
    let src_dir = src_root.join(crate::ledger::LEDGER_DIR);
    let Ok(meta) = std::fs::symlink_metadata(&src_dir) else {
        return Ok(());
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Ok(());
    }
    let dst_dir = dst_root.join(crate::ledger::LEDGER_DIR);
    tm_fs::create_private_dir(&dst_dir).map_err(|err| {
        internal_storage_error(
            "web-supervisor",
            "failed to create migrated earnings directory",
            err,
        )
    })?;
    let entries = std::fs::read_dir(&src_dir).map_err(|err| {
        internal_storage_error(
            "web-supervisor",
            "failed to read earnings directory for migration",
            err,
        )
    })?;
    for entry_res in entries {
        let entry = entry_res.map_err(|err| {
            internal_storage_error(
                "web-supervisor",
                "failed to inspect earnings entry for migration",
                err,
            )
        })?;
        let file_type = entry.file_type().map_err(|err| {
            internal_storage_error(
                "web-supervisor",
                "failed to read earnings entry type for migration",
                err,
            )
        })?;
        if file_type.is_symlink() || !file_type.is_file() {
            continue;
        }
        let dst_file = dst_dir.join(entry.file_name());
        if !dst_file.exists() {
            let bytes = std::fs::read(entry.path()).map_err(|err| {
                internal_storage_error(
                    "web-supervisor",
                    "failed to read earnings file for migration",
                    err,
                )
            })?;
            tm_fs::write_private_atomic(&dst_file, &bytes, tm_fs::Durability::File).map_err(
                |err| {
                    internal_storage_error(
                        "web-supervisor",
                        "failed to write migrated earnings file",
                        err,
                    )
                },
            )?;
        }
    }
    let _ = std::fs::remove_dir_all(&src_dir);
    Ok(())
}

pub(crate) async fn run_web_managed_miner(
    loaded_config: LoadedConfig,
    requested_paths: AppPaths,
) -> Result<()> {
    let hub = WebControlHub::new(
        loaded_config,
        requested_paths,
        tokio::runtime::Handle::current(),
        AuthEndpoints::default(),
        TwitchEndpoints::default(),
    )?;
    let web_task = hub.start_web_server()?;
    hub.start_initial_supervision();

    let signal_result = if let Some(mut task) = web_task {
        tokio::select! {
            res = wait_for_shutdown_signal() => {
                let _ = hub.global_stop_tx.send(true);
                crate::shutdown::await_shutdown_task(crate::web::TASK_NAME, task).await;
                res
            }
            join_res = &mut task => {
                let _ = hub.global_stop_tx.send(true);
                match join_res {
                    Ok(()) => Err(anyhow!("background task exited unexpectedly: {}", crate::web::TASK_NAME)),
                    Err(err) => Err(anyhow!("web UI task panicked: {err}")),
                }
            }
        }
    } else {
        let res = wait_for_shutdown_signal().await;
        let _ = hub.global_stop_tx.send(true);
        res
    };
    hub.shutdown().await;
    signal_result
}
