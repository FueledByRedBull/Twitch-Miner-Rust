//! Application wiring for the opt-in authenticated local Web UI (`tm-web`).

use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tm_auth::PasswordHash;
use tm_config::{
    apply_redacted_config_update, diff_configs, parse_twitch_login, preview_config,
    redacted_config_view, save_config_file, ConfigError, ConfigFile, ReloadClass, SecretFlags,
    StreamerSettingsOverride, WebUiConfig,
};
use tm_domain::DropWatchTarget;
use tm_runtime::{RuntimeHandle, WebDashboardSnapshot, WebStreamerView};
use tm_web::{WebAction, WebActionError, WebApiError, WebBackend, WebEvent, WebServerConfig};
use tokio::sync::{broadcast, watch, Notify};

use crate::bootstrap::{
    validate_account_config, validate_app_config, validate_timezone_override, TimezoneValidation,
};
use crate::earnings::{channel_points_24h, earnings_series, earnings_series_window};
use crate::ledger::{ledger_file_name, utc_month, LEDGER_DIR};
use crate::status::{anonymized_key, unix_now_infallible, HealthTracker};
use crate::utilities::{lock, stopped};
use crate::web_supervisor::{AccountCardInfo, PublicAuthFlow, WebControlHub};

pub(crate) const TASK_NAME: &str = "web-ui";
const STALE_AFTER: Duration = Duration::from_secs(10 * 60);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
const RECENT_EVENTS_CAP: usize = 50;
const SECONDS_PER_DAY: u64 = 24 * 60 * 60;

const ALLOWED_OVERRIDE_KEYS: &[&str] = &[
    "make_predictions",
    "follow_raid",
    "farm_drops",
    "claim_drops",
    "watch_one_stream_when_drops_active",
    "claim_moments",
    "watch_streak",
    "watch_streak_vod_recovery",
    "community_goals",
    "chat_presence",
    "points_limit",
    "bet",
];

const ALLOWED_BET_KEYS: &[&str] = &[
    "strategy",
    "percentage",
    "percentage_gap",
    "max_points",
    "stealth_mode",
    "deduct_stake_on_place",
    "delay_mode",
    "delay",
    "minimum_points",
    "filter_condition",
];

const ALLOWED_FILTER_KEYS: &[&str] = &["by", "where", "value"];

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    exists: bool,
    len: u64,
    modified_secs: u64,
    modified_nanos: u32,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct LedgerFingerprint(Vec<((i32, u8), FileStamp)>);

fn ledger_fingerprint(work_dir: &Path, since: u64, until: u64) -> LedgerFingerprint {
    let (Some(first), Some(last)) = (utc_month(since), utc_month(until)) else {
        return LedgerFingerprint(Vec::new());
    };
    let mut stamps = Vec::with_capacity(2);
    let mut month = first;
    while month <= last {
        let path = work_dir
            .join(LEDGER_DIR)
            .join(ledger_file_name(month.0, month.1));
        let stamp = match std::fs::metadata(&path) {
            Ok(meta) => {
                let (modified_secs, modified_nanos) = meta
                    .modified()
                    .ok()
                    .and_then(|mtime| mtime.duration_since(UNIX_EPOCH).ok())
                    .map_or((0, 0), |dur| (dur.as_secs(), dur.subsec_nanos()));
                FileStamp {
                    exists: true,
                    len: meta.len(),
                    modified_secs,
                    modified_nanos,
                }
            }
            Err(_) => FileStamp {
                exists: false,
                len: 0,
                modified_secs: 0,
                modified_nanos: 0,
            },
        };
        stamps.push((month, stamp));
        month = if month.1 == 12 {
            (month.0 + 1, 1)
        } else {
            (month.0, month.1 + 1)
        };
    }
    LedgerFingerprint(stamps)
}

pub(crate) struct AppWebBackendParams {
    pub(crate) status_provider: Arc<dyn Fn() -> Value + Send + Sync>,
    pub(crate) runtime: RuntimeHandle,
    pub(crate) tokio_handle: tokio::runtime::Handle,
    pub(crate) work_dir: PathBuf,
    pub(crate) config_path: PathBuf,
    pub(crate) running_config: Arc<ConfigFile>,
    pub(crate) session_store_encrypted: bool,
    pub(crate) events_tx: broadcast::Sender<WebEvent>,
    pub(crate) reload_wake: Option<Arc<Notify>>,
    pub(crate) drops_wake: Option<Arc<Notify>>,
}

pub(crate) type Points24hCache = Option<(u64, LedgerFingerprint, Arc<BTreeMap<String, i64>>)>;
pub(crate) type EarningsSeriesCache = BTreeMap<&'static str, (u64, LedgerFingerprint, Value)>;

pub(crate) struct AccountWebTarget<'a> {
    pub(crate) work_dir: &'a Path,
    pub(crate) config_path: &'a Path,
    pub(crate) config_write_lock: &'a Mutex<()>,
    pub(crate) earnings_series_cache: &'a Mutex<EarningsSeriesCache>,
    pub(crate) tokio_handle: &'a tokio::runtime::Handle,
    pub(crate) runtime: Option<&'a RuntimeHandle>,
    pub(crate) running_config: Option<&'a ConfigFile>,
    pub(crate) reload_wake: Option<&'a Arc<Notify>>,
    pub(crate) validate_config_fn: fn(&ConfigFile) -> Result<(), ConfigError>,
}

pub(crate) fn cached_channel_points_24h(
    work_dir: &Path,
    cache: &Mutex<Points24hCache>,
    now_unix: u64,
) -> Arc<BTreeMap<String, i64>> {
    let minute_bucket = now_unix / 60;
    let since = now_unix.saturating_sub(SECONDS_PER_DAY);
    let until = now_unix.saturating_add(1);
    let fingerprint = ledger_fingerprint(work_dir, since, until);
    {
        let guard = lock(cache);
        if let Some((cached_min, cached_fp, cached_map)) = &*guard {
            if *cached_min == minute_bucket && *cached_fp == fingerprint {
                return Arc::clone(cached_map);
            }
        }
    }
    let Ok(computed) = channel_points_24h(work_dir, now_unix) else {
        return Arc::new(BTreeMap::new());
    };
    let arc = Arc::new(computed);
    let mut guard = lock(cache);
    *guard = Some((minute_bucket, fingerprint, Arc::clone(&arc)));
    arc
}

fn earnings_error(range_key: &str, err: impl std::fmt::Display) -> WebApiError {
    tracing::warn!(operation = "web-earnings", range = %range_key, %err, "failed to read earnings telemetry");
    WebApiError::Internal(String::from("failed to read earnings telemetry"))
}

fn serialize_error(operation: &'static str, err: impl std::fmt::Display) -> WebApiError {
    tracing::warn!(operation, %err, "failed to serialize web response");
    WebApiError::Internal(String::from("failed to serialize response"))
}

fn watch_slot_error(operation: &'static str, err: impl std::fmt::Display) -> WebApiError {
    tracing::warn!(operation, %err, "failed to update watch slots");
    WebApiError::Internal(String::from("failed to update watch slots"))
}

pub(crate) fn cached_earnings_series_json(
    work_dir: &Path,
    cache: &Mutex<EarningsSeriesCache>,
    range: &str,
    now_unix: u64,
) -> Result<Value, WebApiError> {
    let range_key: &'static str = match range {
        "1h" => "1h",
        "24h" => "24h",
        "7d" => "7d",
        "30d" => "30d",
        _ => {
            return Err(WebApiError::BadRequest(format!(
                "unsupported earnings range: {range}"
            )));
        }
    };
    let minute_bucket = now_unix / 60;
    let (since, until) = earnings_series_window(range_key, now_unix)
        .map_err(|err| earnings_error(range_key, err))?;
    let fingerprint = ledger_fingerprint(work_dir, since, until);
    {
        let guard = lock(cache);
        if let Some((cached_min, cached_fp, cached_val)) = guard.get(range_key) {
            if *cached_min == minute_bucket && *cached_fp == fingerprint {
                return Ok(cached_val.clone());
            }
        }
    }
    let series = earnings_series(work_dir, range_key, now_unix).map_err(|err| {
        let msg = err.to_string();
        if msg.contains("unsupported earnings range") {
            WebApiError::BadRequest(msg)
        } else {
            earnings_error(range_key, err)
        }
    })?;
    let value = serde_json::to_value(series).map_err(|err| serialize_error("web-earnings", err))?;
    let mut guard = lock(cache);
    guard.insert(range_key, (minute_bucket, fingerprint, value.clone()));
    Ok(value)
}

struct SingleAccountContext {
    runtime: RuntimeHandle,
    tokio_handle: tokio::runtime::Handle,
    work_dir: PathBuf,
    config_path: PathBuf,
    running_config: Arc<ConfigFile>,
    session_store_encrypted: bool,
    config_write_lock: Mutex<()>,
    points_24h_cache: Mutex<Points24hCache>,
    earnings_series_cache: Mutex<EarningsSeriesCache>,
}

impl SingleAccountContext {
    #[cfg_attr(not(test), allow(dead_code))]
    fn cached_channel_points_24h(&self, now_unix: u64) -> Arc<BTreeMap<String, i64>> {
        cached_channel_points_24h(&self.work_dir, &self.points_24h_cache, now_unix)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn cached_earnings_series_json(
        &self,
        range: &str,
        now_unix: u64,
    ) -> Result<Value, WebApiError> {
        cached_earnings_series_json(&self.work_dir, &self.earnings_series_cache, range, now_unix)
    }

    fn as_target<'a>(&'a self, reload_wake: Option<&'a Arc<Notify>>) -> AccountWebTarget<'a> {
        AccountWebTarget {
            work_dir: &self.work_dir,
            config_path: &self.config_path,
            config_write_lock: &self.config_write_lock,
            earnings_series_cache: &self.earnings_series_cache,
            tokio_handle: &self.tokio_handle,
            runtime: Some(&self.runtime),
            running_config: Some(&self.running_config),
            reload_wake,
            validate_config_fn: validate_web_saved_config,
        }
    }
}

pub(crate) struct AppWebBackend {
    status_provider: Arc<dyn Fn() -> Value + Send + Sync>,
    hostname: String,
    events_tx: broadcast::Sender<WebEvent>,
    recent_events: Mutex<(broadcast::Receiver<WebEvent>, VecDeque<WebEvent>)>,
    reload_wake: Option<Arc<Notify>>,
    drops_wake: Option<Arc<Notify>>,
    single: Option<SingleAccountContext>,
    managed: Option<Arc<WebControlHub>>,
}

impl AppWebBackend {
    pub(crate) fn single_account(params: AppWebBackendParams) -> Self {
        let events_rx = params.events_tx.subscribe();
        Self {
            status_provider: params.status_provider,
            hostname: resolve_hostname(),
            events_tx: params.events_tx,
            recent_events: Mutex::new((events_rx, VecDeque::with_capacity(RECENT_EVENTS_CAP))),
            reload_wake: params.reload_wake,
            drops_wake: params.drops_wake,
            single: Some(SingleAccountContext {
                runtime: params.runtime,
                tokio_handle: params.tokio_handle,
                work_dir: params.work_dir,
                config_path: params.config_path,
                running_config: params.running_config,
                session_store_encrypted: params.session_store_encrypted,
                config_write_lock: Mutex::new(()),
                points_24h_cache: Mutex::new(None),
                earnings_series_cache: Mutex::new(BTreeMap::new()),
            }),
            managed: None,
        }
    }

    pub(crate) fn multi_account(
        status_provider: Arc<dyn Fn() -> Value + Send + Sync>,
        events_tx: broadcast::Sender<WebEvent>,
    ) -> Self {
        let events_rx = events_tx.subscribe();
        Self {
            status_provider,
            hostname: resolve_hostname(),
            events_tx,
            recent_events: Mutex::new((events_rx, VecDeque::with_capacity(RECENT_EVENTS_CAP))),
            reload_wake: None,
            drops_wake: None,
            single: None,
            managed: None,
        }
    }

    pub(crate) fn managed(hub: Arc<WebControlHub>) -> Self {
        let events_tx = hub.events_tx.clone();
        let events_rx = events_tx.subscribe();
        let hub_status = Arc::clone(&hub);
        Self {
            status_provider: Arc::new(move || hub_status.status_json_for(None)),
            hostname: hub.hostname.clone(),
            events_tx,
            recent_events: Mutex::new((events_rx, VecDeque::with_capacity(RECENT_EVENTS_CAP))),
            reload_wake: None,
            drops_wake: None,
            single: None,
            managed: Some(hub),
        }
    }

    fn require_single(&self, feature: &str) -> Result<&SingleAccountContext, WebApiError> {
        self.single.as_ref().ok_or_else(|| {
            WebApiError::Unavailable(format!("{feature} unavailable in multi-account mode"))
        })
    }

    fn drain_recent_events(&self) -> Vec<WebEvent> {
        let mut guard = lock(&self.recent_events);
        let (rx, ring) = &mut *guard;
        loop {
            match rx.try_recv() {
                Ok(event) => {
                    if ring.len() >= RECENT_EVENTS_CAP {
                        ring.pop_front();
                    }
                    ring.push_back(event);
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(
                    broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
                ) => break,
            }
        }
        ring.iter().rev().cloned().collect()
    }
}

impl WebBackend for AppWebBackend {
    fn status_json(&self) -> Value {
        if let Some(hub) = &self.managed {
            return hub.status_json_for(None);
        }
        (self.status_provider)()
    }

    fn status_json_for(&self, account: Option<&str>) -> Value {
        if let Some(hub) = &self.managed {
            return hub.status_json_for(account);
        }
        self.status_json()
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.events_tx.subscribe()
    }

    fn request(&self, action: WebAction) -> Result<(), WebActionError> {
        if let Some(hub) = &self.managed {
            return hub.request_for(action, None);
        }
        match action {
            WebAction::ReloadConfig => match &self.reload_wake {
                Some(wake) => {
                    wake.notify_one();
                    Ok(())
                }
                None => Err(WebActionError::Unavailable(String::from(
                    "config reload watcher is not attached",
                ))),
            },
            WebAction::ClaimDrops => match &self.drops_wake {
                Some(wake) => {
                    wake.notify_one();
                    Ok(())
                }
                None => Err(WebActionError::Unavailable(String::from(
                    "drop claim loop is not enabled for this configuration",
                ))),
            },
        }
    }

    fn request_for(&self, action: WebAction, account: Option<&str>) -> Result<(), WebActionError> {
        if let Some(hub) = &self.managed {
            return hub.request_for(action, account);
        }
        self.request(action)
    }

    fn dashboard_json(&self) -> Value {
        if let Some(hub) = &self.managed {
            return hub.dashboard_json_for(None, self.drain_recent_events());
        }
        let status_val = (self.status_provider)();
        let recent_events = self.drain_recent_events();
        let now_unix = unix_now_infallible();

        let Some(single) = &self.single else {
            let host = build_host_meta(&self.hostname, &status_val, now_unix, None);
            return serde_json::to_value(DashboardPayload {
                status: status_val,
                mode: "multi",
                setup_required: false,
                multi_account: true,
                selected_account: None,
                selected_username: None,
                account_state: None,
                account_auth_error: None,
                accounts: Vec::new(),
                pending_new_auth: None,
                host,
                slot_pins: [None, None],
                watch_slots: Vec::new(),
                channels: Vec::new(),
                recent_events,
            })
            .unwrap_or_else(|_| serde_json::json!({}));
        };

        let snapshot = single
            .tokio_handle
            .block_on(single.runtime.web_dashboard_snapshot())
            .ok();
        let points_24h = single.cached_channel_points_24h(now_unix);
        let host = build_host_meta(
            &self.hostname,
            &status_val,
            now_unix,
            Some(single.session_store_encrypted),
        );
        let slot_pins = snapshot
            .as_ref()
            .map_or_else(|| [None, None], |snap| snap.manual_slot_pins.clone());
        let resolved_slots = resolve_watch_slots(&status_val, snapshot.as_ref(), &slot_pins);
        let drop_progress = extract_drop_progress(&status_val);
        let channels = snapshot
            .as_ref()
            .map(|snap| {
                build_channels(
                    &snap.streamers,
                    &resolved_slots,
                    &points_24h,
                    &drop_progress,
                )
            })
            .unwrap_or_default();

        serde_json::to_value(DashboardPayload {
            status: status_val,
            mode: "single",
            setup_required: false,
            multi_account: false,
            selected_account: Some(single.running_config.username.clone()),
            selected_username: Some(single.running_config.username.clone()),
            account_state: Some(String::from("ready")),
            account_auth_error: None,
            accounts: Vec::new(),
            pending_new_auth: None,
            host,
            slot_pins,
            watch_slots: resolved_slots,
            channels,
            recent_events,
        })
        .unwrap_or_else(|_| serde_json::json!({}))
    }

    fn dashboard_json_for(&self, account: Option<&str>) -> Value {
        if let Some(hub) = &self.managed {
            return hub.dashboard_json_for(account, self.drain_recent_events());
        }
        self.dashboard_json()
    }

    fn earnings_json(&self, range: &str) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.earnings_json_for(range, None);
        }
        let single = self.require_single("earnings telemetry")?;
        let now_unix = unix_now_infallible();
        single.cached_earnings_series_json(range, now_unix)
    }

    fn earnings_json_for(&self, range: &str, account: Option<&str>) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.earnings_json_for(range, account);
        }
        self.earnings_json(range)
    }

    fn set_watch_slots(&self, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.set_watch_slots_for(&body, None, self.drain_recent_events());
        }
        let single = self.require_single("watch slot controls")?;
        let status_val = (self.status_provider)();
        let target = single.as_target(self.reload_wake.as_ref());
        let normalized = set_watch_slots_for_target(&target, &body, &status_val)?;
        Ok(serde_json::json!({
            "ok": true,
            "slot_pins": normalized,
            "dashboard": self.dashboard_json(),
        }))
    }

    fn set_watch_slots_for(
        &self,
        body: Value,
        account: Option<&str>,
    ) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.set_watch_slots_for(&body, account, self.drain_recent_events());
        }
        self.set_watch_slots(body)
    }

    fn get_config_json(&self) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.get_config_json_for(None);
        }
        let single = self.require_single("config editor")?;
        let target = single.as_target(self.reload_wake.as_ref());
        get_config_json_for_target(&target)
    }

    fn get_config_json_for(&self, account: Option<&str>) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.get_config_json_for(account);
        }
        self.get_config_json()
    }

    fn update_config_json(&self, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.update_config_json_for(&body, None);
        }
        let single = self.require_single("config editor")?;
        let target = single.as_target(self.reload_wake.as_ref());
        let (val, _) = update_config_json_for_target(&target, &body)?;
        Ok(val)
    }

    fn update_config_json_for(
        &self,
        body: Value,
        account: Option<&str>,
    ) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.update_config_json_for(&body, account);
        }
        self.update_config_json(body)
    }

    fn add_channel(&self, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.add_channel_for(&body, None);
        }
        let single = self.require_single("channel management")?;
        let target = single.as_target(self.reload_wake.as_ref());
        let (val, _) = add_channel_for_target(&target, &body)?;
        Ok(val)
    }

    fn add_channel_for(&self, body: Value, account: Option<&str>) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.add_channel_for(&body, account);
        }
        self.add_channel(body)
    }

    fn remove_channel(&self, login: &str) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.remove_channel_for(login, None);
        }
        let single = self.require_single("channel management")?;
        let target = single.as_target(self.reload_wake.as_ref());
        let (val, _) = remove_channel_for_target(&target, login)?;
        Ok(val)
    }

    fn remove_channel_for(&self, login: &str, account: Option<&str>) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.remove_channel_for(login, account);
        }
        self.remove_channel(login)
    }

    fn update_channel_override(&self, login: &str, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.update_channel_override_for(login, body, None);
        }
        let single = self.require_single("channel overrides")?;
        let target = single.as_target(self.reload_wake.as_ref());
        update_channel_override_for_target(&target, login, body)
    }

    fn update_channel_override_for(
        &self,
        login: &str,
        body: Value,
        account: Option<&str>,
    ) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.update_channel_override_for(login, body, account);
        }
        self.update_channel_override(login, body)
    }

    fn list_accounts(&self) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return Ok(hub.list_accounts());
        }
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    fn start_account(&self, account_id: &str) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.tokio_handle.block_on(hub.start_account_arc(account_id));
        }
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    fn stop_account(&self, account_id: &str) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.tokio_handle.block_on(hub.stop_account_arc(account_id));
        }
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    fn remove_account(&self, account_id: &str, delete_data: bool) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub
                .tokio_handle
                .block_on(hub.remove_account_arc(account_id, delete_data));
        }
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    fn start_device_auth(&self, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.tokio_handle.block_on(hub.start_device_auth(body));
        }
        Err(WebApiError::Unavailable(String::from(
            "device auth unavailable",
        )))
    }

    fn device_auth_status(&self, target: Option<&str>) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return Ok(hub.device_auth_status(target));
        }
        Err(WebApiError::Unavailable(String::from(
            "device auth unavailable",
        )))
    }

    fn cancel_device_auth(&self, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.cancel_device_auth(&body);
        }
        Err(WebApiError::Unavailable(String::from(
            "device auth unavailable",
        )))
    }

    fn import_auth_token(&self, body: Value) -> Result<Value, WebApiError> {
        if let Some(hub) = &self.managed {
            return hub.tokio_handle.block_on(hub.import_auth_token(body));
        }
        Err(WebApiError::Unavailable(String::from(
            "token import unavailable",
        )))
    }
}

pub(crate) fn set_watch_slots_for_target(
    target: &AccountWebTarget<'_>,
    body: &Value,
    status_val: &Value,
) -> Result<[Option<String>; 2], WebApiError> {
    let runtime = target.runtime.ok_or_else(|| {
        WebApiError::Unavailable(String::from(
            "watch slot controls unavailable while account is not running",
        ))
    })?;
    let Some(obj) = body.as_object() else {
        return Err(WebApiError::BadRequest(String::from(
            "request body must be a JSON object",
        )));
    };

    let snapshot = target
        .tokio_handle
        .block_on(runtime.web_dashboard_snapshot())
        .map_err(|err| {
            tracing::warn!(operation = "web-slots", %err, "failed to load runtime snapshot");
            WebApiError::Internal(String::from("failed to load runtime snapshot"))
        })?;

    let pins = if let Some(action) = obj.get("action").and_then(Value::as_str) {
        match action {
            "auto" => [None, None],
            "swap" => {
                let current_pins = &snapshot.manual_slot_pins;
                let resolved = resolve_watch_slots(status_val, Some(&snapshot), current_pins);
                let cur0 = current_pins[0]
                    .clone()
                    .or_else(|| resolved.first().and_then(|s| s.login.clone()));
                let cur1 = current_pins[1]
                    .clone()
                    .or_else(|| resolved.get(1).and_then(|s| s.login.clone()));
                [cur1, cur0]
            }
            other => {
                return Err(WebApiError::BadRequest(format!(
                    "unsupported slot action: {other}"
                )));
            }
        }
    } else if let Some(slots) = obj.get("slots").and_then(Value::as_array) {
        if slots.len() != 2 {
            return Err(WebApiError::BadRequest(String::from(
                "slots must be a 2-element array",
            )));
        }
        let disk_cfg = load_disk_or_running_config(target)?;
        let mut next = [None, None];
        for (idx, item) in slots.iter().enumerate() {
            next[idx] = parse_slot_entry(item, &snapshot, &disk_cfg)?;
        }
        next
    } else {
        return Err(WebApiError::BadRequest(String::from(
            "expected 'action' or 'slots' in request body",
        )));
    };

    target
        .tokio_handle
        .block_on(runtime.set_manual_slot_pins(pins))
        .map_err(|err| watch_slot_error("web-slots", err))
}

pub(crate) fn get_config_json_for_target(
    target: &AccountWebTarget<'_>,
) -> Result<Value, WebApiError> {
    let cfg = load_disk_or_running_config(target)?;
    let view = redacted_config_view(&cfg).map_err(map_config_error)?;
    serde_json::to_value(view).map_err(|err| serialize_error("web-config", err))
}

pub(crate) fn update_config_json_for_target(
    target: &AccountWebTarget<'_>,
    body: &Value,
) -> Result<(Value, ConfigFile), WebApiError> {
    let (config_val, clear_secrets) = parse_config_update_body(body.clone())?;
    let _guard = lock(target.config_write_lock);
    let previous_disk = load_disk_or_running_config(target)?;
    let outcome = apply_redacted_config_update(
        target.config_path,
        &previous_disk,
        config_val,
        &clear_secrets,
        target.validate_config_fn,
    )
    .map_err(map_config_error)?;
    let restart_keys: Vec<String> = match target.running_config {
        Some(running) => diff_configs(running, &outcome.config)
            .map_err(map_config_error)?
            .into_iter()
            .filter(|change| matches!(change.class, ReloadClass::NeedsRestart))
            .map(|change| change.name)
            .collect(),
        None => Vec::new(),
    };
    if let Some(wake) = target.reload_wake {
        wake.notify_one();
    }
    let response = serde_json::json!({
        "ok": true,
        "config": outcome.redacted.config,
        "secrets_set": outcome.redacted.secrets_set,
        "live_keys": outcome.live_keys,
        "restart_keys": restart_keys,
    });
    Ok((response, outcome.config))
}

pub(crate) fn add_channel_for_target(
    target: &AccountWebTarget<'_>,
    body: &Value,
) -> Result<(Value, usize), WebApiError> {
    let raw = body
        .get("input")
        .or_else(|| body.get("login"))
        .and_then(Value::as_str)
        .ok_or_else(|| WebApiError::BadRequest(String::from("missing 'input' or 'login'")))?;
    let login = parse_twitch_login(raw).map_err(|err| WebApiError::BadRequest(err.to_string()))?;

    let _guard = lock(target.config_write_lock);
    let mut cfg = load_disk_or_running_config(target)?;
    if cfg
        .streamers
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(&login))
    {
        return Err(WebApiError::Conflict(format!(
            "channel {login} is already monitored"
        )));
    }
    cfg.streamers.push(login.clone());
    let count = cfg.streamers.len();
    save_config_file(target.config_path, &cfg, target.validate_config_fn)
        .map_err(map_config_error)?;
    if let Some(wake) = target.reload_wake {
        wake.notify_one();
    }
    Ok((
        serde_json::json!({
            "ok": true,
            "login": login,
        }),
        count,
    ))
}

pub(crate) fn remove_channel_for_target(
    target: &AccountWebTarget<'_>,
    login: &str,
) -> Result<(Value, usize), WebApiError> {
    let login =
        parse_twitch_login(login).map_err(|err| WebApiError::BadRequest(err.to_string()))?;

    let _guard = lock(target.config_write_lock);
    let mut cfg = load_disk_or_running_config(target)?;
    let before = cfg.streamers.len();
    cfg.streamers
        .retain(|existing| !existing.eq_ignore_ascii_case(&login));
    if cfg.streamers.len() == before {
        return Err(WebApiError::NotFound(format!(
            "channel {login} is not in configuration"
        )));
    }
    cfg.streamer_overrides
        .retain(|key, _| !key.eq_ignore_ascii_case(&login));
    let count = cfg.streamers.len();
    save_config_file(target.config_path, &cfg, target.validate_config_fn)
        .map_err(map_config_error)?;

    if let Some(runtime) = target.runtime {
        let pins = target
            .tokio_handle
            .block_on(runtime.manual_slot_pins())
            .map_err(|err| watch_slot_error("web-channels", err))?;
        if pins.iter().any(|pin| {
            pin.as_deref()
                .is_some_and(|p| p.eq_ignore_ascii_case(&login))
        }) {
            let cleared = pins.map(|pin| pin.filter(|p| !p.eq_ignore_ascii_case(&login)));
            target
                .tokio_handle
                .block_on(runtime.set_manual_slot_pins(cleared))
                .map_err(|err| watch_slot_error("web-channels", err))?;
        }
    }

    if let Some(wake) = target.reload_wake {
        wake.notify_one();
    }
    Ok((
        serde_json::json!({
            "ok": true,
            "removed": login,
        }),
        count,
    ))
}

pub(crate) fn update_channel_override_for_target(
    target: &AccountWebTarget<'_>,
    login: &str,
    body: Value,
) -> Result<Value, WebApiError> {
    let login =
        parse_twitch_login(login).map_err(|err| WebApiError::BadRequest(err.to_string()))?;
    let override_cfg = parse_streamer_override(body)?;

    let _guard = lock(target.config_write_lock);
    let mut cfg = load_disk_or_running_config(target)?;
    let in_config = cfg
        .streamers
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(&login));
    let in_runtime = if in_config {
        true
    } else if let Some(runtime) = target.runtime {
        target
            .tokio_handle
            .block_on(runtime.web_dashboard_snapshot())
            .ok()
            .is_some_and(|snap| {
                snap.streamers
                    .iter()
                    .any(|s| s.username.eq_ignore_ascii_case(&login))
            })
    } else {
        false
    };
    if !in_runtime {
        return Err(WebApiError::NotFound(format!(
            "channel {login} is not monitored"
        )));
    }

    cfg.streamer_overrides
        .retain(|key, _| !key.eq_ignore_ascii_case(&login));
    let stored = if override_cfg == StreamerSettingsOverride::default() {
        Value::Null
    } else {
        let value = serde_json::to_value(&override_cfg)
            .map_err(|err| serialize_error("web-channels", err))?;
        cfg.streamer_overrides.insert(login.clone(), override_cfg);
        value
    };

    save_config_file(target.config_path, &cfg, target.validate_config_fn)
        .map_err(map_config_error)?;
    if let Some(wake) = target.reload_wake {
        wake.notify_one();
    }
    Ok(serde_json::json!({
        "ok": true,
        "login": login,
        "override": stored,
    }))
}

fn load_disk_or_running_config(target: &AccountWebTarget<'_>) -> Result<ConfigFile, WebApiError> {
    match preview_config(target.config_path) {
        Ok(preview) => Ok(preview.config),
        Err(err)
            if err
                .io_error()
                .is_some_and(|io_err| io_err.kind() == std::io::ErrorKind::NotFound) =>
        {
            if let Some(running) = target.running_config {
                Ok(running.clone())
            } else {
                Err(map_config_error(err))
            }
        }
        Err(err) => Err(map_config_error(err)),
    }
}

pub(crate) fn validate_web_saved_config(cfg: &ConfigFile) -> Result<(), ConfigError> {
    validate_app_config(cfg)?;
    if let Some(TimezoneValidation::Invalid(zone)) =
        validate_timezone_override(cfg.timezone.as_deref())
    {
        return Err(ConfigError::Validation(format!(
            "config.timezone ({zone:?}) is not a valid IANA timezone"
        )));
    }
    Ok(())
}

pub(crate) fn validate_web_saved_account_config(cfg: &ConfigFile) -> Result<(), ConfigError> {
    validate_account_config(cfg)?;
    if let Some(TimezoneValidation::Invalid(zone)) =
        validate_timezone_override(cfg.timezone.as_deref())
    {
        return Err(ConfigError::Validation(format!(
            "config.timezone ({zone:?}) is not a valid IANA timezone"
        )));
    }
    Ok(())
}

pub(crate) fn map_config_error(error: ConfigError) -> WebApiError {
    match error {
        ConfigError::InvalidConfig(err) => WebApiError::BadRequest(err.to_string()),
        ConfigError::Validation(msg) => WebApiError::BadRequest(msg),
        ConfigError::Io(err) | ConfigError::IoOperation { source: err, .. } => {
            tracing::warn!(operation = "web-config", %err, "config storage I/O error");
            WebApiError::Internal(String::from("internal storage error"))
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct PartialSecretFlags {
    proxy: bool,
    discord_webhook_api: bool,
    webhook_url: bool,
}

impl From<PartialSecretFlags> for SecretFlags {
    fn from(flags: PartialSecretFlags) -> Self {
        Self {
            proxy: flags.proxy,
            discord_webhook_api: flags.discord_webhook_api,
            webhook_url: flags.webhook_url,
            web_ui_password_hash: false,
        }
    }
}

fn parse_config_update_body(body: Value) -> Result<(Value, SecretFlags), WebApiError> {
    let Some(obj) = body.as_object() else {
        return Err(WebApiError::BadRequest(String::from(
            "config update body must be a JSON object",
        )));
    };
    if let Some(config_val) = obj.get("config") {
        let clear_secrets = match obj.get("clear_secrets") {
            None | Some(Value::Null) => SecretFlags::default(),
            Some(flags_val) => serde_json::from_value::<PartialSecretFlags>(flags_val.clone())
                .map(SecretFlags::from)
                .map_err(|err| WebApiError::BadRequest(format!("invalid clear_secrets: {err}")))?,
        };
        Ok((config_val.clone(), clear_secrets))
    } else {
        Ok((body, SecretFlags::default()))
    }
}

fn parse_slot_entry(
    item: &Value,
    snapshot: &WebDashboardSnapshot,
    disk_cfg: &ConfigFile,
) -> Result<Option<String>, WebApiError> {
    match item {
        Value::Null => Ok(None),
        Value::String(raw) => {
            let login =
                parse_twitch_login(raw).map_err(|err| WebApiError::BadRequest(err.to_string()))?;
            let exists = snapshot
                .streamers
                .iter()
                .any(|s| s.username.eq_ignore_ascii_case(&login))
                || disk_cfg
                    .streamers
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(&login));
            if !exists {
                return Err(WebApiError::NotFound(format!(
                    "channel {login} is not monitored"
                )));
            }
            Ok(Some(login))
        }
        _ => Err(WebApiError::BadRequest(String::from(
            "slot pin entries must be channel strings or null",
        ))),
    }
}

fn parse_streamer_override(mut body: Value) -> Result<StreamerSettingsOverride, WebApiError> {
    let Some(obj) = body.as_object_mut() else {
        return Err(WebApiError::BadRequest(String::from(
            "channel override payload must be a JSON object",
        )));
    };
    if obj
        .get("bet")
        .is_some_and(|v| !v.is_object() && !v.is_null())
    {
        return Err(WebApiError::BadRequest(String::from(
            "override.bet must be a JSON object",
        )));
    }
    if !obj.contains_key("bet") || obj.get("bet").is_some_and(Value::is_null) {
        obj.insert(String::from("bet"), Value::Object(Map::new()));
    }
    validate_override_keys(obj)?;
    serde_json::from_value::<StreamerSettingsOverride>(body)
        .map_err(|err| WebApiError::BadRequest(format!("invalid channel override: {err}")))
}

fn validate_override_keys(obj: &Map<String, Value>) -> Result<(), WebApiError> {
    if let Some(unknown) = obj
        .keys()
        .find(|k| !ALLOWED_OVERRIDE_KEYS.contains(&k.as_str()))
    {
        return Err(WebApiError::BadRequest(format!(
            "unknown channel override key: {unknown}"
        )));
    }
    if let Some(bet_obj) = obj.get("bet").and_then(Value::as_object) {
        if let Some(unknown) = bet_obj
            .keys()
            .find(|k| !ALLOWED_BET_KEYS.contains(&k.as_str()))
        {
            return Err(WebApiError::BadRequest(format!(
                "unknown channel override.bet key: {unknown}"
            )));
        }
        if let Some(filter_val) = bet_obj.get("filter_condition") {
            if let Some(filter_obj) = filter_val.as_object() {
                if let Some(unknown) = filter_obj
                    .keys()
                    .find(|k| !ALLOWED_FILTER_KEYS.contains(&k.as_str()))
                {
                    return Err(WebApiError::BadRequest(format!(
                        "unknown channel override.bet.filter_condition key: {unknown}"
                    )));
                }
            } else if !filter_val.is_null() {
                return Err(WebApiError::BadRequest(String::from(
                    "override.bet.filter_condition must be a JSON object or null",
                )));
            }
        }
    }
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct HostMeta<'a> {
    hostname: &'a str,
    memory_rss_bytes: Option<u64>,
    uptime_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_store_encrypted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_store: Option<&'static str>,
}

pub(crate) fn build_host_meta<'a>(
    hostname: &'a str,
    status_val: &Value,
    now_unix: u64,
    session_store_encrypted: Option<bool>,
) -> HostMeta<'a> {
    let memory_rss_bytes = read_memory_rss_bytes();
    let uptime_seconds = status_val
        .get("started_at_unix")
        .and_then(Value::as_u64)
        .map(|started| now_unix.saturating_sub(started));

    HostMeta {
        hostname,
        memory_rss_bytes,
        uptime_seconds,
        session_store_encrypted,
        session_store: session_store_encrypted.map(|encrypted| {
            if encrypted {
                "AES-256-GCM"
            } else {
                "Plaintext"
            }
        }),
    }
}

pub(crate) fn resolve_hostname() -> String {
    for key in ["COMPUTERNAME", "HOSTNAME"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(raw) = std::fs::read_to_string("/etc/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    String::from("local")
}

fn read_memory_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
                return kb.checked_mul(1024);
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[derive(Serialize)]
pub(crate) struct ResolvedSlot {
    slot: usize,
    selected: bool,
    login: Option<String>,
    #[serde(skip_serializing)]
    channel_index: Option<usize>,
    pinned: bool,
    pinned_channel: Option<String>,
    game: String,
    progress: String,
    selection_reason: Option<String>,
    last_accepted_watch_unix: Option<u64>,
    last_activity_unix: u64,
    consecutive_failures: u32,
}

#[derive(Serialize)]
pub(crate) struct ChannelView<'a> {
    login: &'a str,
    live: bool,
    game: &'a str,
    pts24h: i64,
    balance: i64,
    #[serde(rename = "dropActive")]
    drop_active: bool,
    #[serde(rename = "dropPct")]
    drop_pct: Option<u64>,
    streak: bool,
    age: u64,
    status: &'static str,
    reason: Cow<'a, str>,
}

#[derive(Serialize)]
pub(crate) struct DashboardPayload<'a> {
    pub(crate) status: Value,
    pub(crate) mode: &'static str,
    pub(crate) setup_required: bool,
    pub(crate) multi_account: bool,
    pub(crate) selected_account: Option<String>,
    pub(crate) selected_username: Option<String>,
    pub(crate) account_state: Option<String>,
    pub(crate) account_auth_error: Option<String>,
    pub(crate) accounts: Vec<AccountCardInfo>,
    pub(crate) pending_new_auth: Option<PublicAuthFlow>,
    pub(crate) host: HostMeta<'a>,
    pub(crate) slot_pins: [Option<String>; 2],
    pub(crate) watch_slots: Vec<ResolvedSlot>,
    pub(crate) channels: Vec<ChannelView<'a>>,
    pub(crate) recent_events: Vec<WebEvent>,
}

fn resolve_slot_streamer<'a>(
    snapshot: Option<&'a WebDashboardSnapshot>,
    channel_index: Option<usize>,
    channel_key: Option<&str>,
) -> Option<&'a WebStreamerView> {
    let snap = snapshot?;
    if let Some(idx) = channel_index {
        if let Some(candidate) = snap.streamers.get(idx) {
            if channel_key.is_none_or(|key| {
                candidate.channel_id.is_empty()
                    || anonymized_key("channel", &candidate.channel_id) == key
            }) {
                return Some(candidate);
            }
        }
    }
    channel_key.and_then(|key| {
        snap.streamers
            .iter()
            .find(|s| !s.channel_id.is_empty() && anonymized_key("channel", &s.channel_id) == key)
    })
}

pub(crate) fn resolve_watch_slots(
    status_val: &Value,
    snapshot: Option<&WebDashboardSnapshot>,
    slot_pins: &[Option<String>; 2],
) -> Vec<ResolvedSlot> {
    let status_slots = status_val.get("watch_slots").and_then(Value::as_array);
    let mut out = Vec::with_capacity(2);
    for (i, pin) in slot_pins.iter().enumerate() {
        let ws = status_slots.and_then(|arr| {
            arr.iter()
                .find(|entry| entry.get("slot").and_then(Value::as_u64) == Some(i as u64))
                .or_else(|| arr.get(i))
        });
        let selected = ws
            .and_then(|w| w.get("selected"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let channel_index = ws
            .and_then(|w| w.get("channel_index"))
            .and_then(Value::as_u64)
            .and_then(|n| usize::try_from(n).ok());
        let channel_key = ws
            .and_then(|w| w.get("channel_key"))
            .and_then(Value::as_str);
        let streamer = if selected {
            resolve_slot_streamer(snapshot, channel_index, channel_key)
        } else {
            None
        };
        let pinned_channel = pin.clone();
        let pinned = pinned_channel.is_some();
        let login = streamer.map(|s| s.username.clone());
        let game = streamer.map(|s| s.game_name.clone()).unwrap_or_default();
        let progress = ws
            .and_then(|w| w.get("progress"))
            .and_then(Value::as_str)
            .map_or_else(
                || String::from(if selected { "earning" } else { "idle" }),
                str::to_string,
            );
        let selection_reason = if selected {
            ws.and_then(|w| w.get("selection_reason"))
                .and_then(Value::as_str)
                .map(str::to_string)
        } else {
            None
        };
        let last_accepted_watch_unix = ws
            .and_then(|w| w.get("last_accepted_watch_unix"))
            .and_then(Value::as_u64);
        let last_activity_unix = ws
            .and_then(|w| w.get("last_activity_unix"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let consecutive_failures = ws
            .and_then(|w| w.get("consecutive_failures"))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);

        out.push(ResolvedSlot {
            slot: i,
            selected,
            login,
            channel_index,
            pinned,
            pinned_channel,
            game,
            progress,
            selection_reason,
            last_accepted_watch_unix,
            last_activity_unix,
            consecutive_failures,
        });
    }
    out
}

#[derive(Clone, Copy)]
pub(crate) struct DropProgressEntry<'a> {
    campaign_name: &'a str,
    game_name: &'a str,
    current_minutes: i64,
    required_minutes: i64,
    is_claimed: bool,
}

pub(crate) fn extract_drop_progress(status_val: &Value) -> Vec<DropProgressEntry<'_>> {
    let Some(items) = status_val
        .get("counters")
        .and_then(|c| c.get("drop_progress"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            Some(DropProgressEntry {
                campaign_name: item.get("campaign_name")?.as_str().unwrap_or(""),
                game_name: item.get("game_name").and_then(Value::as_str).unwrap_or(""),
                current_minutes: item.get("current_minutes_watched")?.as_i64()?,
                required_minutes: item.get("required_minutes_watched")?.as_i64()?,
                is_claimed: item
                    .get("is_claimed")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            })
        })
        .collect()
}

fn compute_drop_pct(
    drop_watch_target: Option<DropWatchTarget>,
    game: &str,
    drop_progress: &[DropProgressEntry<'_>],
) -> Option<u64> {
    let calc = |entry: &DropProgressEntry<'_>| -> Option<u64> {
        let cur = entry.current_minutes.max(0);
        let req = entry.required_minutes;
        if req <= 0 {
            return None;
        }
        let pct = cur.saturating_mul(100) / req;
        u64::try_from(pct.clamp(0, 100)).ok()
    };

    if let Some(target) = drop_watch_target {
        let target_rem = target.remaining_minutes.max(0);
        let matches: Vec<&DropProgressEntry<'_>> = drop_progress
            .iter()
            .filter(|entry| {
                !entry.is_claimed
                    && entry.required_minutes > 0
                    && entry.required_minutes.saturating_sub(entry.current_minutes) == target_rem
            })
            .collect();
        if !game.is_empty() {
            if let Some(matched) = matches.iter().copied().find(|entry| {
                !entry.game_name.is_empty() && entry.game_name.eq_ignore_ascii_case(game)
            }) {
                return calc(matched);
            }
            let game_lower = game.to_ascii_lowercase();
            if let Some(matched) = matches.iter().copied().find(|entry| {
                entry
                    .campaign_name
                    .to_ascii_lowercase()
                    .contains(&game_lower)
            }) {
                return calc(matched);
            }
        }
        if let Some(first) = matches.first().copied() {
            return calc(first);
        }
    }

    if !game.is_empty() {
        if let Some(matched) = drop_progress.iter().find(|entry| {
            !entry.is_claimed
                && entry.required_minutes > 0
                && !entry.game_name.is_empty()
                && entry.game_name.eq_ignore_ascii_case(game)
        }) {
            return calc(matched);
        }
        let game_lower = game.to_ascii_lowercase();
        if let Some(matched) = drop_progress.iter().find(|entry| {
            if entry.is_claimed || entry.required_minutes <= 0 {
                return false;
            }
            let camp_lower = entry.campaign_name.to_ascii_lowercase();
            camp_lower == game_lower || camp_lower.contains(&game_lower)
        }) {
            return calc(matched);
        }
    }

    None
}

pub(crate) fn build_channels<'a>(
    streamers: &'a [WebStreamerView],
    resolved_slots: &[ResolvedSlot],
    points_24h: &BTreeMap<String, i64>,
    drop_progress: &[DropProgressEntry<'_>],
) -> Vec<ChannelView<'a>> {
    streamers
        .iter()
        .enumerate()
        .map(|(idx, streamer)| {
            let active_slot = resolved_slots.iter().find(|slot| {
                slot.selected
                    && match slot.login.as_deref() {
                        Some(login) => login == streamer.username,
                        None => slot.channel_index == Some(idx),
                    }
            });
            let pts24h = if streamer.username.bytes().any(|b| b.is_ascii_uppercase()) {
                points_24h
                    .get(&streamer.username.to_ascii_lowercase())
                    .copied()
            } else {
                points_24h.get(&streamer.username).copied()
            }
            .or_else(|| {
                (!streamer.channel_id.is_empty())
                    .then(|| points_24h.get(&streamer.channel_id).copied())
                    .flatten()
            })
            .unwrap_or(0);
            let drop_active = streamer.is_online
                && (streamer.has_active_drop_campaign || streamer.drop_watch_target.is_some());
            let drop_pct = if drop_active {
                compute_drop_pct(
                    streamer.drop_watch_target,
                    &streamer.game_name,
                    drop_progress,
                )
            } else {
                None
            };
            let age = [
                streamer.last_server_confirmed_points_at,
                streamer.last_context_observed_at,
            ]
            .into_iter()
            .flatten()
            .filter_map(|dt| u64::try_from(dt.unix_timestamp()).ok())
            .max()
            .unwrap_or(0);
            let status = if active_slot.is_some_and(|slot| {
                matches!(slot.progress.as_str(), "stalled" | "first_credit_overdue")
            }) {
                "stalled"
            } else if streamer.is_online {
                "earning"
            } else {
                "offline"
            };
            let reason = active_slot
                .and_then(|slot| slot.selection_reason.as_deref())
                .map_or_else(
                    || {
                        Cow::Borrowed(if streamer.discovered {
                            "discovered"
                        } else if streamer.is_online {
                            "live"
                        } else {
                            "offline"
                        })
                    },
                    |r| Cow::Owned(r.to_string()),
                );

            ChannelView {
                login: &streamer.username,
                live: streamer.is_online,
                game: &streamer.game_name,
                pts24h,
                balance: streamer.channel_points,
                drop_active,
                drop_pct,
                streak: streamer.watch_streak_missing,
                age,
                status,
                reason,
            }
        })
        .collect()
}

/// Spawns the opt-in Web UI server task when `config.enabled` is true.
/// Returns `Ok(None)` when disabled so default deployments run zero extra tasks.
pub(crate) fn spawn_web_ui_task(
    config: &WebUiConfig,
    backend: Arc<dyn WebBackend>,
    health: Option<HealthTracker>,
    stop_rx: watch::Receiver<bool>,
) -> Result<Option<tokio::task::JoinHandle<()>>> {
    if !config.enabled {
        return Ok(None);
    }
    let bind: SocketAddr = config
        .bind
        .trim()
        .parse()
        .context("parse web_ui.bind socket address")?;
    let password_hash =
        PasswordHash::parse(&config.password_hash).context("parse web_ui.password_hash")?;
    let allow_non_loopback = !bind.ip().is_loopback();
    if allow_non_loopback {
        tracing::warn!(
            task = TASK_NAME,
            bind = %bind,
            "web_ui.bind is non-loopback; prefer 127.0.0.1 or a host-side 127.0.0.1 port mapping behind a TLS reverse proxy"
        );
    }
    if let Some(health) = &health {
        health.register(TASK_NAME, STALE_AFTER);
    }
    let server_config = WebServerConfig {
        bind,
        password_hash,
        allowed_hosts: config.allowed_hosts.clone(),
        allow_non_loopback,
    };
    let handle = tokio::spawn(async move {
        let heartbeat_health = health.clone();
        let mut heartbeat_stop = stop_rx.clone();
        let heartbeat = tokio::spawn(async move {
            let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = stopped(&mut heartbeat_stop) => return,
                    _ = interval.tick() => {
                        if let Some(h) = &heartbeat_health {
                            h.success(TASK_NAME);
                        }
                    }
                }
            }
        });
        let bound_health = health.clone();
        let result = tm_web::serve(server_config, backend, stop_rx, move |addr| {
            tracing::info!(task = TASK_NAME, bind = %addr, "web UI listening");
            if let Some(h) = &bound_health {
                h.success(TASK_NAME);
            }
        })
        .await;
        heartbeat.abort();
        if let Err(error) = result {
            tracing::error!(task = TASK_NAME, %error, "web UI server stopped with error");
            if let Some(h) = &health {
                h.failure(TASK_NAME, "server-error");
            }
        }
    });
    Ok(Some(handle))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "../tests/unit/web_tests.rs"]
mod tests;
