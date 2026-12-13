//! Application wiring for the opt-in authenticated local Web UI (`tm-web`).

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::{Map, Value};
use tm_auth::PasswordHash;
use tm_config::{
    apply_redacted_config_update, parse_twitch_login, preview_config, redacted_config_view,
    save_config_file, BetConfig, ConfigError, ConfigFile, FilterConditionConfig, SecretFlags,
    StreamerSettingsOverride, WebUiConfig,
};
use tm_domain::{Stream, Streamer};
use tm_runtime::{RuntimeHandle, RuntimeState};
use tm_web::{WebAction, WebActionError, WebApiError, WebBackend, WebEvent, WebServerConfig};
use tokio::sync::{broadcast, watch, Notify};

use crate::bootstrap::{validate_app_config, validate_timezone_override, TimezoneValidation};
use crate::earnings::{channel_points_24h, earnings_series};
use crate::status::{anonymized_key, unix_now_infallible, HealthTracker};
use crate::utilities::{lock, stopped};

pub(crate) const TASK_NAME: &str = "web-ui";
const STALE_AFTER: Duration = Duration::from_secs(10 * 60);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
const RECENT_EVENTS_CAP: usize = 50;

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

struct SingleAccountContext {
    runtime: RuntimeHandle,
    tokio_handle: tokio::runtime::Handle,
    work_dir: PathBuf,
    config_path: PathBuf,
    running_config: Arc<ConfigFile>,
    session_store_encrypted: bool,
    config_write_lock: Mutex<()>,
}

pub(crate) struct AppWebBackend {
    status_provider: Arc<dyn Fn() -> Value + Send + Sync>,
    events_tx: broadcast::Sender<WebEvent>,
    recent_events: Mutex<(broadcast::Receiver<WebEvent>, VecDeque<WebEvent>)>,
    reload_wake: Option<Arc<Notify>>,
    drops_wake: Option<Arc<Notify>>,
    single: Option<SingleAccountContext>,
}

impl AppWebBackend {
    pub(crate) fn single_account(params: AppWebBackendParams) -> Self {
        let events_rx = params.events_tx.subscribe();
        Self {
            status_provider: params.status_provider,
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
            }),
        }
    }

    pub(crate) fn multi_account(
        status_provider: Arc<dyn Fn() -> Value + Send + Sync>,
        events_tx: broadcast::Sender<WebEvent>,
    ) -> Self {
        let events_rx = events_tx.subscribe();
        Self {
            status_provider,
            events_tx,
            recent_events: Mutex::new((events_rx, VecDeque::with_capacity(RECENT_EVENTS_CAP))),
            reload_wake: None,
            drops_wake: None,
            single: None,
        }
    }

    fn require_single(&self, feature: &str) -> Result<&SingleAccountContext, WebApiError> {
        self.single.as_ref().ok_or_else(|| {
            WebApiError::Unavailable(format!("{feature} unavailable in multi-account mode"))
        })
    }

    fn wake_reload(&self) {
        if let Some(wake) = &self.reload_wake {
            wake.notify_one();
        }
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
        (self.status_provider)()
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.events_tx.subscribe()
    }

    fn request(&self, action: WebAction) -> Result<(), WebActionError> {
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

    fn dashboard_json(&self) -> Value {
        let status_val = (self.status_provider)();
        let recent_events = self.drain_recent_events();
        let now_unix = unix_now_infallible();

        let Some(single) = &self.single else {
            let host = build_host_meta(&status_val, now_unix, None);
            return serde_json::json!({
                "status": status_val,
                "multi_account": true,
                "host": host,
                "slot_pins": [Value::Null, Value::Null],
                "watch_slots": [],
                "channels": [],
                "recent_events": recent_events,
            });
        };

        let snapshot = single
            .tokio_handle
            .block_on(single.runtime.state_snapshot())
            .ok();
        let points_24h = channel_points_24h(&single.work_dir, now_unix).unwrap_or_default();
        let host = build_host_meta(&status_val, now_unix, Some(single.session_store_encrypted));
        let slot_pins = snapshot
            .as_ref()
            .map_or_else(|| [None, None], |snap| snap.manual_slot_pins.clone());
        let resolved_slots = resolve_watch_slots(&status_val, snapshot.as_ref(), &slot_pins);
        let watch_slots_json = resolved_slots
            .iter()
            .map(ResolvedSlot::to_json)
            .collect::<Vec<_>>();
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

        serde_json::json!({
            "status": status_val,
            "multi_account": false,
            "host": host,
            "slot_pins": slot_pins,
            "watch_slots": watch_slots_json,
            "channels": channels,
            "recent_events": recent_events,
        })
    }

    fn earnings_json(&self, range: &str) -> Result<Value, WebApiError> {
        let single = self.require_single("earnings telemetry")?;
        if !matches!(range, "1h" | "24h" | "7d" | "30d") {
            return Err(WebApiError::BadRequest(format!(
                "unsupported earnings range: {range}"
            )));
        }
        let now_unix = unix_now_infallible();
        let series = earnings_series(&single.work_dir, range, now_unix).map_err(|err| {
            let msg = err.to_string();
            if msg.contains("unsupported earnings range") {
                WebApiError::BadRequest(msg)
            } else {
                WebApiError::Internal(msg)
            }
        })?;
        serde_json::to_value(series).map_err(|err| WebApiError::Internal(err.to_string()))
    }

    fn set_watch_slots(&self, body: Value) -> Result<Value, WebApiError> {
        let single = self.require_single("watch slot controls")?;
        let Some(obj) = body.as_object() else {
            return Err(WebApiError::BadRequest(String::from(
                "request body must be a JSON object",
            )));
        };

        let snapshot = single
            .tokio_handle
            .block_on(single.runtime.state_snapshot())
            .map_err(|err| WebApiError::Internal(err.to_string()))?;

        let pins = if let Some(action) = obj.get("action").and_then(Value::as_str) {
            match action {
                "auto" => [None, None],
                "swap" => {
                    let status_val = (self.status_provider)();
                    let current_pins = &snapshot.manual_slot_pins;
                    let resolved = resolve_watch_slots(&status_val, Some(&snapshot), current_pins);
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
            let disk_cfg = load_disk_or_running_config(single)?;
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

        let normalized = single
            .tokio_handle
            .block_on(single.runtime.set_manual_slot_pins(pins))
            .map_err(|err| WebApiError::Internal(err.to_string()))?;

        Ok(serde_json::json!({
            "ok": true,
            "slot_pins": normalized,
            "dashboard": self.dashboard_json(),
        }))
    }

    fn get_config_json(&self) -> Result<Value, WebApiError> {
        let single = self.require_single("config editor")?;
        let cfg = load_disk_or_running_config(single)?;
        let view = redacted_config_view(&cfg).map_err(map_config_error)?;
        serde_json::to_value(view).map_err(|err| WebApiError::Internal(err.to_string()))
    }

    fn update_config_json(&self, body: Value) -> Result<Value, WebApiError> {
        let single = self.require_single("config editor")?;
        let (config_val, clear_secrets) = parse_config_update_body(body)?;
        let _guard = lock(&single.config_write_lock);
        let outcome = apply_redacted_config_update(
            &single.config_path,
            &single.running_config,
            config_val,
            &clear_secrets,
            validate_web_saved_config,
        )
        .map_err(map_config_error)?;
        self.wake_reload();
        Ok(serde_json::json!({
            "ok": true,
            "config": outcome.redacted.config,
            "secrets_set": outcome.redacted.secrets_set,
            "live_keys": outcome.live_keys,
            "restart_keys": outcome.restart_keys,
        }))
    }

    fn add_channel(&self, body: Value) -> Result<Value, WebApiError> {
        let single = self.require_single("channel management")?;
        let raw = body
            .get("input")
            .or_else(|| body.get("login"))
            .and_then(Value::as_str)
            .ok_or_else(|| WebApiError::BadRequest(String::from("missing 'input' or 'login'")))?;
        let login =
            parse_twitch_login(raw).map_err(|err| WebApiError::BadRequest(err.to_string()))?;

        let _guard = lock(&single.config_write_lock);
        let mut cfg = load_disk_or_running_config(single)?;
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
        save_config_file(&single.config_path, &cfg, validate_web_saved_config)
            .map_err(map_config_error)?;
        self.wake_reload();
        Ok(serde_json::json!({
            "ok": true,
            "login": login,
        }))
    }

    fn remove_channel(&self, login: &str) -> Result<Value, WebApiError> {
        let single = self.require_single("channel management")?;
        let login =
            parse_twitch_login(login).map_err(|err| WebApiError::BadRequest(err.to_string()))?;

        let _guard = lock(&single.config_write_lock);
        let mut cfg = load_disk_or_running_config(single)?;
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
        save_config_file(&single.config_path, &cfg, validate_web_saved_config)
            .map_err(map_config_error)?;

        let pins = single
            .tokio_handle
            .block_on(single.runtime.manual_slot_pins())
            .map_err(|err| WebApiError::Internal(err.to_string()))?;
        if pins.iter().any(|pin| {
            pin.as_deref()
                .is_some_and(|p| p.eq_ignore_ascii_case(&login))
        }) {
            let cleared = pins.map(|pin| pin.filter(|p| !p.eq_ignore_ascii_case(&login)));
            single
                .tokio_handle
                .block_on(single.runtime.set_manual_slot_pins(cleared))
                .map_err(|err| WebApiError::Internal(err.to_string()))?;
        }

        self.wake_reload();
        Ok(serde_json::json!({
            "ok": true,
            "removed": login,
        }))
    }

    fn update_channel_override(&self, login: &str, body: Value) -> Result<Value, WebApiError> {
        let single = self.require_single("channel overrides")?;
        let login =
            parse_twitch_login(login).map_err(|err| WebApiError::BadRequest(err.to_string()))?;
        let override_cfg = parse_streamer_override(body)?;

        let _guard = lock(&single.config_write_lock);
        let mut cfg = load_disk_or_running_config(single)?;
        let in_config = cfg
            .streamers
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(&login));
        let in_runtime = if in_config {
            true
        } else {
            single
                .tokio_handle
                .block_on(single.runtime.state_snapshot())
                .ok()
                .is_some_and(|snap| {
                    snap.streamers
                        .iter()
                        .any(|s| s.username.eq_ignore_ascii_case(&login))
                })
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
                .map_err(|err| WebApiError::Internal(err.to_string()))?;
            cfg.streamer_overrides.insert(login.clone(), override_cfg);
            value
        };

        save_config_file(&single.config_path, &cfg, validate_web_saved_config)
            .map_err(map_config_error)?;
        self.wake_reload();
        Ok(serde_json::json!({
            "ok": true,
            "login": login,
            "override": stored,
        }))
    }
}

fn load_disk_or_running_config(single: &SingleAccountContext) -> Result<ConfigFile, WebApiError> {
    match preview_config(&single.config_path) {
        Ok(preview) => Ok(preview.config),
        Err(ConfigError::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {
            Ok((*single.running_config).clone())
        }
        Err(err) => Err(map_config_error(err)),
    }
}

fn validate_web_saved_config(cfg: &ConfigFile) -> Result<(), ConfigError> {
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

fn map_config_error(error: ConfigError) -> WebApiError {
    match error {
        ConfigError::InvalidConfig(err) => WebApiError::BadRequest(err.to_string()),
        ConfigError::Validation(msg) => WebApiError::BadRequest(msg),
        ConfigError::Io(err) => WebApiError::Internal(err.to_string()),
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
struct PartialSecretFlags {
    proxy: bool,
    discord_webhook_api: bool,
    webhook_url: bool,
    web_ui_password_hash: bool,
}

impl From<PartialSecretFlags> for SecretFlags {
    fn from(flags: PartialSecretFlags) -> Self {
        Self {
            proxy: flags.proxy,
            discord_webhook_api: flags.discord_webhook_api,
            webhook_url: flags.webhook_url,
            web_ui_password_hash: flags.web_ui_password_hash,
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
    snapshot: &RuntimeState,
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
    let default_override = serde_json::to_value(StreamerSettingsOverride::default())
        .map_err(|err| WebApiError::Internal(err.to_string()))?;
    if let Some(allowed) = default_override.as_object() {
        if let Some(unknown) = obj.keys().find(|k| !allowed.contains_key(*k)) {
            return Err(WebApiError::BadRequest(format!(
                "unknown channel override key: {unknown}"
            )));
        }
    }
    if let Some(bet_obj) = obj.get("bet").and_then(Value::as_object) {
        let default_bet = serde_json::to_value(BetConfig::default())
            .map_err(|err| WebApiError::Internal(err.to_string()))?;
        if let Some(allowed_bet) = default_bet.as_object() {
            if let Some(unknown) = bet_obj.keys().find(|k| !allowed_bet.contains_key(*k)) {
                return Err(WebApiError::BadRequest(format!(
                    "unknown channel override.bet key: {unknown}"
                )));
            }
        }
        if let Some(filter_val) = bet_obj.get("filter_condition") {
            if let Some(filter_obj) = filter_val.as_object() {
                let default_filter = serde_json::to_value(FilterConditionConfig::default())
                    .map_err(|err| WebApiError::Internal(err.to_string()))?;
                if let Some(allowed_filter) = default_filter.as_object() {
                    if let Some(unknown) =
                        filter_obj.keys().find(|k| !allowed_filter.contains_key(*k))
                    {
                        return Err(WebApiError::BadRequest(format!(
                            "unknown channel override.bet.filter_condition key: {unknown}"
                        )));
                    }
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

fn build_host_meta(
    status_val: &Value,
    now_unix: u64,
    session_store_encrypted: Option<bool>,
) -> Value {
    let hostname = resolve_hostname();
    let memory_rss_bytes = read_memory_rss_bytes();
    let uptime_seconds = status_val
        .get("started_at_unix")
        .and_then(Value::as_u64)
        .map(|started| now_unix.saturating_sub(started));

    let mut host = serde_json::Map::new();
    host.insert(String::from("hostname"), Value::String(hostname));
    host.insert(
        String::from("memory_rss_bytes"),
        memory_rss_bytes.map_or(Value::Null, |bytes| Value::Number(bytes.into())),
    );
    host.insert(
        String::from("uptime_seconds"),
        uptime_seconds.map_or(Value::Null, |secs| Value::Number(secs.into())),
    );
    if let Some(encrypted) = session_store_encrypted {
        host.insert(
            String::from("session_store_encrypted"),
            Value::Bool(encrypted),
        );
        host.insert(
            String::from("session_store"),
            Value::String(String::from(if encrypted {
                "AES-256-GCM"
            } else {
                "Plaintext"
            })),
        );
    }
    Value::Object(host)
}

fn resolve_hostname() -> String {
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

struct ResolvedSlot {
    slot: usize,
    selected: bool,
    login: Option<String>,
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

impl ResolvedSlot {
    fn to_json(&self) -> Value {
        serde_json::json!({
            "slot": self.slot,
            "selected": self.selected,
            "login": self.login,
            "pinned": self.pinned,
            "pinned_channel": self.pinned_channel,
            "game": self.game,
            "progress": self.progress,
            "selection_reason": self.selection_reason,
            "last_accepted_watch_unix": self.last_accepted_watch_unix,
            "last_activity_unix": self.last_activity_unix,
            "consecutive_failures": self.consecutive_failures,
        })
    }
}

fn resolve_slot_streamer<'a>(
    snapshot: Option<&'a RuntimeState>,
    channel_index: Option<usize>,
    channel_key: Option<&str>,
) -> Option<&'a Streamer> {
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

fn resolve_watch_slots(
    status_val: &Value,
    snapshot: Option<&RuntimeState>,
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
        let game = streamer
            .and_then(|s| s.stream.as_ref())
            .map(Stream::game_name)
            .unwrap_or_default();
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
struct DropProgressEntry<'a> {
    campaign_name: &'a str,
    current_minutes: i64,
    required_minutes: i64,
    is_claimed: bool,
}

fn extract_drop_progress(status_val: &Value) -> Vec<DropProgressEntry<'_>> {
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
    stream: Option<&Stream>,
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

    if let Some(target) = stream.and_then(|s| s.drop_watch_target) {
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

fn build_channels(
    streamers: &[Streamer],
    resolved_slots: &[ResolvedSlot],
    points_24h: &BTreeMap<String, i64>,
    drop_progress: &[DropProgressEntry<'_>],
) -> Vec<Value> {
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
            let game = streamer
                .stream
                .as_ref()
                .map(Stream::game_name)
                .unwrap_or_default();
            let pts24h = points_24h
                .get(&streamer.username.to_ascii_lowercase())
                .copied()
                .or_else(|| {
                    (!streamer.channel_id.is_empty())
                        .then(|| points_24h.get(&streamer.channel_id).copied())
                        .flatten()
                })
                .unwrap_or(0);
            let drop_active = streamer.is_online
                && streamer.stream.as_ref().is_some_and(|stream| {
                    stream.has_active_drop_campaign() || stream.drop_watch_target.is_some()
                });
            let drop_pct = if drop_active {
                compute_drop_pct(streamer.stream.as_ref(), &game, drop_progress)
            } else {
                None
            };
            let streak = streamer
                .stream
                .as_ref()
                .is_some_and(|stream| stream.watch_streak_missing);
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
                .unwrap_or(if streamer.discovered {
                    "discovered"
                } else if streamer.is_online {
                    "live"
                } else {
                    "offline"
                });

            serde_json::json!({
                "login": streamer.username,
                "live": streamer.is_online,
                "game": game,
                "pts24h": pts24h,
                "balance": streamer.channel_points,
                "dropActive": drop_active,
                "dropPct": drop_pct,
                "streak": streak,
                "age": age,
                "status": status,
                "reason": reason,
            })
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
