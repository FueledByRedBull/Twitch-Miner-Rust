#![recursion_limit = "256"]
//! Configuration loading, migration, validation, and path resolution.
//!
//! Invalid or future schemas fail before write-back. Migrations preserve user
//! intent, create private backups, and replace configuration atomically; typed
//! setting composition is kept separate from filesystem mutation.

use std::collections::HashMap;
use std::env;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use thiserror::Error;
#[cfg(test)]
use tm_domain::IrcMode;
use tm_domain::{parse_watch_priority, FollowersOrder, MAX_PREDICTION_POINTS};
use tm_net::NetworkPolicy;

mod accounts_fs;
mod reload;
mod settings;
mod web_edit;

use settings::{
    parse_chat_presence_value, parse_condition, parse_delay_mode, parse_outcome_key, parse_strategy,
};

pub use accounts_fs::{
    promote_single_to_multi_account, remove_account_data_dir, scaffold_new_account_config,
    PromoteOutcome,
};

pub use reload::{
    diff_configs, merge_live_settings, restart_required_keys, ReloadClass, SettingChange,
};
pub use settings::{build_base_streamer_settings, build_override_settings, parse_chat_presence};
pub use web_edit::{
    apply_redacted_config_update, parse_twitch_login, redacted_config_view, save_config_file,
    validate_web_proxy_url, validate_web_webhook_url, ConfigSaveOutcome, RedactedConfigView,
    SecretFlags,
};

const SET_PRIVATE_PERMISSIONS_OP: &str = "setting private permissions (0600) on config file";

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("invalid config: {0}")]
    InvalidConfig(#[from] serde_json::Error),
    #[error("config io error: {0}")]
    Io(#[from] io::Error),
    #[error("{}", format_config_io_error(.operation, .path, .source))]
    IoOperation {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("config validation failed: {0}")]
    Validation(String),
}

impl ConfigError {
    /// Attaches the failing operation and path to an underlying I/O error.
    #[must_use]
    pub fn io_operation(operation: &'static str, path: &Path, source: io::Error) -> Self {
        Self::IoOperation {
            operation,
            path: path.to_path_buf(),
            source,
        }
    }

    /// Returns the underlying [`io::Error`] for I/O config failures.
    #[must_use]
    pub fn io_error(&self) -> Option<&io::Error> {
        match self {
            Self::Io(error) | Self::IoOperation { source: error, .. } => Some(error),
            Self::InvalidConfig(_) | Self::Validation(_) => None,
        }
    }
}

fn format_config_io_error(operation: &str, path: &Path, source: &io::Error) -> String {
    if operation == SET_PRIVATE_PERMISSIONS_OP && source.kind() == io::ErrorKind::PermissionDenied {
        return format!(
            "config io error while {operation} {}: {source} (check that the process or container user owns this file, e.g. UID 65532 in the default Docker image or the UID configured in Compose, and that the filesystem supports POSIX permissions)",
            path.display()
        );
    }
    format!(
        "config io error while {operation} {}: {source}",
        path.display()
    )
}

pub const CONFIG_SCHEMA_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq)]
pub struct ConfigPreview {
    pub config: ConfigFile,
    pub migration_required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppPaths {
    pub work_dir: PathBuf,
    pub config_path: PathBuf,
}

impl AppPaths {
    /// Resolves the isolated data directory and configuration file for one
    /// account under `<work_dir>/accounts/<id>/`.
    #[must_use]
    pub fn account(&self, id: &str) -> Self {
        let account_dir = self.work_dir.join("accounts").join(id);
        Self {
            config_path: account_dir.join("config.json"),
            work_dir: account_dir,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveAppPathsInput {
    pub config_flag: Option<PathBuf>,
    pub data_dir_flag: Option<PathBuf>,
    pub env_config: Option<String>,
    pub env_data_dir: Option<String>,
    pub cwd: PathBuf,
    pub executable_path: Option<PathBuf>,
    pub executable_is_temp: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct FilterConditionConfig {
    pub by: Option<String>,
    #[serde(rename = "where")]
    pub condition: Option<String>,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct BetConfig {
    pub strategy: Option<String>,
    pub percentage: Option<u32>,
    pub percentage_gap: Option<u32>,
    pub max_points: Option<u32>,
    pub stealth_mode: Option<bool>,
    pub deduct_stake_on_place: Option<bool>,
    pub delay_mode: Option<String>,
    pub delay: Option<f64>,
    pub minimum_points: Option<u32>,
    pub filter_condition: Option<FilterConditionConfig>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct StreamerSettingsOverride {
    pub make_predictions: Option<bool>,
    pub follow_raid: Option<bool>,
    pub farm_drops: Option<bool>,
    pub claim_drops: Option<bool>,
    pub watch_one_stream_when_drops_active: Option<bool>,
    pub claim_moments: Option<bool>,
    pub watch_streak: Option<bool>,
    pub watch_streak_vod_recovery: Option<bool>,
    pub community_goals: Option<bool>,
    pub chat_presence: Option<String>,
    /// Positive channel-points balance at which the channel stops getting watch
    /// slots for points. Left out of existing files, like every opt-in key.
    #[serde(default)]
    pub points_limit: Option<i64>,
    pub bet: BetConfig,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct PrivacyConfig {
    pub anonymize_logs: bool,
}

/// Which Drop campaigns may be farmed, by their game-account link requirement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DropAccountLink {
    /// Skip campaigns whose game account this Twitch account has not linked.
    #[default]
    Linked,
    /// Farm every campaign, including ones that cannot pay out until linked.
    All,
    /// Skip every campaign that involves a game account.
    None,
}

/// Console and file log layout.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Human-readable lines.
    #[default]
    Text,
    /// One JSON object per line.
    Json,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct DiscordConfig {
    pub webhook_api: String,
    pub events: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DropPreferences {
    #[serde(default)]
    pub campaign_priority: Vec<String>,
    #[serde(default)]
    pub reward_priority: Vec<String>,
    #[serde(default)]
    pub campaign_exclude: Vec<String>,
    #[serde(default)]
    pub reward_exclude: Vec<String>,
}

impl DropPreferences {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.campaign_priority.is_empty()
            && self.reward_priority.is_empty()
            && self.campaign_exclude.is_empty()
            && self.reward_exclude.is_empty()
    }
}

const fn default_integrity_timeout_seconds() -> u64 {
    60
}

const fn default_integrity_min_interval_minutes() -> u64 {
    30
}

/// Opt-in external argv hook invoked only after Twitch refuses a GraphQL
/// request with `failed integrity check`. No shell is ever spawned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrityHelperConfig {
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default = "default_integrity_timeout_seconds")]
    pub timeout_seconds: u64,
    #[serde(default = "default_integrity_min_interval_minutes")]
    pub min_interval_minutes: u64,
}

impl Default for IntegrityHelperConfig {
    fn default() -> Self {
        Self {
            command: Vec::new(),
            timeout_seconds: default_integrity_timeout_seconds(),
            min_interval_minutes: default_integrity_min_interval_minutes(),
        }
    }
}

impl IntegrityHelperConfig {
    #[must_use]
    pub fn is_configured(&self) -> bool {
        !self.command.is_empty()
    }
}

fn default_web_ui_bind() -> String {
    String::from("127.0.0.1:8787")
}

/// Opt-in authenticated HTTP/SSE dashboard configuration. Disabled by default.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebUiConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_web_ui_bind")]
    pub bind: String,
    #[serde(default)]
    pub password_hash: String,
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
}

impl Default for WebUiConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_web_ui_bind(),
            password_hash: String::new(),
            allowed_hosts: Vec::new(),
        }
    }
}

impl fmt::Debug for WebUiConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebUiConfig")
            .field("enabled", &self.enabled)
            .field("bind", &self.bind)
            .field(
                "password_hash",
                &if self.password_hash.trim().is_empty() {
                    "<unset>"
                } else {
                    "<redacted>"
                },
            )
            .field("allowed_hosts", &self.allowed_hosts)
            .finish()
    }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookConfig {
    pub url: String,
    pub events: Vec<String>,
}

impl fmt::Debug for WebhookConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebhookConfig")
            .field("url", &"<redacted>")
            .field("events", &self.events)
            .finish()
    }
}

/// The `proxy` setting as written. It can carry credentials, so `Debug` never
/// shows it; an empty value means no proxy.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProxySetting(String);

impl ProxySetting {
    /// Wraps a raw proxy setting string without validating it yet.
    #[must_use]
    pub fn from_setting(setting: impl Into<String>) -> Self {
        Self(setting.into())
    }

    /// Returns the raw proxy setting string.
    #[must_use]
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    /// The network policy this setting selects.
    pub fn network_policy(&self) -> Result<NetworkPolicy, ConfigError> {
        NetworkPolicy::from_setting(&self.0).map_err(|error| {
            ConfigError::Validation(format!("config.proxy is not usable: {error}"))
        })
    }
}

impl fmt::Debug for ProxySetting {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(if self.0.trim().is_empty() {
            "ProxySetting(unset)"
        } else {
            "ProxySetting(<redacted>)"
        })
    }
}

impl fmt::Debug for DiscordConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DiscordConfig")
            .field("webhook_api", &"<redacted>")
            .field("events", &self.events)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// This is the stable, flat on-disk schema. Grouping flags would change the public config shape.
#[allow(clippy::struct_excessive_bools)]
/// Validated public configuration schema.
///
/// Obtain this through [`load_or_create_config`] or [`preview_config`] so schema
/// checks and migrations run before use.
pub struct ConfigFile {
    #[serde(default = "current_schema_version")]
    pub config_schema_version: u64,
    pub username: String,
    pub debug: bool,
    pub debug_deep: bool,
    pub show_seconds: bool,
    pub claim_drops_startup: bool,
    pub farm_drops: bool,
    pub claim_drops: bool,
    pub watch_one_stream_when_drops_active: bool,
    pub claim_moments: bool,
    #[serde(default)]
    pub watch_streak_vod_recovery: bool,
    #[serde(rename = "betting(make_predictions)")]
    pub betting_make_predictions: bool,
    pub follow_raid: bool,
    pub community_goals: bool,
    pub emojis: bool,
    pub save_logs: bool,
    pub show_username_in_console: bool,
    pub show_claimed_bonus_msg: bool,
    pub show_game: bool,
    pub chat_presence: String,
    pub disable_at_in_nickname: bool,
    pub streamers: Vec<String>,
    pub streamers_exclude: Vec<String>,
    pub game_priority: Vec<String>,
    pub game_exclude: Vec<String>,
    pub watch_priority: Vec<String>,
    #[serde(default)]
    pub followers_order: FollowersOrder,
    #[serde(default)]
    pub drop_account_link: DropAccountLink,
    #[serde(default)]
    pub drop_discovery_games: Vec<String>,
    #[serde(default)]
    pub drop_preferences: DropPreferences,
    #[serde(default)]
    pub streak_discovery_games: Vec<String>,
    #[serde(default)]
    pub track_rewards: bool,
    /// Opt-in active watch-slot steering for watch-minute global badge/quest campaigns.
    #[serde(default)]
    pub steer_rewards: bool,
    #[serde(default)]
    pub integrity_helper: IntegrityHelperConfig,
    #[serde(default)]
    pub accounts: Vec<String>,
    #[serde(default)]
    pub web_ui: WebUiConfig,
    #[serde(default)]
    pub log_format: LogFormat,
    /// Also send the device-login URL and code through the notifiers.
    #[serde(default)]
    pub notify_device_login: bool,
    pub bet: BetConfig,
    pub timezone: Option<String>,
    pub privacy: PrivacyConfig,
    pub discord: DiscordConfig,
    #[serde(default)]
    pub webhook: WebhookConfig,
    /// Proxy that carries every connection, as `socks5h://` or `http://` with an
    /// optional `user:password@` and a port. Empty means no proxy. Left out of
    /// existing files, like every opt-in key.
    #[serde(default)]
    pub proxy: ProxySetting,
    pub streamer_overrides: HashMap<String, StreamerSettingsOverride>,
}

const fn current_schema_version() -> u64 {
    CONFIG_SCHEMA_VERSION
}

impl Default for ConfigFile {
    // The built-in JSON value is compiled with this schema and covered by an exact round-trip
    // test; failure is an internal release defect, never a response to user-provided input.
    #[allow(clippy::expect_used)]
    fn default() -> Self {
        serde_json::from_value(default_config_value()).expect("default config must deserialize")
    }
}

#[must_use]
pub fn default_config_value() -> Value {
    json!({
        "config_schema_version": CONFIG_SCHEMA_VERSION,
        "username": "your-twitch-username",
        "debug": false,
        "debug_deep": false,
        "show_seconds": false,
        "claim_drops_startup": true,
        "farm_drops": true,
        "claim_drops": true,
        "watch_one_stream_when_drops_active": true,
        "claim_moments": true,
        "watch_streak_vod_recovery": false,
        "betting(make_predictions)": false,
        "follow_raid": false,
        "community_goals": false,
        "emojis": true,
        "save_logs": false,
        "show_username_in_console": false,
        "show_claimed_bonus_msg": true,
        "show_game": true,
        "chat_presence": "ONLINE",
        "disable_at_in_nickname": false,
        "streamers": [],
        "streamers_exclude": [],
        "game_priority": [],
        "game_exclude": [],
        "watch_priority": ["STREAK", "DROPS", "ORDER"],
        "followers_order": "DESC",
        "drop_account_link": "linked",
        "drop_discovery_games": [],
        "drop_preferences": {
            "campaign_priority": [],
            "reward_priority": [],
            "campaign_exclude": [],
            "reward_exclude": []
        },
        "streak_discovery_games": [],
        "track_rewards": false,
        "steer_rewards": false,
        "integrity_helper": {
            "command": [],
            "timeout_seconds": 60,
            "min_interval_minutes": 30
        },
        "accounts": [],
        "web_ui": {
            "enabled": false,
            "bind": "127.0.0.1:8787",
            "password_hash": "",
            "allowed_hosts": []
        },
        "log_format": "text",
        "notify_device_login": false,
        "proxy": "",
        "timezone": Value::Null,
        "privacy": {
            "anonymize_logs": true
        },
        "webhook": {
            "url": "",
            "events": []
        },
        "discord": {
            "webhook_api": "",
            "events": []
        },
        "streamer_overrides": {},
        "bet": {
            "strategy": Value::Null,
            "percentage": Value::Null,
            "percentage_gap": Value::Null,
            "max_points": Value::Null,
            "stealth_mode": Value::Null,
            "deduct_stake_on_place": true,
            "delay_mode": Value::Null,
            "delay": Value::Null,
            "minimum_points": Value::Null,
            "filter_condition": {
                "by": Value::Null,
                "where": Value::Null,
                "value": Value::Null
            }
        }
    })
}

pub fn load_or_create_config(path: &Path) -> Result<ConfigFile, ConfigError> {
    Ok(load_config(path, true)?.config)
}

pub fn preview_config(path: &Path) -> Result<ConfigPreview, ConfigError> {
    load_config(path, false)
}

fn load_config(path: &Path, write_back: bool) -> Result<ConfigPreview, ConfigError> {
    let mut changed = false;
    let existed = path.is_file();
    let mut value = match fs::read(path) {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            changed = true;
            Value::Object(Map::new())
        }
        Err(error) => {
            return Err(ConfigError::io_operation(
                "reading config file",
                path,
                error,
            ))
        }
    };

    if !value.is_object() {
        return Err(ConfigError::InvalidConfig(serde_json::Error::io(
            io::Error::new(
                io::ErrorKind::InvalidData,
                "config root must be a JSON object",
            ),
        )));
    }

    migrate_removed_options(&mut value, &mut changed)?;
    migrate_drop_farming_options(&mut value, &mut changed);
    validate_raw_config_value(&value)?;

    let mut top_level_defaults = default_config_value();
    if existed {
        if let Some(defaults) = top_level_defaults.as_object_mut() {
            for key in OPT_IN_TOP_LEVEL_KEYS {
                defaults.remove(*key);
            }
        }
    }
    changed |= fill_missing_top_level(&mut value, &top_level_defaults);
    let privacy_defaults = privacy_defaults();
    let discord_defaults = discord_defaults();
    let bet_defaults = bet_defaults();
    let filter_condition_defaults = filter_condition_defaults();

    changed |= ensure_object_section(&mut value, "privacy");
    changed |= ensure_nested_defaults(&mut value, "privacy", &privacy_defaults);
    changed |= ensure_object_section(&mut value, "discord");
    changed |= ensure_nested_defaults(&mut value, "discord", &discord_defaults);
    changed |= ensure_object_section(&mut value, "bet");
    changed |= ensure_nested_defaults(&mut value, "bet", &bet_defaults);
    changed |= ensure_object_section(&mut value, "streamer_overrides");

    let bet_value = value
        .as_object_mut()
        .and_then(|root| root.get_mut("bet"))
        .ok_or_else(|| ConfigError::Validation(String::from("config.bet must be a JSON object")))?;
    changed |= ensure_object_key(
        bet_value,
        "filter_condition",
        filter_condition_defaults.clone(),
    );
    changed |= ensure_nested_defaults(bet_value, "filter_condition", &filter_condition_defaults);
    changed |=
        ensure_streamer_override_defaults(&mut value, &bet_defaults, &filter_condition_defaults);

    if write_back && existed {
        set_private_config_permissions(path)
            .map_err(|error| ConfigError::io_operation(SET_PRIVATE_PERMISSIONS_OP, path, error))?;
    }
    if changed && write_back {
        write_config_with_backup(path, &serde_json::to_vec_pretty(&value)?)?;
    }

    Ok(ConfigPreview {
        config: serde_json::from_value(value)?,
        migration_required: changed,
    })
}

fn validate_notification_urls(config: &ConfigFile) -> Result<(), ConfigError> {
    let discord = config.discord.webhook_api.trim();
    if !discord.is_empty()
        && ![
            "discord.com",
            "ptb.discord.com",
            "canary.discord.com",
            "discordapp.com",
        ]
        .iter()
        .any(|host| discord.starts_with(&format!("https://{host}/api/webhooks/")))
    {
        return Err(ConfigError::Validation(String::from(
            "config.discord.webhook_api must be a Discord webhook URL (https://discord.com/api/webhooks/...)",
        )));
    }
    let webhook = config.webhook.url.trim();
    let host = webhook
        .strip_prefix("https://")
        .or_else(|| webhook.strip_prefix("http://"));
    if !webhook.is_empty() && host.is_none_or(|host| host.is_empty() || host.starts_with('/')) {
        return Err(ConfigError::Validation(String::from(
            "config.webhook.url must be an http:// or https:// URL",
        )));
    }
    Ok(())
}

/// Returns `true` when `username` is blank or the built-in placeholder.
#[must_use]
pub fn is_placeholder_username(username: &str) -> bool {
    let trimmed = username.trim();
    trimmed.is_empty() || trimmed.eq_ignore_ascii_case("your-twitch-username")
}

pub fn validate_config(config: &ConfigFile) -> Result<(), ConfigError> {
    validate_notification_urls(config)?;
    config.proxy.network_policy()?;
    if config.accounts.is_empty() {
        if is_placeholder_username(&config.username) && !config.web_ui.enabled {
            return Err(ConfigError::Validation(String::from(
                "config.username must be set to a Twitch username",
            )));
        }
    } else {
        if !is_placeholder_username(&config.username) {
            return Err(ConfigError::Validation(String::from(
                "config.username must be left as the placeholder when config.accounts is set; put per-account usernames in accounts/<id>/config.json",
            )));
        }
        validate_accounts_list(&config.accounts)?;
    }
    validate_drop_preferences(&config.drop_preferences)?;
    validate_integrity_helper(&config.integrity_helper)?;
    validate_web_ui(&config.web_ui)?;
    validate_required_enum(
        "config.chat_presence",
        &config.chat_presence,
        parse_chat_presence_value,
    )?;
    for (index, priority) in config.watch_priority.iter().enumerate() {
        validate_required_enum(
            &format!("config.watch_priority[{index}]"),
            priority,
            parse_watch_priority,
        )?;
    }
    validate_bet_config("config.bet", &config.bet)?;
    for (login, override_settings) in &config.streamer_overrides {
        if let Some(chat_presence) = override_settings.chat_presence.as_deref() {
            validate_optional_enum(
                &format!("config.streamer_overrides.{login}.chat_presence"),
                Some(chat_presence),
                parse_chat_presence_value,
            )?;
        }
        if override_settings
            .points_limit
            .is_some_and(|limit| limit <= 0)
        {
            return Err(ConfigError::Validation(format!(
                "config.streamer_overrides.{login}.points_limit must be a positive whole number"
            )));
        }
        validate_bet_config(
            &format!("config.streamer_overrides.{login}.bet"),
            &override_settings.bet,
        )?;
    }
    Ok(())
}

/// Validates an individual multi-account identifier (`^[a-z0-9_]{1,25}$`).
#[must_use]
pub fn is_valid_account_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 25
        && id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn validate_accounts_list(accounts: &[String]) -> Result<(), ConfigError> {
    if accounts.len() > 8 {
        return Err(ConfigError::Validation(String::from(
            "config.accounts supports at most 8 accounts",
        )));
    }
    let mut seen = std::collections::HashSet::new();
    for (index, id) in accounts.iter().enumerate() {
        if !is_valid_account_id(id) {
            return Err(ConfigError::Validation(format!(
                "config.accounts[{index}] must be 1-25 lowercase ASCII letters, digits, or underscores"
            )));
        }
        if !seen.insert(id.as_str()) {
            return Err(ConfigError::Validation(format!(
                "config.accounts contains duplicate account id {id:?}"
            )));
        }
    }
    Ok(())
}

fn validate_drop_preferences(prefs: &DropPreferences) -> Result<(), ConfigError> {
    for (field, list) in [
        ("campaign_priority", &prefs.campaign_priority),
        ("reward_priority", &prefs.reward_priority),
        ("campaign_exclude", &prefs.campaign_exclude),
        ("reward_exclude", &prefs.reward_exclude),
    ] {
        if list.len() > 64 {
            return Err(ConfigError::Validation(format!(
                "config.drop_preferences.{field} must contain at most 64 entries"
            )));
        }
        for (index, item) in list.iter().enumerate() {
            let trimmed = item.trim();
            if trimmed.is_empty() || trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
                return Err(ConfigError::Validation(format!(
                    "config.drop_preferences.{field}[{index}] must be 1-128 non-control characters"
                )));
            }
        }
    }
    Ok(())
}

fn validate_integrity_helper(helper: &IntegrityHelperConfig) -> Result<(), ConfigError> {
    if !(5..=300).contains(&helper.timeout_seconds) {
        return Err(ConfigError::Validation(String::from(
            "config.integrity_helper.timeout_seconds must be between 5 and 300",
        )));
    }
    if !(10..=1440).contains(&helper.min_interval_minutes) {
        return Err(ConfigError::Validation(String::from(
            "config.integrity_helper.min_interval_minutes must be between 10 and 1440",
        )));
    }
    if helper.command.is_empty() {
        return Ok(());
    }
    if helper.command.len() > 16 {
        return Err(ConfigError::Validation(String::from(
            "config.integrity_helper.command must contain at most 16 arguments",
        )));
    }
    if !Path::new(&helper.command[0]).is_absolute() {
        return Err(ConfigError::Validation(String::from(
            "config.integrity_helper.command[0] must be an absolute path",
        )));
    }
    for (index, arg) in helper.command.iter().enumerate() {
        if arg.is_empty() || arg.len() > 512 || arg.bytes().any(|byte| byte == 0) {
            return Err(ConfigError::Validation(format!(
                "config.integrity_helper.command[{index}] must be 1-512 non-null bytes"
            )));
        }
    }
    Ok(())
}

fn validate_web_ui(web_ui: &WebUiConfig) -> Result<(), ConfigError> {
    if web_ui.bind.trim().parse::<std::net::SocketAddr>().is_err() {
        return Err(ConfigError::Validation(String::from(
            "config.web_ui.bind must be a valid host:port socket address (e.g. 127.0.0.1:8787)",
        )));
    }
    if web_ui.allowed_hosts.len() > 32 {
        return Err(ConfigError::Validation(String::from(
            "config.web_ui.allowed_hosts must contain at most 32 entries",
        )));
    }
    for (index, host) in web_ui.allowed_hosts.iter().enumerate() {
        let trimmed = host.trim();
        if trimmed.is_empty() || trimmed.len() > 255 || trimmed.chars().any(char::is_control) {
            return Err(ConfigError::Validation(format!(
                "config.web_ui.allowed_hosts[{index}] must be a non-empty host[:port] without control characters"
            )));
        }
    }
    if web_ui.enabled && web_ui.password_hash.trim().is_empty() {
        return Err(ConfigError::Validation(String::from(
            "config.web_ui.password_hash is required when config.web_ui.enabled is true (generate one with --hash-web-password)",
        )));
    }
    Ok(())
}

fn validate_bet_config(path: &str, bet: &BetConfig) -> Result<(), ConfigError> {
    validate_optional_enum(
        &format!("{path}.strategy"),
        bet.strategy.as_deref(),
        parse_strategy,
    )?;
    validate_optional_enum(
        &format!("{path}.delay_mode"),
        bet.delay_mode.as_deref(),
        parse_delay_mode,
    )?;
    if let Some(filter_condition) = bet.filter_condition.as_ref() {
        validate_optional_enum(
            &format!("{path}.filter_condition.by"),
            filter_condition.by.as_deref(),
            parse_outcome_key,
        )?;
        validate_optional_enum(
            &format!("{path}.filter_condition.where"),
            filter_condition.condition.as_deref(),
            parse_condition,
        )?;
    }
    if bet.percentage.is_some_and(|value| value > 100) {
        return Err(ConfigError::Validation(format!(
            "{path}.percentage must be between 0 and 100"
        )));
    }
    if bet.percentage_gap.is_some_and(|value| value > 100) {
        return Err(ConfigError::Validation(format!(
            "{path}.percentage_gap must be between 0 and 100"
        )));
    }
    if bet
        .max_points
        .is_some_and(|value| value > MAX_PREDICTION_POINTS)
    {
        return Err(ConfigError::Validation(format!(
            "{path}.max_points must be at most {MAX_PREDICTION_POINTS}"
        )));
    }
    if let Some(delay) = bet.delay {
        if !delay.is_finite() || delay < 0.0 {
            return Err(ConfigError::Validation(format!(
                "{path}.delay must be a finite, non-negative number"
            )));
        }
        if bet
            .delay_mode
            .as_deref()
            .is_some_and(|mode| mode.trim().eq_ignore_ascii_case("PERCENTAGE"))
            && delay > 1.0
        {
            return Err(ConfigError::Validation(format!(
                "{path}.delay must be between 0 and 1 for PERCENTAGE delay_mode"
            )));
        }
    }
    if bet
        .filter_condition
        .as_ref()
        .and_then(|condition| condition.value)
        .is_some_and(|value| !value.is_finite())
    {
        return Err(ConfigError::Validation(format!(
            "{path}.filter_condition.value must be a finite number"
        )));
    }
    Ok(())
}

fn validate_enum_values(value: &Value) -> Result<(), ConfigError> {
    let Some(root) = value.as_object() else {
        return Ok(());
    };

    validate_value_enum(
        root,
        "chat_presence",
        "config.chat_presence",
        parse_chat_presence_value,
        false,
    )?;
    if let Some(log_format) = root.get("log_format") {
        if !matches!(log_format.as_str(), Some("text" | "json")) {
            return Err(ConfigError::Validation(format!(
                "config.log_format must be \"text\" or \"json\", not {log_format}"
            )));
        }
    }
    if let Some(watch_priority) = root.get("watch_priority") {
        let Some(values) = watch_priority.as_array() else {
            return Err(unsupported_enum_value(
                "config.watch_priority",
                watch_priority,
            ));
        };
        for (index, value) in values.iter().enumerate() {
            let path = format!("config.watch_priority[{index}]");
            validate_enum_value(&path, value, parse_watch_priority, false)?;
        }
    }
    if let Some(bet) = root.get("bet").and_then(Value::as_object) {
        validate_bet_values(bet, "config.bet")?;
    }
    if let Some(overrides) = root.get("streamer_overrides").and_then(Value::as_object) {
        for (login, override_value) in overrides {
            let Some(override_object) = override_value.as_object() else {
                continue;
            };
            let override_path = format!("config.streamer_overrides.{login}");
            validate_value_enum(
                override_object,
                "chat_presence",
                &format!("{override_path}.chat_presence"),
                parse_chat_presence_value,
                true,
            )?;
            if let Some(bet) = override_object.get("bet").and_then(Value::as_object) {
                validate_bet_values(bet, &format!("{override_path}.bet"))?;
            }
        }
    }
    Ok(())
}

fn validate_points_limits(value: &Value) -> Result<(), ConfigError> {
    let Some(overrides) = value.get("streamer_overrides").and_then(Value::as_object) else {
        return Ok(());
    };
    for (login, override_value) in overrides {
        let Some(limit) = override_value.get("points_limit") else {
            continue;
        };
        if !limit.is_null() && limit.as_i64().is_none_or(|limit| limit <= 0) {
            return Err(ConfigError::Validation(format!(
                "config.streamer_overrides.{login}.points_limit must be a positive whole number, not {limit}"
            )));
        }
    }
    Ok(())
}

fn validate_bet_values(bet: &Map<String, Value>, path: &str) -> Result<(), ConfigError> {
    if let Some(value) = bet.get("max_points") {
        if let Some(max_points) = value.as_u64() {
            if max_points > u64::from(MAX_PREDICTION_POINTS) {
                return Err(ConfigError::Validation(format!(
                    "{path}.max_points must be at most {MAX_PREDICTION_POINTS}"
                )));
            }
        }
    }
    validate_value_enum(
        bet,
        "strategy",
        &format!("{path}.strategy"),
        parse_strategy,
        true,
    )?;
    validate_value_enum(
        bet,
        "delay_mode",
        &format!("{path}.delay_mode"),
        parse_delay_mode,
        true,
    )?;
    if let Some(filter) = bet.get("filter_condition").and_then(Value::as_object) {
        validate_value_enum(
            filter,
            "by",
            &format!("{path}.filter_condition.by"),
            parse_outcome_key,
            true,
        )?;
        validate_value_enum(
            filter,
            "where",
            &format!("{path}.filter_condition.where"),
            parse_condition,
            true,
        )?;
    }
    Ok(())
}

fn validate_value_enum<T>(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    parser: impl Fn(&str) -> Option<T>,
    allow_null: bool,
) -> Result<(), ConfigError> {
    let Some(value) = object.get(key) else {
        return Ok(());
    };
    validate_enum_value(path, value, parser, allow_null)
}

fn validate_enum_value<T>(
    path: &str,
    value: &Value,
    parser: impl Fn(&str) -> Option<T>,
    allow_null: bool,
) -> Result<(), ConfigError> {
    if allow_null && value.is_null() {
        return Ok(());
    }
    let Some(raw) = value.as_str() else {
        return Err(unsupported_enum_value(path, value));
    };
    if parser(raw).is_none() {
        return Err(unsupported_enum_value(path, value));
    }
    Ok(())
}

fn validate_required_enum<T>(
    path: &str,
    value: &str,
    parser: impl Fn(&str) -> Option<T>,
) -> Result<(), ConfigError> {
    validate_optional_enum(path, Some(value), parser)
}

fn validate_optional_enum<T>(
    path: &str,
    value: Option<&str>,
    parser: impl Fn(&str) -> Option<T>,
) -> Result<(), ConfigError> {
    let Some(value) = value else {
        return Ok(());
    };
    if parser(value).is_none() {
        return Err(unsupported_enum_value(
            path,
            &Value::String(value.to_owned()),
        ));
    }
    Ok(())
}

fn unsupported_enum_value(path: &str, value: &Value) -> ConfigError {
    ConfigError::Validation(format!("{path} has unsupported value {value}"))
}

fn migrate_removed_options(value: &mut Value, changed: &mut bool) -> Result<(), ConfigError> {
    let root = value
        .as_object_mut()
        .ok_or_else(|| ConfigError::Validation(String::from("config root must be an object")))?;
    if let Some(auto_update) = root.get("auto_update") {
        match auto_update.as_bool() {
            Some(true) => {
                return Err(ConfigError::Validation(String::from(
                    "config.auto_update is no longer supported; remove it before starting",
                )));
            }
            Some(false) => {}
            None => {
                return Err(ConfigError::Validation(String::from(
                    "config.auto_update must be a boolean when present",
                )));
            }
        }
        root.remove("auto_update");
        *changed = true;
    }
    if let Some(warm_start_cache) = root.get("watch_streak_warm_start_cache") {
        if !warm_start_cache.is_boolean() {
            return Err(ConfigError::Validation(String::from(
                "config.watch_streak_warm_start_cache must be a boolean when present",
            )));
        }
        root.remove("watch_streak_warm_start_cache");
        *changed = true;
    }
    migrate_removed_runtime_options(root, changed)?;
    if let Some(watch_streams) = root.get("watch_streams") {
        match watch_streams.as_bool() {
            Some(true) => {}
            Some(false) => {
                return Err(ConfigError::Validation(String::from(
                    "config.watch_streams=false is no longer supported; stop the miner instead of starting it with watching disabled",
                )));
            }
            None => {
                return Err(ConfigError::Validation(String::from(
                    "config.watch_streams must be a boolean when present",
                )));
            }
        }
        root.remove("watch_streams");
        *changed = true;
    }
    if let Some(legacy_betting) = root.get("betting") {
        let legacy_betting = legacy_betting.as_object().ok_or_else(|| {
            ConfigError::Validation(String::from(
                "config.betting must be an object with a boolean make_predictions field",
            ))
        })?;
        if let Some(unknown) = legacy_betting
            .keys()
            .find(|key| key.as_str() != "make_predictions")
        {
            return Err(ConfigError::Validation(format!(
                "config.betting.{unknown} is not a recognized legacy configuration key"
            )));
        }
        let make_predictions = legacy_betting
            .get("make_predictions")
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                ConfigError::Validation(String::from(
                    "config.betting.make_predictions must be a boolean",
                ))
            })?;
        if let Some(current) = root.get("betting(make_predictions)") {
            let current = current.as_bool().ok_or_else(|| {
                ConfigError::Validation(String::from(
                    "config.betting(make_predictions) must be a boolean",
                ))
            })?;
            if current != make_predictions {
                return Err(ConfigError::Validation(String::from(
                    "config.betting.make_predictions conflicts with config.betting(make_predictions)",
                )));
            }
        } else {
            root.insert(
                String::from("betting(make_predictions)"),
                Value::Bool(make_predictions),
            );
        }
        root.remove("betting");
        *changed = true;
    }
    Ok(())
}

fn migrate_removed_runtime_options(
    root: &mut Map<String, Value>,
    changed: &mut bool,
) -> Result<(), ConfigError> {
    if let Some(password) = root.get("password") {
        match password.as_str() {
            Some("") => {}
            Some(_) => {
                return Err(ConfigError::Validation(String::from(
                    "config.password is no longer used; remove it from config.json",
                )));
            }
            None => {
                return Err(ConfigError::Validation(String::from(
                    "config.password must be an empty string when present",
                )));
            }
        }
        root.remove("password");
        *changed = true;
    }
    if let Some(disable_tls) = root.get("disable_ssl_cert_verification") {
        match disable_tls.as_bool() {
            Some(false) => {}
            Some(true) => {
                return Err(ConfigError::Validation(String::from(
                    "config.disable_ssl_cert_verification is no longer supported; remove it or set it to false",
                )));
            }
            None => {
                return Err(ConfigError::Validation(String::from(
                    "config.disable_ssl_cert_verification must be a boolean when present",
                )));
            }
        }
        root.remove("disable_ssl_cert_verification");
        *changed = true;
    }
    if let Some(watch_queue_logging) = root.get("watch_queue_logging") {
        if !watch_queue_logging.is_boolean() {
            return Err(ConfigError::Validation(String::from(
                "config.watch_queue_logging must be a boolean when present",
            )));
        }
        root.remove("watch_queue_logging");
        *changed = true;
    }
    if let Some(smart_logging) = root.get("smart_logging") {
        if !smart_logging.is_boolean() {
            return Err(ConfigError::Validation(String::from(
                "config.smart_logging must be a boolean when present",
            )));
        }
        root.remove("smart_logging");
        *changed = true;
    }
    Ok(())
}

fn migrate_drop_farming_options(value: &mut Value, changed: &mut bool) {
    let Some(root) = value.as_object_mut() else {
        return;
    };
    if !root.contains_key("farm_drops") {
        let legacy_value = root
            .get("claim_drops")
            .and_then(Value::as_bool)
            .map_or(Value::Bool(true), Value::Bool);
        root.insert(String::from("farm_drops"), legacy_value);
        *changed = true;
    }
    let Some(overrides) = root
        .get_mut("streamer_overrides")
        .and_then(Value::as_object_mut)
    else {
        return;
    };
    for override_value in overrides.values_mut().filter_map(Value::as_object_mut) {
        if override_value.contains_key("farm_drops") {
            continue;
        }
        let legacy_value = override_value
            .get("claim_drops")
            .cloned()
            .unwrap_or(Value::Null);
        override_value.insert(String::from("farm_drops"), legacy_value);
        *changed = true;
    }
}

fn validate_schema_version(value: &Value) -> Result<(), ConfigError> {
    let Some(version) = value.get("config_schema_version") else {
        return Ok(());
    };
    let Some(version) = version.as_u64() else {
        return Err(ConfigError::Validation(String::from(
            "config.config_schema_version must be a positive integer",
        )));
    };
    if version > CONFIG_SCHEMA_VERSION {
        return Err(ConfigError::Validation(format!(
            "config schema version {version} is newer than supported version {CONFIG_SCHEMA_VERSION}"
        )));
    }
    Ok(())
}

const TOP_LEVEL_CONFIG_KEYS: &[&str] = &[
    "config_schema_version",
    "username",
    "debug",
    "debug_deep",
    "show_seconds",
    "claim_drops_startup",
    "farm_drops",
    "claim_drops",
    "watch_one_stream_when_drops_active",
    "claim_moments",
    "watch_streak_vod_recovery",
    "betting(make_predictions)",
    "follow_raid",
    "community_goals",
    "emojis",
    "save_logs",
    "show_username_in_console",
    "show_claimed_bonus_msg",
    "show_game",
    "chat_presence",
    "disable_at_in_nickname",
    "streamers",
    "streamers_exclude",
    "game_priority",
    "game_exclude",
    "watch_priority",
    "followers_order",
    "drop_account_link",
    "drop_discovery_games",
    "drop_preferences",
    "streak_discovery_games",
    "track_rewards",
    "steer_rewards",
    "integrity_helper",
    "accounts",
    "web_ui",
    "log_format",
    "notify_device_login",
    "proxy",
    "bet",
    "timezone",
    "privacy",
    "discord",
    "webhook",
    "streamer_overrides",
];

const BET_CONFIG_KEYS: &[&str] = &[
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

const FILTER_CONDITION_KEYS: &[&str] = &["by", "where", "value"];
const PRIVACY_CONFIG_KEYS: &[&str] = &["anonymize_logs"];
const DISCORD_CONFIG_KEYS: &[&str] = &["webhook_api", "events"];
// Older releases reject keys they do not know, so writing these defaults into an
// existing file would stop a rollback from starting. They apply when absent.
const OPT_IN_TOP_LEVEL_KEYS: &[&str] = &[
    "drop_account_link",
    "drop_discovery_games",
    "drop_preferences",
    "streak_discovery_games",
    "track_rewards",
    "steer_rewards",
    "integrity_helper",
    "accounts",
    "web_ui",
    "log_format",
    "notify_device_login",
    "proxy",
    "webhook",
];
const DROP_PREFERENCES_KEYS: &[&str] = &[
    "campaign_priority",
    "reward_priority",
    "campaign_exclude",
    "reward_exclude",
];
const INTEGRITY_HELPER_KEYS: &[&str] = &["command", "timeout_seconds", "min_interval_minutes"];
const WEB_UI_KEYS: &[&str] = &["enabled", "bind", "password_hash", "allowed_hosts"];
const WEBHOOK_CONFIG_KEYS: &[&str] = &["url", "events"];
const STREAMER_OVERRIDE_KEYS: &[&str] = &[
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

fn validate_known_keys(value: &Value) -> Result<(), ConfigError> {
    let Some(root) = value.as_object() else {
        return Ok(());
    };

    validate_keys(root, "config", TOP_LEVEL_CONFIG_KEYS)?;
    validate_nested_keys(
        root,
        "drop_preferences",
        "config.drop_preferences",
        DROP_PREFERENCES_KEYS,
    )?;
    validate_nested_keys(
        root,
        "integrity_helper",
        "config.integrity_helper",
        INTEGRITY_HELPER_KEYS,
    )?;
    validate_nested_keys(root, "web_ui", "config.web_ui", WEB_UI_KEYS)?;
    validate_nested_keys(root, "privacy", "config.privacy", PRIVACY_CONFIG_KEYS)?;
    validate_nested_keys(root, "discord", "config.discord", DISCORD_CONFIG_KEYS)?;
    validate_nested_keys(root, "webhook", "config.webhook", WEBHOOK_CONFIG_KEYS)?;
    validate_nested_keys(root, "bet", "config.bet", BET_CONFIG_KEYS)?;

    if let Some(bet) = root.get("bet").and_then(Value::as_object) {
        validate_nested_keys(
            bet,
            "filter_condition",
            "config.bet.filter_condition",
            FILTER_CONDITION_KEYS,
        )?;
    }

    let Some(overrides) = root.get("streamer_overrides").and_then(Value::as_object) else {
        return Ok(());
    };

    for (login, override_value) in overrides {
        let Some(override_object) = override_value.as_object() else {
            continue;
        };
        let override_path = format!("config.streamer_overrides.{login}");
        validate_keys(override_object, &override_path, STREAMER_OVERRIDE_KEYS)?;
        let Some(bet) = override_object.get("bet").and_then(Value::as_object) else {
            continue;
        };
        let bet_path = format!("{override_path}.bet");
        validate_keys(bet, &bet_path, BET_CONFIG_KEYS)?;
        let filter_path = format!("{bet_path}.filter_condition");
        validate_nested_keys(bet, "filter_condition", &filter_path, FILTER_CONDITION_KEYS)?;
    }

    Ok(())
}

fn validate_nested_keys(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    allowed_keys: &[&str],
) -> Result<(), ConfigError> {
    let Some(nested) = object.get(key).and_then(Value::as_object) else {
        return Ok(());
    };
    validate_keys(nested, path, allowed_keys)
}

fn validate_keys(
    object: &Map<String, Value>,
    path: &str,
    allowed_keys: &[&str],
) -> Result<(), ConfigError> {
    if let Some(unknown) = object
        .keys()
        .find(|key| !allowed_keys.contains(&key.as_str()))
    {
        return Err(ConfigError::Validation(format!(
            "{path}.{unknown} is not a recognized configuration key"
        )));
    }
    Ok(())
}

pub(crate) fn validate_raw_config_value(value: &Value) -> Result<(), ConfigError> {
    validate_schema_version(value)?;
    validate_object_section(value, "privacy")?;
    validate_object_section(value, "discord")?;
    validate_object_section(value, "bet")?;
    validate_object_section(value, "streamer_overrides")?;
    validate_nested_object(value, "bet", "filter_condition")?;
    validate_streamer_override_shapes(value)?;
    validate_known_keys(value)?;
    validate_enum_values(value)?;
    validate_points_limits(value)?;
    Ok(())
}

pub(crate) fn write_config_with_backup(path: &Path, payload: &[u8]) -> Result<(), ConfigError> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).map_err(|error| {
            ConfigError::io_operation("creating config directory", parent, error)
        })?;
    }
    if path.is_file() {
        let backup = config_backup_path(path);
        let existing = fs::read(path).map_err(|error| {
            ConfigError::io_operation("reading config file for backup", path, error)
        })?;
        tm_fs::write_private_atomic(&backup, &existing, tm_fs::Durability::File)
            .map_err(|error| ConfigError::io_operation("writing config backup", &backup, error))?;
    }
    atomic_write(path, payload)
        .map_err(|error| ConfigError::io_operation("writing config file", path, error))
}

fn config_backup_path(path: &Path) -> PathBuf {
    path.with_extension("json.bak")
}

fn atomic_write(path: &Path, payload: &[u8]) -> io::Result<()> {
    tm_fs::write_private_atomic(path, payload, tm_fs::Durability::File)
}

fn set_private_config_permissions(path: &Path) -> io::Result<()> {
    tm_fs::set_private_permissions(path)
}

pub fn resolve_app_paths(input: &ResolveAppPathsInput) -> io::Result<AppPaths> {
    if let Some(data_dir_flag) = input.data_dir_flag.as_ref() {
        let work_dir = absolutize(data_dir_flag, &input.cwd);
        let config_path = input.config_flag.as_ref().map_or_else(
            || work_dir.join("config.json"),
            |path| absolutize(path, &input.cwd),
        );
        return Ok(AppPaths {
            work_dir,
            config_path,
        });
    }

    if let Some(config_flag) = input.config_flag.as_ref() {
        let config_path = absolutize(config_flag, &input.cwd);
        return Ok(AppPaths {
            work_dir: config_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
            config_path,
        });
    }

    if let Some(data_dir) = input
        .env_data_dir
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let work_dir = absolutize(Path::new(data_dir), &input.cwd);
        return Ok(AppPaths {
            config_path: work_dir.join("config.json"),
            work_dir,
        });
    }

    if let Some(config_path) = input
        .env_config
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let config_path = absolutize(Path::new(config_path), &input.cwd);
        return Ok(AppPaths {
            work_dir: config_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
            config_path,
        });
    }

    let cwd_config = input.cwd.join("config.json");
    if cwd_config.is_file() {
        return Ok(AppPaths {
            work_dir: input.cwd.clone(),
            config_path: cwd_config,
        });
    }

    if let Some(executable_path) = input.executable_path.as_ref() {
        if !input.executable_is_temp {
            let work_dir = executable_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf();
            return Ok(AppPaths {
                config_path: work_dir.join("config.json"),
                work_dir,
            });
        }
    }

    Ok(AppPaths {
        work_dir: input.cwd.clone(),
        config_path: input.cwd.join("config.json"),
    })
}

pub fn resolve_app_paths_from_env(
    config_flag: Option<PathBuf>,
    data_dir_flag: Option<PathBuf>,
) -> io::Result<AppPaths> {
    let cwd = env::current_dir()?;
    let executable_path = env::current_exe().ok();
    let executable_is_temp = executable_path
        .as_ref()
        .is_some_and(|path| is_go_run_executable(path));
    resolve_app_paths(&ResolveAppPathsInput {
        config_flag,
        data_dir_flag,
        env_config: env::var("TCPM_CONFIG").ok(),
        env_data_dir: env::var("TCPM_DATA_DIR").ok(),
        cwd,
        executable_path,
        executable_is_temp,
    })
}

#[must_use]
pub fn default_user_config_dir() -> Option<PathBuf> {
    dirs::config_dir().map(|base| base.join("TwitchChannelPointsMiner"))
}

fn fill_missing_top_level(value: &mut Value, defaults: &Value) -> bool {
    let Some(root) = value.as_object_mut() else {
        return false;
    };
    let Some(default_root) = defaults.as_object() else {
        return false;
    };
    let mut changed = false;
    for (key, default_value) in default_root {
        if !root.contains_key(key) {
            root.insert(key.clone(), default_value.clone());
            changed = true;
        }
    }
    changed
}

fn validate_object_section(value: &Value, key: &str) -> Result<(), ConfigError> {
    let Some(root) = value.as_object() else {
        return Ok(());
    };
    if root.get(key).is_some_and(|section| !section.is_object()) {
        return Err(ConfigError::Validation(format!(
            "config.{key} must be a JSON object"
        )));
    }
    Ok(())
}

fn validate_nested_object(value: &Value, parent: &str, key: &str) -> Result<(), ConfigError> {
    let Some(root) = value.as_object() else {
        return Ok(());
    };
    let Some(parent_value) = root.get(parent).and_then(Value::as_object) else {
        return Ok(());
    };
    if parent_value
        .get(key)
        .is_some_and(|nested_value| !nested_value.is_object() && !nested_value.is_null())
    {
        return Err(ConfigError::Validation(format!(
            "config.{parent}.{key} must be a JSON object"
        )));
    }
    Ok(())
}

fn validate_streamer_override_shapes(value: &Value) -> Result<(), ConfigError> {
    let Some(root) = value.as_object() else {
        return Ok(());
    };
    let Some(overrides) = root.get("streamer_overrides").and_then(Value::as_object) else {
        return Ok(());
    };
    for (login, override_value) in overrides {
        if !override_value.is_object() {
            return Err(ConfigError::Validation(format!(
                "config.streamer_overrides.{login} must be a JSON object"
            )));
        }
        let Some(override_object) = override_value.as_object() else {
            continue;
        };
        if override_object
            .get("bet")
            .is_some_and(|bet_value| !bet_value.is_object())
        {
            return Err(ConfigError::Validation(format!(
                "config.streamer_overrides.{login}.bet must be a JSON object"
            )));
        }
        if let Some(bet) = override_object.get("bet").and_then(Value::as_object) {
            if bet
                .get("filter_condition")
                .is_some_and(|filter| !filter.is_object() && !filter.is_null())
            {
                return Err(ConfigError::Validation(format!(
                    "config.streamer_overrides.{login}.bet.filter_condition must be a JSON object"
                )));
            }
        }
    }
    Ok(())
}

fn ensure_object_section(value: &mut Value, key: &str) -> bool {
    let Some(root) = value.as_object_mut() else {
        return false;
    };
    if let Some(Value::Object(_)) = root.get(key) {
        false
    } else {
        root.insert(key.to_string(), Value::Object(Map::new()));
        true
    }
}

fn ensure_object_key(value: &mut Value, key: &str, default_value: Value) -> bool {
    let Some(root) = value.as_object_mut() else {
        return false;
    };
    if let Some(Value::Object(_)) = root.get(key) {
        false
    } else {
        root.insert(key.to_string(), default_value);
        true
    }
}

fn ensure_nested_defaults(value: &mut Value, key: &str, defaults: &Value) -> bool {
    let Some(root) = value.as_object_mut() else {
        return false;
    };
    let Some(target) = root.get_mut(key).and_then(Value::as_object_mut) else {
        return false;
    };
    let Some(default_object) = defaults.as_object() else {
        return false;
    };
    let mut changed = false;
    for (nested_key, nested_value) in default_object {
        if !target.contains_key(nested_key) {
            target.insert(nested_key.clone(), nested_value.clone());
            changed = true;
        }
    }
    changed
}

fn ensure_streamer_override_defaults(
    value: &mut Value,
    bet_defaults: &Value,
    filter_condition_defaults: &Value,
) -> bool {
    let Some(root) = value.as_object_mut() else {
        return false;
    };
    let Some(overrides) = root
        .get_mut("streamer_overrides")
        .and_then(Value::as_object_mut)
    else {
        return false;
    };

    let mut changed = false;
    for override_value in overrides.values_mut() {
        if !override_value.is_object() {
            *override_value = Value::Object(Map::new());
            changed = true;
        }

        changed |= ensure_streamer_override_fields(override_value, bet_defaults);
        let Some(override_object) = override_value.as_object_mut() else {
            continue;
        };
        let Some(bet_value) = override_object.get_mut("bet") else {
            continue;
        };
        changed |= ensure_object_key(
            bet_value,
            "filter_condition",
            filter_condition_defaults.clone(),
        );
        changed |= ensure_nested_defaults(bet_value, "filter_condition", filter_condition_defaults);
    }

    changed
}

fn ensure_streamer_override_fields(value: &mut Value, bet_defaults: &Value) -> bool {
    let Some(override_object) = value.as_object_mut() else {
        return false;
    };

    let mut changed = false;
    for key in [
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
    ] {
        if !override_object.contains_key(key) {
            override_object.insert(key.to_string(), Value::Null);
            changed = true;
        }
    }

    if !matches!(override_object.get("bet"), Some(Value::Object(_))) {
        override_object.insert("bet".to_string(), bet_defaults.clone());
        changed = true;
    } else if let Some(bet_value) = override_object.get_mut("bet") {
        changed |= fill_missing_top_level(bet_value, bet_defaults);
    }

    changed
}

fn privacy_defaults() -> Value {
    json!({ "anonymize_logs": true })
}

fn discord_defaults() -> Value {
    json!({ "webhook_api": "", "events": [] })
}

fn bet_defaults() -> Value {
    json!({
        "strategy": Value::Null,
        "percentage": Value::Null,
        "percentage_gap": Value::Null,
        "max_points": Value::Null,
        "stealth_mode": Value::Null,
        "deduct_stake_on_place": true,
        "delay_mode": Value::Null,
        "delay": Value::Null,
        "minimum_points": Value::Null,
        "filter_condition": filter_condition_defaults()
    })
}

fn filter_condition_defaults() -> Value {
    json!({
        "by": Value::Null,
        "where": Value::Null,
        "value": Value::Null
    })
}

fn absolutize(path: &Path, cwd: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    }
}

fn is_go_run_executable(path: &Path) -> bool {
    let lower = path.to_string_lossy().to_lowercase();
    let temp_dir = env::temp_dir().to_string_lossy().to_lowercase();
    lower.contains("go-build") || lower.starts_with(&temp_dir)
}

#[cfg(test)]
#[path = "../tests/unit/lib_tests.rs"]
mod tests;
