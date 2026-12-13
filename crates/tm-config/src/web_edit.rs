//! Safe redacted configuration viewing, Twitch login/URL parsing, and atomic
//! config updates for the Web UI and API.

use std::collections::HashSet;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    diff_configs, preview_config, restart_required_keys, validate_config,
    validate_raw_config_value, write_config_with_backup, ConfigError, ConfigFile, ProxySetting,
    ReloadClass,
};

const ALLOWED_TWITCH_HOSTS: &[&str] = &["twitch.tv", "www.twitch.tv", "m.twitch.tv"];

const RESERVED_TWITCH_ROUTES: &[&str] = &[
    "directory",
    "downloads",
    "jobs",
    "p",
    "popout",
    "moderator",
    "u",
    "settings",
    "subscriptions",
    "inventory",
    "drops",
    "wallet",
    "search",
    "videos",
    "clips",
    "schedule",
    "about",
    "login",
    "signup",
    "turbo",
    "prime",
    "bits",
];

const RESERVED_WINDOWS_DEVICES: &[&str] = &[
    "con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7", "com8",
    "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9",
];

const INTERNAL_HOST_SUFFIXES: &[&str] = &[
    ".localhost",
    ".local",
    ".internal",
    ".localdomain",
    ".home.arpa",
    ".arpa",
    ".lan",
    ".ts.net",
];

/// Indicates which write-only secret fields are currently populated.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct SecretFlags {
    pub proxy: bool,
    pub discord_webhook_api: bool,
    pub webhook_url: bool,
    pub web_ui_password_hash: bool,
}

/// Redacted view of [`ConfigFile`] safe to send to dashboard clients.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RedactedConfigView {
    pub config: Value,
    pub secrets_set: SecretFlags,
    pub restart_keys: Vec<String>,
}

/// Result of saving an updated configuration file via [`apply_redacted_config_update`].
#[derive(Debug, Clone, PartialEq)]
pub struct ConfigSaveOutcome {
    pub config: ConfigFile,
    pub redacted: RedactedConfigView,
    pub live_keys: Vec<String>,
    pub restart_keys: Vec<String>,
}

/// Parses and normalizes a Twitch channel login from a bare username, `@handle`,
/// or `twitch.tv` channel URL.
pub fn parse_twitch_login(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Twitch login must not be empty");
    }

    let candidate = if let Some(segment) = extract_twitch_url_segment(trimmed)? {
        segment
    } else {
        trimmed.strip_prefix('@').unwrap_or(trimmed)
    };

    let normalized = candidate.to_ascii_lowercase();
    if normalized.is_empty()
        || normalized.len() > 25
        || !normalized
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err("Twitch login must be 1-25 ASCII letters, digits, or underscores");
    }

    if RESERVED_WINDOWS_DEVICES.contains(&normalized.as_str()) {
        return Err("Twitch login cannot be a reserved Windows device name");
    }

    Ok(normalized)
}

fn extract_twitch_url_segment(trimmed: &str) -> Result<Option<&str>, &'static str> {
    let path_and_query = if let Some(after_scheme) = strip_prefix_ascii_ci(trimmed, "https://")
        .or_else(|| strip_prefix_ascii_ci(trimmed, "http://"))
    {
        let authority_end = after_scheme
            .find(['/', '?', '#'])
            .unwrap_or(after_scheme.len());
        let host = &after_scheme[..authority_end];
        if !ALLOWED_TWITCH_HOSTS
            .iter()
            .any(|allowed| host.eq_ignore_ascii_case(allowed))
        {
            return Err("Twitch URL must use twitch.tv, www.twitch.tv, or m.twitch.tv");
        }
        &after_scheme[authority_end..]
    } else if let Some(after_host) = strip_prefix_ascii_ci(trimmed, "twitch.tv/")
        .or_else(|| strip_prefix_ascii_ci(trimmed, "www.twitch.tv/"))
        .or_else(|| strip_prefix_ascii_ci(trimmed, "m.twitch.tv/"))
    {
        after_host
    } else {
        return Ok(None);
    };

    let path_end = path_and_query
        .find(['?', '#'])
        .unwrap_or(path_and_query.len());
    let path = &path_and_query[..path_end];
    let segment = path
        .split('/')
        .find(|part| !part.is_empty())
        .ok_or("Twitch URL does not include a channel name")?;

    if RESERVED_TWITCH_ROUTES
        .iter()
        .any(|reserved| segment.eq_ignore_ascii_case(reserved))
    {
        return Err("Twitch URL points to a reserved route instead of a channel");
    }

    Ok(Some(segment))
}

fn strip_prefix_ascii_ci<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    let head = input.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &input[prefix.len()..])
}

/// Builds a redacted JSON view of `config` with all write-only secrets replaced
/// by empty strings and their presence recorded in [`SecretFlags`].
pub fn redacted_config_view(config: &ConfigFile) -> Result<RedactedConfigView, ConfigError> {
    let secrets_set = SecretFlags {
        proxy: !config.proxy.as_str().trim().is_empty(),
        discord_webhook_api: !config.discord.webhook_api.trim().is_empty(),
        webhook_url: !config.webhook.url.trim().is_empty(),
        web_ui_password_hash: !config.web_ui.password_hash.trim().is_empty(),
    };

    let mut redacted = config.clone();
    redacted.proxy = ProxySetting::default();
    redacted.discord.webhook_api.clear();
    redacted.webhook.url.clear();
    redacted.web_ui.password_hash.clear();

    Ok(RedactedConfigView {
        config: serde_json::to_value(&redacted)?,
        secrets_set,
        restart_keys: restart_required_keys(),
    })
}

/// Validates and atomically writes `config` to `path` with a private backup.
pub fn save_config_file(
    path: &Path,
    config: &ConfigFile,
    extra_validate: impl FnOnce(&ConfigFile) -> Result<(), ConfigError>,
) -> Result<(), ConfigError> {
    validate_config(config)?;
    extra_validate(config)?;
    let payload = serde_json::to_vec_pretty(config)?;
    write_config_with_backup(path, &payload)?;
    Ok(())
}

/// Validates that a Web UI-supplied webhook URL uses `http://` or `https://`
/// and targets a public host or IP address. Empty or whitespace-only inputs
/// are allowed.
pub fn validate_web_webhook_url(raw: &str) -> Result<(), ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(ConfigError::Validation(String::from(
            "config.webhook.url must not contain whitespace or control characters",
        )));
    }
    let after_scheme = strip_prefix_ascii_ci(trimmed, "https://")
        .or_else(|| strip_prefix_ascii_ci(trimmed, "http://"))
        .ok_or_else(|| {
            ConfigError::Validation(String::from(
                "config.webhook.url must be an http:// or https:// URL",
            ))
        })?;
    let host_port = extract_authority_host_port(after_scheme);
    validate_public_host_port(host_port, "config.webhook.url")
}

/// Validates that a Web UI-supplied proxy URL satisfies
/// [`ProxySetting::network_policy`] and targets a public host or IP address.
/// Empty or whitespace-only inputs are allowed.
pub fn validate_web_proxy_url(raw: &str) -> Result<(), ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    ProxySetting::from_setting(trimmed).network_policy()?;
    let (_, after_scheme) = trimmed.split_once("://").ok_or_else(|| {
        ConfigError::Validation(String::from("config.proxy must include a URL scheme"))
    })?;
    let host_port = extract_authority_host_port(after_scheme);
    validate_public_host_port(host_port, "config.proxy")
}

fn extract_authority_host_port(after_scheme: &str) -> &str {
    let authority_end = after_scheme
        .find(['/', '?', '#', '\\'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    authority
        .rsplit_once('@')
        .map_or(authority, |(_, host_port)| host_port)
}

fn validate_public_host_port(host_port: &str, field: &str) -> Result<(), ConfigError> {
    if host_port.is_empty() {
        return Err(ConfigError::Validation(format!(
            "{field} must include a host"
        )));
    }
    if let Some(after_open) = host_port.strip_prefix('[') {
        let (addr_str, after_close) = after_open.split_once(']').ok_or_else(|| {
            ConfigError::Validation(format!("{field} has a malformed bracketed IPv6 host"))
        })?;
        if !after_close.is_empty() {
            let Some(port) = after_close.strip_prefix(':') else {
                return Err(ConfigError::Validation(format!(
                    "{field} has unexpected characters after IPv6 host"
                )));
            };
            validate_port(port, field)?;
        }
        let ip = addr_str
            .parse::<Ipv6Addr>()
            .map_err(|_| ConfigError::Validation(format!("{field} has an invalid IPv6 host")))?;
        if is_non_public_ipv6(ip) {
            return Err(ConfigError::Validation(format!(
                "{field} cannot target a private, loopback, or non-public IPv6 address"
            )));
        }
        return Ok(());
    }

    if host_port.contains('[') || host_port.contains(']') {
        return Err(ConfigError::Validation(format!(
            "{field} has a malformed host"
        )));
    }

    let host = if let Some((host, port)) = host_port.split_once(':') {
        validate_port(port, field)?;
        host
    } else {
        host_port
    };
    validate_public_host_or_ipv4(host, field)
}

fn validate_port(port: &str, field: &str) -> Result<(), ConfigError> {
    if port.is_empty()
        || !port.bytes().all(|byte| byte.is_ascii_digit())
        || matches!(port.parse::<u16>(), Ok(0) | Err(_))
    {
        return Err(ConfigError::Validation(format!(
            "{field} has an invalid port"
        )));
    }
    Ok(())
}

fn validate_public_host_or_ipv4(host: &str, field: &str) -> Result<(), ConfigError> {
    if host.is_empty()
        || host.chars().any(|ch| ch.is_whitespace() || ch.is_control())
        || host.contains('%')
    {
        return Err(ConfigError::Validation(format!(
            "{field} must target a valid public host"
        )));
    }

    if let Ok(ipv4) = host.parse::<Ipv4Addr>() {
        if is_non_public_ipv4(ipv4) {
            return Err(ConfigError::Validation(format!(
                "{field} cannot target a private, loopback, or non-public IPv4 address"
            )));
        }
        return Ok(());
    }

    let normalized = host.strip_suffix('.').unwrap_or(host);
    if normalized.is_empty() || normalized.split('.').any(str::is_empty) {
        return Err(ConfigError::Validation(format!(
            "{field} must target a valid public host"
        )));
    }

    if normalized.split('.').all(is_numeric_ipv4_label) {
        return Err(ConfigError::Validation(format!(
            "{field} cannot use non-canonical numeric, octal, or hex IPv4 host forms"
        )));
    }

    let lower = normalized.to_ascii_lowercase();
    if !lower.contains('.')
        || INTERNAL_HOST_SUFFIXES
            .iter()
            .any(|suffix| lower.ends_with(suffix))
    {
        return Err(ConfigError::Validation(format!(
            "{field} cannot target an internal or single-label hostname"
        )));
    }

    Ok(())
}

fn is_numeric_ipv4_label(label: &str) -> bool {
    if let Some(hex) = label
        .strip_prefix("0x")
        .or_else(|| label.strip_prefix("0X"))
    {
        !hex.is_empty() && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
    } else {
        !label.is_empty() && label.bytes().all(|byte| byte.is_ascii_digit())
    }
}

fn is_non_public_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    a == 0
        || a == 10
        || (a == 100 && (64..=127).contains(&b))
        || a == 127
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 192 && b == 168)
        || (a == 198 && (18..=19).contains(&b))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224
}

fn is_non_public_ipv6(ip: Ipv6Addr) -> bool {
    if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
        return true;
    }
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_non_public_ipv4(v4);
    }
    let segments = ip.segments();
    if segments[0..6] == [0; 6] {
        let [a, b] = segments[6].to_be_bytes();
        let [c, d] = segments[7].to_be_bytes();
        return is_non_public_ipv4(Ipv4Addr::new(a, b, c, d));
    }
    (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] & 0xffc0) == 0xfec0
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
}

/// Applies a redacted config edit payload, preserving untouched write-only
/// secrets unless explicitly cleared, normalizing channel lists, validating,
/// computing live vs. restart diffs against `running`, and writing atomically.
pub fn apply_redacted_config_update(
    path: &Path,
    running: &ConfigFile,
    mut incoming: Value,
    clear_secrets: &SecretFlags,
    extra_validate: impl FnOnce(&ConfigFile) -> Result<(), ConfigError>,
) -> Result<ConfigSaveOutcome, ConfigError> {
    if clear_secrets.web_ui_password_hash {
        return Err(ConfigError::Validation(String::from(
            "web_ui.password_hash cannot be cleared from the Web UI",
        )));
    }

    let existing = if path.is_file() {
        preview_config(path)?.config
    } else {
        running.clone()
    };

    {
        let root = incoming.as_object_mut().ok_or_else(|| {
            ConfigError::Validation(String::from("config root must be a JSON object"))
        })?;

        restore_or_reject_web_ui_password_hash(root, &existing)?;
        populate_frozen_fields_if_absent(root, &existing)?;
        preserve_or_clear_secrets(root, &existing, clear_secrets)?;
        normalize_channel_list(root, "streamers")?;
        normalize_channel_list(root, "streamers_exclude")?;
    }

    validate_raw_config_value(&incoming)?;
    let parsed: ConfigFile = serde_json::from_value(incoming)?;
    verify_frozen_fields_unchanged(&parsed, &existing)?;
    validate_config(&parsed)?;
    if parsed.webhook.url != existing.webhook.url && !parsed.webhook.url.trim().is_empty() {
        validate_web_webhook_url(&parsed.webhook.url)?;
    }
    if parsed.proxy != existing.proxy && !parsed.proxy.as_str().trim().is_empty() {
        validate_web_proxy_url(parsed.proxy.as_str())?;
    }
    extra_validate(&parsed)?;

    let changes = diff_configs(running, &parsed)?;
    let mut live_keys = Vec::new();
    let mut restart_keys = Vec::new();
    for change in changes {
        match change.class {
            ReloadClass::Live => live_keys.push(change.name),
            ReloadClass::NeedsRestart => restart_keys.push(change.name),
        }
    }

    let redacted = redacted_config_view(&parsed)?;
    let payload = serde_json::to_vec_pretty(&parsed)?;
    write_config_with_backup(path, &payload)?;

    Ok(ConfigSaveOutcome {
        config: parsed,
        redacted,
        live_keys,
        restart_keys,
    })
}

fn restore_or_reject_web_ui_password_hash(
    root: &mut Map<String, Value>,
    existing: &ConfigFile,
) -> Result<(), ConfigError> {
    let Some(web_ui_obj) = root.get_mut("web_ui").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    if is_missing_or_blank(web_ui_obj.get("password_hash")) {
        web_ui_obj.insert(
            String::from("password_hash"),
            Value::String(existing.web_ui.password_hash.clone()),
        );
        return Ok(());
    }
    Err(ConfigError::Validation(String::from(
        "web_ui cannot be modified from the Web UI; edit config.json on the host",
    )))
}

fn populate_frozen_fields_if_absent(
    root: &mut Map<String, Value>,
    existing: &ConfigFile,
) -> Result<(), ConfigError> {
    insert_if_missing_or_null(root, "integrity_helper", &existing.integrity_helper)?;
    insert_if_missing_or_null(root, "web_ui", &existing.web_ui)?;
    insert_if_missing_or_null(root, "accounts", &existing.accounts)?;
    insert_if_missing_or_null(root, "username", &existing.username)?;
    Ok(())
}

fn insert_if_missing_or_null<T: Serialize>(
    root: &mut Map<String, Value>,
    key: &str,
    existing_value: &T,
) -> Result<(), ConfigError> {
    if matches!(root.get(key), None | Some(Value::Null)) {
        root.insert(key.to_string(), serde_json::to_value(existing_value)?);
    }
    Ok(())
}

fn verify_frozen_fields_unchanged(
    parsed: &ConfigFile,
    existing: &ConfigFile,
) -> Result<(), ConfigError> {
    if parsed.integrity_helper != existing.integrity_helper {
        return Err(ConfigError::Validation(String::from(
            "integrity_helper cannot be modified from the Web UI; edit config.json on the host",
        )));
    }
    if parsed.web_ui != existing.web_ui {
        return Err(ConfigError::Validation(String::from(
            "web_ui cannot be modified from the Web UI; edit config.json on the host",
        )));
    }
    if parsed.accounts != existing.accounts {
        return Err(ConfigError::Validation(String::from(
            "accounts cannot be modified via PUT /api/config; use the Accounts API or edit config.json on the host",
        )));
    }
    if parsed.username != existing.username {
        return Err(ConfigError::Validation(String::from(
            "username cannot be modified via PUT /api/config; use the Accounts API or edit config.json on the host",
        )));
    }
    Ok(())
}

fn preserve_or_clear_secrets(
    root: &mut Map<String, Value>,
    existing: &ConfigFile,
    clear_secrets: &SecretFlags,
) -> Result<(), ConfigError> {
    if clear_secrets.proxy {
        root.insert(String::from("proxy"), Value::String(String::new()));
    } else if is_missing_or_blank(root.get("proxy")) {
        root.insert(
            String::from("proxy"),
            Value::String(existing.proxy.as_str().to_string()),
        );
    }

    preserve_or_clear_nested_section(
        root,
        "discord",
        "webhook_api",
        &existing.discord,
        &existing.discord.webhook_api,
        clear_secrets.discord_webhook_api,
    )?;
    preserve_or_clear_nested_section(
        root,
        "webhook",
        "url",
        &existing.webhook,
        &existing.webhook.url,
        clear_secrets.webhook_url,
    )?;

    Ok(())
}

fn preserve_or_clear_nested_section<T: Serialize>(
    root: &mut Map<String, Value>,
    section: &str,
    field: &str,
    existing_section: &T,
    existing_value: &str,
    clear: bool,
) -> Result<(), ConfigError> {
    if !root.contains_key(section) {
        if clear || !existing_value.trim().is_empty() {
            root.insert(section.to_string(), serde_json::to_value(existing_section)?);
        } else {
            return Ok(());
        }
    }
    apply_nested_secret(root, section, field, existing_value, clear);
    Ok(())
}

fn apply_nested_secret(
    root: &mut Map<String, Value>,
    section: &str,
    field: &str,
    existing_value: &str,
    clear: bool,
) {
    let Some(section_obj) = root.get_mut(section).and_then(Value::as_object_mut) else {
        return;
    };
    if clear {
        section_obj.insert(field.to_string(), Value::String(String::new()));
    } else if is_missing_or_blank(section_obj.get(field)) {
        section_obj.insert(field.to_string(), Value::String(existing_value.to_string()));
    }
}

fn is_missing_or_blank(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::String(raw)) => raw.trim().is_empty(),
        Some(_) => false,
    }
}

fn normalize_channel_list(root: &mut Map<String, Value>, key: &str) -> Result<(), ConfigError> {
    let Some(entries) = root.get_mut(key).and_then(Value::as_array_mut) else {
        return Ok(());
    };
    let mut seen = HashSet::with_capacity(entries.len());
    let mut normalized = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        let Some(raw) = entry.as_str() else {
            normalized.push(entry.clone());
            continue;
        };
        let login = parse_twitch_login(raw).map_err(|reason| {
            ConfigError::Validation(format!(
                "config.{key}[{index}] ({raw:?}) is not a valid Twitch channel: {reason}"
            ))
        })?;
        if seen.insert(login.clone()) {
            normalized.push(Value::String(login));
        }
    }
    *entries = normalized;
    Ok(())
}
