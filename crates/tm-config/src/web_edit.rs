//! Safe redacted configuration viewing, Twitch login/URL parsing, and atomic
//! config updates for the Web UI and API.

use std::collections::HashSet;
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
    let existing = if path.is_file() {
        preview_config(path)?.config
    } else {
        running.clone()
    };

    {
        let root = incoming.as_object_mut().ok_or_else(|| {
            ConfigError::Validation(String::from("config root must be a JSON object"))
        })?;

        preserve_or_clear_secrets(root, &existing, clear_secrets)?;
        normalize_channel_list(root, "streamers")?;
        normalize_channel_list(root, "streamers_exclude")?;
    }

    validate_raw_config_value(&incoming)?;
    let parsed: ConfigFile = serde_json::from_value(incoming)?;
    validate_config(&parsed)?;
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

    if !root.contains_key("discord")
        && !clear_secrets.discord_webhook_api
        && !existing.discord.webhook_api.trim().is_empty()
    {
        root.insert(
            String::from("discord"),
            serde_json::to_value(&existing.discord)?,
        );
    } else {
        apply_nested_secret(
            root,
            "discord",
            "webhook_api",
            &existing.discord.webhook_api,
            clear_secrets.discord_webhook_api,
        );
    }

    if !root.contains_key("webhook")
        && !clear_secrets.webhook_url
        && !existing.webhook.url.trim().is_empty()
    {
        root.insert(
            String::from("webhook"),
            serde_json::to_value(&existing.webhook)?,
        );
    } else {
        apply_nested_secret(
            root,
            "webhook",
            "url",
            &existing.webhook.url,
            clear_secrets.webhook_url,
        );
    }

    if !root.contains_key("web_ui")
        && !clear_secrets.web_ui_password_hash
        && !existing.web_ui.password_hash.trim().is_empty()
    {
        root.insert(
            String::from("web_ui"),
            serde_json::to_value(&existing.web_ui)?,
        );
    } else {
        apply_nested_secret(
            root,
            "web_ui",
            "password_hash",
            &existing.web_ui.password_hash,
            clear_secrets.web_ui_password_hash,
        );
    }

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
