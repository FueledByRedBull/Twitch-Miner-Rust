//! Account directory lifecycle, single-to-multi-account promotion, and
//! new-account configuration scaffolding.

use std::fs;
use std::io;
use std::path::Path;

use crate::{
    is_placeholder_username, is_valid_account_id, parse_twitch_login, preview_config,
    save_config_file, validate_config, AppPaths, ConfigError, ConfigFile, ProxySetting,
    WebUiConfig,
};

const STATE_DIRS: &[&str] = &["cookies", "earnings"];
const STATE_FILES: &[&str] = &[
    "session.key",
    "streak-cache.json",
    "startup-identity.json",
    "prediction-placements.json",
    "runtime-status.json",
];

/// Outcome of promoting a single-account root workspace into an isolated
/// multi-account layout under `<work_dir>/accounts/<primary_id>/`.
#[derive(Debug, Clone, PartialEq)]
pub struct PromoteOutcome {
    pub primary_id: String,
    pub root_config: ConfigFile,
    pub account_config: ConfigFile,
}

/// Promotes an existing single-account workspace at `root_paths` into
/// multi-account mode with the existing account stored under
/// `<work_dir>/accounts/<primary_id>/`.
///
/// Copies state files and directories into the isolated account directory
/// first, writes and validates both configs atomically, and only removes the
/// legacy root state copies after `root_paths.config_path` is durably saved.
/// Never removes `config.json.bak`.
pub fn promote_single_to_multi_account<F>(
    root_paths: &AppPaths,
    primary_id: &str,
    validate: F,
) -> Result<PromoteOutcome, ConfigError>
where
    F: Fn(&ConfigFile) -> Result<(), ConfigError>,
{
    validate_account_id(primary_id)?;
    reject_if_symlink(&root_paths.work_dir)?;
    reject_if_symlink(&root_paths.config_path)?;

    let root_cfg = preview_config(&root_paths.config_path)?.config;
    if !root_cfg.accounts.is_empty() {
        return Err(ConfigError::Validation(String::from(
            "config is already in multi-account mode",
        )));
    }
    if is_placeholder_username(&root_cfg.username) {
        return Err(ConfigError::Validation(String::from(
            "cannot promote config without a configured Twitch username",
        )));
    }

    let accounts_dir = root_paths.work_dir.join("accounts");
    let account_paths = root_paths.account(primary_id);
    reject_if_symlink(&accounts_dir)?;
    reject_if_symlink(&account_paths.work_dir)?;
    ensure_absent(&account_paths.config_path)?;

    for dir in STATE_DIRS {
        reject_tree_symlinks(&root_paths.work_dir.join(dir))?;
    }
    for file in STATE_FILES {
        reject_if_symlink(&root_paths.work_dir.join(file))?;
    }

    tm_fs::create_private_dir(&accounts_dir)?;
    tm_fs::create_private_dir(&account_paths.work_dir)?;

    for dir in STATE_DIRS {
        copy_dir_private(
            &root_paths.work_dir.join(dir),
            &account_paths.work_dir.join(dir),
        )?;
    }
    for file in STATE_FILES {
        copy_file_private(
            &root_paths.work_dir.join(file),
            &account_paths.work_dir.join(file),
        )?;
    }

    let mut account_config = root_cfg.clone();
    account_config.accounts.clear();
    account_config.web_ui = WebUiConfig::default();
    save_config_file(&account_paths.config_path, &account_config, &validate)?;

    let root_config = build_promoted_root_config(&root_cfg, primary_id);
    save_config_file(&root_paths.config_path, &root_config, &validate)?;

    for dir in STATE_DIRS {
        let _ = fs::remove_dir_all(root_paths.work_dir.join(dir));
    }
    for file in STATE_FILES {
        let _ = fs::remove_file(root_paths.work_dir.join(file));
    }

    Ok(PromoteOutcome {
        primary_id: primary_id.to_string(),
        root_config,
        account_config,
    })
}

/// Builds a validated per-account [`ConfigFile`] for `username`, optionally
/// copying mining preferences from `template` and validating an optional
/// per-account `proxy`.
pub fn scaffold_new_account_config(
    template: Option<&ConfigFile>,
    username: &str,
    proxy: Option<&str>,
) -> Result<ConfigFile, ConfigError> {
    let normalized_username = parse_twitch_login(username)
        .map_err(|reason| ConfigError::Validation(format!("invalid Twitch username: {reason}")))?;

    let mut cfg = ConfigFile {
        username: normalized_username,
        accounts: Vec::new(),
        web_ui: WebUiConfig::default(),
        ..ConfigFile::default()
    };

    if let Some(src) = template {
        cfg.streamers.clone_from(&src.streamers);
        cfg.streamers_exclude.clone_from(&src.streamers_exclude);
        cfg.streamer_overrides.clone_from(&src.streamer_overrides);
        cfg.watch_priority.clone_from(&src.watch_priority);
        cfg.drop_preferences.clone_from(&src.drop_preferences);
        cfg.game_priority.clone_from(&src.game_priority);
        cfg.game_exclude.clone_from(&src.game_exclude);
        cfg.drop_discovery_games
            .clone_from(&src.drop_discovery_games);
        cfg.streak_discovery_games
            .clone_from(&src.streak_discovery_games);
        cfg.claim_drops_startup = src.claim_drops_startup;
        cfg.drop_account_link = src.drop_account_link;
        cfg.followers_order = src.followers_order;
        cfg.chat_presence.clone_from(&src.chat_presence);
        cfg.bet.clone_from(&src.bet);
        cfg.betting_make_predictions = src.betting_make_predictions;
        cfg.follow_raid = src.follow_raid;
        cfg.farm_drops = src.farm_drops;
        cfg.claim_drops = src.claim_drops;
        cfg.watch_one_stream_when_drops_active = src.watch_one_stream_when_drops_active;
        cfg.claim_moments = src.claim_moments;
        cfg.watch_streak_vod_recovery = src.watch_streak_vod_recovery;
        cfg.community_goals = src.community_goals;
        cfg.notify_device_login = src.notify_device_login;
        cfg.timezone.clone_from(&src.timezone);
        cfg.privacy.clone_from(&src.privacy);
        cfg.log_format = src.log_format;
    }

    if let Some(raw) = proxy.map(str::trim).filter(|raw| !raw.is_empty()) {
        cfg.proxy = ProxySetting::from_setting(raw);
        cfg.proxy.network_policy()?;
    }

    validate_config(&cfg)?;
    Ok(cfg)
}

/// Removes `<work_dir>/accounts/<account_id>/` after validating `account_id`,
/// refusing symlinks, and confirming the canonical parent matches
/// `<work_dir>/accounts`.
pub fn remove_account_data_dir(root_paths: &AppPaths, account_id: &str) -> Result<(), ConfigError> {
    validate_account_id(account_id)?;
    let accounts_root = root_paths.work_dir.join("accounts");
    let target_dir = accounts_root.join(account_id);

    reject_if_symlink(&accounts_root)?;
    let meta = match fs::symlink_metadata(&target_dir) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(ConfigError::Validation(format!(
            "refusing symlink path: {}",
            target_dir.display()
        )));
    }
    if !meta.is_dir() {
        return Err(ConfigError::Validation(format!(
            "account path is not a directory: {}",
            target_dir.display()
        )));
    }

    let canonical_accounts = fs::canonicalize(&accounts_root)?;
    let canonical_target = fs::canonicalize(&target_dir)?;
    let Some(canonical_parent) = canonical_target.parent() else {
        return Err(ConfigError::Validation(String::from(
            "account directory has no parent",
        )));
    };
    if canonical_parent != canonical_accounts {
        return Err(ConfigError::Validation(format!(
            "refusing to remove account directory outside {}: {}",
            canonical_accounts.display(),
            canonical_target.display()
        )));
    }

    fs::remove_dir_all(&target_dir)?;
    Ok(())
}

fn validate_account_id(account_id: &str) -> Result<(), ConfigError> {
    if !is_valid_account_id(account_id) {
        return Err(ConfigError::Validation(format!(
            "account id {account_id:?} must be 1-25 lowercase ASCII letters, digits, or underscores"
        )));
    }
    Ok(())
}

fn build_promoted_root_config(src: &ConfigFile, primary_id: &str) -> ConfigFile {
    ConfigFile {
        config_schema_version: src.config_schema_version,
        username: String::new(),
        accounts: vec![primary_id.to_string()],
        web_ui: src.web_ui.clone(),
        privacy: src.privacy.clone(),
        log_format: src.log_format,
        timezone: src.timezone.clone(),
        debug: src.debug,
        debug_deep: src.debug_deep,
        save_logs: src.save_logs,
        emojis: src.emojis,
        show_seconds: src.show_seconds,
        show_username_in_console: src.show_username_in_console,
        disable_at_in_nickname: src.disable_at_in_nickname,
        ..ConfigFile::default()
    }
}

fn ensure_absent(path: &Path) -> Result<(), ConfigError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(ConfigError::Validation(format!(
            "account config already exists at {}",
            path.display()
        ))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn reject_if_symlink(path: &Path) -> Result<(), ConfigError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(ConfigError::Validation(format!(
            "refusing symlink path: {}",
            path.display()
        ))),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn reject_tree_symlinks(path: &Path) -> Result<(), ConfigError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(ConfigError::Validation(format!(
            "refusing symlink path: {}",
            path.display()
        )));
    }
    if !meta.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        reject_tree_symlinks(&entry.path())?;
    }
    Ok(())
}

fn copy_dir_private(src: &Path, dst: &Path) -> Result<(), ConfigError> {
    let meta = match fs::symlink_metadata(src) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(ConfigError::Validation(format!(
            "refusing symlink path: {}",
            src.display()
        )));
    }
    if !meta.is_dir() {
        return Err(ConfigError::Validation(format!(
            "expected directory at {}",
            src.display()
        )));
    }
    reject_if_symlink(dst)?;
    tm_fs::create_private_dir(dst)?;

    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let entry_path = entry.path();
        let entry_meta = fs::symlink_metadata(&entry_path)?;
        if entry_meta.file_type().is_symlink() {
            return Err(ConfigError::Validation(format!(
                "refusing symlink path: {}",
                entry_path.display()
            )));
        }
        let target_path = dst.join(entry.file_name());
        if entry_meta.is_dir() {
            copy_dir_private(&entry_path, &target_path)?;
        } else if entry_meta.is_file() {
            let bytes = fs::read(&entry_path)?;
            tm_fs::write_private_atomic(&target_path, &bytes, tm_fs::Durability::File)?;
        } else {
            return Err(ConfigError::Validation(format!(
                "refusing unsupported file type at {}",
                entry_path.display()
            )));
        }
    }
    Ok(())
}

fn copy_file_private(src: &Path, dst: &Path) -> Result<(), ConfigError> {
    let meta = match fs::symlink_metadata(src) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(ConfigError::Validation(format!(
            "refusing symlink path: {}",
            src.display()
        )));
    }
    if !meta.is_file() {
        return Err(ConfigError::Validation(format!(
            "expected regular file at {}",
            src.display()
        )));
    }
    reject_if_symlink(dst)?;
    let bytes = fs::read(src)?;
    tm_fs::write_private_atomic(dst, &bytes, tm_fs::Durability::File)?;
    Ok(())
}
