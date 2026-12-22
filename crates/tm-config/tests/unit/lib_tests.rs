use super::*;

fn unique_temp_dir(name: &str) -> PathBuf {
    env::temp_dir().join(format!(
        "tm-config-{name}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

#[test]
fn creates_default_config() {
    let dir = unique_temp_dir("create");
    let path = dir.join("config.json");
    let config = load_or_create_config(&path).unwrap();
    assert_eq!(config.chat_presence, "ONLINE");
    assert_eq!(config.config_schema_version, CONFIG_SCHEMA_VERSION);
    assert!(path.exists());
    let value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(value.get("password").is_none());
    assert!(value.get("auto_update").is_none());
    assert_eq!(config.followers_order, FollowersOrder::Desc);
}

#[test]
fn follower_order_accepts_asc_and_preserves_desc_default() {
    let dir = unique_temp_dir("followers-order");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, br#"{"username":"Alice","followers_order":"ASC"}"#).unwrap();
    let config = load_or_create_config(&path).unwrap();
    assert_eq!(config.followers_order, FollowersOrder::Asc);

    let default_path = dir.join("default.json");
    fs::write(&default_path, br#"{"username":"Alice"}"#).unwrap();
    let default = load_or_create_config(&default_path).unwrap();
    assert_eq!(default.followers_order, FollowersOrder::Desc);
}

#[test]
fn follower_order_rejects_unknown_values() {
    let dir = unique_temp_dir("followers-order-invalid");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, br#"{"username":"Alice","followers_order":"MIDDLE"}"#).unwrap();
    assert!(load_or_create_config(&path).is_err());
}

#[test]
fn validation_rejects_default_username_placeholder() {
    let mut config = ConfigFile::default();
    assert!(validate_config(&config).is_err());

    config.username = String::from("Alice");
    assert!(validate_config(&config).is_ok());
}

#[test]
fn migrates_removed_security_and_logging_fields_with_backup() {
    let dir = unique_temp_dir("removed-fields");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","password":"","disable_ssl_cert_verification":false,"watch_queue_logging":true,"smart_logging":true}"#;
    fs::write(&path, original).unwrap();

    let config = load_or_create_config(&path).unwrap();
    assert_eq!(config.username, "Alice");
    assert_eq!(fs::read(config_backup_path(&path)).unwrap(), original);
    let migrated: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for key in [
        "password",
        "disable_ssl_cert_verification",
        "watch_queue_logging",
        "smart_logging",
    ] {
        assert!(migrated.get(key).is_none());
    }
}

#[test]
fn previews_removed_security_and_logging_fields_without_writing() {
    let dir = unique_temp_dir("removed-fields-preview");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","password":"","disable_ssl_cert_verification":false,"watch_queue_logging":false,"smart_logging":false}"#;
    fs::write(&path, original).unwrap();

    let preview = preview_config(&path).unwrap();
    assert!(preview.migration_required);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn rejects_unsafe_or_malformed_removed_fields_without_writing() {
    for (name, original, path_fragment) in [
        (
            "password-value",
            br#"{"username":"Alice","password":"secret"}"#.as_slice(),
            "password",
        ),
        (
            "password-type",
            br#"{"username":"Alice","password":1}"#.as_slice(),
            "password",
        ),
        (
            "tls-enabled",
            br#"{"username":"Alice","disable_ssl_cert_verification":true}"#.as_slice(),
            "disable_ssl_cert_verification",
        ),
        (
            "tls-type",
            br#"{"username":"Alice","disable_ssl_cert_verification":"false"}"#.as_slice(),
            "disable_ssl_cert_verification",
        ),
        (
            "queue-type",
            br#"{"username":"Alice","watch_queue_logging":"yes"}"#.as_slice(),
            "watch_queue_logging",
        ),
        (
            "smart-logging-type",
            br#"{"username":"Alice","smart_logging":"yes"}"#.as_slice(),
            "smart_logging",
        ),
    ] {
        let dir = unique_temp_dir(name);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        fs::write(&path, original).unwrap();

        let error = load_or_create_config(&path).unwrap_err();
        assert!(matches!(
            error,
            ConfigError::Validation(message) if message.contains(path_fragment)
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(!config_backup_path(&path).exists());
    }
}

#[test]
fn validation_rejects_unsafe_prediction_bet_values() {
    let mut config = ConfigFile {
        username: String::from("Alice"),
        ..ConfigFile::default()
    };

    config.bet.percentage = Some(101);
    assert!(matches!(
        validate_config(&config),
        Err(ConfigError::Validation(message)) if message.contains("percentage must be between")
    ));

    config.bet.percentage = None;
    config.bet.delay = Some(-1.0);
    assert!(matches!(
        validate_config(&config),
        Err(ConfigError::Validation(message)) if message.contains("delay must be a finite")
    ));

    config.bet.delay = Some(2.0);
    config.bet.delay_mode = Some(String::from("PERCENTAGE"));
    assert!(matches!(
        validate_config(&config),
        Err(ConfigError::Validation(message)) if message.contains("for PERCENTAGE")
    ));

    config.bet.delay = None;
    config.bet.delay_mode = None;
    config.bet.filter_condition = Some(FilterConditionConfig {
        value: Some(f64::NAN),
        ..FilterConditionConfig::default()
    });
    assert!(matches!(
        validate_config(&config),
        Err(ConfigError::Validation(message)) if message.contains("filter_condition.value")
    ));

    config.bet.filter_condition = None;
    config.bet.max_points = Some(tm_domain::MAX_PREDICTION_POINTS + 1);
    assert!(matches!(
        validate_config(&config),
        Err(ConfigError::Validation(message))
            if message.contains("config.bet.max_points") && message.contains("250000")
    ));

    config.bet.max_points = None;
    config.streamer_overrides.insert(
        String::from("alice"),
        StreamerSettingsOverride {
            bet: BetConfig {
                percentage_gap: Some(101),
                ..BetConfig::default()
            },
            ..StreamerSettingsOverride::default()
        },
    );
    assert!(matches!(
        validate_config(&config),
        Err(ConfigError::Validation(message))
            if message.contains("config.streamer_overrides.alice.bet.percentage_gap")
    ));
}

#[test]
fn load_rejects_prediction_maximum_without_rewriting() {
    for (path_fragment, value) in [
        (
            "config.bet.max_points",
            serde_json::json!({
                "username": "Alice",
                "bet": {"max_points": tm_domain::MAX_PREDICTION_POINTS + 1}
            }),
        ),
        (
            "config.streamer_overrides.alice.bet.max_points",
            serde_json::json!({
                "username": "Alice",
                "streamer_overrides": {
                    "alice": {"bet": {"max_points": tm_domain::MAX_PREDICTION_POINTS + 1}}
                }
            }),
        ),
    ] {
        let dir = unique_temp_dir("prediction-max");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        let original = serde_json::to_vec(&value).unwrap();
        fs::write(&path, &original).unwrap();

        let error = preview_config(&path).unwrap_err();
        assert!(matches!(
            error,
            ConfigError::Validation(message)
                if message.contains(path_fragment) && message.contains("250000")
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(!config_backup_path(&path).exists());
    }
}

#[test]
fn load_rejects_enabled_legacy_auto_update_without_rewriting() {
    let dir = unique_temp_dir("auto-update");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, br#"{"username":"Alice","auto_update":true}"#).unwrap();

    let error = load_or_create_config(&path).unwrap_err();
    assert!(matches!(
        error,
        ConfigError::Validation(message) if message.contains("auto_update")
    ));
    assert!(fs::read_to_string(path).unwrap().contains("auto_update"));
}

#[test]
fn migrates_legacy_warm_start_cache_flag_on_load_with_backup() {
    let dir = unique_temp_dir("warm-start-cache");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","watch_streak_warm_start_cache":false}"#;
    fs::write(&path, original).unwrap();

    let config = load_or_create_config(&path).unwrap();
    assert_eq!(config.username, "Alice");
    assert_eq!(fs::read(config_backup_path(&path)).unwrap(), original);
    let migrated: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(migrated.get("watch_streak_warm_start_cache").is_none());
}

#[test]
fn previews_legacy_warm_start_cache_migration_without_writing() {
    let dir = unique_temp_dir("warm-start-cache-preview");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","watch_streak_warm_start_cache":true}"#;
    fs::write(&path, original).unwrap();

    let preview = preview_config(&path).unwrap();
    assert!(preview.migration_required);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn rejects_invalid_legacy_warm_start_cache_without_rewriting() {
    let dir = unique_temp_dir("warm-start-cache-invalid");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","watch_streak_warm_start_cache":"yes"}"#;
    fs::write(&path, original).unwrap();

    let error = load_or_create_config(&path).unwrap_err();
    assert!(matches!(
        error,
        ConfigError::Validation(message)
            if message == "config.watch_streak_warm_start_cache must be a boolean when present"
    ));
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn migrates_legacy_betting_wrapper_and_matching_duplicate() {
    for (name, original, expected) in [
        (
            "legacy-betting-only",
            br#"{"username":"Alice","watch_streams":true,"betting":{"make_predictions":true}}"#.as_slice(),
            true,
        ),
        (
            "legacy-betting-duplicate",
            br#"{"username":"Alice","watch_streams":true,"betting":{"make_predictions":false},"betting(make_predictions)":false}"#.as_slice(),
            false,
        ),
    ] {
        let dir = unique_temp_dir(name);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        fs::write(&path, original).unwrap();

        let config = load_or_create_config(&path).unwrap();
        assert_eq!(config.betting_make_predictions, expected);
        assert_eq!(fs::read(config_backup_path(&path)).unwrap(), original);
        let migrated: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!(migrated.get("betting").is_none());
        assert!(migrated.get("watch_streams").is_none());
        assert_eq!(
            migrated
                .get("betting(make_predictions)")
                .and_then(Value::as_bool),
            Some(config.betting_make_predictions)
        );
    }
}

#[test]
fn previews_legacy_betting_wrapper_without_writing() {
    let dir = unique_temp_dir("legacy-betting-preview");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","betting":{"make_predictions":true}}"#;
    fs::write(&path, original).unwrap();

    let preview = preview_config(&path).unwrap();
    assert!(preview.migration_required);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn rejects_ambiguous_or_malformed_legacy_betting_without_rewriting() {
    for (name, original, expected) in [
        (
            "legacy-betting-conflict",
            br#"{"username":"Alice","betting":{"make_predictions":true},"betting(make_predictions)":false}"#.as_slice(),
            "config.betting.make_predictions conflicts with config.betting(make_predictions)",
        ),
        (
            "legacy-betting-invalid-value",
            br#"{"username":"Alice","betting":{"make_predictions":"yes"}}"#.as_slice(),
            "config.betting.make_predictions must be a boolean",
        ),
        (
            "legacy-betting-unknown-key",
            br#"{"username":"Alice","betting":{"make_predictions":true,"enabled":true}}"#.as_slice(),
            "config.betting.enabled is not a recognized legacy configuration key",
        ),
    ] {
        let dir = unique_temp_dir(name);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        fs::write(&path, original).unwrap();

        let error = load_or_create_config(&path).unwrap_err();
        assert!(matches!(error, ConfigError::Validation(message) if message == expected));
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(!config_backup_path(&path).exists());
    }
}

#[test]
fn rejects_disabled_or_malformed_legacy_watch_streams_without_rewriting() {
    for (name, original, expected) in [
        (
            "legacy-watch-streams-disabled",
            br#"{"username":"Alice","watch_streams":false}"#.as_slice(),
            "config.watch_streams=false is no longer supported; stop the miner instead of starting it with watching disabled",
        ),
        (
            "legacy-watch-streams-invalid",
            br#"{"username":"Alice","watch_streams":"yes"}"#.as_slice(),
            "config.watch_streams must be a boolean when present",
        ),
    ] {
        let dir = unique_temp_dir(name);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        fs::write(&path, original).unwrap();

        let error = load_or_create_config(&path).unwrap_err();
        assert!(matches!(error, ConfigError::Validation(message) if message == expected));
        assert_eq!(fs::read(&path).unwrap(), original);
        assert!(!config_backup_path(&path).exists());
    }
}

#[test]
fn preview_reports_migration_without_writing_and_write_back_creates_backup() {
    let dir = unique_temp_dir("preview");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","auto_update":false}"#;
    fs::write(&path, original).unwrap();

    let preview = preview_config(&path).unwrap();
    assert!(preview.migration_required);
    assert_eq!(fs::read(&path).unwrap(), original);

    let config = load_or_create_config(&path).unwrap();
    assert_eq!(config.config_schema_version, CONFIG_SCHEMA_VERSION);
    assert_eq!(fs::read(config_backup_path(&path)).unwrap(), original);
    let migrated: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert!(migrated.get("auto_update").is_none());
}

#[test]
fn existing_config_stays_readable_by_a_rollback_release() {
    let dir = unique_temp_dir("rollback-readable");
    fs::create_dir_all(&dir).unwrap();

    let mut previous_release = default_config_value();
    for key in OPT_IN_TOP_LEVEL_KEYS {
        previous_release.as_object_mut().unwrap().remove(*key);
    }
    let path = dir.join("config.json");
    let original = serde_json::to_vec_pretty(&previous_release).unwrap();
    fs::write(&path, &original).unwrap();
    let config = load_or_create_config(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(config.drop_account_link, DropAccountLink::Linked);
    assert!(config.drop_discovery_games.is_empty());
    assert!(config.webhook.url.is_empty());

    let migrated_path = dir.join("migrated.json");
    fs::write(&migrated_path, br#"{"username":"Alice"}"#).unwrap();
    load_or_create_config(&migrated_path).unwrap();
    let migrated: Value = serde_json::from_slice(&fs::read(&migrated_path).unwrap()).unwrap();
    for key in OPT_IN_TOP_LEVEL_KEYS {
        assert!(migrated.get(*key).is_none(), "{key} was written");
    }

    let chosen_path = dir.join("chosen.json");
    fs::write(
        &chosen_path,
        br#"{"username":"Alice","drop_account_link":"all"}"#,
    )
    .unwrap();
    assert_eq!(
        load_or_create_config(&chosen_path)
            .unwrap()
            .drop_account_link,
        DropAccountLink::All
    );

    let fresh_path = dir.join("fresh.json");
    load_or_create_config(&fresh_path).unwrap();
    let fresh: Value = serde_json::from_slice(&fs::read(&fresh_path).unwrap()).unwrap();
    for key in OPT_IN_TOP_LEVEL_KEYS {
        assert!(fresh.get(*key).is_some(), "{key} missing from a new file");
    }
}

#[test]
fn the_ranking_settings_are_never_written_into_an_existing_file() {
    let dir = unique_temp_dir("ranking-opt-in");
    fs::create_dir_all(&dir).unwrap();

    // A file that needs a migration is rewritten; the rewrite must not add
    // either key, so a rollback release still accepts it.
    let path = dir.join("config.json");
    fs::write(
        &path,
        br#"{"username":"Alice","streamer_overrides":{"bob":{"farm_drops":true}}}"#,
    )
    .unwrap();
    let config = load_or_create_config(&path).unwrap();
    assert!(config.streak_discovery_games.is_empty());
    assert_eq!(config.streamer_overrides["bob"].points_limit, None);
    let rewritten: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(rewritten.get("streak_discovery_games").is_none());
    let bob = &rewritten["streamer_overrides"]["bob"];
    assert!(bob.get("points_limit").is_none(), "{bob}");
    assert!(
        bob.get("make_predictions").is_some(),
        "other keys are filled"
    );

    // A file that sets them keeps them.
    let chosen = dir.join("chosen.json");
    fs::write(
        &chosen,
        br#"{"username":"Alice","streak_discovery_games":["chess"],"streamer_overrides":{"bob":{"points_limit":5000}}}"#,
    )
    .unwrap();
    let config = load_or_create_config(&chosen).unwrap();
    assert_eq!(config.streak_discovery_games, ["chess"]);
    assert_eq!(config.streamer_overrides["bob"].points_limit, Some(5_000));
    let rewritten: Value = serde_json::from_slice(&fs::read(&chosen).unwrap()).unwrap();
    assert_eq!(
        rewritten["streamer_overrides"]["bob"]["points_limit"],
        5_000
    );

    // A new file lists the discovery key like the other opt-in keys, and no
    // override carries a limit.
    let fresh = dir.join("fresh.json");
    load_or_create_config(&fresh).unwrap();
    let fresh: Value = serde_json::from_slice(&fs::read(&fresh).unwrap()).unwrap();
    assert_eq!(fresh["streak_discovery_games"], json!([]));
}

#[test]
fn notify_device_login_is_off_by_default_and_never_written_into_an_existing_file() {
    let dir = unique_temp_dir("notify-device-login");
    fs::create_dir_all(&dir).unwrap();

    // A file that needs a migration is rewritten; the rewrite must not add the
    // key, so a rollback release still accepts it.
    let path = dir.join("config.json");
    fs::write(
        &path,
        br#"{"username":"Alice","streamer_overrides":{"bob":{"farm_drops":true}}}"#,
    )
    .unwrap();
    assert!(!load_or_create_config(&path).unwrap().notify_device_login);
    let rewritten: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(rewritten.get("notify_device_login").is_none());
    assert!(rewritten["streamer_overrides"]["bob"]
        .get("make_predictions")
        .is_some());

    // A file that sets it keeps it through a rewrite.
    let chosen = dir.join("chosen.json");
    fs::write(
        &chosen,
        br#"{"username":"Alice","notify_device_login":true,"streamer_overrides":{"bob":{"farm_drops":true}}}"#,
    )
    .unwrap();
    assert!(load_or_create_config(&chosen).unwrap().notify_device_login);
    let rewritten: Value = serde_json::from_slice(&fs::read(&chosen).unwrap()).unwrap();
    assert_eq!(rewritten["notify_device_login"], true);

    // A new file lists it, switched off.
    let fresh = dir.join("fresh.json");
    load_or_create_config(&fresh).unwrap();
    let fresh: Value = serde_json::from_slice(&fs::read(&fresh).unwrap()).unwrap();
    assert_eq!(fresh["notify_device_login"], false);
    assert!(OPT_IN_TOP_LEVEL_KEYS.contains(&"notify_device_login"));
}

#[test]
fn notify_device_login_must_be_a_boolean() {
    let dir = unique_temp_dir("notify-device-login-invalid");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, r#"{"username":"Alice","notify_device_login":"yes"}"#).unwrap();

    assert!(load_or_create_config(&path).is_err());
}

#[test]
fn notify_device_login_is_read_once_at_startup() {
    let old = ConfigFile::default();
    let mut new = old.clone();
    new.notify_device_login = true;

    assert_eq!(
        changed_names(&old, &new),
        [(
            String::from("notify_device_login"),
            ReloadClass::NeedsRestart
        )]
    );
}

#[test]
fn points_limit_must_be_a_positive_whole_number() {
    let dir = unique_temp_dir("points-limit-invalid");
    fs::create_dir_all(&dir).unwrap();
    for (name, raw) in [
        ("zero", "0"),
        ("negative", "-5"),
        ("fraction", "1.5"),
        ("text", r#""10""#),
        ("flag", "true"),
    ] {
        let path = dir.join(format!("{name}.json"));
        let original = format!(
            r#"{{"username":"Alice","streamer_overrides":{{"bob":{{"points_limit":{raw}}}}}}}"#
        );
        fs::write(&path, &original).unwrap();
        let error = load_or_create_config(&path).unwrap_err().to_string();
        assert!(
            error.contains("config.streamer_overrides.bob.points_limit"),
            "{error}"
        );
        assert!(error.contains("positive whole number"), "{error}");
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
        assert!(preview_config(&path).is_err());
    }

    let null = dir.join("null.json");
    fs::write(
        &null,
        br#"{"username":"Alice","streamer_overrides":{"bob":{"points_limit":null}}}"#,
    )
    .unwrap();
    assert_eq!(
        load_or_create_config(&null).unwrap().streamer_overrides["bob"].points_limit,
        None
    );

    let mut config = ConfigFile {
        username: String::from("alice"),
        ..ConfigFile::default()
    };
    config.streamer_overrides.insert(
        String::from("bob"),
        StreamerSettingsOverride {
            points_limit: Some(0),
            ..StreamerSettingsOverride::default()
        },
    );
    let error = validate_config(&config).unwrap_err().to_string();
    assert!(error.contains("points_limit"), "{error}");
    config
        .streamer_overrides
        .get_mut("bob")
        .unwrap()
        .points_limit = Some(1);
    validate_config(&config).unwrap();
}

#[test]
fn points_limit_is_an_override_only_setting() {
    let mut config = ConfigFile::default();
    config.streamer_overrides.insert(
        String::from("Bob"),
        StreamerSettingsOverride {
            points_limit: Some(2_500),
            ..StreamerSettingsOverride::default()
        },
    );
    config
        .streamer_overrides
        .insert(String::from("carol"), StreamerSettingsOverride::default());

    let base = build_base_streamer_settings(&config);
    let merged = build_override_settings(&base, &config.streamer_overrides);

    assert_eq!(base.points_limit, None);
    assert_eq!(merged["bob"].points_limit, Some(2_500));
    assert_eq!(merged["carol"].points_limit, None);
}

#[test]
fn log_format_defaults_to_text_and_accepts_json() {
    let dir = unique_temp_dir("log-format");
    fs::create_dir_all(&dir).unwrap();

    let default_path = dir.join("default.json");
    fs::write(&default_path, br#"{"username":"Alice"}"#).unwrap();
    assert_eq!(
        load_or_create_config(&default_path).unwrap().log_format,
        LogFormat::Text
    );

    let json_path = dir.join("json.json");
    fs::write(&json_path, br#"{"username":"Alice","log_format":"json"}"#).unwrap();
    assert_eq!(
        load_or_create_config(&json_path).unwrap().log_format,
        LogFormat::Json
    );
}

#[test]
fn unsupported_log_format_is_rejected_with_its_path_and_choices() {
    let dir = unique_temp_dir("log-format-invalid");
    fs::create_dir_all(&dir).unwrap();
    for (name, raw) in [("xml", r#""xml""#), ("upper", r#""JSON""#), ("number", "3")] {
        let path = dir.join(format!("{name}.json"));
        let original = format!(r#"{{"username":"Alice","log_format":{raw}}}"#);
        fs::write(&path, &original).unwrap();
        let error = load_or_create_config(&path).unwrap_err().to_string();
        assert!(error.contains("config.log_format"), "{error}");
        assert!(error.contains("\"text\" or \"json\""), "{error}");
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
    }
}

#[test]
fn atomic_write_replaces_existing_file_and_cleans_failed_temporary_files() {
    let dir = unique_temp_dir("atomic-write");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, br#"{"old":true}"#).unwrap();

    atomic_write(&path, br#"{"new":true}"#).unwrap();
    assert_eq!(fs::read(&path).unwrap(), br#"{"new":true}"#);

    let target_directory = dir.join("directory-target");
    fs::create_dir_all(&target_directory).unwrap();
    assert!(atomic_write(&target_directory, b"{} ").is_err());
    let temporary = dir.join(format!(".directory-target.{}.tmp", std::process::id()));
    assert!(!temporary.exists());
}

#[cfg(unix)]
#[test]
fn migrated_config_and_backup_use_private_unix_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let dir = unique_temp_dir("config-permissions");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, br#"{"username":"Alice","auto_update":false}"#).unwrap();
    load_or_create_config(&path).unwrap();

    for candidate in [&path, &config_backup_path(&path)] {
        let mode = fs::metadata(candidate).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[cfg(unix)]
#[test]
fn unchanged_config_uses_private_unix_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let dir = unique_temp_dir("unchanged-config-permissions");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(
        &path,
        serde_json::to_vec_pretty(&default_config_value()).unwrap(),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();

    load_or_create_config(&path).unwrap();

    let mode = fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

#[test]
fn rejects_future_config_schema_without_rewriting() {
    let dir = unique_temp_dir("future-schema");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = format!(
        r#"{{"config_schema_version":{},"username":"Alice"}}"#,
        CONFIG_SCHEMA_VERSION + 1
    );
    fs::write(&path, &original).unwrap();

    assert!(preview_config(&path).is_err());
    assert_eq!(fs::read_to_string(path).unwrap(), original);
}

fn assert_rejects_unknown_key(name: &str, value: &Value, expected_path: &str) {
    let dir = unique_temp_dir(name);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = serde_json::to_vec_pretty(value).unwrap();
    fs::write(&path, &original).unwrap();

    let error = load_or_create_config(&path).unwrap_err();
    assert!(matches!(
        error,
        ConfigError::Validation(message)
            if message == format!(
                "{expected_path} is not a recognized configuration key"
            )
    ));
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn rejects_unknown_top_level_key_without_rewriting() {
    assert_rejects_unknown_key(
        "unknown-top-level",
        &json!({"username": "Alice", "usernmae": "typo"}),
        "config.usernmae",
    );
}

#[test]
fn rejects_unknown_nested_keys_with_actionable_paths() {
    let cases = [
        (
            "unknown-bet",
            json!({"username": "Alice", "bet": {"percentag": 10}}),
            "config.bet.percentag",
        ),
        (
            "unknown-filter",
            json!({
                "username": "Alice",
                "bet": {"filter_condition": {"wher": "GTE"}}
            }),
            "config.bet.filter_condition.wher",
        ),
        (
            "unknown-privacy",
            json!({"username": "Alice", "privacy": {"anonymize_log": true}}),
            "config.privacy.anonymize_log",
        ),
        (
            "unknown-discord",
            json!({"username": "Alice", "discord": {"event": []}}),
            "config.discord.event",
        ),
        (
            "unknown-override",
            json!({
                "username": "Alice",
                "streamer_overrides": {"alice": {"claim_drop": true}}
            }),
            "config.streamer_overrides.alice.claim_drop",
        ),
        (
            "unknown-override-bet",
            json!({
                "username": "Alice",
                "streamer_overrides": {"alice": {"bet": {"percentag": 10}}}
            }),
            "config.streamer_overrides.alice.bet.percentag",
        ),
        (
            "unknown-override-filter",
            json!({
                "username": "Alice",
                "streamer_overrides": {
                    "alice": {"bet": {"filter_condition": {"wher": "GTE"}}}
                }
            }),
            "config.streamer_overrides.alice.bet.filter_condition.wher",
        ),
    ];

    for (name, value, expected_path) in cases {
        assert_rejects_unknown_key(name, &value, expected_path);
    }
}

#[test]
fn preview_rejects_unknown_key_without_writing_or_reporting_migration() {
    let dir = unique_temp_dir("preview-unknown-key");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","auto_update":false,"usernmae":"typo"}"#;
    fs::write(&path, original).unwrap();

    let error = preview_config(&path).unwrap_err();
    assert!(matches!(
        error,
        ConfigError::Validation(message)
            if message == "config.usernmae is not a recognized configuration key"
    ));
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn migration_removal_precedes_unknown_key_rejection_without_rewriting() {
    let dir = unique_temp_dir("migration-before-unknown");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    let original = br#"{"username":"Alice","auto_update":false,"usernmae":"typo"}"#;
    fs::write(&path, original).unwrap();

    let error = load_or_create_config(&path).unwrap_err();
    assert!(matches!(
        error,
        ConfigError::Validation(message)
            if message == "config.usernmae is not a recognized configuration key"
    ));
    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn accepts_dynamic_streamer_login_keys() {
    let dir = unique_temp_dir("dynamic-streamer-login");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(
        &path,
        serde_json::to_vec_pretty(&json!({
            "username": "Alice",
            "streamer_overrides": {
                "some.login": {"chat_presence": "ONLINE"},
                "other_login": {"watch_streak": false}
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let config = load_or_create_config(&path).unwrap();
    assert!(config.streamer_overrides.contains_key("some.login"));
    assert!(config.streamer_overrides.contains_key("other_login"));
}

#[test]
fn strict_key_allowlists_match_the_serialized_schema() {
    fn sorted_keys(value: &Value) -> Vec<String> {
        let mut keys = value
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    fn sorted_names(values: &[&str]) -> Vec<String> {
        let mut names = values
            .iter()
            .map(|value| (*value).to_owned())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    let root = default_config_value();
    assert_eq!(sorted_keys(&root), sorted_names(TOP_LEVEL_CONFIG_KEYS));
    assert_eq!(sorted_keys(&bet_defaults()), sorted_names(BET_CONFIG_KEYS));
    assert_eq!(
        sorted_keys(&json!({"by": null, "where": null, "value": null})),
        sorted_names(FILTER_CONDITION_KEYS)
    );
    assert_eq!(
        sorted_keys(&privacy_defaults()),
        sorted_names(PRIVACY_CONFIG_KEYS)
    );
    assert_eq!(
        sorted_keys(&discord_defaults()),
        sorted_names(DISCORD_CONFIG_KEYS)
    );
    assert_eq!(
        sorted_keys(&serde_json::to_value(StreamerSettingsOverride::default()).unwrap()),
        sorted_names(STREAMER_OVERRIDE_KEYS)
    );
}

#[test]
fn extends_nested_sections_like_go() {
    let dir = unique_temp_dir("extend");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(
        &path,
        serde_json::to_vec_pretty(&json!({
            "username": "user",
            "bet": {},
            "privacy": {}
        }))
        .unwrap(),
    )
    .unwrap();

    let config = load_or_create_config(&path).unwrap();
    assert_eq!(config.username, "user");
    let value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(value["bet"]["filter_condition"].is_object());
    assert!(value["privacy"]["anonymize_logs"].is_boolean());
}

#[test]
fn rejects_non_object_top_level_without_rewriting() {
    let dir = unique_temp_dir("non-object");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, b"[]").unwrap();

    let error = load_or_create_config(&path).unwrap_err();
    assert!(matches!(error, ConfigError::InvalidConfig(_)));
    assert_eq!(fs::read(&path).unwrap(), b"[]");
}

#[test]
fn resolves_paths_in_go_order() {
    let cwd = unique_temp_dir("cwd");
    fs::create_dir_all(&cwd).unwrap();
    fs::write(cwd.join("config.json"), "{}").unwrap();

    let data_dir_input = ResolveAppPathsInput {
        config_flag: None,
        data_dir_flag: Some(PathBuf::from("data-dir")),
        env_config: Some(String::from("ignored-config.json")),
        env_data_dir: Some(String::from("ignored-data")),
        cwd: cwd.clone(),
        executable_path: Some(PathBuf::from("C:/app/tm-app.exe")),
        executable_is_temp: false,
    };
    let paths = resolve_app_paths(&data_dir_input).unwrap();
    assert!(paths.work_dir.ends_with("data-dir"));

    let combined_input = ResolveAppPathsInput {
        config_flag: Some(PathBuf::from("custom/config.json")),
        ..data_dir_input.clone()
    };
    let paths = resolve_app_paths(&combined_input).unwrap();
    assert!(paths.work_dir.ends_with("data-dir"));
    assert!(paths.config_path.ends_with(Path::new("custom/config.json")));

    let config_input = ResolveAppPathsInput {
        data_dir_flag: None,
        config_flag: Some(PathBuf::from("custom/config.json")),
        ..data_dir_input.clone()
    };
    let paths = resolve_app_paths(&config_input).unwrap();
    assert!(paths.config_path.ends_with(Path::new("custom/config.json")));

    let cwd_input = ResolveAppPathsInput {
        data_dir_flag: None,
        config_flag: None,
        env_config: None,
        env_data_dir: None,
        cwd: cwd.clone(),
        executable_path: Some(PathBuf::from("C:/app/tm-app.exe")),
        executable_is_temp: false,
    };
    let paths = resolve_app_paths(&cwd_input).unwrap();
    assert_eq!(paths.work_dir, cwd);
}

#[test]
fn invalid_chat_presence_falls_back() {
    assert_eq!(
        parse_chat_presence("ALWAYS", IrcMode::Online),
        IrcMode::Always
    );
    assert_eq!(parse_chat_presence("", IrcMode::Offline), IrcMode::Offline);
    assert_eq!(
        parse_chat_presence("invalid", IrcMode::Online),
        IrcMode::Online
    );
}

#[test]
fn overrides_inherit_from_base() {
    let config = ConfigFile::default();
    let base = build_base_streamer_settings(&config);
    let overrides = HashMap::from([(
        String::from("SomeStreamer"),
        StreamerSettingsOverride {
            chat_presence: Some(String::from("invalid")),
            farm_drops: Some(true),
            claim_drops: Some(false),
            watch_one_stream_when_drops_active: Some(false),
            ..StreamerSettingsOverride::default()
        },
    )]);
    let merged = build_override_settings(&base, &overrides);
    let override_settings = merged.get("somestreamer").unwrap();
    assert!(override_settings.farm_drops);
    assert!(!override_settings.claim_drops);
    assert!(!override_settings.single_watcher_during_drops);
    assert_eq!(override_settings.irc_mode, base.irc_mode);
}

#[test]
fn migrates_legacy_drop_claiming_into_independent_farming_controls() {
    let dir = unique_temp_dir("drop-farming-migration");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(
        &path,
        serde_json::to_vec_pretty(&json!({
            "username": "Alice",
            "claim_drops": false,
            "streamer_overrides": {
                "enabled": { "claim_drops": true },
                "inherited": { "claim_drops": Value::Null }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let config = load_or_create_config(&path).unwrap();
    assert!(!config.farm_drops);
    assert!(config.watch_one_stream_when_drops_active);
    let base = build_base_streamer_settings(&config);
    let merged = build_override_settings(&base, &config.streamer_overrides);
    assert!(merged["enabled"].farm_drops);
    assert!(merged["enabled"].claim_drops);
    assert!(!merged["inherited"].farm_drops);

    let migrated: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(migrated["farm_drops"], Value::Bool(false));
    assert_eq!(
        migrated["streamer_overrides"]["enabled"]["farm_drops"],
        Value::Bool(true)
    );
    assert!(migrated["streamer_overrides"]["inherited"]["farm_drops"].is_null());
}

#[test]
fn notification_urls_are_validated() {
    let check = |discord: &str, webhook: &str| {
        let mut config = ConfigFile {
            username: String::from("alice"),
            ..ConfigFile::default()
        };
        config.discord.webhook_api = discord.to_string();
        config.webhook.url = webhook.to_string();
        validate_config(&config).is_ok()
    };
    assert!(check("", ""));
    assert!(check("https://discord.com/api/webhooks/1/token", ""));
    assert!(check("https://discordapp.com/api/webhooks/1/token", ""));
    assert!(!check("http://discord.com/api/webhooks/1/token", ""));
    assert!(!check(
        "https://discord.com.example/api/webhooks/1/token",
        ""
    ));
    assert!(!check("not a url", ""));
    assert!(check("", "https://ntfy.example/topic"));
    assert!(check("", "http://homeassistant.local:8123/api/webhook/x"));
    assert!(!check("", "ftp://example.com"));
    assert!(!check("", "https://"));
}

fn changed_names(old: &ConfigFile, new: &ConfigFile) -> Vec<(String, ReloadClass)> {
    diff_configs(old, new)
        .unwrap()
        .into_iter()
        .map(|change| (change.name, change.class))
        .collect()
}

#[test]
fn every_top_level_key_has_a_reload_label() {
    let labelled = reload::SETTING_RULES
        .iter()
        .map(|rule| rule.key)
        .collect::<Vec<_>>();
    for key in TOP_LEVEL_CONFIG_KEYS {
        assert!(
            labelled.contains(key),
            "{key} is not classified in reload::SETTING_RULES"
        );
    }
    for key in &labelled {
        assert!(
            TOP_LEVEL_CONFIG_KEYS.contains(key),
            "{key} is classified but is not a config key"
        );
    }
    assert_eq!(labelled.len(), TOP_LEVEL_CONFIG_KEYS.len());
    let serialized = serde_json::to_value(ConfigFile::default()).unwrap();
    for key in serialized.as_object().unwrap().keys() {
        assert!(
            labelled.contains(&key.as_str()),
            "{key} is serialized but not classified"
        );
    }
}

#[test]
fn reload_diff_is_empty_for_identical_configs() {
    let config = ConfigFile::default();
    assert!(diff_configs(&config, &config.clone()).unwrap().is_empty());
}

#[test]
fn reload_diff_labels_live_and_restart_settings() {
    let old = ConfigFile::default();
    let mut new = old.clone();
    new.betting_make_predictions = !old.betting_make_predictions;
    new.chat_presence = String::from("NEVER");
    new.emojis = !old.emojis;
    new.game_priority = vec![String::from("Chess")];
    new.watch_priority = vec![String::from("STREAK")];
    new.streamers = vec![String::from("alice")];
    new.streamers_exclude = vec![String::from("bob")];
    new.show_game = !old.show_game;
    new.discord.events = vec![String::from("STARTUP")];
    new.bet.max_points = Some(7);
    new.streamer_overrides
        .insert(String::from("alice"), StreamerSettingsOverride::default());
    new.save_logs = !old.save_logs;
    new.debug = !old.debug;
    new.log_format = LogFormat::Json;
    new.privacy.anonymize_logs = !old.privacy.anonymize_logs;
    new.timezone = Some(String::from("Europe/Athens"));
    new.followers_order = FollowersOrder::Asc;
    new.drop_discovery_games = vec![String::from("Chess")];
    new.disable_at_in_nickname = !old.disable_at_in_nickname;

    let changes = changed_names(&old, &new);
    let class_of = |name: &str| {
        changes
            .iter()
            .find(|(changed, _)| changed == name)
            .unwrap_or_else(|| panic!("{name} was not reported"))
            .1
    };
    for live in [
        "betting(make_predictions)",
        "chat_presence",
        "emojis",
        "game_priority",
        "watch_priority",
        "streamers",
        "streamers_exclude",
        "show_game",
        "discord.events",
        "bet.max_points",
        "streamer_overrides",
    ] {
        assert_eq!(class_of(live), ReloadClass::Live, "{live}");
    }
    for restart in [
        "save_logs",
        "debug",
        "log_format",
        "privacy.anonymize_logs",
        "timezone",
        "followers_order",
        "drop_discovery_games",
        "disable_at_in_nickname",
    ] {
        assert_eq!(class_of(restart), ReloadClass::NeedsRestart, "{restart}");
    }
    assert_eq!(changes.len(), 11 + 8);
}

#[test]
fn streak_discovery_games_are_live_and_points_limits_follow_the_overrides() {
    let old = ConfigFile::default();
    let mut new = old.clone();
    new.streak_discovery_games = vec![String::from("chess")];
    new.streamer_overrides.insert(
        String::from("alice"),
        StreamerSettingsOverride {
            points_limit: Some(10),
            ..StreamerSettingsOverride::default()
        },
    );

    let changes = diff_configs(&old, &new).unwrap();

    assert_eq!(
        changed_names(&old, &new),
        [
            (String::from("streak_discovery_games"), ReloadClass::Live),
            (String::from("streamer_overrides"), ReloadClass::Live),
        ]
    );
    assert_eq!(
        changes[0].values,
        Some((String::from("[]"), String::from(r#"["chess"]"#)))
    );
    assert_eq!(changes[1].values, None, "channel names are never shown");
    let merged = merge_live_settings(&old, &new).unwrap();
    assert_eq!(merged.streak_discovery_games, new.streak_discovery_games);
}

#[test]
fn reload_diff_keeps_secrets_and_names_out_of_values() {
    let old = ConfigFile::default();
    let mut new = old.clone();
    new.discord.webhook_api = String::from("https://discord.com/api/webhooks/1/secret-token");
    new.webhook.url = String::from("https://ntfy.example/secret-topic");
    new.username = String::from("secret-account");
    new.streamers = vec![String::from("secret-channel")];
    new.streamers_exclude = vec![String::from("secret-excluded")];
    new.streamer_overrides.insert(
        String::from("secret-override"),
        StreamerSettingsOverride::default(),
    );
    new.chat_presence = String::from("NEVER");

    let changes = diff_configs(&old, &new).unwrap();
    let rendered = format!("{changes:?}");
    for secret in [
        "secret-token",
        "secret-topic",
        "secret-account",
        "secret-channel",
        "secret-excluded",
        "secret-override",
    ] {
        assert!(!rendered.contains(secret), "{secret} leaked: {rendered}");
    }
    let names = changes
        .iter()
        .map(|change| change.name.as_str())
        .collect::<Vec<_>>();
    for name in ["discord.webhook_api", "webhook.url", "username"] {
        assert!(names.contains(&name), "{name} missing");
    }
    let chat = changes
        .iter()
        .find(|change| change.name == "chat_presence")
        .unwrap();
    assert_eq!(
        chat.values,
        Some((String::from("\"ONLINE\""), String::from("\"NEVER\"")))
    );
}

#[test]
fn merging_live_settings_keeps_restart_settings_at_their_running_value() {
    let running = ConfigFile::default();
    let mut next = running.clone();
    next.emojis = !running.emojis;
    next.streamers = vec![String::from("alice")];
    next.save_logs = !running.save_logs;
    next.privacy.anonymize_logs = !running.privacy.anonymize_logs;
    next.discord.events = vec![String::from("STARTUP")];

    let merged = merge_live_settings(&running, &next).unwrap();

    assert_eq!(merged.emojis, next.emojis);
    assert_eq!(merged.streamers, next.streamers);
    assert_eq!(merged.discord, next.discord);
    assert_eq!(merged.save_logs, running.save_logs);
    assert_eq!(merged.privacy, running.privacy);
    let remaining = changed_names(&merged, &next);
    assert_eq!(
        remaining,
        vec![
            (String::from("save_logs"), ReloadClass::NeedsRestart),
            (
                String::from("privacy.anonymize_logs"),
                ReloadClass::NeedsRestart
            ),
        ]
    );
}

const PROXY_SECRET: &str = "socks5h://proxy-user:proxy-secret@proxy-host.invalid:1080";

fn config_with_proxy(proxy: &str) -> ConfigFile {
    ConfigFile {
        username: String::from("alice"),
        proxy: serde_json::from_value(json!(proxy)).unwrap(),
        ..ConfigFile::default()
    }
}

#[test]
fn proxy_is_off_by_default_and_never_written_into_an_existing_file() {
    let dir = unique_temp_dir("proxy-opt-in");
    fs::create_dir_all(&dir).unwrap();

    // A file that needs a migration is rewritten; the rewrite must not add the
    // key, so a rollback release still accepts it.
    let path = dir.join("config.json");
    fs::write(
        &path,
        br#"{"username":"Alice","streamer_overrides":{"bob":{"farm_drops":true}}}"#,
    )
    .unwrap();
    let config = load_or_create_config(&path).unwrap();
    assert_eq!(
        config.proxy.network_policy().unwrap(),
        NetworkPolicy::direct()
    );
    let rewritten: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(rewritten.get("proxy").is_none());
    assert!(rewritten["streamer_overrides"]["bob"]
        .get("make_predictions")
        .is_some());

    // A file that sets it keeps it, exactly as written, through a rewrite.
    let chosen = dir.join("chosen.json");
    fs::write(
        &chosen,
        format!(
            r#"{{"username":"Alice","proxy":"{PROXY_SECRET}","streamer_overrides":{{"bob":{{"farm_drops":true}}}}}}"#
        ),
    )
    .unwrap();
    let config = load_or_create_config(&chosen).unwrap();
    assert!(config
        .proxy
        .network_policy()
        .unwrap()
        .proxy_scheme()
        .is_some());
    let rewritten: Value = serde_json::from_slice(&fs::read(&chosen).unwrap()).unwrap();
    assert_eq!(rewritten["proxy"], PROXY_SECRET);

    // A new file lists it, empty.
    let fresh = dir.join("fresh.json");
    load_or_create_config(&fresh).unwrap();
    let fresh: Value = serde_json::from_slice(&fs::read(&fresh).unwrap()).unwrap();
    assert_eq!(fresh["proxy"], "");
    assert!(OPT_IN_TOP_LEVEL_KEYS.contains(&"proxy"));
    assert_eq!(default_config_value()["proxy"], "");
}

#[test]
fn proxy_must_be_a_usable_proxy_url_and_errors_never_echo_it() {
    let secret = "proxy-secret";
    let accepted = [
        "",
        "   ",
        "socks5h://127.0.0.1:1080",
        "http://user:pw@proxy.example:3128",
    ];
    for proxy in accepted {
        assert!(
            validate_config(&config_with_proxy(proxy)).is_ok(),
            "{proxy:?}"
        );
    }

    let rejected = [
        format!("socks5://proxy-user:{secret}@proxy-host.invalid:1080"),
        format!("https://proxy-user:{secret}@proxy-host.invalid:443"),
        format!("socks5h://proxy-user:{secret}@proxy-host.invalid"),
        format!("ftp://proxy-user:{secret}@proxy-host.invalid:21"),
        format!("proxy-user:{secret}@proxy-host.invalid:1080"),
    ];
    for proxy in rejected {
        let error = validate_config(&config_with_proxy(&proxy)).unwrap_err();
        assert!(matches!(error, ConfigError::Validation(_)));
        for output in [error.to_string(), format!("{error:?}")] {
            assert!(output.contains("config.proxy"), "{output}");
            for leaked in [secret, "proxy-user", "proxy-host"] {
                assert!(!output.contains(leaked), "{output}");
            }
        }
    }

    let local_dns = config_with_proxy("socks5://proxy.example:1080");
    let message = local_dns.proxy.network_policy().unwrap_err().to_string();
    assert!(message.contains("socks5h://"), "{message}");

    let dir = unique_temp_dir("proxy-type");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.json");
    fs::write(&path, r#"{"username":"Alice","proxy":["socks5h://a:1"]}"#).unwrap();
    assert!(load_or_create_config(&path).is_err());
}

#[test]
fn proxy_is_read_once_at_startup_and_never_shown_in_a_diff() {
    let old = ConfigFile::default();
    let mut new = old.clone();
    new.proxy = serde_json::from_value(json!(PROXY_SECRET)).unwrap();

    let changes = diff_configs(&old, &new).unwrap();

    assert_eq!(
        changes
            .iter()
            .map(|change| (change.name.as_str(), change.class))
            .collect::<Vec<_>>(),
        [("proxy", ReloadClass::NeedsRestart)]
    );
    assert_eq!(changes[0].values, None);
    let rendered = format!("{changes:?}");
    for leaked in ["proxy-secret", "proxy-user", "proxy-host"] {
        assert!(!rendered.contains(leaked), "{rendered}");
    }
    let merged = merge_live_settings(&old, &new).unwrap();
    assert_eq!(merged.proxy, old.proxy);
}

#[test]
fn debug_output_redacts_the_proxy() {
    let config = config_with_proxy(PROXY_SECRET);

    for output in [format!("{config:?}"), format!("{config:#?}")] {
        for leaked in ["proxy-secret", "proxy-user", "proxy-host", "1080"] {
            assert!(!output.contains(leaked), "{leaked} leaked");
        }
        assert!(output.contains("ProxySetting(<redacted>)"));
    }
    assert!(format!("{:?}", ConfigFile::default()).contains("ProxySetting(unset)"));
    // It still serializes as the plain string the file holds.
    assert_eq!(
        serde_json::to_value(&config.proxy).unwrap(),
        json!(PROXY_SECRET)
    );
}

#[test]
fn v040_opt_in_keys_validate_and_are_never_written_into_existing_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let legacy = json!({
        "config_schema_version": 1,
        "username": "alice",
        "streamers": ["bob"]
    });
    fs::write(&path, serde_json::to_vec_pretty(&legacy).unwrap()).unwrap();
    let loaded = load_or_create_config(&path).unwrap();
    assert!(loaded.drop_preferences.is_empty());
    assert!(!loaded.track_rewards);
    assert!(!loaded.steer_rewards);
    assert!(!loaded.integrity_helper.is_configured());
    assert!(loaded.accounts.is_empty());
    assert!(!loaded.web_ui.enabled);

    let on_disk: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for key in OPT_IN_TOP_LEVEL_KEYS {
        assert!(
            on_disk.get(*key).is_none(),
            "opt-in key {key} must not be written into existing files"
        );
    }

    // Rejects invalid integrity helper (relative command path)
    let bad_helper = ConfigFile {
        username: String::from("alice"),
        integrity_helper: IntegrityHelperConfig {
            command: vec![String::from("relative-helper")],
            ..IntegrityHelperConfig::default()
        },
        ..ConfigFile::default()
    };
    assert!(validate_config(&bad_helper).is_err());

    // Rejects enabled web_ui without password_hash
    let bad_web = ConfigFile {
        username: String::from("alice"),
        web_ui: WebUiConfig {
            enabled: true,
            ..WebUiConfig::default()
        },
        ..ConfigFile::default()
    };
    assert!(validate_config(&bad_web).is_err());

    // Accepts multi-account root when username stays placeholder
    let mut multi = ConfigFile {
        accounts: vec![String::from("main"), String::from("alt_1")],
        ..ConfigFile::default()
    };
    assert!(validate_config(&multi).is_ok());

    // Rejects duplicate or malformed account id
    multi.accounts = vec![String::from("Bad-Id")];
    assert!(validate_config(&multi).is_err());
    multi.accounts = vec![String::from("dup"), String::from("dup")];
    assert!(validate_config(&multi).is_err());
}

#[test]
fn parse_twitch_login_handles_bare_handles_urls_and_rejections() {
    assert_eq!(parse_twitch_login("  Alice_1  ").unwrap(), "alice_1");
    assert_eq!(parse_twitch_login("@Bob_99").unwrap(), "bob_99");
    assert_eq!(
        parse_twitch_login("https://twitch.tv/Alice").unwrap(),
        "alice"
    );
    assert_eq!(
        parse_twitch_login("http://www.twitch.tv/Alice/").unwrap(),
        "alice"
    );
    assert_eq!(
        parse_twitch_login("HTTPS://M.TWITCH.TV/Alice/videos?filter=archives#top").unwrap(),
        "alice"
    );
    assert_eq!(parse_twitch_login("twitch.tv/charlie").unwrap(), "charlie");
    assert_eq!(
        parse_twitch_login("www.twitch.tv/dave?ref=home").unwrap(),
        "dave"
    );
    assert_eq!(parse_twitch_login("m.twitch.tv/eve#chat").unwrap(), "eve");
    assert_eq!(
        parse_twitch_login("https://twitch.tv//frank/").unwrap(),
        "frank"
    );

    // Malformed / invalid logins
    for bad in [
        "",
        "   ",
        "@",
        "@@alice",
        "alice-bob",
        "alice.bob",
        "a".repeat(26).as_str(),
        "https://example.com/alice",
        "https://evil.twitch.tv/alice",
        "https://twitch.tv.evil.com/alice",
        "https://user@twitch.tv/alice",
        "https://twitch.tv",
        "https://twitch.tv/",
        "https://twitch.tv/?foo=bar",
    ] {
        assert!(parse_twitch_login(bad).is_err(), "should reject {bad:?}");
    }

    // Reserved Twitch route segments
    for route in [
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
    ] {
        let url = format!("https://twitch.tv/{route}");
        assert!(parse_twitch_login(&url).is_err(), "should reject {url}");
        let upper = format!("https://www.twitch.tv/{}/sub", route.to_uppercase());
        assert!(parse_twitch_login(&upper).is_err(), "should reject {upper}");
    }

    // Windows reserved device names
    for device in [
        "con",
        "PRN",
        "aux",
        "nul",
        "com1",
        "com9",
        "lpt1",
        "lpt9",
        "@CON",
        "https://twitch.tv/nul",
    ] {
        assert!(
            parse_twitch_login(device).is_err(),
            "should reject Windows device {device:?}"
        );
    }
}

#[test]
fn redacted_config_view_strips_all_secrets_and_reports_flags_and_restart_keys() {
    let mut config = ConfigFile {
        username: String::from("alice"),
        proxy: serde_json::from_value(json!(PROXY_SECRET)).unwrap(),
        discord: DiscordConfig {
            webhook_api: String::from("https://discord.com/api/webhooks/123/discord-secret"),
            events: vec![String::from("STARTUP")],
        },
        webhook: WebhookConfig {
            url: String::from("https://hooks.example.com/webhook-secret"),
            events: vec![String::from("STREAM_UP")],
        },
        web_ui: WebUiConfig {
            enabled: true,
            password_hash: String::from("$pbkdf2$secret-hash"),
            ..WebUiConfig::default()
        },
        ..ConfigFile::default()
    };

    let view = redacted_config_view(&config).unwrap();
    assert_eq!(
        view.secrets_set,
        SecretFlags {
            proxy: true,
            discord_webhook_api: true,
            webhook_url: true,
            web_ui_password_hash: true,
        }
    );
    assert_eq!(view.config["proxy"], "");
    assert_eq!(view.config["discord"]["webhook_api"], "");
    assert_eq!(view.config["webhook"]["url"], "");
    assert_eq!(view.config["web_ui"]["password_hash"], "");
    assert_eq!(view.restart_keys, restart_required_keys());
    assert!(view.restart_keys.contains(&String::from("proxy")));
    assert!(view.restart_keys.contains(&String::from("web_ui")));
    assert!(!view.restart_keys.contains(&String::from("emojis")));

    let serialized = serde_json::to_string(&view).unwrap();
    for secret in [
        "proxy-secret",
        "discord-secret",
        "webhook-secret",
        "secret-hash",
    ] {
        assert!(!serialized.contains(secret), "{secret} leaked");
    }

    // Whitespace-only values count as unset.
    config.proxy = serde_json::from_value(json!("   ")).unwrap();
    config.discord.webhook_api = String::from("  ");
    config.webhook.url.clear();
    config.web_ui.password_hash.clear();
    let unset_view = redacted_config_view(&config).unwrap();
    assert_eq!(unset_view.secrets_set, SecretFlags::default());
}

fn sample_secret_config() -> ConfigFile {
    ConfigFile {
        username: String::from("alice"),
        proxy: serde_json::from_value(json!(PROXY_SECRET)).unwrap(),
        discord: DiscordConfig {
            webhook_api: String::from("https://discord.com/api/webhooks/1/disk-discord-secret"),
            events: vec![String::from("STARTUP")],
        },
        webhook: WebhookConfig {
            url: String::from("https://hooks.example.com/disk-webhook-secret"),
            events: vec![],
        },
        web_ui: WebUiConfig {
            enabled: true,
            password_hash: String::from("pbkdf2$hash"),
            ..WebUiConfig::default()
        },
        ..ConfigFile::default()
    }
}

#[test]
fn apply_redacted_config_update_preserves_secrets_normalizes_and_writes_backup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested").join("config.json");
    let on_disk = sample_secret_config();
    save_config_file(&path, &on_disk, |_| Ok(())).unwrap();
    let initial_bytes = fs::read(&path).unwrap();

    // Running config differs on a restart setting (`proxy`), while on-disk holds the secrets.
    let mut running = on_disk.clone();
    running.proxy = ProxySetting::default();

    let mut incoming = redacted_config_view(&on_disk).unwrap().config;
    incoming["emojis"] = json!(!on_disk.emojis);
    incoming["streamers"] = json!([
        "https://www.twitch.tv/Bob",
        "@bob",
        "twitch.tv/Carol?ref=1",
        "  Dave_1  "
    ]);
    incoming["streamers_exclude"] = json!(["https://m.twitch.tv/Eve/videos", "eve"]);
    // Keep incoming secrets blank/null/missing to test preservation.
    incoming["proxy"] = Value::Null;
    incoming["discord"]["webhook_api"] = json!("   ");

    let outcome =
        apply_redacted_config_update(&path, &running, incoming, &SecretFlags::default(), |_| {
            Ok(())
        })
        .unwrap();

    assert_eq!(outcome.config.proxy, on_disk.proxy);
    assert_eq!(
        outcome.config.discord.webhook_api,
        on_disk.discord.webhook_api
    );
    assert_eq!(outcome.config.webhook.url, on_disk.webhook.url);
    assert_eq!(
        outcome.config.web_ui.password_hash,
        on_disk.web_ui.password_hash
    );
    assert_eq!(outcome.config.streamers, vec!["bob", "carol", "dave_1"]);
    assert_eq!(outcome.config.streamers_exclude, vec!["eve"]);
    assert!(outcome.live_keys.contains(&String::from("emojis")));
    assert!(outcome.live_keys.contains(&String::from("streamers")));
    assert!(outcome
        .live_keys
        .contains(&String::from("streamers_exclude")));
    assert!(outcome.restart_keys.contains(&String::from("proxy")));
    assert_eq!(outcome.redacted.config["proxy"], "");
    assert!(outcome.redacted.secrets_set.proxy);
    assert_eq!(fs::read(config_backup_path(&path)).unwrap(), initial_bytes);
}

#[test]
fn apply_redacted_config_update_clears_or_preserves_omitted_secrets_and_validates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let on_disk = sample_secret_config();
    save_config_file(&path, &on_disk, |_| Ok(())).unwrap();

    let mut running = on_disk.clone();
    running.proxy = ProxySetting::default();

    // Explicitly clearing proxy and webhook_url clears them while keeping discord intact.
    let mut clear_incoming = redacted_config_view(&on_disk).unwrap().config;
    clear_incoming["timezone"] = json!("UTC");
    let clear_flags = SecretFlags {
        proxy: true,
        webhook_url: true,
        discord_webhook_api: false,
        web_ui_password_hash: false,
    };
    let cleared =
        apply_redacted_config_update(&path, &running, clear_incoming, &clear_flags, |_| Ok(()))
            .unwrap();
    assert_eq!(cleared.config.proxy.as_str(), "");
    assert_eq!(cleared.config.webhook.url, "");
    assert_eq!(
        cleared.config.discord.webhook_api,
        on_disk.discord.webhook_api
    );
    assert!(!cleared.redacted.secrets_set.proxy);
    assert!(!cleared.redacted.secrets_set.webhook_url);
    assert!(cleared.restart_keys.contains(&String::from("timezone")));

    // Omitting `discord` or `web_ui` sections preserves existing secrets when clear flags are false.
    let mut partial = cleared.redacted.config.clone();
    if let Some(root) = partial.as_object_mut() {
        root.remove("discord");
        root.remove("web_ui");
    }
    let preserved_omitted = apply_redacted_config_update(
        &path,
        &running,
        partial,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(
        preserved_omitted.config.discord.webhook_api,
        on_disk.discord.webhook_api
    );
    assert_eq!(
        preserved_omitted.config.web_ui.password_hash,
        on_disk.web_ui.password_hash
    );

    // Clearing password_hash while web_ui.enabled=true fails validation without modifying disk.
    let before_invalid = fs::read(&path).unwrap();
    let clear_pw_flags = SecretFlags {
        web_ui_password_hash: true,
        ..SecretFlags::default()
    };
    let err = apply_redacted_config_update(
        &path,
        &running,
        cleared.redacted.config.clone(),
        &clear_pw_flags,
        |_| Ok(()),
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::Validation(_)));
    assert_eq!(fs::read(&path).unwrap(), before_invalid);
}

#[test]
fn apply_redacted_config_update_rejects_invalid_inputs_without_touching_disk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let running = ConfigFile {
        username: String::from("alice"),
        ..ConfigFile::default()
    };
    save_config_file(&path, &running, |_| Ok(())).unwrap();
    let original = fs::read(&path).unwrap();

    // Non-object root
    assert!(apply_redacted_config_update(
        &path,
        &running,
        json!(["not-an-object"]),
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .is_err());

    // Invalid Twitch URL in streamers names the invalid entry
    let mut bad_streamer = redacted_config_view(&running).unwrap().config;
    bad_streamer["streamers"] = json!(["https://evil.example/alice"]);
    let err = apply_redacted_config_update(
        &path,
        &running,
        bad_streamer,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap_err();
    assert!(
        matches!(err, ConfigError::Validation(ref msg) if msg.contains("https://evil.example/alice")),
        "{err:?}"
    );

    // Unknown top-level key rejected
    let mut unknown_key = redacted_config_view(&running).unwrap().config;
    unknown_key["unexpected_key"] = json!(true);
    assert!(apply_redacted_config_update(
        &path,
        &running,
        unknown_key,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .is_err());

    // extra_validate rejection prevents write
    let valid_payload = redacted_config_view(&running).unwrap().config;
    let err = apply_redacted_config_update(
        &path,
        &running,
        valid_payload,
        &SecretFlags::default(),
        |_| Err(ConfigError::Validation(String::from("bad timezone"))),
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::Validation(ref msg) if msg == "bad timezone"));

    assert_eq!(fs::read(&path).unwrap(), original);
    assert!(!config_backup_path(&path).exists());
}

#[test]
fn apply_redacted_config_update_handles_omitted_sections_with_clear_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");

    let on_disk = ConfigFile {
        username: String::from("alice"),
        discord: DiscordConfig {
            webhook_api: String::from("https://discord.com/api/webhooks/1/secret"),
            events: vec![String::from("STARTUP")],
        },
        webhook: WebhookConfig {
            url: String::from("https://hooks.example.com/secret"),
            events: vec![String::from("STREAM_UP")],
        },
        web_ui: WebUiConfig {
            enabled: true,
            password_hash: String::from("pbkdf2$hash"),
            ..WebUiConfig::default()
        },
        ..ConfigFile::default()
    };
    save_config_file(&path, &on_disk, |_| Ok(())).unwrap();

    // Omitted "discord" + clear_secrets.discord_webhook_api = true succeeds and clears the secret.
    let mut clear_discord_payload = redacted_config_view(&on_disk).unwrap().config;
    if let Some(root) = clear_discord_payload.as_object_mut() {
        root.remove("discord");
        root.remove("webhook");
    }
    let cleared_discord = apply_redacted_config_update(
        &path,
        &on_disk,
        clear_discord_payload,
        &SecretFlags {
            discord_webhook_api: true,
            webhook_url: true,
            ..SecretFlags::default()
        },
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(cleared_discord.config.discord.webhook_api, "");
    assert_eq!(
        cleared_discord.config.discord.events,
        vec![String::from("STARTUP")]
    );
    assert_eq!(cleared_discord.config.webhook.url, "");
    assert_eq!(
        cleared_discord.config.webhook.events,
        vec![String::from("STREAM_UP")]
    );
    assert!(!cleared_discord.redacted.secrets_set.discord_webhook_api);
    assert!(!cleared_discord.redacted.secrets_set.webhook_url);

    // Omitted "web_ui" + clear_secrets.web_ui_password_hash = true fails validation when enabled=true.
    let before_invalid = fs::read(&path).unwrap();
    let mut clear_webui_payload = redacted_config_view(&cleared_discord.config)
        .unwrap()
        .config;
    if let Some(root) = clear_webui_payload.as_object_mut() {
        root.remove("web_ui");
    }
    let err = apply_redacted_config_update(
        &path,
        &on_disk,
        clear_webui_payload,
        &SecretFlags {
            web_ui_password_hash: true,
            ..SecretFlags::default()
        },
        |_| Ok(()),
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::Validation(_)));
    assert_eq!(fs::read(&path).unwrap(), before_invalid);
}

#[test]
fn validate_config_allows_blank_or_placeholder_username_only_when_web_ui_enabled() {
    for username in ["", "   ", "your-twitch-username", "YOUR-TWITCH-USERNAME"] {
        let disabled = ConfigFile {
            username: String::from(username),
            ..ConfigFile::default()
        };
        let err = validate_config(&disabled).unwrap_err();
        assert!(
            matches!(
                err,
                ConfigError::Validation(ref msg)
                    if msg == "config.username must be set to a Twitch username"
            ),
            "unexpected error for {username:?}: {err:?}"
        );

        let enabled = ConfigFile {
            username: String::from(username),
            web_ui: WebUiConfig {
                enabled: true,
                password_hash: String::from("$pbkdf2-sha256$i=100000$salt$hash"),
                ..WebUiConfig::default()
            },
            ..ConfigFile::default()
        };
        validate_config(&enabled).unwrap();

        // Enabling Web UI without a password hash must still fail validation.
        let missing_password = ConfigFile {
            username: String::from(username),
            web_ui: WebUiConfig {
                enabled: true,
                ..WebUiConfig::default()
            },
            ..ConfigFile::default()
        };
        assert!(validate_config(&missing_password).is_err());
    }
}

fn sample_promotable_config() -> ConfigFile {
    let mut cfg = ConfigFile {
        username: String::from("Alice"),
        streamers: vec![String::from("bob")],
        proxy: ProxySetting::from_setting("http://127.0.0.1:8080"),
        discord: DiscordConfig {
            webhook_api: String::from("https://discord.com/api/webhooks/1/secret"),
            events: vec![String::from("STARTUP")],
        },
        webhook: WebhookConfig {
            url: String::from("https://hooks.example.com/1"),
            events: vec![String::from("STREAM_UP")],
        },
        drop_preferences: DropPreferences {
            campaign_priority: vec![String::from("Rust")],
            ..DropPreferences::default()
        },
        integrity_helper: IntegrityHelperConfig {
            command: vec![std::env::current_exe()
                .unwrap()
                .to_string_lossy()
                .into_owned()],
            ..IntegrityHelperConfig::default()
        },
        track_rewards: true,
        steer_rewards: true,
        web_ui: WebUiConfig {
            enabled: true,
            bind: String::from("127.0.0.1:8787"),
            password_hash: String::from("$pbkdf2$hash"),
            allowed_hosts: vec![String::from("localhost")],
        },
        privacy: PrivacyConfig {
            anonymize_logs: false,
        },
        log_format: LogFormat::Json,
        timezone: Some(String::from("UTC")),
        debug: true,
        debug_deep: true,
        save_logs: true,
        emojis: false,
        show_seconds: true,
        show_username_in_console: true,
        disable_at_in_nickname: true,
        ..ConfigFile::default()
    };
    cfg.streamer_overrides.insert(
        String::from("bob"),
        StreamerSettingsOverride {
            farm_drops: Some(false),
            ..StreamerSettingsOverride::default()
        },
    );
    cfg
}

fn seed_legacy_root_state(work_dir: &Path) {
    fs::create_dir_all(work_dir.join("cookies").join("nested")).unwrap();
    fs::write(work_dir.join("cookies").join("alice.json"), b"cookie-data").unwrap();
    fs::write(
        work_dir.join("cookies").join("nested").join("extra.txt"),
        b"nested-cookie",
    )
    .unwrap();
    fs::write(work_dir.join("session.key"), b"0123456789abcdef").unwrap();
    fs::create_dir_all(work_dir.join("earnings")).unwrap();
    fs::write(
        work_dir.join("earnings").join("2026-12.jsonl"),
        b"{\"points\":10}\n",
    )
    .unwrap();
    for (name, content) in [
        ("streak-cache.json", b"{\"s\":1}".as_slice()),
        ("startup-identity.json", b"{\"id\":2}".as_slice()),
        ("prediction-placements.json", b"{\"p\":3}".as_slice()),
        ("runtime-status.json", b"{\"r\":4}".as_slice()),
    ] {
        fs::write(work_dir.join(name), content).unwrap();
    }
}

fn assert_promoted_state_files(root_paths: &AppPaths, account_paths: &AppPaths) {
    assert_eq!(
        fs::read(account_paths.work_dir.join("cookies").join("alice.json")).unwrap(),
        b"cookie-data"
    );
    assert_eq!(
        fs::read(
            account_paths
                .work_dir
                .join("cookies")
                .join("nested")
                .join("extra.txt")
        )
        .unwrap(),
        b"nested-cookie"
    );
    assert_eq!(
        fs::read(account_paths.work_dir.join("session.key")).unwrap(),
        b"0123456789abcdef"
    );
    assert_eq!(
        fs::read(
            account_paths
                .work_dir
                .join("earnings")
                .join("2026-12.jsonl")
        )
        .unwrap(),
        b"{\"points\":10}\n"
    );
    assert_eq!(
        fs::read(account_paths.work_dir.join("streak-cache.json")).unwrap(),
        b"{\"s\":1}"
    );
    assert_eq!(
        fs::read(account_paths.work_dir.join("startup-identity.json")).unwrap(),
        b"{\"id\":2}"
    );
    assert_eq!(
        fs::read(account_paths.work_dir.join("prediction-placements.json")).unwrap(),
        b"{\"p\":3}"
    );
    assert_eq!(
        fs::read(account_paths.work_dir.join("runtime-status.json")).unwrap(),
        b"{\"r\":4}"
    );
    for old in [
        "cookies",
        "session.key",
        "earnings",
        "streak-cache.json",
        "startup-identity.json",
        "prediction-placements.json",
        "runtime-status.json",
    ] {
        assert!(
            !root_paths.work_dir.join(old).exists(),
            "legacy root state {old} should be removed after promotion"
        );
    }
}

#[test]
fn promote_single_to_multi_account_migrates_state_and_configs_crash_safely() {
    let dir = tempfile::tempdir().unwrap();
    let root_paths = AppPaths {
        work_dir: dir.path().to_path_buf(),
        config_path: dir.path().join("config.json"),
    };

    let original = sample_promotable_config();
    save_config_file(&root_paths.config_path, &original, |_| Ok(())).unwrap();
    let pre_promote_bytes = fs::read(&root_paths.config_path).unwrap();
    seed_legacy_root_state(&root_paths.work_dir);

    let outcome = promote_single_to_multi_account(&root_paths, "main", |_| Ok(())).unwrap();
    assert_eq!(outcome.primary_id, "main");
    assert_eq!(outcome.root_config.accounts, vec!["main"]);
    assert_eq!(outcome.root_config.username, "");
    assert_eq!(outcome.root_config.web_ui, original.web_ui);
    assert_eq!(outcome.root_config.privacy, original.privacy);
    assert_eq!(outcome.root_config.log_format, original.log_format);
    assert_eq!(outcome.root_config.timezone, original.timezone);
    assert!(outcome.root_config.debug);
    assert!(outcome.root_config.debug_deep);
    assert!(outcome.root_config.save_logs);
    assert!(!outcome.root_config.emojis);
    assert!(outcome.root_config.show_seconds);
    assert!(outcome.root_config.show_username_in_console);
    assert!(outcome.root_config.disable_at_in_nickname);

    // Ignored per-account mining keys are reset to defaults in root config.
    let defaults = ConfigFile::default();
    assert!(outcome.root_config.streamers.is_empty());
    assert!(outcome.root_config.streamer_overrides.is_empty());
    assert_eq!(outcome.root_config.proxy, defaults.proxy);
    assert_eq!(outcome.root_config.discord, defaults.discord);
    assert_eq!(outcome.root_config.webhook, defaults.webhook);
    assert_eq!(
        outcome.root_config.drop_preferences,
        defaults.drop_preferences
    );
    assert_eq!(
        outcome.root_config.integrity_helper,
        defaults.integrity_helper
    );
    assert!(!outcome.root_config.track_rewards);
    assert!(!outcome.root_config.steer_rewards);

    // Account config preserves mining settings and disables nested web_ui / accounts.
    assert_eq!(outcome.account_config.username, "Alice");
    assert_eq!(outcome.account_config.streamers, vec!["bob"]);
    assert_eq!(outcome.account_config.proxy, original.proxy);
    assert_eq!(outcome.account_config.discord, original.discord);
    assert_eq!(outcome.account_config.webhook, original.webhook);
    assert!(outcome.account_config.accounts.is_empty());
    assert_eq!(outcome.account_config.web_ui, WebUiConfig::default());

    let account_paths = root_paths.account("main");
    assert_promoted_state_files(&root_paths, &account_paths);
    assert_eq!(
        fs::read(config_backup_path(&root_paths.config_path)).unwrap(),
        pre_promote_bytes
    );

    assert_eq!(
        preview_config(&root_paths.config_path).unwrap().config,
        outcome.root_config
    );
    assert_eq!(
        preview_config(&account_paths.config_path).unwrap().config,
        outcome.account_config
    );

    // Re-promoting an already multi-account config is rejected.
    let err = promote_single_to_multi_account(&root_paths, "second", |_| Ok(())).unwrap_err();
    assert!(matches!(err, ConfigError::Validation(_)));
}

#[test]
fn promote_single_to_multi_account_rejects_invalid_states_and_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let root_paths = AppPaths {
        work_dir: dir.path().to_path_buf(),
        config_path: dir.path().join("config.json"),
    };

    // Placeholder username cannot be promoted.
    save_config_file(
        &root_paths.config_path,
        &ConfigFile {
            web_ui: WebUiConfig {
                enabled: true,
                password_hash: String::from("$pbkdf2$hash"),
                ..WebUiConfig::default()
            },
            ..ConfigFile::default()
        },
        |_| Ok(()),
    )
    .unwrap();
    assert!(promote_single_to_multi_account(&root_paths, "main", |_| Ok(())).is_err());

    // Invalid primary_id is rejected.
    save_config_file(
        &root_paths.config_path,
        &ConfigFile {
            username: String::from("alice"),
            ..ConfigFile::default()
        },
        |_| Ok(()),
    )
    .unwrap();
    assert!(promote_single_to_multi_account(&root_paths, "Bad-Id", |_| Ok(())).is_err());
    assert!(promote_single_to_multi_account(&root_paths, "../escape", |_| Ok(())).is_err());

    // Pre-existing accounts/<primary_id>/config.json is rejected without touching root config.
    let account_cfg_path = root_paths.account("main").config_path;
    fs::create_dir_all(account_cfg_path.parent().unwrap()).unwrap();
    fs::write(&account_cfg_path, b"{}").unwrap();
    let err = promote_single_to_multi_account(&root_paths, "main", |_| Ok(())).unwrap_err();
    assert!(matches!(err, ConfigError::Validation(_)));
    assert_eq!(
        preview_config(&root_paths.config_path)
            .unwrap()
            .config
            .username,
        "alice"
    );
}

#[cfg(unix)]
fn create_dir_symlink(target: &Path, link: &Path) -> bool {
    std::os::unix::fs::symlink(target, link).is_ok()
}

#[cfg(windows)]
fn create_dir_symlink(target: &Path, link: &Path) -> bool {
    std::os::windows::fs::symlink_dir(target, link).is_ok()
}

#[test]
fn promote_and_remove_refuse_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let target_dir = dir.path().join("outside");
    fs::create_dir_all(&target_dir).unwrap();

    let work_dir = dir.path().join("work");
    fs::create_dir_all(work_dir.join("accounts")).unwrap();
    let symlink_account = work_dir.join("accounts").join("main");
    if !create_dir_symlink(&target_dir, &symlink_account) {
        // Windows without Developer Mode / elevation cannot create symlinks in tests.
        return;
    }

    let root_paths = AppPaths {
        work_dir: work_dir.clone(),
        config_path: work_dir.join("config.json"),
    };
    save_config_file(
        &root_paths.config_path,
        &ConfigFile {
            username: String::from("alice"),
            ..ConfigFile::default()
        },
        |_| Ok(()),
    )
    .unwrap();

    let err = promote_single_to_multi_account(&root_paths, "main", |_| Ok(())).unwrap_err();
    assert!(matches!(err, ConfigError::Validation(ref msg) if msg.contains("symlink")));

    let err = remove_account_data_dir(&root_paths, "main").unwrap_err();
    assert!(matches!(err, ConfigError::Validation(ref msg) if msg.contains("symlink")));
    assert!(target_dir.exists());
}

fn sample_scaffold_template() -> ConfigFile {
    let mut template = ConfigFile {
        username: String::from("template_user"),
        accounts: vec![String::from("main")],
        streamers: vec![String::from("s1")],
        streamers_exclude: vec![String::from("s2")],
        watch_priority: vec![String::from("DROPS")],
        drop_preferences: DropPreferences {
            campaign_priority: vec![String::from("Game")],
            ..DropPreferences::default()
        },
        game_priority: vec![String::from("G1")],
        game_exclude: vec![String::from("G2")],
        drop_discovery_games: vec![String::from("G3")],
        streak_discovery_games: vec![String::from("G4")],
        claim_drops_startup: false,
        drop_account_link: DropAccountLink::All,
        followers_order: FollowersOrder::Asc,
        chat_presence: String::from("NEVER"),
        betting_make_predictions: true,
        follow_raid: true,
        farm_drops: false,
        claim_drops: false,
        watch_one_stream_when_drops_active: false,
        claim_moments: false,
        watch_streak_vod_recovery: true,
        community_goals: true,
        notify_device_login: true,
        timezone: Some(String::from("America/New_York")),
        privacy: PrivacyConfig {
            anonymize_logs: false,
        },
        log_format: LogFormat::Json,
        proxy: ProxySetting::from_setting("http://127.0.0.1:9999"),
        discord: DiscordConfig {
            webhook_api: String::from("https://discord.com/api/webhooks/1/secret"),
            events: vec![String::from("STARTUP")],
        },
        webhook: WebhookConfig {
            url: String::from("https://hooks.example.com/1"),
            events: vec![String::from("STREAM_UP")],
        },
        web_ui: WebUiConfig {
            enabled: true,
            password_hash: String::from("$pbkdf2$hash"),
            ..WebUiConfig::default()
        },
        ..ConfigFile::default()
    };
    template.bet.percentage = Some(25);
    template.streamer_overrides.insert(
        String::from("s1"),
        StreamerSettingsOverride {
            claim_moments: Some(false),
            ..StreamerSettingsOverride::default()
        },
    );
    template
}

#[test]
fn scaffold_new_account_config_without_template_and_proxy_validation() {
    let basic = scaffold_new_account_config(None, "  @Alice_1 ", None).unwrap();
    assert_eq!(basic.username, "alice_1");
    assert!(basic.accounts.is_empty());
    assert_eq!(basic.web_ui, WebUiConfig::default());
    assert_eq!(basic.proxy, ProxySetting::default());

    let blank_proxy = scaffold_new_account_config(None, "bob", Some("   ")).unwrap();
    assert_eq!(blank_proxy.proxy, ProxySetting::default());

    assert!(scaffold_new_account_config(None, "your-twitch-username", None).is_err());
    assert!(scaffold_new_account_config(None, "bad-name!", None).is_err());

    for bad_proxy in ["ftp://127.0.0.1:21", "not-a-url", "socks5h://127.0.0.1"] {
        assert!(
            scaffold_new_account_config(None, "dave", Some(bad_proxy)).is_err(),
            "expected bad proxy {bad_proxy:?} to be rejected"
        );
    }
}

#[test]
fn scaffold_new_account_config_copies_template_preferences() {
    let template = sample_scaffold_template();
    let cloned = scaffold_new_account_config(
        Some(&template),
        "https://twitch.tv/Carol_2",
        Some("  socks5h://127.0.0.1:1080 "),
    )
    .unwrap();
    assert_eq!(cloned.username, "carol_2");
    assert!(cloned.accounts.is_empty());
    assert_eq!(cloned.web_ui, WebUiConfig::default());
    assert_eq!(cloned.streamers, template.streamers);
    assert_eq!(cloned.streamers_exclude, template.streamers_exclude);
    assert_eq!(cloned.streamer_overrides, template.streamer_overrides);
    assert_eq!(cloned.watch_priority, template.watch_priority);
    assert_eq!(cloned.drop_preferences, template.drop_preferences);
    assert_eq!(cloned.game_priority, template.game_priority);
    assert_eq!(cloned.game_exclude, template.game_exclude);
    assert_eq!(cloned.drop_discovery_games, template.drop_discovery_games);
    assert_eq!(
        cloned.streak_discovery_games,
        template.streak_discovery_games
    );
    assert_eq!(cloned.claim_drops_startup, template.claim_drops_startup);
    assert_eq!(cloned.drop_account_link, template.drop_account_link);
    assert_eq!(cloned.followers_order, template.followers_order);
    assert_eq!(cloned.chat_presence, template.chat_presence);
    assert_eq!(cloned.bet, template.bet);
    assert_eq!(
        cloned.betting_make_predictions,
        template.betting_make_predictions
    );
    assert_eq!(cloned.follow_raid, template.follow_raid);
    assert_eq!(cloned.farm_drops, template.farm_drops);
    assert_eq!(cloned.claim_drops, template.claim_drops);
    assert_eq!(
        cloned.watch_one_stream_when_drops_active,
        template.watch_one_stream_when_drops_active
    );
    assert_eq!(cloned.claim_moments, template.claim_moments);
    assert_eq!(
        cloned.watch_streak_vod_recovery,
        template.watch_streak_vod_recovery
    );
    assert_eq!(cloned.community_goals, template.community_goals);
    assert_eq!(cloned.notify_device_login, template.notify_device_login);
    assert_eq!(cloned.timezone, template.timezone);
    assert_eq!(cloned.privacy, template.privacy);
    assert_eq!(cloned.log_format, template.log_format);
    assert_eq!(
        cloned.proxy,
        ProxySetting::from_setting("socks5h://127.0.0.1:1080")
    );
    assert_eq!(cloned.discord, DiscordConfig::default());
    assert_eq!(cloned.webhook, WebhookConfig::default());
}

#[test]
fn remove_account_data_dir_removes_isolated_dir_and_refuses_invalid_ids() {
    let dir = tempfile::tempdir().unwrap();
    let root_paths = AppPaths {
        work_dir: dir.path().to_path_buf(),
        config_path: dir.path().join("config.json"),
    };

    // Absent directory is a no-op Ok(()).
    remove_account_data_dir(&root_paths, "alt_1").unwrap();

    // Removes populated isolated account directory without touching siblings.
    let alt_dir = root_paths.account("alt_1").work_dir;
    let main_dir = root_paths.account("main").work_dir;
    fs::create_dir_all(alt_dir.join("cookies")).unwrap();
    fs::write(alt_dir.join("cookies").join("alt.json"), b"secret").unwrap();
    fs::create_dir_all(&main_dir).unwrap();
    fs::write(main_dir.join("config.json"), b"{}").unwrap();

    remove_account_data_dir(&root_paths, "alt_1").unwrap();
    assert!(!alt_dir.exists());
    assert!(main_dir.join("config.json").exists());

    // Invalid account IDs are refused.
    for bad_id in [
        "",
        "Bad-Id",
        "../main",
        "a/b",
        "waytoolongaccountidentifier1",
    ] {
        let err = remove_account_data_dir(&root_paths, bad_id).unwrap_err();
        assert!(matches!(err, ConfigError::Validation(_)));
    }
}

fn sample_frozen_config() -> ConfigFile {
    let exe_path = std::env::current_exe()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    ConfigFile {
        username: String::new(),
        accounts: vec![String::from("main")],
        integrity_helper: IntegrityHelperConfig {
            command: vec![exe_path],
            timeout_seconds: 45,
            min_interval_minutes: 20,
        },
        web_ui: WebUiConfig {
            enabled: true,
            bind: String::from("127.0.0.1:8787"),
            password_hash: String::from("pbkdf2$secret-hash"),
            allowed_hosts: vec![String::from("localhost")],
        },
        ..ConfigFile::default()
    }
}

#[test]
fn apply_redacted_config_update_allows_omitted_or_null_frozen_fields() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let on_disk = sample_frozen_config();
    save_config_file(&path, &on_disk, |_| Ok(())).unwrap();
    let initial_bytes = fs::read(&path).unwrap();

    // Omitted or null frozen fields are populated from existing and succeed.
    let mut partial = redacted_config_view(&on_disk).unwrap().config;
    if let Some(root) = partial.as_object_mut() {
        root.remove("integrity_helper");
        root.insert(String::from("web_ui"), Value::Null);
        root.remove("accounts");
        root.insert(String::from("username"), Value::Null);
    }
    partial["emojis"] = json!(!on_disk.emojis);
    let outcome = apply_redacted_config_update(
        &path,
        &on_disk,
        partial,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(outcome.config.integrity_helper, on_disk.integrity_helper);
    assert_eq!(outcome.config.web_ui, on_disk.web_ui);
    assert_eq!(outcome.config.accounts, on_disk.accounts);
    assert_eq!(outcome.config.username, on_disk.username);
    assert_ne!(fs::read(&path).unwrap(), initial_bytes);
}

#[test]
fn apply_redacted_config_update_rejects_frozen_field_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let on_disk = sample_frozen_config();
    save_config_file(&path, &on_disk, |_| Ok(())).unwrap();
    let saved_bytes = fs::read(&path).unwrap();

    let mut cases: Vec<(&str, Value, SecretFlags)> = Vec::new();

    let mut bad_helper = redacted_config_view(&on_disk).unwrap().config;
    bad_helper["integrity_helper"]["timeout_seconds"] = json!(90);
    cases.push((
        "integrity_helper cannot be modified",
        bad_helper,
        SecretFlags::default(),
    ));

    let mut bad_web_ui = redacted_config_view(&on_disk).unwrap().config;
    bad_web_ui["web_ui"]["enabled"] = json!(false);
    cases.push((
        "web_ui cannot be modified",
        bad_web_ui,
        SecretFlags::default(),
    ));

    // Reject any non-empty password_hash (even matching existing, preventing hash-guessing probes).
    let mut hash_probe = redacted_config_view(&on_disk).unwrap().config;
    hash_probe["web_ui"]["password_hash"] = json!("pbkdf2$secret-hash");
    cases.push((
        "web_ui cannot be modified",
        hash_probe,
        SecretFlags::default(),
    ));

    let mut non_string_hash = redacted_config_view(&on_disk).unwrap().config;
    non_string_hash["web_ui"]["password_hash"] = json!(1234);
    cases.push((
        "web_ui cannot be modified",
        non_string_hash,
        SecretFlags::default(),
    ));

    cases.push((
        "web_ui.password_hash cannot be cleared from the Web UI",
        redacted_config_view(&on_disk).unwrap().config,
        SecretFlags {
            web_ui_password_hash: true,
            ..SecretFlags::default()
        },
    ));

    let mut bad_accounts = redacted_config_view(&on_disk).unwrap().config;
    bad_accounts["accounts"] = json!(["main", "alt"]);
    cases.push((
        "accounts cannot be modified",
        bad_accounts,
        SecretFlags::default(),
    ));

    let mut bad_username = redacted_config_view(&on_disk).unwrap().config;
    bad_username["username"] = json!("mallory");
    cases.push((
        "username cannot be modified",
        bad_username,
        SecretFlags::default(),
    ));

    for (expected_substr, payload, flags) in cases {
        let err =
            apply_redacted_config_update(&path, &on_disk, payload, &flags, |_| Ok(())).unwrap_err();
        assert!(
            matches!(err, ConfigError::Validation(ref msg) if msg.contains(expected_substr)),
            "expected {expected_substr:?}, got {err:?}"
        );
    }

    assert_eq!(fs::read(&path).unwrap(), saved_bytes);
}

#[test]
fn validate_web_ssrf_blocks_internal_targets_and_allows_public_ones() {
    for empty in ["", "   "] {
        validate_web_webhook_url(empty).unwrap();
        validate_web_proxy_url(empty).unwrap();
    }

    for public_webhook in [
        "https://hooks.example.com/notify",
        "http://webhook.example.org:8080/hook?k=v",
        "https://user:pass@hooks.example.com/notify",
        "https://8.8.8.8/hook",
        "https://[2606:4700:4700::1111]:8443/hook",
    ] {
        validate_web_webhook_url(public_webhook).unwrap_or_else(|err| {
            panic!("expected public webhook {public_webhook} to pass: {err}")
        });
    }

    for public_proxy in [
        "socks5h://proxy.example.com:1080",
        "http://user:pass@8.8.8.8:8080",
        "socks5h://[2606:4700:4700::1111]:1080",
    ] {
        validate_web_proxy_url(public_proxy)
            .unwrap_or_else(|err| panic!("expected public proxy {public_proxy} to pass: {err}"));
    }

    let ssrf_hosts = [
        "127.0.0.1",
        "127.1.2.3",
        "0.0.0.0",
        "10.0.0.1",
        "172.16.0.1",
        "172.31.255.254",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "100.127.255.254",
        "224.0.0.1",
        "255.255.255.255",
        "192.0.0.1",
        "192.0.2.1",
        "198.18.0.1",
        "198.51.100.1",
        "203.0.113.1",
        "240.0.0.1",
        "[::]",
        "[::1]",
        "[fc00::1]",
        "[fd12:3456::1]",
        "[fe80::1]",
        "[fec0::1]",
        "[ff02::1]",
        "[2001:db8::1]",
        "[::ffff:127.0.0.1]",
        "[::127.0.0.1]",
        "localhost",
        "LOCALHOST.",
        "sub.localhost",
        "tailscale-admin",
        "foo.local",
        "foo.internal",
        "foo.localdomain",
        "router.home.arpa",
        "1.0.0.127.in-addr.arpa",
        "nas.lan",
        "box.tailnet.ts.net",
        "2130706433",
        "0x7f000001",
        "0177.0.0.1",
        "127.1",
    ];

    for host in ssrf_hosts {
        let webhook_url = format!("https://{host}/hook");
        assert!(
            validate_web_webhook_url(&webhook_url).is_err(),
            "expected SSRF rejection for webhook {webhook_url}"
        );
        let proxy_url = format!("http://{host}:8080");
        assert!(
            validate_web_proxy_url(&proxy_url).is_err(),
            "expected SSRF rejection for proxy {proxy_url}"
        );
    }

    assert!(validate_web_webhook_url("https://user@127.0.0.1/hook").is_err());
    assert!(validate_web_webhook_url("https://127.0.0.1\\@evil.com/hook").is_err());
    assert!(validate_web_webhook_url("ftp://hooks.example.com/hook").is_err());
}

#[test]
fn apply_redacted_config_update_enforces_ssrf_on_changes_and_preserves_existing_internal_urls() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    let on_disk = ConfigFile {
        username: String::from("alice"),
        proxy: ProxySetting::from_setting("http://127.0.0.1:8080"),
        webhook: WebhookConfig {
            url: String::from("http://127.0.0.1:9000/internal-hook"),
            events: vec![String::from("STARTUP")],
        },
        ..ConfigFile::default()
    };
    save_config_file(&path, &on_disk, |_| Ok(())).unwrap();

    // Editing an unrelated field preserves pre-existing host-edited internal proxy & webhook.url.
    let mut unrelated_edit = redacted_config_view(&on_disk).unwrap().config;
    unrelated_edit["emojis"] = json!(!on_disk.emojis);
    let preserved = apply_redacted_config_update(
        &path,
        &on_disk,
        unrelated_edit,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(preserved.config.proxy, on_disk.proxy);
    assert_eq!(preserved.config.webhook.url, on_disk.webhook.url);

    // Changing webhook.url to a new internal target fails SSRF validation.
    let mut bad_webhook = redacted_config_view(&preserved.config).unwrap().config;
    bad_webhook["webhook"]["url"] = json!("http://169.254.169.254/latest/meta-data/");
    let err = apply_redacted_config_update(
        &path,
        &preserved.config,
        bad_webhook,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::Validation(_)), "{err:?}");

    // Changing proxy to a new internal target fails SSRF validation.
    let mut bad_proxy = redacted_config_view(&preserved.config).unwrap().config;
    bad_proxy["proxy"] = json!("socks5h://100.64.0.1:1080");
    let err = apply_redacted_config_update(
        &path,
        &preserved.config,
        bad_proxy,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap_err();
    assert!(matches!(err, ConfigError::Validation(_)), "{err:?}");

    // Changing webhook.url and proxy to public targets succeeds.
    let mut public_edit = redacted_config_view(&preserved.config).unwrap().config;
    public_edit["webhook"]["url"] = json!("https://hooks.example.com/public");
    public_edit["proxy"] = json!("socks5h://proxy.example.com:1080");
    let updated = apply_redacted_config_update(
        &path,
        &preserved.config,
        public_edit,
        &SecretFlags::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(
        updated.config.webhook.url,
        "https://hooks.example.com/public"
    );
    assert_eq!(
        updated.config.proxy,
        ProxySetting::from_setting("socks5h://proxy.example.com:1080")
    );
}

#[test]
fn config_io_operation_includes_path_operation_and_permission_hint() {
    let path = PathBuf::from("/data/config.json");
    let eperm = io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Operation not permitted (os error 1)",
    );
    let chmod_err = ConfigError::io_operation(SET_PRIVATE_PERMISSIONS_OP, &path, eperm);
    let rendered = chmod_err.to_string();
    assert!(rendered.contains(SET_PRIVATE_PERMISSIONS_OP), "{rendered}");
    assert!(rendered.contains("/data/config.json"), "{rendered}");
    assert!(rendered.contains("UID 65532"), "{rendered}");
    assert!(rendered.contains("POSIX permissions"), "{rendered}");
    assert_eq!(
        chmod_err.io_error().map(io::Error::kind),
        Some(io::ErrorKind::PermissionDenied)
    );

    let read_err = ConfigError::io_operation(
        "reading config file",
        &path,
        io::Error::new(io::ErrorKind::NotFound, "missing"),
    );
    let read_rendered = read_err.to_string();
    assert!(
        read_rendered.contains("reading config file"),
        "{read_rendered}"
    );
    assert!(
        read_rendered.contains("/data/config.json"),
        "{read_rendered}"
    );
    assert!(!read_rendered.contains("UID 65532"), "{read_rendered}");
    assert_eq!(
        read_err.io_error().map(io::Error::kind),
        Some(io::ErrorKind::NotFound)
    );
}

#[test]
fn load_or_create_config_reports_operation_and_path_on_read_io_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let err =
        load_or_create_config(dir.path()).expect_err("reading a directory as config must fail");
    assert!(matches!(err, ConfigError::IoOperation { .. }), "{err:?}");
    let rendered = err.to_string();
    assert!(rendered.contains("reading config file"), "{rendered}");
    assert!(
        rendered.contains(&dir.path().display().to_string()),
        "{rendered}"
    );
    assert!(err.io_error().is_some());
}
