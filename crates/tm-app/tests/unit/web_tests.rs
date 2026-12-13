use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{COOKIE, ORIGIN, SET_COOKIE};
use reqwest::StatusCode;
use serde_json::{json, Value};
use tm_auth::{hash_password_with_iterations, PasswordHash, WEB_PBKDF2_MIN_ITERATIONS};
use tm_config::{
    preview_config, BetConfig, ConfigFile, FilterConditionConfig, ProxySetting,
    StreamerSettingsOverride,
};
use tm_domain::{DropWatchTarget, Game, OffsetDateTime, Stream, Streamer};
use tm_runtime::{spawn_runtime_state, RuntimeHandle, RuntimeState};
use tm_web::{serve, WebBackend, WebEvent, WebServerConfig};
use tokio::sync::{broadcast, oneshot, watch, Notify};

use super::{
    AppWebBackend, AppWebBackendParams, ALLOWED_BET_KEYS, ALLOWED_FILTER_KEYS,
    ALLOWED_OVERRIDE_KEYS,
};
use crate::ledger::{ledger_file_name, utc_month, LedgerRecord, LEDGER_DIR};
use crate::status::{anonymized_key, unix_now_infallible};

const CSRF_HEADER: &str = "x-tm-csrf";

fn sample_password_hash() -> String {
    hash_password_with_iterations(b"web-test-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap()
}

fn write_ledger_records(work_dir: &Path, records: &[LedgerRecord]) {
    use std::io::Write as _;

    let dir = work_dir.join(LEDGER_DIR);
    std::fs::create_dir_all(&dir).unwrap();
    for record in records {
        let (year, month) = utc_month(record.ts).unwrap();
        let path = dir.join(ledger_file_name(year, month));
        let mut line = serde_json::to_string(record).unwrap();
        line.push('\n');
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        file.write_all(line.as_bytes()).unwrap();
    }
}

fn sample_config(password_hash: &str) -> ConfigFile {
    let mut cfg = ConfigFile {
        username: String::from("miner_user"),
        streamers: vec![
            String::from("alice"),
            String::from("bob"),
            String::from("charlie"),
        ],
        proxy: serde_json::from_value(json!("http://proxy.internal:8080")).unwrap(),
        ..ConfigFile::default()
    };
    cfg.discord.webhook_api = String::from("https://discord.com/api/webhooks/123/secret");
    cfg.webhook.url = String::from("https://ntfy.sh/tm-secret");
    cfg.web_ui.enabled = true;
    cfg.web_ui.password_hash = password_hash.to_string();
    cfg
}

fn sample_runtime_state(now: OffsetDateTime) -> RuntimeState {
    let mut state = RuntimeState::from_config(&ConfigFile::default(), now);
    state.streamers = vec![
        Streamer {
            username: String::from("alice"),
            channel_id: String::from("1001"),
            channel_points: 12_500,
            is_online: true,
            last_server_confirmed_points_at: Some(now - Duration::from_secs(30)),
            stream: Some(Stream {
                broadcast_id: String::from("b-alice"),
                game: Some(Game::from_name("Apex Legends")),
                drop_campaign_eligible: Some(true),
                drop_watch_target: Some(DropWatchTarget::new(
                    now + Duration::from_secs(7_200),
                    30,
                    now,
                )),
                watch_streak_missing: true,
                ..Stream::default()
            }),
            ..Streamer::default()
        },
        Streamer {
            username: String::from("bob"),
            channel_id: String::from("1002"),
            channel_points: 4_200,
            is_online: true,
            discovered: true,
            last_context_observed_at: Some(now - Duration::from_secs(45)),
            stream: Some(Stream {
                broadcast_id: String::from("b-bob"),
                game: Some(Game::from_name("Just Chatting")),
                watch_streak_missing: false,
                ..Stream::default()
            }),
            ..Streamer::default()
        },
        Streamer {
            username: String::from("charlie"),
            channel_id: String::from("1003"),
            channel_points: 900,
            is_online: false,
            ..Streamer::default()
        },
    ];
    state
}

async fn start_server(
    backend: Arc<dyn WebBackend>,
    password_hash: &str,
) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let hash = PasswordHash::parse(password_hash).unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (bound_tx, bound_rx) = oneshot::channel();
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let handle = tokio::spawn(async move {
        serve(config, backend, stop_rx, move |addr| {
            let _ = bound_tx.send(addr);
        })
        .await
        .unwrap();
    });
    let addr = bound_rx.await.unwrap();
    (addr, stop_tx, handle)
}

async fn login(client: &reqwest::Client, origin: &str) -> (String, String) {
    let resp = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, origin)
        .json(&json!({ "password": "web-test-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cookie = resp
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let body: Value = resp.json().await.unwrap();
    let csrf = body["csrf"].as_str().unwrap().to_string();
    (cookie, csrf)
}

async fn assert_wake(wake: &Notify) {
    tokio::time::timeout(Duration::from_millis(250), wake.notified())
        .await
        .expect("reload_wake should have been notified");
}

struct SingleHarness {
    _dir: tempfile::TempDir,
    config_path: std::path::PathBuf,
    runtime: RuntimeHandle,
    events_tx: broadcast::Sender<WebEvent>,
    reload_wake: Arc<Notify>,
    origin: String,
    cookie: String,
    csrf: String,
    client: reqwest::Client,
    stop_tx: watch::Sender<bool>,
    server_handle: tokio::task::JoinHandle<()>,
}

impl SingleHarness {
    #[allow(clippy::too_many_lines)]
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let work_dir = dir.path().to_path_buf();
        let config_path = work_dir.join("config.json");
        let pw_hash = sample_password_hash();
        let cfg = sample_config(&pw_hash);
        std::fs::write(&config_path, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();

        let now_unix = unix_now_infallible();
        write_ledger_records(
            &work_dir,
            &[
                LedgerRecord::new(
                    now_unix.saturating_sub(1_800),
                    "1001",
                    "alice",
                    "WATCH",
                    120,
                    Some(12_500),
                    Some(String::from("Apex Legends")),
                ),
                LedgerRecord::new(
                    now_unix.saturating_sub(900),
                    "1001",
                    "alice",
                    "CLAIM",
                    50,
                    Some(12_550),
                    Some(String::from("Apex Legends")),
                ),
                LedgerRecord::new(
                    now_unix.saturating_sub(600),
                    "1002",
                    "bob",
                    "WATCH_STREAK",
                    300,
                    Some(4_200),
                    Some(String::from("Just Chatting")),
                ),
            ],
        );

        let now_dt = OffsetDateTime::from_unix_timestamp(i64::try_from(now_unix).unwrap()).unwrap();
        let runtime = spawn_runtime_state(sample_runtime_state(now_dt));
        let (events_tx, _) = broadcast::channel(64);
        let reload_wake = Arc::new(Notify::new());
        let drops_wake = Arc::new(Notify::new());

        let alice_key = anonymized_key("channel", "1001");
        let bob_key = anonymized_key("channel", "1002");
        let status_provider: Arc<dyn Fn() -> Value + Send + Sync> = Arc::new(move || {
            json!({
                "schema_version": 6,
                "state": "ready",
                "started_at_unix": now_unix.saturating_sub(3600),
                "heartbeat_at_unix": now_unix,
                "version": "0.5.0",
                "tasks": [],
                "counters": {
                    "claims": 2,
                    "bets": 0,
                    "reconnects": 0,
                    "successful_refreshes": 4,
                    "drop_progress": [
                        {
                            "drop_key": "drop-apex-1",
                            "reward_name": "Apex Pack",
                            "campaign_name": "Apex Legends Launch Drops",
                            "current_minutes_watched": 30,
                            "required_minutes_watched": 60,
                            "is_claimed": false,
                            "observed_at_unix": now_unix,
                            "last_progress_increase_unix": now_unix
                        }
                    ]
                },
                "watch_slots": [
                    {
                        "slot": 0,
                        "selected": true,
                        "channel_index": 0,
                        "channel_key": alice_key,
                        "progress": "earning",
                        "selection_reason": "campaign-priority",
                        "last_accepted_watch_unix": now_unix.saturating_sub(30),
                        "last_activity_unix": now_unix.saturating_sub(10),
                        "consecutive_failures": 0
                    },
                    {
                        "slot": 1,
                        "selected": true,
                        "channel_index": 1,
                        "channel_key": bob_key,
                        "progress": "stalled",
                        "selection_reason": "streak",
                        "last_accepted_watch_unix": null,
                        "last_activity_unix": now_unix.saturating_sub(45),
                        "consecutive_failures": 2
                    }
                ]
            })
        });

        let backend = Arc::new(AppWebBackend::single_account(AppWebBackendParams {
            status_provider,
            runtime: runtime.clone(),
            tokio_handle: tokio::runtime::Handle::current(),
            work_dir,
            config_path: config_path.clone(),
            running_config: Arc::new(cfg),
            session_store_encrypted: true,
            events_tx: events_tx.clone(),
            reload_wake: Some(Arc::clone(&reload_wake)),
            drops_wake: Some(drops_wake),
        }));

        let (addr, stop_tx, server_handle) = start_server(backend, &pw_hash).await;
        let client = reqwest::Client::new();
        let origin = format!("http://{addr}");
        let (cookie, csrf) = login(&client, &origin).await;

        Self {
            _dir: dir,
            config_path,
            runtime,
            events_tx,
            reload_wake,
            origin,
            cookie,
            csrf,
            client,
            stop_tx,
            server_handle,
        }
    }

    async fn stop(self) {
        let _ = self.stop_tx.send(true);
        self.server_handle.await.unwrap();
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn single_account_dashboard_earnings_and_slots_flow() {
    let h = SingleHarness::start().await;

    // Push an event before querying /api/dashboard so recent_events is populated
    let _ = h.events_tx.send(WebEvent {
        event: String::from("DropClaim"),
        message: String::from("Claimed Apex Pack"),
        timestamp_unix: unix_now_infallible(),
    });

    let dash_resp = h
        .client
        .get(format!("{}/api/dashboard", h.origin))
        .header(COOKIE, &h.cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(dash_resp.status(), StatusCode::OK);
    let dash_body: Value = dash_resp.json().await.unwrap();
    let dash = &dash_body["dashboard"];
    assert_eq!(dash["multi_account"], false);
    assert_eq!(dash["host"]["session_store_encrypted"], true);
    assert_eq!(dash["host"]["session_store"], "AES-256-GCM");
    assert!(dash["host"]["hostname"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert!(dash["host"]["uptime_seconds"].as_u64().is_some());

    // Plaintext watch_slots resolved via channel_index while status.json keeps anonymized channel_key
    assert!(dash["status"]["watch_slots"][0]["channel_key"]
        .as_str()
        .unwrap()
        .starts_with("channel-"));
    let slots = dash["watch_slots"].as_array().unwrap();
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0]["login"], "alice");
    assert_eq!(slots[0]["selected"], true);
    assert_eq!(slots[0]["pinned"], false);
    assert_eq!(slots[0]["game"], "Apex Legends");
    assert_eq!(slots[0]["progress"], "earning");
    assert_eq!(slots[0]["selection_reason"], "campaign-priority");
    assert_eq!(slots[1]["login"], "bob");
    assert_eq!(slots[1]["progress"], "stalled");
    assert_eq!(slots[1]["consecutive_failures"], 2);

    // Channels resolved with real pts24h, dropActive/dropPct, streak, status, reason
    let channels = dash["channels"].as_array().unwrap();
    assert_eq!(channels.len(), 3);
    assert_eq!(channels[0]["login"], "alice");
    assert_eq!(channels[0]["live"], true);
    assert_eq!(channels[0]["pts24h"], 170);
    assert_eq!(channels[0]["balance"], 12_500);
    assert_eq!(channels[0]["dropActive"], true);
    assert_eq!(channels[0]["dropPct"], 50);
    assert_eq!(channels[0]["streak"], true);
    assert_eq!(channels[0]["status"], "earning");
    assert_eq!(channels[0]["reason"], "campaign-priority");

    assert_eq!(channels[1]["login"], "bob");
    assert_eq!(channels[1]["pts24h"], 300);
    assert_eq!(channels[1]["dropActive"], false);
    assert_eq!(channels[1]["dropPct"], Value::Null);
    assert_eq!(channels[1]["status"], "stalled");

    assert_eq!(channels[2]["login"], "charlie");
    assert_eq!(channels[2]["live"], false);
    assert_eq!(channels[2]["status"], "offline");
    assert_eq!(channels[2]["reason"], "offline");

    // Recent events drained from events_tx
    let recent = dash["recent_events"].as_array().unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0]["event"], "DropClaim");
    assert_eq!(recent[0]["message"], "Claimed Apex Pack");

    // GET /api/earnings?range=24h and invalid range -> 400
    let earn_ok = h
        .client
        .get(format!("{}/api/earnings?range=24h", h.origin))
        .header(COOKIE, &h.cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(earn_ok.status(), StatusCode::OK);
    let earn_json: Value = earn_ok.json().await.unwrap();
    assert_eq!(earn_json["range"], "24h");
    assert_eq!(earn_json["total_points"], 470);
    assert_eq!(earn_json["buckets"].as_array().unwrap().len(), 12);

    let earn_bad = h
        .client
        .get(format!("{}/api/earnings?range=invalid", h.origin))
        .header(COOKIE, &h.cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(earn_bad.status(), StatusCode::BAD_REQUEST);

    // POST /api/slots: swap active resolved slots when unpinned -> [bob, alice]
    let swap_resp = h
        .client
        .post(format!("{}/api/slots", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "action": "swap" }))
        .send()
        .await
        .unwrap();
    assert_eq!(swap_resp.status(), StatusCode::OK);
    let swap_json: Value = swap_resp.json().await.unwrap();
    assert_eq!(swap_json["slot_pins"], json!(["bob", "alice"]));
    assert_eq!(
        h.runtime.manual_slot_pins().await.unwrap(),
        [Some(String::from("bob")), Some(String::from("alice"))]
    );

    // POST /api/slots: explicit pins
    let set_resp = h
        .client
        .post(format!("{}/api/slots", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "slots": ["charlie", null] }))
        .send()
        .await
        .unwrap();
    assert_eq!(set_resp.status(), StatusCode::OK);
    let set_json: Value = set_resp.json().await.unwrap();
    assert_eq!(set_json["slot_pins"], json!(["charlie", null]));
    assert_eq!(set_json["dashboard"]["watch_slots"][0]["pinned"], true);
    assert_eq!(
        set_json["dashboard"]["watch_slots"][0]["pinned_channel"],
        "charlie"
    );

    // POST /api/slots: unknown channel -> 404
    let unknown_slot = h
        .client
        .post(format!("{}/api/slots", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "slots": ["nobody_here", null] }))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown_slot.status(), StatusCode::NOT_FOUND);

    // POST /api/slots: auto clears pins
    let auto_resp = h
        .client
        .post(format!("{}/api/slots", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "action": "auto" }))
        .send()
        .await
        .unwrap();
    assert_eq!(auto_resp.status(), StatusCode::OK);
    assert_eq!(h.runtime.manual_slot_pins().await.unwrap(), [None, None]);

    h.stop().await;
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn single_account_config_secrets_and_channel_crud_flow() {
    let h = SingleHarness::start().await;

    // GET /api/config returns redacted secrets + accurate secrets_set
    let get_cfg = h
        .client
        .get(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(get_cfg.status(), StatusCode::OK);
    let cfg_view: Value = get_cfg.json().await.unwrap();
    assert_eq!(cfg_view["config"]["proxy"], "");
    assert_eq!(cfg_view["config"]["discord"]["webhook_api"], "");
    assert_eq!(cfg_view["config"]["webhook"]["url"], "");
    assert_eq!(cfg_view["config"]["web_ui"]["password_hash"], "");
    assert_eq!(cfg_view["secrets_set"]["proxy"], true);
    assert_eq!(cfg_view["secrets_set"]["discord_webhook_api"], true);
    assert_eq!(cfg_view["secrets_set"]["webhook_url"], true);
    assert_eq!(cfg_view["secrets_set"]["web_ui_password_hash"], true);

    // PUT /api/config: invalid password_hash rejected without modifying disk
    let before_disk = std::fs::read_to_string(&h.config_path).unwrap();
    let mut bad_pw = cfg_view["config"].clone();
    bad_pw["web_ui"]["password_hash"] = json!("not-a-valid-hash");
    let bad_pw_resp = h
        .client
        .put(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "config": bad_pw }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_pw_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        std::fs::read_to_string(&h.config_path).unwrap(),
        before_disk
    );

    // PUT /api/config: invalid timezone rejected without modifying disk
    let mut bad_tz = cfg_view["config"].clone();
    bad_tz["timezone"] = json!("Not/A_Zone");
    let bad_tz_resp = h
        .client
        .put(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "config": bad_tz }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tz_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        std::fs::read_to_string(&h.config_path).unwrap(),
        before_disk
    );

    // PUT /api/config: preserves untouched secrets, clears explicit clear_secrets, triggers reload_wake, returns live_keys/restart_keys
    let mut updated = cfg_view["config"].clone();
    updated["farm_drops"] = json!(false);
    updated["timezone"] = json!("Europe/Athens");
    let put_ok = h
        .client
        .put(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({
            "config": updated,
            "clear_secrets": { "proxy": true }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_ok.status(), StatusCode::OK);
    let put_json: Value = put_ok.json().await.unwrap();
    assert_eq!(put_json["ok"], true);
    assert_eq!(put_json["secrets_set"]["proxy"], false);
    assert_eq!(put_json["secrets_set"]["discord_webhook_api"], true);
    assert_eq!(put_json["secrets_set"]["webhook_url"], true);
    assert_eq!(put_json["secrets_set"]["web_ui_password_hash"], true);
    let live_keys = put_json["live_keys"].as_array().unwrap();
    let restart_keys = put_json["restart_keys"].as_array().unwrap();
    assert!(live_keys.iter().any(|k| k == "farm_drops"));
    assert!(restart_keys.iter().any(|k| k == "timezone"));
    assert!(restart_keys.iter().any(|k| k == "proxy"));
    assert_wake(&h.reload_wake).await;

    let saved = preview_config(&h.config_path).unwrap().config;
    assert_eq!(saved.proxy, ProxySetting::default());
    assert_eq!(
        saved.discord.webhook_api,
        "https://discord.com/api/webhooks/123/secret"
    );
    assert_eq!(saved.timezone.as_deref(), Some("Europe/Athens"));

    // POST /api/channels: full Twitch URL and bare login
    let add_url = h
        .client
        .post(format!("{}/api/channels", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "input": "https://www.twitch.tv/Shroud?ref=home" }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_url.status(), StatusCode::CREATED);
    let add_url_json: Value = add_url.json().await.unwrap();
    assert_eq!(add_url_json["login"], "shroud");
    assert_wake(&h.reload_wake).await;

    let add_bare = h
        .client
        .post(format!("{}/api/channels", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "login": "tarik" }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_bare.status(), StatusCode::CREATED);
    assert_wake(&h.reload_wake).await;

    // Duplicate -> 409
    let add_dup = h
        .client
        .post(format!("{}/api/channels", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "login": "SHROUD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_dup.status(), StatusCode::CONFLICT);

    // PUT /api/channels/shroud/override: persists & clears default override
    let ov_set = h
        .client
        .put(format!("{}/api/channels/shroud/override", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "farm_drops": false, "points_limit": 25_000 }))
        .send()
        .await
        .unwrap();
    assert_eq!(ov_set.status(), StatusCode::OK);
    assert_wake(&h.reload_wake).await;
    let saved = preview_config(&h.config_path).unwrap().config;
    assert_eq!(saved.streamer_overrides["shroud"].farm_drops, Some(false));
    assert_eq!(
        saved.streamer_overrides["shroud"].points_limit,
        Some(25_000)
    );

    // Pin shroud in slot 0 so DELETE verifies pin clearing too
    let pin_resp = h
        .client
        .post(format!("{}/api/slots", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "slots": ["shroud", "alice"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(pin_resp.status(), StatusCode::OK);

    // Clear override to default removes it from streamer_overrides
    let ov_clear = h
        .client
        .put(format!("{}/api/channels/shroud/override", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(ov_clear.status(), StatusCode::OK);
    let ov_clear_json: Value = ov_clear.json().await.unwrap();
    assert_eq!(ov_clear_json["override"], Value::Null);
    assert_wake(&h.reload_wake).await;
    let saved = preview_config(&h.config_path).unwrap().config;
    assert!(!saved.streamer_overrides.contains_key("shroud"));

    // Re-add override and verify DELETE removes both channel, override, and slot pin
    let _ = h
        .client
        .put(format!("{}/api/channels/shroud/override", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "claim_drops": false }))
        .send()
        .await
        .unwrap();
    assert_wake(&h.reload_wake).await;

    let del_resp = h
        .client
        .delete(format!("{}/api/channels/shroud", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);
    assert_wake(&h.reload_wake).await;
    let saved = preview_config(&h.config_path).unwrap().config;
    assert!(!saved.streamers.iter().any(|s| s == "shroud"));
    assert!(!saved.streamer_overrides.contains_key("shroud"));
    assert_eq!(
        h.runtime.manual_slot_pins().await.unwrap(),
        [None, Some(String::from("alice"))]
    );

    // Repeat DELETE -> 404
    let del_again = h
        .client
        .delete(format!("{}/api/channels/shroud", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_again.status(), StatusCode::NOT_FOUND);

    h.stop().await;
}

#[tokio::test]
async fn multi_account_backend_reports_flag_and_returns_503_on_single_account_routes() {
    let pw_hash = sample_password_hash();
    let (events_tx, _) = broadcast::channel(16);
    let backend = Arc::new(AppWebBackend::multi_account(
        Arc::new(|| {
            json!({
                "schema_version": 6,
                "state": "ready",
                "started_at_unix": 1_700_000_000_u64,
                "accounts": [{ "id": "main", "state": "ready", "restarts": 0 }]
            })
        }),
        events_tx.clone(),
    ));
    let (addr, stop_tx, handle) = start_server(backend, &pw_hash).await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, csrf) = login(&client, &origin).await;

    let _ = events_tx.send(WebEvent {
        event: String::from("AccountReady"),
        message: String::from("main ready"),
        timestamp_unix: 1_700_000_010,
    });

    let dash = client
        .get(format!("{origin}/api/dashboard"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(dash.status(), StatusCode::OK);
    let dash_json: Value = dash.json().await.unwrap();
    assert_eq!(dash_json["dashboard"]["multi_account"], true);
    assert_eq!(dash_json["dashboard"]["slot_pins"], json!([null, null]));
    assert_eq!(dash_json["dashboard"]["watch_slots"], json!([]));
    assert_eq!(dash_json["dashboard"]["channels"], json!([]));
    assert_eq!(
        dash_json["dashboard"]["recent_events"][0]["event"],
        "AccountReady"
    );

    for (method, path, body) in [
        ("GET", "/api/earnings?range=24h", None),
        ("GET", "/api/config", None),
        ("POST", "/api/slots", Some(json!({ "action": "auto" }))),
        ("PUT", "/api/config", Some(json!({ "config": {} }))),
        ("POST", "/api/channels", Some(json!({ "login": "alice" }))),
        ("DELETE", "/api/channels/alice", None),
        (
            "PUT",
            "/api/channels/alice/override",
            Some(json!({ "farm_drops": false })),
        ),
    ] {
        let mut req = match method {
            "GET" => client.get(format!("{origin}{path}")),
            "POST" => client.post(format!("{origin}{path}")),
            "PUT" => client.put(format!("{origin}{path}")),
            "DELETE" => client.delete(format!("{origin}{path}")),
            _ => unreachable!(),
        }
        .header(COOKIE, &cookie);
        if method != "GET" {
            req = req.header(ORIGIN, &origin).header(CSRF_HEADER, &csrf);
        }
        if let Some(payload) = body {
            req = req.json(&payload);
        }
        let resp = req.send().await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{method} {path} should return 503 in multi-account mode"
        );
    }

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn recent_events_ring_buffer_caps_at_50_and_handles_lagged() {
    let (events_tx, _) = broadcast::channel(8);
    let backend = Arc::new(AppWebBackend::multi_account(
        Arc::new(|| json!({ "state": "ready" })),
        events_tx.clone(),
    ));

    // Send 75 events over an 8-slot broadcast channel so the receiver lags and overflows ring cap (50)
    for i in 0..75_u64 {
        let _ = events_tx.send(WebEvent {
            event: String::from("Tick"),
            message: format!("event-{i}"),
            timestamp_unix: 1_700_000_000 + i,
        });
    }

    let backend_clone = Arc::clone(&backend);
    let dash = tokio::task::spawn_blocking(move || backend_clone.dashboard_json())
        .await
        .unwrap();
    let recent = dash["recent_events"].as_array().unwrap();
    assert!(!recent.is_empty());
    assert!(recent.len() <= 50);
    assert_eq!(recent[0]["message"], "event-74");

    // Push 60 more in small batches so ring buffer hits exact cap=50 without lagging
    for i in 100..160_u64 {
        let _ = events_tx.send(WebEvent {
            event: String::from("Tick"),
            message: format!("event-{i}"),
            timestamp_unix: 1_700_000_000 + i,
        });
        let b = Arc::clone(&backend);
        let _ = tokio::task::spawn_blocking(move || b.dashboard_json())
            .await
            .unwrap();
    }

    let dash2 = tokio::task::spawn_blocking(move || backend.dashboard_json())
        .await
        .unwrap();
    let recent2 = dash2["recent_events"].as_array().unwrap();
    assert_eq!(recent2.len(), 50);
    assert_eq!(recent2[0]["message"], "event-159");
    assert_eq!(recent2[49]["message"], "event-110");
}

#[test]
fn override_allowlist_constants_match_serialized_schema_defaults() {
    fn sorted_serialized_keys<T: serde::Serialize>(value: T) -> Vec<String> {
        let mut keys = serde_json::to_value(value)
            .unwrap()
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    fn sorted_const(keys: &[&str]) -> Vec<String> {
        let mut out = keys.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        out.sort();
        out
    }

    assert_eq!(
        sorted_serialized_keys(StreamerSettingsOverride::default()),
        sorted_const(ALLOWED_OVERRIDE_KEYS)
    );
    assert_eq!(
        sorted_serialized_keys(BetConfig::default()),
        sorted_const(ALLOWED_BET_KEYS)
    );
    assert_eq!(
        sorted_serialized_keys(FilterConditionConfig::default()),
        sorted_const(ALLOWED_FILTER_KEYS)
    );
}

#[tokio::test]
async fn repeated_config_saves_diff_live_keys_against_disk_and_restart_keys_against_running() {
    let h = SingleHarness::start().await;

    let get_cfg = h
        .client
        .get(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .send()
        .await
        .unwrap();
    let cfg_view: Value = get_cfg.json().await.unwrap();

    // Save 1: change live key `farm_drops` and restart key `timezone`.
    let mut save1 = cfg_view["config"].clone();
    save1["farm_drops"] = json!(false);
    save1["timezone"] = json!("Europe/Athens");
    let resp1 = h
        .client
        .put(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "config": save1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    let body1: Value = resp1.json().await.unwrap();
    let live1 = body1["live_keys"].as_array().unwrap();
    let restart1 = body1["restart_keys"].as_array().unwrap();
    assert!(live1.iter().any(|k| k == "farm_drops"));
    assert!(restart1.iter().any(|k| k == "timezone"));
    assert_wake(&h.reload_wake).await;

    // Save 2: change live key `emojis`, keeping `farm_drops` and `timezone` as saved in Save 1.
    let mut save2 = body1["config"].clone();
    let current_emojis = save2["emojis"].as_bool().unwrap();
    save2["emojis"] = json!(!current_emojis);
    let resp2 = h
        .client
        .put(format!("{}/api/config", h.origin))
        .header(COOKIE, &h.cookie)
        .header(ORIGIN, &h.origin)
        .header(CSRF_HEADER, &h.csrf)
        .json(&json!({ "config": save2 }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let body2: Value = resp2.json().await.unwrap();
    let live2 = body2["live_keys"].as_array().unwrap();
    let restart2 = body2["restart_keys"].as_array().unwrap();
    assert!(live2.iter().any(|k| k == "emojis"));
    assert!(
        !live2.iter().any(|k| k == "farm_drops"),
        "live_keys should not repeat keys changed in earlier saves: {live2:?}"
    );
    assert!(
        restart2.iter().any(|k| k == "timezone"),
        "restart_keys must remain flagged until process restart: {restart2:?}"
    );
    assert_wake(&h.reload_wake).await;

    h.stop().await;
}

#[tokio::test]
async fn single_account_ledger_cache_hits_within_minute_and_invalidates_on_append() {
    let dir = tempfile::tempdir().unwrap();
    let work_dir = dir.path().to_path_buf();
    let now_unix = 1_793_620_820_u64; // 2026-11-02T12:00:20Z
    write_ledger_records(
        &work_dir,
        &[LedgerRecord::new(
            now_unix - 60,
            "1001",
            "alice",
            "WATCH",
            100,
            None,
            None,
        )],
    );
    let (events_tx, _) = broadcast::channel(8);
    let backend = AppWebBackend::single_account(AppWebBackendParams {
        status_provider: Arc::new(|| json!({ "state": "ready" })),
        runtime: spawn_runtime_state(RuntimeState::from_config(
            &ConfigFile::default(),
            OffsetDateTime::from_unix_timestamp(i64::try_from(now_unix).unwrap()).unwrap(),
        )),
        tokio_handle: tokio::runtime::Handle::current(),
        work_dir: work_dir.clone(),
        config_path: work_dir.join("config.json"),
        running_config: Arc::new(ConfigFile::default()),
        session_store_encrypted: true,
        events_tx,
        reload_wake: None,
        drops_wake: None,
    });
    let single = backend.single.as_ref().unwrap();

    let first_pts = single.cached_channel_points_24h(now_unix);
    let second_pts = single.cached_channel_points_24h(now_unix + 5);
    assert!(Arc::ptr_eq(&first_pts, &second_pts));
    assert_eq!(first_pts.get("alice"), Some(&100));

    let first_series = single.cached_earnings_series_json("24h", now_unix).unwrap();
    let second_series = single
        .cached_earnings_series_json("24h", now_unix + 5)
        .unwrap();
    assert_eq!(first_series["total_points"], 100);
    assert_eq!(second_series["total_points"], 100);

    // Appending a new record changes file len/mtime and immediately invalidates both caches.
    write_ledger_records(
        &work_dir,
        &[LedgerRecord::new(
            now_unix + 5,
            "1001",
            "alice",
            "CLAIM",
            50,
            None,
            None,
        )],
    );
    let third_pts = single.cached_channel_points_24h(now_unix + 5);
    assert!(!Arc::ptr_eq(&first_pts, &third_pts));
    assert_eq!(third_pts.get("alice"), Some(&150));

    let third_series = single
        .cached_earnings_series_json("24h", now_unix + 5)
        .unwrap();
    assert_eq!(third_series["total_points"], 150);
}

#[tokio::test]
async fn repeated_config_saves_preserve_newly_saved_secrets_and_report_restart_keys() {
    let dir = tempfile::tempdir().unwrap();
    let work_dir = dir.path().to_path_buf();
    let config_path = work_dir.join("config.json");
    let initial = ConfigFile {
        username: String::from("tester"),
        streamers: vec![String::from("alpha")],
        ..ConfigFile::default()
    };
    tm_config::save_config_file(&config_path, &initial, super::validate_web_saved_config).unwrap();

    let (events_tx, _) = broadcast::channel(8);
    let backend = AppWebBackend::single_account(AppWebBackendParams {
        status_provider: Arc::new(|| json!({ "state": "ready" })),
        runtime: spawn_runtime_state(RuntimeState::from_config(
            &initial,
            OffsetDateTime::UNIX_EPOCH,
        )),
        tokio_handle: tokio::runtime::Handle::current(),
        work_dir,
        config_path: config_path.clone(),
        running_config: Arc::new(initial.clone()),
        session_store_encrypted: true,
        events_tx,
        reload_wake: None,
        drops_wake: None,
    });

    // Save 1: set both a live secret (discord webhook) and a restart-required secret (proxy).
    let mut first = backend.get_config_json().unwrap()["config"].clone();
    first["discord"]["webhook_api"] = json!("https://discord.com/api/webhooks/42/live-secret");
    first["proxy"] = json!("http://127.0.0.1:8888");
    let res1 = backend
        .update_config_json(json!({ "config": first }))
        .unwrap();
    assert_eq!(res1["secrets_set"]["discord_webhook_api"], true);
    assert_eq!(res1["secrets_set"]["proxy"], true);
    assert!(res1["restart_keys"]
        .as_array()
        .unwrap()
        .iter()
        .any(|k| k == "proxy"));

    // Save 2 (before restart): toggle a live setting with redacted secrets omitted/empty.
    let mut second = backend.get_config_json().unwrap()["config"].clone();
    second["claim_moments"] = json!(!second["claim_moments"].as_bool().unwrap_or(false));
    let res2 = backend
        .update_config_json(json!({ "config": second }))
        .unwrap();
    assert_eq!(res2["secrets_set"]["discord_webhook_api"], true);
    assert_eq!(res2["secrets_set"]["proxy"], true);
    assert!(res2["live_keys"]
        .as_array()
        .unwrap()
        .iter()
        .any(|k| k == "claim_moments"));
    assert!(res2["restart_keys"]
        .as_array()
        .unwrap()
        .iter()
        .any(|k| k == "proxy"));

    // Confirm on-disk config actually retained both newly saved secrets.
    let reloaded = tm_config::preview_config(&config_path).unwrap().config;
    assert_eq!(
        reloaded.discord.webhook_api,
        "https://discord.com/api/webhooks/42/live-secret"
    );
    assert_eq!(
        serde_json::to_value(&reloaded.proxy).unwrap(),
        json!("http://127.0.0.1:8888")
    );
}
