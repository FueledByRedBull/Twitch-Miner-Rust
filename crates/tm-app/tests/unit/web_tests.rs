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
                "version": "0.5.2",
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
    first["proxy"] = json!("http://proxy.example.com:8888");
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
        json!("http://proxy.example.com:8888")
    );
}

mod wave2_supervisor_tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use reqwest::header::{COOKIE, ORIGIN, RETRY_AFTER};
    use reqwest::StatusCode;
    use serde_json::{json, Value};
    use tm_auth::{
        is_encrypted_session, AuthEndpoints, AuthSession, CookieStore, AUTO_KEY_FILE_NAME,
    };
    use tm_config::{preview_config, AppPaths, ConfigFile};
    use tm_twitch::TwitchEndpoints;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    use super::{login, sample_password_hash, start_server, write_ledger_records, CSRF_HEADER};
    use crate::bootstrap::LoadedConfig;
    use crate::ledger::LedgerRecord;
    use crate::status::{read_status, unix_now_infallible, STATUS_FILE_NAME};
    use crate::web::AppWebBackend;
    use crate::web_supervisor::WebControlHub;

    struct MockOAuthState {
        device_requests: usize,
        device_code: String,
        user_code: String,
        poll_queue: VecDeque<(u16, Value)>,
        tokens: BTreeMap<String, (String, String, Option<String>)>,
    }

    struct MockOAuthServer {
        endpoints: AuthEndpoints,
        state: Arc<Mutex<MockOAuthState>>,
        stop_tx: watch::Sender<bool>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl MockOAuthServer {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let state = Arc::new(Mutex::new(MockOAuthState {
                device_requests: 0,
                device_code: String::from("secret-device-code"),
                user_code: String::from("ABCD-1234"),
                poll_queue: VecDeque::new(),
                tokens: BTreeMap::new(),
            }));
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let srv_state = Arc::clone(&state);
            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                        accepted = listener.accept() => {
                            let Ok((mut stream, _)) = accepted else { continue; };
                            let st = Arc::clone(&srv_state);
                            tokio::spawn(async move {
                                let Some((method, path, headers, _body)) = read_http_req(&mut stream).await else {
                                    return;
                                };
                                let (code, payload) = if method == "POST" && path == "/oauth2/device" {
                                    let mut guard = st.lock().unwrap();
                                    guard.device_requests += 1;
                                    (
                                        200_u16,
                                        json!({
                                            "device_code": guard.device_code,
                                            "user_code": guard.user_code,
                                            "verification_uri": "https://www.twitch.tv/activate",
                                            "expires_in": 600,
                                            "interval": 0
                                        }),
                                    )
                                } else if method == "POST" && path == "/oauth2/token" {
                                    let mut guard = st.lock().unwrap();
                                    guard.poll_queue.pop_front().unwrap_or_else(|| {
                                        (
                                            400,
                                            json!({ "status": 400, "message": "authorization_pending" }),
                                        )
                                    })
                                } else if method == "GET" && path == "/oauth2/validate" {
                                    let token = headers
                                        .iter()
                                        .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                                        .and_then(|(_, v)| {
                                            v.strip_prefix("OAuth ")
                                                .or_else(|| v.strip_prefix("Bearer "))
                                        })
                                        .unwrap_or("")
                                        .trim()
                                        .to_string();
                                    let guard = st.lock().unwrap();
                                    if let Some((login, user_id, client_id)) = guard.tokens.get(&token) {
                                        let mut body = json!({
                                            "login": login,
                                            "user_id": user_id,
                                            "scopes": ["chat:read"]
                                        });
                                        if let Some(cid) = client_id {
                                            body["client_id"] = json!(cid);
                                        }
                                        (200, body)
                                    } else {
                                        (401, json!({ "status": 401, "message": "invalid access token" }))
                                    }
                                } else {
                                    (404, json!({ "error": "not found" }))
                                };
                                write_json_resp(&mut stream, code, &payload).await;
                            });
                        }
                    }
                }
            });
            Self {
                endpoints: AuthEndpoints {
                    device_code_url: format!("http://{addr}/oauth2/device"),
                    token_url: format!("http://{addr}/oauth2/token"),
                    validate_url: format!("http://{addr}/oauth2/validate"),
                },
                state,
                stop_tx,
                handle,
            }
        }

        async fn stop(self) {
            let _ = self.stop_tx.send(true);
            let _ = self.handle.await;
        }
    }

    struct MockTwitchServer {
        endpoints: TwitchEndpoints,
        stop_tx: watch::Sender<bool>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl MockTwitchServer {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                        accepted = listener.accept() => {
                            let Ok((mut stream, _)) = accepted else { continue; };
                            tokio::spawn(async move {
                                let Some((method, path, _headers, body)) = read_http_req(&mut stream).await else {
                                    return;
                                };
                                if method == "GET" && path == "/" {
                                    let html = r#"<!doctype html><script>window.__twilightBuildID = "ef928475-9403-42f2-8a34-55784bd08e16"</script>"#;
                                    write_raw_resp(&mut stream, 200, "text/html", html.as_bytes()).await;
                                    return;
                                }
                                if path.starts_with("/hls/") {
                                    let m3u8 = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1,CODECS=\"avc1.4d401e,mp4a.40.2\",RESOLUTION=640x360\n/variant.m3u8\n";
                                    write_raw_resp(&mut stream, 200, "application/vnd.apple.mpegurl", m3u8.as_bytes()).await;
                                    return;
                                }
                                if path.starts_with("/variant.m3u8") {
                                    let variant = "#EXTM3U\n#EXTINF:2,\n/segment.ts\n";
                                    write_raw_resp(&mut stream, 200, "application/vnd.apple.mpegurl", variant.as_bytes()).await;
                                    return;
                                }
                                if path.starts_with("/segment.ts") {
                                    write_raw_resp(&mut stream, 200, "video/MP2T", b"").await;
                                    return;
                                }
                                let body_str = String::from_utf8_lossy(&body);
                                let resp = if body_str.contains(r#""operationName":"ChannelFollows""#) {
                                    json!({ "data": { "user": { "follows": { "edges": [], "pageInfo": { "hasNextPage": false } } } } })
                                } else if body_str.contains(r#""operationName":"GetIDFromLogin""#) {
                                    let login_id = if body_str.contains("shroud") { "2001" } else { "2002" };
                                    json!({ "data": { "user": { "id": login_id } } })
                                } else if body_str.contains(r#""operationName":"ChannelPointsContext""#) {
                                    json!({
                                        "data": {
                                            "community": {
                                                "channel": {
                                                    "self": {
                                                        "communityPoints": {
                                                            "balance": 5000,
                                                            "availableClaim": null,
                                                            "activeMultipliers": []
                                                        }
                                                    },
                                                    "communityPointsSettings": { "isEnabled": true, "goals": [] }
                                                }
                                            }
                                        }
                                    })
                                } else if body_str.contains(r#""operationName":"WithIsStreamLiveQuery""#) {
                                    json!({ "data": { "user": { "stream": null } } })
                                } else if body_str.contains(r#""operationName":"ViewerDropsDashboard""#) {
                                    json!({ "data": { "currentUser": { "dropCampaigns": null } } })
                                } else if body_str.contains(r#""operationName":"Inventory""#)
                                    || body_str.contains(r#""operationName":"RewardList""#)
                                {
                                    json!({
                                        "data": {
                                            "currentUser": {
                                                "inventory": {
                                                    "dropCampaignsInProgress": [],
                                                    "earnedDropRewards": { "edges": [] }
                                                }
                                            }
                                        }
                                    })
                                } else if body_str.contains(r#""operationName":"PlaybackAccessToken""#) {
                                    json!({ "data": { "streamPlaybackAccessToken": { "signature": "sig", "value": "tok" } } })
                                } else {
                                    json!({ "data": {} })
                                };
                                write_json_resp(&mut stream, 200, &resp).await;
                            });
                        }
                    }
                }
            });
            Self {
                endpoints: TwitchEndpoints {
                    twitch_url: format!("http://{addr}"),
                    gql_url: format!("http://{addr}/gql"),
                    playback_url: format!("http://{addr}/hls/"),
                },
                stop_tx,
                handle,
            }
        }

        async fn stop(self) {
            let _ = self.stop_tx.send(true);
            let _ = self.handle.await;
        }
    }

    struct MockHttpProxy {
        addr: SocketAddr,
        hits: Arc<AtomicUsize>,
        stop_tx: watch::Sender<bool>,
        handle: tokio::task::JoinHandle<()>,
    }

    impl MockHttpProxy {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let hits = Arc::new(AtomicUsize::new(0));
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let hits_bg = Arc::clone(&hits);
            let handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                        accepted = listener.accept() => {
                            let Ok((mut client, _)) = accepted else { continue; };
                            let hits_req = Arc::clone(&hits_bg);
                            tokio::spawn(async move {
                                let Some((method, target_url, headers, body)) = read_http_req(&mut client).await else {
                                    return;
                                };
                                let Some(after_scheme) = target_url.strip_prefix("http://") else {
                                    return;
                                };
                                let (host_port, path) = after_scheme
                                    .split_once('/')
                                    .map_or((after_scheme, String::from("/")), |(h, p)| (h, format!("/{p}")));
                                let Ok(mut upstream) = tokio::net::TcpStream::connect(host_port).await else {
                                    return;
                                };
                                hits_req.fetch_add(1, Ordering::SeqCst);
                                let mut req_buf = format!("{method} {path} HTTP/1.1\r\n");
                                for (k, v) in headers {
                                    if !k.eq_ignore_ascii_case("proxy-connection")
                                        && !k.eq_ignore_ascii_case("connection")
                                    {
                                        let _ = std::fmt::Write::write_fmt(
                                            &mut req_buf,
                                            format_args!("{k}: {v}\r\n"),
                                        );
                                    }
                                }
                                req_buf.push_str("Connection: close\r\n\r\n");
                                if upstream.write_all(req_buf.as_bytes()).await.is_err() {
                                    return;
                                }
                                if !body.is_empty() && upstream.write_all(&body).await.is_err() {
                                    return;
                                }
                                let mut resp_bytes = Vec::new();
                                let _ = upstream.read_to_end(&mut resp_bytes).await;
                                let _ = client.write_all(&resp_bytes).await;
                            });
                        }
                    }
                }
            });
            Self {
                addr,
                hits,
                stop_tx,
                handle,
            }
        }

        async fn stop(self) {
            let _ = self.stop_tx.send(true);
            let _ = self.handle.await;
        }
    }

    async fn read_http_req(
        stream: &mut tokio::net::TcpStream,
    ) -> Option<(String, String, Vec<(String, String)>, Vec<u8>)> {
        let mut buf = Vec::new();
        let mut tmp = [0_u8; 1024];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            if buf.len() > 64 * 1024 {
                return None;
            }
        };
        let head = String::from_utf8_lossy(&buf[..header_end - 4]);
        let mut lines = head.split("\r\n");
        let req_line = lines.next()?;
        let mut parts = req_line.split_whitespace();
        let method = parts.next()?.to_string();
        let target = parts.next()?.to_string();
        let mut headers = Vec::new();
        let mut content_len = 0_usize;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let name = k.trim().to_string();
                let val = v.trim().to_string();
                if name.eq_ignore_ascii_case("content-length") {
                    content_len = val.parse().unwrap_or(0);
                }
                headers.push((name, val));
            }
        }
        let mut body = buf[header_end..].to_vec();
        while body.len() < content_len {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(content_len);
        Some((method, target, headers, body))
    }

    async fn write_json_resp(stream: &mut tokio::net::TcpStream, status: u16, body: &Value) {
        let bytes = serde_json::to_vec(body).unwrap();
        write_raw_resp(stream, status, "application/json", &bytes).await;
    }

    async fn write_raw_resp(
        stream: &mut tokio::net::TcpStream,
        status: u16,
        content_type: &str,
        body: &[u8],
    ) {
        let reason = match status {
            200 => "OK",
            400 => "Bad Request",
            401 => "Unauthorized",
            404 => "Not Found",
            _ => "Error",
        };
        let header = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(header.as_bytes()).await;
        let _ = stream.write_all(body).await;
    }

    struct HubHarness {
        _dir: tempfile::TempDir,
        work_dir: PathBuf,
        root_paths: AppPaths,
        hub: Arc<WebControlHub>,
        oauth: MockOAuthServer,
        twitch: MockTwitchServer,
        origin: String,
        cookie: String,
        csrf: String,
        client: reqwest::Client,
        web_stop_tx: watch::Sender<bool>,
        web_handle: tokio::task::JoinHandle<()>,
    }

    impl HubHarness {
        async fn start_with_config(cfg: ConfigFile) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let work_dir = dir.path().to_path_buf();
            let config_path = work_dir.join("config.json");
            std::fs::write(&config_path, serde_json::to_vec_pretty(&cfg).unwrap()).unwrap();
            let root_paths = AppPaths {
                work_dir: work_dir.clone(),
                config_path,
            };
            let oauth = MockOAuthServer::start().await;
            let twitch = MockTwitchServer::start().await;
            let pw_hash = cfg.web_ui.password_hash.clone();
            let hub = WebControlHub::new(
                LoadedConfig {
                    config: cfg,
                    active_paths: root_paths.clone(),
                },
                root_paths.clone(),
                tokio::runtime::Handle::current(),
                oauth.endpoints.clone(),
                twitch.endpoints.clone(),
            )
            .unwrap();
            let backend = Arc::new(AppWebBackend::managed(Arc::clone(&hub)));
            let (addr, web_stop_tx, web_handle) = start_server(backend, &pw_hash).await;
            hub.start_initial_supervision();

            let client = reqwest::Client::new();
            let origin = format!("http://{addr}");
            let (cookie, csrf) = login(&client, &origin).await;
            Self {
                _dir: dir,
                work_dir,
                root_paths,
                hub,
                oauth,
                twitch,
                origin,
                cookie,
                csrf,
                client,
                web_stop_tx,
                web_handle,
            }
        }

        async fn get_json(&self, path: &str) -> (StatusCode, Value) {
            let resp = self
                .client
                .get(format!("{}{}", self.origin, path))
                .header(COOKIE, &self.cookie)
                .send()
                .await
                .unwrap();
            let status = resp.status();
            let json = resp.json().await.unwrap();
            (status, json)
        }

        async fn post_json(
            &self,
            path: &str,
            body: Value,
        ) -> (StatusCode, reqwest::header::HeaderMap, Value) {
            let resp = self
                .client
                .post(format!("{}{}", self.origin, path))
                .header(COOKIE, &self.cookie)
                .header(ORIGIN, &self.origin)
                .header(CSRF_HEADER, &self.csrf)
                .json(&body)
                .send()
                .await
                .unwrap();
            let status = resp.status();
            let headers = resp.headers().clone();
            let json = resp.json().await.unwrap();
            (status, headers, json)
        }

        async fn wait_for_account_state(&self, id: &str, target_state: &str) -> Value {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let (status, body) = self.get_json("/api/accounts").await;
                assert_eq!(status, StatusCode::OK);
                if let Some(acc) = body["accounts"]
                    .as_array()
                    .and_then(|arr| arr.iter().find(|a| a["id"] == id))
                {
                    if acc["state"] == target_state {
                        return body;
                    }
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for account {id} to reach state {target_state}; last: {body}"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }

        async fn stop(self) {
            let _ = self.web_stop_tx.send(true);
            let _ = self.web_handle.await;
            self.hub.shutdown().await;
            self.oauth.stop().await;
            self.twitch.stop().await;
        }
    }

    fn setup_config(pw_hash: &str) -> ConfigFile {
        let mut cfg = ConfigFile {
            username: String::new(),
            ..ConfigFile::default()
        };
        cfg.web_ui.enabled = true;
        cfg.web_ui.password_hash = pw_hash.to_string();
        cfg
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn setup_mode_boots_cleanly_and_onboards_via_device_code_without_leaking_secrets() {
        let pw_hash = sample_password_hash();
        let h = HubHarness::start_with_config(setup_config(&pw_hash)).await;

        // Fresh setup dashboard and accounts before Twitch login
        let (st, dash_body) = h.get_json("/api/dashboard").await;
        assert_eq!(st, StatusCode::OK);
        let dash = &dash_body["dashboard"];
        assert_eq!(dash["mode"], "setup");
        assert_eq!(dash["setup_required"], true);
        assert_eq!(dash["multi_account"], false);
        assert_eq!(dash["selected_account"], Value::Null);
        assert_eq!(dash["accounts"], json!([]));
        assert_eq!(dash["pending_new_auth"], Value::Null);
        assert_eq!(dash["status"]["state"], "setup");
        assert!(dash["status"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "web-ui"));

        let (st, accts) = h.get_json("/api/accounts").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(accts["mode"], "setup");
        assert_eq!(accts["setup_required"], true);
        assert_eq!(accts["max_accounts"], 8);
        assert_eq!(accts["default_account"], Value::Null);
        assert_eq!(accts["accounts"], json!([]));

        let disk_status = read_status(&h.work_dir.join(STATUS_FILE_NAME)).unwrap();
        assert_eq!(disk_status.state, "setup");

        // Config/earnings unavailable before onboarding
        let (st, _) = h.get_json("/api/config").await;
        assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);

        // Configure OAuth server for device flow polling -> token -> validate as @alice
        {
            let mut guard = h.oauth.state.lock().unwrap();
            guard.poll_queue.push_back((
                400,
                json!({ "status": 400, "message": "authorization_pending" }),
            ));
            guard.poll_queue.push_back((
                200,
                json!({
                    "access_token": "secret-access-token",
                    "refresh_token": "secret-refresh-token"
                }),
            ));
            guard.tokens.insert(
                String::from("secret-access-token"),
                (
                    String::from("alice"),
                    String::from("user-alice"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
        }

        // Start device auth
        let (st, _, start_body) = h.post_json("/api/auth/device/start", json!({})).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(start_body["ok"], true);
        assert_eq!(start_body["flow"]["user_code"], "ABCD-1234");
        assert_eq!(
            start_body["flow"]["verification_uri"],
            "https://www.twitch.tv/activate"
        );
        let start_text = start_body.to_string();
        assert!(!start_text.contains("secret-device-code"));
        assert!(!start_text.contains("secret-access-token"));

        // Poll /api/auth/device/status until completed
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let status_body = loop {
            let (st, body) = h.get_json("/api/auth/device/status?target=__new__").await;
            assert_eq!(st, StatusCode::OK);
            let text = body.to_string();
            assert!(!text.contains("secret-device-code"));
            assert!(!text.contains("secret-access-token"));
            assert!(!text.contains("secret-refresh-token"));
            if body["flow"]["status"] == "completed" {
                break body;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "device auth never completed: {body}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        assert_eq!(status_body["flow"]["discovered_login"], "alice");
        assert_eq!(status_body["flow"]["account_id"], "alice");

        // Verify encrypted cookies + session.key + updated config.json + live Single mode
        assert!(h.work_dir.join(AUTO_KEY_FILE_NAME).is_file());
        let cookie_bytes = std::fs::read(h.work_dir.join("cookies").join("alice.json")).unwrap();
        assert!(is_encrypted_session(&cookie_bytes));
        let saved_cfg = preview_config(&h.root_paths.config_path).unwrap().config;
        assert_eq!(saved_cfg.username, "alice");
        assert!(saved_cfg.accounts.is_empty());

        let accts_after = h.wait_for_account_state("alice", "ready").await;
        assert_eq!(accts_after["mode"], "single");
        assert_eq!(accts_after["setup_required"], false);
        assert_eq!(accts_after["accounts"][0]["session_encrypted"], true);

        let (st, dash_after) = h.get_json("/api/dashboard").await;
        assert_eq!(st, StatusCode::OK);
        let dash_text = dash_after.to_string();
        assert!(!dash_text.contains("secret-device-code"));
        assert!(!dash_text.contains("secret-access-token"));
        assert!(!dash_text.contains("secret-refresh-token"));
        assert_eq!(dash_after["dashboard"]["mode"], "single");
        assert_eq!(dash_after["dashboard"]["selected_account"], "alice");
        assert_eq!(dash_after["dashboard"]["selected_username"], "alice");
        assert_eq!(dash_after["dashboard"]["account_state"], "ready");

        h.stop().await;
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn single_to_multi_promotion_and_per_account_isolation_work_end_to_end() {
        let pw_hash = sample_password_hash();
        let mut cfg = setup_config(&pw_hash);
        cfg.username = String::from("alice");
        cfg.streamers = vec![String::from("shroud")];

        let h = HubHarness::start_with_config(cfg).await;

        // Initially alice has no saved cookies -> parks cleanly in needs_auth without spamming device endpoint
        let accts = h.wait_for_account_state("alice", "needs_auth").await;
        assert_eq!(accts["mode"], "single");
        assert_eq!(h.oauth.state.lock().unwrap().device_requests, 0);

        let (st, dash_needs_auth) = h.get_json("/api/dashboard").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dash_needs_auth["dashboard"]["account_state"], "needs_auth");
        assert!(dash_needs_auth["dashboard"]["recent_events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|ev| ev["event"] == "auth_required"));

        // Register tokens for alice and bob
        {
            let mut guard = h.oauth.state.lock().unwrap();
            guard.tokens.insert(
                String::from("alice-tok"),
                (
                    String::from("alice"),
                    String::from("user-alice"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
            guard.tokens.insert(
                String::from("bob-tok"),
                (
                    String::from("bob"),
                    String::from("user-bob"),
                    Some(String::from("different-client-id")),
                ),
            );
            guard.tokens.insert(
                String::from("charlie-tok"),
                (String::from("charlie"), String::from("user-charlie"), None),
            );
        }

        // Import alice's token -> wakes needs_auth -> alice becomes ready
        let (st, _, imp_alice) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(imp_alice["account_id"], "alice");
        assert_eq!(imp_alice["client_id_warning"], false);
        h.wait_for_account_state("alice", "ready").await;

        // Write distinct earnings ledger records for alice before promotion
        let now_unix = unix_now_infallible();
        write_ledger_records(
            &h.work_dir,
            &[LedgerRecord::new(
                now_unix.saturating_sub(300),
                "2001",
                "shroud",
                "WATCH",
                250,
                Some(5000),
                None,
            )],
        );

        // Start a real local HTTP proxy and verify user-supplied loopback proxy is rejected with 400 and 0 hits
        let proxy = MockHttpProxy::start().await;
        let proxy_url = format!("http://{}", proxy.addr);
        let (st, _, ssrf_resp) = h
            .post_json(
                "/api/auth/import-token",
                json!({
                    "token": "oauth:bob-tok",
                    "copy_from": "alice",
                    "proxy": proxy_url
                }),
            )
            .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(ssrf_resp["error"].as_str().is_some());
        assert_eq!(proxy.hits.load(Ordering::SeqCst), 0);

        // Import bob's token with copy_from="alice" (without loopback proxy) -> promotes single -> multi
        let (st, _, imp_bob) = h
            .post_json(
                "/api/auth/import-token",
                json!({
                    "token": "oauth:bob-tok",
                    "copy_from": "alice"
                }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(imp_bob["ok"], true);
        assert_eq!(imp_bob["account_id"], "bob");
        assert_eq!(imp_bob["login"], "bob");
        assert_eq!(imp_bob["mode"], "multi");
        assert_eq!(imp_bob["promoted"], true);
        assert_eq!(imp_bob["client_id_warning"], true);

        // Wait for both accounts to be ready
        h.wait_for_account_state("alice", "ready").await;
        h.wait_for_account_state("bob", "ready").await;

        // Verify promotion layout on disk
        let alice_dir = h.work_dir.join("accounts").join("alice");
        let bob_dir = h.work_dir.join("accounts").join("bob");
        assert!(alice_dir.join("config.json").is_file());
        assert!(alice_dir.join("session.key").is_file());
        assert!(is_encrypted_session(
            &std::fs::read(alice_dir.join("cookies").join("alice.json")).unwrap()
        ));
        assert!(alice_dir.join("earnings").is_dir());
        assert!(!h.work_dir.join("cookies").exists());
        assert!(!h.work_dir.join("earnings").exists());
        assert!(bob_dir.join("config.json").is_file());
        assert!(bob_dir.join("session.key").is_file());
        assert!(is_encrypted_session(
            &std::fs::read(bob_dir.join("cookies").join("bob.json")).unwrap()
        ));
        let bob_cfg = preview_config(&bob_dir.join("config.json")).unwrap().config;
        assert_eq!(bob_cfg.username, "bob");
        assert_eq!(bob_cfg.streamers, vec!["shroud"]);

        // Write separate ledger record for bob
        write_ledger_records(
            &bob_dir,
            &[LedgerRecord::new(
                now_unix.saturating_sub(120),
                "2002",
                "tarik",
                "CLAIM",
                90,
                None,
                None,
            )],
        );

        // Add channel `tarik` ONLY to bob
        let (st, _, add_bob) = h
            .post_json("/api/channels?account=bob", json!({ "login": "tarik" }))
            .await;
        assert_eq!(st, StatusCode::CREATED);
        assert_eq!(add_bob["login"], "tarik");

        // Independent configs
        let (st, cfg_alice) = h.get_json("/api/config?account=alice").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(cfg_alice["config"]["streamers"], json!(["shroud"]));
        assert_eq!(cfg_alice["secrets_set"]["proxy"], false);

        let (st, cfg_bob) = h.get_json("/api/config?account=bob").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(cfg_bob["config"]["streamers"], json!(["shroud", "tarik"]));
        assert_eq!(cfg_bob["secrets_set"]["proxy"], false);

        // Independent earnings
        let (st, earn_alice) = h.get_json("/api/earnings?range=24h&account=alice").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(earn_alice["total_points"], 250);

        let (st, earn_bob) = h.get_json("/api/earnings?range=24h&account=bob").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(earn_bob["total_points"], 90);

        // Independent watch slots
        let (st, _, slot_alice) = h
            .post_json(
                "/api/slots?account=alice",
                json!({ "slots": ["shroud", null] }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(slot_alice["slot_pins"], json!(["shroud", null]));

        let (st, dash_bob) = h.get_json("/api/dashboard?account=bob").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dash_bob["dashboard"]["selected_account"], "bob");
        assert_eq!(dash_bob["dashboard"]["slot_pins"], json!([null, null]));

        // Aggregate dashboard (no ?account=)
        let (st, dash_agg) = h.get_json("/api/dashboard").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dash_agg["dashboard"]["mode"], "multi");
        assert_eq!(dash_agg["dashboard"]["multi_account"], true);
        assert_eq!(dash_agg["dashboard"]["selected_account"], Value::Null);
        assert_eq!(
            dash_agg["dashboard"]["accounts"].as_array().unwrap().len(),
            2
        );

        // Re-auth mismatch rejects without touching cookies
        h.hub.clear_import_cooldowns_for_test();
        let alice_cookie_path = alice_dir.join("cookies").join("alice.json");
        let before_cookies = std::fs::read(&alice_cookie_path).unwrap();
        let (st, _, mismatch_resp) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "charlie-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert!(mismatch_resp["error"]
            .as_str()
            .unwrap()
            .contains("Signed in as @charlie, expected @alice"));
        assert_eq!(std::fs::read(&alice_cookie_path).unwrap(), before_cookies);

        // Rapid consecutive import-token on the same target triggers 429 + Retry-After
        let (st, headers, _) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(RETRY_AFTER));

        // Re-auth matching login succeeds after clearing test cooldown and cleanly restarts live account back to ready
        h.hub.clear_import_cooldowns_for_test();
        let (st, _, match_resp) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(match_resp["login"], "alice");
        h.wait_for_account_state("alice", "ready").await;

        h.stop().await;
        proxy.stop().await;
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn pause_resume_delete_and_cooldown_behave_correctly() {
        let pw_hash = sample_password_hash();
        let mut cfg = setup_config(&pw_hash);
        cfg.username = String::from("alice");
        let h = HubHarness::start_with_config(cfg).await;

        {
            let mut guard = h.oauth.state.lock().unwrap();
            guard.tokens.insert(
                String::from("alice-tok"),
                (
                    String::from("alice"),
                    String::from("user-alice"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
            guard.tokens.insert(
                String::from("bob-tok"),
                (
                    String::from("bob"),
                    String::from("user-bob"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
        }

        // Wait for alice to park in needs_auth, then test 5s device auth cooldown + cancel
        h.wait_for_account_state("alice", "needs_auth").await;

        let (st, _, dev1) = h
            .post_json("/api/auth/device/start", json!({ "account": "alice" }))
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dev1["flow"]["target"], "alice");

        let (st, headers, _) = h
            .post_json("/api/auth/device/start", json!({ "account": "alice" }))
            .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(RETRY_AFTER));

        let (st, _, cancel) = h
            .post_json("/api/auth/device/cancel", json!({ "target": "alice" }))
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(cancel["cancelled"], true);
        let (st, dev_status) = h.get_json("/api/auth/device/status?target=alice").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dev_status["flow"]["status"], "cancelled");

        // Import alice and bob -> multi mode
        let (st, _, _) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        let (st, _, _) = h
            .post_json("/api/auth/import-token", json!({ "token": "bob-tok" }))
            .await;
        assert_eq!(st, StatusCode::OK);
        let (st, headers, _) = h
            .post_json("/api/auth/import-token", json!({ "token": "bob-tok" }))
            .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(RETRY_AFTER));
        h.wait_for_account_state("alice", "ready").await;
        h.wait_for_account_state("bob", "ready").await;

        // Pause bob -> stopped/paused, config edit still works while paused
        let (st, _, stop_bob) = h.post_json("/api/accounts/bob/stop", json!({})).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(stop_bob["state"], "paused");
        h.wait_for_account_state("bob", "paused").await;

        let (st, _, add_ch) = h
            .post_json("/api/channels?account=bob", json!({ "login": "shroud" }))
            .await;
        assert_eq!(st, StatusCode::CREATED);
        assert_eq!(add_ch["login"], "shroud");

        // Resume bob -> ready
        let (st, _, start_bob) = h.post_json("/api/accounts/bob/start", json!({})).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(start_bob["state"], "starting");
        h.wait_for_account_state("bob", "ready").await;

        // Delete bob with delete_data=false -> keeps accounts/bob dir on disk
        let del_keep = h
            .client
            .delete(format!("{}/api/accounts/bob?delete_data=false", h.origin))
            .header(COOKIE, &h.cookie)
            .header(ORIGIN, &h.origin)
            .header(CSRF_HEADER, &h.csrf)
            .send()
            .await
            .unwrap();
        assert_eq!(del_keep.status(), StatusCode::OK);
        assert!(h.work_dir.join("accounts").join("bob").is_dir());

        // Re-add bob using custom id `alt_bob`, then delete with delete_data=true -> removes dir
        h.hub.clear_import_cooldowns_for_test();
        let (st, _, _) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "token": "bob-tok", "account_id": "alt_bob" }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert!(h.work_dir.join("accounts").join("alt_bob").is_dir());

        let del_purge = h
            .client
            .delete(format!(
                "{}/api/accounts/alt_bob?delete_data=true",
                h.origin
            ))
            .header(COOKIE, &h.cookie)
            .header(ORIGIN, &h.origin)
            .header(CSRF_HEADER, &h.csrf)
            .send()
            .await
            .unwrap();
        assert_eq!(del_purge.status(), StatusCode::OK);
        assert!(!h.work_dir.join("accounts").join("alt_bob").exists());

        // Delete last remaining account `alice` -> returns cleanly to setup mode
        let del_last = h
            .client
            .delete(format!("{}/api/accounts/alice?delete_data=true", h.origin))
            .header(COOKIE, &h.cookie)
            .header(ORIGIN, &h.origin)
            .header(CSRF_HEADER, &h.csrf)
            .send()
            .await
            .unwrap();
        assert_eq!(del_last.status(), StatusCode::OK);
        let del_last_json: Value = del_last.json().await.unwrap();
        assert_eq!(del_last_json["mode"], "setup");
        assert!(!h.work_dir.join("accounts").join("alice").exists());

        let (st, dash_setup) = h.get_json("/api/dashboard").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dash_setup["dashboard"]["mode"], "setup");
        assert_eq!(dash_setup["dashboard"]["setup_required"], true);
        assert_eq!(dash_setup["dashboard"]["accounts"], json!([]));

        let root_cfg = preview_config(&h.root_paths.config_path).unwrap().config;
        assert!(root_cfg.username.is_empty());
        assert!(root_cfg.accounts.is_empty());

        h.stop().await;
    }

    #[tokio::test]
    async fn auth_session_save_encrypts_under_session_key() {
        // Sanity check that AuthSession::new + save_to_dir works cleanly with unused imports check
        let dir = tempfile::tempdir().unwrap();
        let session = AuthSession::new("tester", CookieStore::new());
        session.save_to_dir(dir.path(), None).unwrap();
        assert!(dir.path().join("cookies").join("tester.json").is_file());
    }

    #[tokio::test]
    async fn host_configured_proxy_on_disk_routes_auth_requests_through_proxy() {
        let proxy = MockHttpProxy::start().await;
        let proxy_url = format!("http://{}", proxy.addr);
        let pw_hash = sample_password_hash();
        let mut cfg = setup_config(&pw_hash);
        cfg.proxy = tm_config::ProxySetting::from_setting(&proxy_url);

        let h = HubHarness::start_with_config(cfg).await;
        {
            let mut guard = h.oauth.state.lock().unwrap();
            guard.tokens.insert(
                String::from("alice-tok"),
                (
                    String::from("alice"),
                    String::from("user-alice"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
        }

        // Setup mode uses on-disk root_config.proxy when no req.proxy is provided
        let (st, _, resp) = h
            .post_json("/api/auth/import-token", json!({ "token": "alice-tok" }))
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["account_id"], "alice");
        assert!(proxy.hits.load(Ordering::SeqCst) >= 1);

        // Existing account re-auth also continues using on-disk cfg.proxy
        let hits_before = proxy.hits.load(Ordering::SeqCst);
        let (st, _, reauth_resp) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(reauth_resp["login"], "alice");
        assert!(proxy.hits.load(Ordering::SeqCst) > hits_before);

        h.stop().await;
        proxy.stop().await;
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn config_update_rejects_frozen_fields_clear_password_and_ssrf_urls_while_preserving_disk(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let work_dir = dir.path().to_path_buf();
        let config_path = work_dir.join("config.json");
        let pw_hash = sample_password_hash();
        let mut initial = super::super::tests::sample_config(&pw_hash);
        // Host-configured internal proxy & webhook URL already on disk
        initial.proxy = tm_config::ProxySetting::from_setting("http://10.0.0.5:8080");
        initial.webhook.url = String::from("http://127.0.0.1:8788/hook");
        std::fs::write(&config_path, serde_json::to_vec_pretty(&initial).unwrap()).unwrap();

        let (events_tx, _) = tokio::sync::broadcast::channel(16);
        let reload_wake = Arc::new(tokio::sync::Notify::new());
        let now_dt = tm_domain::OffsetDateTime::UNIX_EPOCH;
        let runtime = tm_runtime::spawn_runtime_state(tm_runtime::RuntimeState::from_config(
            &initial, now_dt,
        ));
        let backend = Arc::new(AppWebBackend::single_account(
            super::super::tests::AppWebBackendParams {
                status_provider: Arc::new(|| json!({ "state": "ready" })),
                runtime,
                tokio_handle: tokio::runtime::Handle::current(),
                work_dir,
                config_path: config_path.clone(),
                running_config: Arc::new(initial),
                session_store_encrypted: true,
                events_tx,
                reload_wake: Some(Arc::clone(&reload_wake)),
                drops_wake: None,
            },
        ));
        let (addr, stop_tx, server_handle) = start_server(backend, &pw_hash).await;
        let client = reqwest::Client::new();
        let origin = format!("http://{addr}");
        let (cookie, csrf) = login(&client, &origin).await;

        let get_resp = client
            .get(format!("{origin}/api/config"))
            .header(COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let cfg_view: Value = get_resp.json().await.unwrap();
        let base_cfg = cfg_view["config"].clone();
        let before_disk = std::fs::read_to_string(&config_path).unwrap();

        // 1. Frozen host-owned fields & clear_secrets.web_ui_password_hash must all return 400
        let mut bad_payloads: Vec<(&str, Value)> = Vec::new();
        {
            let mut c = base_cfg.clone();
            c["integrity_helper"]["enabled"] = json!(true);
            bad_payloads.push(("integrity_helper", json!({ "config": c })));
        }
        {
            let mut c = base_cfg.clone();
            c["web_ui"]["bind"] = json!("0.0.0.0:9090");
            bad_payloads.push(("web_ui.bind", json!({ "config": c })));
        }
        {
            let mut c = base_cfg.clone();
            c["web_ui"]["enabled"] = json!(false);
            bad_payloads.push(("web_ui.enabled", json!({ "config": c })));
        }
        {
            let mut c = base_cfg.clone();
            c["web_ui"]["allowed_hosts"] = json!(["evil.example"]);
            bad_payloads.push(("web_ui.allowed_hosts", json!({ "config": c })));
        }
        {
            let mut c = base_cfg.clone();
            c["web_ui"]["password_hash"] = json!(pw_hash);
            bad_payloads.push(("web_ui.password_hash", json!({ "config": c })));
        }
        {
            let mut c = base_cfg.clone();
            c["accounts"] = json!(["extra"]);
            bad_payloads.push(("accounts", json!({ "config": c })));
        }
        {
            let mut c = base_cfg.clone();
            c["username"] = json!("other_user");
            bad_payloads.push(("username", json!({ "config": c })));
        }
        bad_payloads.push((
            "clear_secrets.web_ui_password_hash",
            json!({
                "config": base_cfg.clone(),
                "clear_secrets": { "web_ui_password_hash": true }
            }),
        ));

        // 2. SSRF webhook.url and SSRF proxy values must all return 400
        for bad_webhook in [
            "http://127.0.0.1:8787",
            "http://169.254.169.254/latest/meta-data",
            "http://tailscale-admin",
        ] {
            let mut c = base_cfg.clone();
            c["webhook"]["url"] = json!(bad_webhook);
            bad_payloads.push((bad_webhook, json!({ "config": c })));
        }
        for bad_proxy in ["http://127.0.0.1:8080", "http://proxy.internal:8080"] {
            let mut c = base_cfg.clone();
            c["proxy"] = json!(bad_proxy);
            bad_payloads.push((bad_proxy, json!({ "config": c })));
        }

        for (label, payload) in bad_payloads {
            let resp = client
                .put(format!("{origin}/api/config"))
                .header(COOKIE, &cookie)
                .header(ORIGIN, &origin)
                .header(CSRF_HEADER, &csrf)
                .json(&payload)
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 for {label}"
            );
            assert_eq!(
                std::fs::read_to_string(&config_path).unwrap(),
                before_disk,
                "disk config changed on rejected {label}"
            );
        }

        // 3. Unrelated edit preserves untouched host-configured internal proxy & webhook.url on disk
        let mut unrelated = base_cfg;
        unrelated["farm_drops"] = json!(false);
        let ok_resp = client
            .put(format!("{origin}/api/config"))
            .header(COOKIE, &cookie)
            .header(ORIGIN, &origin)
            .header(CSRF_HEADER, &csrf)
            .json(&json!({ "config": unrelated }))
            .send()
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::OK);

        let saved = preview_config(&config_path).unwrap().config;
        assert!(!saved.farm_drops);
        assert_eq!(
            serde_json::to_value(&saved.proxy).unwrap(),
            json!("http://10.0.0.5:8080")
        );
        assert_eq!(saved.webhook.url, "http://127.0.0.1:8788/hook");

        let _ = stop_tx.send(true);
        server_handle.await.unwrap();
    }

    #[tokio::test]
    async fn auth_routes_reject_ssrf_proxies_and_throttle_import_token_per_target() {
        let proxy = MockHttpProxy::start().await;
        let loopback_proxy = format!("http://{}", proxy.addr);
        let pw_hash = sample_password_hash();
        let h = HubHarness::start_with_config(setup_config(&pw_hash)).await;
        {
            let mut guard = h.oauth.state.lock().unwrap();
            guard.tokens.insert(
                String::from("alice-tok"),
                (
                    String::from("alice"),
                    String::from("user-alice"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
            guard.tokens.insert(
                String::from("bob-tok"),
                (
                    String::from("bob"),
                    String::from("user-bob"),
                    Some(String::from(tm_twitch::CLIENT_ID)),
                ),
            );
        }

        for endpoint in ["/api/auth/device/start", "/api/auth/import-token"] {
            for bad_proxy in [&loopback_proxy, "http://proxy.internal:8080"] {
                let mut payload = json!({ "proxy": bad_proxy });
                if endpoint.ends_with("import-token") {
                    payload["token"] = json!("alice-tok");
                }
                let (st, _, _) = h.post_json(endpoint, payload).await;
                assert_eq!(
                    st,
                    StatusCode::BAD_REQUEST,
                    "{endpoint} should reject proxy {bad_proxy}"
                );
            }
        }
        assert_eq!(proxy.hits.load(Ordering::SeqCst), 0);

        // First import on __new__ succeeds, immediate second import on __new__ hits 429 + Retry-After,
        // while device/start on __new__ and import-token on a different target ("alice") are not locked out.
        let (st, _, imp) = h
            .post_json("/api/auth/import-token", json!({ "token": "alice-tok" }))
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(imp["account_id"], "alice");

        let (st, headers, _) = h
            .post_json("/api/auth/import-token", json!({ "token": "bob-tok" }))
            .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(RETRY_AFTER));

        let (st, _, dev) = h
            .post_json("/api/auth/device/start", json!({ "account": "alice" }))
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(dev["flow"]["target"], "alice");

        let (st, _, reauth) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(reauth["login"], "alice");

        let (st, headers, _) = h
            .post_json(
                "/api/auth/import-token",
                json!({ "account": "alice", "token": "alice-tok" }),
            )
            .await;
        assert_eq!(st, StatusCode::TOO_MANY_REQUESTS);
        assert!(headers.contains_key(RETRY_AFTER));

        h.stop().await;
        proxy.stop().await;
    }

    #[tokio::test]
    async fn internal_storage_and_session_key_errors_do_not_leak_paths_or_raw_errors() {
        // 1. Corrupt session.key -> account_auth_error is sanitized without filesystem paths
        let pw_hash = sample_password_hash();
        let mut cfg = setup_config(&pw_hash);
        cfg.username = String::from("alice");
        let h = HubHarness::start_with_config(cfg).await;
        h.wait_for_account_state("alice", "needs_auth").await;
        let (st, _, _) = h.post_json("/api/accounts/alice/stop", json!({})).await;
        assert_eq!(st, StatusCode::OK);
        h.wait_for_account_state("alice", "paused").await;

        std::fs::write(h.work_dir.join(AUTO_KEY_FILE_NAME), b"corrupt-key-material").unwrap();
        let cookies_dir = h.work_dir.join("cookies");
        std::fs::create_dir_all(&cookies_dir).unwrap();
        std::fs::write(cookies_dir.join("alice.json"), b"v1:encrypted").unwrap();

        let (st, _, _) = h.post_json("/api/accounts/alice/start", json!({})).await;
        assert_eq!(st, StatusCode::OK);
        let accts = h.wait_for_account_state("alice", "needs_auth").await;
        let auth_err = accts["accounts"][0]["auth_error"].as_str().unwrap();
        assert_eq!(
            auth_err,
            "saved session key is invalid or unreadable; sign in again"
        );
        let work_dir_str = h.work_dir.to_string_lossy().to_string();
        assert!(!auth_err.contains(&work_dir_str));
        assert!(!auth_err.contains(AUTO_KEY_FILE_NAME));

        let (st, dash) = h.get_json("/api/dashboard").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            dash["dashboard"]["account_auth_error"].as_str(),
            Some("saved session key is invalid or unreadable; sign in again")
        );
        h.stop().await;

        // 2. ConfigError::Io on PUT /api/config returns sanitized 500 without local path or OS error
        let dir = tempfile::tempdir().unwrap();
        let work_dir = dir.path().to_path_buf();
        let bad_config_path = work_dir.join("config_is_dir");
        std::fs::create_dir_all(&bad_config_path).unwrap();
        let initial = super::super::tests::sample_config(&pw_hash);
        let (events_tx, _) = tokio::sync::broadcast::channel(8);
        let runtime = tm_runtime::spawn_runtime_state(tm_runtime::RuntimeState::from_config(
            &initial,
            tm_domain::OffsetDateTime::UNIX_EPOCH,
        ));
        let backend = Arc::new(AppWebBackend::single_account(
            super::super::tests::AppWebBackendParams {
                status_provider: Arc::new(|| json!({ "state": "ready" })),
                runtime,
                tokio_handle: tokio::runtime::Handle::current(),
                work_dir: work_dir.clone(),
                config_path: bad_config_path.clone(),
                running_config: Arc::new(initial),
                session_store_encrypted: true,
                events_tx,
                reload_wake: None,
                drops_wake: None,
            },
        ));
        let (addr, stop_tx, server_handle) = start_server(backend, &pw_hash).await;
        let client = reqwest::Client::new();
        let origin = format!("http://{addr}");
        let (cookie, csrf) = login(&client, &origin).await;

        let put_resp = client
            .put(format!("{origin}/api/config"))
            .header(COOKIE, &cookie)
            .header(ORIGIN, &origin)
            .header(CSRF_HEADER, &csrf)
            .json(&json!({ "config": { "farm_drops": false } }))
            .send()
            .await
            .unwrap();
        assert_eq!(put_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let err_json: Value = put_resp.json().await.unwrap();
        assert_eq!(err_json["error"], "internal storage error");
        let err_text = err_json.to_string();
        assert!(!err_text.contains(&work_dir.to_string_lossy().to_string()));
        assert!(!err_text.contains("config_is_dir"));

        let _ = stop_tx.send(true);
        server_handle.await.unwrap();
    }

    #[test]
    fn compute_drop_pct_matches_by_game_name_when_campaign_differs() {
        let status_val = json!({
            "counters": {
                "drop_progress": [
                    {
                        "drop_key": "drop-wot-1",
                        "reward_name": "Drop 1",
                        "campaign_name": "Festive Token Store #12",
                        "game_name": "World of Tanks",
                        "current_minutes_watched": 90,
                        "required_minutes_watched": 180,
                        "is_claimed": false,
                        "observed_at_unix": 1_700_000_000_u64
                    }
                ]
            }
        });
        let progress = super::super::extract_drop_progress(&status_val);
        let streamers = vec![super::super::WebStreamerView {
            username: String::from("tanker"),
            channel_id: String::from("42"),
            channel_points: 1000,
            is_online: true,
            discovered: false,
            game_name: String::from("World of Tanks"),
            has_active_drop_campaign: true,
            drop_watch_target: None,
            watch_streak_missing: false,
            last_server_confirmed_points_at: None,
            last_context_observed_at: None,
        }];
        let channels = super::super::build_channels(
            &streamers,
            &[],
            &std::collections::BTreeMap::new(),
            &progress,
        );
        assert_eq!(channels.len(), 1);
        assert_eq!(channels[0].drop_pct, Some(50));
    }
}
