#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tm_auth::{hash_password_with_iterations, PasswordHash, WEB_PBKDF2_MIN_ITERATIONS};
use tokio::sync::{broadcast, oneshot, watch};

use super::*;

const INDEX_HTML: &str = include_str!("../../assets/index.html");
const APP_CSS: &str = include_str!("../../assets/app.css");
const APP_JS: &str = include_str!("../../assets/app.js");

struct MockBackend {
    tx: broadcast::Sender<WebEvent>,
    reloads: AtomicUsize,
    drop_claims: AtomicUsize,
}

impl MockBackend {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(16);
        Self {
            tx,
            reloads: AtomicUsize::new(0),
            drop_claims: AtomicUsize::new(0),
        }
    }
}

impl WebBackend for MockBackend {
    fn status_json(&self) -> serde_json::Value {
        serde_json::json!({
            "schema_version": 6,
            "state": "ready",
            "version": "0.4.0",
            "tasks": []
        })
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.tx.subscribe()
    }

    fn request(&self, action: WebAction) -> Result<(), WebActionError> {
        match action {
            WebAction::ReloadConfig => {
                self.reloads.fetch_add(1, Ordering::SeqCst);
            }
            WebAction::ClaimDrops => {
                self.drop_claims.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(())
    }
}

async fn start_test_server() -> (
    SocketAddr,
    Arc<MockBackend>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let encoded = hash_password_with_iterations(b"test-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let backend = Arc::new(MockBackend::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let (bound_tx, bound_rx) = oneshot::channel();
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        password_hash: hash,
        allowed_hosts: vec![String::from("miner.lan:8787")],
        allow_non_loopback: false,
    };
    let backend_clone: Arc<dyn WebBackend> = backend.clone();
    let handle = tokio::spawn(async move {
        serve(config, backend_clone, stop_rx, move |addr| {
            let _ = bound_tx.send(addr);
        })
        .await
        .unwrap();
    });
    let addr = bound_rx.await.unwrap();
    (addr, backend, stop_tx, handle)
}

#[tokio::test]
async fn static_assets_and_security_headers_work_and_disallowed_host_is_rejected() {
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();

    for (path, expected_ct) in [
        ("/", "text/html"),
        ("/app.css", "text/css"),
        ("/app.js", "application/javascript"),
    ] {
        let resp = client
            .get(format!("http://{addr}{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert!(resp
            .headers()
            .get(CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains(expected_ct));
        assert!(resp.headers().contains_key(CONTENT_SECURITY_POLICY));
        assert_eq!(
            resp.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(resp.headers().get(CACHE_CONTROL).unwrap(), "no-store");
    }

    // DNS rebinding Host header is rejected with 421.
    let rebind = client
        .get(format!("http://{addr}/"))
        .header(HOST, "evil.example:8787")
        .send()
        .await
        .unwrap();
    assert_eq!(rebind.status(), reqwest::StatusCode::MISDIRECTED_REQUEST);

    // Unauthenticated status fails with 401.
    let unauth = client
        .get(format!("http://{addr}/api/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn login_csrf_actions_rate_limit_and_logout_lifecycle() {
    let (addr, backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    // Missing Origin on POST is rejected with 403.
    let no_origin = client
        .post(format!("{origin}/api/login"))
        .json(&serde_json::json!({ "password": "test-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(no_origin.status(), reqwest::StatusCode::FORBIDDEN);

    // Valid login sets HttpOnly cookie and returns CSRF token.
    let login = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, &origin)
        .json(&serde_json::json!({ "password": "test-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), reqwest::StatusCode::OK);
    let set_cookie = login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Strict"));
    let cookie_pair = set_cookie.split(';').next().unwrap().to_string();
    let body: serde_json::Value = login.json().await.unwrap();
    let csrf = body["csrf"].as_str().unwrap().to_string();

    // Authenticated GET /api/status succeeds.
    let status = client
        .get(format!("{origin}/api/status"))
        .header(COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap();
    assert_eq!(status.status(), reqwest::StatusCode::OK);
    let status_json: serde_json::Value = status.json().await.unwrap();
    assert_eq!(status_json["status"]["state"], "ready");

    // Action without CSRF fails with 403.
    let no_csrf = client
        .post(format!("{origin}/api/actions/reload-config"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap();
    assert_eq!(no_csrf.status(), reqwest::StatusCode::FORBIDDEN);

    // Action with CSRF succeeds.
    let reload = client
        .post(format!("{origin}/api/actions/reload-config"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(reload.status(), reqwest::StatusCode::ACCEPTED);
    assert_eq!(backend.reloads.load(Ordering::SeqCst), 1);

    // Claim drops succeeds once, then rate-limits with 429.
    let claim1 = client
        .post(format!("{origin}/api/actions/claim-drops"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(claim1.status(), reqwest::StatusCode::ACCEPTED);
    assert_eq!(backend.drop_claims.load(Ordering::SeqCst), 1);

    let claim2 = client
        .post(format!("{origin}/api/actions/claim-drops"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(claim2.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    // Logout revokes the session so subsequent status fails with 401.
    let logout = client
        .post(format!("{origin}/api/logout"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(logout.status(), reqwest::StatusCode::NO_CONTENT);

    let after = client
        .get(format!("{origin}/api/status"))
        .header(COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap();
    assert_eq!(after.status(), reqwest::StatusCode::UNAUTHORIZED);

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn login_throttle_locks_after_five_failed_attempts() {
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    for _ in 0..LOGIN_MAX_FAILURES {
        let resp = client
            .post(format!("{origin}/api/login"))
            .header(ORIGIN, &origin)
            .json(&serde_json::json!({ "password": "wrong" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    }

    let locked = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, &origin)
        .json(&serde_json::json!({ "password": "test-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(locked.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert!(locked.headers().contains_key(RETRY_AFTER));

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn fuzz_entrypoint_handles_arbitrary_input_safely() {
    let encoded = hash_password_with_iterations(b"pw", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let (_, stop_rx) = watch::channel(false);
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8787),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let state =
        Arc::new(WebServerState::new(&config, Arc::new(MockBackend::new()), stop_rx).unwrap());
    assert_eq!(
        handle_fuzz_bytes(&state, b"GET / HTTP/1.1\r\nHost: 127.0.0.1:8787\r\n\r\n").await,
        200
    );
    assert_eq!(
        handle_fuzz_bytes(&state, b"POST /api/login HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\n\r\nnot-json").await,
        400
    );
    assert_eq!(handle_fuzz_bytes(&state, b"\xff\x00\xfe").await, 400);
}

#[tokio::test]
async fn sse_events_stream_initial_status_and_live_notify_and_handle_404_405() {
    let (addr, backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    // 404 and 405 routes
    let not_found = client.get(format!("{origin}/nope")).send().await.unwrap();
    assert_eq!(not_found.status(), reqwest::StatusCode::NOT_FOUND);
    let bad_method = client
        .delete(format!("{origin}/api/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_method.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    // Login
    let login = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, &origin)
        .json(&serde_json::json!({ "password": "test-secret" }))
        .send()
        .await
        .unwrap();
    let cookie_pair = login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();

    // Open SSE stream
    let mut sse = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), reqwest::StatusCode::OK);
    assert!(sse
        .headers()
        .get(CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/event-stream"));

    // Read initial status frame
    let first = sse.chunk().await.unwrap().unwrap();
    let first_text = String::from_utf8_lossy(&first);
    assert!(first_text.contains("event: status"), "{first_text}");
    assert!(first_text.contains("\"state\":\"ready\""), "{first_text}");

    // Emit live notify event and verify it arrives on SSE
    let _ = backend.tx.send(WebEvent {
        event: String::from("DropClaim"),
        message: String::from("Claimed reward"),
        timestamp_unix: 1_700_000_000,
    });
    let second = sse.chunk().await.unwrap().unwrap();
    let second_text = String::from_utf8_lossy(&second);
    assert!(second_text.contains("event: notify"), "{second_text}");
    assert!(second_text.contains("Claimed reward"), "{second_text}");

    drop(sse);
    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

struct RichMockBackend {
    tx: broadcast::Sender<WebEvent>,
    config: Mutex<serde_json::Value>,
    channels: Mutex<Vec<String>>,
    slots: Mutex<Vec<Option<String>>>,
    last_earnings_range: Mutex<Option<String>>,
    last_override: Mutex<Option<(String, serde_json::Value)>>,
}

impl RichMockBackend {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(16);
        Self {
            tx,
            config: Mutex::new(serde_json::json!({
                "username": "miner_test",
                "farm_drops": true,
                "streamers": ["shroud"]
            })),
            channels: Mutex::new(vec![String::from("shroud")]),
            slots: Mutex::new(vec![None, None]),
            last_earnings_range: Mutex::new(None),
            last_override: Mutex::new(None),
        }
    }
}

impl WebBackend for RichMockBackend {
    fn status_json(&self) -> serde_json::Value {
        serde_json::json!({
            "schema_version": 6,
            "state": "ready",
            "version": "0.5.0",
            "tasks": []
        })
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.tx.subscribe()
    }

    fn request(&self, _action: WebAction) -> Result<(), WebActionError> {
        Ok(())
    }

    fn dashboard_json(&self) -> serde_json::Value {
        let slots = lock_mutex(&self.slots).clone();
        let channels = lock_mutex(&self.channels).clone();
        serde_json::json!({
            "status": self.status_json(),
            "host": { "hostname": "pi-test", "memory_rss_bytes": 8_388_608_u64 },
            "slot_pins": slots,
            "channels": channels.into_iter().map(|login| serde_json::json!({ "login": login, "live": true })).collect::<Vec<_>>(),
            "recent_events": []
        })
    }

    fn earnings_json(&self, range: &str) -> Result<serde_json::Value, WebApiError> {
        *lock_mutex(&self.last_earnings_range) = Some(range.to_string());
        if range == "bad" {
            return Err(WebApiError::BadRequest(String::from("invalid range")));
        }
        if range == "rate" {
            return Err(WebApiError::RateLimited {
                retry_after_seconds: 12,
            });
        }
        Ok(serde_json::json!({
            "range": range,
            "total_points": 420,
            "buckets": [
                { "label": "12:00", "watch": 300, "claim": 100, "streak": 20, "raid": 0, "other": 0 }
            ]
        }))
    }

    fn set_watch_slots(&self, body: serde_json::Value) -> Result<serde_json::Value, WebApiError> {
        if let Some(arr) = body.get("slots").and_then(serde_json::Value::as_array) {
            let next = arr
                .iter()
                .take(2)
                .map(|v| v.as_str().map(str::to_string))
                .collect::<Vec<_>>();
            *lock_mutex(&self.slots) = next;
        }
        Ok(serde_json::json!({ "ok": true, "dashboard": self.dashboard_json() }))
    }

    fn get_config_json(&self) -> Result<serde_json::Value, WebApiError> {
        Ok(serde_json::json!({
            "config": lock_mutex(&self.config).clone(),
            "secrets_set": { "proxy": false, "discord.webhook_api": true, "webhook.url": false }
        }))
    }

    fn update_config_json(
        &self,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        if !body.is_object() {
            return Err(WebApiError::BadRequest(String::from(
                "config must be object",
            )));
        }
        *lock_mutex(&self.config) = body;
        Ok(serde_json::json!({ "ok": true }))
    }

    fn add_channel(&self, body: serde_json::Value) -> Result<serde_json::Value, WebApiError> {
        let login = body
            .get("login")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| WebApiError::BadRequest(String::from("missing login")))?;
        let mut channels = lock_mutex(&self.channels);
        if channels.iter().any(|c| c == login) {
            return Err(WebApiError::Conflict(String::from(
                "channel already exists",
            )));
        }
        channels.push(login.to_string());
        Ok(serde_json::json!({ "ok": true, "login": login }))
    }

    fn remove_channel(&self, login: &str) -> Result<serde_json::Value, WebApiError> {
        let mut channels = lock_mutex(&self.channels);
        let Some(pos) = channels.iter().position(|c| c == login) else {
            return Err(WebApiError::NotFound(String::from("channel not found")));
        };
        channels.remove(pos);
        Ok(serde_json::json!({ "ok": true, "removed": login }))
    }

    fn update_channel_override(
        &self,
        login: &str,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        *lock_mutex(&self.last_override) = Some((login.to_string(), body.clone()));
        Ok(serde_json::json!({ "ok": true, "login": login, "override": body }))
    }
}

async fn start_rich_test_server() -> (
    SocketAddr,
    Arc<RichMockBackend>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let encoded = hash_password_with_iterations(b"test-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let backend = Arc::new(RichMockBackend::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let (bound_tx, bound_rx) = oneshot::channel();
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        password_hash: hash,
        allowed_hosts: vec![String::from("miner.lan:8787")],
        allow_non_loopback: false,
    };
    let backend_clone: Arc<dyn WebBackend> = backend.clone();
    let handle = tokio::spawn(async move {
        serve(config, backend_clone, stop_rx, move |addr| {
            let _ = bound_tx.send(addr);
        })
        .await
        .unwrap();
    });
    let addr = bound_rx.await.unwrap();
    (addr, backend, stop_tx, handle)
}

async fn login_session(client: &reqwest::Client, origin: &str) -> (String, String) {
    let login = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, origin)
        .json(&serde_json::json!({ "password": "test-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), reqwest::StatusCode::OK);
    let cookie_pair = login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let body: serde_json::Value = login.json().await.unwrap();
    let csrf = body["csrf"].as_str().unwrap().to_string();
    (cookie_pair, csrf)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn v05_endpoints_origin_csrf_body_limits_and_validation() {
    let (addr, backend, stop_tx, handle) = start_rich_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, csrf) = login_session(&client, &origin).await;

    // GET /api/dashboard
    let dash = client
        .get(format!("{origin}/api/dashboard"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(dash.status(), reqwest::StatusCode::OK);
    let dash_json: serde_json::Value = dash.json().await.unwrap();
    assert_eq!(dash_json["dashboard"]["host"]["hostname"], "pi-test");
    assert_eq!(dash_json["dashboard"]["status"]["version"], "0.5.0");

    // GET /api/earnings?range=7d
    let earn = client
        .get(format!("{origin}/api/earnings?range=7d"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(earn.status(), reqwest::StatusCode::OK);
    let earn_json: serde_json::Value = earn.json().await.unwrap();
    assert_eq!(earn_json["range"], "7d");
    assert_eq!(earn_json["total_points"], 420);
    assert_eq!(
        lock_mutex(&backend.last_earnings_range).as_deref(),
        Some("7d")
    );

    // WebApiError mappings (400, 429 + Retry-After)
    let bad_earn = client
        .get(format!("{origin}/api/earnings?range=bad"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_earn.status(), reqwest::StatusCode::BAD_REQUEST);
    let rate_earn = client
        .get(format!("{origin}/api/earnings?range=rate"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(rate_earn.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(rate_earn.headers().get(RETRY_AFTER).unwrap(), "12");

    // POST /api/slots
    let slots = client
        .post(format!("{origin}/api/slots"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "slots": ["shroud", null] }))
        .send()
        .await
        .unwrap();
    assert_eq!(slots.status(), reqwest::StatusCode::OK);
    assert_eq!(
        *lock_mutex(&backend.slots),
        vec![Some(String::from("shroud")), None]
    );

    // GET /api/config & PUT /api/config
    let get_cfg = client
        .get(format!("{origin}/api/config"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(get_cfg.status(), reqwest::StatusCode::OK);
    let cfg_json: serde_json::Value = get_cfg.json().await.unwrap();
    assert_eq!(cfg_json["secrets_set"]["discord.webhook_api"], true);

    // Origin + CSRF enforcement on PUT /api/config
    let put_no_origin = client
        .put(format!("{origin}/api/config"))
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "farm_drops": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_no_origin.status(), reqwest::StatusCode::FORBIDDEN);

    let put_no_cookie = client
        .put(format!("{origin}/api/config"))
        .header(ORIGIN, &origin)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "farm_drops": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_no_cookie.status(), reqwest::StatusCode::UNAUTHORIZED);

    let put_no_csrf = client
        .put(format!("{origin}/api/config"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .json(&serde_json::json!({ "farm_drops": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_no_csrf.status(), reqwest::StatusCode::FORBIDDEN);

    let put_cfg = client
        .put(format!("{origin}/api/config"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "farm_drops": false, "pad": "x".repeat(16 * 1024) }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_cfg.status(), reqwest::StatusCode::OK);

    // Body limits: >128 KiB on PUT /api/config -> 413; >8 KiB on POST /api/slots -> 413
    let too_big_cfg = client
        .put(format!("{origin}/api/config"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .body(vec![b' '; MAX_CONFIG_BODY_BYTES + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(too_big_cfg.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);

    let too_big_slots = client
        .post(format!("{origin}/api/slots"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .body(vec![b' '; MAX_BODY_BYTES + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(
        too_big_slots.status(),
        reqwest::StatusCode::PAYLOAD_TOO_LARGE
    );

    // POST /api/channels -> 201, duplicate -> 409
    let add_ch = client
        .post(format!("{origin}/api/channels"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "login": "summit1g" }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_ch.status(), reqwest::StatusCode::CREATED);

    let dup_ch = client
        .post(format!("{origin}/api/channels"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "login": "summit1g" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dup_ch.status(), reqwest::StatusCode::CONFLICT);

    // PUT /api/channels/shroud/override -> 200
    let ov = client
        .put(format!("{origin}/api/channels/shroud/override"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "farm_drops": false, "points_limit": 50000 }))
        .send()
        .await
        .unwrap();
    assert_eq!(ov.status(), reqwest::StatusCode::OK);
    assert_eq!(
        lock_mutex(&backend.last_override)
            .as_ref()
            .map(|x| x.0.as_str()),
        Some("shroud")
    );

    // DELETE Origin/CSRF checks + invalid login validation -> 400 + valid DELETE -> 200 + missing -> 404
    let del_no_origin = client
        .delete(format!("{origin}/api/channels/shroud"))
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_no_origin.status(), reqwest::StatusCode::FORBIDDEN);

    let del_no_csrf = client
        .delete(format!("{origin}/api/channels/shroud"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(del_no_csrf.status(), reqwest::StatusCode::FORBIDDEN);

    let del_no_cookie = client
        .delete(format!("{origin}/api/channels/shroud"))
        .header(ORIGIN, &origin)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_no_cookie.status(), reqwest::StatusCode::UNAUTHORIZED);

    for bad_login in [
        "bad.login",
        "Shroud",
        "foo%20bar",
        "aaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        let bad_del = client
            .delete(format!("{origin}/api/channels/{bad_login}"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .send()
            .await
            .unwrap();
        assert_eq!(
            bad_del.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "expected 400 for login {bad_login}"
        );
    }

    // Raw literal `..` segment (not normalized by URL client) also yields 400 when authenticated
    let encoded = hash_password_with_iterations(b"pw", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let (_, stop_rx_fuzz) = watch::channel(false);
    let fuzz_cfg = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8787),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let fuzz_state = Arc::new(
        WebServerState::new(&fuzz_cfg, Arc::new(RichMockBackend::new()), stop_rx_fuzz).unwrap(),
    );
    let (raw_cookie, raw_csrf) = lock_mutex(&fuzz_state.sessions)
        .issue(Instant::now())
        .unwrap();
    let raw_req = format!(
        "DELETE /api/channels/.. HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={raw_cookie}\r\n{CSRF_HEADER_NAME}: {raw_csrf}\r\n\r\n"
    );
    assert_eq!(
        handle_fuzz_bytes(&fuzz_state, raw_req.as_bytes()).await,
        400
    );

    let del_ok = client
        .delete(format!("{origin}/api/channels/shroud"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_ok.status(), reqwest::StatusCode::OK);

    let del_missing = client
        .delete(format!("{origin}/api/channels/shroud"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_missing.status(), reqwest::StatusCode::NOT_FOUND);

    // 405 Method Not Allowed on dynamic channel routes
    let wrong_method_ch = client
        .get(format!("{origin}/api/channels/shroud"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(
        wrong_method_ch.status(),
        reqwest::StatusCode::METHOD_NOT_ALLOWED
    );

    let wrong_method_ov = client
        .get(format!("{origin}/api/channels/shroud/override"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(
        wrong_method_ov.status(),
        reqwest::StatusCode::METHOD_NOT_ALLOWED
    );

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn sse_stream_emits_both_status_and_dashboard_frames() {
    let (addr, _backend, stop_tx, handle) = start_rich_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, _csrf) = login_session(&client, &origin).await;

    let mut sse = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), reqwest::StatusCode::OK);

    let first = sse.chunk().await.unwrap().unwrap();
    let text = String::from_utf8_lossy(&first);
    assert!(text.contains("event: status"), "{text}");
    assert!(text.contains("event: dashboard"), "{text}");
    assert!(text.contains("pi-test"), "{text}");

    drop(sse);
    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[test]
fn static_assets_satisfy_strict_csp_and_hygiene_invariants() {
    assert!(
        !INDEX_HTML.contains(" style="),
        "inline style= attribute in index.html"
    );
    assert!(
        !INDEX_HTML.contains("<style"),
        "inline <style> in index.html"
    );
    assert!(
        !INDEX_HTML.contains("·"),
        "middle dot separator in index.html"
    );
    assert!(!APP_CSS.contains("·"), "middle dot separator in app.css");
    assert!(
        !APP_JS.contains(".cssText"),
        "style.cssText usage in app.js"
    );
    assert!(
        !APP_JS.contains("setAttribute(\"style\"") && !APP_JS.contains("setAttribute('style'"),
        "setAttribute(style) usage in app.js"
    );
    assert!(
        !APP_JS.contains("createElement(\"select\")")
            && !APP_JS.contains("createElement('select')"),
        "native select element creation in app.js"
    );
    assert!(!APP_JS.contains("·"), "middle dot separator in app.js");
    // Only external script tag allowed in index.html is <script src="/app.js" defer></script>
    assert_eq!(INDEX_HTML.matches("<script").count(), 1);
    assert!(INDEX_HTML.contains("<script src=\"/app.js\" defer></script>"));
    assert!(!CSP_HEADER.contains("unsafe-inline"));
    assert!(INDEX_HTML.contains("class=\"mobile-tabs\" role=\"tablist\""));
    assert!(INDEX_HTML.contains("class=\"m-tab\" role=\"tab\""));
}

#[tokio::test]
async fn static_assets_gzip_etag_and_304_not_modified() {
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let raw_client = reqwest::Client::builder().no_gzip().build().unwrap();
    let origin = format!("http://{addr}");

    for (path, source, gz_bytes) in [
        ("/", INDEX_HTML, INDEX_HTML_GZ),
        ("/app.css", APP_CSS, APP_CSS_GZ),
        ("/app.js", APP_JS, APP_JS_GZ),
    ] {
        let normalized_source = source.replace("\r\n", "\n");

        // Plaintext response when Accept-Encoding omits gzip
        let plain_resp = raw_client
            .get(format!("{origin}{path}"))
            .header(ACCEPT_ENCODING, "identity")
            .send()
            .await
            .unwrap();
        assert_eq!(plain_resp.status(), reqwest::StatusCode::OK);
        assert!(plain_resp.headers().get(CONTENT_ENCODING).is_none());
        assert_eq!(plain_resp.headers().get(VARY).unwrap(), "Accept-Encoding");
        assert_eq!(plain_resp.headers().get(CACHE_CONTROL).unwrap(), "no-store");
        let etag = plain_resp
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let plain_body = plain_resp.text().await.unwrap();
        assert_eq!(plain_body, normalized_source);

        // Gzip response when Accept-Encoding advertises gzip (case-insensitive)
        let gz_resp = raw_client
            .get(format!("{origin}{path}"))
            .header(ACCEPT_ENCODING, "br;q=1.0, GZip;q=0.8")
            .send()
            .await
            .unwrap();
        assert_eq!(gz_resp.status(), reqwest::StatusCode::OK);
        assert_eq!(gz_resp.headers().get(CONTENT_ENCODING).unwrap(), "gzip");
        assert_eq!(gz_resp.headers().get(VARY).unwrap(), "Accept-Encoding");
        assert_eq!(gz_resp.headers().get(ETAG).unwrap(), etag.as_str());
        assert_eq!(gz_resp.headers().get(CACHE_CONTROL).unwrap(), "no-store");
        let body_bytes = gz_resp.bytes().await.unwrap();
        assert_eq!(body_bytes.as_ref(), gz_bytes);

        let mut decoder = flate2::read::GzDecoder::new(body_bytes.as_ref());
        let mut inflated = String::new();
        std::io::Read::read_to_string(&mut decoder, &mut inflated).unwrap();
        assert_eq!(inflated, normalized_source);

        // If-None-Match matching ETag returns 304 Not Modified with security headers
        let not_mod = raw_client
            .get(format!("{origin}{path}"))
            .header(ACCEPT_ENCODING, "gzip")
            .header(IF_NONE_MATCH, &etag)
            .send()
            .await
            .unwrap();
        assert_eq!(not_mod.status(), reqwest::StatusCode::NOT_MODIFIED);
        assert!(not_mod.headers().contains_key(CONTENT_SECURITY_POLICY));
        assert_eq!(
            not_mod.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(
            not_mod.headers().get(REFERRER_POLICY).unwrap(),
            "no-referrer"
        );
        assert_eq!(not_mod.headers().get(CACHE_CONTROL).unwrap(), "no-store");
        assert_eq!(not_mod.headers().get(ETAG).unwrap(), etag.as_str());
        assert_eq!(not_mod.headers().get(VARY).unwrap(), "Accept-Encoding");
        assert!(not_mod.bytes().await.unwrap().is_empty());
    }

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

struct CountingSseBackend {
    tx: broadcast::Sender<WebEvent>,
    dashboard_calls: AtomicUsize,
}

impl CountingSseBackend {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(16);
        Self {
            tx,
            dashboard_calls: AtomicUsize::new(0),
        }
    }
}

impl WebBackend for CountingSseBackend {
    fn status_json(&self) -> serde_json::Value {
        serde_json::json!({ "schema_version": 6, "state": "ready", "tasks": [] })
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.tx.subscribe()
    }

    fn request(&self, _action: WebAction) -> Result<(), WebActionError> {
        Ok(())
    }

    fn dashboard_json(&self) -> serde_json::Value {
        self.dashboard_calls.fetch_add(1, Ordering::SeqCst);
        serde_json::json!({
            "status": self.status_json(),
            "host": { "hostname": "coalesce-test" }
        })
    }
}

#[tokio::test]
async fn sse_snapshot_coalesces_concurrent_streams_within_window() {
    let encoded = hash_password_with_iterations(b"test-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let backend = Arc::new(CountingSseBackend::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let (bound_tx, bound_rx) = oneshot::channel();
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let backend_clone: Arc<dyn WebBackend> = backend.clone();
    let handle = tokio::spawn(async move {
        serve(config, backend_clone, stop_rx, move |addr| {
            let _ = bound_tx.send(addr);
        })
        .await
        .unwrap();
    });
    let addr = bound_rx.await.unwrap();
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, _csrf) = login_session(&client, &origin).await;

    let mut sse1 = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    let mut sse2 = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();

    let chunk1 = sse1.chunk().await.unwrap().unwrap();
    let chunk2 = sse2.chunk().await.unwrap().unwrap();
    assert_eq!(chunk1, chunk2);
    assert_eq!(backend.dashboard_calls.load(Ordering::SeqCst), 1);

    drop(sse1);
    drop(sse2);
    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn handle_fuzz_bytes_checks_exact_non_utf8_body_length() {
    let encoded = hash_password_with_iterations(b"pw", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let (_, stop_rx) = watch::channel(false);
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8787),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let state =
        Arc::new(WebServerState::new(&config, Arc::new(MockBackend::new()), stop_rx).unwrap());

    let head = b"POST /api/login HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\n\r\n";

    // Exactly MAX_LOGIN_BODY_BYTES of 0xFF (non-UTF-8) must NOT trip 413; it reaches JSON parse -> 400.
    let mut exact_limit = head.to_vec();
    exact_limit.extend(std::iter::repeat_n(0xFF, MAX_LOGIN_BODY_BYTES));
    assert_eq!(handle_fuzz_bytes(&state, &exact_limit).await, 400);

    // MAX_LOGIN_BODY_BYTES + 1 must trip 413 Payload Too Large.
    let mut over_limit = head.to_vec();
    over_limit.extend(std::iter::repeat_n(0xFF, MAX_LOGIN_BODY_BYTES + 1));
    assert_eq!(handle_fuzz_bytes(&state, &over_limit).await, 413);
}

#[tokio::test]
async fn https_proxy_origin_sets_secure_cookie_and_sse_disables_proxy_buffering() {
    let encoded =
        hash_password_with_iterations(b"proxy-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let backend = Arc::new(MockBackend::new());
    let (stop_tx, stop_rx) = watch::channel(false);
    let (bound_tx, bound_rx) = oneshot::channel();
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        password_hash: hash,
        allowed_hosts: vec![String::from("admin.tailnet.ts.net:8787")],
        allow_non_loopback: false,
    };
    let backend_clone: Arc<dyn WebBackend> = backend.clone();
    let handle = tokio::spawn(async move {
        serve(config, backend_clone, stop_rx, move |addr| {
            let _ = bound_tx.send(addr);
        })
        .await
        .unwrap();
    });
    let addr = bound_rx.await.unwrap();
    let client = reqwest::Client::new();
    let base = format!("http://{addr}");

    // Plain HTTP loopback login does not mark the cookie Secure.
    let loopback_login = client
        .post(format!("{base}/api/login"))
        .header(ORIGIN, &base)
        .json(&serde_json::json!({ "password": "proxy-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(loopback_login.status(), reqwest::StatusCode::OK);
    let loopback_cookie = loopback_login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(loopback_cookie.contains("HttpOnly"));
    assert!(loopback_cookie.contains("SameSite=Strict"));
    assert!(!loopback_cookie.contains("Secure"));

    // HTTPS reverse-proxy login (allowlisted Host + https:// Origin) marks Set-Cookie Secure.
    let proxied_login = client
        .post(format!("{base}/api/login"))
        .header(HOST, "admin.tailnet.ts.net:8787")
        .header(ORIGIN, "https://admin.tailnet.ts.net:8787")
        .json(&serde_json::json!({ "password": "proxy-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(proxied_login.status(), reqwest::StatusCode::OK);
    let proxied_cookie = proxied_login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(proxied_cookie.contains("HttpOnly; Secure; SameSite=Strict"));
    let cookie_pair = proxied_cookie.split(';').next().unwrap().to_string();
    let csrf = proxied_login.json::<serde_json::Value>().await.unwrap()["csrf"]
        .as_str()
        .unwrap()
        .to_string();

    // SSE advertises X-Accel-Buffering: no for reverse proxies.
    let sse = client
        .get(format!("{base}/api/events"))
        .header(HOST, "admin.tailnet.ts.net:8787")
        .header(COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), reqwest::StatusCode::OK);
    assert_eq!(sse.headers().get("x-accel-buffering").unwrap(), "no");
    drop(sse);

    // HTTPS logout clears the cookie with matching Secure attribute.
    let logout = client
        .post(format!("{base}/api/logout"))
        .header(HOST, "admin.tailnet.ts.net:8787")
        .header(ORIGIN, "https://admin.tailnet.ts.net:8787")
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(logout.status(), reqwest::StatusCode::NO_CONTENT);
    let clear_cookie = logout.headers().get(SET_COOKIE).unwrap().to_str().unwrap();
    assert!(clear_cookie.contains("HttpOnly; Secure; SameSite=Strict"));
    assert!(clear_cookie.contains("Max-Age=0"));

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}
