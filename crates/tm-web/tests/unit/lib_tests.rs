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
            "version": "0.5.2",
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
            "version": "0.5.2",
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
    assert_eq!(dash_json["dashboard"]["status"]["version"], "0.5.2");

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
    assert!(INDEX_HTML.contains("id=\"drops-game-filter-wrap\""));
    assert!(APP_JS.contains("id: \"drops-game-filter\""));
    assert!(
        !APP_CSS.contains("background-attachment: fixed"),
        "background-attachment: fixed disables compositor-thread scrolling"
    );
    assert!(
        !APP_CSS.contains("stroke-dashoffset"),
        "non-composited stroke-dashoffset animation forces per-frame main-thread SVG paint"
    );
    assert!(
        !APP_CSS.contains("text-rendering: optimizeLegibility"),
        "optimizeLegibility disables the fast text layout path on live updates"
    );
}

#[tokio::test]
async fn login_and_sidebar_html_stamp_package_version() {
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::builder().no_gzip().build().unwrap();
    let origin = format!("http://{addr}");
    let version = env!("CARGO_PKG_VERSION");

    let html = client
        .get(format!("{origin}/"))
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        html.contains(&format!(
            "<title>Twitch Miner v{version} Admin Console</title>"
        )),
        "expected stamped document title for v{version}"
    );
    assert!(
        html.contains(&format!(
            "<span id=\"auth-version\" class=\"ver-tag\">v{version}</span>"
        )),
        "expected stamped login version badge for v{version}"
    );
    assert!(
        html.contains(&format!(
            "<span id=\"side-version\" class=\"ver-tag\">v{version}</span>"
        )),
        "expected stamped sidebar version badge for v{version}"
    );
    assert!(
        !html.contains("__TM_VERSION__"),
        "index.html still contains unreplaced version placeholder"
    );

    let js = client
        .get(format!("{origin}/app.js"))
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        js.contains(&format!("\"v{version}\"")),
        "expected stamped fallback version in app.js for v{version}"
    );
    assert!(
        !js.contains("__TM_VERSION__"),
        "app.js still contains unreplaced version placeholder"
    );

    let _ = stop_tx.send(true);
    handle.await.unwrap();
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
        let normalized_source = source
            .replace("\r\n", "\n")
            .replace("__TM_VERSION__", env!("CARGO_PKG_VERSION"));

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

struct MultiAccountMockBackend {
    tx: broadcast::Sender<WebEvent>,
    dashboard_calls: Mutex<BTreeMap<Option<String>, usize>>,
    recorded: Mutex<Vec<String>>,
}

impl MultiAccountMockBackend {
    fn new() -> Self {
        let (tx, _) = broadcast::channel(16);
        Self {
            tx,
            dashboard_calls: Mutex::new(BTreeMap::new()),
            recorded: Mutex::new(Vec::new()),
        }
    }

    fn record(&self, entry: String) {
        lock_mutex(&self.recorded).push(entry);
    }

    fn dashboard_calls_for(&self, account: Option<&str>) -> usize {
        lock_mutex(&self.dashboard_calls)
            .get(&account.map(str::to_string))
            .copied()
            .unwrap_or(0)
    }
}

impl WebBackend for MultiAccountMockBackend {
    fn status_json(&self) -> serde_json::Value {
        self.status_json_for(None)
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.tx.subscribe()
    }

    fn request(&self, action: WebAction) -> Result<(), WebActionError> {
        self.request_for(action, None)
    }

    fn status_json_for(&self, account: Option<&str>) -> serde_json::Value {
        serde_json::json!({
            "schema_version": 6,
            "state": "ready",
            "account": account,
            "tasks": []
        })
    }

    fn dashboard_json_for(&self, account: Option<&str>) -> serde_json::Value {
        let key = account.map(str::to_string);
        let mut counts = lock_mutex(&self.dashboard_calls);
        *counts.entry(key).or_insert(0) += 1;
        drop(counts);
        serde_json::json!({
            "status": self.status_json_for(account),
            "account": account,
            "host": { "hostname": format!("host-{}", account.unwrap_or("default")) }
        })
    }

    fn earnings_json_for(
        &self,
        range: &str,
        account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("earnings:{range}:{}", account.unwrap_or("default")));
        Ok(serde_json::json!({ "range": range, "account": account }))
    }

    fn request_for(&self, action: WebAction, account: Option<&str>) -> Result<(), WebActionError> {
        self.record(format!(
            "action:{action:?}:{}",
            account.unwrap_or("default")
        ));
        Ok(())
    }

    fn set_watch_slots_for(
        &self,
        _body: serde_json::Value,
        account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("slots:{}", account.unwrap_or("default")));
        Ok(serde_json::json!({ "ok": true, "account": account }))
    }

    fn get_config_json_for(&self, account: Option<&str>) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("get_config:{}", account.unwrap_or("default")));
        Ok(serde_json::json!({ "config": { "account": account } }))
    }

    fn update_config_json_for(
        &self,
        _body: serde_json::Value,
        account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("update_config:{}", account.unwrap_or("default")));
        Ok(serde_json::json!({ "ok": true, "account": account }))
    }

    fn add_channel_for(
        &self,
        body: serde_json::Value,
        account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        let login = body
            .get("login")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        self.record(format!(
            "add_channel:{login}:{}",
            account.unwrap_or("default")
        ));
        Ok(serde_json::json!({ "ok": true, "login": login, "account": account }))
    }

    fn remove_channel_for(
        &self,
        login: &str,
        account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!(
            "remove_channel:{login}:{}",
            account.unwrap_or("default")
        ));
        Ok(serde_json::json!({ "ok": true, "removed": login, "account": account }))
    }

    fn update_channel_override_for(
        &self,
        login: &str,
        _body: serde_json::Value,
        account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("override:{login}:{}", account.unwrap_or("default")));
        Ok(serde_json::json!({ "ok": true, "login": login, "account": account }))
    }

    fn list_accounts(&self) -> Result<serde_json::Value, WebApiError> {
        Ok(serde_json::json!({
            "accounts": [
                { "id": "main", "running": true },
                { "id": "alt", "running": false }
            ]
        }))
    }

    fn start_account(&self, account_id: &str) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("start_account:{account_id}"));
        Ok(serde_json::json!({ "ok": true, "account": account_id, "state": "running" }))
    }

    fn stop_account(&self, account_id: &str) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("stop_account:{account_id}"));
        Ok(serde_json::json!({ "ok": true, "account": account_id, "state": "stopped" }))
    }

    fn remove_account(
        &self,
        account_id: &str,
        delete_data: bool,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("remove_account:{account_id}:{delete_data}"));
        Ok(serde_json::json!({
            "ok": true,
            "account": account_id,
            "delete_data": delete_data
        }))
    }

    fn start_device_auth(&self, body: serde_json::Value) -> Result<serde_json::Value, WebApiError> {
        self.record(format!(
            "device_start:{}",
            body.get("target")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("none")
        ));
        Ok(serde_json::json!({ "user_code": "ABCD-1234", "target": body.get("target") }))
    }

    fn device_auth_status(&self, target: Option<&str>) -> Result<serde_json::Value, WebApiError> {
        self.record(format!("device_status:{}", target.unwrap_or("none")));
        Ok(serde_json::json!({ "status": "pending", "target": target }))
    }

    fn cancel_device_auth(
        &self,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        self.record(format!(
            "device_cancel:{}",
            body.get("target")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("none")
        ));
        Ok(serde_json::json!({ "ok": true, "canceled": true }))
    }

    fn import_auth_token(&self, body: serde_json::Value) -> Result<serde_json::Value, WebApiError> {
        let acct = body
            .get("account")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("none");
        self.record(format!("import_token:{acct}"));
        Ok(serde_json::json!({ "ok": true, "account": acct }))
    }
}

async fn start_multi_account_server() -> (
    SocketAddr,
    Arc<MultiAccountMockBackend>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let encoded = hash_password_with_iterations(b"test-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let backend = Arc::new(MultiAccountMockBackend::new());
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
    (addr, backend, stop_tx, handle)
}

#[tokio::test]
async fn default_backend_returns_503_for_account_and_auth_endpoints() {
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, csrf) = login_session(&client, &origin).await;

    for resp in [
        client
            .get(format!("{origin}/api/accounts"))
            .header(COOKIE, &cookie)
            .send()
            .await
            .unwrap(),
        client
            .post(format!("{origin}/api/accounts/alt/start"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .send()
            .await
            .unwrap(),
        client
            .post(format!("{origin}/api/accounts/alt/stop"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .send()
            .await
            .unwrap(),
        client
            .delete(format!("{origin}/api/accounts/alt"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .send()
            .await
            .unwrap(),
        client
            .post(format!("{origin}/api/auth/device/start"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap(),
        client
            .get(format!("{origin}/api/auth/device/status"))
            .header(COOKIE, &cookie)
            .send()
            .await
            .unwrap(),
        client
            .post(format!("{origin}/api/auth/device/cancel"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .json(&serde_json::json!({}))
            .send()
            .await
            .unwrap(),
        client
            .post(format!("{origin}/api/auth/import-token"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .json(&serde_json::json!({ "token": "synthetic" }))
            .send()
            .await
            .unwrap(),
    ] {
        assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    }

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn account_and_auth_routes_enforce_security_methods_validation_and_limits() {
    let (addr, backend, stop_tx, handle) = start_multi_account_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, csrf) = login_session(&client, &origin).await;

    // Unauthenticated GETs fail with 401.
    for path in ["/api/accounts", "/api/auth/device/status"] {
        let resp = client.get(format!("{origin}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
    }

    // Mutating routes enforce Origin (403), Session (401), and CSRF (403).
    for (method, path, body) in [
        (
            reqwest::Method::POST,
            "/api/accounts/alt/start",
            Some(serde_json::json!({})),
        ),
        (
            reqwest::Method::POST,
            "/api/accounts/alt/stop",
            Some(serde_json::json!({})),
        ),
        (reqwest::Method::DELETE, "/api/accounts/alt", None),
        (
            reqwest::Method::POST,
            "/api/auth/device/start",
            Some(serde_json::json!({})),
        ),
        (
            reqwest::Method::POST,
            "/api/auth/device/cancel",
            Some(serde_json::json!({})),
        ),
        (
            reqwest::Method::POST,
            "/api/auth/import-token",
            Some(serde_json::json!({ "token": "synthetic" })),
        ),
    ] {
        let mut req_no_origin = client
            .request(method.clone(), format!("{origin}{path}"))
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf);
        if let Some(ref b) = body {
            req_no_origin = req_no_origin.json(b);
        }
        assert_eq!(
            req_no_origin.send().await.unwrap().status(),
            reqwest::StatusCode::FORBIDDEN,
            "missing Origin should be 403 for {method} {path}"
        );

        let mut req_no_cookie = client
            .request(method.clone(), format!("{origin}{path}"))
            .header(ORIGIN, &origin)
            .header(CSRF_HEADER_NAME, &csrf);
        if let Some(ref b) = body {
            req_no_cookie = req_no_cookie.json(b);
        }
        assert_eq!(
            req_no_cookie.send().await.unwrap().status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "missing cookie should be 401 for {method} {path}"
        );

        let mut req_no_csrf = client
            .request(method.clone(), format!("{origin}{path}"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie);
        if let Some(ref b) = body {
            req_no_csrf = req_no_csrf.json(b);
        }
        assert_eq!(
            req_no_csrf.send().await.unwrap().status(),
            reqwest::StatusCode::FORBIDDEN,
            "missing CSRF should be 403 for {method} {path}"
        );
    }

    // 405 Method Not Allowed and 404 Not Found checks.
    for (method, path) in [
        (reqwest::Method::POST, "/api/accounts"),
        (reqwest::Method::DELETE, "/api/accounts"),
        (reqwest::Method::GET, "/api/accounts/alt/start"),
        (reqwest::Method::DELETE, "/api/accounts/alt/start"),
        (reqwest::Method::GET, "/api/accounts/alt/stop"),
        (reqwest::Method::DELETE, "/api/accounts/alt/stop"),
        (reqwest::Method::GET, "/api/accounts/alt"),
        (reqwest::Method::POST, "/api/accounts/alt"),
        (reqwest::Method::GET, "/api/auth/device/start"),
        (reqwest::Method::POST, "/api/auth/device/status"),
        (reqwest::Method::GET, "/api/auth/device/cancel"),
        (reqwest::Method::GET, "/api/auth/import-token"),
    ] {
        let resp = client
            .request(method.clone(), format!("{origin}{path}"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::METHOD_NOT_ALLOWED,
            "expected 405 for {method} {path}"
        );
    }

    for path in [
        "/api/accounts/",
        "/api/accounts/alt/unknown",
        "/api/auth/unknown",
    ] {
        let resp = client
            .get(format!("{origin}{path}"))
            .header(COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::NOT_FOUND,
            "expected 404 for {path}"
        );
    }

    // 400 validation errors on account IDs, delete_data, target, and invalid JSON.
    for bad_id in ["BadId", "bad.id", "aaaaaaaaaaaaaaaaaaaaaaaaaa"] {
        for (method, suffix) in [
            (reqwest::Method::POST, "/start"),
            (reqwest::Method::POST, "/stop"),
            (reqwest::Method::DELETE, ""),
        ] {
            let resp = client
                .request(method, format!("{origin}/api/accounts/{bad_id}{suffix}"))
                .header(ORIGIN, &origin)
                .header(COOKIE, &cookie)
                .header(CSRF_HEADER_NAME, &csrf)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
        }
    }

    for bad_flag in ["yes", "1", "TRUE", ""] {
        let resp = client
            .delete(format!("{origin}/api/accounts/alt?delete_data={bad_flag}"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    }
    let bare_flag = client
        .delete(format!("{origin}/api/accounts/alt?delete_data"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(bare_flag.status(), reqwest::StatusCode::BAD_REQUEST);

    for bad_target in ["", "BAD", "bad-target", "a.b", "aaaaaaaaaaaaaaaaaaaaaaaaaa"] {
        let resp = client
            .get(format!(
                "{origin}/api/auth/device/status?target={bad_target}"
            ))
            .header(COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    }

    for path in [
        "/api/auth/device/start",
        "/api/auth/device/cancel",
        "/api/auth/import-token",
    ] {
        let bad_json = client
            .post(format!("{origin}{path}"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .body("not-json")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_json.status(), reqwest::StatusCode::BAD_REQUEST);

        let too_big = client
            .post(format!("{origin}{path}"))
            .header(ORIGIN, &origin)
            .header(COOKIE, &cookie)
            .header(CSRF_HEADER_NAME, &csrf)
            .body(vec![b' '; MAX_AUTH_BODY_BYTES + 1])
            .send()
            .await
            .unwrap();
        assert_eq!(too_big.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    }

    // Empty body on import-token is 400 (token payload is required).
    let empty_import = client
        .post(format!("{origin}/api/auth/import-token"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(empty_import.status(), reqwest::StatusCode::BAD_REQUEST);

    // Happy paths for all new routes.
    let list_resp = client
        .get(format!("{origin}/api/accounts"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(list_resp.status(), reqwest::StatusCode::OK);
    let list_json: serde_json::Value = list_resp.json().await.unwrap();
    assert_eq!(list_json["accounts"][1]["id"], "alt");

    let start_resp = client
        .post(format!("{origin}/api/accounts/alt/start"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(start_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        start_resp.json::<serde_json::Value>().await.unwrap()["state"],
        "running"
    );

    let stop_resp = client
        .post(format!("{origin}/api/accounts/alt/stop"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(stop_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        stop_resp.json::<serde_json::Value>().await.unwrap()["state"],
        "stopped"
    );

    let del_default = client
        .delete(format!("{origin}/api/accounts/alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_default.status(), reqwest::StatusCode::OK);
    assert_eq!(
        del_default.json::<serde_json::Value>().await.unwrap()["delete_data"],
        false
    );

    let del_false = client
        .delete(format!("{origin}/api/accounts/alt?delete_data=false"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_false.status(), reqwest::StatusCode::OK);
    assert_eq!(
        del_false.json::<serde_json::Value>().await.unwrap()["delete_data"],
        false
    );

    let del_true = client
        .delete(format!("{origin}/api/accounts/alt?delete_data=true"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_true.status(), reqwest::StatusCode::OK);
    assert_eq!(
        del_true.json::<serde_json::Value>().await.unwrap()["delete_data"],
        true
    );

    let dev_start = client
        .post(format!("{origin}/api/auth/device/start"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "target": "__new__" }))
        .send()
        .await
        .unwrap();
    assert_eq!(dev_start.status(), reqwest::StatusCode::OK);
    assert_eq!(
        dev_start.json::<serde_json::Value>().await.unwrap()["user_code"],
        "ABCD-1234"
    );

    for (query, expected) in [
        ("", serde_json::Value::Null),
        ("?target=__new__", serde_json::json!("__new__")),
        ("?target=alt_1", serde_json::json!("alt_1")),
    ] {
        let status_resp = client
            .get(format!("{origin}/api/auth/device/status{query}"))
            .header(COOKIE, &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(status_resp.status(), reqwest::StatusCode::OK);
        assert_eq!(
            status_resp.json::<serde_json::Value>().await.unwrap()["target"],
            expected
        );
    }

    let dev_cancel = client
        .post(format!("{origin}/api/auth/device/cancel"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(dev_cancel.status(), reqwest::StatusCode::OK);
    assert_eq!(
        dev_cancel.json::<serde_json::Value>().await.unwrap()["canceled"],
        true
    );

    let import_resp = client
        .post(format!("{origin}/api/auth/import-token"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "account": "alt", "token": "synthetic-token" }))
        .send()
        .await
        .unwrap();
    assert_eq!(import_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        import_resp.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    let recorded = lock_mutex(&backend.recorded).clone();
    assert!(recorded.contains(&String::from("start_account:alt")));
    assert!(recorded.contains(&String::from("stop_account:alt")));
    assert!(recorded.contains(&String::from("remove_account:alt:false")));
    assert!(recorded.contains(&String::from("remove_account:alt:true")));
    assert!(recorded.contains(&String::from("device_start:__new__")));
    assert!(recorded.contains(&String::from("device_status:__new__")));
    assert!(recorded.contains(&String::from("device_status:alt_1")));
    assert!(recorded.contains(&String::from("device_cancel:none")));
    assert!(recorded.contains(&String::from("import_token:alt")));

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn account_query_forwarding_validation_and_per_account_claim_rate_limit() {
    let (addr, backend, stop_tx, handle) = start_multi_account_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, csrf) = login_session(&client, &origin).await;

    // Invalid ?account= returns 400 across all 12 endpoints.
    for bad_q in [
        "?account=",
        "?account",
        "?account=BAD",
        "?account=a.b",
        "?account=aaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        for (method, path, body) in [
            (reqwest::Method::GET, "/api/status", None),
            (reqwest::Method::GET, "/api/dashboard", None),
            (reqwest::Method::GET, "/api/earnings", None),
            (reqwest::Method::GET, "/api/events", None),
            (reqwest::Method::POST, "/api/actions/reload-config", None),
            (reqwest::Method::POST, "/api/actions/claim-drops", None),
            (
                reqwest::Method::POST,
                "/api/slots",
                Some(serde_json::json!({ "slots": [] })),
            ),
            (reqwest::Method::GET, "/api/config", None),
            (
                reqwest::Method::PUT,
                "/api/config",
                Some(serde_json::json!({})),
            ),
            (
                reqwest::Method::POST,
                "/api/channels",
                Some(serde_json::json!({ "login": "shroud" })),
            ),
            (reqwest::Method::DELETE, "/api/channels/shroud", None),
            (
                reqwest::Method::PUT,
                "/api/channels/shroud/override",
                Some(serde_json::json!({})),
            ),
        ] {
            let mut req = client
                .request(method.clone(), format!("{origin}{path}{bad_q}"))
                .header(ORIGIN, &origin)
                .header(COOKIE, &cookie)
                .header(CSRF_HEADER_NAME, &csrf);
            if let Some(ref b) = body {
                req = req.json(b);
            }
            assert_eq!(
                req.send().await.unwrap().status(),
                reqwest::StatusCode::BAD_REQUEST,
                "expected 400 for {method} {path}{bad_q}"
            );
        }
    }

    // Valid ?account=alt forwards to `_for` backend methods.
    let status = client
        .get(format!("{origin}/api/status?account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(status.status(), reqwest::StatusCode::OK);
    assert_eq!(
        status.json::<serde_json::Value>().await.unwrap()["status"]["account"],
        "alt"
    );

    let dash = client
        .get(format!("{origin}/api/dashboard?account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(dash.status(), reqwest::StatusCode::OK);
    assert_eq!(
        dash.json::<serde_json::Value>().await.unwrap()["dashboard"]["account"],
        "alt"
    );

    let earn = client
        .get(format!("{origin}/api/earnings?range=7d&account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(earn.status(), reqwest::StatusCode::OK);
    assert_eq!(
        earn.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    let reload = client
        .post(format!("{origin}/api/actions/reload-config?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(reload.status(), reqwest::StatusCode::ACCEPTED);

    let slots = client
        .post(format!("{origin}/api/slots?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "slots": ["shroud"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(slots.status(), reqwest::StatusCode::OK);
    assert_eq!(
        slots.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    let get_cfg = client
        .get(format!("{origin}/api/config?account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(get_cfg.status(), reqwest::StatusCode::OK);
    assert_eq!(
        get_cfg.json::<serde_json::Value>().await.unwrap()["config"]["account"],
        "alt"
    );

    let put_cfg = client
        .put(format!("{origin}/api/config?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "farm_drops": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_cfg.status(), reqwest::StatusCode::OK);
    assert_eq!(
        put_cfg.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    let add_ch = client
        .post(format!("{origin}/api/channels?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "login": "shroud" }))
        .send()
        .await
        .unwrap();
    assert_eq!(add_ch.status(), reqwest::StatusCode::CREATED);
    assert_eq!(
        add_ch.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    let ov_ch = client
        .put(format!("{origin}/api/channels/shroud/override?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .json(&serde_json::json!({ "farm_drops": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(ov_ch.status(), reqwest::StatusCode::OK);
    assert_eq!(
        ov_ch.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    let del_ch = client
        .delete(format!("{origin}/api/channels/shroud?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_ch.status(), reqwest::StatusCode::OK);
    assert_eq!(
        del_ch.json::<serde_json::Value>().await.unwrap()["account"],
        "alt"
    );

    // Per-account claim-drops rate limiting: claiming on `alt` does not rate-limit `main` or default.
    let claim_alt = client
        .post(format!("{origin}/api/actions/claim-drops?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(claim_alt.status(), reqwest::StatusCode::ACCEPTED);

    let claim_alt_again = client
        .post(format!("{origin}/api/actions/claim-drops?account=alt"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(
        claim_alt_again.status(),
        reqwest::StatusCode::TOO_MANY_REQUESTS
    );

    let claim_main = client
        .post(format!("{origin}/api/actions/claim-drops?account=main"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(claim_main.status(), reqwest::StatusCode::ACCEPTED);

    let claim_default = client
        .post(format!("{origin}/api/actions/claim-drops"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(claim_default.status(), reqwest::StatusCode::ACCEPTED);

    let recorded = lock_mutex(&backend.recorded).clone();
    for expected in [
        "earnings:7d:alt",
        "action:ReloadConfig:alt",
        "slots:alt",
        "get_config:alt",
        "update_config:alt",
        "add_channel:shroud:alt",
        "override:shroud:alt",
        "remove_channel:shroud:alt",
        "action:ClaimDrops:alt",
        "action:ClaimDrops:main",
        "action:ClaimDrops:default",
    ] {
        assert!(
            recorded.iter().any(|entry| entry == expected),
            "missing {expected} in {recorded:?}"
        );
    }

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn per_account_sse_cache_isolates_coalesces_evicts_and_invalidates() {
    let (addr, backend, stop_tx, handle) = start_multi_account_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");
    let (cookie, csrf) = login_session(&client, &origin).await;

    // Stream scoped to `alt` receives `alt` frames, not `main` or default.
    let mut sse_alt1 = client
        .get(format!("{origin}/api/events?account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(sse_alt1.status(), reqwest::StatusCode::OK);
    let alt_chunk1 = String::from_utf8_lossy(&sse_alt1.chunk().await.unwrap().unwrap()).to_string();
    assert!(alt_chunk1.contains("host-alt"), "{alt_chunk1}");
    assert!(alt_chunk1.contains("\"account\":\"alt\""), "{alt_chunk1}");
    assert_eq!(backend.dashboard_calls_for(Some("alt")), 1);

    // Concurrent stream for `alt` coalesces within window.
    let mut sse_alt2 = client
        .get(format!("{origin}/api/events?account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    let alt_chunk2 = String::from_utf8_lossy(&sse_alt2.chunk().await.unwrap().unwrap()).to_string();
    assert_eq!(alt_chunk1, alt_chunk2);
    assert_eq!(backend.dashboard_calls_for(Some("alt")), 1);

    // Stream for `main` builds its own isolated snapshot.
    let mut sse_main = client
        .get(format!("{origin}/api/events?account=main"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    let main_chunk = String::from_utf8_lossy(&sse_main.chunk().await.unwrap().unwrap()).to_string();
    assert!(main_chunk.contains("host-main"), "{main_chunk}");
    assert!(!main_chunk.contains("host-alt"), "{main_chunk}");
    assert_eq!(backend.dashboard_calls_for(Some("main")), 1);

    // Unscoped stream builds its own default snapshot.
    let mut sse_default = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    let default_chunk =
        String::from_utf8_lossy(&sse_default.chunk().await.unwrap().unwrap()).to_string();
    assert!(default_chunk.contains("host-default"), "{default_chunk}");
    assert_eq!(backend.dashboard_calls_for(None), 1);

    drop(sse_alt1);
    drop(sse_alt2);
    drop(sse_main);
    drop(sse_default);

    // Mutating endpoint invalidates the SSE cache so `alt` rebuilds.
    let start_alt = client
        .post(format!("{origin}/api/accounts/alt/start"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(start_alt.status(), reqwest::StatusCode::OK);

    let mut sse_alt3 = client
        .get(format!("{origin}/api/events?account=alt"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    let _ = sse_alt3.chunk().await.unwrap().unwrap();
    assert_eq!(backend.dashboard_calls_for(Some("alt")), 2);
    drop(sse_alt3);

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn per_account_caches_evict_oldest_beyond_max_entries() {
    // Direct state check: bounded eviction keeps both SSE cache and last_claim_drops <= 16 entries.
    let encoded = hash_password_with_iterations(b"pw", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let (_, state_stop_rx) = watch::channel(false);
    let cfg = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8787),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let state = Arc::new(
        WebServerState::new(
            &cfg,
            Arc::new(MultiAccountMockBackend::new()),
            state_stop_rx,
        )
        .unwrap(),
    );
    let (cookie, csrf) = lock_mutex(&state.sessions).issue(Instant::now()).unwrap();
    for idx in 0..20 {
        let acct = format!("acct_{idx}");
        let req = format!(
            "POST /api/actions/claim-drops?account={acct} HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n{CSRF_HEADER_NAME}: {csrf}\r\n\r\n"
        );
        assert_eq!(handle_fuzz_bytes(&state, req.as_bytes()).await, 202);
    }
    assert_eq!(
        lock_mutex(&state.last_claim_drops).len(),
        MAX_ACCOUNT_CACHE_ENTRIES
    );
    for idx in 0..20 {
        let acct = format!("acct_{idx}");
        let snap = get_or_build_sse_snapshot(&state, Some(&acct)).await;
        assert!(snap.is_some());
    }
    assert_eq!(
        lock_mutex(&state.sse_cache).entries.len(),
        MAX_ACCOUNT_CACHE_ENTRIES
    );
}

#[tokio::test]
async fn handle_fuzz_bytes_covers_account_and_auth_routes() {
    let encoded = hash_password_with_iterations(b"pw", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let (_, stop_rx) = watch::channel(false);
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8787),
        password_hash: hash,
        allowed_hosts: Vec::new(),
        allow_non_loopback: false,
    };
    let state = Arc::new(
        WebServerState::new(&config, Arc::new(MultiAccountMockBackend::new()), stop_rx).unwrap(),
    );
    let (cookie, csrf) = lock_mutex(&state.sessions).issue(Instant::now()).unwrap();

    for (raw, expected) in [
        (
            format!("GET /api/accounts HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n\r\n"),
            200,
        ),
        (
            format!("POST /api/accounts/alt/start HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n{CSRF_HEADER_NAME}: {csrf}\r\n\r\n"),
            200,
        ),
        (
            format!("DELETE /api/accounts/.. HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n{CSRF_HEADER_NAME}: {csrf}\r\n\r\n"),
            400,
        ),
        (
            format!("GET /api/auth/device/status?target=__new__ HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n\r\n"),
            200,
        ),
        (
            format!("POST /api/auth/device/start HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n{CSRF_HEADER_NAME}: {csrf}\r\n\r\n{{\"target\":\"alt\"}}"),
            200,
        ),
    ] {
        assert_eq!(handle_fuzz_bytes(&state, raw.as_bytes()).await, expected);
    }

    let import_head = format!(
        "POST /api/auth/import-token HTTP/1.1\r\nHost: 127.0.0.1:8787\r\nOrigin: http://127.0.0.1:8787\r\nCookie: {SESSION_COOKIE_NAME}={cookie}\r\n{CSRF_HEADER_NAME}: {csrf}\r\n\r\n"
    );
    let mut exact_auth = import_head.as_bytes().to_vec();
    exact_auth.extend(std::iter::repeat_n(b' ', MAX_AUTH_BODY_BYTES));
    assert_eq!(handle_fuzz_bytes(&state, &exact_auth).await, 400);

    let mut over_auth = import_head.as_bytes().to_vec();
    over_auth.extend(std::iter::repeat_n(b' ', MAX_AUTH_BODY_BYTES + 1));
    assert_eq!(handle_fuzz_bytes(&state, &over_auth).await, 413);
}

#[tokio::test]
async fn embedded_geist_fonts_woff2_are_served_with_immutable_cache_etag_304_and_security_headers()
{
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    for (path, expected_bytes) in [
        ("/fonts/geist-latin-var.woff2", GEIST_FONT_WOFF2),
        ("/fonts/geist-mono-latin-var.woff2", GEIST_MONO_FONT_WOFF2),
    ] {
        assert!(
            INDEX_HTML.contains(&format!(
                r#"<link rel="preload" href="{path}" as="font" type="font/woff2" crossorigin>"#
            )),
            "index.html must preload {path}"
        );

        let resp = client.get(format!("{origin}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(resp.headers().get(CONTENT_TYPE).unwrap(), "font/woff2");
        assert!(resp.headers().contains_key(CONTENT_SECURITY_POLICY));
        assert_eq!(
            resp.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(resp.headers().get(REFERRER_POLICY).unwrap(), "no-referrer");
        let cache_ctrl = resp.headers().get(CACHE_CONTROL).unwrap().to_str().unwrap();
        assert!(cache_ctrl.contains("immutable"), "{cache_ctrl}");
        assert_eq!(cache_ctrl, "private, max-age=31536000, immutable");
        let etag = resp
            .headers()
            .get(ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(!etag.is_empty());

        let body = resp.bytes().await.unwrap();
        assert!(body.starts_with(b"wOF2"));
        assert_eq!(body.as_ref(), expected_bytes);

        // Matching If-None-Match returns 304 Not Modified with security headers & Cache-Control.
        let not_mod = client
            .get(format!("{origin}{path}"))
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
        assert_eq!(
            not_mod.headers().get(CACHE_CONTROL).unwrap(),
            "private, max-age=31536000, immutable"
        );
        assert_eq!(not_mod.headers().get(ETAG).unwrap(), etag.as_str());
        assert!(not_mod.bytes().await.unwrap().is_empty());

        // Non-GET methods return 405 Method Not Allowed.
        let post_resp = client
            .post(format!("{origin}{path}"))
            .header(ORIGIN, &origin)
            .send()
            .await
            .unwrap();
        assert_eq!(post_resp.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

        // Disallowed Host is rejected with 421.
        let rebind = client
            .get(format!("{origin}{path}"))
            .header(HOST, "evil.example:8787")
            .send()
            .await
            .unwrap();
        assert_eq!(rebind.status(), reqwest::StatusCode::MISDIRECTED_REQUEST);
    }

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn favicon_svg_is_served_with_etag_304_and_security_headers() {
    assert!(
        INDEX_HTML.contains(r#"<link rel="icon" type="image/svg+xml" href="/favicon.svg">"#),
        "index.html must reference /favicon.svg"
    );

    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    let resp = client
        .get(format!("{origin}/favicon.svg"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(resp.headers().get(CONTENT_TYPE).unwrap(), "image/svg+xml");
    assert!(resp.headers().contains_key(CONTENT_SECURITY_POLICY));
    assert_eq!(
        resp.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
        "nosniff"
    );
    assert_eq!(resp.headers().get(REFERRER_POLICY).unwrap(), "no-referrer");
    assert_eq!(
        resp.headers().get(CACHE_CONTROL).unwrap(),
        "private, max-age=86400"
    );
    let etag = resp
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(!etag.is_empty());

    let body = resp.bytes().await.unwrap();
    assert!(body.starts_with(b"<svg"));
    assert_eq!(body.as_ref(), FAVICON_SVG);

    let not_mod = client
        .get(format!("{origin}/favicon.svg"))
        .header(IF_NONE_MATCH, &etag)
        .send()
        .await
        .unwrap();
    assert_eq!(not_mod.status(), reqwest::StatusCode::NOT_MODIFIED);
    assert_eq!(not_mod.headers().get(ETAG).unwrap(), etag.as_str());
    assert!(not_mod.bytes().await.unwrap().is_empty());

    let post_resp = client
        .post(format!("{origin}/favicon.svg"))
        .header(ORIGIN, &origin)
        .send()
        .await
        .unwrap();
    assert_eq!(post_resp.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

    let rebind = client
        .get(format!("{origin}/favicon.svg"))
        .header(HOST, "evil.example:8787")
        .send()
        .await
        .unwrap();
    assert_eq!(rebind.status(), reqwest::StatusCode::MISDIRECTED_REQUEST);

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn sse_closes_without_delivering_events_after_logout() {
    let (addr, backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    let login = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, &origin)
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
    let csrf = login.json::<serde_json::Value>().await.unwrap()["csrf"]
        .as_str()
        .unwrap()
        .to_string();

    let mut sse = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &cookie_pair)
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), reqwest::StatusCode::OK);
    let first = sse.chunk().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("event: status"));

    let logout = client
        .post(format!("{origin}/api/logout"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(logout.status(), reqwest::StatusCode::NO_CONTENT);

    let _ = backend.tx.send(WebEvent {
        event: String::from("DropClaim"),
        message: String::from("post-logout-secret"),
        timestamp_unix: 1_700_000_001,
    });

    let next_chunk = tokio::time::timeout(std::time::Duration::from_secs(2), sse.chunk())
        .await
        .expect("SSE stream should close promptly after logout")
        .unwrap();
    assert!(
        next_chunk.is_none(),
        "expected clean EOF after logout, got {:?}",
        next_chunk.as_ref().map(|b| String::from_utf8_lossy(b))
    );

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn cookie_tossing_resilience_accepts_valid_session_and_logout_revokes_it() {
    let (addr, _backend, stop_tx, handle) = start_test_server().await;
    let client = reqwest::Client::new();
    let origin = format!("http://{addr}");

    let login = client
        .post(format!("{origin}/api/login"))
        .header(ORIGIN, &origin)
        .json(&serde_json::json!({ "password": "test-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), reqwest::StatusCode::OK);
    let valid_cookie = login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    let csrf = login.json::<serde_json::Value>().await.unwrap()["csrf"]
        .as_str()
        .unwrap()
        .to_string();

    let tossed_cookie = format!("tm_session=bogus_attacker_cookie; {valid_cookie}");

    // GET /api/status succeeds with leading bogus cookie.
    let status_resp = client
        .get(format!("{origin}/api/status"))
        .header(COOKIE, &tossed_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(status_resp.status(), reqwest::StatusCode::OK);

    // POST action with CSRF succeeds with leading bogus cookie.
    let action_resp = client
        .post(format!("{origin}/api/actions/reload-config"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &tossed_cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(action_resp.status(), reqwest::StatusCode::ACCEPTED);

    // SSE /api/events succeeds with leading bogus cookie.
    let mut sse = client
        .get(format!("{origin}/api/events"))
        .header(COOKIE, &tossed_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), reqwest::StatusCode::OK);
    let first = sse.chunk().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("event: status"));
    drop(sse);

    // Exceeding the 16-cookie cap causes the 17th valid cookie to be ignored.
    let mut capped_parts = vec!["tm_session=bogus"; 16];
    capped_parts.push(&valid_cookie);
    let capped_header = capped_parts.join("; ");
    let capped_resp = client
        .get(format!("{origin}/api/status"))
        .header(COOKIE, capped_header)
        .send()
        .await
        .unwrap();
    assert_eq!(capped_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // POST /api/logout succeeds with leading bogus cookie and revokes the valid session.
    let logout_resp = client
        .post(format!("{origin}/api/logout"))
        .header(ORIGIN, &origin)
        .header(COOKIE, &tossed_cookie)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(logout_resp.status(), reqwest::StatusCode::NO_CONTENT);

    let after_logout = client
        .get(format!("{origin}/api/status"))
        .header(COOKIE, &valid_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(after_logout.status(), reqwest::StatusCode::UNAUTHORIZED);

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}

#[tokio::test]
async fn hsts_and_secure_cookie_reflect_https_origin_and_forwarded_proto() {
    let encoded = hash_password_with_iterations(b"hsts-secret", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    let hash = PasswordHash::parse(&encoded).unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let (bound_tx, bound_rx) = oneshot::channel();
    let config = WebServerConfig {
        bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        password_hash: hash,
        allowed_hosts: vec![String::from("admin.tailnet.ts.net:8787")],
        allow_non_loopback: false,
    };
    let backend: Arc<dyn WebBackend> = Arc::new(MockBackend::new());
    let handle = tokio::spawn(async move {
        serve(config, backend, stop_rx, move |addr| {
            let _ = bound_tx.send(addr);
        })
        .await
        .unwrap();
    });
    let base = format!("http://{}", bound_rx.await.unwrap());
    let client = reqwest::Client::new();

    // Plain HTTP and X-Forwarded-Proto starting with "http" omit HSTS.
    for forwarded in [None, Some("http, https")] {
        let mut req = client.get(format!("{base}/"));
        if let Some(proto) = forwarded {
            req = req.header("x-forwarded-proto", proto);
        }
        let resp = req.send().await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert!(!resp.headers().contains_key(STRICT_TRANSPORT_SECURITY));
    }

    // X-Forwarded-Proto: HTTPS, http emits HSTS.
    let forwarded_resp = client
        .get(format!("{base}/"))
        .header(HOST, "admin.tailnet.ts.net:8787")
        .header("x-forwarded-proto", " HTTPS , http")
        .send()
        .await
        .unwrap();
    assert_eq!(forwarded_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        forwarded_resp
            .headers()
            .get(STRICT_TRANSPORT_SECURITY)
            .unwrap(),
        "max-age=31536000"
    );

    // Origin: https://... emits HSTS and Secure cookie on login.
    let origin_login = client
        .post(format!("{base}/api/login"))
        .header(HOST, "admin.tailnet.ts.net:8787")
        .header(ORIGIN, "https://admin.tailnet.ts.net:8787")
        .json(&serde_json::json!({ "password": "hsts-secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(origin_login.status(), reqwest::StatusCode::OK);
    assert_eq!(
        origin_login
            .headers()
            .get(STRICT_TRANSPORT_SECURITY)
            .unwrap(),
        "max-age=31536000"
    );
    let set_cookie = origin_login
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(set_cookie.contains("Secure"));
    let cookie_pair = set_cookie.split(';').next().unwrap().to_string();
    let csrf = origin_login.json::<serde_json::Value>().await.unwrap()["csrf"]
        .as_str()
        .unwrap()
        .to_string();

    // Logout with X-Forwarded-Proto: https sets Secure + HSTS.
    let forwarded_logout = client
        .post(format!("{base}/api/logout"))
        .header(HOST, "admin.tailnet.ts.net:8787")
        .header(ORIGIN, "http://admin.tailnet.ts.net:8787")
        .header("x-forwarded-proto", "https")
        .header(COOKIE, &cookie_pair)
        .header(CSRF_HEADER_NAME, &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(forwarded_logout.status(), reqwest::StatusCode::NO_CONTENT);
    assert_eq!(
        forwarded_logout
            .headers()
            .get(STRICT_TRANSPORT_SECURITY)
            .unwrap(),
        "max-age=31536000"
    );
    assert!(forwarded_logout
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("Secure"));

    let _ = stop_tx.send(true);
    handle.await.unwrap();
}
