#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tm_auth::{hash_password_with_iterations, PasswordHash, WEB_PBKDF2_MIN_ITERATIONS};
use tokio::sync::{broadcast, oneshot, watch};

use super::*;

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
