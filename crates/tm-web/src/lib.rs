//! Opt-in authenticated local Web UI server built on `hyper` 1.x.
//!
//! Disabled by default. Enforces Host allowlisting (DNS-rebinding defense),
//! Origin + CSRF checks on state-changing requests, PBKDF2-HMAC-SHA256 login
//! with failure throttling, bounded connections/headers/bodies, strict CSP,
//! and live Server-Sent Events (`GET /api/events`).

use std::collections::VecDeque;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{
    CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, COOKIE, HOST, ORIGIN, REFERRER_POLICY,
    RETRY_AFTER, SET_COOKIE, X_CONTENT_TYPE_OPTIONS,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tm_auth::{PasswordHash, SessionStore, WebAuthError};
use tm_net::{bind_listener, ListenError};
use tokio::sync::{broadcast, mpsc, watch, OwnedSemaphorePermit, Semaphore};

const SESSION_COOKIE_NAME: &str = "tm_session";
const CSRF_HEADER_NAME: &str = "x-tm-csrf";
const MAX_CONCURRENT_CONNECTIONS: usize = 32;
const MAX_SSE_STREAMS: usize = 4;
const MAX_HEADER_BUF_BYTES: usize = 8 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024;
const MAX_LOGIN_BODY_BYTES: usize = 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const LOGIN_WINDOW: Duration = Duration::from_secs(15 * 60);
const LOGIN_MAX_FAILURES: usize = 5;
const CLAIM_DROPS_MIN_INTERVAL: Duration = Duration::from_secs(60);
const SSE_STATUS_INTERVAL: Duration = Duration::from_secs(5);
const SSE_PING_INTERVAL: Duration = Duration::from_secs(15);

const INDEX_HTML: &str = include_str!("../assets/index.html");
const APP_CSS: &str = include_str!("../assets/app.css");
const APP_JS: &str = include_str!("../assets/app.js");

const CSP_HEADER: &str =
    "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";

/// Safe control actions exposed to authenticated Web UI sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebAction {
    ReloadConfig,
    ClaimDrops,
}

/// Errors returned when an authenticated action cannot be dispatched.
#[derive(Debug, Error)]
pub enum WebActionError {
    #[error("action rate-limited; retry after {retry_after_seconds}s")]
    RateLimited { retry_after_seconds: u64 },
    #[error("{0}")]
    Unavailable(String),
}

/// Sanitized live notification pushed over SSE (`event: notify`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebEvent {
    pub event: String,
    pub message: String,
    pub timestamp_unix: u64,
}

/// Application boundary consumed by [`serve`]. Keeps `tm-web` independent of `tm-app`.
pub trait WebBackend: Send + Sync + 'static {
    /// Returns the same sanitized JSON document printed by `--status`.
    fn status_json(&self) -> serde_json::Value;
    /// Subscribes to live sanitized notifications.
    fn subscribe(&self) -> broadcast::Receiver<WebEvent>;
    /// Requests a safe control action (`reload-config` or `claim-drops`).
    fn request(&self, action: WebAction) -> Result<(), WebActionError>;
}

/// Configuration for [`serve`].
#[derive(Clone)]
pub struct WebServerConfig {
    pub bind: SocketAddr,
    pub password_hash: PasswordHash,
    pub allowed_hosts: Vec<String>,
    pub allow_non_loopback: bool,
}

#[derive(Debug, Error)]
pub enum WebServerError {
    #[error(transparent)]
    Listen(#[from] ListenError),
    #[error(transparent)]
    Auth(#[from] WebAuthError),
}

/// Shared state for request handling (also exposed for fuzzing and unit tests).
pub struct WebServerState {
    password_hash: PasswordHash,
    allowed_hosts: Vec<String>,
    sessions: Mutex<SessionStore>,
    login_throttle: Mutex<LoginThrottle>,
    login_gate: Arc<Semaphore>,
    last_claim_drops: Mutex<Option<Instant>>,
    sse_slots: Arc<Semaphore>,
    backend: Arc<dyn WebBackend>,
    stop_rx: watch::Receiver<bool>,
}

impl WebServerState {
    pub fn new(
        config: &WebServerConfig,
        backend: Arc<dyn WebBackend>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<Self, WebAuthError> {
        let port = config.bind.port();
        let mut allowed = vec![
            config.bind.to_string().to_ascii_lowercase(),
            format!("localhost:{port}"),
            format!("127.0.0.1:{port}"),
            format!("[::1]:{port}"),
        ];
        if port == 80 || port == 443 {
            allowed.push(String::from("localhost"));
            allowed.push(String::from("127.0.0.1"));
            allowed.push(String::from("[::1]"));
        }
        for host in &config.allowed_hosts {
            let normalized = host.trim().to_ascii_lowercase();
            if !normalized.is_empty() && !allowed.contains(&normalized) {
                allowed.push(normalized);
            }
        }
        Ok(Self {
            password_hash: config.password_hash.clone(),
            allowed_hosts: allowed,
            sessions: Mutex::new(SessionStore::new()?),
            login_throttle: Mutex::new(LoginThrottle::default()),
            login_gate: Arc::new(Semaphore::new(1)),
            last_claim_drops: Mutex::new(None),
            sse_slots: Arc::new(Semaphore::new(MAX_SSE_STREAMS)),
            backend,
            stop_rx,
        })
    }

    fn is_host_allowed(&self, host: &str) -> bool {
        let normalized = host.trim().to_ascii_lowercase();
        self.allowed_hosts
            .iter()
            .any(|allowed| allowed == &normalized)
    }
}

#[derive(Default)]
struct LoginThrottle {
    failures: VecDeque<Instant>,
    locked_until: Option<Instant>,
}

impl LoginThrottle {
    fn retry_after(&mut self, now: Instant) -> Option<u64> {
        self.prune(now);
        self.locked_until
            .filter(|until| *until > now)
            .map(|until| until.saturating_duration_since(now).as_secs().max(1))
    }

    fn record_failure(&mut self, now: Instant) {
        self.prune(now);
        self.failures.push_back(now);
        if self.failures.len() >= LOGIN_MAX_FAILURES {
            self.locked_until = Some(now + LOGIN_WINDOW);
            self.failures.clear();
        }
    }

    fn reset(&mut self) {
        self.failures.clear();
        self.locked_until = None;
    }

    fn prune(&mut self, now: Instant) {
        if self.locked_until.is_some_and(|until| until <= now) {
            self.locked_until = None;
        }
        while let Some(&front) = self.failures.front() {
            if now.saturating_duration_since(front) >= LOGIN_WINDOW {
                self.failures.pop_front();
            } else {
                break;
            }
        }
    }
}

struct SseBody {
    rx: mpsc::Receiver<Bytes>,
    _permit: OwnedSemaphorePermit,
}

impl Body for SseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

enum WebBody {
    Full(Full<Bytes>),
    Stream(SseBody),
}

impl Body for WebBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Full(full) => Pin::new(full).poll_frame(cx),
            Self::Stream(stream) => Pin::new(stream).poll_frame(cx),
        }
    }
}

/// Runs the opt-in Web UI HTTP/1.1 server until `stop_rx` signals shutdown.
pub async fn serve(
    config: WebServerConfig,
    backend: Arc<dyn WebBackend>,
    mut stop_rx: watch::Receiver<bool>,
    on_bound: impl FnOnce(SocketAddr),
) -> Result<(), WebServerError> {
    let listener = bind_listener(config.bind, config.allow_non_loopback).await?;
    let bound_addr = listener.local_addr().map_err(ListenError::Bind)?;
    let mut effective_config = config;
    effective_config.bind = bound_addr;
    let state = Arc::new(WebServerState::new(
        &effective_config,
        backend,
        stop_rx.clone(),
    )?);
    let conn_slots = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    on_bound(bound_addr);

    loop {
        tokio::select! {
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, _peer)) = accepted else {
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                };
                let Ok(permit) = Arc::clone(&conn_slots).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let state = Arc::clone(&state);
                let mut conn_stop = stop_rx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let io = TokioIo::new(stream);
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = Arc::clone(&state);
                        async move { Ok::<_, Infallible>(handle_incoming(state, req).await) }
                    });
                    let conn = http1::Builder::new()
                        .timer(TokioTimer::new())
                        .max_buf_size(MAX_HEADER_BUF_BYTES)
                        .header_read_timeout(HEADER_READ_TIMEOUT)
                        .serve_connection(io, service);
                    tokio::pin!(conn);
                    tokio::select! {
                        result = &mut conn => {
                            if let Err(error) = result {
                                tracing::debug!(task = "web-ui", %error, "connection closed");
                            }
                        }
                        () = wait_for_stop(&mut conn_stop) => {
                            conn.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(Duration::from_secs(2), conn).await;
                        }
                    }
                });
            }
        }
    }
    Ok(())
}

async fn wait_for_stop(stop_rx: &mut watch::Receiver<bool>) {
    while !*stop_rx.borrow() {
        if stop_rx.changed().await.is_err() {
            break;
        }
    }
}

async fn handle_incoming(state: Arc<WebServerState>, req: Request<Incoming>) -> Response<WebBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let headers = req.headers().clone();
    let limit = if path == "/api/login" {
        MAX_LOGIN_BODY_BYTES
    } else {
        MAX_BODY_BYTES
    };
    let body_bytes = match tokio::time::timeout(
        BODY_READ_TIMEOUT,
        Limited::new(req.into_body(), limit).collect(),
    )
    .await
    {
        Ok(Ok(collected)) => collected.to_bytes(),
        Ok(Err(_)) => {
            return json_error(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
        }
        Err(_) => {
            return json_error(StatusCode::REQUEST_TIMEOUT, "request body read timed out");
        }
    };
    dispatch_request(&state, &method, &path, &headers, &body_bytes).await
}

/// Fuzz-friendly entry point exercising Host/Origin/Cookie/CSRF/JSON/routing
/// checks on raw HTTP-like input without opening a socket.
pub async fn handle_fuzz_bytes(state: &Arc<WebServerState>, input: &[u8]) -> u16 {
    let text = String::from_utf8_lossy(input);
    let mut sections = text.splitn(2, "\r\n\r\n");
    let head = sections.next().unwrap_or("");
    let body = sections.next().unwrap_or("").as_bytes();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let Ok(method) = Method::from_bytes(parts.next().unwrap_or("GET").as_bytes()) else {
        return StatusCode::BAD_REQUEST.as_u16();
    };
    let raw_path = parts.next().unwrap_or("/");
    let path = raw_path.split('?').next().unwrap_or("/");
    let mut headers = HeaderMap::new();
    for line in lines.take(32) {
        if let Some((name, value)) = line.split_once(':') {
            if let (Ok(hname), Ok(hval)) = (
                HeaderName::from_bytes(name.trim().as_bytes()),
                HeaderValue::from_str(value.trim()),
            ) {
                headers.append(hname, hval);
            }
        }
    }
    let body_slice = &body[..body.len().min(MAX_BODY_BYTES + 1)];
    if body_slice.len() > MAX_BODY_BYTES {
        return StatusCode::PAYLOAD_TOO_LARGE.as_u16();
    }
    let response = dispatch_request(state, &method, path, &headers, body_slice).await;
    response.status().as_u16()
}

#[allow(clippy::too_many_lines)]
async fn dispatch_request(
    state: &Arc<WebServerState>,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Response<WebBody> {
    let Some(host) = headers.get(HOST).and_then(|v| v.to_str().ok()) else {
        return json_error(StatusCode::MISDIRECTED_REQUEST, "missing Host header");
    };
    if !state.is_host_allowed(host) {
        return json_error(StatusCode::MISDIRECTED_REQUEST, "disallowed Host header");
    }

    if *method == Method::POST && !origin_matches_host(headers, host) {
        return json_error(StatusCode::FORBIDDEN, "Origin header mismatch");
    }

    match (method, path) {
        (&Method::GET, "/") => static_response("text/html; charset=utf-8", INDEX_HTML),
        (&Method::GET, "/app.css") => static_response("text/css; charset=utf-8", APP_CSS),
        (&Method::GET, "/app.js") => {
            static_response("application/javascript; charset=utf-8", APP_JS)
        }
        (&Method::POST, "/api/login") => handle_login(state, body).await,
        (&Method::POST, "/api/logout") => handle_logout(state, headers),
        (&Method::GET, "/api/status") => handle_status(state, headers),
        (&Method::GET, "/api/events") => handle_events(state, headers),
        (&Method::POST, "/api/actions/reload-config") => {
            handle_action(state, headers, WebAction::ReloadConfig)
        }
        (&Method::POST, "/api/actions/claim-drops") => {
            handle_action(state, headers, WebAction::ClaimDrops)
        }
        (
            _,
            "/"
            | "/app.css"
            | "/app.js"
            | "/api/login"
            | "/api/logout"
            | "/api/status"
            | "/api/events"
            | "/api/actions/reload-config"
            | "/api/actions/claim-drops",
        ) => json_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
        _ => json_error(StatusCode::NOT_FOUND, "not found"),
    }
}

#[derive(Deserialize)]
struct LoginRequest {
    password: String,
}

async fn handle_login(state: &Arc<WebServerState>, body: &[u8]) -> Response<WebBody> {
    let Ok(_login_permit) = Arc::clone(&state.login_gate).acquire_owned().await else {
        return json_error(StatusCode::SERVICE_UNAVAILABLE, "login unavailable");
    };
    let now = Instant::now();
    if let Some(retry_after) = lock_mutex(&state.login_throttle).retry_after(now) {
        return rate_limited_response(retry_after, "too many failed login attempts");
    }
    let Ok(payload) = serde_json::from_slice::<LoginRequest>(body) else {
        return json_error(StatusCode::BAD_REQUEST, "invalid JSON login payload");
    };
    let hash = state.password_hash.clone();
    let password = payload.password.into_bytes();
    let verified = tokio::task::spawn_blocking(move || hash.verify(&password))
        .await
        .unwrap_or(false);
    if !verified {
        lock_mutex(&state.login_throttle).record_failure(Instant::now());
        return json_error(StatusCode::UNAUTHORIZED, "invalid password");
    }
    lock_mutex(&state.login_throttle).reset();
    let Ok((cookie, csrf)) = lock_mutex(&state.sessions).issue(Instant::now()) else {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, "session issuance failed");
    };
    let body_json = serde_json::json!({ "csrf": csrf }).to_string();
    let mut response = build_response(
        StatusCode::OK,
        "application/json; charset=utf-8",
        WebBody::Full(Full::new(Bytes::from(body_json))),
    );
    let cookie_value =
        format!("{SESSION_COOKIE_NAME}={cookie}; HttpOnly; SameSite=Strict; Path=/; Max-Age=43200");
    if let Ok(value) = HeaderValue::from_str(&cookie_value) {
        response.headers_mut().insert(SET_COOKIE, value);
    }
    response
}

fn handle_logout(state: &Arc<WebServerState>, headers: &HeaderMap) -> Response<WebBody> {
    let Some(cookie) = extract_session_cookie(headers) else {
        return json_error(StatusCode::UNAUTHORIZED, "authentication required");
    };
    let Some(csrf) = headers.get(CSRF_HEADER_NAME).and_then(|v| v.to_str().ok()) else {
        return json_error(StatusCode::FORBIDDEN, "missing CSRF token");
    };
    let mut sessions = lock_mutex(&state.sessions);
    if !sessions.validate_with_csrf(&cookie, csrf, Instant::now()) {
        return json_error(StatusCode::FORBIDDEN, "invalid session or CSRF token");
    }
    sessions.revoke(&cookie);
    drop(sessions);
    let mut response = build_response(
        StatusCode::NO_CONTENT,
        "application/json; charset=utf-8",
        WebBody::Full(Full::new(Bytes::new())),
    );
    let clear = format!("{SESSION_COOKIE_NAME}=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
    if let Ok(value) = HeaderValue::from_str(&clear) {
        response.headers_mut().insert(SET_COOKIE, value);
    }
    response
}

fn handle_status(state: &Arc<WebServerState>, headers: &HeaderMap) -> Response<WebBody> {
    let Some(cookie) = extract_session_cookie(headers) else {
        return json_error(StatusCode::UNAUTHORIZED, "authentication required");
    };
    let Some(csrf) = lock_mutex(&state.sessions).validate(&cookie, Instant::now()) else {
        return json_error(StatusCode::UNAUTHORIZED, "invalid or expired session");
    };
    let status = state.backend.status_json();
    let payload = serde_json::json!({
        "csrf": csrf,
        "status": status,
    })
    .to_string();
    build_response(
        StatusCode::OK,
        "application/json; charset=utf-8",
        WebBody::Full(Full::new(Bytes::from(payload))),
    )
}

fn handle_events(state: &Arc<WebServerState>, headers: &HeaderMap) -> Response<WebBody> {
    let Some(cookie) = extract_session_cookie(headers) else {
        return json_error(StatusCode::UNAUTHORIZED, "authentication required");
    };
    if lock_mutex(&state.sessions)
        .validate(&cookie, Instant::now())
        .is_none()
    {
        return json_error(StatusCode::UNAUTHORIZED, "invalid or expired session");
    }
    let Ok(permit) = Arc::clone(&state.sse_slots).try_acquire_owned() else {
        return rate_limited_response(5, "too many concurrent event streams");
    };

    let (tx, rx) = mpsc::channel::<Bytes>(16);
    let backend = Arc::clone(&state.backend);
    let sse_state = Arc::clone(state);
    let session_cookie = cookie;
    let mut events_rx = backend.subscribe();
    let mut stop_rx = state.stop_rx.clone();

    tokio::spawn(async move {
        let initial = format_sse_event("status", &backend.status_json().to_string());
        if tx.send(initial).await.is_err() {
            return;
        }
        let mut status_tick = tokio::time::interval(SSE_STATUS_INTERVAL);
        status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        status_tick.tick().await;
        let mut ping_tick = tokio::time::interval(SSE_PING_INTERVAL);
        ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ping_tick.tick().await;

        loop {
            tokio::select! {
                () = wait_for_stop(&mut stop_rx) => break,
                _ = status_tick.tick() => {
                    if lock_mutex(&sse_state.sessions)
                        .validate(&session_cookie, Instant::now())
                        .is_none()
                    {
                        break;
                    }
                    let frame = format_sse_event("status", &backend.status_json().to_string());
                    if tx.send(frame).await.is_err() {
                        break;
                    }
                }
                _ = ping_tick.tick() => {
                    if tx.send(Bytes::from_static(b": ping\n\n")).await.is_err() {
                        break;
                    }
                }
                received = events_rx.recv() => {
                    match received {
                        Ok(event) => {
                            if let Ok(json) = serde_json::to_string(&event) {
                                let frame = format_sse_event("notify", &json);
                                if tx.send(frame).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });

    build_response(
        StatusCode::OK,
        "text/event-stream; charset=utf-8",
        WebBody::Stream(SseBody {
            rx,
            _permit: permit,
        }),
    )
}

fn handle_action(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    action: WebAction,
) -> Response<WebBody> {
    let Some(cookie) = extract_session_cookie(headers) else {
        return json_error(StatusCode::UNAUTHORIZED, "authentication required");
    };
    let Some(csrf) = headers.get(CSRF_HEADER_NAME).and_then(|v| v.to_str().ok()) else {
        return json_error(StatusCode::FORBIDDEN, "missing CSRF token");
    };
    if !lock_mutex(&state.sessions).validate_with_csrf(&cookie, csrf, Instant::now()) {
        return json_error(StatusCode::FORBIDDEN, "invalid session or CSRF token");
    }
    if action == WebAction::ClaimDrops {
        let now = Instant::now();
        let mut guard = lock_mutex(&state.last_claim_drops);
        if let Some(prev) = *guard {
            let elapsed = now.saturating_duration_since(prev);
            if elapsed < CLAIM_DROPS_MIN_INTERVAL {
                let remaining = CLAIM_DROPS_MIN_INTERVAL
                    .saturating_sub(elapsed)
                    .as_secs()
                    .max(1);
                return rate_limited_response(remaining, "drop claim already requested recently");
            }
        }
        *guard = Some(now);
    }
    match state.backend.request(action) {
        Ok(()) => build_response(
            StatusCode::ACCEPTED,
            "application/json; charset=utf-8",
            WebBody::Full(Full::new(Bytes::from_static(br#"{"ok":true}"#))),
        ),
        Err(WebActionError::RateLimited {
            retry_after_seconds,
        }) => rate_limited_response(retry_after_seconds, "action rate-limited"),
        Err(WebActionError::Unavailable(detail)) => {
            json_error(StatusCode::SERVICE_UNAVAILABLE, &detail)
        }
    }
}

fn format_sse_event(event_name: &str, data: &str) -> Bytes {
    let sanitized = data.replace(['\r', '\n'], " ");
    Bytes::from(format!("event: {event_name}\ndata: {sanitized}\n\n"))
}

fn origin_matches_host(headers: &HeaderMap, host: &str) -> bool {
    let Some(origin) = headers.get(ORIGIN).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let host_lower = host.trim().to_ascii_lowercase();
    let origin_lower = origin.trim().to_ascii_lowercase();
    origin_lower == format!("http://{host_lower}")
        || origin_lower == format!("https://{host_lower}")
}

fn extract_session_cookie(headers: &HeaderMap) -> Option<String> {
    for value in headers.get_all(COOKIE) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for part in raw.split(';') {
            let trimmed = part.trim();
            if let Some(token) = trimmed.strip_prefix(&format!("{SESSION_COOKIE_NAME}=")) {
                let token = token.trim();
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }
    None
}

fn static_response(content_type: &'static str, body: &'static str) -> Response<WebBody> {
    build_response(
        StatusCode::OK,
        content_type,
        WebBody::Full(Full::new(Bytes::from_static(body.as_bytes()))),
    )
}

fn json_error(status: StatusCode, message: &str) -> Response<WebBody> {
    let payload = serde_json::json!({ "error": message }).to_string();
    build_response(
        status,
        "application/json; charset=utf-8",
        WebBody::Full(Full::new(Bytes::from(payload))),
    )
}

fn rate_limited_response(retry_after_seconds: u64, message: &str) -> Response<WebBody> {
    let mut response = json_error(StatusCode::TOO_MANY_REQUESTS, message);
    if let Ok(value) = HeaderValue::from_str(&retry_after_seconds.to_string()) {
        response.headers_mut().insert(RETRY_AFTER, value);
    }
    response
}

fn build_response(
    status: StatusCode,
    content_type: &'static str,
    body: WebBody,
) -> Response<WebBody> {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP_HEADER),
    );
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
#[path = "../tests/unit/lib_tests.rs"]
mod tests;
