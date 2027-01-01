//! Opt-in authenticated local Web UI server built on `hyper` 1.x.
//!
//! Disabled by default. Enforces Host allowlisting (DNS-rebinding defense),
//! Origin + CSRF checks on state-changing requests, PBKDF2-HMAC-SHA256 login
//! with failure throttling, bounded connections/headers/bodies, strict CSP,
//! and live Server-Sent Events (`GET /api/events`).

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::io::Read;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{
    ACCEPT_ENCODING, CACHE_CONTROL, CONTENT_ENCODING, CONTENT_SECURITY_POLICY, CONTENT_TYPE,
    COOKIE, ETAG, HOST, IF_NONE_MATCH, ORIGIN, REFERRER_POLICY, RETRY_AFTER, SET_COOKIE,
    STRICT_TRANSPORT_SECURITY, VARY, X_CONTENT_TYPE_OPTIONS,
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
use tokio::sync::{broadcast, mpsc, watch, Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

const SESSION_COOKIE_NAME: &str = "tm_session";
const CSRF_HEADER_NAME: &str = "x-tm-csrf";
const MAX_SESSION_COOKIES_PER_REQUEST: usize = 16;
const MAX_CONCURRENT_CONNECTIONS: usize = 32;
const MAX_SSE_STREAMS: usize = 4;
const MAX_HEADER_BUF_BYTES: usize = 8 * 1024;
const MAX_BODY_BYTES: usize = 8 * 1024;
const MAX_LOGIN_BODY_BYTES: usize = 1024;
const MAX_AUTH_BODY_BYTES: usize = 4 * 1024;
const MAX_CONFIG_BODY_BYTES: usize = 128 * 1024;
const MAX_ACCOUNT_CACHE_ENTRIES: usize = 16;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const LOGIN_WINDOW: Duration = Duration::from_secs(15 * 60);
const LOGIN_MAX_FAILURES: usize = 5;
const CLAIM_DROPS_MIN_INTERVAL: Duration = Duration::from_secs(60);
const SSE_STATUS_INTERVAL: Duration = Duration::from_secs(5);
const SSE_PING_INTERVAL: Duration = Duration::from_secs(15);
const SSE_SNAPSHOT_COALESCE_WINDOW: Duration = Duration::from_secs(2);

const INDEX_HTML_GZ: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/index.html.gz"));
const APP_CSS_GZ: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/app.css.gz"));
const APP_JS_GZ: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/app.js.gz"));
const GEIST_FONT_WOFF2: &[u8] = include_bytes!("../assets/geist-latin-var.woff2");
const GEIST_MONO_FONT_WOFF2: &[u8] = include_bytes!("../assets/geist-mono-latin-var.woff2");
const FAVICON_SVG: &[u8] = include_bytes!("../assets/favicon.svg");

struct StaticAsset {
    content_type: &'static str,
    gz: &'static [u8],
    plain: OnceLock<Bytes>,
    etag: OnceLock<HeaderValue>,
}

impl StaticAsset {
    const fn new(content_type: &'static str, gz: &'static [u8]) -> Self {
        Self {
            content_type,
            gz,
            plain: OnceLock::new(),
            etag: OnceLock::new(),
        }
    }

    fn etag(&self) -> HeaderValue {
        self.etag
            .get_or_init(|| {
                let tag = format!("\"{:032x}-{:x}\"", fnv1a_128(self.gz), self.gz.len());
                HeaderValue::from_str(&tag)
                    .unwrap_or_else(|_| HeaderValue::from_static("\"asset\""))
            })
            .clone()
    }

    fn plain_bytes(&self) -> Bytes {
        self.plain
            .get_or_init(|| {
                let mut decoder = flate2::read::GzDecoder::new(self.gz);
                let mut out = Vec::with_capacity(self.gz.len().saturating_mul(3));
                if decoder.read_to_end(&mut out).is_ok() {
                    Bytes::from(out)
                } else {
                    Bytes::new()
                }
            })
            .clone()
    }
}

static INDEX_ASSET: StaticAsset = StaticAsset::new("text/html; charset=utf-8", INDEX_HTML_GZ);
static CSS_ASSET: StaticAsset = StaticAsset::new("text/css; charset=utf-8", APP_CSS_GZ);
static JS_ASSET: StaticAsset = StaticAsset::new("application/javascript; charset=utf-8", APP_JS_GZ);

struct RawStaticAsset {
    content_type: &'static str,
    bytes: &'static [u8],
    cache_control: &'static str,
    etag: OnceLock<HeaderValue>,
}

impl RawStaticAsset {
    const fn new(
        content_type: &'static str,
        bytes: &'static [u8],
        cache_control: &'static str,
    ) -> Self {
        Self {
            content_type,
            bytes,
            cache_control,
            etag: OnceLock::new(),
        }
    }

    fn etag(&self) -> HeaderValue {
        self.etag
            .get_or_init(|| {
                let tag = format!("\"{:032x}-{:x}\"", fnv1a_128(self.bytes), self.bytes.len());
                HeaderValue::from_str(&tag)
                    .unwrap_or_else(|_| HeaderValue::from_static("\"asset\""))
            })
            .clone()
    }
}

static GEIST_FONT_ASSET: RawStaticAsset = RawStaticAsset::new(
    "font/woff2",
    GEIST_FONT_WOFF2,
    "private, max-age=31536000, immutable",
);

static GEIST_MONO_FONT_ASSET: RawStaticAsset = RawStaticAsset::new(
    "font/woff2",
    GEIST_MONO_FONT_WOFF2,
    "private, max-age=31536000, immutable",
);

static FAVICON_ASSET: RawStaticAsset =
    RawStaticAsset::new("image/svg+xml", FAVICON_SVG, "private, max-age=86400");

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

/// Errors returned by v0.5.0 Web UI API backend handlers.
#[derive(Debug, Error)]
pub enum WebApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(String),
    #[error("rate-limited; retry after {retry_after_seconds}s")]
    RateLimited { retry_after_seconds: u64 },
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Internal(String),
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

    /// Returns the combined v0.5.0 dashboard snapshot.
    fn dashboard_json(&self) -> serde_json::Value {
        serde_json::json!({ "status": self.status_json() })
    }

    /// Returns bucketed earnings telemetry for the requested range (`1h`, `24h`, `7d`, `30d`).
    fn earnings_json(&self, _range: &str) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "earnings telemetry unavailable",
        )))
    }

    /// Updates watch slot pins or priority actions (`swap`, `auto`, or `slots`).
    fn set_watch_slots(&self, _body: serde_json::Value) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "watch slot controls unavailable",
        )))
    }

    /// Returns sanitized configuration JSON and write-only secret indicators.
    fn get_config_json(&self) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "config editor unavailable",
        )))
    }

    /// Validates and persists updated configuration JSON.
    fn update_config_json(
        &self,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "config editor unavailable",
        )))
    }

    /// Adds a monitored channel to the configuration.
    fn add_channel(&self, _body: serde_json::Value) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "channel management unavailable",
        )))
    }

    /// Removes a monitored channel from the configuration.
    fn remove_channel(&self, _login: &str) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "channel management unavailable",
        )))
    }

    /// Updates per-streamer overrides for `login`.
    fn update_channel_override(
        &self,
        _login: &str,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "channel overrides unavailable",
        )))
    }

    /// Account-scoped status JSON; defaults to [`WebBackend::status_json`].
    fn status_json_for(&self, _account: Option<&str>) -> serde_json::Value {
        self.status_json()
    }

    /// Account-scoped dashboard snapshot; defaults to [`WebBackend::dashboard_json`].
    fn dashboard_json_for(&self, _account: Option<&str>) -> serde_json::Value {
        self.dashboard_json()
    }

    /// Account-scoped earnings telemetry; defaults to [`WebBackend::earnings_json`].
    fn earnings_json_for(
        &self,
        range: &str,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.earnings_json(range)
    }

    /// Account-scoped control action; defaults to [`WebBackend::request`].
    fn request_for(&self, action: WebAction, _account: Option<&str>) -> Result<(), WebActionError> {
        self.request(action)
    }

    /// Account-scoped watch slot control; defaults to [`WebBackend::set_watch_slots`].
    fn set_watch_slots_for(
        &self,
        body: serde_json::Value,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.set_watch_slots(body)
    }

    /// Account-scoped configuration read; defaults to [`WebBackend::get_config_json`].
    fn get_config_json_for(
        &self,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.get_config_json()
    }

    /// Account-scoped configuration update; defaults to [`WebBackend::update_config_json`].
    fn update_config_json_for(
        &self,
        body: serde_json::Value,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.update_config_json(body)
    }

    /// Account-scoped channel addition; defaults to [`WebBackend::add_channel`].
    fn add_channel_for(
        &self,
        body: serde_json::Value,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.add_channel(body)
    }

    /// Account-scoped channel removal; defaults to [`WebBackend::remove_channel`].
    fn remove_channel_for(
        &self,
        login: &str,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.remove_channel(login)
    }

    /// Account-scoped channel override update; defaults to [`WebBackend::update_channel_override`].
    fn update_channel_override_for(
        &self,
        login: &str,
        body: serde_json::Value,
        _account: Option<&str>,
    ) -> Result<serde_json::Value, WebApiError> {
        self.update_channel_override(login, body)
    }

    /// Lists configured accounts and their live status.
    fn list_accounts(&self) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    /// Starts mining for `account_id`.
    fn start_account(&self, _account_id: &str) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    /// Stops mining for `account_id`.
    fn stop_account(&self, _account_id: &str) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    /// Removes `account_id`, optionally deleting its persisted data.
    fn remove_account(
        &self,
        _account_id: &str,
        _delete_data: bool,
    ) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "account management unavailable",
        )))
    }

    /// Starts a Twitch OAuth device-code authorization flow.
    fn start_device_auth(
        &self,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "device auth unavailable",
        )))
    }

    /// Polls the status of a Twitch OAuth device-code authorization flow.
    fn device_auth_status(&self, _target: Option<&str>) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "device auth unavailable",
        )))
    }

    /// Cancels an active Twitch OAuth device-code authorization flow.
    fn cancel_device_auth(
        &self,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "device auth unavailable",
        )))
    }

    /// Imports a Twitch OAuth token for an existing or new account.
    fn import_auth_token(
        &self,
        _body: serde_json::Value,
    ) -> Result<serde_json::Value, WebApiError> {
        Err(WebApiError::Unavailable(String::from(
            "token import unavailable",
        )))
    }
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

#[derive(Clone)]
struct CachedSseSnapshot {
    built_at: Instant,
    initial_frame: Bytes,
    periodic_frame: Bytes,
}

#[derive(Default)]
struct SseSnapshotCache {
    generation: u64,
    entries: BTreeMap<Option<String>, CachedSseSnapshot>,
}

/// Shared state for request handling (also exposed for fuzzing and unit tests).
pub struct WebServerState {
    password_hash: PasswordHash,
    allowed_hosts: Vec<String>,
    sessions: Mutex<SessionStore>,
    login_throttle: Mutex<LoginThrottle>,
    login_gate: Arc<Semaphore>,
    last_claim_drops: Mutex<BTreeMap<Option<String>, Instant>>,
    sse_slots: Arc<Semaphore>,
    sse_cache: Mutex<SseSnapshotCache>,
    sse_build_lock: AsyncMutex<()>,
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
            last_claim_drops: Mutex::new(BTreeMap::new()),
            sse_slots: Arc::new(Semaphore::new(MAX_SSE_STREAMS)),
            sse_cache: Mutex::new(SseSnapshotCache::default()),
            sse_build_lock: AsyncMutex::new(()),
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

fn body_limit_for_path(path: &str) -> usize {
    if path == "/api/login" {
        MAX_LOGIN_BODY_BYTES
    } else if path == "/api/config" {
        MAX_CONFIG_BODY_BYTES
    } else if path.starts_with("/api/auth/") {
        MAX_AUTH_BODY_BYTES
    } else {
        MAX_BODY_BYTES
    }
}

async fn handle_incoming(state: Arc<WebServerState>, req: Request<Incoming>) -> Response<WebBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(str::to_string);
    let headers = req.headers().clone();
    let limit = body_limit_for_path(&path);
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
    dispatch_request(
        &state,
        &method,
        &path,
        query.as_deref(),
        &headers,
        &body_bytes,
    )
    .await
}

/// Fuzz-friendly entry point exercising Host/Origin/Cookie/CSRF/JSON/routing
/// checks on raw HTTP-like input without opening a socket.
pub async fn handle_fuzz_bytes(state: &Arc<WebServerState>, input: &[u8]) -> u16 {
    let (head_bytes, body) = match input.windows(4).position(|w| w == b"\r\n\r\n") {
        Some(idx) => (&input[..idx], &input[idx + 4..]),
        None => (input, b"".as_slice()),
    };
    let head = String::from_utf8_lossy(head_bytes);
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let Ok(method) = Method::from_bytes(parts.next().unwrap_or("GET").as_bytes()) else {
        return StatusCode::BAD_REQUEST.as_u16();
    };
    let raw_path = parts.next().unwrap_or("/");
    let (path, query) = raw_path
        .split_once('?')
        .map_or((raw_path, None), |(p, q)| (p, Some(q)));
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
    let limit = body_limit_for_path(path);
    if body.len() > limit {
        return StatusCode::PAYLOAD_TOO_LARGE.as_u16();
    }
    let response = dispatch_request(state, &method, path, query, &headers, body).await;
    response.status().as_u16()
}

enum Endpoint<'a> {
    Static(&'static StaticAsset),
    StaticRaw(&'static RawStaticAsset),
    Login,
    Logout,
    Status,
    Dashboard,
    Earnings,
    Events,
    Action(WebAction),
    SetWatchSlots,
    GetConfig,
    UpdateConfig,
    AddChannel,
    RemoveChannel(&'a str),
    UpdateChannelOverride(&'a str),
    ListAccounts,
    StartAccount(&'a str),
    StopAccount(&'a str),
    RemoveAccount(&'a str),
    StartDeviceAuth,
    DeviceAuthStatus,
    CancelDeviceAuth,
    ImportAuthToken,
}

fn match_channel_endpoint<'a>(method: &Method, rest: &'a str) -> Result<Endpoint<'a>, StatusCode> {
    if let Some(login) = rest.strip_suffix("/override") {
        if !login.contains('/') {
            return if *method == Method::PUT {
                Ok(Endpoint::UpdateChannelOverride(login))
            } else {
                Err(StatusCode::METHOD_NOT_ALLOWED)
            };
        }
    } else if !rest.is_empty() && !rest.contains('/') {
        return if *method == Method::DELETE {
            Ok(Endpoint::RemoveChannel(rest))
        } else {
            Err(StatusCode::METHOD_NOT_ALLOWED)
        };
    }
    Err(StatusCode::NOT_FOUND)
}

fn match_account_endpoint<'a>(method: &Method, rest: &'a str) -> Result<Endpoint<'a>, StatusCode> {
    if let Some(id) = rest.strip_suffix("/start") {
        if !id.is_empty() && !id.contains('/') {
            return if *method == Method::POST {
                Ok(Endpoint::StartAccount(id))
            } else {
                Err(StatusCode::METHOD_NOT_ALLOWED)
            };
        }
    } else if let Some(id) = rest.strip_suffix("/stop") {
        if !id.is_empty() && !id.contains('/') {
            return if *method == Method::POST {
                Ok(Endpoint::StopAccount(id))
            } else {
                Err(StatusCode::METHOD_NOT_ALLOWED)
            };
        }
    } else if !rest.is_empty() && !rest.contains('/') {
        return if *method == Method::DELETE {
            Ok(Endpoint::RemoveAccount(rest))
        } else {
            Err(StatusCode::METHOD_NOT_ALLOWED)
        };
    }
    Err(StatusCode::NOT_FOUND)
}

fn match_endpoint<'a>(method: &Method, path: &'a str) -> Result<Endpoint<'a>, StatusCode> {
    match (method, path) {
        (&Method::GET, "/") => Ok(Endpoint::Static(&INDEX_ASSET)),
        (&Method::GET, "/app.css") => Ok(Endpoint::Static(&CSS_ASSET)),
        (&Method::GET, "/app.js") => Ok(Endpoint::Static(&JS_ASSET)),
        (&Method::GET, "/fonts/geist-latin-var.woff2") => {
            Ok(Endpoint::StaticRaw(&GEIST_FONT_ASSET))
        }
        (&Method::GET, "/fonts/geist-mono-latin-var.woff2") => {
            Ok(Endpoint::StaticRaw(&GEIST_MONO_FONT_ASSET))
        }
        (&Method::GET, "/favicon.svg") => Ok(Endpoint::StaticRaw(&FAVICON_ASSET)),
        (&Method::POST, "/api/login") => Ok(Endpoint::Login),
        (&Method::POST, "/api/logout") => Ok(Endpoint::Logout),
        (&Method::GET, "/api/status") => Ok(Endpoint::Status),
        (&Method::GET, "/api/dashboard") => Ok(Endpoint::Dashboard),
        (&Method::GET, "/api/earnings") => Ok(Endpoint::Earnings),
        (&Method::GET, "/api/events") => Ok(Endpoint::Events),
        (&Method::POST, "/api/actions/reload-config") => {
            Ok(Endpoint::Action(WebAction::ReloadConfig))
        }
        (&Method::POST, "/api/actions/claim-drops") => Ok(Endpoint::Action(WebAction::ClaimDrops)),
        (&Method::POST, "/api/slots") => Ok(Endpoint::SetWatchSlots),
        (&Method::GET, "/api/config") => Ok(Endpoint::GetConfig),
        (&Method::PUT, "/api/config") => Ok(Endpoint::UpdateConfig),
        (&Method::POST, "/api/channels") => Ok(Endpoint::AddChannel),
        (&Method::GET, "/api/accounts") => Ok(Endpoint::ListAccounts),
        (&Method::POST, "/api/auth/device/start") => Ok(Endpoint::StartDeviceAuth),
        (&Method::GET, "/api/auth/device/status") => Ok(Endpoint::DeviceAuthStatus),
        (&Method::POST, "/api/auth/device/cancel") => Ok(Endpoint::CancelDeviceAuth),
        (&Method::POST, "/api/auth/import-token") => Ok(Endpoint::ImportAuthToken),
        (
            _,
            "/"
            | "/app.css"
            | "/app.js"
            | "/fonts/geist-latin-var.woff2"
            | "/fonts/geist-mono-latin-var.woff2"
            | "/favicon.svg"
            | "/api/login"
            | "/api/logout"
            | "/api/status"
            | "/api/dashboard"
            | "/api/earnings"
            | "/api/events"
            | "/api/actions/reload-config"
            | "/api/actions/claim-drops"
            | "/api/slots"
            | "/api/config"
            | "/api/channels"
            | "/api/accounts"
            | "/api/auth/device/start"
            | "/api/auth/device/status"
            | "/api/auth/device/cancel"
            | "/api/auth/import-token",
        ) => Err(StatusCode::METHOD_NOT_ALLOWED),
        _ => {
            if let Some(rest) = path.strip_prefix("/api/channels/") {
                match_channel_endpoint(method, rest)
            } else if let Some(rest) = path.strip_prefix("/api/accounts/") {
                match_account_endpoint(method, rest)
            } else {
                Err(StatusCode::NOT_FOUND)
            }
        }
    }
}

async fn dispatch_request(
    state: &Arc<WebServerState>,
    method: &Method,
    path: &str,
    query: Option<&str>,
    headers: &HeaderMap,
    body: &[u8],
) -> Response<WebBody> {
    let mut response = dispatch_request_inner(state, method, path, query, headers, body).await;
    if request_is_https(headers) {
        response.headers_mut().insert(
            STRICT_TRANSPORT_SECURITY,
            HeaderValue::from_static("max-age=31536000"),
        );
    }
    response
}

async fn dispatch_request_inner(
    state: &Arc<WebServerState>,
    method: &Method,
    path: &str,
    query: Option<&str>,
    headers: &HeaderMap,
    body: &[u8],
) -> Response<WebBody> {
    let Some(host) = headers.get(HOST).and_then(|v| v.to_str().ok()) else {
        return json_error(StatusCode::MISDIRECTED_REQUEST, "missing Host header");
    };
    if !state.is_host_allowed(host) {
        return json_error(StatusCode::MISDIRECTED_REQUEST, "disallowed Host header");
    }

    let endpoint = match match_endpoint(method, path) {
        Ok(endpoint) => endpoint,
        Err(StatusCode::METHOD_NOT_ALLOWED) => {
            return json_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        }
        Err(_) => return json_error(StatusCode::NOT_FOUND, "not found"),
    };

    if matches!(
        *method,
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    ) && !origin_matches_host(headers, host)
    {
        return json_error(StatusCode::FORBIDDEN, "Origin header mismatch");
    }

    match endpoint {
        Endpoint::Static(asset) => static_response(asset, headers),
        Endpoint::StaticRaw(asset) => raw_static_response(asset, headers),
        Endpoint::Login => handle_login(state, headers, body).await,
        Endpoint::Logout => handle_logout(state, headers),
        Endpoint::Status => handle_status(state, headers, query).await,
        Endpoint::Dashboard => handle_dashboard(state, headers, query).await,
        Endpoint::Earnings => handle_earnings(state, headers, query).await,
        Endpoint::Events => handle_events(state, headers, query),
        Endpoint::Action(action) => handle_action(state, headers, query, action),
        Endpoint::SetWatchSlots => handle_set_watch_slots(state, headers, query, body).await,
        Endpoint::GetConfig => handle_get_config(state, headers, query).await,
        Endpoint::UpdateConfig => handle_update_config(state, headers, query, body).await,
        Endpoint::AddChannel => handle_add_channel(state, headers, query, body).await,
        Endpoint::RemoveChannel(login) => handle_remove_channel(state, headers, query, login).await,
        Endpoint::UpdateChannelOverride(login) => {
            handle_update_channel_override(state, headers, query, login, body).await
        }
        Endpoint::ListAccounts => handle_list_accounts(state, headers).await,
        Endpoint::StartAccount(id) => handle_account_lifecycle(state, headers, id, true).await,
        Endpoint::StopAccount(id) => handle_account_lifecycle(state, headers, id, false).await,
        Endpoint::RemoveAccount(id) => handle_remove_account(state, headers, query, id).await,
        Endpoint::StartDeviceAuth => handle_device_auth_mutation(state, headers, body, true).await,
        Endpoint::DeviceAuthStatus => handle_device_auth_status(state, headers, query).await,
        Endpoint::CancelDeviceAuth => {
            handle_device_auth_mutation(state, headers, body, false).await
        }
        Endpoint::ImportAuthToken => handle_import_auth_token(state, headers, body).await,
    }
}

#[derive(Deserialize)]
struct LoginRequest {
    password: String,
}

async fn handle_login(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    body: &[u8],
) -> Response<WebBody> {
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
    let cookie_value = session_cookie_header(&cookie, 43_200, request_is_https(headers));
    if let Ok(value) = HeaderValue::from_str(&cookie_value) {
        response.headers_mut().insert(SET_COOKIE, value);
    }
    response
}

fn handle_logout(state: &Arc<WebServerState>, headers: &HeaderMap) -> Response<WebBody> {
    let cookies = extract_session_cookies(headers);
    if cookies.is_empty() {
        return json_error(StatusCode::UNAUTHORIZED, "authentication required");
    }
    let Some(csrf) = headers.get(CSRF_HEADER_NAME).and_then(|v| v.to_str().ok()) else {
        return json_error(StatusCode::FORBIDDEN, "missing CSRF token");
    };
    let mut sessions = lock_mutex(&state.sessions);
    let Some(matched_cookie) =
        find_valid_session_with_csrf(&mut sessions, &cookies, csrf, Instant::now())
    else {
        return json_error(StatusCode::FORBIDDEN, "invalid session or CSRF token");
    };
    sessions.revoke(&matched_cookie);
    drop(sessions);
    let mut response = build_response(
        StatusCode::NO_CONTENT,
        "application/json; charset=utf-8",
        WebBody::Full(Full::new(Bytes::new())),
    );
    let clear = session_cookie_header("", 0, request_is_https(headers));
    if let Ok(value) = HeaderValue::from_str(&clear) {
        response.headers_mut().insert(SET_COOKIE, value);
    }
    response
}

fn require_session(
    state: &WebServerState,
    headers: &HeaderMap,
) -> Result<String, (StatusCode, &'static str)> {
    let cookies = extract_session_cookies(headers);
    if cookies.is_empty() {
        return Err((StatusCode::UNAUTHORIZED, "authentication required"));
    }
    validate_any_session(&state.sessions, &cookies, Instant::now())
        .map(|(_cookie, csrf)| csrf)
        .ok_or((StatusCode::UNAUTHORIZED, "invalid or expired session"))
}

fn require_session_and_csrf(
    state: &WebServerState,
    headers: &HeaderMap,
) -> Result<String, (StatusCode, &'static str)> {
    let cookies = extract_session_cookies(headers);
    if cookies.is_empty() {
        return Err((StatusCode::UNAUTHORIZED, "authentication required"));
    }
    let Some(csrf) = headers.get(CSRF_HEADER_NAME).and_then(|v| v.to_str().ok()) else {
        return Err((StatusCode::FORBIDDEN, "missing CSRF token"));
    };
    let mut sessions = lock_mutex(&state.sessions);
    find_valid_session_with_csrf(&mut sessions, &cookies, csrf, Instant::now())
        .ok_or((StatusCode::FORBIDDEN, "invalid session or CSRF token"))
}

fn extract_raw_query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    query?.split('&').find_map(|pair| {
        if let Some((k, v)) = pair.split_once('=') {
            (k == key).then_some(v)
        } else {
            (pair == key).then_some("")
        }
    })
}

fn extract_query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    extract_raw_query_param(query, key).filter(|v| !v.is_empty())
}

fn parse_account_query(query: Option<&str>) -> Result<Option<String>, &'static str> {
    let Some(val) = extract_raw_query_param(query, "account") else {
        return Ok(None);
    };
    if is_valid_twitch_login(val) {
        Ok(Some(val.to_string()))
    } else {
        Err("invalid account id")
    }
}

fn parse_delete_data_query(query: Option<&str>) -> Result<bool, &'static str> {
    match extract_raw_query_param(query, "delete_data") {
        Some("true") => Ok(true),
        None | Some("false") => Ok(false),
        Some(_) => Err("invalid delete_data flag"),
    }
}

fn parse_auth_target_query(query: Option<&str>) -> Result<Option<String>, &'static str> {
    let Some(val) = extract_raw_query_param(query, "target") else {
        return Ok(None);
    };
    if val == "__new__" || is_valid_twitch_login(val) {
        Ok(Some(val.to_string()))
    } else {
        Err("invalid auth target")
    }
}

fn parse_json_body(body: &[u8]) -> Result<serde_json::Value, &'static str> {
    serde_json::from_slice::<serde_json::Value>(body).map_err(|_| "invalid JSON payload")
}

fn parse_optional_json_body(body: &[u8]) -> Result<serde_json::Value, &'static str> {
    if body.is_empty() {
        Ok(serde_json::json!({}))
    } else {
        parse_json_body(body)
    }
}

fn insert_bounded_by_time<V>(
    map: &mut BTreeMap<Option<String>, V>,
    key: Option<String>,
    value: V,
    timestamp_of: impl Fn(&V) -> Instant,
) {
    if !map.contains_key(&key) && map.len() >= MAX_ACCOUNT_CACHE_ENTRIES {
        if let Some(oldest_key) = map
            .iter()
            .min_by_key(|(_, existing)| timestamp_of(existing))
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
    }
    map.insert(key, value);
}

fn is_valid_twitch_login(login: &str) -> bool {
    let len = login.len();
    (1..=25).contains(&len)
        && login
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

async fn run_backend_blocking<F>(
    backend: &Arc<dyn WebBackend>,
    op: F,
) -> Result<serde_json::Value, WebApiError>
where
    F: FnOnce(&dyn WebBackend) -> Result<serde_json::Value, WebApiError> + Send + 'static,
{
    let backend = Arc::clone(backend);
    tokio::task::spawn_blocking(move || op(backend.as_ref()))
        .await
        .map_err(|_| WebApiError::Internal(String::from("backend task failed")))?
}

fn api_result_response(
    status: StatusCode,
    result: Result<serde_json::Value, WebApiError>,
) -> Response<WebBody> {
    match result {
        Ok(value) => json_value_response(status, &value),
        Err(WebApiError::BadRequest(msg)) => json_error(StatusCode::BAD_REQUEST, &msg),
        Err(WebApiError::NotFound(msg)) => json_error(StatusCode::NOT_FOUND, &msg),
        Err(WebApiError::Conflict(msg)) => json_error(StatusCode::CONFLICT, &msg),
        Err(WebApiError::RateLimited {
            retry_after_seconds,
        }) => rate_limited_response(
            retry_after_seconds,
            &format!("rate-limited; retry after {retry_after_seconds}s"),
        ),
        Err(WebApiError::Unavailable(msg)) => json_error(StatusCode::SERVICE_UNAVAILABLE, &msg),
        Err(WebApiError::Internal(msg)) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &msg),
    }
}

async fn handle_status(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Response<WebBody> {
    let csrf = match require_session(state, headers) {
        Ok(csrf) => csrf,
        Err((code, msg)) => return json_error(code, msg),
    };
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        Ok(b.status_json_for(account.as_deref()))
    })
    .await;
    match result {
        Ok(status) => {
            let payload = serde_json::json!({
                "csrf": csrf,
                "status": status,
            });
            json_value_response(StatusCode::OK, &payload)
        }
        Err(err) => api_result_response(StatusCode::OK, Err(err)),
    }
}

async fn handle_dashboard(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Response<WebBody> {
    let csrf = match require_session(state, headers) {
        Ok(csrf) => csrf,
        Err((code, msg)) => return json_error(code, msg),
    };
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        Ok(b.dashboard_json_for(account.as_deref()))
    })
    .await;
    match result {
        Ok(dashboard) => {
            let payload = serde_json::json!({
                "csrf": csrf,
                "dashboard": dashboard,
            });
            json_value_response(StatusCode::OK, &payload)
        }
        Err(err) => api_result_response(StatusCode::OK, Err(err)),
    }
}

async fn handle_earnings(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let range = extract_query_param(query, "range")
        .unwrap_or("24h")
        .to_string();
    let result = run_backend_blocking(&state.backend, move |b| {
        b.earnings_json_for(&range, account.as_deref())
    })
    .await;
    api_result_response(StatusCode::OK, result)
}

async fn handle_set_watch_slots(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    body: &[u8],
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let payload = match parse_json_body(body) {
        Ok(payload) => payload,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        b.set_watch_slots_for(payload, account.as_deref())
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_get_config(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        b.get_config_json_for(account.as_deref())
    })
    .await;
    api_result_response(StatusCode::OK, result)
}

async fn handle_update_config(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    body: &[u8],
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let payload = match parse_json_body(body) {
        Ok(payload) => payload,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        b.update_config_json_for(payload, account.as_deref())
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_add_channel(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    body: &[u8],
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let payload = match parse_json_body(body) {
        Ok(payload) => payload,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        b.add_channel_for(payload, account.as_deref())
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::CREATED, result)
}

async fn handle_remove_channel(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    login: &str,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    if !is_valid_twitch_login(login) {
        return json_error(StatusCode::BAD_REQUEST, "invalid channel login");
    }
    let login = login.to_string();
    let result = run_backend_blocking(&state.backend, move |b| {
        b.remove_channel_for(&login, account.as_deref())
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_update_channel_override(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    login: &str,
    body: &[u8],
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    if !is_valid_twitch_login(login) {
        return json_error(StatusCode::BAD_REQUEST, "invalid channel login");
    }
    let payload = match parse_json_body(body) {
        Ok(payload) => payload,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let login = login.to_string();
    let result = run_backend_blocking(&state.backend, move |b| {
        b.update_channel_override_for(&login, payload, account.as_deref())
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_list_accounts(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session(state, headers) {
        return json_error(code, msg);
    }
    let result = run_backend_blocking(&state.backend, WebBackend::list_accounts).await;
    api_result_response(StatusCode::OK, result)
}

async fn handle_account_lifecycle(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    id: &str,
    start: bool,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    if !is_valid_twitch_login(id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid account id");
    }
    let id = id.to_string();
    let result = run_backend_blocking(&state.backend, move |b| {
        if start {
            b.start_account(&id)
        } else {
            b.stop_account(&id)
        }
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_remove_account(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    id: &str,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    if !is_valid_twitch_login(id) {
        return json_error(StatusCode::BAD_REQUEST, "invalid account id");
    }
    let delete_data = match parse_delete_data_query(query) {
        Ok(flag) => flag,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let id = id.to_string();
    let result =
        run_backend_blocking(&state.backend, move |b| b.remove_account(&id, delete_data)).await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_device_auth_mutation(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    body: &[u8],
    start: bool,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let payload = match parse_optional_json_body(body) {
        Ok(payload) => payload,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        if start {
            b.start_device_auth(payload)
        } else {
            b.cancel_device_auth(payload)
        }
    })
    .await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_device_auth_status(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session(state, headers) {
        return json_error(code, msg);
    }
    let target = match parse_auth_target_query(query) {
        Ok(target) => target,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| {
        b.device_auth_status(target.as_deref())
    })
    .await;
    if let Ok(value) = &result {
        let is_pending = value
            .get("flow")
            .and_then(|flow| flow.get("status"))
            .and_then(serde_json::Value::as_str)
            == Some("pending");
        if !is_pending {
            invalidate_sse_cache(state);
        }
    }
    api_result_response(StatusCode::OK, result)
}

async fn handle_import_auth_token(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    body: &[u8],
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let payload = match parse_json_body(body) {
        Ok(payload) => payload,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let result = run_backend_blocking(&state.backend, move |b| b.import_auth_token(payload)).await;
    if result.is_ok() {
        invalidate_sse_cache(state);
    }
    api_result_response(StatusCode::OK, result)
}

fn invalidate_sse_cache(state: &WebServerState) {
    let mut guard = lock_mutex(&state.sse_cache);
    guard.generation = guard.generation.wrapping_add(1);
    guard.entries.clear();
}

async fn get_or_build_sse_snapshot(
    state: &Arc<WebServerState>,
    account: Option<&str>,
) -> Option<CachedSseSnapshot> {
    let cache_key = account.map(str::to_string);
    let now = Instant::now();
    if let Some(cached) = lock_mutex(&state.sse_cache).entries.get(&cache_key) {
        if now.saturating_duration_since(cached.built_at) < SSE_SNAPSHOT_COALESCE_WINDOW {
            return Some(cached.clone());
        }
    }

    let _build_guard = state.sse_build_lock.lock().await;
    let observed_gen = {
        let guard = lock_mutex(&state.sse_cache);
        if let Some(cached) = guard.entries.get(&cache_key) {
            if cached.built_at.elapsed() < SSE_SNAPSHOT_COALESCE_WINDOW {
                return Some(cached.clone());
            }
        }
        guard.generation
    };

    let backend = Arc::clone(&state.backend);
    let account_owned = cache_key.clone();
    let snapshot = tokio::task::spawn_blocking(move || {
        let acct = account_owned.as_deref();
        let dashboard = backend.dashboard_json_for(acct);
        let status_data = dashboard
            .get("status")
            .map_or_else(
                || backend.status_json_for(acct).to_string(),
                ToString::to_string,
            )
            .replace(['\r', '\n'], " ");
        let dashboard_data = dashboard.to_string().replace(['\r', '\n'], " ");
        let periodic_frame = Bytes::from(format!("event: dashboard\ndata: {dashboard_data}\n\n"));
        let initial_frame = Bytes::from(format!(
            "event: status\ndata: {status_data}\n\nevent: dashboard\ndata: {dashboard_data}\n\n"
        ));
        CachedSseSnapshot {
            built_at: Instant::now(),
            initial_frame,
            periodic_frame,
        }
    })
    .await
    .ok()?;

    let mut guard = lock_mutex(&state.sse_cache);
    if guard.generation == observed_gen {
        insert_bounded_by_time(&mut guard.entries, cache_key, snapshot.clone(), |entry| {
            entry.built_at
        });
    }
    Some(snapshot)
}

fn handle_events(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
) -> Response<WebBody> {
    let cookies = extract_session_cookies(headers);
    if cookies.is_empty() {
        return json_error(StatusCode::UNAUTHORIZED, "authentication required");
    }
    let Some((session_cookie, _csrf)) =
        validate_any_session(&state.sessions, &cookies, Instant::now())
    else {
        return json_error(StatusCode::UNAUTHORIZED, "invalid or expired session");
    };
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    let Ok(permit) = Arc::clone(&state.sse_slots).try_acquire_owned() else {
        return rate_limited_response(5, "too many concurrent event streams");
    };

    let (tx, rx) = mpsc::channel::<Bytes>(16);
    let backend = Arc::clone(&state.backend);
    let sse_state = Arc::clone(state);
    let mut events_rx = backend.subscribe();
    let mut stop_rx = state.stop_rx.clone();

    tokio::spawn(async move {
        if let Some(initial) = get_or_build_sse_snapshot(&sse_state, account.as_deref()).await {
            if tx.send(initial.initial_frame).await.is_err() {
                return;
            }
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
                    if let Some(snapshot) = get_or_build_sse_snapshot(&sse_state, account.as_deref()).await {
                        if tx.send(snapshot.periodic_frame).await.is_err() {
                            break;
                        }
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
                            if lock_mutex(&sse_state.sessions)
                                .validate(&session_cookie, Instant::now())
                                .is_none()
                            {
                                break;
                            }
                            if matches!(
                                event.event.as_str(),
                                "auth_completed" | "auth_required" | "account_removed"
                            ) {
                                invalidate_sse_cache(&sse_state);
                            }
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

    let mut response = build_response(
        StatusCode::OK,
        "text/event-stream; charset=utf-8",
        WebBody::Stream(SseBody {
            rx,
            _permit: permit,
        }),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    response
}

fn handle_action(
    state: &Arc<WebServerState>,
    headers: &HeaderMap,
    query: Option<&str>,
    action: WebAction,
) -> Response<WebBody> {
    if let Err((code, msg)) = require_session_and_csrf(state, headers) {
        return json_error(code, msg);
    }
    let account = match parse_account_query(query) {
        Ok(account) => account,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, msg),
    };
    if action == WebAction::ClaimDrops {
        let now = Instant::now();
        let mut guard = lock_mutex(&state.last_claim_drops);
        if let Some(&prev) = guard.get(&account) {
            let elapsed = now.saturating_duration_since(prev);
            if elapsed < CLAIM_DROPS_MIN_INTERVAL {
                let remaining = CLAIM_DROPS_MIN_INTERVAL
                    .saturating_sub(elapsed)
                    .as_secs()
                    .max(1);
                return rate_limited_response(remaining, "drop claim already requested recently");
            }
        }
        insert_bounded_by_time(&mut guard, account.clone(), now, |ts| *ts);
    }
    match state.backend.request_for(action, account.as_deref()) {
        Ok(()) => {
            invalidate_sse_cache(state);
            build_response(
                StatusCode::ACCEPTED,
                "application/json; charset=utf-8",
                WebBody::Full(Full::new(Bytes::from_static(br#"{"ok":true}"#))),
            )
        }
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

fn origin_is_https(headers: &HeaderMap) -> bool {
    headers
        .get(ORIGIN)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|origin| {
            let trimmed = origin.trim();
            trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("https://")
        })
}

fn request_is_https(headers: &HeaderMap) -> bool {
    origin_is_https(headers)
        || headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|proto| {
                proto
                    .split(',')
                    .next()
                    .is_some_and(|first| first.trim().eq_ignore_ascii_case("https"))
            })
}

fn session_cookie_header(token: &str, max_age: u32, secure: bool) -> String {
    if secure {
        format!(
            "{SESSION_COOKIE_NAME}={token}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age={max_age}"
        )
    } else {
        format!(
            "{SESSION_COOKIE_NAME}={token}; HttpOnly; SameSite=Strict; Path=/; Max-Age={max_age}"
        )
    }
}

fn extract_session_cookies(headers: &HeaderMap) -> Vec<String> {
    let mut cookies = Vec::new();
    for value in headers.get_all(COOKIE) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for part in raw.split(';') {
            let trimmed = part.trim();
            if let Some(token) = trimmed
                .strip_prefix(SESSION_COOKIE_NAME)
                .and_then(|rest| rest.strip_prefix('='))
            {
                let token = token.trim();
                if !token.is_empty() {
                    cookies.push(token.to_string());
                    if cookies.len() >= MAX_SESSION_COOKIES_PER_REQUEST {
                        return cookies;
                    }
                }
            }
        }
    }
    cookies
}

fn validate_any_session(
    sessions: &Mutex<SessionStore>,
    cookies: &[String],
    now: Instant,
) -> Option<(String, String)> {
    let mut guard = lock_mutex(sessions);
    for cookie in cookies {
        if let Some(csrf) = guard.validate(cookie, now) {
            return Some((cookie.clone(), csrf));
        }
    }
    None
}

fn find_valid_session_with_csrf(
    sessions: &mut SessionStore,
    cookies: &[String],
    csrf: &str,
    now: Instant,
) -> Option<String> {
    cookies
        .iter()
        .find(|cookie| sessions.validate_with_csrf(cookie, csrf, now))
        .cloned()
}

fn fnv1a_128(data: &[u8]) -> u128 {
    const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
    let mut hash = OFFSET;
    for &byte in data {
        hash ^= u128::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn accepts_gzip(headers: &HeaderMap) -> bool {
    for value in headers.get_all(ACCEPT_ENCODING) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for part in raw.split(',') {
            let mut segments = part.split(';');
            let encoding = segments.next().map_or("", str::trim);
            if encoding.eq_ignore_ascii_case("gzip") {
                let rejected = segments.any(|param| {
                    let Some((k, v)) = param.trim().split_once('=') else {
                        return false;
                    };
                    k.trim().eq_ignore_ascii_case("q")
                        && v.trim().parse::<f32>().is_ok_and(|q| q <= 0.0)
                });
                if !rejected {
                    return true;
                }
            }
        }
    }
    false
}

fn if_none_match_matches(headers: &HeaderMap, etag: &HeaderValue) -> bool {
    let Ok(target) = etag.to_str() else {
        return false;
    };
    let target_unweak = target.strip_prefix("W/").unwrap_or(target);
    for value in headers.get_all(IF_NONE_MATCH) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for candidate in raw.split(',') {
            let token = candidate.trim();
            if token == "*" {
                return true;
            }
            let unweak = token.strip_prefix("W/").unwrap_or(token);
            if unweak == target_unweak {
                return true;
            }
        }
    }
    false
}

fn static_response(asset: &StaticAsset, headers: &HeaderMap) -> Response<WebBody> {
    let etag = asset.etag();
    if if_none_match_matches(headers, &etag) {
        let mut response = build_response(
            StatusCode::NOT_MODIFIED,
            asset.content_type,
            WebBody::Full(Full::new(Bytes::new())),
        );
        response
            .headers_mut()
            .insert(VARY, HeaderValue::from_static("Accept-Encoding"));
        response.headers_mut().insert(ETAG, etag);
        return response;
    }

    if accepts_gzip(headers) {
        let mut response = build_response(
            StatusCode::OK,
            asset.content_type,
            WebBody::Full(Full::new(Bytes::from_static(asset.gz))),
        );
        response
            .headers_mut()
            .insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        response
            .headers_mut()
            .insert(VARY, HeaderValue::from_static("Accept-Encoding"));
        response.headers_mut().insert(ETAG, etag);
        return response;
    }

    let mut response = build_response(
        StatusCode::OK,
        asset.content_type,
        WebBody::Full(Full::new(asset.plain_bytes())),
    );
    response
        .headers_mut()
        .insert(VARY, HeaderValue::from_static("Accept-Encoding"));
    response.headers_mut().insert(ETAG, etag);
    response
}

fn raw_static_response(asset: &RawStaticAsset, headers: &HeaderMap) -> Response<WebBody> {
    let etag = asset.etag();
    if if_none_match_matches(headers, &etag) {
        let mut response = build_response(
            StatusCode::NOT_MODIFIED,
            asset.content_type,
            WebBody::Full(Full::new(Bytes::new())),
        );
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static(asset.cache_control));
        response.headers_mut().insert(ETAG, etag);
        return response;
    }

    let mut response = build_response(
        StatusCode::OK,
        asset.content_type,
        WebBody::Full(Full::new(Bytes::from_static(asset.bytes))),
    );
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static(asset.cache_control));
    response.headers_mut().insert(ETAG, etag);
    response
}

fn json_value_response(status: StatusCode, value: &serde_json::Value) -> Response<WebBody> {
    let payload = value.to_string();
    build_response(
        status,
        "application/json; charset=utf-8",
        WebBody::Full(Full::new(Bytes::from(payload))),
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
