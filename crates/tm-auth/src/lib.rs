//! Authentication and private session persistence.
//!
//! Cookie and OAuth material is treated as secret data: callers receive typed
//! session results, while logs and errors must never contain credentials or raw
//! Twitch responses.

pub mod client;
pub mod cookies;
pub mod device_flow;
pub mod encryption;
pub mod session;
pub mod web_auth;

pub use client::{
    AuthClientError, AuthEndpoints, DeviceCodePrompt, IssuedTokens, LoginValidation,
    TokenPollOutcome, TwitchAuthClient, ACTIVATE_URL,
};
pub use cookies::{
    cookie_file_path, cookies_dir, decode_cookie_store, encode_cookie_store,
    ensure_session_cookies, normalize_username, normalized_cookie_domain, normalized_cookie_path,
    session_cookies_by_host, CookieStore, CookieStoreError, LoadedCookieStore, PersistedCookie,
    SessionCookie,
};
pub use device_flow::{
    build_device_code_request, build_device_code_request_with_scope, build_token_poll_request,
    build_token_refresh_request, build_validate_login_request, device_flow_scope,
    device_flow_scope_for_eventsub, DeviceCodeResponse, DeviceFlowState, LoginValidationRequest,
    OAuthRequest,
};
pub use encryption::{
    is_encrypted_session, resolve_session_key, resolve_session_key_with_env, KeyAccess, SessionKey,
    SessionKeyError, SessionKeySource, ALLOW_PLAINTEXT_ENV, AUTO_KEY_FILE_NAME, KEY_FILE_ENV,
};
pub use session::{AuthSession, AuthSessionError};
pub use web_auth::{
    hash_password, hash_password_with_iterations, PasswordHash, SessionStore, WebAuthError,
    WEB_PBKDF2_DEFAULT_ITERATIONS, WEB_PBKDF2_MAX_ITERATIONS, WEB_PBKDF2_MIN_ITERATIONS,
};
