use std::env;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use tm_auth::{
    cookie_file_path, is_encrypted_session, normalize_username, resolve_session_key,
    AuthClientError, AuthSession, AuthSessionError, KeyAccess, LoginValidation, SessionKey,
    SessionKeySource, TokenPollOutcome, TwitchAuthClient, AUTO_KEY_FILE_NAME, KEY_FILE_ENV,
};
use tm_config::{
    default_user_config_dir, load_or_create_config, preview_config, validate_config, AppPaths,
    ConfigError, ConfigFile,
};
use tm_net::NetworkPolicy;
use tm_observability::Event as DiscordEvent;
use tm_twitch::generate_device_id;

use crate::observability::AppObservability;
use crate::Cli;

pub(crate) const DEFAULT_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36";
pub(crate) const READ_ONLY_FILE_SYSTEM_ERROR: i32 = 30;
const SAVED_SESSION_RETRY_BASE: Duration = Duration::from_secs(5);
const SAVED_SESSION_RETRY_MAX: Duration = Duration::from_secs(5 * 60);

enum SavedSessionValidation {
    Valid(LoginValidation),
    Reauthorize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TimezoneValidation {
    Valid(String),
    Invalid(String),
}

pub(crate) struct LoadedConfig {
    pub(crate) config: ConfigFile,
    pub(crate) active_paths: AppPaths,
}

pub(crate) fn has_override(cli: &Cli) -> bool {
    cli.config.is_some()
        || cli.data_dir.is_some()
        || env_has_value("TCPM_CONFIG")
        || env_has_value("TCPM_DATA_DIR")
}

pub(crate) fn env_has_value(name: &str) -> bool {
    env::var(name)
        .ok()
        .is_some_and(|value| !value.trim().is_empty())
}

pub(crate) fn load_config_with_fallback(
    paths: &AppPaths,
    has_override: bool,
) -> Result<LoadedConfig, ConfigError> {
    load_config_with_fallback_using(
        paths,
        has_override,
        default_user_config_dir,
        load_or_create_config,
    )
}

pub(crate) fn preview_config_with_fallback(
    paths: &AppPaths,
    has_override: bool,
) -> Result<LoadedConfig, ConfigError> {
    load_config_with_fallback_using(paths, has_override, default_user_config_dir, |path| {
        preview_config(path).map(|preview| preview.config)
    })
}

pub(crate) fn load_config_with_fallback_using<D, F>(
    paths: &AppPaths,
    has_override: bool,
    fallback_dir: D,
    load: F,
) -> Result<LoadedConfig, ConfigError>
where
    D: Fn() -> Option<PathBuf>,
    F: Fn(&Path) -> Result<ConfigFile, ConfigError>,
{
    match load(&paths.config_path) {
        Ok(config) => {
            validate_app_config(&config)?;
            Ok(LoadedConfig {
                config,
                active_paths: paths.clone(),
            })
        }
        Err(error)
            if !has_override && error.io_error().is_some_and(should_fallback_to_user_config) =>
        {
            let fallback_dir = fallback_dir().ok_or(error)?;
            std::fs::create_dir_all(&fallback_dir)?;
            let fallback_path = fallback_dir.join("config.json");
            let config = load(&fallback_path)?;
            validate_app_config(&config)?;
            Ok(LoadedConfig {
                config,
                active_paths: AppPaths {
                    work_dir: fallback_dir,
                    config_path: fallback_path,
                },
            })
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn validate_app_config(config: &ConfigFile) -> Result<(), ConfigError> {
    validate_config(config)?;
    if config.accounts.is_empty()
        && !(config.web_ui.enabled && tm_config::is_placeholder_username(&config.username))
    {
        normalize_username(&config.username).map_err(|_| {
            ConfigError::Validation(String::from(
                "config.username must be a valid Twitch username",
            ))
        })?;
    }
    validate_web_ui_password_hash(config)?;
    Ok(())
}

pub(crate) fn validate_account_config(config: &ConfigFile) -> Result<(), ConfigError> {
    if !config.accounts.is_empty() {
        return Err(ConfigError::Validation(String::from(
            "account config must not define nested config.accounts",
        )));
    }
    validate_config(config)?;
    normalize_username(&config.username).map_err(|_| {
        ConfigError::Validation(String::from(
            "config.username must be a valid Twitch username",
        ))
    })?;
    validate_web_ui_password_hash(config)?;
    Ok(())
}

fn validate_web_ui_password_hash(config: &ConfigFile) -> Result<(), ConfigError> {
    if config.web_ui.enabled {
        tm_auth::PasswordHash::parse(&config.web_ui.password_hash).map_err(|error| {
            ConfigError::Validation(format!("config.web_ui.password_hash: {error}"))
        })?;
    }
    Ok(())
}

pub(crate) fn prepare_work_dir(paths: &AppPaths) -> Result<()> {
    std::fs::create_dir_all(&paths.work_dir)?;
    env::set_current_dir(&paths.work_dir)?;
    Ok(())
}

pub(crate) fn build_http_client(network: &NetworkPolicy) -> Result<reqwest::Client> {
    network
        .http_client_builder()
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build http client")
}

/// Returns true when the saved session file or its `.bak` sibling is already encrypted.
pub(crate) fn session_file_is_encrypted(work_dir: &Path, username: &str) -> bool {
    let Ok(primary) = cookie_file_path(work_dir, username) else {
        return false;
    };
    let backup = primary.with_extension("json.bak");
    [primary, backup].into_iter().any(|path| {
        std::fs::read(path)
            .map(|bytes| is_encrypted_session(&bytes))
            .unwrap_or(false)
    })
}

/// Resolves the session key (`TCPM_COOKIE_KEY_FILE`, plaintext opt-out, or
/// `<work_dir>/session.key`). Calls `warn` when permissions are too broad or
/// when a new auto-generated key is created for the first time.
pub(crate) fn load_session_key_for(
    work_dir: &Path,
    username: &str,
    access: KeyAccess,
    mut warn: impl FnMut(&str),
) -> Result<(Option<SessionKey>, SessionKeySource)> {
    let has_encrypted = session_file_is_encrypted(work_dir, username);
    let (key, source) = resolve_session_key(work_dir, access, has_encrypted)?;
    warn_if_key_file_is_shared(key.as_ref(), &mut warn);
    if matches!(source, SessionKeySource::AutoGenerated { created: true }) {
        let message = format!(
            "session encryption key auto-generated at {AUTO_KEY_FILE_NAME} in the data directory; \
             for stronger isolation provide an external key via {KEY_FILE_ENV}"
        );
        warn(&message);
    }
    Ok((key, source))
}

pub(crate) fn warn_if_key_file_is_shared(key: Option<&SessionKey>, warn: impl FnOnce(&str)) {
    if key.is_some_and(SessionKey::file_readable_by_others) {
        warn("the file named by TCPM_COOKIE_KEY_FILE is readable by group or others; restrict it to its owner (chmod 600)");
    }
}

pub(crate) async fn load_or_login_session(
    config: &ConfigFile,
    base_dir: &Path,
    client: reqwest::Client,
    session_key: Option<&SessionKey>,
    observability: &AppObservability,
) -> Result<AuthSession> {
    let auth_client = TwitchAuthClient::with_client(client);
    load_or_login_session_with_auth_client(
        config,
        base_dir,
        &auth_client,
        session_key,
        observability,
    )
    .await
}

pub(crate) async fn load_and_validate_existing_session(
    config: &ConfigFile,
    base_dir: &Path,
    client: reqwest::Client,
    session_key: Option<&SessionKey>,
) -> Result<AuthSession> {
    let auth_client = TwitchAuthClient::with_client(client);
    load_and_validate_existing_session_with_auth_client(config, base_dir, &auth_client, session_key)
        .await
}

pub(crate) async fn load_and_validate_existing_session_with_auth_client(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    session_key: Option<&SessionKey>,
) -> Result<AuthSession> {
    let username = normalized_username(&config.username)?;
    let mut session = AuthSession::load_from_dir(base_dir, &username, session_key)
        .context("load existing canary session")?;
    let auth_token = session
        .auth_token()
        .ok_or_else(|| anyhow!("existing canary session has no auth token"))?
        .to_string();
    let validation = auth_client
        .validate_login_details(
            &auth_token,
            &generate_device_id(),
            &username,
            DEFAULT_USER_AGENT,
        )
        .await
        .context("validate existing canary session")?;
    session.set_user_id(validation.user_id);
    session.set_scopes(validation.scopes);
    Ok(session)
}

/// Replaces the saved session with a token the user obtained some other way,
/// for when device login is unavailable. The token never appears in arguments.
#[cfg(test)]
pub(crate) async fn import_session_token(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    token: &str,
    session_key: Option<&SessionKey>,
) -> Result<()> {
    let (username, session) = validate_imported_session_token(config, auth_client, token).await?;
    session.save_to_dir(base_dir, session_key)?;
    println!("session token saved for {username}");
    Ok(())
}

/// Validates an imported token first, and only then resolves or creates the
/// default session encryption key before saving.
pub(crate) async fn import_session_token_with_auto_key(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    token: &str,
    warn: impl FnMut(&str),
) -> Result<()> {
    let (username, session) = validate_imported_session_token(config, auth_client, token).await?;
    let (session_key, _) =
        load_session_key_for(base_dir, &username, KeyAccess::CreateIfMissing, warn)?;
    session.save_to_dir(base_dir, session_key.as_ref())?;
    println!("session token saved for {username}");
    Ok(())
}

async fn validate_imported_session_token(
    config: &ConfigFile,
    auth_client: &TwitchAuthClient,
    token: &str,
) -> Result<(String, AuthSession)> {
    let username = normalized_username(&config.username)?;
    let token = token.trim();
    let token = token.strip_prefix("oauth:").unwrap_or(token);
    if token.is_empty() {
        return Err(anyhow!("no token on standard input"));
    }
    let validation = auth_client
        .validate_login_details(token, &generate_device_id(), &username, DEFAULT_USER_AGENT)
        .await
        .context("validate imported token")?;
    if validation.client_id.as_deref() != Some(tm_twitch::CLIENT_ID) {
        eprintln!(
            "warning: this token belongs to a different Twitch client; requests may be rejected"
        );
    }
    let mut session = AuthSession::new(&username, tm_auth::CookieStore::new());
    session.set_auth_token(token);
    session.set_user_id(validation.user_id);
    session.set_scopes(validation.scopes);
    Ok((username, session))
}

pub(crate) async fn load_or_login_session_with_auth_client(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    session_key: Option<&SessionKey>,
    observability: &AppObservability,
) -> Result<AuthSession> {
    load_or_login_session_with_auth_client_and_retry(
        config,
        base_dir,
        auth_client,
        SAVED_SESSION_RETRY_BASE,
        SAVED_SESSION_RETRY_MAX,
        session_key,
        observability,
    )
    .await
}

pub(crate) async fn try_load_valid_or_refreshed_session(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    session_key: Option<&SessionKey>,
) -> Result<Option<AuthSession>> {
    try_load_valid_or_refreshed_session_with_retry(
        config,
        base_dir,
        auth_client,
        SAVED_SESSION_RETRY_BASE,
        SAVED_SESSION_RETRY_MAX,
        session_key,
    )
    .await
}

pub(crate) async fn try_load_valid_or_refreshed_session_with_retry(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    retry_base: Duration,
    retry_max: Duration,
    session_key: Option<&SessionKey>,
) -> Result<Option<AuthSession>> {
    let username = normalized_username(&config.username)?;
    let device_id = generate_device_id();

    match AuthSession::load_from_dir_with_backup(base_dir, &username, session_key) {
        Ok((mut session, recovered_from_backup)) => {
            if let Some(auth_token) = session.auth_token().map(str::to_string) {
                match validate_saved_session_with_retry(
                    auth_client,
                    &auth_token,
                    &device_id,
                    &username,
                    retry_base,
                    retry_max,
                )
                .await?
                {
                    SavedSessionValidation::Valid(validation) => {
                        session.set_user_id(validation.user_id);
                        session.set_scopes(validation.scopes);
                        if recovered_from_backup {
                            session.restore_to_dir(base_dir, session_key)?;
                        } else {
                            session.save_to_dir(base_dir, session_key)?;
                        }
                        tracing::debug!(username = %username, "loaded cookies from disk");
                        return Ok(Some(session));
                    }
                    SavedSessionValidation::Reauthorize => {
                        if refresh_saved_session(&mut session, auth_client, &device_id, &username)
                            .await
                        {
                            session.save_to_dir(base_dir, session_key)?;
                            tracing::info!(username = %username, "refreshed saved session");
                            return Ok(Some(session));
                        }
                        tracing::warn!(
                            username = %username,
                            "saved cookies are invalid; reauthorization required"
                        );
                    }
                }
            } else {
                tracing::warn!(
                    username = %username,
                    "saved cookies missing auth-token; reauthorization required"
                );
            }
        }
        Err(AuthSessionError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error @ AuthSessionError::CookieStore(_)) => {
            tracing::warn!(
                username = %username,
                %error,
                "unable to read saved cookies; reauthorization required"
            );
        }
        Err(error) => return Err(error).context("load saved Twitch session"),
    }

    Ok(None)
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn load_or_login_session_with_auth_client_and_retry(
    config: &ConfigFile,
    base_dir: &Path,
    auth_client: &TwitchAuthClient,
    retry_base: Duration,
    retry_max: Duration,
    session_key: Option<&SessionKey>,
    observability: &AppObservability,
) -> Result<AuthSession> {
    if let Some(session) = try_load_valid_or_refreshed_session_with_retry(
        config,
        base_dir,
        auth_client,
        retry_base,
        retry_max,
        session_key,
    )
    .await?
    {
        return Ok(session);
    }

    let username = normalized_username(&config.username)?;
    let device_id = generate_device_id();

    let scopes = tm_auth::device_flow_scope_for_eventsub(config.betting_make_predictions);
    let prompt = auth_client
        .request_device_code_with_scope(&device_id, &scopes)
        .await?;
    // The code goes in the message itself: anonymized logs drop every field,
    // and the login cannot be completed without it.
    tracing::info!(
        expires_in_seconds = prompt.expires_in.as_secs(),
        "complete Twitch device login: open {} and enter code {}",
        prompt.verification_uri,
        prompt.user_code
    );
    if config.notify_device_login {
        observability.spawn_event(
            DiscordEvent::DeviceLogin,
            observability.device_login_message(
                &prompt.verification_uri,
                &prompt.user_code,
                prompt.expires_in,
            ),
        );
    }
    let started = tokio::time::Instant::now();
    let mut poll_interval = prompt.interval;
    let tokens = loop {
        if started.elapsed() >= prompt.expires_in {
            return Err(anyhow!("device code expired before authorization"));
        }
        match auth_client
            .poll_access_token(&device_id, &prompt.device_code)
            .await?
        {
            TokenPollOutcome::AccessToken(tokens) => break tokens,
            outcome @ (TokenPollOutcome::Pending | TokenPollOutcome::SlowDown) => {
                poll_interval = outcome.next_interval(poll_interval);
                tokio::time::sleep(poll_interval).await;
            }
        }
    };

    let validation = auth_client
        .validate_login_details(
            &tokens.access_token,
            &device_id,
            &username,
            DEFAULT_USER_AGENT,
        )
        .await
        .context(
            "device login could not validate the new token; the saved session was not changed",
        )?;
    let mut session = AuthSession::new(&username, tm_auth::CookieStore::new());
    session.set_auth_token(tokens.access_token);
    if let Some(refresh_token) = tokens.refresh_token {
        session.set_refresh_token(refresh_token);
    }
    session.set_user_id(validation.user_id);
    session.set_scopes(validation.scopes);
    session.save_to_dir(base_dir, session_key)?;
    tracing::info!(username = %username, "device login completed");
    Ok(session)
}

/// Any failure here falls through to device login, which recovers every case.
async fn refresh_saved_session(
    session: &mut AuthSession,
    auth_client: &TwitchAuthClient,
    device_id: &str,
    username: &str,
) -> bool {
    let Some(refresh_token) = session.refresh_token().map(str::to_string) else {
        return false;
    };
    let tokens = match auth_client
        .refresh_access_token(device_id, &refresh_token)
        .await
    {
        Ok(tokens) => tokens,
        Err(error) => {
            tracing::warn!(operation = "auth", %error, "session refresh failed");
            return false;
        }
    };
    let validation = match auth_client
        .validate_login_details(
            &tokens.access_token,
            device_id,
            username,
            DEFAULT_USER_AGENT,
        )
        .await
    {
        Ok(validation) => validation,
        Err(error) => {
            tracing::warn!(operation = "auth", %error, "refreshed session failed validation");
            return false;
        }
    };
    session.set_auth_token(tokens.access_token);
    if let Some(rotated) = tokens.refresh_token {
        session.set_refresh_token(rotated);
    }
    session.set_user_id(validation.user_id);
    session.set_scopes(validation.scopes);
    true
}

async fn validate_saved_session_with_retry(
    auth_client: &TwitchAuthClient,
    auth_token: &str,
    device_id: &str,
    username: &str,
    retry_base: Duration,
    retry_max: Duration,
) -> Result<SavedSessionValidation> {
    let mut failure_attempt = 0_u32;
    loop {
        match auth_client
            .validate_login_details(auth_token, device_id, username, DEFAULT_USER_AGENT)
            .await
        {
            Ok(validation) => return Ok(SavedSessionValidation::Valid(validation)),
            Err(error) if saved_session_requires_reauthorization(&error) => {
                return Ok(SavedSessionValidation::Reauthorize);
            }
            Err(error) => {
                let Some(error_class) = saved_session_retry_class(&error) else {
                    return Err(error).context("validate saved Twitch session");
                };
                failure_attempt = failure_attempt.saturating_add(1);
                let delay = saved_session_retry_delay(failure_attempt, retry_base, retry_max);
                tracing::warn!(
                    operation = "auth",
                    error_class,
                    failure_attempt,
                    retry_delay_seconds = delay.as_secs(),
                    "saved session validation failed transiently; retrying"
                );
                if delay.is_zero() {
                    continue;
                }
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    result = crate::shutdown::wait_for_shutdown_signal() => {
                        result?;
                        return Err(anyhow!("shutdown requested while retrying saved session validation"));
                    }
                }
            }
        }
    }
}

pub(crate) fn saved_session_retry_class(error: &AuthClientError) -> Option<&'static str> {
    match error {
        AuthClientError::Http(error) if error.is_timeout() => Some("timeout"),
        AuthClientError::Http(error)
            if error.is_connect()
                || (error.is_request() && !error.is_decode() && !error.is_body()) =>
        {
            Some("connection-reset")
        }
        AuthClientError::UnexpectedStatus { status, .. }
            if *status == reqwest::StatusCode::TOO_MANY_REQUESTS =>
        {
            Some("rate-limited")
        }
        AuthClientError::UnexpectedStatus { status, .. } if status.is_server_error() => {
            Some("server-error")
        }
        _ => None,
    }
}

fn saved_session_retry_delay(
    failure_attempt: u32,
    retry_base: Duration,
    retry_max: Duration,
) -> Duration {
    let exponent = failure_attempt.saturating_sub(1).min(6);
    retry_base
        .checked_mul(1_u32 << exponent)
        .unwrap_or(retry_max)
        .min(retry_max)
}

pub(crate) fn saved_session_requires_reauthorization(error: &AuthClientError) -> bool {
    matches!(
        error,
        AuthClientError::UnexpectedStatus { status, .. }
            if matches!(
                *status,
                reqwest::StatusCode::BAD_REQUEST
                    | reqwest::StatusCode::UNAUTHORIZED
                    | reqwest::StatusCode::FORBIDDEN
            )
    ) || matches!(error, AuthClientError::LoginMismatch { .. })
}

pub(crate) fn normalized_username(username: &str) -> Result<String> {
    let candidate = username.trim().to_ascii_lowercase();
    if candidate.is_empty() || candidate == "your-twitch-username" {
        return Err(anyhow!("config.username must be set to a Twitch username"));
    }
    normalize_username(username)
        .map_err(|_| anyhow!("config.username must be a valid Twitch username"))
}

pub(crate) fn validate_timezone_override(raw: Option<&str>) -> Option<TimezoneValidation> {
    let zone = raw
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("auto"))?;
    match tm_observability::parse_timezone(zone) {
        Some(_) => Some(TimezoneValidation::Valid(zone.to_string())),
        None => Some(TimezoneValidation::Invalid(zone.to_string())),
    }
}

pub(crate) fn log_timezone_validation(validation: Option<&TimezoneValidation>) {
    match validation {
        Some(TimezoneValidation::Valid(zone)) => {
            tracing::info!(timezone = %zone, "using configured timezone");
        }
        Some(TimezoneValidation::Invalid(zone)) => {
            tracing::warn!(
                timezone = %zone,
                "timezone override ignored; falling back to system time"
            );
        }
        None => {}
    }
}

pub(crate) fn should_fallback_to_user_config(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::PermissionDenied
        || error.raw_os_error() == Some(READ_ONLY_FILE_SYSTEM_ERROR)
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    use super::{
        build_http_client, saved_session_requires_reauthorization, saved_session_retry_class,
        saved_session_retry_delay,
    };
    use tm_auth::AuthClientError;
    use tm_net::NetworkPolicy;

    #[test]
    fn build_http_client_accepts_secure_default() {
        assert!(build_http_client(&NetworkPolicy::direct()).is_ok());
    }

    #[tokio::test]
    #[allow(
        clippy::unwrap_used,
        reason = "isolated loopback fixture must fail the test on setup or I/O failure"
    )]
    async fn build_http_client_does_not_follow_redirects() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).unwrap();
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://{address}/private\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(response.as_bytes()).unwrap();
        });

        let response = build_http_client(&NetworkPolicy::direct())
            .unwrap()
            .get(format!("http://{address}/start"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FOUND);
        server.join().unwrap();
    }

    #[tokio::test]
    #[allow(
        clippy::unwrap_used,
        reason = "isolated loopback fixture must fail the test on setup or I/O failure"
    )]
    async fn build_http_client_fails_instead_of_connecting_directly_when_the_proxy_is_down() {
        let destination = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        destination.set_nonblocking(true).unwrap();
        let dead_proxy = TcpListener::bind(("127.0.0.1", 0))
            .unwrap()
            .local_addr()
            .unwrap();

        for scheme in ["socks5h", "http"] {
            let network = NetworkPolicy::from_setting(&format!("{scheme}://{dead_proxy}")).unwrap();
            let result = build_http_client(&network)
                .unwrap()
                .get(format!("http://{}/", destination.local_addr().unwrap()))
                .send()
                .await;
            assert!(result.is_err(), "{scheme}");
        }

        let direct_connection = destination.accept();
        assert!(
            matches!(&direct_connection, Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "the destination was reached directly"
        );
    }

    #[test]
    fn saved_session_reauthorization_requires_definitive_auth_rejection() {
        assert!(saved_session_requires_reauthorization(
            &AuthClientError::UnexpectedStatus {
                status: reqwest::StatusCode::UNAUTHORIZED,
                context: "validate login",
            }
        ));
        assert!(saved_session_requires_reauthorization(
            &AuthClientError::LoginMismatch {
                expected_login: String::from("expected"),
                actual_login: String::from("other"),
            }
        ));
        assert!(!saved_session_requires_reauthorization(
            &AuthClientError::UnexpectedStatus {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                context: "validate login",
            }
        ));
        assert!(!saved_session_requires_reauthorization(
            &AuthClientError::MissingUserId
        ));
    }

    #[test]
    fn saved_session_retry_policy_is_transient_and_bounded() {
        assert_eq!(
            saved_session_retry_class(&AuthClientError::UnexpectedStatus {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                context: "validate login",
            }),
            Some("server-error")
        );
        assert_eq!(
            saved_session_retry_class(&AuthClientError::UnexpectedStatus {
                status: reqwest::StatusCode::TOO_MANY_REQUESTS,
                context: "validate login",
            }),
            Some("rate-limited")
        );
        assert_eq!(
            saved_session_retry_class(&AuthClientError::MissingUserId),
            None
        );
        assert_eq!(
            saved_session_retry_delay(1, Duration::from_secs(5), Duration::from_secs(300)),
            Duration::from_secs(5)
        );
        assert_eq!(
            saved_session_retry_delay(20, Duration::from_secs(5), Duration::from_secs(300)),
            Duration::from_secs(300)
        );
        let mut previous = Duration::ZERO;
        for attempt in 1..=100 {
            let delay = saved_session_retry_delay(
                attempt,
                Duration::from_secs(5),
                Duration::from_secs(300),
            );
            assert!(delay >= previous);
            assert!(delay <= Duration::from_secs(300));
            previous = delay;
        }
    }
}
