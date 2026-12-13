use std::fmt;
use std::time::Duration;

use reqwest::StatusCode;
use serde::Deserialize;
use thiserror::Error;
use tm_net::NetworkPolicy;

use crate::device_flow::{
    build_device_code_request_with_scope, build_token_poll_request, build_token_refresh_request,
    build_validate_login_request, DeviceFlowState, DEVICE_URL, TOKEN_URL, VALIDATE_URL,
};

pub const ACTIVATE_URL: &str = "https://www.twitch.tv/activate";

#[derive(Clone, PartialEq, Eq)]
pub struct DeviceCodePrompt {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    pub interval: Duration,
    pub expires_in: Duration,
}

impl fmt::Debug for DeviceCodePrompt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeviceCodePrompt")
            .field("device_code", &"<redacted>")
            .field("user_code", &"<redacted>")
            .field("verification_uri", &self.verification_uri)
            .field("interval", &self.interval)
            .field("expires_in", &self.expires_in)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoginValidation {
    pub login: String,
    pub user_id: String,
    pub client_id: Option<String>,
    pub scopes: Vec<String>,
    /// Remaining validity of the token, when Twitch reports one.
    pub expires_in: Option<Duration>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct IssuedTokens {
    pub access_token: String,
    pub refresh_token: Option<String>,
}

impl fmt::Debug for IssuedTokens {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("IssuedTokens(<redacted>)")
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum TokenPollOutcome {
    AccessToken(IssuedTokens),
    Pending,
    SlowDown,
}

impl TokenPollOutcome {
    #[must_use]
    pub fn next_interval(&self, current: Duration) -> Duration {
        if matches!(self, Self::SlowDown) {
            current.saturating_add(Duration::from_secs(5))
        } else {
            current
        }
    }
}

impl fmt::Debug for TokenPollOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AccessToken(_) => formatter.write_str("AccessToken(<redacted>)"),
            Self::Pending => formatter.write_str("Pending"),
            Self::SlowDown => formatter.write_str("SlowDown"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthEndpoints {
    pub device_code_url: String,
    pub token_url: String,
    pub validate_url: String,
}

#[derive(Debug, Error)]
pub enum AuthClientError {
    #[error("http client build failed: {0}")]
    BuildClient(#[from] reqwest::Error),
    #[error("http request failed: {0}")]
    Http(reqwest::Error),
    #[error("unexpected status {status} for {context}")]
    UnexpectedStatus {
        status: StatusCode,
        context: &'static str,
    },
    #[error("response body is larger than {limit} bytes")]
    ResponseTooLarge { limit: usize },
    #[error("response is not the expected JSON: {0}")]
    Decode(serde_json::Error),
    #[error("oauth token missing from response")]
    MissingAccessToken,
    #[error("login missing from validation response")]
    MissingLogin,
    #[error("user id missing from validation response")]
    MissingUserId,
    #[error(
        "validated token belongs to Twitch login '{actual_login}', expected '{expected_login}'"
    )]
    LoginMismatch {
        expected_login: String,
        actual_login: String,
    },
}

#[derive(Debug)]
pub struct TwitchAuthClient {
    client: reqwest::Client,
    endpoints: AuthEndpoints,
}

#[derive(Deserialize)]
struct TokenPollResponse {
    access_token: Option<String>,
    refresh_token: Option<String>,
    error: Option<String>,
    message: Option<String>,
}

impl fmt::Debug for TokenPollResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TokenPollResponse")
            .field(
                "access_token",
                &self.access_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("error", &self.error)
            .field("message", &self.message)
            .finish()
    }
}

impl TwitchAuthClient {
    /// Connects directly. To follow the configured proxy, pass a client built from
    /// the network policy to [`Self::with_client`].
    pub fn new(timeout: Duration) -> Result<Self, reqwest::Error> {
        Ok(Self {
            client: NetworkPolicy::direct()
                .http_client_builder()
                .timeout(timeout)
                .build()?,
            endpoints: AuthEndpoints::default(),
        })
    }

    #[must_use]
    pub fn with_client(client: reqwest::Client) -> Self {
        Self {
            client,
            endpoints: AuthEndpoints::default(),
        }
    }

    #[must_use]
    pub fn with_client_and_endpoints(client: reqwest::Client, endpoints: AuthEndpoints) -> Self {
        Self { client, endpoints }
    }

    pub async fn request_device_code_with_scope(
        &self,
        device_id: &str,
        scopes: &str,
    ) -> Result<DeviceCodePrompt, AuthClientError> {
        let mut request = build_device_code_request_with_scope(device_id, scopes);
        request.url.clone_from(&self.endpoints.device_code_url);
        let response = self
            .client
            .post(request.url)
            .headers(headers_from_pairs(&request.headers)?)
            .form(&request.form)
            .send()
            .await
            .map_err(AuthClientError::Http)?;
        if !response.status().is_success() {
            return Err(AuthClientError::UnexpectedStatus {
                status: response.status(),
                context: "request device code",
            });
        }
        let state = DeviceFlowState::from(
            read_json::<crate::device_flow::DeviceCodeResponse>(response).await?,
        );
        Ok(DeviceCodePrompt {
            device_code: state.device_code,
            user_code: state.user_code,
            verification_uri: ACTIVATE_URL.to_string(),
            interval: state.interval,
            expires_in: state.expires_in,
        })
    }

    pub async fn poll_access_token(
        &self,
        device_id: &str,
        device_code: &str,
    ) -> Result<TokenPollOutcome, AuthClientError> {
        let mut request = build_token_poll_request(device_id, device_code);
        request.url.clone_from(&self.endpoints.token_url);
        let response = self
            .client
            .post(request.url)
            .headers(headers_from_pairs(&request.headers)?)
            .form(&request.form)
            .send()
            .await
            .map_err(AuthClientError::Http)?;
        let status = response.status();

        if status.is_success() {
            return issued_tokens(response)
                .await
                .map(TokenPollOutcome::AccessToken);
        }

        if status == StatusCode::BAD_REQUEST {
            let body = read_json::<TokenPollResponse>(response).await?;
            match body.error.as_deref().or(body.message.as_deref()) {
                Some("authorization_pending") => return Ok(TokenPollOutcome::Pending),
                Some("slow_down") => return Ok(TokenPollOutcome::SlowDown),
                _ => {}
            }
        }

        Err(AuthClientError::UnexpectedStatus {
            status,
            context: "poll access token",
        })
    }

    pub async fn refresh_access_token(
        &self,
        device_id: &str,
        refresh_token: &str,
    ) -> Result<IssuedTokens, AuthClientError> {
        let mut request = build_token_refresh_request(device_id, refresh_token);
        request.url.clone_from(&self.endpoints.token_url);
        let response = self
            .client
            .post(request.url)
            .headers(headers_from_pairs(&request.headers)?)
            .form(&request.form)
            .send()
            .await
            .map_err(AuthClientError::Http)?;
        let status = response.status();
        if !status.is_success() {
            return Err(AuthClientError::UnexpectedStatus {
                status,
                context: "refresh access token",
            });
        }
        issued_tokens(response).await
    }

    pub async fn validate_token_identity(
        &self,
        auth_token: &str,
        device_id: &str,
        user_agent: &str,
    ) -> Result<LoginValidation, AuthClientError> {
        let mut request = build_validate_login_request(auth_token, device_id, user_agent);
        request.url.clone_from(&self.endpoints.validate_url);
        let response = self
            .client
            .get(request.url)
            .headers(headers_from_pairs(&request.headers)?)
            .send()
            .await
            .map_err(AuthClientError::Http)?;
        if !response.status().is_success() {
            return Err(AuthClientError::UnexpectedStatus {
                status: response.status(),
                context: "validate login",
            });
        }
        let payload = read_json::<serde_json::Value>(response).await?;
        token_identity_from_payload(&payload)
    }

    pub async fn validate_login_details(
        &self,
        auth_token: &str,
        device_id: &str,
        username: &str,
        user_agent: &str,
    ) -> Result<LoginValidation, AuthClientError> {
        let validation = self
            .validate_token_identity(auth_token, device_id, user_agent)
            .await?;
        verify_expected_login(validation, username)
    }
}

fn token_identity_from_payload(
    payload: &serde_json::Value,
) -> Result<LoginValidation, AuthClientError> {
    let raw_login = payload
        .get("login")
        .and_then(serde_json::Value::as_str)
        .ok_or(AuthClientError::MissingLogin)?;
    let login =
        crate::cookies::normalize_username(raw_login).map_err(|_| AuthClientError::MissingLogin)?;
    let user_id = payload
        .get("user_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
        .ok_or(AuthClientError::MissingUserId)?;
    let scopes = payload
        .get("scopes")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .map(str::to_string)
        .collect();
    let client_id = payload
        .get("client_id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    // Twitch reports 0 for tokens it does not expire.
    let expires_in = payload
        .get("expires_in")
        .and_then(serde_json::Value::as_u64)
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs);
    Ok(LoginValidation {
        login,
        user_id,
        client_id,
        scopes,
        expires_in,
    })
}

fn verify_expected_login(
    validation: LoginValidation,
    username: &str,
) -> Result<LoginValidation, AuthClientError> {
    let expected_login = username.trim().to_lowercase();
    if validation.login != expected_login {
        return Err(AuthClientError::LoginMismatch {
            expected_login,
            actual_login: validation.login,
        });
    }
    Ok(validation)
}

impl Default for AuthEndpoints {
    fn default() -> Self {
        Self {
            device_code_url: DEVICE_URL.to_string(),
            token_url: TOKEN_URL.to_string(),
            validate_url: VALIDATE_URL.to_string(),
        }
    }
}

fn headers_from_pairs(
    pairs: &[(String, String)],
) -> Result<reqwest::header::HeaderMap, AuthClientError> {
    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in pairs {
        headers.insert(
            reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                AuthClientError::UnexpectedStatus {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    context: "build request headers",
                }
            })?,
            reqwest::header::HeaderValue::from_str(value).map_err(|_| {
                AuthClientError::UnexpectedStatus {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    context: "build request headers",
                }
            })?,
        );
    }
    Ok(headers)
}

async fn read_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> Result<T, AuthClientError> {
    let body = tm_net::read_body_limited(response, tm_net::MAX_API_BODY_BYTES)
        .await
        .map_err(|error| match error {
            tm_net::BodyError::Http(error) => AuthClientError::Http(error),
            tm_net::BodyError::TooLarge { limit } => AuthClientError::ResponseTooLarge { limit },
        })?;
    serde_json::from_slice(&body).map_err(AuthClientError::Decode)
}

async fn issued_tokens(response: reqwest::Response) -> Result<IssuedTokens, AuthClientError> {
    let body = read_json::<TokenPollResponse>(response).await?;
    let access_token = body
        .access_token
        .filter(|token| !token.is_empty())
        .ok_or(AuthClientError::MissingAccessToken)?;
    Ok(IssuedTokens {
        access_token,
        refresh_token: body.refresh_token.filter(|token| !token.is_empty()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn serve_once(body_len: usize) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.unwrap());
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {body_len}\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(header.as_bytes()).await;
            let _ = stream.write_all(&vec![b' '; body_len]).await;
        });
        format!("http://{addr}/validate")
    }

    async fn serve_json_once(body: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = body.as_bytes().to_vec();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.unwrap());
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(header.as_bytes()).await;
            let _ = stream.write_all(&body).await;
        });
        format!("http://{addr}/validate")
    }

    fn test_client(validate_url: String) -> TwitchAuthClient {
        let endpoints = AuthEndpoints {
            validate_url,
            ..AuthEndpoints::default()
        };
        TwitchAuthClient::with_client_and_endpoints(
            NetworkPolicy::direct()
                .http_client_builder()
                .build()
                .unwrap(),
            endpoints,
        )
    }

    #[tokio::test]
    async fn an_oversized_validation_answer_is_rejected() {
        let client = test_client(serve_once(tm_net::MAX_API_BODY_BYTES + 1).await);
        let error = client
            .validate_login_details("token", "device", "tester", "agent")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            AuthClientError::ResponseTooLarge { limit } if limit == tm_net::MAX_API_BODY_BYTES
        ));
    }

    #[tokio::test]
    async fn validate_token_identity_discovers_normalized_login_and_fields() {
        let client = test_client(
            serve_json_once(
                r#"{"login":"  Tester_1 ","user_id":"user-42","client_id":"cid-1","scopes":["chat:read"],"expires_in":3600}"#,
            )
            .await,
        );
        let validation = client
            .validate_token_identity("token", "device", "agent")
            .await
            .unwrap();
        assert_eq!(validation.login, "tester_1");
        assert_eq!(validation.user_id, "user-42");
        assert_eq!(validation.client_id.as_deref(), Some("cid-1"));
        assert_eq!(validation.scopes, ["chat:read"]);
        assert_eq!(validation.expires_in, Some(Duration::from_secs(3600)));
    }

    #[tokio::test]
    async fn validate_token_identity_rejects_missing_or_invalid_login() {
        for body in [
            r#"{"user_id":"user-42"}"#,
            r#"{"login":"","user_id":"user-42"}"#,
            r#"{"login":"your-twitch-username","user_id":"user-42"}"#,
            r#"{"login":"bad-login!","user_id":"user-42"}"#,
            r#"{"login":"../alice","user_id":"user-42"}"#,
        ] {
            let client = test_client(serve_json_once(body).await);
            let error = client
                .validate_token_identity("token", "device", "agent")
                .await
                .unwrap_err();
            assert!(
                matches!(error, AuthClientError::MissingLogin),
                "expected MissingLogin for {body}, got {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn validate_login_details_preserves_mismatch_check() {
        let ok_client =
            test_client(serve_json_once(r#"{"login":"Alice","user_id":"user-1"}"#).await);
        let validated = ok_client
            .validate_login_details("token", "device", " alice ", "agent")
            .await
            .unwrap();
        assert_eq!(validated.login, "alice");

        let mismatch_client =
            test_client(serve_json_once(r#"{"login":"Bob","user_id":"user-2"}"#).await);
        let error = mismatch_client
            .validate_login_details("token", "device", "Alice", "agent")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            AuthClientError::LoginMismatch {
                expected_login,
                actual_login
            } if expected_login == "alice" && actual_login == "bob"
        ));
    }

    #[test]
    fn auth_client_constructs() {
        let client = TwitchAuthClient::new(Duration::from_secs(30)).unwrap();
        let _ = client;
    }

    #[test]
    fn prompt_uses_activate_url() {
        let prompt = DeviceCodePrompt {
            device_code: "device-code".into(),
            user_code: "ABCD".into(),
            verification_uri: ACTIVATE_URL.into(),
            interval: Duration::from_secs(5),
            expires_in: Duration::from_secs(900),
        };
        assert_eq!(prompt.verification_uri, "https://www.twitch.tv/activate");
    }

    #[test]
    fn debug_redacts_device_code_prompt() {
        let prompt = DeviceCodePrompt {
            device_code: "secret-device-code".into(),
            user_code: "secret-user-code".into(),
            verification_uri: ACTIVATE_URL.into(),
            interval: Duration::from_secs(5),
            expires_in: Duration::from_secs(900),
        };
        let output = format!("{prompt:?}");
        assert!(!output.contains("secret-device-code"));
        assert!(!output.contains("secret-user-code"));
        assert!(output.contains("<redacted>"));
    }

    #[test]
    fn repeated_slow_down_responses_increase_all_subsequent_poll_intervals() {
        let mut interval = Duration::from_secs(2);
        interval = TokenPollOutcome::SlowDown.next_interval(interval);
        assert_eq!(interval, Duration::from_secs(7));
        interval = TokenPollOutcome::Pending.next_interval(interval);
        assert_eq!(interval, Duration::from_secs(7));
        interval = TokenPollOutcome::SlowDown.next_interval(interval);
        assert_eq!(interval, Duration::from_secs(12));
        assert!(!format!(
            "{:?}",
            TokenPollOutcome::AccessToken(IssuedTokens {
                access_token: "secret".into(),
                refresh_token: Some("secret".into()),
            })
        )
        .contains("secret"));
    }

    #[test]
    fn validation_retains_scopes_without_requiring_them() {
        let validation = token_identity_from_payload(&serde_json::json!({
            "login": "Tester",
            "user_id": "user-123",
            "scopes": ["chat:read", "channel:read:predictions"]
        }))
        .unwrap();
        assert_eq!(validation.login, "tester");
        assert_eq!(validation.user_id, "user-123");
        assert_eq!(validation.scopes, ["chat:read", "channel:read:predictions"]);

        let validation = token_identity_from_payload(&serde_json::json!({
            "login": "tester",
            "user_id": "user-123"
        }))
        .unwrap();
        assert_eq!(validation.login, "tester");
        assert!(validation.scopes.is_empty());
    }

    #[test]
    fn validation_reports_remaining_validity_only_when_twitch_gives_one() {
        let expires_in =
            |payload: serde_json::Value| token_identity_from_payload(&payload).unwrap().expires_in;
        let base = |extra: serde_json::Value| {
            let mut payload = serde_json::json!({ "login": "tester", "user_id": "user-123" });
            payload
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            payload
        };
        assert_eq!(
            expires_in(base(serde_json::json!({ "expires_in": 5_400 }))),
            Some(Duration::from_secs(5_400))
        );
        assert_eq!(
            expires_in(base(serde_json::json!({ "expires_in": 0 }))),
            None
        );
        assert_eq!(expires_in(base(serde_json::json!({}))), None);
    }
}
