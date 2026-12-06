use std::sync::Arc;
use std::time::Duration;

use tm_auth::TwitchAuthClient;
use tm_config::IntegrityHelperConfig;
use tm_observability::Event as DiscordEvent;
use tm_twitch::TwitchClient;

use crate::bootstrap::{saved_session_requires_reauthorization, DEFAULT_USER_AGENT};
use crate::integrity_helper::{IntegrityHelper, RenewOutcome};
use crate::observability::AppObservability;
use crate::status::{HealthTracker, IntegrityHelperStatus};

pub(crate) const SESSION_CHECK_INTERVAL: Duration = Duration::from_secs(10 * 60);

pub(crate) struct IntegrityWatch {
    pub(crate) twitch: Arc<TwitchClient>,
    pub(crate) config: IntegrityHelperConfig,
    pub(crate) health: HealthTracker,
}

/// Finishes when Twitch definitively rejects the session. Supervision treats
/// that as a task failure, so the process exits and its restart reauthorizes;
/// without this a revoked token leaves every worker failing forever.
///
/// When an opt-in `integrity_helper` is configured, this task also listens for
/// `TwitchClient::integrity_refusals()` signals and invokes the helper with
/// rate limiting — keeping the task count unchanged.
#[cfg(test)]
pub(crate) fn spawn_session_watch_loop(
    stop: tokio::sync::watch::Receiver<bool>,
    auth_client: TwitchAuthClient,
    auth_token: String,
    device_id: String,
    username: String,
    observability: AppObservability,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    spawn_session_watch_loop_with_integrity(
        stop,
        auth_client,
        auth_token,
        device_id,
        username,
        observability,
        interval,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_session_watch_loop_with_integrity(
    mut stop: tokio::sync::watch::Receiver<bool>,
    auth_client: TwitchAuthClient,
    auth_token: String,
    device_id: String,
    username: String,
    observability: AppObservability,
    interval: Duration,
    integrity: Option<IntegrityWatch>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut integrity_state =
            integrity
                .filter(|watch| watch.config.is_configured())
                .map(|watch| {
                    watch
                        .health
                        .set_integrity_helper_status(IntegrityHelperStatus {
                            configured: true,
                            ..IntegrityHelperStatus::default()
                        });
                    (
                        watch.twitch,
                        IntegrityHelper::new(watch.config),
                        watch.health,
                    )
                });

        let mut next_check = tokio::time::Instant::now() + interval;

        loop {
            let integrity_notified = async {
                match integrity_state.as_ref() {
                    Some((twitch, _, _)) => twitch.integrity_refusals().notified().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                () = crate::utilities::stopped(&mut stop) => return,
                () = integrity_notified => {
                    if let Some((twitch, helper, health)) = integrity_state.as_mut() {
                        match helper.renew_if_allowed(twitch.as_ref(), &auth_token, &username).await {
                            Ok(RenewOutcome::RateLimited) => {
                                tracing::debug!(
                                    operation = "integrity",
                                    "integrity renewal skipped due to min_interval_minutes rate limit"
                                );
                            }
                            Ok(RenewOutcome::Renewed { .. }) => {
                                health.record_integrity_helper_result("renewed", true);
                                tracing::info!(
                                    operation = "integrity",
                                    "renewed Client-Integrity token via integrity_helper"
                                );
                                observability.spawn_event(
                                    DiscordEvent::IntegrityRenewal,
                                    String::from("Renewed Twitch Client-Integrity token via integrity_helper"),
                                );
                            }
                            Err(error) => {
                                health.record_integrity_helper_result("failed", false);
                                tracing::warn!(
                                    operation = "integrity",
                                    error_class = "integrity-helper-failed",
                                    %error,
                                    "integrity_helper failed to renew token"
                                );
                            }
                        }
                    }
                }
                () = tokio::time::sleep_until(next_check) => {
                    let result = auth_client
                        .validate_login_details(&auth_token, &device_id, &username, DEFAULT_USER_AGENT)
                        .await;
                    if result.as_ref().err().is_some_and(saved_session_requires_reauthorization) {
                        tracing::error!(
                            operation = "auth",
                            error_class = "session-rejected",
                            "Twitch rejected the saved session; exiting so a restart can reauthorize"
                        );
                        observability.spawn_event(
                            DiscordEvent::SessionLost,
                            String::from("Twitch rejected the saved session; a restart must reauthorize"),
                        );
                        return;
                    }
                    next_check = tokio::time::Instant::now() + interval;
                }
            }
        }
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use tm_auth::AuthEndpoints;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn serve_status(status: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 2048];
            let _ = stream.read(&mut request).await.unwrap();
            let response =
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            stream.write_all(response.as_bytes()).await.unwrap();
        });
        (format!("http://{address}/validate"), server)
    }

    fn watch(
        validate_url: String,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::new(),
            AuthEndpoints {
                device_code_url: String::new(),
                token_url: String::new(),
                validate_url,
            },
        );
        spawn_session_watch_loop(
            stop,
            auth_client,
            String::from("token"),
            String::from("device"),
            String::from("tester"),
            AppObservability::new(
                None,
                tm_observability::DiscordClient::new(Duration::from_secs(1)).unwrap(),
                crate::observability::AppObservabilitySettings::default(),
            ),
            Duration::from_millis(1),
        )
    }

    #[tokio::test]
    async fn rejected_session_finishes_the_task() {
        let (url, server) = serve_status("401 Unauthorized").await;
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        tokio::time::timeout(Duration::from_secs(5), watch(url, stop_rx))
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn transient_failure_keeps_watching_until_stopped() {
        let (url, server) = serve_status("503 Service Unavailable").await;
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let task = watch(url, stop_rx);
        server.await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!task.is_finished());
        stop_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn repeated_integrity_wakeups_do_not_starve_session_check() {
        let (url, server) = serve_status("401 Unauthorized").await;
        let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let auth_client = TwitchAuthClient::with_client_and_endpoints(
            reqwest::Client::new(),
            AuthEndpoints {
                device_code_url: String::new(),
                token_url: String::new(),
                validate_url: url,
            },
        );
        let twitch = Arc::new(TwitchClient::new("token", "agent").unwrap());
        let twitch_for_spam = Arc::clone(&twitch);
        let helper_cfg = tm_config::IntegrityHelperConfig {
            command: vec![if cfg!(windows) {
                String::from("C:\\Windows\\System32\\cmd.exe")
            } else {
                String::from("/bin/false")
            }],
            min_interval_minutes: 60,
            timeout_seconds: 5,
        };
        let task = spawn_session_watch_loop_with_integrity(
            stop_rx,
            auth_client,
            String::from("token"),
            String::from("device"),
            String::from("tester"),
            AppObservability::new(
                None,
                tm_observability::DiscordClient::new(Duration::from_secs(1)).unwrap(),
                crate::observability::AppObservabilitySettings::default(),
            ),
            Duration::from_millis(80),
            Some(IntegrityWatch {
                twitch,
                config: helper_cfg,
                health: HealthTracker::default(),
            }),
        );
        let spam = tokio::spawn(async move {
            for _ in 0..30 {
                twitch_for_spam.integrity_refusals().notify_one();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        spam.abort();
        server.await.unwrap();
    }
}
