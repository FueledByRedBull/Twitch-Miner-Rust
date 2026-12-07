use std::sync::Arc;
use std::time::{Duration, Instant};

use tm_auth::TwitchAuthClient;
use tm_config::IntegrityHelperConfig;
use tm_observability::Event as DiscordEvent;
use tm_twitch::TwitchClient;

use crate::bootstrap::{saved_session_requires_reauthorization, DEFAULT_USER_AGENT};
use crate::integrity_helper::{classify_helper_error, IntegrityHelper, RenewOutcome};
use crate::observability::AppObservability;
use crate::status::{HealthTracker, IntegrityHelperStatus};

pub(crate) const SESSION_CHECK_INTERVAL: Duration = Duration::from_secs(10 * 60);
const INTEGRITY_ALERT_COOLDOWN: Duration = Duration::from_secs(30 * 60);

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
        let mut integrity_state = integrity.map(|watch| {
            let configured = watch.config.is_configured();
            if configured {
                watch
                    .health
                    .set_integrity_helper_status(IntegrityHelperStatus {
                        configured: true,
                        ..IntegrityHelperStatus::default()
                    });
            }
            let helper = configured.then(|| IntegrityHelper::new(watch.config));
            (watch.twitch, helper, watch.health, Option::<Instant>::None)
        });

        let mut next_check = tokio::time::Instant::now() + interval;

        loop {
            let integrity_notified = async {
                match integrity_state.as_ref() {
                    Some((twitch, _, _, _)) => twitch.integrity_refusals().notified().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                () = crate::utilities::stopped(&mut stop) => return,
                () = integrity_notified => {
                    if let Some((twitch, helper_slot, health, last_alert)) = integrity_state.as_mut() {
                        handle_integrity_refusal(
                            twitch.as_ref(),
                            helper_slot.as_mut(),
                            health,
                            last_alert,
                            &auth_token,
                            &username,
                            &observability,
                        )
                        .await;
                    }
                }
                () = tokio::time::sleep_until(next_check) => {
                    if let Some((twitch, helper_slot, health, _)) = integrity_state.as_ref() {
                        health.sync_integrity_diagnostics(
                            helper_slot.is_some(),
                            &twitch.integrity_diagnostics(),
                        );
                    }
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

async fn handle_integrity_refusal(
    twitch: &TwitchClient,
    helper_slot: Option<&mut IntegrityHelper>,
    health: &HealthTracker,
    last_alert: &mut Option<Instant>,
    auth_token: &str,
    username: &str,
    observability: &AppObservability,
) {
    let configured = helper_slot.is_some();
    let diag = twitch.integrity_diagnostics();
    health.sync_integrity_diagnostics(configured, &diag);
    let op = diag.last_refusal_operation.as_deref().unwrap_or("gql");
    let Some(helper) = helper_slot else {
        let now_inst = Instant::now();
        tracing::warn!(
            operation = "integrity",
            error_class = "integrity-required",
            refused_operation = op,
            refusals = diag.refusals,
            "Twitch rejected {op} for a missing Client-Integrity token (no integrity_helper configured)"
        );
        if last_alert.is_none_or(|prev| now_inst.duration_since(prev) >= INTEGRITY_ALERT_COOLDOWN) {
            *last_alert = Some(now_inst);
            observability.spawn_event(
                DiscordEvent::IntegrityRenewal,
                format!(
                    "Twitch rejected {op} for a missing Client-Integrity token (total refusals: {}); configure integrity_helper to supply one",
                    diag.refusals.max(1)
                ),
            );
        }
        return;
    };

    match helper.renew_if_allowed(twitch, auth_token, username).await {
        Ok(RenewOutcome::RateLimited) => {
            tracing::debug!(
                operation = "integrity",
                refused_operation = op,
                "integrity renewal skipped due to min_interval_minutes rate limit"
            );
        }
        Ok(RenewOutcome::Renewed { expires_at_unix }) => {
            health.record_integrity_helper_result("renewed", true, None, Some(expires_at_unix));
            tracing::info!(
                operation = "integrity",
                refused_operation = op,
                "renewed Client-Integrity token via integrity_helper"
            );
            observability.spawn_event(
                DiscordEvent::IntegrityRenewal,
                String::from("Renewed Twitch Client-Integrity token via integrity_helper"),
            );
        }
        Err(error) => {
            let error_class = classify_helper_error(&error);
            let failures =
                health.record_integrity_helper_result("failed", false, Some(error_class), None);
            tracing::warn!(
                operation = "integrity",
                error_class,
                refused_operation = op,
                consecutive_failures = failures,
                %error,
                "integrity_helper failed to renew token"
            );
            let now_inst = Instant::now();
            if last_alert
                .is_none_or(|prev| now_inst.duration_since(prev) >= INTEGRITY_ALERT_COOLDOWN)
            {
                *last_alert = Some(now_inst);
                observability.spawn_event(
                    DiscordEvent::IntegrityRenewal,
                    format!(
                        "Twitch integrity renewal failed after {op} refusal ({error_class}; {failures} consecutive failure(s))"
                    ),
                );
            }
        }
    }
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

    #[tokio::test]
    async fn unconfigured_integrity_refusal_is_recorded_in_health() {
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
        let health = HealthTracker::default();
        let reporter = crate::status::StatusReporter::ready(
            tempfile::tempdir().unwrap().path(),
            health.clone(),
            Arc::new(tm_runtime::RuntimeMetrics::default()),
        )
        .unwrap();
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
                twitch: Arc::clone(&twitch),
                config: tm_config::IntegrityHelperConfig::default(),
                health: health.clone(),
            }),
        );
        health.sync_integrity_diagnostics(
            false,
            &tm_twitch::IntegrityDiagnostics {
                refusals: 2,
                last_refusal_unix: Some(1_800_000_000),
                last_refusal_operation: Some(String::from("DropsPage_ClaimDropRewards")),
                token_expires_at_unix: None,
            },
        );
        twitch.integrity_refusals().notify_one();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();

        let status = reporter.build_status(1_800_000_010).unwrap();
        let ih = status.integrity_helper.expect("integrity status recorded");
        assert!(!ih.configured);
        assert_eq!(ih.last_outcome.as_deref(), Some("unconfigured"));
    }
}
