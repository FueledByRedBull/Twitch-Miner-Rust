//! Opt-in external `Client-Integrity` renewal hook.
//!
//! Invoked only after Twitch rejects a GraphQL request with an integrity error
//! (`TwitchClientError::IntegrityRequired`). Spawns an operator-supplied binary
//! directly by argv with no shell, cleared environment, credentials on stdin
//! (never argv), stderr discarded, and a strict timeout + stdout cap.

use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use tm_config::IntegrityHelperConfig;
use tm_twitch::{TwitchClient, CLIENT_ID};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

const MAX_HELPER_STDOUT_BYTES: usize = 16 * 1024;

#[derive(Serialize)]
struct HelperRequest<'a> {
    version: u8,
    client_id: &'a str,
    device_id: &'a str,
    user_agent: &'a str,
    login: &'a str,
    oauth_token: &'a str,
}

#[derive(Deserialize)]
struct HelperResponse {
    client_integrity: String,
    expires_at_unix: u64,
}

/// Outcome of one [`IntegrityHelper::renew_if_allowed`] invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RenewOutcome {
    RateLimited,
    Renewed { expires_at_unix: u64 },
}

pub(crate) struct IntegrityHelper {
    config: IntegrityHelperConfig,
    last_run: Option<Instant>,
}

impl IntegrityHelper {
    pub(crate) fn new(config: IntegrityHelperConfig) -> Self {
        Self {
            config,
            last_run: None,
        }
    }

    pub(crate) async fn renew_if_allowed(
        &mut self,
        twitch: &TwitchClient,
        auth_token: &str,
        login: &str,
    ) -> Result<RenewOutcome> {
        let now = Instant::now();
        let min_interval = Duration::from_secs(self.config.min_interval_minutes.saturating_mul(60));
        if let Some(previous) = self.last_run {
            if now.duration_since(previous) < min_interval {
                return Ok(RenewOutcome::RateLimited);
            }
        }
        self.last_run = Some(now);
        self.run_once(twitch, auth_token, login).await
    }

    async fn run_once(
        &self,
        twitch: &TwitchClient,
        auth_token: &str,
        login: &str,
    ) -> Result<RenewOutcome> {
        let Some((program, args)) = self.config.command.split_first() else {
            return Err(anyhow!("integrity helper command is empty"));
        };
        let request = HelperRequest {
            version: 1,
            client_id: CLIENT_ID,
            device_id: twitch.device_id(),
            user_agent: twitch.user_agent(),
            login,
            oauth_token: auth_token,
        };
        let payload = serde_json::to_vec(&request).context("encode integrity helper request")?;

        let mut command = Command::new(program);
        command
            .args(args)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(windows)]
        for key in ["SYSTEMROOT", "TEMP", "TMP"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }

        let mut child = command.spawn().context("spawn integrity helper")?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(&payload)
                .await
                .context("write integrity helper stdin")?;
            stdin.shutdown().await.ok();
        }
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("integrity helper stdout unavailable"))?;

        let timeout = Duration::from_secs(self.config.timeout_seconds);
        let (status, raw_output) = tokio::time::timeout(timeout, async {
            let mut buffer = Vec::new();
            let mut limited = (&mut stdout).take((MAX_HELPER_STDOUT_BYTES + 1) as u64);
            limited
                .read_to_end(&mut buffer)
                .await
                .context("read integrity helper stdout")?;
            let status = child.wait().await.context("wait for integrity helper")?;
            Ok::<_, anyhow::Error>((status, buffer))
        })
        .await
        .map_err(|_| {
            anyhow!(
                "integrity helper timed out after {}s",
                self.config.timeout_seconds
            )
        })??;

        if !status.success() {
            return Err(anyhow!(
                "integrity helper exited with status {}",
                status
                    .code()
                    .map_or_else(|| String::from("signal"), |code| code.to_string(),)
            ));
        }
        if raw_output.len() > MAX_HELPER_STDOUT_BYTES {
            return Err(anyhow!(
                "integrity helper output exceeded {MAX_HELPER_STDOUT_BYTES} bytes"
            ));
        }

        // Never include raw stdout in error diagnostics because it may contain tokens.
        let parsed: HelperResponse = serde_json::from_slice(&raw_output)
            .map_err(|_| anyhow!("integrity helper returned invalid JSON"))?;
        let now_unix = crate::utilities::unix_now_secs();
        if parsed.expires_at_unix <= now_unix.saturating_add(60) {
            return Err(anyhow!(
                "integrity helper returned an already-expired token"
            ));
        }
        twitch
            .set_client_integrity(&parsed.client_integrity, parsed.expires_at_unix)
            .map_err(|_| anyhow!("integrity helper returned a malformed token"))?;

        Ok(RenewOutcome::Renewed {
            expires_at_unix: parsed.expires_at_unix,
        })
    }
}

/// Maps an [`IntegrityHelper::renew_if_allowed`] failure into a bounded,
/// secret-free diagnostic class for `runtime-status.json`.
pub(crate) fn classify_helper_error(error: &anyhow::Error) -> &'static str {
    let text = format!("{error:#}").to_ascii_lowercase();
    if text.contains("timed out") {
        "timeout"
    } else if text.contains("exited with status") {
        "non-zero-exit"
    } else if text.contains("exceeded") {
        "stdout-too-large"
    } else if text.contains("invalid json") {
        "invalid-json"
    } else if text.contains("already-expired") {
        "expired-token"
    } else if text.contains("malformed token") {
        "malformed-token"
    } else if text.contains("spawn") {
        "spawn-failed"
    } else {
        "helper-error"
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "../tests/unit/integrity_helper_tests.rs"]
mod tests;
