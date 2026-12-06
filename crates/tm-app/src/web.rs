//! Application wiring for the opt-in authenticated local Web UI (`tm-web`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tm_auth::PasswordHash;
use tm_config::WebUiConfig;
use tm_web::{WebAction, WebActionError, WebBackend, WebEvent, WebServerConfig};
use tokio::sync::{broadcast, watch, Notify};

use crate::status::HealthTracker;
use crate::utilities::stopped;

pub(crate) const TASK_NAME: &str = "web-ui";
const STALE_AFTER: Duration = Duration::from_secs(10 * 60);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) struct AppWebBackend {
    status_provider: Arc<dyn Fn() -> serde_json::Value + Send + Sync>,
    events_tx: broadcast::Sender<WebEvent>,
    reload_wake: Option<Arc<Notify>>,
    drops_wake: Option<Arc<Notify>>,
}

impl AppWebBackend {
    pub(crate) fn new(
        status_provider: Arc<dyn Fn() -> serde_json::Value + Send + Sync>,
        events_tx: broadcast::Sender<WebEvent>,
        reload_wake: Option<Arc<Notify>>,
        drops_wake: Option<Arc<Notify>>,
    ) -> Self {
        Self {
            status_provider,
            events_tx,
            reload_wake,
            drops_wake,
        }
    }
}

impl WebBackend for AppWebBackend {
    fn status_json(&self) -> serde_json::Value {
        (self.status_provider)()
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.events_tx.subscribe()
    }

    fn request(&self, action: WebAction) -> Result<(), WebActionError> {
        match action {
            WebAction::ReloadConfig => match &self.reload_wake {
                Some(wake) => {
                    wake.notify_one();
                    Ok(())
                }
                None => Err(WebActionError::Unavailable(String::from(
                    "config reload watcher is not attached",
                ))),
            },
            WebAction::ClaimDrops => match &self.drops_wake {
                Some(wake) => {
                    wake.notify_one();
                    Ok(())
                }
                None => Err(WebActionError::Unavailable(String::from(
                    "drop claim loop is not enabled for this configuration",
                ))),
            },
        }
    }
}

/// Spawns the opt-in Web UI server task when `config.enabled` is true.
/// Returns `Ok(None)` when disabled so default deployments run zero extra tasks.
pub(crate) fn spawn_web_ui_task(
    config: &WebUiConfig,
    backend: Arc<dyn WebBackend>,
    health: Option<HealthTracker>,
    stop_rx: watch::Receiver<bool>,
) -> Result<Option<tokio::task::JoinHandle<()>>> {
    if !config.enabled {
        return Ok(None);
    }
    let bind: SocketAddr = config
        .bind
        .trim()
        .parse()
        .context("parse web_ui.bind socket address")?;
    let password_hash =
        PasswordHash::parse(&config.password_hash).context("parse web_ui.password_hash")?;
    let allow_non_loopback = !bind.ip().is_loopback();
    if allow_non_loopback {
        tracing::warn!(
            task = TASK_NAME,
            bind = %bind,
            "web_ui.bind is non-loopback; prefer 127.0.0.1 or a host-side 127.0.0.1 port mapping behind a TLS reverse proxy"
        );
    }
    if let Some(health) = &health {
        health.register(TASK_NAME, STALE_AFTER);
    }
    let server_config = WebServerConfig {
        bind,
        password_hash,
        allowed_hosts: config.allowed_hosts.clone(),
        allow_non_loopback,
    };
    let handle = tokio::spawn(async move {
        let heartbeat_health = health.clone();
        let mut heartbeat_stop = stop_rx.clone();
        let heartbeat = tokio::spawn(async move {
            let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    () = stopped(&mut heartbeat_stop) => return,
                    _ = interval.tick() => {
                        if let Some(h) = &heartbeat_health {
                            h.success(TASK_NAME);
                        }
                    }
                }
            }
        });
        let bound_health = health.clone();
        let result = tm_web::serve(server_config, backend, stop_rx, move |addr| {
            tracing::info!(task = TASK_NAME, bind = %addr, "web UI listening");
            if let Some(h) = &bound_health {
                h.success(TASK_NAME);
            }
        })
        .await;
        heartbeat.abort();
        if let Err(error) = result {
            tracing::error!(task = TASK_NAME, %error, "web UI server stopped with error");
            if let Some(h) = &health {
                h.failure(TASK_NAME, "server-error");
            }
        }
    });
    Ok(Some(handle))
}
