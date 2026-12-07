use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tm_auth::TwitchAuthClient;
use tm_domain::Streamer;
use tm_twitch::{generate_device_id, TwitchClient};

use crate::alarms;
use crate::bootstrap::{build_http_client, normalized_username};
use crate::chat::spawn_chat_manager_loop;
use crate::context::spawn_context_refresh_loop;
use crate::drops::{spawn_drop_claim_loop, DropClaimCoordinator, DropLoopOptions};
use crate::eventsub::{
    spawn_eventsub_loop, spawn_eventsub_presence_poll_loop, EventSubTaskContext,
};
use crate::minute_watcher::spawn_minute_watcher_loop;
use crate::observability::AppObservability;
use crate::prediction_journal::PredictionPlacementJournal;
use crate::pubsub::{spawn_pubsub_loop, DropEventContext, PubSubTaskContext};
use crate::reload;
use crate::runtime_effects::{PredictionEvaluationScheduler, RuntimeEffectContext};
use crate::session_watch::{
    spawn_session_watch_loop_with_integrity, IntegrityWatch, SESSION_CHECK_INTERVAL,
};
use crate::shutdown::AbortTasksOnDrop;
use crate::status::HealthTracker;
use crate::streak_cache::{spawn_streak_cache_loop, StreakCache};
use crate::streak_recovery::spawn_streak_recovery_loop;
use crate::utilities::configured_timezone;

/// How long a reload waits for the old transports to stop before aborting them.
const TRANSPORT_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// A transport task that a reload may replace while the process runs. The
/// supervisor and the shutdown path read the current task through the slot.
#[derive(Clone, Default)]
pub(crate) struct TransportSlot(Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>);

impl TransportSlot {
    pub(crate) fn new(task: Option<tokio::task::JoinHandle<()>>) -> Self {
        Self(Arc::new(std::sync::Mutex::new(task)))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<tokio::task::JoinHandle<()>>> {
        crate::utilities::lock(&self.0)
    }

    #[cfg(test)]
    pub(crate) fn is_some(&self) -> bool {
        self.lock().is_some()
    }

    #[cfg(test)]
    pub(crate) fn is_none(&self) -> bool {
        self.lock().is_none()
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.lock()
            .as_ref()
            .is_some_and(tokio::task::JoinHandle::is_finished)
    }

    pub(crate) fn take(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.lock().take()
    }

    fn put(&self, task: Option<tokio::task::JoinHandle<()>>) {
        *self.lock() = task;
    }
}

pub(crate) struct BackgroundTasks {
    pub(crate) eventsub: TransportSlot,
    pub(crate) pubsub: TransportSlot,
    pub(crate) presence_poll: TransportSlot,
    pub(crate) context: Option<tokio::task::JoinHandle<()>>,
    pub(crate) minute: Option<tokio::task::JoinHandle<()>>,
    pub(crate) drop: Option<tokio::task::JoinHandle<()>>,
    pub(crate) chat: Option<tokio::task::JoinHandle<()>>,
    pub(crate) streak_cache: Option<tokio::task::JoinHandle<()>>,
    pub(crate) streak_recovery: Option<tokio::task::JoinHandle<()>>,
    pub(crate) session_watch: Option<tokio::task::JoinHandle<()>>,
    pub(crate) earnings_watch: Option<tokio::task::JoinHandle<()>>,
    pub(crate) config_watch: Option<tokio::task::JoinHandle<()>>,
    pub(crate) web_ui: Option<tokio::task::JoinHandle<()>>,
}

pub(crate) struct TransportTasks {
    pub(crate) eventsub: Option<tokio::task::JoinHandle<()>>,
    pub(crate) pubsub: Option<tokio::task::JoinHandle<()>>,
    pub(crate) presence_poll: Option<tokio::task::JoinHandle<()>>,
}

impl BackgroundTasks {
    pub(crate) fn unexpectedly_finished(&self) -> Vec<&'static str> {
        let mut finished = [
            ("eventsub", self.eventsub.is_finished()),
            ("presence-poll", self.presence_poll.is_finished()),
        ]
        .into_iter()
        .filter_map(|(name, done)| done.then_some(name))
        .collect::<Vec<_>>();
        finished.extend(
            [
                ("context", self.context.as_ref()),
                ("minute", self.minute.as_ref()),
                ("drop", self.drop.as_ref()),
                ("chat", self.chat.as_ref()),
                ("streak-cache", self.streak_cache.as_ref()),
                ("streak-recovery", self.streak_recovery.as_ref()),
                ("session-watch", self.session_watch.as_ref()),
                ("earnings-watch", self.earnings_watch.as_ref()),
                ("config-watch", self.config_watch.as_ref()),
                (crate::web::TASK_NAME, self.web_ui.as_ref()),
            ]
            .into_iter()
            .filter_map(|(name, task)| {
                task.is_some_and(tokio::task::JoinHandle::is_finished)
                    .then_some(name)
            }),
        );
        finished
    }
}

pub(crate) struct BackgroundTaskParams<'a> {
    pub(crate) config: &'a tm_config::ConfigFile,
    pub(crate) config_path: &'a std::path::Path,
    pub(crate) stop_rx: tokio::sync::watch::Receiver<bool>,
    pub(crate) runtime: &'a tm_runtime::RuntimeHandle,
    pub(crate) twitch: &'a Arc<TwitchClient>,
    pub(crate) auth_token: &'a str,
    pub(crate) user_id: Option<&'a String>,
    pub(crate) prediction_eventsub_authorized: bool,
    pub(crate) initial_streamers: &'a [Streamer],
    pub(crate) observability: &'a AppObservability,
    pub(crate) health: &'a HealthTracker,
    pub(crate) streak_cache: &'a StreakCache,
    pub(crate) work_dir: &'a std::path::Path,
    pub(crate) reload_wake: Option<Arc<tokio::sync::Notify>>,
    pub(crate) drops_wake: Option<Arc<tokio::sync::Notify>>,
}

#[allow(clippy::too_many_lines)]
pub(crate) fn spawn_background_tasks(params: &BackgroundTaskParams<'_>) -> Result<BackgroundTasks> {
    let username = normalized_username(&params.config.username)?;
    let prediction_journal = PredictionPlacementJournal::open(params.work_dir)?;
    params.health.set_journal(prediction_journal.clone());
    let prediction_scheduler = params.user_id.map(|_| {
        PredictionEvaluationScheduler::start(params.stop_rx.clone(), params.observability)
    });
    let drop_coordinator = DropClaimCoordinator::with_account_link_and_preferences(
        params.config.drop_account_link,
        params.config.drop_preferences.clone(),
    );
    register_background_health(params);
    let transports = TransportController::start(
        params.stop_rx.clone(),
        params.initial_streamers,
        production_spawner(
            params,
            username.clone(),
            prediction_journal,
            prediction_scheduler,
            drop_coordinator.clone(),
        ),
    );
    let context = params.user_id.map(|user_id| {
        spawn_context_refresh_loop(
            params.stop_rx.clone(),
            params.runtime.clone(),
            Arc::clone(params.twitch),
            user_id.clone(),
            params.observability.clone(),
            params.health.clone(),
        )
    });
    let shared_reward_targets = params
        .config
        .steer_rewards
        .then(crate::rewards::SharedRewardTargets::default);
    let minute = params.user_id.map(|user_id| {
        spawn_minute_watcher_loop(
            params.stop_rx.clone(),
            params.runtime.clone(),
            Arc::clone(params.twitch),
            user_id.clone(),
            params.observability.clone(),
            params.health.clone(),
            drop_coordinator.clone(),
            shared_reward_targets.clone(),
            params.work_dir.to_path_buf(),
        )
    });
    let claims_enabled = params
        .initial_streamers
        .iter()
        .any(|streamer| streamer.settings.claim_drops);
    let drop =
        (claims_enabled || params.config.track_rewards || params.config.steer_rewards).then(|| {
            params
                .health
                .register("drop", std::time::Duration::from_secs(45 * 60));
            spawn_drop_claim_loop(
                params.stop_rx.clone(),
                Arc::clone(params.twitch),
                params.observability.clone(),
                params.health.clone(),
                drop_coordinator.clone(),
                DropLoopOptions {
                    claim_drops: claims_enabled,
                    track_rewards: params.config.track_rewards,
                    steer_rewards: params.config.steer_rewards,
                    shared_reward_targets,
                    username: username.clone(),
                    wake: params.drops_wake.clone(),
                },
            )
        });
    let chat = Some(spawn_chat_manager_loop(
        params.stop_rx.clone(),
        params.runtime.clone(),
        params.auth_token.to_string(),
        username,
        params.config.disable_at_in_nickname,
        params.observability.clone(),
        params.health.clone(),
        params.twitch.network().clone(),
    ));
    let streak_cache = Some(spawn_streak_cache_loop(
        params.stop_rx.clone(),
        params.runtime.clone(),
        params.streak_cache.clone(),
        params.work_dir.to_path_buf(),
        params.health.clone(),
    ));
    let streak_recovery = params.user_id.and_then(|user_id| {
        params
            .initial_streamers
            .iter()
            .any(|streamer| {
                streamer.settings.watch_streak && streamer.settings.watch_streak_vod_recovery
            })
            .then(|| {
                params
                    .health
                    .register("streak-recovery", std::time::Duration::from_secs(20 * 60));
                spawn_streak_recovery_loop(
                    params.stop_rx.clone(),
                    params.runtime.clone(),
                    Arc::clone(params.twitch),
                    user_id.clone(),
                    params.observability.clone(),
                    params.health.clone(),
                )
            })
    });
    Ok(BackgroundTasks {
        eventsub: transports.eventsub.clone(),
        pubsub: transports.pubsub.clone(),
        presence_poll: transports.presence_poll.clone(),
        context,
        minute,
        drop,
        chat,
        streak_cache,
        streak_recovery,
        session_watch: Some(spawn_session_watch(params)?),
        earnings_watch: Some(spawn_earnings_watch(params)),
        config_watch: Some(spawn_config_watch(params, transports, drop_coordinator)),
        web_ui: None,
    })
}

fn spawn_session_watch(params: &BackgroundTaskParams<'_>) -> Result<tokio::task::JoinHandle<()>> {
    let integrity = Some(IntegrityWatch {
        twitch: Arc::clone(params.twitch),
        config: params.config.integrity_helper.clone(),
        health: params.health.clone(),
    });
    Ok(spawn_session_watch_loop_with_integrity(
        params.stop_rx.clone(),
        TwitchAuthClient::with_client(build_http_client(params.twitch.network())?),
        params.auth_token.to_string(),
        generate_device_id(),
        normalized_username(&params.config.username)?,
        params.observability.clone(),
        SESSION_CHECK_INTERVAL,
        integrity,
    ))
}

fn spawn_earnings_watch(params: &BackgroundTaskParams<'_>) -> tokio::task::JoinHandle<()> {
    params
        .health
        .register(alarms::TASK_NAME, alarms::STALE_AFTER);
    alarms::spawn_earnings_watch_loop(
        params.stop_rx.clone(),
        alarms::EarningsWatchContext {
            observability: params.observability.clone(),
            health: params.health.clone(),
            work_dir: params.work_dir.to_path_buf(),
            timezone: configured_timezone(params.config),
        },
    )
}

fn spawn_config_watch(
    params: &BackgroundTaskParams<'_>,
    transports: Arc<TransportController>,
    drop_coordinator: DropClaimCoordinator,
) -> tokio::task::JoinHandle<()> {
    params
        .health
        .register(reload::TASK_NAME, reload::STALE_AFTER);
    reload::spawn_config_watch_loop(
        params.stop_rx.clone(),
        reload::ConfigWatchContext {
            config_path: params.config_path.to_path_buf(),
            work_dir: params.work_dir.to_path_buf(),
            running: params.config.clone(),
            gates: reload::StartupGates::from_streamers(params.initial_streamers),
            user_id: params.user_id.cloned(),
            runtime: params.runtime.clone(),
            twitch: Arc::clone(params.twitch),
            observability: params.observability.clone(),
            health: params.health.clone(),
            transports,
            drop_coordinator: Some(drop_coordinator),
            wake: params.reload_wake.clone(),
        },
    )
}

fn register_background_health(params: &BackgroundTaskParams<'_>) {
    if params.user_id.is_some() {
        params
            .health
            .register("eventsub", std::time::Duration::from_secs(8 * 60));
        params
            .health
            .register("pubsub", std::time::Duration::from_secs(8 * 60));
        params
            .health
            .register("presence-poll", std::time::Duration::from_secs(5 * 60));
        params
            .health
            .register("context", std::time::Duration::from_secs(30 * 60));
        params
            .health
            .register("minute", std::time::Duration::from_secs(10 * 60));
        params
            .health
            .register("minute-metadata", std::time::Duration::from_secs(10 * 60));
        params
            .health
            .register("minute-watch", std::time::Duration::from_secs(10 * 60));
    }
    params
        .health
        .register("chat", std::time::Duration::from_secs(8 * 60));
    params
        .health
        .register("streak-cache", std::time::Duration::from_secs(10 * 60));
}

/// Starts the transports whose subscriptions depend on the channel list. The
/// `bool` asks the presence poll to re-check every channel once it starts.
pub(crate) type TransportSpawner = Box<
    dyn Fn(&[Streamer], tokio::sync::watch::Receiver<bool>, bool) -> TransportTasks + Send + Sync,
>;

/// Owns the generation of `EventSub`, `PubSub` and presence-poll tasks.
///
/// Each generation has its own stop signal, which also fires when the process
/// stops. A reload stops the current generation, waits for it, then starts the
/// next one, so two generations never process events at the same time and the
/// supervisor, which reads the slots, never sees a restart as a task exit.
pub(crate) struct TransportController {
    pub(crate) eventsub: TransportSlot,
    pub(crate) pubsub: TransportSlot,
    pub(crate) presence_poll: TransportSlot,
    process_stop: tokio::sync::watch::Receiver<bool>,
    spawner: TransportSpawner,
    stop_timeout: Duration,
    generation: tokio::sync::Mutex<Arc<tokio::sync::watch::Sender<bool>>>,
}

impl TransportController {
    pub(crate) fn start(
        process_stop: tokio::sync::watch::Receiver<bool>,
        streamers: &[Streamer],
        spawner: TransportSpawner,
    ) -> Arc<Self> {
        Self::start_with_stop_timeout(process_stop, streamers, spawner, TRANSPORT_STOP_TIMEOUT)
    }

    fn start_with_stop_timeout(
        process_stop: tokio::sync::watch::Receiver<bool>,
        streamers: &[Streamer],
        spawner: TransportSpawner,
        stop_timeout: Duration,
    ) -> Arc<Self> {
        let (stop_tx, stop_rx) = generation_stop(&process_stop);
        let tasks = spawner(streamers, stop_rx, false);
        Arc::new(Self {
            eventsub: TransportSlot::new(tasks.eventsub),
            pubsub: TransportSlot::new(tasks.pubsub),
            presence_poll: TransportSlot::new(tasks.presence_poll),
            process_stop,
            spawner,
            stop_timeout,
            generation: tokio::sync::Mutex::new(stop_tx),
        })
    }

    /// Replaces the running transports with ones built for `streamers`.
    /// Returns `false` without starting anything when the process is stopping.
    pub(crate) async fn restart(&self, streamers: &[Streamer]) -> bool {
        let mut generation = self.generation.lock().await;
        let _ = generation.send(true);
        let old = [
            self.eventsub.take(),
            self.pubsub.take(),
            self.presence_poll.take(),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        stop_generation(old, self.stop_timeout).await;
        if *self.process_stop.borrow() {
            return false;
        }
        let (stop_tx, stop_rx) = generation_stop(&self.process_stop);
        let tasks = (self.spawner)(streamers, stop_rx, true);
        self.eventsub.put(tasks.eventsub);
        self.pubsub.put(tasks.pubsub);
        self.presence_poll.put(tasks.presence_poll);
        *generation = stop_tx;
        true
    }
}

/// A stop signal for one generation that also fires when the process stops.
fn generation_stop(
    process_stop: &tokio::sync::watch::Receiver<bool>,
) -> (
    Arc<tokio::sync::watch::Sender<bool>>,
    tokio::sync::watch::Receiver<bool>,
) {
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let stop_tx = Arc::new(stop_tx);
    let relay_tx = Arc::clone(&stop_tx);
    let mut process_stop = process_stop.clone();
    tokio::spawn(async move {
        loop {
            if *process_stop.borrow() {
                let _ = relay_tx.send(true);
                return;
            }
            tokio::select! {
                changed = process_stop.changed() => {
                    if changed.is_err() {
                        let _ = relay_tx.send(true);
                        return;
                    }
                }
                () = relay_tx.closed() => return,
            }
        }
    });
    (stop_tx, stop_rx)
}

async fn stop_generation(tasks: Vec<tokio::task::JoinHandle<()>>, timeout: Duration) {
    let _abort_on_drop = AbortTasksOnDrop(
        tasks
            .iter()
            .map(tokio::task::JoinHandle::abort_handle)
            .collect(),
    );
    let deadline = tokio::time::Instant::now() + timeout;
    for mut task in tasks {
        if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
            tracing::warn!(
                task = "config-watch",
                error_class = "transport-stop-timeout",
                "a transport did not stop in time during a channel list reload; aborting it"
            );
            task.abort();
            let _ = task.await;
        }
    }
}

fn production_spawner(
    params: &BackgroundTaskParams<'_>,
    username: String,
    prediction_journal: PredictionPlacementJournal,
    prediction_scheduler: Option<PredictionEvaluationScheduler>,
    drop_coordinator: DropClaimCoordinator,
) -> TransportSpawner {
    let runtime = params.runtime.clone();
    let twitch = Arc::clone(params.twitch);
    let user_id = params.user_id.cloned();
    let auth_token = params.auth_token.to_string();
    let prediction_eventsub_authorized = params.prediction_eventsub_authorized;
    let observability = params.observability.clone();
    let health = params.health.clone();
    Box::new(move |streamers, stop, resync_presence| {
        let initial_fallback = (0..streamers.len()).collect::<Vec<_>>();
        let (fallback_tx, fallback_rx) = tokio::sync::watch::channel(initial_fallback);
        let effects = |user_id: &String, scheduler: &PredictionEvaluationScheduler| {
            RuntimeEffectContext::new_with_journal(
                runtime.clone(),
                Arc::clone(&twitch),
                user_id.clone(),
                observability.clone(),
                health.clone(),
                prediction_journal.clone(),
                scheduler.clone(),
            )
        };
        let eventsub = user_id.as_ref().and_then(|user_id| {
            let scheduler = prediction_scheduler.as_ref()?;
            Some(spawn_eventsub_loop(
                stop.clone(),
                EventSubTaskContext {
                    effects: effects(user_id, scheduler),
                    auth_token: auth_token.clone(),
                    tracked_streamers: streamers.to_vec(),
                    prediction_eventsub_authorized,
                    fallback_tx,
                },
            ))
        });
        let presence_poll = user_id.as_ref().map(|_| {
            spawn_eventsub_presence_poll_loop(
                stop.clone(),
                runtime.clone(),
                Arc::clone(&twitch),
                streamers.to_vec(),
                fallback_rx,
                resync_presence,
                observability.clone(),
                health.clone(),
            )
        });
        let pubsub = user_id.as_ref().and_then(|user_id| {
            let scheduler = prediction_scheduler.as_ref()?;
            Some(spawn_pubsub_loop(
                stop.clone(),
                PubSubTaskContext {
                    effects: effects(user_id, scheduler),
                    auth_token: auth_token.clone(),
                    user_id: user_id.clone(),
                    username: username.clone(),
                    tracked_streamers: streamers.to_vec(),
                    drop_events: Some(DropEventContext {
                        twitch: Arc::clone(&twitch),
                        coordinator: drop_coordinator.clone(),
                        claim_drops: streamers
                            .iter()
                            .any(|streamer| streamer.settings.claim_drops),
                    }),
                },
            ))
        });
        for task in ["eventsub", "pubsub", "presence-poll"] {
            health.activity(task);
        }
        TransportTasks {
            eventsub,
            pubsub,
            presence_poll,
        }
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
#[path = "../tests/unit/tasks_tests.rs"]
mod tests;
