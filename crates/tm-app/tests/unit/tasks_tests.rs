use std::sync::Arc;
use std::time::Duration;

use tm_observability::DiscordClient;
use tm_twitch::{TwitchClient, TwitchEndpoints};

use super::{spawn_background_tasks, BackgroundTaskParams, BackgroundTasks, TransportSlot};
use crate::observability::{AppObservability, AppObservabilitySettings};
use crate::shutdown::shutdown_background_tasks;
use crate::status::HealthTracker;
use crate::streak_cache::StreakCache;

fn empty_tasks() -> BackgroundTasks {
    BackgroundTasks {
        eventsub: TransportSlot::default(),
        pubsub: TransportSlot::default(),
        presence_poll: TransportSlot::default(),
        context: None,
        minute: None,
        drop: None,
        chat: None,
        streak_cache: None,
        streak_recovery: None,
        session_watch: None,
        earnings_watch: None,
        config_watch: None,
        web_ui: None,
    }
}

#[tokio::test]
async fn reports_unexpectedly_finished_tasks() {
    let mut tasks = empty_tasks();
    tasks.eventsub = TransportSlot::new(Some(tokio::spawn(async {})));

    tokio::task::yield_now().await;

    assert_eq!(tasks.unexpectedly_finished(), vec!["eventsub"]);
}

#[tokio::test]
async fn pubsub_exit_does_not_terminate_other_transports() {
    let mut tasks = empty_tasks();
    let (_eventsub_tx, eventsub_rx) = tokio::sync::oneshot::channel::<()>();
    tasks.eventsub = TransportSlot::new(Some(tokio::spawn(async move {
        let _ = eventsub_rx.await;
    })));
    tasks.pubsub = TransportSlot::new(Some(tokio::spawn(async {})));

    tokio::task::yield_now().await;

    assert!(tasks.unexpectedly_finished().is_empty());
    assert!(!tasks.eventsub.is_finished());
}

#[tokio::test]
async fn ignores_running_and_absent_tasks() {
    let mut tasks = empty_tasks();
    let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
    tasks.chat = Some(tokio::spawn(async move {
        let _ = rx.await;
    }));

    assert!(tasks.unexpectedly_finished().is_empty());
}

#[tokio::test]
async fn reports_panicked_tasks() {
    let mut tasks = empty_tasks();
    tasks.minute = Some(tokio::spawn(async { panic!("synthetic task failure") }));

    while !tasks
        .minute
        .as_ref()
        .is_some_and(tokio::task::JoinHandle::is_finished)
    {
        tokio::task::yield_now().await;
    }

    assert_eq!(tasks.unexpectedly_finished(), vec!["minute"]);
}

fn test_observability() -> AppObservability {
    AppObservability::new(
        None,
        DiscordClient::new(Duration::from_secs(1)).unwrap(),
        AppObservabilitySettings::default(),
    )
}

fn test_twitch() -> Arc<TwitchClient> {
    Arc::new(TwitchClient::with_client_and_endpoints(
        reqwest::Client::new(),
        "token",
        "user-agent",
        TwitchEndpoints::default(),
    ))
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn task_wiring_respects_authenticated_and_optional_feature_boundaries() {
    let config = tm_config::ConfigFile {
        username: String::from("tester"),
        ..tm_config::ConfigFile::default()
    };
    let twitch = test_twitch();
    let runtime = tm_runtime::spawn_runtime_state(tm_runtime::RuntimeState::from_targets(
        &config,
        &[],
        tm_domain::OffsetDateTime::UNIX_EPOCH,
    ));
    let observability = test_observability();
    let cache = StreakCache::default();
    let directory = tempfile::tempdir().unwrap();
    let config_path = directory.path().join("config.json");

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(true);
    let health = HealthTracker::default();
    let tasks = spawn_background_tasks(&BackgroundTaskParams {
        config: &config,
        config_path: &config_path,
        stop_rx,
        runtime: &runtime,
        twitch: &twitch,
        auth_token: "token",
        user_id: None,
        prediction_eventsub_authorized: false,
        initial_streamers: &[],
        observability: &observability,
        health: &health,
        streak_cache: &cache,
        work_dir: directory.path(),
        reload_wake: None,
        drops_wake: None,
    })
    .unwrap();
    assert!(tasks.eventsub.is_none());
    assert!(tasks.pubsub.is_none());
    assert!(tasks.presence_poll.is_none());
    assert!(tasks.context.is_none());
    assert!(tasks.minute.is_none());
    assert!(tasks.drop.is_none());
    assert!(tasks.streak_recovery.is_none());
    assert!(tasks.chat.is_some());
    assert!(tasks.streak_cache.is_some());
    assert!(tasks.earnings_watch.is_some());
    assert!(tasks.config_watch.is_some());
    assert_eq!(health.task_consecutive_failures("chat"), Some(0));
    assert_eq!(health.task_consecutive_failures("streak-cache"), Some(0));
    assert_eq!(health.task_consecutive_failures("earnings-watch"), Some(0));
    assert_eq!(health.task_consecutive_failures("config-watch"), Some(0));
    shutdown_background_tasks(stop_tx, tasks).await;

    let streamer = tm_domain::Streamer {
        username: String::from("alice"),
        channel_id: String::from("100"),
        settings: tm_domain::StreamerSettings {
            claim_drops: true,
            watch_streak: true,
            watch_streak_vod_recovery: true,
            ..tm_domain::StreamerSettings::default()
        },
        ..tm_domain::Streamer::default()
    };
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(true);
    let health = HealthTracker::default();
    let tasks = spawn_background_tasks(&BackgroundTaskParams {
        config: &config,
        config_path: &config_path,
        stop_rx,
        runtime: &runtime,
        twitch: &twitch,
        auth_token: "token",
        user_id: Some(&String::from("user-1")),
        prediction_eventsub_authorized: true,
        initial_streamers: std::slice::from_ref(&streamer),
        observability: &observability,
        health: &health,
        streak_cache: &cache,
        work_dir: directory.path(),
        reload_wake: None,
        drops_wake: None,
    })
    .unwrap();
    assert!(tasks.eventsub.is_some());
    assert!(tasks.pubsub.is_some());
    assert!(tasks.presence_poll.is_some());
    assert!(tasks.context.is_some());
    assert!(tasks.minute.is_some());
    assert!(tasks.drop.is_some());
    assert!(tasks.streak_recovery.is_some());
    assert!(tasks.chat.is_some());
    assert!(tasks.streak_cache.is_some());
    assert!(tasks.earnings_watch.is_some());
    assert!(tasks.config_watch.is_some());
    for task in [
        "eventsub",
        "pubsub",
        "presence-poll",
        "context",
        "minute",
        "minute-metadata",
        "minute-watch",
        "drop",
        "chat",
        "streak-cache",
        "earnings-watch",
        "config-watch",
        "streak-recovery",
    ] {
        assert_eq!(health.task_consecutive_failures(task), Some(0), "{task}");
    }
    shutdown_background_tasks(stop_tx, tasks).await;
}

#[tokio::test]
async fn authenticated_wiring_keeps_core_loops_without_optional_feature_tasks() {
    let config = tm_config::ConfigFile {
        username: String::from("tester"),
        ..tm_config::ConfigFile::default()
    };
    let streamer = tm_domain::Streamer {
        username: String::from("alice"),
        channel_id: String::from("100"),
        ..tm_domain::Streamer::default()
    };
    let twitch = test_twitch();
    let runtime = tm_runtime::spawn_runtime_state(tm_runtime::RuntimeState::from_targets(
        &config,
        std::slice::from_ref(&streamer.username),
        tm_domain::OffsetDateTime::UNIX_EPOCH,
    ));
    let observability = test_observability();
    let cache = StreakCache::default();
    let directory = tempfile::tempdir().unwrap();
    let config_path = directory.path().join("config.json");
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(true);
    let health = HealthTracker::default();

    let tasks = spawn_background_tasks(&BackgroundTaskParams {
        config: &config,
        config_path: &config_path,
        stop_rx,
        runtime: &runtime,
        twitch: &twitch,
        auth_token: "token",
        user_id: Some(&String::from("user-1")),
        prediction_eventsub_authorized: false,
        initial_streamers: std::slice::from_ref(&streamer),
        observability: &observability,
        health: &health,
        streak_cache: &cache,
        work_dir: directory.path(),
        reload_wake: None,
        drops_wake: None,
    })
    .unwrap();

    assert!(tasks.eventsub.is_some());
    assert!(tasks.pubsub.is_some());
    assert!(tasks.presence_poll.is_some());
    assert!(tasks.context.is_some());
    assert!(tasks.minute.is_some());
    assert!(tasks.drop.is_none());
    assert!(tasks.streak_recovery.is_none());
    assert!(tasks.chat.is_some());
    assert!(tasks.streak_cache.is_some());
    assert!(tasks.earnings_watch.is_some());
    assert!(tasks.config_watch.is_some());
    for task in [
        "eventsub",
        "pubsub",
        "presence-poll",
        "context",
        "minute",
        "minute-metadata",
        "minute-watch",
        "chat",
        "streak-cache",
        "earnings-watch",
        "config-watch",
    ] {
        assert_eq!(health.task_consecutive_failures(task), Some(0), "{task}");
    }
    assert_eq!(health.task_consecutive_failures("drop"), None);
    assert_eq!(health.task_consecutive_failures("streak-recovery"), None);

    shutdown_background_tasks(stop_tx, tasks).await;
}

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use tm_domain::Streamer;

use super::{TransportController, TransportSpawner, TransportTasks};

/// Counts the fake transport tasks that are alive, and how many were alive
/// at the same time, across generations.
#[derive(Default)]
struct Generations {
    starts: AtomicUsize,
    alive: AtomicUsize,
    most_alive: AtomicUsize,
    resyncs: Mutex<Vec<bool>>,
    channel_counts: Mutex<Vec<usize>>,
}

fn fake_spawner(generations: &Arc<Generations>, obey_stop: bool) -> TransportSpawner {
    let generations = Arc::clone(generations);
    Box::new(move |streamers, stop, resync| {
        generations.starts.fetch_add(1, Ordering::SeqCst);
        generations.resyncs.lock().unwrap().push(resync);
        generations
            .channel_counts
            .lock()
            .unwrap()
            .push(streamers.len());
        let spawn = || {
            let alive = generations.alive.fetch_add(1, Ordering::SeqCst) + 1;
            generations.most_alive.fetch_max(alive, Ordering::SeqCst);
            let generations = Arc::clone(&generations);
            let mut stop = stop.clone();
            tokio::spawn(async move {
                if obey_stop {
                    while !*stop.borrow() {
                        if stop.changed().await.is_err() {
                            break;
                        }
                    }
                    generations.alive.fetch_sub(1, Ordering::SeqCst);
                } else {
                    std::future::pending::<()>().await;
                }
            })
        };
        TransportTasks {
            eventsub: Some(spawn()),
            pubsub: Some(spawn()),
            presence_poll: None,
        }
    })
}

fn tasks_over(controller: &TransportController) -> BackgroundTasks {
    let mut tasks = empty_tasks();
    tasks.eventsub = controller.eventsub.clone();
    tasks.pubsub = controller.pubsub.clone();
    tasks.presence_poll = controller.presence_poll.clone();
    tasks
}

#[tokio::test]
async fn restarting_transports_never_looks_like_an_exited_task_and_never_overlaps() {
    let generations = Arc::new(Generations::default());
    let (_process_tx, process_rx) = tokio::sync::watch::channel(false);
    let controller = TransportController::start(process_rx, &[], fake_spawner(&generations, true));
    let tasks = tasks_over(&controller);
    let watching = Arc::new(tokio::sync::Notify::new());
    let supervisor = tokio::spawn({
        let watching = Arc::clone(&watching);
        let tasks = tasks_over(&controller);
        async move {
            let mut sightings = Vec::new();
            loop {
                let finished = tasks.unexpectedly_finished();
                if !finished.is_empty() {
                    sightings.push(finished);
                }
                tokio::select! {
                    () = watching.notified() => return sightings,
                    () = tokio::task::yield_now() => {}
                }
            }
        }
    });

    for channels in 1..=3 {
        let streamers = vec![Streamer::default(); channels];
        assert!(controller.restart(&streamers).await);
    }

    watching.notify_one();
    assert!(supervisor.await.unwrap().is_empty());
    assert_eq!(generations.starts.load(Ordering::SeqCst), 4);
    assert_eq!(
        *generations.resyncs.lock().unwrap(),
        [false, true, true, true]
    );
    assert_eq!(*generations.channel_counts.lock().unwrap(), [0, 1, 2, 3]);
    assert_eq!(
        generations.most_alive.load(Ordering::SeqCst),
        2,
        "only one generation of two tasks is ever alive"
    );
    assert!(tasks.eventsub.is_some() && tasks.pubsub.is_some());
    assert!(tasks.unexpectedly_finished().is_empty());
}

#[tokio::test]
async fn shutdown_after_a_restart_joins_the_current_generation() {
    let generations = Arc::new(Generations::default());
    let (process_tx, process_rx) = tokio::sync::watch::channel(false);
    let controller = TransportController::start(process_rx, &[], fake_spawner(&generations, true));
    assert!(controller.restart(&[Streamer::default()]).await);
    assert_eq!(generations.alive.load(Ordering::SeqCst), 2);

    shutdown_background_tasks(process_tx, tasks_over(&controller)).await;

    assert_eq!(generations.alive.load(Ordering::SeqCst), 0);
    assert!(controller.eventsub.is_none() && controller.pubsub.is_none());
    // Nothing starts once the process is stopping.
    assert!(!controller.restart(&[Streamer::default()]).await);
    assert_eq!(generations.starts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn shutdown_during_a_restart_aborts_the_wait_and_starts_nothing() {
    let generations = Arc::new(Generations::default());
    let (process_tx, process_rx) = tokio::sync::watch::channel(false);
    // The old generation ignores its stop signal, so the restart is stuck
    // waiting for it until the stop timeout.
    let controller = TransportController::start_with_stop_timeout(
        process_rx,
        &[],
        fake_spawner(&generations, false),
        Duration::from_millis(100),
    );
    let reload = {
        let controller = Arc::clone(&controller);
        tokio::spawn(async move {
            controller.restart(&[Streamer::default()]).await;
        })
    };
    while controller.eventsub.is_some() {
        tokio::task::yield_now().await;
    }
    let mut tasks = tasks_over(&controller);
    tasks.config_watch = Some(reload);

    shutdown_background_tasks(process_tx, tasks).await;

    assert_eq!(generations.starts.load(Ordering::SeqCst), 1);
    assert!(controller.eventsub.is_none());
}

#[tokio::test]
async fn a_stuck_old_generation_is_aborted_after_the_stop_timeout_and_a_cancelled_restart_aborts_it(
) {
    let generations = Arc::new(Generations::default());
    let (_process_tx, process_rx) = tokio::sync::watch::channel(false);
    let controller = TransportController::start_with_stop_timeout(
        process_rx.clone(),
        &[],
        fake_spawner(&generations, false),
        Duration::from_millis(50),
    );
    assert!(controller.restart(&[Streamer::default()]).await);
    assert_eq!(generations.starts.load(Ordering::SeqCst), 2);

    let slow = TransportController::start_with_stop_timeout(
        process_rx,
        &[],
        fake_spawner(&generations, false),
        Duration::from_secs(60),
    );
    let old = slow.eventsub.take().unwrap();
    let abort = old.abort_handle();
    slow.eventsub.put(Some(old));
    let cancelled = tokio::time::timeout(
        Duration::from_millis(50),
        slow.restart(&[Streamer::default()]),
    )
    .await;
    assert!(cancelled.is_err());
    for _ in 0..50 {
        if abort.is_finished() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        abort.is_finished(),
        "dropping a restart aborts the old tasks"
    );
}
