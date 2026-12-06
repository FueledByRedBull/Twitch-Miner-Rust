use anyhow::{anyhow, Result};

use crate::status::StatusReporter;
use crate::{BackgroundTasks, SHUTDOWN_TASK_GRACE_PERIOD};

// Dropping a JoinHandle detaches its task; transport owners must also cancel children.
pub(crate) struct AbortTasksOnDrop(pub(crate) Vec<tokio::task::AbortHandle>);

impl Drop for AbortTasksOnDrop {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

pub(crate) async fn shutdown_background_tasks(
    stop_tx: tokio::sync::watch::Sender<bool>,
    tasks: BackgroundTasks,
) {
    let _ = stop_tx.send(true);
    // A reload in progress owns the transport handles until it finishes or is
    // cancelled, so it is joined first and the transports are read afterwards.
    if let Some(task) = tasks.config_watch {
        await_shutdown_task("config-watch", task).await;
    }
    let mut waits = tokio::task::JoinSet::new();
    for (name, task) in [
        ("eventsub", tasks.eventsub.take()),
        ("pubsub", tasks.pubsub.take()),
        ("presence-poll", tasks.presence_poll.take()),
        ("context", tasks.context),
        ("minute", tasks.minute),
        ("drop", tasks.drop),
        ("chat", tasks.chat),
        ("streak-cache", tasks.streak_cache),
        ("streak-recovery", tasks.streak_recovery),
        ("session-watch", tasks.session_watch),
        ("earnings-watch", tasks.earnings_watch),
        (crate::web::TASK_NAME, tasks.web_ui),
    ] {
        if let Some(task) = task {
            waits.spawn(async move {
                await_shutdown_task(name, task).await;
            });
        }
    }
    while waits.join_next().await.is_some() {}
}

pub(crate) async fn await_shutdown_task(name: &str, mut task: tokio::task::JoinHandle<()>) {
    await_shutdown_task_with_grace(name, &mut task, SHUTDOWN_TASK_GRACE_PERIOD).await;
}

async fn await_shutdown_task_with_grace(
    name: &str,
    task: &mut tokio::task::JoinHandle<()>,
    grace: std::time::Duration,
) {
    match tokio::time::timeout(grace, &mut *task).await {
        Ok(Ok(())) => {
            tracing::info!(task = name, "shutdown task stopped");
        }
        Ok(Err(error)) => {
            tracing::warn!(task = name, %error, "shutdown task failed while stopping");
        }
        Err(_) => {
            tracing::warn!(
                task = name,
                timeout_seconds = SHUTDOWN_TASK_GRACE_PERIOD.as_secs(),
                "shutdown task exceeded grace period; aborting"
            );
            task.abort();
            let _ = task.await;
        }
    }
}

pub(crate) async fn wait_for_shutdown_or_task_failure<F>(
    tasks: &BackgroundTasks,
    status: &StatusReporter,
    signal: F,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    tokio::pin!(signal);
    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(30));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            result = &mut signal => return result,
            _ = heartbeat.tick() => {
                let finished = tasks.unexpectedly_finished();
                if !finished.is_empty() {
                    return Err(anyhow!("background task exited unexpectedly: {}", finished.join(", ")));
                }
                status.supervision_heartbeat()?;
            }
        }
    }
}

pub(crate) async fn wait_for_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                result?;
            }
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    use super::{await_shutdown_task, await_shutdown_task_with_grace, shutdown_background_tasks};
    use crate::tasks::TransportSlot;
    use crate::BackgroundTasks;

    struct DropProbe(Arc<AtomicBool>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn aborting_a_transport_owner_cancels_its_children() {
        let dropped = Arc::new(AtomicBool::new(false));
        let child_dropped = Arc::clone(&dropped);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let parent = tokio::spawn(async move {
            let child = tokio::spawn(async move {
                let _probe = DropProbe(child_dropped);
                let _ = started_tx.send(());
                std::future::pending::<()>().await;
            });
            let _children = super::AbortTasksOnDrop(vec![child.abort_handle()]);
            let _ = child.await;
        });
        assert!(started_rx.await.is_ok());
        parent.abort();
        assert!(parent.await.is_err());
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while !dropped.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_ok()
        );
    }

    #[tokio::test]
    async fn shutdown_waiter_handles_completed_and_aborted_tasks() {
        await_shutdown_task("completed", tokio::spawn(async {})).await;

        let aborted = tokio::spawn(async { std::future::pending::<()>().await });
        aborted.abort();
        await_shutdown_task("aborted", aborted).await;
    }

    #[tokio::test]
    async fn shutdown_waiter_contains_a_task_failure() {
        let failed = tokio::spawn(async { panic!("synthetic shutdown failure") });
        await_shutdown_task("failed", failed).await;
    }

    #[tokio::test]
    async fn shutdown_waiter_aborts_a_stuck_active_operation() {
        let started = Arc::new(AtomicBool::new(false));
        let dropped = Arc::new(AtomicBool::new(false));
        let task_started = Arc::clone(&started);
        let task_dropped = Arc::clone(&dropped);
        let mut task = tokio::spawn(async move {
            let _probe = DropProbe(task_dropped);
            task_started.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
        });
        while !started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }

        await_shutdown_task_with_grace("active-operation", &mut task, std::time::Duration::ZERO)
            .await;
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn shutdown_orchestrator_signals_and_drains_mixed_task_outcomes() {
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let observed_stop = Arc::new(AtomicBool::new(false));
        let observed_stop_task = Arc::clone(&observed_stop);
        let stopping = tokio::spawn(async move {
            if stop_rx.changed().await.is_ok() && *stop_rx.borrow() {
                observed_stop_task.store(true, Ordering::SeqCst);
            }
        });
        let aborted = tokio::spawn(async { std::future::pending::<()>().await });
        aborted.abort();
        let completed = tokio::spawn(async {});

        shutdown_background_tasks(
            stop_tx,
            BackgroundTasks {
                eventsub: TransportSlot::new(Some(stopping)),
                pubsub: TransportSlot::new(Some(aborted)),
                presence_poll: TransportSlot::new(Some(completed)),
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
            },
        )
        .await;

        assert!(observed_stop.load(Ordering::SeqCst));
    }
}
