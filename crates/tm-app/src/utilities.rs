use std::sync::{Mutex, MutexGuard};

use tm_twitch::generate_device_id;

/// Acquires `mutex`, recovering the inner value if a previous holder panicked.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Acquires `lock` for reading, recovering the inner value if a previous writer panicked.
pub(crate) fn read_lock<T>(lock: &std::sync::RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Acquires `lock` for writing, recovering the inner value if a previous writer panicked.
pub(crate) fn write_lock<T>(lock: &std::sync::RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Resolves once `stop` becomes `true` or its sender is dropped.
pub(crate) async fn stopped(stop: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

pub(crate) fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or_default()
}

pub(crate) async fn sleep_or_stop(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    duration: std::time::Duration,
) -> bool {
    tokio::select! {
        changed = stop.changed() => {
            changed.is_err() || *stop.borrow()
        }
        () = tokio::time::sleep(duration) => false,
    }
}

/// Runs `work` unless shutdown is requested first; `None` means it was dropped.
pub(crate) async fn run_until_stopped<F: std::future::Future>(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    work: F,
) -> Option<F::Output> {
    tokio::pin!(work);
    loop {
        if *stop.borrow_and_update() {
            return None;
        }
        tokio::select! {
            output = &mut work => return Some(output),
            changed = stop.changed() => {
                if changed.is_err() {
                    return None;
                }
            }
        }
    }
}

pub(crate) fn new_session_id() -> String {
    format!("session-{}", generate_device_id())
}

pub(crate) fn time_now() -> tm_runtime::RuntimeTime {
    tm_runtime::RuntimeTime::now_utc()
}

pub(crate) fn configured_timezone(
    config: &tm_config::ConfigFile,
) -> Option<tm_observability::Timezone> {
    config
        .timezone
        .as_deref()
        .and_then(tm_observability::parse_timezone)
}
