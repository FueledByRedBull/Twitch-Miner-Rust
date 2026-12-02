use tm_twitch::generate_device_id;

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
