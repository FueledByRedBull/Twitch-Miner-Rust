use std::sync::Arc;
use std::time::{Duration, Instant};

use tm_pubsub::{EventSubClient, EventSubClientSettings, EventSubConnectionEvent, EventSubError};
use tm_twitch::{TwitchClient, TwitchFailureClass};

use crate::observability::AppObservability;
use crate::runtime_effects::{
    execute_runtime_effects, reconcile_prediction_journal, RuntimeEffectContext,
};
use crate::status::HealthTracker;
use crate::utilities::time_now;

// Attempts after a drop start at 0, 10, 30, 70 and 150 s, so an outage of up
// to about two minutes costs four failures rather than the five that mark the
// task unhealthy.
const EVENTSUB_RECONNECT_BASE_SECONDS: u64 = 10;
const EVENTSUB_RECONNECT_MAX_SECONDS: u64 = 5 * 60;
const PRESENCE_POLL_INTERVAL: Duration = Duration::from_secs(60);
const PRESENCE_POLL_CONCURRENCY: usize = 4;

pub(crate) struct EventSubTaskContext {
    pub(crate) effects: RuntimeEffectContext,
    pub(crate) auth_token: String,
    pub(crate) tracked_streamers: Vec<tm_domain::Streamer>,
    pub(crate) prediction_eventsub_authorized: bool,
    pub(crate) fallback_tx: tokio::sync::watch::Sender<Vec<usize>>,
}

impl EventSubTaskContext {
    fn runtime_effect_context(&self) -> RuntimeEffectContext {
        self.effects.clone()
    }
}

pub(crate) fn spawn_eventsub_loop(
    stop: tokio::sync::watch::Receiver<bool>,
    context: EventSubTaskContext,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_eventsub_loop(stop, context))
}

async fn run_eventsub_loop(
    mut stop: tokio::sync::watch::Receiver<bool>,
    context: EventSubTaskContext,
) {
    let mut failure_attempt = 0_u32;
    loop {
        if *stop.borrow() {
            break;
        }
        context.effects.health.activity("eventsub");
        let _ = context
            .fallback_tx
            .send((0..context.tracked_streamers.len()).collect());
        let Some(connection_result) = listen_once(&mut stop, &context, &mut failure_attempt).await
        else {
            break;
        };
        if !record_connection_result(
            connection_result,
            &context.effects.health,
            &mut failure_attempt,
        ) {
            break;
        }
        if wait_to_reconnect(&mut stop, failure_attempt).await {
            break;
        }
    }
}

async fn listen_once(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    context: &EventSubTaskContext,
    failure_attempt: &mut u32,
) -> Option<Result<Result<(), EventSubError>, tokio::task::JoinError>> {
    let client = match build_eventsub_client(context) {
        Ok(client) => client,
        Err(error) => return Some(Ok(Err(EventSubError::Http(error)))),
    };
    let (sender, mut receiver) = tokio::sync::mpsc::channel(128);
    let connect = tokio::spawn({
        let tracked_streamers = context.tracked_streamers.clone();
        async move { client.connect_and_listen(&tracked_streamers, sender).await }
    });
    let _connection_guard = crate::shutdown::AbortTasksOnDrop(vec![connect.abort_handle()]);
    tokio::pin!(connect);
    let connection_result = loop {
        if *stop.borrow() || stop.has_changed().is_err() {
            connect.as_mut().abort();
            let _ = connect.as_mut().await;
            return None;
        }
        tokio::select! {
            biased;
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    connect.as_mut().abort();
                    let _ = connect.as_mut().await;
                    return None;
                }
            }
            Some(message) = receiver.recv() => {
                if matches!(&message, EventSubConnectionEvent::Heartbeat) {
                    *failure_attempt = 0;
                }
                if process_eventsub_message(context, message).await {
                    connect.as_mut().abort();
                    let _ = connect.await;
                    return None;
                }
            }
            result = &mut connect => break result,
        }
    };
    while let Ok(message) = receiver.try_recv() {
        if *stop.borrow() || stop.has_changed().is_err() {
            return None;
        }
        if process_eventsub_message(context, message).await {
            return None;
        }
    }
    Some(connection_result)
}

fn build_eventsub_client(context: &EventSubTaskContext) -> Result<EventSubClient, reqwest::Error> {
    let mut settings = EventSubClientSettings::with_network(
        tm_twitch::CLIENT_ID,
        context.auth_token.clone(),
        context.effects.twitch.network(),
    )?;
    settings.authorized_prediction_broadcaster_id = context
        .prediction_eventsub_authorized
        .then(|| context.effects.persistent_user_id.clone());
    Ok(EventSubClient::new(settings))
}

async fn process_eventsub_message(
    context: &EventSubTaskContext,
    message: EventSubConnectionEvent,
) -> bool {
    update_presence_fallback(&context.fallback_tx, &message);
    handle_eventsub_message(context, message).await
}

fn record_connection_result(
    connection_result: Result<Result<(), EventSubError>, tokio::task::JoinError>,
    health: &HealthTracker,
    failure_attempt: &mut u32,
) -> bool {
    *failure_attempt = failure_attempt.saturating_add(1);
    match connection_result {
        Ok(Ok(())) => {
            health.failure("eventsub", "connection-closed");
            tracing::warn!(
                task = "eventsub",
                error_class = "connection-closed",
                failure_attempt = *failure_attempt,
                "EventSub connection closed; reconnecting"
            );
        }
        Ok(Err(EventSubError::Revoked { .. })) => {
            health.failure("eventsub", "revoked");
            tracing::error!(
                task = "eventsub",
                error_class = "revoked",
                "EventSub subscription revoked; retrying after backoff"
            );
        }
        Ok(Err(error)) => {
            let error_class = classify_eventsub_error(&error);
            health.failure("eventsub", error_class);
            tracing::warn!(
                task = "eventsub",
                error_class,
                failure_attempt = *failure_attempt,
                %error,
                "EventSub connection failed; reconnecting"
            );
        }
        Err(error) if error.is_cancelled() => return false,
        Err(error) => {
            health.failure("eventsub", "connection-task");
            tracing::error!(
                task = "eventsub",
                error_class = "connection-task",
                failure_attempt = *failure_attempt,
                %error,
                "EventSub task failed; reconnecting"
            );
        }
    }
    true
}

async fn wait_to_reconnect(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    failure_attempt: u32,
) -> bool {
    let delay = eventsub_reconnect_delay(failure_attempt);
    tokio::select! {
        changed = stop.changed() => changed.is_err() || *stop.borrow(),
        () = tokio::time::sleep(delay) => false,
    }
}

// The poll takes the channel list and its transport signals as separate values.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_eventsub_presence_poll_loop(
    stop: tokio::sync::watch::Receiver<bool>,
    runtime: tm_runtime::RuntimeHandle,
    twitch: Arc<TwitchClient>,
    tracked_streamers: Vec<tm_domain::Streamer>,
    fallback_rx: tokio::sync::watch::Receiver<Vec<usize>>,
    resync_on_start: bool,
    observability: AppObservability,
    health: HealthTracker,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut stop = stop;
        let mut fallback_rx = fallback_rx;
        if resync_on_start {
            // The previous transports stopped while a channel may have gone online
            // or offline, and nothing replays a missed transition.
            let every_channel = (0..tracked_streamers.len()).collect::<Vec<_>>();
            tokio::select! {
                () = poll_presence_fallback(
                    &runtime,
                    &twitch,
                    &tracked_streamers,
                    &every_channel,
                    &observability,
                    &health,
                ) => {}
                _ = stop.changed() => {
                    if *stop.borrow() {
                        return;
                    }
                }
            }
        }
        let mut ticker = tokio::time::interval_at(
            tokio::time::Instant::now() + PRESENCE_POLL_INTERVAL,
            PRESENCE_POLL_INTERVAL,
        );
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                changed = fallback_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let indices = fallback_rx.borrow().clone();
                    poll_presence_fallback(
                        &runtime,
                        &twitch,
                        &tracked_streamers,
                        &indices,
                        &observability,
                        &health,
                    ).await;
                }
            }
        }
    })
}

fn update_presence_fallback(
    fallback_tx: &tokio::sync::watch::Sender<Vec<usize>>,
    message: &EventSubConnectionEvent,
) {
    let EventSubConnectionEvent::Setup(report) = message else {
        return;
    };
    let indices = report
        .capabilities
        .iter()
        .filter(|capability| capability.presence_source == "gql-polling")
        .map(|capability| capability.streamer_index)
        .collect();
    let _ = fallback_tx.send(indices);
}

async fn poll_presence_fallback(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &Arc<TwitchClient>,
    tracked_streamers: &[tm_domain::Streamer],
    indices: &[usize],
    observability: &AppObservability,
    health: &HealthTracker,
) {
    let mut queries = tokio::task::JoinSet::new();
    let mut next = 0_usize;
    let mut failure_class = None;
    let mut failed_requests = 0_usize;
    while next < indices.len() || !queries.is_empty() {
        while next < indices.len() && queries.len() < PRESENCE_POLL_CONCURRENCY {
            let streamer_index = indices[next];
            next += 1;
            let Some(streamer) = tracked_streamers.get(streamer_index) else {
                failure_class.get_or_insert("missing-streamer");
                continue;
            };
            let channel_id = streamer.channel_id.clone();
            let Ok(Some(generation)) = runtime.begin_stream_update(channel_id.clone()).await else {
                failure_class.get_or_insert("state-update");
                continue;
            };
            let twitch = Arc::clone(twitch);
            queries.spawn(async move {
                let result = twitch.is_stream_live(&channel_id).await;
                (streamer_index, channel_id, generation, result)
            });
        }

        let Some(result) = queries.join_next().await else {
            continue;
        };
        match result {
            Ok((streamer_index, channel_id, generation, Ok(online))) => {
                match runtime
                    .set_presence_if_current(&channel_id, online, generation, time_now())
                    .await
                {
                    Ok(true) => {
                        let event = tm_domain::MinerEvent::Playback {
                            channel_id,
                            kind: if online {
                                tm_pubsub::PlaybackType::StreamUp
                            } else {
                                tm_pubsub::PlaybackType::StreamDown
                            },
                        };
                        if let Err(error) =
                            crate::pubsub::log_pubsub_event(runtime, observability, &event).await
                        {
                            failure_class.get_or_insert("log-handling");
                            tracing::warn!(
                                task = "presence-poll",
                                error_class = "log-handling",
                                streamer_index,
                                %error,
                                "presence polling transition log failed"
                            );
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        failure_class.get_or_insert("state-update");
                        tracing::warn!(
                            task = "presence-poll",
                            error_class = "state-update",
                            streamer_index,
                            %error,
                            "presence polling state update failed"
                        );
                    }
                }
            }
            Ok((_, _, _, Err(error))) => {
                failure_class.get_or_insert(classify_presence_poll_error(error.failure_class()));
                failed_requests += 1;
            }
            Err(error) => {
                failure_class.get_or_insert("poll-task");
                tracing::warn!(
                    task = "presence-poll",
                    error_class = "poll-task",
                    %error,
                    "presence polling task failed"
                );
            }
        }
    }
    if let (Some(error_class), true) = (failure_class, failed_requests > 0) {
        // An outage fails every request in the cycle the same way: one line.
        tracing::warn!(
            task = "presence-poll",
            error_class,
            failed_requests,
            "presence polling requests failed"
        );
    }
    match failure_class {
        Some(error_class) => health.failure("presence-poll", error_class),
        None => health.success("presence-poll"),
    }
}

fn classify_presence_poll_error(error: TwitchFailureClass) -> &'static str {
    match error {
        TwitchFailureClass::Unauthorized => "unauthorized",
        TwitchFailureClass::RateLimited => "rate-limited",
        TwitchFailureClass::ServerError => "server-error",
        TwitchFailureClass::Timeout => "timeout",
        TwitchFailureClass::ConnectionReset => "connection-reset",
        TwitchFailureClass::PersistedQueryNotFound => "persisted-query-not-found",
        TwitchFailureClass::IntegrityRequired => "integrity-required",
        TwitchFailureClass::Other => "contract-or-shape",
    }
}

async fn handle_eventsub_message(
    context: &EventSubTaskContext,
    message: EventSubConnectionEvent,
) -> bool {
    match message {
        EventSubConnectionEvent::Setup(report) => {
            context.effects.health.record_eventsub_setup(*report);
            context.effects.health.success("eventsub");
        }
        EventSubConnectionEvent::Heartbeat => context.effects.health.success("eventsub"),
        EventSubConnectionEvent::Event(event) => {
            let log_event = (*event).clone();
            let received_at = Instant::now();
            match context
                .effects
                .runtime
                .apply_event_with_outcome(*event, time_now())
                .await
            {
                Ok(application) => {
                    context
                        .effects
                        .runtime
                        .metrics_handle()
                        .record_transport_latency(received_at.elapsed());
                    context.effects.health.success("eventsub");
                    if application.changed {
                        if let Err(error) = crate::pubsub::log_pubsub_event(
                            &context.effects.runtime,
                            &context.effects.observability,
                            &log_event,
                        )
                        .await
                        {
                            tracing::warn!(
                                task = "eventsub",
                                error_class = "log-handling",
                                %error,
                                "EventSub log handling failed"
                            );
                        }
                    }
                    if let Err(error) = reconcile_prediction_journal(
                        &context.effects.runtime,
                        &context.effects.prediction_journal,
                        &context.effects.persistent_user_id,
                        &log_event,
                    )
                    .await
                    {
                        tracing::warn!(
                            task = "eventsub",
                            error_class = "prediction-journal",
                            %error,
                            "failed to reconcile prediction placement journal"
                        );
                    }
                    let effect_context = context.runtime_effect_context();
                    if let Err(error) =
                        execute_runtime_effects(&effect_context, application.effects).await
                    {
                        tracing::warn!(
                            task = "eventsub",
                            error_class = "runtime-effect",
                            %error,
                            "EventSub runtime effect execution failed"
                        );
                    }
                }
                Err(error) => {
                    context
                        .effects
                        .health
                        .failure("eventsub", "event-application");
                    tracing::warn!(
                        task = "eventsub",
                        error_class = "event-application",
                        %error,
                        "EventSub event application failed"
                    );
                }
            }
        }
    }
    false
}

fn classify_eventsub_error(error: &EventSubError) -> &'static str {
    match error {
        EventSubError::HttpStatus { status, .. } if matches!(status.as_u16(), 401 | 403) => {
            "unauthorized"
        }
        EventSubError::HttpStatus { status, .. } if status.as_u16() == 429 => "rate-limited",
        EventSubError::HttpStatus { status, .. } if status.is_server_error() => "server-error",
        EventSubError::HttpStatus { .. } => "http-status",
        EventSubError::Http(_) => "http-error",
        EventSubError::WebSocket(_) => "connection-reset",
        EventSubError::Timeout(stage) => stage.failure_class(),
        EventSubError::KeepaliveTimeout => "keepalive-timeout",
        EventSubError::Revoked { .. } => "revoked",
        EventSubError::ReconnectRequested { .. } => "reconnect",
        EventSubError::Json(_)
        | EventSubError::ResponseTooLarge { .. }
        | EventSubError::Protocol(_)
        | EventSubError::Timestamp => "protocol",
        EventSubError::NoSubscriptions => "no-subscriptions",
    }
}

fn eventsub_reconnect_delay(failure_attempt: u32) -> Duration {
    let exponent = failure_attempt.saturating_sub(1).min(6);
    let seconds = EVENTSUB_RECONNECT_BASE_SECONDS
        .saturating_mul(1_u64 << exponent)
        .min(EVENTSUB_RECONNECT_MAX_SECONDS);
    Duration::from_secs(seconds)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
#[path = "../tests/unit/eventsub_tests.rs"]
mod tests;
