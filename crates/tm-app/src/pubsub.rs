use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tm_domain::Streamer;
use tm_net::NetworkPolicy;
use tm_observability::{event_from_gain_reason, Event as DiscordEvent};
use tm_pubsub::{build_topic_batches, PubSubClient, PubSubConnectionEvent};

use crate::drops::DropClaimCoordinator;
use crate::observability::AppObservability;
use crate::prediction_journal::PredictionPlacementJournal;
use crate::runtime_effects::{reconcile_prediction_journal, RuntimeEffectContext};
use crate::status::HealthTracker;
use crate::utilities::time_now;

enum SupervisedPubSubEvent {
    #[cfg(test)]
    Transport(PubSubConnectionEvent),
    TransportReceived {
        event: PubSubConnectionEvent,
        received_at: Instant,
    },
    ConnectionLost {
        acknowledged_by_class: HashMap<String, usize>,
        configured_classes: Vec<String>,
        failure_class: &'static str,
    },
}

struct QueuedRuntimeEffects {
    enqueued_at: Instant,
    effects: Vec<tm_runtime::RuntimeEffect>,
}

struct PubSubEventContext {
    runtime: tm_runtime::RuntimeHandle,
    observability: AppObservability,
    health: HealthTracker,
    journal: PredictionPlacementJournal,
    account_id: String,
    drop_events: Option<DropEventContext>,
}

#[derive(Clone)]
pub(crate) struct DropEventContext {
    pub(crate) twitch: Arc<tm_twitch::TwitchClient>,
    pub(crate) coordinator: DropClaimCoordinator,
    pub(crate) claim_drops: bool,
}

pub(crate) struct PubSubTaskContext {
    pub(crate) effects: RuntimeEffectContext,
    pub(crate) auth_token: String,
    pub(crate) user_id: String,
    pub(crate) username: String,
    pub(crate) tracked_streamers: Vec<Streamer>,
    pub(crate) drop_events: Option<DropEventContext>,
}

pub(crate) fn spawn_pubsub_loop(
    stop: tokio::sync::watch::Receiver<bool>,
    context: PubSubTaskContext,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (sender, receiver) = tokio::sync::mpsc::channel(128);
        let (effect_sender, effect_receiver) = tokio::sync::mpsc::channel(128);
        let (prediction_effect_sender, prediction_effect_receiver) =
            tokio::sync::mpsc::channel(128);
        let topic_batches = match build_topic_batches(&context.user_id, &context.tracked_streamers)
        {
            Ok(batches) => batches,
            Err(error) => {
                context
                    .effects
                    .health
                    .failure("pubsub", pubsub_error_class(&error));
                context
                    .effects
                    .health
                    .record_pubsub_setup(failed_pubsub_setup_report(&error));
                tracing::warn!(
                    task = "pubsub",
                    error_class = pubsub_error_class(&error),
                    "pubsub topic build failed"
                );
                return;
            }
        };
        context
            .effects
            .health
            .record_pubsub_setup(tm_pubsub::pubsub_setup_report(&topic_batches));
        let effect_task =
            spawn_pubsub_effect_task(stop.clone(), context.effects.clone(), effect_receiver);
        let prediction_effect_task = spawn_pubsub_prediction_effect_task(
            stop.clone(),
            context.effects.clone(),
            prediction_effect_receiver,
        );
        let event_context = PubSubEventContext {
            runtime: context.effects.runtime.clone(),
            observability: context.effects.observability.clone(),
            health: context.effects.health.clone(),
            journal: context.effects.prediction_journal.clone(),
            account_id: context.effects.persistent_user_id.clone(),
            drop_events: context.drop_events.clone(),
        };
        let event_task = spawn_pubsub_event_task(
            stop.clone(),
            event_context,
            receiver,
            effect_sender.clone(),
            prediction_effect_sender.clone(),
        );
        let mut children = crate::shutdown::AbortTasksOnDrop(vec![
            effect_task.abort_handle(),
            prediction_effect_task.abort_handle(),
            event_task.abort_handle(),
        ]);

        let mut connections = Vec::with_capacity(topic_batches.len());
        for (index, topics) in topic_batches.into_iter().enumerate() {
            connections.push(spawn_pubsub_connection_loop(PubSubConnectionParams {
                stop: stop.clone(),
                sender: sender.clone(),
                auth_token: context.auth_token.clone(),
                username: context.username.clone(),
                tracked_streamers: context.tracked_streamers.clone(),
                topics,
                connection_index: index + 1,
                network: context.effects.twitch.network().clone(),
            }));
        }
        children.0.extend(
            connections
                .iter()
                .map(tokio::task::JoinHandle::abort_handle),
        );

        for connection in connections {
            let _ = connection.await;
        }

        drop(sender);
        drop(effect_sender);
        drop(prediction_effect_sender);
        let _ = event_task.await;
        let _ = effect_task.await;
        let _ = prediction_effect_task.await;
    })
}

fn spawn_pubsub_effect_task(
    stop: tokio::sync::watch::Receiver<bool>,
    context: RuntimeEffectContext,
    mut receiver: tokio::sync::mpsc::Receiver<QueuedRuntimeEffects>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(queued) = receiver.recv().await {
            for effect in queued.effects {
                if *stop.borrow() || stop.has_changed().is_err() {
                    return;
                }
                context
                    .runtime
                    .metrics_handle()
                    .record_effect_queue_latency(queued.enqueued_at.elapsed());
                if let Err(error) =
                    crate::runtime_effects::execute_runtime_effect(&context, effect).await
                {
                    tracing::warn!(task = "pubsub", error_class = "runtime-effect", %error, "runtime effect execution failed");
                }
            }
        }
    })
}

fn spawn_pubsub_prediction_effect_task(
    stop: tokio::sync::watch::Receiver<bool>,
    context: RuntimeEffectContext,
    mut receiver: tokio::sync::mpsc::Receiver<QueuedRuntimeEffects>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(queued) = receiver.recv().await {
            for effect in queued.effects {
                if *stop.borrow() || stop.has_changed().is_err() {
                    return;
                }
                let tm_runtime::RuntimeEffect::EvaluatePrediction { event_id } = effect else {
                    continue;
                };
                if let Err(error) = context
                    .enqueue_prediction_evaluation_at(event_id, queued.enqueued_at)
                    .await
                {
                    tracing::warn!(task = "pubsub", error_class = "prediction-scheduler", %error, "prediction evaluation scheduling failed");
                    return;
                }
            }
        }
    })
}

fn spawn_pubsub_event_task(
    mut stop: tokio::sync::watch::Receiver<bool>,
    context: PubSubEventContext,
    mut receiver: tokio::sync::mpsc::Receiver<SupervisedPubSubEvent>,
    effect_sender: tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    prediction_effect_sender: tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                break;
            }
            tokio::select! {
                biased;
                changed = stop.changed() => {
                    if changed.is_err() || *stop.borrow() {
                        break;
                    }
                }
                message = receiver.recv() => {
                    let Some(message) = message else {
                        break;
                    };
                    if handle_pubsub_message_with_lanes(
                        &context,
                        &effect_sender,
                        &prediction_effect_sender,
                        message,
                        Some(&mut stop),
                    ).await {
                        break;
                    }
                }
            }
        }
    })
}

#[cfg(test)]
async fn handle_pubsub_message(
    runtime: &tm_runtime::RuntimeHandle,
    observability: &AppObservability,
    effect_sender: &tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    health: &HealthTracker,
    message: SupervisedPubSubEvent,
) -> bool {
    let context = PubSubEventContext {
        runtime: runtime.clone(),
        observability: observability.clone(),
        health: health.clone(),
        journal: PredictionPlacementJournal::memory(),
        account_id: String::from("test-account"),
        drop_events: None,
    };
    handle_pubsub_message_with_lanes(&context, effect_sender, effect_sender, message, None).await
}

async fn handle_pubsub_message_with_lanes(
    context: &PubSubEventContext,
    effect_sender: &tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    prediction_effect_sender: &tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    message: SupervisedPubSubEvent,
    mut stop: Option<&mut tokio::sync::watch::Receiver<bool>>,
) -> bool {
    let (message, received_at) = match message {
        #[cfg(test)]
        SupervisedPubSubEvent::Transport(message) => (message, Instant::now()),
        SupervisedPubSubEvent::TransportReceived { event, received_at } => (event, received_at),
        SupervisedPubSubEvent::ConnectionLost {
            acknowledged_by_class,
            configured_classes,
            failure_class,
        } => {
            context.health.failure("pubsub", failure_class);
            for topic_class in configured_classes {
                context.health.record_pubsub_disconnect(
                    &topic_class,
                    acknowledged_by_class
                        .get(&topic_class)
                        .copied()
                        .unwrap_or_default(),
                    failure_class,
                );
            }
            return false;
        }
    };
    match message {
        PubSubConnectionEvent::Heartbeat => {
            if context.health.pubsub_ready() {
                context.health.success("pubsub");
            }
        }
        PubSubConnectionEvent::ListenAcknowledged { topic_class } => {
            if context.health.record_pubsub_acknowledgement(&topic_class) {
                context.health.success("pubsub");
            }
        }
        PubSubConnectionEvent::Event(event) => {
            return handle_pubsub_event(
                context,
                effect_sender,
                prediction_effect_sender,
                &mut stop,
                event,
                received_at,
            )
            .await;
        }
        PubSubConnectionEvent::ResponseError { nonce, topic_class } => {
            context.health.failure("pubsub", "response");
            if let Some(topic_class) = topic_class.as_deref() {
                context
                    .health
                    .record_pubsub_failure(topic_class, "listen-rejected");
            }
            tracing::warn!(
                task = "pubsub",
                error_class = "response",
                nonce_present = nonce.is_some(),
                "PubSub response error"
            );
        }
    }
    false
}

/// Drop events act on the coordinator, not on runtime state.
fn handle_drop_event(context: &PubSubEventContext, event: &tm_domain::MinerEvent) -> bool {
    let drop_events = context.drop_events.as_ref();
    match event {
        tm_domain::MinerEvent::DropProgress {
            drop_id,
            current_minutes,
            required_minutes,
        } => {
            if let Some(drop_events) = drop_events {
                drop_events
                    .coordinator
                    .record_reported_progress(Instant::now());
                if let Some(percent) = drop_events.coordinator.progress_milestone(
                    drop_id,
                    *current_minutes,
                    *required_minutes,
                ) {
                    context.observability.spawn_event(
                        DiscordEvent::DropStatus,
                        format!(
                            "Drop progress: {percent}% ({current_minutes}/{required_minutes} minutes)"
                        ),
                    );
                }
            }
            true
        }
        tm_domain::MinerEvent::DropReadyToClaim { .. } => {
            if let Some(drop_events) = drop_events.filter(|drop_events| drop_events.claim_drops) {
                let drop_events = drop_events.clone();
                let observability = context.observability.clone();
                let health = context.health.clone();
                context.observability.track_task(tokio::spawn(async move {
                    if let Err(error) = crate::drops::claim_available_drops_with_health(
                        drop_events.twitch.as_ref(),
                        "event",
                        &observability,
                        Some(&health),
                        &drop_events.coordinator,
                    )
                    .await
                    {
                        tracing::warn!(task = "drop", error_class = "inventory-or-claim", %error, "drop event claim failed");
                    }
                }));
            }
            true
        }
        _ => false,
    }
}

async fn handle_pubsub_event(
    context: &PubSubEventContext,
    effect_sender: &tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    prediction_effect_sender: &tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    stop: &mut Option<&mut tokio::sync::watch::Receiver<bool>>,
    event: Box<tm_domain::MinerEvent>,
    received_at: Instant,
) -> bool {
    context
        .health
        .record_pubsub_message(pubsub_event_topic_class(&event));
    if handle_drop_event(context, &event) {
        return false;
    }
    let log_event = (*event).clone();
    match context
        .runtime
        .apply_event_with_outcome(*event, time_now())
        .await
    {
        Ok(application) => {
            context
                .runtime
                .metrics_handle()
                .record_transport_latency(received_at.elapsed());
            if context.health.pubsub_ready() {
                context.health.success("pubsub");
            }
            if application.changed {
                if let Err(error) =
                    log_pubsub_event(&context.runtime, &context.observability, &log_event).await
                {
                    tracing::warn!(task = "pubsub", error_class = "log-handling", %error, "pubsub log handling failed");
                }
            }
            if let Err(error) = reconcile_prediction_journal(
                &context.runtime,
                &context.journal,
                &context.account_id,
                &log_event,
            )
            .await
            {
                tracing::warn!(
                    task = "pubsub",
                    error_class = "prediction-journal",
                    %error,
                    "failed to reconcile prediction placement journal"
                );
            }
            let (prediction_effects, ordinary_effects) = split_runtime_effects(application.effects);
            if !prediction_effects.is_empty()
                && send_queued_effect(
                    stop,
                    prediction_effect_sender,
                    QueuedRuntimeEffects {
                        enqueued_at: Instant::now(),
                        effects: prediction_effects,
                    },
                )
                .await
            {
                tracing::warn!(
                    task = "pubsub",
                    error_class = "effect-queue-closed",
                    lane = "prediction",
                    "pubsub prediction effect queue closed unexpectedly"
                );
                return true;
            }
            if !ordinary_effects.is_empty()
                && send_queued_effect(
                    stop,
                    effect_sender,
                    QueuedRuntimeEffects {
                        enqueued_at: Instant::now(),
                        effects: ordinary_effects,
                    },
                )
                .await
            {
                tracing::warn!(
                    task = "pubsub",
                    error_class = "effect-queue-closed",
                    lane = "ordinary",
                    "pubsub runtime effect queue closed unexpectedly"
                );
                return true;
            }
        }
        Err(error) => {
            context.health.failure("pubsub", "event-application");
            tracing::warn!(task = "pubsub", error_class = "event-application", %error, "pubsub event application failed");
        }
    }
    false
}

async fn send_queued_effect(
    stop: &mut Option<&mut tokio::sync::watch::Receiver<bool>>,
    sender: &tokio::sync::mpsc::Sender<QueuedRuntimeEffects>,
    queued: QueuedRuntimeEffects,
) -> bool {
    let Some(stop) = stop.as_deref_mut() else {
        return sender.send(queued).await.is_err();
    };
    tokio::select! {
        changed = stop.changed() => changed.is_err() || *stop.borrow(),
        result = sender.send(queued) => result.is_err(),
    }
}

fn split_runtime_effects(
    effects: Vec<tm_runtime::RuntimeEffect>,
) -> (
    Vec<tm_runtime::RuntimeEffect>,
    Vec<tm_runtime::RuntimeEffect>,
) {
    let mut prediction_effects = Vec::new();
    let mut ordinary_effects = Vec::new();
    for effect in effects {
        if matches!(
            &effect,
            tm_runtime::RuntimeEffect::EvaluatePrediction { .. }
        ) {
            prediction_effects.push(effect);
        } else {
            ordinary_effects.push(effect);
        }
    }
    (prediction_effects, ordinary_effects)
}

fn pubsub_event_topic_class(event: &tm_domain::MinerEvent) -> &'static str {
    match event {
        tm_domain::MinerEvent::PointsEarned { .. }
        | tm_domain::MinerEvent::ClaimAvailable { .. } => "points-user",
        tm_domain::MinerEvent::Playback { .. } => "presence",
        tm_domain::MinerEvent::Raid { .. } => "raid",
        tm_domain::MinerEvent::Moment { .. } => "moments",
        tm_domain::MinerEvent::PredictionChannel { .. } => "prediction-channel",
        tm_domain::MinerEvent::PredictionUser { .. } => "prediction-user",
        tm_domain::MinerEvent::CommunityGoal { .. } => "community-goals",
        tm_domain::MinerEvent::DropProgress { .. }
        | tm_domain::MinerEvent::DropReadyToClaim { .. } => "drops",
    }
}

fn failed_pubsub_setup_report(error: &tm_pubsub::PubSubError) -> tm_pubsub::PubSubSetupReport {
    tm_pubsub::PubSubSetupReport {
        connection_count: 0,
        total_topics: 0,
        capabilities: vec![tm_pubsub::PubSubCapabilityStatus {
            topic_class: String::from("transport-setup"),
            configured_topics: 1,
            acknowledged_topics: 0,
            last_message_unix: None,
            reconnects: 0,
            failure_class: Some(pubsub_error_class(error).to_string()),
        }],
    }
}

const TRANSPORT_FAILOVER_AFTER_FAILURES: u32 = 3;

struct PubSubConnectionParams {
    stop: tokio::sync::watch::Receiver<bool>,
    sender: tokio::sync::mpsc::Sender<SupervisedPubSubEvent>,
    auth_token: String,
    username: String,
    tracked_streamers: Vec<Streamer>,
    topics: Vec<String>,
    connection_index: usize,
    network: NetworkPolicy,
}

#[allow(clippy::too_many_lines)]
fn spawn_pubsub_connection_loop(params: PubSubConnectionParams) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let PubSubConnectionParams {
            stop,
            sender,
            auth_token,
            username,
            tracked_streamers,
            topics,
            connection_index,
            network,
        } = params;
        let mut stop = stop;
        let mut failure_attempt = 0_u32;
        let mut use_hermes = false;
        loop {
            if *stop.borrow() {
                break;
            }

            let client = PubSubClient::with_network(network.clone());
            let connected_at = std::time::Instant::now();
            let (connection_sender, connection_receiver) = tokio::sync::mpsc::channel(128);
            let forwarder = spawn_pubsub_forwarder(connection_receiver, sender.clone());
            let connect = tokio::spawn({
                let auth_token = auth_token.clone();
                let username = username.clone();
                let tracked_streamers = tracked_streamers.clone();
                let topics = topics.clone();
                let network = network.clone();
                async move {
                    if use_hermes {
                        tm_pubsub::connect_hermes_topics_and_listen(
                            &network,
                            &format!(
                                "{}?clientId={}",
                                tm_pubsub::HERMES_WEBSOCKET_URL,
                                tm_twitch::CLIENT_ID
                            ),
                            &topics,
                            &auth_token,
                            &tracked_streamers,
                            connection_sender,
                        )
                        .await
                    } else {
                        client
                            .connect_topics_and_listen(
                                &topics,
                                &auth_token,
                                Some(&username),
                                &tracked_streamers,
                                connection_sender,
                            )
                            .await
                    }
                }
            });
            let _children = crate::shutdown::AbortTasksOnDrop(vec![
                connect.abort_handle(),
                forwarder.abort_handle(),
            ]);
            tokio::pin!(connect);

            let should_stop = tokio::select! {
                changed = stop.changed() => {
                    connect.as_mut().abort();
                    let _ = connect.await;
                    let _ = forwarder.await;
                    changed.is_err() || *stop.borrow()
                }
                result = &mut connect => {
                    let acknowledged_by_class = forwarder.await.unwrap_or_default();
                    if connected_at.elapsed() >= Duration::from_secs(5 * 60) {
                        failure_attempt = 0;
                    } else {
                        failure_attempt = failure_attempt.saturating_add(1);
                        // Alternate once one transport keeps failing; the one that
                        // holds a connection then stays in use.
                        if failure_attempt >= TRANSPORT_FAILOVER_AFTER_FAILURES {
                            use_hermes = !use_hermes;
                            tracing::warn!(
                                task = "pubsub",
                                error_class = "transport-failover",
                                use_hermes,
                                "switching event transport after repeated connection failures"
                            );
                        }
                    }
                    let outcome = classify_pubsub_connection_result(
                        &result,
                        connection_index,
                        &topics,
                        failure_attempt,
                    );
                    if let Some(failure_class) = pubsub_connection_failure_class(&result) {
                        if sender
                            .send(SupervisedPubSubEvent::ConnectionLost {
                                acknowledged_by_class,
                                configured_classes: configured_pubsub_classes(&topics),
                                failure_class,
                            })
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    if matches!(&outcome, PubSubConnectionOutcome::Exit) {
                        return;
                    }
                    if let PubSubConnectionOutcome::Reconnect(Some(delay)) = outcome {
                        tokio::select! {
                            changed = stop.changed() => changed.is_err() || *stop.borrow(),
                            () = tokio::time::sleep(delay) => false,
                        }
                    } else {
                        false
                    }
                }
            };

            if should_stop {
                break;
            }
        }
    })
}

fn spawn_pubsub_forwarder(
    mut receiver: tokio::sync::mpsc::Receiver<PubSubConnectionEvent>,
    sender: tokio::sync::mpsc::Sender<SupervisedPubSubEvent>,
) -> tokio::task::JoinHandle<HashMap<String, usize>> {
    tokio::spawn(async move {
        let mut acknowledged_by_class = HashMap::<String, usize>::new();
        while let Some(message) = receiver.recv().await {
            let received_at = Instant::now();
            if let PubSubConnectionEvent::ListenAcknowledged { topic_class } = &message {
                *acknowledged_by_class
                    .entry(topic_class.clone())
                    .or_default() += 1;
            }
            if sender
                .send(SupervisedPubSubEvent::TransportReceived {
                    event: message,
                    received_at,
                })
                .await
                .is_err()
            {
                break;
            }
        }
        acknowledged_by_class
    })
}

fn configured_pubsub_classes(topics: &[String]) -> Vec<String> {
    let mut classes = topics
        .iter()
        .map(|topic| tm_pubsub::pubsub_topic_class(topic).to_string())
        .collect::<Vec<_>>();
    classes.sort_unstable();
    classes.dedup();
    classes
}

enum PubSubConnectionOutcome {
    Exit,
    Reconnect(Option<Duration>),
}

fn classify_pubsub_connection_result(
    result: &std::result::Result<
        std::result::Result<(), tm_pubsub::PubSubError>,
        tokio::task::JoinError,
    >,
    connection_index: usize,
    topics: &[String],
    failure_attempt: u32,
) -> PubSubConnectionOutcome {
    let error_class = pubsub_connection_failure_class(result);
    if matches!(result, Err(error) if error.is_cancelled()) {
        return PubSubConnectionOutcome::Exit;
    }
    let topic_count = topics.len();
    match result {
        Ok(Ok(())) => tracing::warn!(
            task = "pubsub",
            error_class = "connection-closed",
            connection_index,
            topic_count,
            failure_attempt,
            "PubSub connection closed; reconnecting"
        ),
        Ok(Err(tm_pubsub::PubSubError::ReconnectRequested)) => {}
        Ok(Err(error)) => tracing::error!(
            task = "pubsub",
            error_class = pubsub_error_class(error),
            reason = error.websocket_reason(),
            connection_index,
            topic_count,
            failure_attempt,
            "PubSub connection error"
        ),
        Err(_) => tracing::error!(
            task = "pubsub",
            error_class = "connection-task",
            connection_index,
            topic_count,
            failure_attempt,
            "PubSub connection task failed"
        ),
    }
    debug_assert!(error_class.is_some());
    PubSubConnectionOutcome::Reconnect(pubsub_reconnect_delay(
        result,
        connection_index,
        topic_count,
        failure_attempt,
    ))
}

fn pubsub_connection_failure_class(
    result: &std::result::Result<
        std::result::Result<(), tm_pubsub::PubSubError>,
        tokio::task::JoinError,
    >,
) -> Option<&'static str> {
    match result {
        Ok(Ok(())) => Some("connection-closed"),
        Ok(Err(tm_pubsub::PubSubError::ReconnectRequested)) => Some("reconnect-requested"),
        Ok(Err(error)) => Some(pubsub_error_class(error)),
        Err(error) if error.is_cancelled() => None,
        Err(_) => Some("connection-task"),
    }
}

fn pubsub_error_class(error: &tm_pubsub::PubSubError) -> &'static str {
    match error {
        tm_pubsub::PubSubError::MissingUserId => "configuration",
        tm_pubsub::PubSubError::InvalidPayload(_)
        | tm_pubsub::PubSubError::InvalidText(_)
        | tm_pubsub::PubSubError::Protocol(_) => "protocol",
        tm_pubsub::PubSubError::WebSocket(_) => "connection-error",
        tm_pubsub::PubSubError::EventChannelClosed => "event-channel-closed",
        tm_pubsub::PubSubError::ReconnectRequested => "reconnect",
        tm_pubsub::PubSubError::BadAuth { .. } => "bad-auth",
        tm_pubsub::PubSubError::PongTimeout => "pong-timeout",
        tm_pubsub::PubSubError::ConnectTimeout => "connect-timeout",
    }
}

pub(crate) fn pubsub_reconnect_delay(
    result: &std::result::Result<
        std::result::Result<(), tm_pubsub::PubSubError>,
        tokio::task::JoinError,
    >,
    connection_index: usize,
    topic_count: usize,
    failure_attempt: u32,
) -> Option<Duration> {
    match result {
        Ok(Err(tm_pubsub::PubSubError::ReconnectRequested)) => {
            let delay =
                exponential_backoff_with_jitter(5, failure_attempt, connection_index, topic_count);
            let seconds = delay.as_secs();
            tracing::warn!(
                "PubSub[{connection_index}] reconnect requested; waiting {seconds} seconds ({topic_count} topic(s))"
            );
            Some(delay)
        }
        Ok(Ok(())) => Some(exponential_backoff_with_jitter(
            5,
            failure_attempt,
            connection_index,
            topic_count,
        )),
        Err(error) if error.is_cancelled() => None,
        Ok(Err(_)) | Err(_) => Some(exponential_backoff_with_jitter(
            10,
            failure_attempt,
            connection_index,
            topic_count,
        )),
    }
}

fn exponential_backoff_with_jitter(
    base_seconds: u64,
    failure_attempt: u32,
    connection_index: usize,
    topic_count: usize,
) -> Duration {
    let exponent = failure_attempt.saturating_sub(1).min(5);
    let backoff = base_seconds.saturating_mul(1_u64 << exponent).min(5 * 60);
    let jitter = (u64::from(failure_attempt)
        + u64::try_from(connection_index).unwrap_or_default() * 3
        + u64::try_from(topic_count).unwrap_or_default() * 5)
        % 7;
    Duration::from_secs((backoff + jitter).min(5 * 60))
}

pub(crate) async fn log_pubsub_event(
    runtime: &tm_runtime::RuntimeHandle,
    observability: &AppObservability,
    event: &tm_domain::MinerEvent,
) -> Result<()> {
    match event {
        tm_domain::MinerEvent::PointsEarned {
            channel_id,
            earned,
            reason,
            balance,
            ..
        } => {
            let snapshot = runtime.state_snapshot().await?;
            let Some(streamer) = snapshot
                .streamers
                .iter()
                .find(|streamer| streamer.channel_id == *channel_id)
            else {
                return Ok(());
            };
            // Callers reach this only for events the runtime accepted, so this
            // is the one place every accepted reward passes through.
            if *earned > 0 {
                observability.record_reward(streamer, *earned, reason, *balance);
            }
            let message = observability.points_earned_message(streamer, *earned, reason);
            tracing::info!(operation = "on_message", "{message}");
            if let Some(event) = event_from_gain_reason(reason) {
                observability.spawn_event(event, message);
            }
        }
        tm_domain::MinerEvent::Playback { channel_id, kind } => {
            let snapshot = runtime.state_snapshot().await?;
            let Some(streamer) = snapshot
                .streamers
                .iter()
                .find(|streamer| streamer.channel_id == *channel_id)
            else {
                return Ok(());
            };
            match kind {
                tm_pubsub::PlaybackType::StreamUp => {
                    let message = observability.online_message(streamer);
                    tracing::info!(operation = "set_online", "{message}");
                    observability.spawn_event(DiscordEvent::StreamerOnline, message);
                }
                tm_pubsub::PlaybackType::StreamDown => {
                    let message = observability.offline_message(streamer);
                    tracing::info!(operation = "set_offline", "{message}");
                    observability.spawn_event(DiscordEvent::StreamerOffline, message);
                }
                tm_pubsub::PlaybackType::Viewcount => {}
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
#[path = "../tests/unit/pubsub_tests.rs"]
mod tests;
