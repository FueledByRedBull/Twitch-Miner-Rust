use std::collections::HashMap;
use std::time::Instant as StdInstant;

use anyhow::{anyhow, Context, Result};
use reqwest::StatusCode;
use serde_json::json;
use tm_domain::{Stream, Streamer};
use tm_observability::Event as DiscordEvent;
use tm_twitch::TwitchClient;

use super::MAX_WATCH_METADATA_AGE_SECONDS;
use crate::observability::AppObservability;
use crate::utilities::time_now;
use crate::watching::{CachedSpadeUrl, SpadeCacheEntry};
use crate::SPADE_URL_TTL;

const RENAME_RECOVERY_SUSPENSION_SECONDS: u64 = 5 * 60;

pub(crate) async fn send_minute_watched_for_streamer(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &TwitchClient,
    spade_urls: &tokio::sync::Mutex<HashMap<String, SpadeCacheEntry>>,
    streamer: &Streamer,
    user_id: &str,
    observability: &AppObservability,
) -> Result<()> {
    if !streamer.can_earn_channel_points() && !streamer.can_watch_drop_campaign() {
        return Ok(());
    }
    let now = time_now();
    let streamer = match watch_metadata_defect(streamer, now) {
        None => streamer.clone(),
        Some(defect) => {
            recover_watch_metadata(runtime, twitch, streamer, observability, now, defect).await?
        }
    };
    if !streamer.can_earn_channel_points() && !streamer.can_watch_drop_campaign() {
        return Ok(());
    }
    let records_point_progress = streamer.can_earn_channel_points();
    let mut stream = streamer.stream.clone().unwrap_or_default();
    stream.payload = vec![build_minute_watched_event(&streamer, &stream, user_id)];

    twitch
        .prime_live_playback(
            &streamer.username,
            &stream.broadcast_id,
            streamer.can_watch_drop_campaign(),
        )
        .await
        .with_context(|| format!("prime live playback for {}", streamer.username))?;

    let status = send_minute_watched_with_spade_cache(
        spade_urls,
        &streamer.username,
        |login| async move {
            twitch
                .fetch_spade_url(&login)
                .await
                .with_context(|| format!("resolve spade url for {login}"))
        },
        |spade_url| {
            let stream = stream.clone();
            async move {
                twitch
                    .send_minute_watched(&spade_url, &stream)
                    .await
                    .map_err(anyhow::Error::from)
            }
        },
    )
    .await?;
    if status == StatusCode::NO_CONTENT {
        if records_point_progress {
            runtime
                .mark_minute_watched(
                    streamer.channel_id.clone(),
                    stream.broadcast_id.clone(),
                    now,
                )
                .await?;
        }
        return Ok(());
    }

    Err(anyhow!(
        "minute watched returned unexpected status {status} for {}",
        streamer.username
    ))
}

/// Reports why the cached snapshot cannot back a minute-watched send, if it
/// cannot. The batched refresh normally keeps this `None`; a bounded age check
/// stops a stalled refresh from posting watch events against metadata that no
/// longer describes the broadcast.
pub(crate) fn watch_metadata_defect(
    streamer: &Streamer,
    now: tm_runtime::RuntimeTime,
) -> Option<&'static str> {
    let Some(stream) = streamer.stream.as_ref() else {
        return Some("missing stream metadata");
    };
    if stream.broadcast_id.trim().is_empty() {
        return Some("missing broadcast id");
    }
    if stream.last_update.is_some_and(|last_update| {
        let age = (now - last_update).whole_seconds();
        (0..=MAX_WATCH_METADATA_AGE_SECONDS).contains(&age)
    }) {
        None
    } else {
        Some("stale stream metadata")
    }
}

/// One bounded inline refresh for the rare pass whose batched refresh did not
/// land. Without it a single failed refresh would fail every watch tick for the
/// channel until the next batch succeeded.
async fn recover_watch_metadata(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &TwitchClient,
    streamer: &Streamer,
    observability: &AppObservability,
    now: tm_runtime::RuntimeTime,
    defect: &'static str,
) -> Result<Streamer> {
    tracing::debug!(
        streamer = %streamer.username,
        defect,
        "refreshing stream metadata inline before minute watched"
    );
    let Some(expected_generation) = runtime
        .begin_stream_update(streamer.channel_id.clone())
        .await?
    else {
        return Ok(streamer.clone());
    };
    let info = twitch
        .fetch_stream_info(&streamer.username)
        .await
        .with_context(|| format!("{defect} for {}", streamer.username))?;
    let recovered = apply_live_stream_update(
        runtime,
        streamer,
        &info,
        observability,
        now,
        expected_generation,
    )
    .await?;
    if let Some(defect) = watch_metadata_defect(&recovered, now) {
        return Err(anyhow!("{defect} for {} after refresh", streamer.username));
    }
    Ok(recovered)
}

pub(crate) async fn handle_minute_watched_info_error(
    runtime: &tm_runtime::RuntimeHandle,
    twitch: &TwitchClient,
    streamer: &Streamer,
    observability: &AppObservability,
    now: tm_runtime::RuntimeTime,
    error: tm_twitch::TwitchClientError,
) -> Result<Option<Streamer>> {
    let Some(generation) = runtime
        .begin_stream_update(streamer.channel_id.clone())
        .await?
    else {
        return Ok(None);
    };
    let is_live = twitch
        .is_stream_live(&streamer.channel_id)
        .await
        .with_context(|| format!("confirm live status after stream metadata error: {error}"))?;
    if is_live {
        if matches!(
            &error,
            tm_twitch::TwitchClientError::MissingField("data.user" | "data.user.stream")
        ) {
            if let Ok(login) = twitch.fetch_channel_login_by_id(&streamer.channel_id).await {
                if login != streamer.username {
                    runtime
                        .update_streamer_login(streamer.channel_id.clone(), login.clone())
                        .await?;
                    let streamer_name = observability.streamer_name(streamer);
                    tracing::warn!(
                        operation = "update_streamer_login",
                        "streamer login changed for {streamer_name}; runtime identity refreshed, update config before restart"
                    );
                    let mut recovered = streamer.clone();
                    recovered.username = login;
                    recovered.watch_suspended_until = None;
                    return Ok(Some(recovered));
                }
            }
            runtime
                .suspend_watching(
                    streamer.channel_id.clone(),
                    now + std::time::Duration::from_secs(RENAME_RECOVERY_SUSPENSION_SECONDS),
                )
                .await?;
            let streamer_name = observability.streamer_name(streamer);
            tracing::warn!(
                operation = "suspend_watching",
                suspension_seconds = RENAME_RECOVERY_SUSPENSION_SECONDS,
                "live channel identity for {streamer_name} could not be refreshed; releasing watch slot temporarily"
            );
        }
        return Err(error.into());
    }
    let changed = runtime
        .set_presence_if_current(&streamer.channel_id, false, generation, now)
        .await?;
    if changed && streamer.is_online {
        let message = observability.offline_message(streamer);
        tracing::info!(operation = "set_offline", "{message}");
        observability
            .send_event(DiscordEvent::StreamerOffline, &message)
            .await;
    }
    Ok(None)
}

pub(crate) async fn apply_live_stream_update(
    runtime: &tm_runtime::RuntimeHandle,
    streamer: &Streamer,
    info: &tm_twitch::StreamInfo,
    observability: &AppObservability,
    now: tm_runtime::RuntimeTime,
    expected_generation: u64,
) -> Result<Streamer> {
    let Some(updated_streamer) = runtime
        .apply_stream_update(
            tm_runtime::StreamUpdate {
                channel_id: streamer.channel_id.clone(),
                id: info.id.clone(),
                title: info.title.clone(),
                game_name: info.game_name.clone(),
                game_id: info.game_id.clone(),
                viewers_count: info.viewers_count,
                tags: info.tags.clone(),
                expected_generation,
            },
            now,
        )
        .await?
    else {
        return runtime
            .state_snapshot()
            .await?
            .streamers
            .into_iter()
            .find(|current| current.channel_id == streamer.channel_id)
            .ok_or_else(|| {
                anyhow!(
                    "streamer {} disappeared during metadata refresh",
                    streamer.channel_id
                )
            });
    };
    if !streamer.is_online {
        let message = observability.online_message(&updated_streamer);
        tracing::info!(operation = "set_online", "{message}");
        observability
            .send_event(DiscordEvent::StreamerOnline, &message)
            .await;
    }
    Ok(updated_streamer)
}

pub(crate) fn log_stream_presence_changes(
    observability: &AppObservability,
    streamer: &Streamer,
    previous_game: Option<&str>,
    current_game: &str,
) {
    if let Some(message) =
        observability.game_change_message(streamer, previous_game.unwrap_or_default(), current_game)
    {
        tracing::info!(operation = "update_stream", "{message}");
    }
}

pub(crate) async fn resolve_spade_url<FetchSpade, FetchFuture, Error>(
    spade_urls: &tokio::sync::Mutex<HashMap<String, SpadeCacheEntry>>,
    streamer_username: &str,
    force_refresh: bool,
    fetch_spade: FetchSpade,
) -> std::result::Result<String, Error>
where
    FetchSpade: Fn(String) -> FetchFuture,
    FetchFuture: std::future::Future<Output = std::result::Result<String, Error>>,
{
    if !force_refresh {
        let cache = spade_urls.lock().await;
        if let Some(SpadeCacheEntry::Ready(entry)) = cache.get(streamer_username) {
            if entry.fetched_at.elapsed() < SPADE_URL_TTL {
                return Ok(entry.url.clone());
            }
        }
    }

    // Keep only completed values in the cache. There is one production caller,
    // so duplicate concurrent refreshes are cheaper and safer than storing an
    // owner that can be cancelled while its network request is pending.
    let resolved = fetch_spade(streamer_username.to_string()).await;
    if let Ok(url) = &resolved {
        spade_urls.lock().await.insert(
            streamer_username.to_string(),
            SpadeCacheEntry::Ready(CachedSpadeUrl {
                url: url.clone(),
                fetched_at: StdInstant::now(),
            }),
        );
    }
    resolved
}

pub(crate) async fn send_minute_watched_with_spade_cache<
    FetchSpade,
    FetchFuture,
    SendMinute,
    SendFuture,
    Error,
>(
    spade_urls: &tokio::sync::Mutex<HashMap<String, SpadeCacheEntry>>,
    streamer_username: &str,
    fetch_spade: FetchSpade,
    send_minute_watched: SendMinute,
) -> std::result::Result<StatusCode, Error>
where
    FetchSpade: Fn(String) -> FetchFuture,
    FetchFuture: std::future::Future<Output = std::result::Result<String, Error>>,
    SendMinute: Fn(String) -> SendFuture,
    SendFuture: std::future::Future<Output = std::result::Result<StatusCode, Error>>,
{
    let spade_url = resolve_spade_url(spade_urls, streamer_username, false, &fetch_spade).await?;
    if let Ok(StatusCode::NO_CONTENT) = send_minute_watched(spade_url.clone()).await {
        Ok(StatusCode::NO_CONTENT)
    } else {
        let refreshed =
            resolve_spade_url(spade_urls, streamer_username, true, &fetch_spade).await?;
        send_minute_watched(refreshed).await
    }
}

pub(crate) fn build_minute_watched_event(
    streamer: &Streamer,
    stream: &Stream,
    user_id: &str,
) -> serde_json::Value {
    let mut properties = serde_json::Map::from_iter([
        (String::from("channel_id"), json!(streamer.channel_id)),
        (String::from("broadcast_id"), json!(stream.broadcast_id)),
        (String::from("user_id"), json!(user_id)),
        (String::from("player"), json!("site")),
        (String::from("location"), json!("channel")),
        (String::from("live"), json!(true)),
        (String::from("channel"), json!(streamer.username)),
    ]);
    let game_name = stream.game_name();
    if streamer.settings.farm_drops && !game_name.trim().is_empty() {
        properties.insert(String::from("game"), json!(game_name));
        if let Some(game_id) = stream
            .game_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        {
            properties.insert(String::from("game_id"), json!(game_id));
        }
    }
    serde_json::Value::Object(serde_json::Map::from_iter([
        (String::from("event"), json!("minute-watched")),
        (
            String::from("properties"),
            serde_json::Value::Object(properties),
        ),
    ]))
}
