use std::collections::{HashMap, HashSet};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::observability::AppObservabilitySettings;
use anyhow::anyhow;
use tm_config::ConfigFile;
use tm_domain::{Game, OffsetDateTime, Stream, Streamer};
use tm_observability::DiscordClient;
use tm_twitch::{TwitchClient, TwitchEndpoints};

fn timestamp(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(seconds).expect("valid fixture timestamp")
}

#[test]
fn only_configured_channels_are_promoted_for_a_streak() {
    let open_streak = |login: &str, discovered| Streamer {
        username: login.to_string(),
        discovered,
        settings: tm_domain::StreamerSettings {
            watch_streak: true,
            ..tm_domain::StreamerSettings::default()
        },
        stream: Some(Stream {
            broadcast_id: format!("{login}-broadcast"),
            watch_streak_missing: true,
            ..Stream::default()
        }),
        ..Streamer::default()
    };
    let streamers = [open_streak("configured", false), open_streak("found", true)];
    let eligible = [String::from("found"), String::from("configured")];

    let candidates = promotable_streaks(&streamers, &eligible, timestamp(0));

    assert_eq!(
        candidates
            .iter()
            .map(|candidate| candidate.login.as_str())
            .collect::<Vec<_>>(),
        ["configured"]
    );
}

#[tokio::test]
async fn watch_cadence_includes_request_time_without_catch_up() {
    use std::io::{BufRead, BufReader, Read, Write};

    let interval = Duration::from_millis(500);
    let delays = [200, 200, 200, 700, 0];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        for delay in delays.into_iter().chain([0]) {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut content_length = 0;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse::<usize>().unwrap();
                    }
                }
            }
            assert!(content_length <= 4096);
            reader.read_exact(&mut vec![0_u8; content_length]).unwrap();
            thread::sleep(Duration::from_millis(delay));
            let body = r#"{"data":{"streamPlaybackAccessToken":null}}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    let mut state = tm_runtime::RuntimeState::from_targets(
        &ConfigFile::default(),
        &[String::from("alice")],
        time_now(),
    );
    state.streamers[0] = measured_streamer(true, "broadcast-1", None, None);
    state.streamers[0].stream.as_mut().unwrap().last_update = Some(time_now());
    let context = MinuteWatcherContext {
        runtime: tm_runtime::spawn_runtime_state(state),
        twitch: Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            "synthetic-token",
            "test-agent",
            TwitchEndpoints {
                twitch_url: base.clone(),
                gql_url: format!("{base}/gql"),
                playback_url: format!("{base}/hls/"),
            },
        )),
        user_id: String::from("synthetic-viewer"),
        observability: AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).unwrap(),
            AppObservabilitySettings::default(),
        ),
        health: HealthTracker::default(),
        claim_coordinator: crate::drops::DropClaimCoordinator::default(),
        reward_targets: None,
        spade_urls: tokio::sync::Mutex::new(HashMap::new()),
    };
    let (sender, mut stop) = tokio::sync::watch::channel(false);
    let mut elapsed = Vec::new();
    for _ in delays {
        let started = Instant::now();
        let (action, outcome) =
            watch_streamer_login(&mut stop, &context, "alice", 0, interval).await;
        assert!(action == WatchAction::Continue);
        assert!(outcome == Some(WatchAttemptOutcome::RequestFailure));
        elapsed.push(started.elapsed());
    }
    let cancel = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        sender.send(true).unwrap();
    });
    let cancellation_started = Instant::now();
    let (action, _) = watch_streamer_login(&mut stop, &context, "alice", 0, interval).await;
    cancel.await.unwrap();
    server.join().unwrap();
    assert!(action == WatchAction::Stop);
    assert!(cancellation_started.elapsed() < interval);
    println!(
        "watch cadence elapsed milliseconds: {:?}",
        elapsed.iter().map(Duration::as_millis).collect::<Vec<_>>()
    );
    // Aggregate three attempts to tolerate scheduler noise while rejecting
    // the old extra 200 ms wait on every request.
    assert!(elapsed[..3].iter().sum::<Duration>() < Duration::from_millis(1_800));
    assert!(elapsed.iter().all(|duration| *duration >= interval));
    assert!(elapsed[3] >= Duration::from_millis(700));
    assert!(elapsed[3] < Duration::from_millis(1_000));
}

fn pending_inventory_server(
    released: Arc<AtomicBool>,
    request_seen: Arc<AtomicBool>,
) -> (TwitchEndpoints, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind pending inventory server");
    listener
        .set_nonblocking(true)
        .expect("set pending inventory server nonblocking");
    let address = listener
        .local_addr()
        .expect("pending inventory server address");
    let handle = thread::spawn(move || {
        let started = Instant::now();
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    request_seen.store(true, Ordering::Release);
                    while !released.load(Ordering::Acquire) {
                        thread::sleep(Duration::from_millis(5));
                    }
                    drop(stream);
                    return;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if released.load(Ordering::Acquire)
                        || started.elapsed() >= Duration::from_secs(5)
                    {
                        return;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => return,
            }
        }
    });
    let base = format!("http://{address}");
    (
        TwitchEndpoints {
            twitch_url: base.clone(),
            gql_url: format!("{base}/gql"),
            playback_url: format!("{base}/hls/"),
        },
        handle,
    )
}

struct DropProbe(Arc<AtomicBool>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn measured_streamer(
    online: bool,
    broadcast_id: &str,
    points_at: Option<OffsetDateTime>,
    context_at: Option<OffsetDateTime>,
) -> Streamer {
    Streamer {
        username: String::from("alice"),
        channel_id: String::from("channel-alice"),
        is_online: online,
        channel_points_enabled: Some(true),
        stream: Some(Stream {
            broadcast_id: broadcast_id.to_string(),
            stream_up_at: Some(timestamp(100)),
            last_update: Some(timestamp(100)),
            ..Stream::default()
        }),
        last_server_confirmed_points_at: points_at,
        last_context_observed_at: context_at,
        ..Streamer::default()
    }
}

fn observe(
    watchdog: &mut WatchdogState,
    streamer: &Streamer,
    selected: &HashSet<String>,
    monotonic_now: Instant,
) -> Vec<(String, String)> {
    watchdog.select_visits(std::slice::from_ref(streamer), selected, timestamp(100));
    watchdog.stalled_logins(
        std::slice::from_ref(streamer),
        selected,
        &HashMap::new(),
        timestamp(200),
        true,
        monotonic_now,
    )
}

#[test]
fn reselection_requires_current_visit_credit_and_still_alerts_without_rotating() {
    use crate::status::WatchProgress;
    let selected = HashSet::from([String::from("channel-alice")]);
    let mut watchdog = WatchdogState::default();
    let mut streamer = measured_streamer(
        true,
        "broadcast-1",
        Some(timestamp(120)),
        Some(timestamp(130)),
    );
    let start = Instant::now();
    watchdog.select_visits(std::slice::from_ref(&streamer), &selected, timestamp(100));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", start).0,
        WatchProgress::Earning
    );
    watchdog.select_visits(
        std::slice::from_ref(&streamer),
        &HashSet::new(),
        timestamp(150),
    );
    watchdog.select_visits(std::slice::from_ref(&streamer), &selected, timestamp(180));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", start),
        (WatchProgress::AwaitingFirstCredit, Some(0))
    );
    let overdue = start + Duration::from_secs(WATCHDOG_STALL_SECONDS);
    assert!(observe(&mut watchdog, &streamer, &selected, overdue).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", overdue).0,
        WatchProgress::FirstCreditOverdue
    );
    assert!(watchdog
        .first_credit_alert(&["alice".into()], overdue)
        .is_some());
    streamer.last_server_confirmed_points_at = Some(timestamp(190));
    assert!(observe(&mut watchdog, &streamer, &selected, overdue).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", overdue),
        (WatchProgress::Earning, Some(0))
    );
}

#[test]
fn measurement_interruptions_preserve_visit_and_broadcast_changes_replace_it() {
    use crate::status::WatchProgress;
    let selected = HashSet::from([String::from("channel-alice")]);
    let mut watchdog = WatchdogState::default();
    let mut streamer = measured_streamer(
        true,
        "broadcast-1",
        Some(timestamp(190)),
        Some(timestamp(195)),
    );
    let start = Instant::now();
    watchdog.select_visits(std::slice::from_ref(&streamer), &selected, timestamp(180));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    for unavailable in [true, false] {
        if !unavailable {
            streamer.stream.as_mut().unwrap().last_update = None;
        }
        assert!(watchdog
            .stalled_logins(
                std::slice::from_ref(&streamer),
                &selected,
                &HashMap::new(),
                timestamp(200),
                !unavailable,
                start
            )
            .is_empty());
        assert_eq!(
            watchdog.progress("channel-alice", "broadcast-1", start).0,
            WatchProgress::MeasurementUnavailable
        );
        streamer.stream.as_mut().unwrap().last_update = Some(timestamp(195));
        watchdog.select_visits(std::slice::from_ref(&streamer), &selected, timestamp(200));
        assert_eq!(watchdog.selected_visits["channel-alice"].1, timestamp(180));
        assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
        assert_eq!(
            watchdog.progress("channel-alice", "broadcast-1", start).0,
            WatchProgress::Earning
        );
    }
    streamer.stream.as_mut().unwrap().broadcast_id = "broadcast-2".into();
    watchdog.select_visits(std::slice::from_ref(&streamer), &selected, timestamp(200));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-2", start).0,
        WatchProgress::AwaitingFirstCredit
    );
    streamer.last_server_confirmed_points_at = Some(timestamp(201));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-2", start).0,
        WatchProgress::AwaitingFirstCredit
    );
    streamer.last_server_confirmed_points_at = Some(timestamp(200));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-2", start).0,
        WatchProgress::Earning
    );
}

#[test]
fn first_credit_visibility_never_triggers_rotation_and_resets_with_measurement() {
    use crate::status::WatchProgress;
    let selected = HashSet::from([String::from("channel-alice")]);
    let mut watchdog = WatchdogState::default();
    let mut streamer = measured_streamer(true, "broadcast-1", None, Some(timestamp(130)));
    let start = Instant::now();
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", start),
        (WatchProgress::AwaitingFirstCredit, Some(0))
    );
    let later = start + Duration::from_secs(1_800);
    assert!(observe(&mut watchdog, &streamer, &selected, later).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", later),
        (WatchProgress::FirstCreditOverdue, Some(1_800))
    );
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-2", later),
        (WatchProgress::MeasurementUnavailable, None)
    );
    streamer.last_context_observed_at = None;
    assert!(observe(&mut watchdog, &streamer, &selected, later).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", later),
        (WatchProgress::MeasurementUnavailable, None)
    );
    streamer.last_context_observed_at = Some(timestamp(150));
    assert!(observe(&mut watchdog, &streamer, &selected, later).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", later),
        (WatchProgress::AwaitingFirstCredit, Some(0))
    );
    streamer.last_server_confirmed_points_at = Some(timestamp(160));
    assert!(observe(&mut watchdog, &streamer, &selected, later).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", later),
        (WatchProgress::Earning, Some(0))
    );
    let stalled = later + Duration::from_secs(1_800);
    assert!(!observe(&mut watchdog, &streamer, &selected, stalled).is_empty());
    assert_eq!(
        watchdog.progress("channel-alice", "broadcast-1", stalled),
        (WatchProgress::Stalled, Some(1_800))
    );
}

#[test]
fn first_credit_alerts_are_bounded_across_slots_and_measurement_resets() {
    let mut watchdog = WatchdogState::default();
    let start = StdInstant::now();
    let overdue = vec!["alice (30 minutes)".into(), "bob (35 minutes)".into()];
    assert!(watchdog.first_credit_alert(&[], start).is_none());
    let message = watchdog
        .first_credit_alert(&overdue, start)
        .expect("first alert");
    assert!(message.contains("alice (30 minutes), bob (35 minutes)"));
    watchdog.records.clear();
    assert!(watchdog
        .first_credit_alert(&overdue, start + std::time::Duration::from_secs(1_799))
        .is_none());
    assert_eq!(
        watchdog.first_credit_alert(&overdue, start + std::time::Duration::from_secs(1_800)),
        Some(message)
    );
}

#[test]
fn watchdog_requires_live_measurements_and_uses_monotonic_stall_time() {
    let selected = HashSet::from([String::from("channel-alice")]);
    let mut watchdog = WatchdogState::default();
    let mut streamer = measured_streamer(true, "broadcast-1", Some(timestamp(120)), None);
    let start = Instant::now();

    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    streamer.last_context_observed_at = Some(timestamp(130));
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(1_799)
    )
    .is_empty());
    assert_eq!(
        observe(
            &mut watchdog,
            &streamer,
            &selected,
            start + Duration::from_secs(1_800),
        ),
        vec![(String::from("alice"), String::from("channel-alice"))]
    );

    watchdog.mark_recovery_attempted("channel-alice");
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(3_600),
    )
    .is_empty());

    // A later confirmed point starts a new episode; a context update alone
    // must not make the stalled channel appear healthy.
    streamer.last_server_confirmed_points_at = Some(timestamp(140));
    streamer.last_context_observed_at = Some(timestamp(150));
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(3_601),
    )
    .is_empty());
    streamer.last_context_observed_at = Some(timestamp(160));
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(5_400),
    )
    .is_empty());
    assert!(!observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(5_401),
    )
    .is_empty());
}

#[test]
fn watchdog_drops_offline_and_unmeasurable_channels_without_alarm() {
    let selected = HashSet::from([String::from("channel-alice")]);
    let mut watchdog = WatchdogState::default();
    let start = Instant::now();
    let mut streamer = measured_streamer(
        true,
        "broadcast-1",
        Some(timestamp(120)),
        Some(timestamp(130)),
    );
    assert!(observe(&mut watchdog, &streamer, &selected, start).is_empty());
    streamer.is_online = false;
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(1_800),
    )
    .is_empty());
    streamer.is_online = true;
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(3_600),
    )
    .is_empty());
    streamer.channel_points_enabled = Some(false);
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(5_400),
    )
    .is_empty());
}

#[test]
fn watchdog_resets_after_watch_failures_and_requires_fresh_measurement() {
    let selected = HashSet::from([String::from("channel-alice")]);
    let mut watchdog = WatchdogState::default();
    let streamer = measured_streamer(
        true,
        "broadcast-1",
        Some(timestamp(120)),
        Some(timestamp(130)),
    );
    let start = Instant::now();
    let mut failures = HashMap::from([(
        String::from("alice"),
        super::WatchFailureState {
            consecutive_requests: 1,
            backoff_until: None,
        },
    )]);

    assert!(watchdog
        .stalled_logins(
            std::slice::from_ref(&streamer),
            &selected,
            &failures,
            timestamp(200),
            true,
            start + Duration::from_secs(1_800),
        )
        .is_empty());
    failures.clear();
    assert!(observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(1_800),
    )
    .is_empty());
    assert!(!observe(
        &mut watchdog,
        &streamer,
        &selected,
        start + Duration::from_secs(3_600),
    )
    .is_empty());
}

#[tokio::test]
async fn stale_live_metadata_cannot_resurrect_an_offline_streamer() -> Result<()> {
    let now = timestamp(10_000);
    let mut runtime_state = tm_runtime::RuntimeState::from_targets(
        &ConfigFile::default(),
        &[String::from("alice")],
        now,
    );
    let streamer = runtime_state
        .streamers
        .first_mut()
        .ok_or_else(|| anyhow!("target streamer fixture missing"))?;
    streamer.channel_id = String::from("100");
    streamer.is_online = true;
    streamer.presence_known = true;
    streamer.stream = Some(Stream {
        broadcast_id: String::from("broadcast-1"),
        last_update: Some(now),
        ..Stream::default()
    });
    let request_streamer = streamer.clone();
    let runtime = tm_runtime::spawn_runtime_state(runtime_state);
    let expected_generation = runtime
        .begin_stream_update("100")
        .await?
        .ok_or_else(|| anyhow!("stream update generation missing"))?;
    runtime
        .set_presence("100", false, now + Duration::from_secs(1))
        .await?;

    let info = tm_twitch::StreamInfo {
        id: String::from("broadcast-1"),
        title: String::from("stale title"),
        game_name: String::from("Game"),
        game_id: Some(String::from("game-1")),
        viewers_count: 1,
        tags: Vec::new(),
        created_at: None,
    };
    let observability = AppObservability::new(
        None,
        DiscordClient::new(Duration::from_secs(1))?,
        AppObservabilitySettings::default(),
    );

    let updated = apply_live_stream_update(
        &runtime,
        &request_streamer,
        &info,
        &observability,
        now + Duration::from_secs(2),
        expected_generation,
    )
    .await?;

    assert!(!updated.is_online);
    let snapshot = runtime.state_snapshot().await?;
    let current = snapshot
        .streamers
        .first()
        .ok_or_else(|| anyhow!("target streamer disappeared"))?;
    assert!(!current.is_online);
    assert!(current.offline_at.is_some());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_metadata_does_not_block_watch_selection_and_is_reaped_on_stop() {
    let released = Arc::new(AtomicBool::new(false));
    let request_seen = Arc::new(AtomicBool::new(false));
    let (endpoints, server) =
        pending_inventory_server(Arc::clone(&released), Arc::clone(&request_seen));
    let twitch = Arc::new(TwitchClient::with_client_and_endpoints(
        reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("build test HTTP client"),
        "token",
        "test-agent",
        endpoints,
    ));
    let now = timestamp(10_000);
    let mut runtime_state = tm_runtime::RuntimeState::from_targets(
        &ConfigFile::default(),
        &[String::from("alice")],
        now,
    );
    let streamer = runtime_state
        .streamers
        .first_mut()
        .expect("target streamer fixture");
    streamer.channel_id = String::from("100");
    streamer.is_online = true;
    streamer.presence_known = true;
    streamer.channel_points_enabled = Some(false);
    streamer.settings.farm_drops = true;
    streamer.stream = Some(Stream {
        broadcast_id: String::from("broadcast-1"),
        game: Some(Game::from_name("Game")),
        game_id: Some(String::from("game-1")),
        drop_campaign_eligible: Some(true),
        last_update: Some(now - Duration::from_secs(5 * 60)),
        ..Stream::default()
    });
    let runtime = tm_runtime::spawn_runtime_state(runtime_state);
    let context = MinuteWatcherContext {
        runtime,
        twitch,
        user_id: String::from("viewer"),
        observability: AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).expect("test Discord client"),
            AppObservabilitySettings::default(),
        ),
        health: HealthTracker::default(),
        claim_coordinator: crate::drops::DropClaimCoordinator::default(),
        reward_targets: None,
        spade_urls: tokio::sync::Mutex::new(HashMap::new()),
    };
    let mut state = MinuteWatcherState {
        watch_rotation: WatchRotation::default(),
        selected_channel_ids: HashSet::new(),
        dispatch_order: Vec::new(),
        last_loop_at: now,
        metadata_refresh: None,
        watch_failures: HashMap::new(),
        watchdog: WatchdogState::default(),
        yield_tiers: YieldTiers::default(),
    };

    let selected = tokio::time::timeout(
        Duration::from_secs(1),
        select_watch_logins(&context, &mut state, now),
    )
    .await
    .expect("selection should not wait for metadata")
    .expect("runtime snapshot should remain available");
    assert_eq!(selected, vec![(0, String::from("alice"))]);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !request_seen.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("metadata inventory request should be pending");
    assert!(state
        .metadata_refresh
        .as_ref()
        .is_some_and(|handle| !handle.is_finished()));

    stop_metadata_refresh(&mut state).await;
    assert!(state.metadata_refresh.is_none());
    released.store(true, Ordering::Release);
    server.join().expect("pending metadata server should stop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parent_abort_aborts_owned_metadata_refresh() {
    let child_started = Arc::new(AtomicBool::new(false));
    let child_dropped = Arc::new(AtomicBool::new(false));
    let parent = {
        let child_started = Arc::clone(&child_started);
        let child_dropped = Arc::clone(&child_dropped);
        tokio::spawn(async move {
            let child = tokio::spawn(async move {
                let _probe = DropProbe(child_dropped);
                child_started.store(true, Ordering::Release);
                tokio::time::sleep(Duration::from_secs(3_600)).await;
                0_usize
            });
            let _state = MinuteWatcherState {
                watch_rotation: WatchRotation::default(),
                selected_channel_ids: HashSet::new(),
                dispatch_order: Vec::new(),
                last_loop_at: timestamp(10_000),
                metadata_refresh: Some(MetadataRefreshHandle::new(child)),
                watch_failures: HashMap::new(),
                watchdog: WatchdogState::default(),
                yield_tiers: YieldTiers::default(),
            };
            std::future::pending::<()>().await;
        })
    };
    tokio::time::timeout(Duration::from_secs(1), async {
        while !child_started.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("metadata child should start");
    parent.abort();
    assert!(parent
        .await
        .expect_err("parent should be cancelled")
        .is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), async {
        while !child_dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("parent cancellation should abort the metadata child");
}

#[tokio::test]
async fn select_watch_logins_and_dispatch_preserve_logical_slot_01_and_slot_02_with_manual_pin() {
    let now = timestamp(10_000);
    let mut runtime_state = tm_runtime::RuntimeState::from_targets(
        &ConfigFile::default(),
        &[
            String::from("alice"),
            String::from("bob"),
            String::from("charlie"),
        ],
        now,
    );
    for (index, streamer) in runtime_state.streamers.iter_mut().enumerate() {
        streamer.channel_id = format!("channel-{}", streamer.username);
        streamer.is_online = true;
        streamer.presence_known = true;
        streamer.channel_points_enabled = Some(true);
        streamer.stream = Some(Stream {
            broadcast_id: format!("broadcast-{index}"),
            last_update: Some(now),
            watch_streak_missing: false,
            ..Stream::default()
        });
    }
    let runtime = tm_runtime::spawn_runtime_state(runtime_state);
    runtime
        .set_manual_slot_pins([None, Some(String::from("charlie"))])
        .await
        .expect("set manual slot pin");

    let context = MinuteWatcherContext {
        runtime,
        twitch: Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("build test HTTP client"),
            "token",
            "test-agent",
            TwitchEndpoints::default(),
        )),
        user_id: String::from("viewer"),
        observability: AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).expect("test Discord client"),
            AppObservabilitySettings::default(),
        ),
        health: HealthTracker::default(),
        claim_coordinator: crate::drops::DropClaimCoordinator::default(),
        reward_targets: None,
        spade_urls: tokio::sync::Mutex::new(HashMap::new()),
    };
    let mut state = MinuteWatcherState {
        watch_rotation: WatchRotation::default(),
        selected_channel_ids: HashSet::new(),
        dispatch_order: vec![String::from("alice"), String::from("bob")],
        last_loop_at: now,
        metadata_refresh: Some(MetadataRefreshHandle::new(tokio::spawn(
            std::future::pending(),
        ))),
        watch_failures: HashMap::new(),
        watchdog: WatchdogState::default(),
        yield_tiers: YieldTiers::default(),
    };

    let selected = select_watch_logins(&context, &mut state, now)
        .await
        .expect("selection should succeed");
    assert_eq!(
        selected,
        vec![(0, String::from("alice")), (1, String::from("charlie"))]
    );

    let dispatched = order_watch_requests(selected, &mut state.dispatch_order);
    assert_eq!(
        dispatched,
        vec![(1, String::from("charlie")), (0, String::from("alice")),]
    );

    let output = tempfile::tempdir().expect("create status tempdir");
    crate::status::StatusReporter::ready(
        output.path(),
        context.health.clone(),
        Arc::new(tm_runtime::RuntimeMetrics::default()),
    )
    .expect("write status file");
    let status: serde_json::Value = serde_json::from_slice(
        &std::fs::read(output.path().join(crate::status::STATUS_FILE_NAME))
            .expect("read status file"),
    )
    .expect("parse status JSON");
    let slots = status["watch_slots"].as_array().expect("watch_slots array");
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0]["slot"], 0);
    assert_eq!(slots[0]["channel_index"], 0);
    assert_eq!(slots[0]["selection_reason"], "watch-order");
    assert_eq!(slots[1]["slot"], 1);
    assert_eq!(slots[1]["channel_index"], 2);
    assert_eq!(slots[1]["selection_reason"], "manual-pin");

    stop_metadata_refresh(&mut state).await;
}

#[tokio::test]
async fn select_watch_logins_preserves_slot_02_when_only_slot_02_pin_is_live() {
    let now = timestamp(10_000);
    let mut runtime_state = tm_runtime::RuntimeState::from_targets(
        &ConfigFile::default(),
        &[String::from("alice"), String::from("charlie")],
        now,
    );
    // Only charlie (channel index 1) is live; alice is offline.
    runtime_state.streamers[0].channel_id = String::from("channel-alice");
    runtime_state.streamers[0].is_online = false;
    runtime_state.streamers[0].presence_known = true;

    runtime_state.streamers[1].channel_id = String::from("channel-charlie");
    runtime_state.streamers[1].is_online = true;
    runtime_state.streamers[1].presence_known = true;
    runtime_state.streamers[1].channel_points_enabled = Some(true);
    runtime_state.streamers[1].stream = Some(Stream {
        broadcast_id: String::from("broadcast-charlie"),
        last_update: Some(now),
        watch_streak_missing: false,
        ..Stream::default()
    });

    let runtime = tm_runtime::spawn_runtime_state(runtime_state);
    runtime
        .set_manual_slot_pins([None, Some(String::from("charlie"))])
        .await
        .expect("set manual slot pin");

    let context = MinuteWatcherContext {
        runtime,
        twitch: Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("build test HTTP client"),
            "token",
            "test-agent",
            TwitchEndpoints::default(),
        )),
        user_id: String::from("viewer"),
        observability: AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).expect("test Discord client"),
            AppObservabilitySettings::default(),
        ),
        health: HealthTracker::default(),
        claim_coordinator: crate::drops::DropClaimCoordinator::default(),
        reward_targets: None,
        spade_urls: tokio::sync::Mutex::new(HashMap::new()),
    };
    let mut state = MinuteWatcherState {
        watch_rotation: WatchRotation::default(),
        selected_channel_ids: HashSet::new(),
        dispatch_order: Vec::new(),
        last_loop_at: now,
        metadata_refresh: Some(MetadataRefreshHandle::new(tokio::spawn(
            std::future::pending(),
        ))),
        watch_failures: HashMap::new(),
        watchdog: WatchdogState::default(),
        yield_tiers: YieldTiers::default(),
    };

    let selected = select_watch_logins(&context, &mut state, now)
        .await
        .expect("selection should succeed");
    assert_eq!(selected, vec![(1, String::from("charlie"))]);
    let dispatched = order_watch_requests(selected, &mut state.dispatch_order);
    assert_eq!(dispatched, vec![(1, String::from("charlie"))]);

    let output = tempfile::tempdir().expect("create status tempdir");
    crate::status::StatusReporter::ready(
        output.path(),
        context.health.clone(),
        Arc::new(tm_runtime::RuntimeMetrics::default()),
    )
    .expect("write status file");
    let status: serde_json::Value = serde_json::from_slice(
        &std::fs::read(output.path().join(crate::status::STATUS_FILE_NAME))
            .expect("read status file"),
    )
    .expect("parse status JSON");
    let slots = status["watch_slots"].as_array().expect("watch_slots array");
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0]["slot"], 0);
    assert_eq!(slots[0]["selected"], false);
    assert_eq!(slots[1]["slot"], 1);
    assert_eq!(slots[1]["selected"], true);
    assert_eq!(slots[1]["channel_index"], 1);
    assert_eq!(slots[1]["selection_reason"], "manual-pin");

    stop_metadata_refresh(&mut state).await;
}

#[tokio::test]
async fn select_watch_logins_honors_manual_pin_when_single_watcher_during_drops_is_active() {
    let now = timestamp(10_000);
    let mut cfg = ConfigFile {
        watch_one_stream_when_drops_active: true,
        ..ConfigFile::default()
    };
    cfg.streamers = vec![
        String::from("alice"),
        String::from("bob"),
        String::from("charlie"),
    ];
    let mut runtime_state = tm_runtime::RuntimeState::from_config(&cfg, now);
    for (index, streamer) in runtime_state.streamers.iter_mut().enumerate() {
        streamer.channel_id = format!("channel-{}", streamer.username);
        streamer.is_online = true;
        streamer.presence_known = true;
        streamer.channel_points_enabled = Some(true);
        streamer.settings.single_watcher_during_drops = true;
        streamer.stream = Some(Stream {
            broadcast_id: format!("broadcast-{index}"),
            last_update: Some(now),
            watch_streak_missing: false,
            drop_campaign_eligible: Some(streamer.username == "alice"),
            ..Stream::default()
        });
    }

    let runtime = tm_runtime::spawn_runtime_state(runtime_state);
    runtime
        .set_manual_slot_pins([None, Some(String::from("charlie"))])
        .await
        .expect("set manual slot pin");

    let context = MinuteWatcherContext {
        runtime,
        twitch: Arc::new(TwitchClient::with_client_and_endpoints(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("build test HTTP client"),
            "token",
            "test-agent",
            TwitchEndpoints::default(),
        )),
        user_id: String::from("viewer"),
        observability: AppObservability::new(
            None,
            DiscordClient::new(Duration::from_secs(1)).expect("test Discord client"),
            AppObservabilitySettings::default(),
        ),
        health: HealthTracker::default(),
        claim_coordinator: crate::drops::DropClaimCoordinator::default(),
        reward_targets: None,
        spade_urls: tokio::sync::Mutex::new(HashMap::new()),
    };
    let mut state = MinuteWatcherState {
        watch_rotation: WatchRotation::default(),
        selected_channel_ids: HashSet::new(),
        dispatch_order: Vec::new(),
        last_loop_at: now,
        metadata_refresh: Some(MetadataRefreshHandle::new(tokio::spawn(
            std::future::pending(),
        ))),
        watch_failures: HashMap::new(),
        watchdog: WatchdogState::default(),
        yield_tiers: YieldTiers::default(),
    };

    let selected = select_watch_logins(&context, &mut state, now)
        .await
        .expect("selection should succeed");
    assert_eq!(
        selected,
        vec![(0, String::from("alice")), (1, String::from("charlie"))]
    );
    assert_eq!(
        state.watch_rotation.selection_reason("alice"),
        "campaign-priority"
    );
    assert_eq!(
        state.watch_rotation.selection_reason("charlie"),
        "manual-pin"
    );

    stop_metadata_refresh(&mut state).await;
}
