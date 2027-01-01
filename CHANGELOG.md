# Changelog

## 0.5.2 - Unreleased

- Redesigned the embedded Web UI for dark and light themes with translucent
  chrome, separated KPI tiles, updated watch-slot and Drop campaign cards,
  squircle containers paired with capsule controls, swipe-to-dismiss toasts,
  and self-hosted `Geist` and `Geist Mono` variable fonts.
- Added a per-game filter and game tags to the Web UI Drops panel, populated
  from Twitch campaign metadata so campaigns can be narrowed by game.
- Fixed the Web UI login page, browser title, and fallback sidebar version
  label to stamp the running package version at build time instead of showing
  a hardcoded `v0.5`.
- Dependency updates: `tokio` 1.55.0 (workspace and `/fuzz`) and
  `taiki-e/install-action` 2.91.6.

## 0.5.1 - 2027-01-01

- Web UI earnings chart timestamps now render in the browser's local time zone
  using `ts_unix`, and `EarningsSeries` exposes `bucket_seconds` so the
  in-progress trailing bucket is drawn separately (dashed connector and hollow
  marker in Area mode, reduced-opacity dashed bar in Bars mode) with elapsed
  duration shown on hover.
- Both Overview and Channels tables now support sorting across all six columns
  (`Channel`, `Slot / State`, `Game`, `Drop`, `24h Pts`, `Balance`) with smart
  default directions, empty values pinned to the bottom, a third-click reset to
  configured order, `aria-sort` accessibility attributes, cross-tab sync, and
  `localStorage` persistence.
- Config I/O errors now include the failing operation and path, with an
  ownership and POSIX permissions hint when `chmod 0600` fails with `EPERM`;
  Unix permission checks skip no-op `chmod` calls when a file or directory
  already has mode `0600`/`0700`, and the Docker docs now call out the image's
  `65532:65532` default user versus Compose's `1000:1000`.
- Dependency updates: `tokio` 1.54.2, `hyper-util` 0.1.22, `http` 1.6.0,
  `tracing` 0.1.45, and `tracing-subscriber` 0.3.24 (plus matching `/fuzz`
  updates and `taiki-e/install-action` 2.91.1).

## 0.5.0 - 2026-12-19

- The opt-in local Web UI (`web_ui`) now starts immediately on boot even before
  Twitch authentication. When `web_ui.enabled` is `true`, `username` can be left
  blank or as a placeholder so first-time setup finishes in the browser through
  Twitch Device Login (with automatic username discovery) or Paste OAuth Token.
  Expired sessions park in `needs_auth` with an in-UI Reconnect flow instead of
  blocking on terminal prompts.
- Full interactive Web Admin console across Overview, Channels, Drops and
  Quests, Configuration, and Activity and Tasks: manual Watch Slot 01 and 02
  pinning (plus Swap and Auto Priority), URL-aware channel add/remove and
  per-channel `streamer_overrides`, redacted atomic `config.json` editing with
  `Live` vs `Restart` key classification and write-only secret handling, and
  interactive `1h`, `24h`, `7d`, and `30d` earnings telemetry charts.
- Live multi-account management in the Web UI for up to 8 accounts: adding a
  second account atomically copies and promotes a flat single-account workspace
  (`config.json`, encrypted cookies, `session.key`, `earnings/`, caches) into
  `accounts/<id>/` with a backup and no manual migration. Every tab, action, and
  SSE stream scopes to the selected account (`?account=<id>`), and Manage
  Accounts supports pause, resume, in-place reconnect, and removal with
  optional local data deletion.
- Embedded Web UI assets are pre-compressed with gzip at build time and served
  with strong `ETag` and `304 Not Modified` support, SSE snapshots coalesce per
  account within a short window with instant invalidation on mutations and auth
  transitions, earnings reads cache against ledger file timestamps, and ledger
  flushes batch on a 300-second interval to reduce SD-card writes.
- HTTPS reverse-proxy support in `tm-web`: session cookies add `Secure` when
  served over HTTPS through an allowlisted proxy host, and `/api/events` sends
  `X-Accel-Buffering: no`.
- Dependency updates: `tokio` 1.54.1, `hyper` 1.13.1, `reqwest` 1.12.28,
  `rustls` 0.23.46, `serde` 1.0.230, `serde_json` 1.0.157, and `anyhow`
  1.0.105, plus pinned CI action updates.

## 0.4.0 - Unreleased

- Saved session files are now encrypted with AES-256-GCM by default. If
  `TCPM_COOKIE_KEY_FILE` is not set, the miner creates a private `session.key`
  in the data directory after the session validates and encrypts the session
  and its backup on save. Set `TCPM_ALLOW_PLAINTEXT_SESSION=1` to keep files in
  plaintext. For stronger separation, supply an external key via
  `TCPM_COOKIE_KEY_FILE`.
- Drops scheduling now accounts for campaign expiry slack (with coarse urgency
  tiers so equal-deadline channels do not ping-pong), skips mathematically
  unfinishable drops (including multi-tier prerequisite chains whose longest
  prerequisite chain exceeds time until expiry), warns on unlinked game-account
  campaigns and unclaimed/blocked prerequisites in logs, alerts, `--status`
  (`drop_diagnostics`), and the Web UI, honors live-reloaded `drop_preferences`,
  and benches stalled `(channel, campaign)` pairs for 30 minutes (doubling up
  to 4 hours after 20 minutes without progress) with escalation-only
  notifications.
- New opt-in `track_rewards` and `steer_rewards` settings track global Twitch
  badge and quest campaigns in the existing Drop loop, print a summary in
  `--status`, send `REWARD_PROGRESS` and `BADGE_EARNED` events, and optionally
  steer watch slots toward eligible finishable watch-minute quests without
  displacing active Drop campaigns.
- New opt-in `integrity_helper` setting runs a user-supplied absolute-path
  executable (direct argv, no shell) when Twitch rejects a request for a missing
  or expired `Client-Integrity` token, respecting strict timeouts, rate limits,
  and output limits. Twitch integrity refusals, failing operation names, token
  expiry, and helper failure classes are surfaced in `--status`, the Web UI,
  and rate-limited alerts even when no helper is configured.
- New opt-in multi-account supervision (`accounts` list in the root
  `config.json`) runs up to 8 accounts under isolated `accounts/<id>/`
  directories with per-account proxies, keys, restart backoff, an aggregate
  `runtime-status.json`, and `--account <ID>` targeting for operator commands.
- New opt-in authenticated local Web UI (`web_ui`, off by default, bound to
  `127.0.0.1:8787`) backed by PBKDF2-HMAC-SHA256 (`--hash-web-password`),
  HMAC-keyed `HttpOnly` sessions, Host/Origin/CSRF checks, live SSE status and
  notification streams, and safe reload/drop-claim actions.
- Private atomic file writes are centralized in a new zero-dependency `tm-fs`
  crate (`runtime-status.json` now uses `0600` permissions on Unix like other
  state files).
- Dependency updates: `clap` 4.6.10, `jiff` 1.0.3, and CI `taiki-e/install-action` v2.90.11.

## 0.3.11 - 2026-12-06

- HTTP requests ask for compressed responses, so the miner downloads less.
- The Drops inventory is normally read every two minutes. Before, channels that
  came due at different times could cause a read on every 20-second pass. Drops
  that Twitch announces as ready are still claimed at once.
- A normal stop no longer waits for an in-flight watch request, so the minute
  task stops within the shutdown grace period instead of being cut off.
- Login, token and Helix responses are limited to 2 MiB, like the other
  responses.
- EventSub waits 10 seconds instead of 5 before its first reconnect, so an
  outage of up to about two minutes no longer marks it unhealthy.
- `--canary` also subscribes through Hermes, the fallback for PubSub, and reads
  the two game directory views that channel discovery uses.

## 0.3.10 - 2026-12-02

- Time zone handling no longer uses the unmaintained `chrono` and `chrono-tz`
  libraries.
- The `timezone` setting accepts zone names in any letter case.
- A zone name in the container's `TZ` variable now applies when `timezone` is not
  set. The image could not look names up before and used UTC.
- Updates the `url` library for RUSTSEC-2026-0592, the bundled TLS root
  certificates, and other dependencies.

## 0.3.9 - 2026-11-17

- The Windows packaging script reads only Cargo's standard output as package
  metadata, so a release tag build no longer stops when Cargo or rustup prints a
  notice.

## 0.3.8 - 2026-11-10

- The miner rereads its configuration file every 30 seconds and applies what it
  can without a restart, including adding and removing channels. A file that fails
  validation is ignored and the running settings stay. `--status` and a new
  `CONFIG_RELOAD` event report what applied and what still needs a restart.
- Every point reward is recorded in `earnings/` in the data directory, and
  `--earnings` summarizes it by day, channel, or reason without contacting Twitch.
  The folder holds channel names and balances even with `privacy.anonymize_logs` on.
- New `EARNINGS_STALL`, `DROPS_STALL`, and `DAILY_REPORT` events. An empty
  `discord.events` or `webhook.events` list sends all events as before, so these
  three and `CONFIG_RELOAD` start arriving unless you filter them.
- New `log_format` setting. `json` writes one JSON object per line to the console
  and saved logs.
- A channel with a stronger reason to be watched (an uncollected streak, Drops, a
  point multiplier, or a higher past yield) can now move ahead in the watch rotation.
  Every fourth rotation stays first-in, first-out.
- New `streak_discovery_games` setting looks for live channels in the games you list
  where a watch streak may be waiting. Discovered channels get a slot only for that
  streak, for at most ten minutes per broadcast, and wait their turn behind your own
  channels rather than jumping ahead of them.
- New per-channel `points_limit` setting in `streamer_overrides` stops watching a
  channel for points once your balance there reaches the limit.
- New `notify_device_login` setting sends the device login URL and code through a
  `DEVICE_LOGIN` event, so you can finish a login away from the machine.
- `--auth-status` checks the saved session once with Twitch and prints its state,
  never a token.
- Setting `TCPM_COOKIE_KEY_FILE` encrypts the saved session with AES-256-GCM. Older
  releases cannot read an encrypted file, so run `--decrypt-session` before rolling
  back.
- New `proxy` setting (`socks5h://` or `http://`) carries every connection the miner
  makes, with no direct fallback.
- `HTTP_PROXY`, `HTTPS_PROXY`, and `ALL_PROXY` are no longer read. If you relied on
  them, move the address into `proxy` before upgrading, or the miner connects
  directly. It logs a warning at startup when one is set and `proxy` is empty.
- `privacy.anonymize_logs` no longer hides your own total points in the session
  summary. Channel names and per-channel figures stay hidden.
- A new workflow builds static binaries for Linux (x86_64, ARM64, ARMv7) and macOS
  (x86_64, ARM64) with checksums and build provenance. A systemd unit, an OpenRC
  script, and a Windows scheduled task installer are in `deploy/`.
- The new settings are not written into an existing configuration file, so 0.3.6 can
  still read it after a rollback unless you set one of them.
- A PubSub or Hermes connection that stalls during its handshake now gives up after
  30 seconds and tries again. Before, it could wait minutes for the system's TCP
  timeout while that connection's topics went unheard.

## 0.3.7 - Not released

Deployed and soaked, then superseded by 0.3.8 after a PubSub reconnect left it
unhealthy for six minutes. It was never tagged; these changes ship in 0.3.8.

- Channels with an active Drop campaign now request every segment their media
  playlist lists each minute, not only the newest one, because Twitch stopped
  crediting Drop progress from the newest segment alone.
- The minute-watched event now states `location: channel`, as a browser watching
  the channel does.
- The miner checks its session every 10 minutes and exits with a failure status
  once Twitch rejects it, with a new `SESSION_LOST` Discord event. Before, a
  revoked token left it running without earning.
- Device login now saves Twitch's refresh token, and a rejected session is
  refreshed before the miner asks for a new device code.
- `--import-token` saves a Twitch token read from standard input, for when device
  login is unavailable.
- The miner listens for Twitch's Drop events, so rewards are claimed as soon as
  they are ready, and benches a channel for 30 minutes (doubling to at most four
  hours if it keeps stalling) if it credits no Drop
  minutes for 20 minutes.
- The canary now warns when Twitch withholds the Drop campaign catalog. It used to
  pass silently on the null response.
- New `drop_account_link` setting. By default the miner no longer spends watch time
  on campaigns whose game account is not linked, since they cannot pay out.
- A channel offering a campaign you have not started now gets `DROPS` priority.
  Before, a campaign had to appear in your inventory first, and it only appears
  once started.
- New `drop_discovery_games` setting adds live channels with Drops enabled for the
  games you list, each time the miner starts.
- `ChannelPointsContext` retries with its query text when Twitch retires its hash.
- Clip search looks at the last day and then the last week, across pages, so a
  recent clip is no longer missed behind a channel's all-time top clips.
- Streak recovery now also uses Twitch's missed-stream list, so it can recover a
  broadcast that ended before the miner started.
- Event connections fail over to Twitch's Hermes transport after three failures in
  a row, so predictions, moments, and raids keep working if PubSub goes away.
- New `webhook` setting posts chosen events as JSON to any HTTP endpoint.
- The defaults for `drop_account_link`, `drop_discovery_games`, and `webhook` are not
  written into an existing configuration file, so 0.3.6 can still read it after a
  rollback unless you set one of them.
- `DROP_STATUS` events now fire. They report each quarter of a Drop's progress and
  channels benched for not crediting; the name was accepted before but never sent.
- Discord events wait out a rate limit and retry, and a deleted webhook gets its own
  log class. Discord and webhook URLs are now checked when the configuration loads.
- GQL requests are paced and capped at eight at a time. Response bodies and event
  connection frames have size limits, and a dead PubSub connection is noticed in about
  a minute
  instead of five.
- `apq_probe` exits non-zero on a broken hash, and a daily workflow now runs it.

## 0.3.6 - 2026-10-27

- `verify-release-evidence.ps1` keeps the record's timestamps as text under
  PowerShell 7, which needs 7.5 or later. PowerShell 7 parsed them into dates,
  so every real record failed the RFC3339 check and Promote Release could not
  pass.
- Updates rustls-webpki to 0.103.16 and webpki-roots to 1.0.10 for
  RUSTSEC-2026-0382 and 0381, which distrust the leaked emSign intermediate
  keys, and tokio to 1.53.3 for RUSTSEC-2026-0386.

## 0.3.5 - 2026-10-23

- An accepted Drop claim is not sent again while the miner runs. Twitch can
  keep listing a claimed Drop as unclaimed and complete and accept the claim
  again, and 0.3.4 then claimed and announced it again once a day.
- `soak_assemble_evidence.py` counts only Drop claims made inside the soak
  window. A review run after the window closed could see a later claim, and
  the assembler counted it.

## 0.3.4 - 2026-10-19

- Updates rustls to 0.23.46 for RUSTSEC-2026-0346 to 0349. The miner builds
  rustls without certificate compression, does not configure ECH and does not
  log TLS session values, so at most the key-exchange downgrade advisory
  could apply to 0.3.3.
- A stream-up event now invalidates a presence poll that was already in
  flight. Before, the poll's late "offline" answer could take a channel that
  had just gone live back out of the watch state until the next poll.
- Two configured names that resolve to the same channel (the old and new login
  of a renamed channel) load as one streamer; the second is skipped with a
  warning.
- A Drop claim that Twitch answers with "already claimed" is recorded as
  claimed but no longer counted or announced as a new claim.
- An accepted Drop claim is not sent again for a day. Twitch can keep listing
  a claimed Drop as unclaimed and complete, and 0.3.3 then claimed and
  announced it again every 30 minutes.
- Failed presence-poll requests log one warning per poll cycle with a count
  instead of one per streamer.
- A PubSub connection error now logs a fixed `reason` such as
  `reset-without-close` or `io-connection-reset`, so a dropped connection can
  be told apart without logging the error text.
- `review_soak.py --host` passes `SOAK_CONTAINER` and `SOAK_EXPECTED_DNS` to
  the checker on the evidence host, and `soak_assemble_evidence.py` builds the
  promotion evidence from recorded soak measurements or lists what is missing.

## 0.3.3 - 2026-10-16

- Reuses the validated media-playlist URL for the same channel and broadcast,
  so most watch ticks send two playback requests (media playlist, newest
  segment) instead of four. The URL is dropped on a broadcast change, shortly
  before the playback token expires (an hour at most), and when a playback
  request using it fails or is cancelled; a failure then runs one full
  preflight. Playlist contents and segment URLs are still fetched every tick.
  `--status` reports `playback_full_preflights` and `playback_cached_ticks`,
  which count this session's ticks whose playback requests succeeded.
- Adds the soak measurements the promotion evidence gate requires: per-sample
  container memory, CPU and data size; eligible and live opportunity time in
  the review; `soak_inject_failure.py` for one recorded network cut; and
  `soak_rollback_check.py`, which runs the rollback image against the
  pre-deploy snapshot and the live data without stopping the miner.
  `soak_start.py` records a configuration digest when `SOAK_CONFIG_PATH` is set.
- The soak collector continues an existing history when started again, and
  `deploy/twitch-miner-soak@.service` runs it as a systemd user unit, so a host
  reboot is recorded as a continuity failure instead of ending collection
  silently. The unit stays enabled across a clean shutdown and disables itself
  only when the collector finishes. `soak_start.py` uses the unit when `SOAK_COLLECTOR_UNIT` is set and
  reports `collector` in place of `collector_pid`.

## 0.3.2 - Not released

Deployed and soaked for 61 of the required 72 hours, then superseded. It was
never tagged; these changes ship in 0.3.3.

- Shows the device-login code in the log message itself. With
  `anonymize_logs` on, which is the default, the code was dropped with the
  other log fields and the login could not be completed.
- Keeps a channel's Drops eligibility when the inventory read fails, instead
  of treating the failed read as an empty inventory and releasing the channel.
- Frees a prediction's journal slot when Twitch provably never executed the
  bet: a connect failure, an integrity refusal or an unknown persisted query.
  Outcomes that may have been accepted stay reserved as before.
- Aborts startup for a clean retry on a dropped connection or truncated
  response instead of skipping the streamer until restart, and no longer skips
  a streamer because Twitch rejected its startup bonus claim or community goal
  contribution.
- Reads an IRC login rejection only from a server line, so a chat message
  containing "authentication failed" no longer closes the chat connection.
- `deploy-with-rollback.ps1` starts the rollback service again when its
  pre-canary stop does not end cleanly, instead of leaving it stopped and
  reporting it unchanged.
- `review_soak.py` keeps an established finding level across reviews, so a
  health failure completed by a review-time sample is not downgraded later.

## 0.3.1 - 2026-10-07

- Accepts EventSub reconnect URLs on any `twitch.tv` subdomain instead of only
  `eventsub.wss.twitch.tv`, so a Twitch handoff to another host keeps its
  subscriptions instead of forcing a fresh connection and resubscription.
- Records a bet that Twitch refuses through `makePrediction.error` (for
  example too few points) as rejected, instead of as placed.
- Generates random device, client-session and transaction IDs. The session ID
  sent to Twitch was previously always `0000000000000000`.
- Reports a GraphQL integrity-check refusal as `integrity-required` instead of
  a generic error count. The miner still sends no Client-Integrity token.
- Skips a streamer whose channel cannot be loaded at startup, such as a renamed
  or banned login, instead of aborting. Network, rate-limit, auth and integrity
  failures still abort so the restart policy retries them.
- Truncates PubSub topics at the 500-topic limit instead of disabling PubSub,
  and subscribes each channel's `video-playback-by-id` presence topic, which is
  listed last so it is dropped first.
- Backs off IRC reconnects after short sessions such as a rejected login (five
  seconds to five minutes) and no longer counts the rejection as activity.
- Keeps transport crates at `info` logging under `debug`/`debug_deep`, so raw
  WebSocket frames carrying the PubSub token are never logged.
- Scores a `--health` probe failure as a soak failure only after three samples
  in a row, matching the Compose healthcheck's `retries: 3`; shorter runs remain
  review findings. The release process now lists what fails a soak.
- Corrects documentation on follower loading, task recovery, PubSub retry
  offsets and the canary-only Drops dashboard query.

## 0.3.0 - 2026-10-04

- Matches the built-in defaults to `config.example.json`: predictions and raid
  following are off and log anonymization is on. Configurations already written
  by an earlier miner contain these keys and keep their values.
- Retires the `smart_logging` setting, which had no effect; startup removes a
  boolean value and rejects any other.
- Describes every command-line option in `--help`.
- Reorganizes the documentation so each topic has one home: a shorter README,
  a new configuration reference and operations guide, and a flat `docs/`
  directory replacing `docs/behavior-parity/` and `docs/architecture/`.
- Reconciles observed Drops with Twitch's explicitly claimed inventory awards
  when completed campaigns leave the in-progress list, preserving reward status
  without guessing completion from disappearance or replaying a claim.
- Versions the soak host tools (`scripts/soak_*.py`) and the sanitized soak
  review helper, with synthetic tests.
- Runs `scripts/verify-docs.ps1` on Windows PowerShell 5.1.
- Updates base64 to 0.23.1 and refreshes locked dependencies and pinned build
  actions.

## 0.2.0 - 2026-10-01

- Rotates one ordinary watch slot per fair turn, retaining the other selected
  channel while its replacement establishes credit. Equal-deadline Drops targets
  use configured channel order instead of minute-by-minute progress to avoid
  swapping the campaign slot as channel metadata refreshes.
- Requires an observed unfinished watch reward before assigning Drops priority,
  filters subscription-only channel campaigns, and reports the complete current
  Drops inventory instead of evicting progress after 16 rewards.

- Allows watch retries one minute after repeated request failures or a timeout,
  preventing shared connection failures from leaving every slot idle for 15 minutes.
- Retains partial Drops progress before claim IDs exist, immediately records successful
  claims, and ranks eligible configured channels by feasible reward deadlines
  after game preferences. Missing planning metadata retains
  the existing channel policy; the read-only canary reports metadata coverage.

- Verifies release images once before promotion, then checks both stable aliases
  against the accepted digest; simplifies internal helpers and container guidance.
- Gives replacements for unavailable watch channels a full turn before voluntary
  rotation or streak promotion.
- Reconnects promptly after a PubSub server request while retaining backoff for
  repeated short-lived connections.
- Stabilizes the Drops campaign pin independently of transient streak ranking,
  prevents watchdog recovery from being undone by a second rotation, and gives
  nearby observed watch rewards a bounded grace period before fair rotation.
- Updates Rustls to 0.23.45 for RUSTSEC-2026-0285, plus Tokio-Rustls 0.26.5,
  dirs 7.0.0 and the pinned CI installer action 2.87.8.
- Requires current-visit credit before reporting earning after channel reselection.
- Allows a later bonus-availability observation to retry a claim whose connection
  failed before sending, while retaining protection for ambiguous outcomes.
- Retains journal headroom for rejected-to-confirmed upgrades and includes all
  overdue watch slots in each rate-limited first-credit warning.
- Reserves journal space for later prediction confirmations and exposes journal
  bytes, unresolved/retained counts and capacity rejection in runtime status.
- Warns about overdue first credit at most once per 30 minutes across watch
  slots; optional Discord delivery uses the `WATCH_STATUS` event.
- Shares the streak-promotion cooldown with fair rotations so a newly rotated
  channel is not displaced again before its scheduled turn finishes.
- Sends newly selected watch channels first and preserves request order while
  the selected pair remains unchanged, without changing rotation frequency.
- Applies the prediction journal's 128-placement limit only to unresolved
  requests, retaining seven-day replay protection within the bounded file.
- Reports unavailable earning measurement, first-credit waits, earning and
  stalls in watch-slot status. Prolonged first-credit waits do not rotate slots.

- Includes request time in watch pacing so network latency does not extend every
  interval, without replaying missed ticks after a slow request.
- Lets EventSub connection failures reach reconnect handling when their event
  queue closes, instead of spinning until task supervision restarts the process.
- Hardens EventSub capacity recovery and verifies inherited reconnect
  subscriptions by channel conditions and unique subscription identities.
- Preserves spare-slot rotation across campaign changes, separates metadata
  refresh from watch requests, and exposes per-channel watch health and
  confirmed progress observations.
- Guards asynchronous context and broadcast updates against stale responses,
  retains nonadjacent point-event replay identities, and separates bounded
  prediction evaluation from ordinary PubSub effects.
- Persists prediction placement decisions before sending mutations, restores
  unresolved decisions after restart, and handles reordered confirmations.
- Adds a bounded, freshly verified startup identity cache and an offline Hermes
  replay adapter; Hermes does not have live transport or mutation authority.
- Adds Windows portable ZIP and MSI packaging and strengthens immutable image
  verification, deployment pinning, and evidence-gated release promotion.
- Displays embedded streak timestamps in the configured timezone, matching log
  headers and accounting for daylight-saving transitions.
- Removes unused internal authentication and prediction helpers, shares Windows
  packaging checks between CI and releases, and includes the isolated fuzz
  workspace in dependency updates and policy checks.

- Reconciles unresolved streak state once after a confirmed bonus claim and
  once after accepted offline-recovery playback settles, using Twitch's typed
  milestone rather than treating either trigger as proof. Subscription-only
  Drop campaigns are excluded from watch-slot eligibility through the current
  registered Inventory contract; mixed and unknown campaign shapes remain
  eligible.
- Adds privacy-aware, state-only streak context to online/offline log and
  Discord diagnostics without transition-time Twitch requests; exact timestamps
  remain suppressed when anonymization is enabled. Published-image onboarding now
  reuses the hardened bind-mount Compose service with an immutable digest, and
  attribution, migration, and Go-harness provenance wording is corrected. The
  published bind-mount example is now host-neutral for native AMD64 and ARM64
  deployments instead of being named and pinned for one device family.
- Publishes native AMD64 and ARM64 images with reusable cargo-chef dependency
  layers. ARMv7 publication is removed because no supported deployment requires
  the 32-bit target; per-platform smoke, SBOM, provenance, revision, and
  manifest verification remain mandatory.
- Keeps the second credited-watch slot active when every eligible online
  channel belongs to the same Drop campaign. The highest-ranked campaign stays
  pinned, non-campaign channels remain preferred for the spare slot, and
  competing campaign channels fill it only when no non-campaign alternative is
  available.
- Removes unused typed config fields while preserving fail-closed migration of
  legacy password, TLS, and watch-queue settings. Simplifies release hygiene,
  architecture policy, protocol documentation, and the runtime spawn re-export
  without changing mining behavior. Reproducibility now runs once per published
  main-image candidate instead of inside every ordinary CI invocation; ordinary
  CI restores a main-owned Rust dependency cache without allowing PR cache
  writes.
- Confirms offline streak recovery only when the targeted broadcast leaves
  Twitch's typed missed-stream risk while the existing non-null streak count is
  preserved. VODs and clips must carry that exact broadcast identifier.
- Reuses the bounded read retry for playback master/media playlist GETs and the
  segment HEAD. Only transient connection, timeout, 429, and 5xx failures retry;
  minute-watch warnings now retain the sanitized failing playback stage.
- Corrects the `PlaybackAccessToken` APQ hash to the SHA-256 of the bundled
  full query after Twitch began rejecting mismatched hash/query pairs. The
  registered hash is now the normal request; the full query is sent only after
  an explicit `PersistedQueryNotFound`, because Twitch returns per-channel HTTP
  500 errors when some live channels receive the raw query. The experimental
  broadcast cache was removed before release because local request savings did
  not prove equivalent credited WATCH behavior.
- Adds one anonymized-output secret-canary regression spanning saved logs,
  runtime status, and support bundles without adding a second anonymizer or
  request-redaction framework.
- Removes the non-gating performance script, duplicate PubSub fixture contract,
  two single-helper application modules, and separate architecture walkthrough;
  native PowerShell measurement and the owning source/docs retain the behavior.
- Removes the non-gating sanitized replay benchmark and its Deep Quality,
  multiarch-artifact, Docker, and active documentation paths. Performance
  guidance now covers the maintained startup, image, bootstrap, and runtime
  sampling measurements only.
- Tracks Twitch's optional channel-points-enabled marker. Confirmed-disabled
  channels remain presence-monitored but cannot consume a credited watch slot
  or trigger point-dependent work. A verified active Drop campaign remains
  watchable because Drops are independent of Channel Points, without advancing
  local point/streak progress. An omitted marker remains compatible, and a
  disabled channel without a balance no longer aborts startup.
- Validates Twitch-supplied EventSub reconnect URLs before use and follows the
  documented handoff: the existing socket remains active until the replacement
  receives Welcome, inherited subscriptions are not recreated, and overlap
  notifications remain available to the existing deduper.
- Adds an on-demand credential-free APQ registration probe for all inventoried
  read and mutation hashes. It sends no variables or mutation input, reports
  only `REGISTERED`, `BROKEN`, or `INCONCLUSIVE`, and is intentionally not a CI
  gate or runtime fallback.
- Pairs each streamer's two independent initial identity/context reads after
  one client-version warmup. Streamer ordering, mutations, presence checks, and
  streak-cache writes remain sequential; a clean delayed-I/O benchmark measured
  a 12.8%-13.8% median improvement for 17 streamers.
- Enforces Twitch's documented `250000`-point per-viewer prediction maximum
  in domain decisions and the mutation boundary. Explicit global or
  per-streamer `bet.max_points` values above that limit now fail validation
  with their exact configuration path; lower configured limits and the
  serialized prediction shape remain unchanged.
- Rejects unsupported prediction, filter, chat-presence, and watch-priority
  configuration values with their exact JSON paths before write-back, while
  preserving every accepted alias and empty-priority default. Container and
  cadence documentation now matches the shipped Compose and scheduler behavior.
  Redundant runtime/Twitch contract tests and `tm-runtime`'s unused direct
  `tracing` dependency edge are removed without reducing unique coverage.
- Adds a newcomer architecture path: one source-linked ownership map and
  effect-capable event flow, expanded `tm-app` crate documentation, and a
  focused first-change tutorial. The README now uses the canonical
  architecture map and correctly distinguishes the ten-minute streak-priority
  budget from the 15-minute fair-rotation window. Operator guidance also records
  the single-instance model and bounded persistent-write behavior. An obsolete
  module-wide `dead_code` suppression was also removed from the active PubSub
  task after all-target/all-feature checking proved it unnecessary.
- Validates the Twitch login before auth-session path I/O, keeps valid cookie
  filenames unchanged, and rejects traversal, separators, control characters,
  overlong/non-ASCII logins, and Windows device-name collisions. The cookie
  JSON formats and device-login migration path are unchanged, and
  `--check-config` now applies the same login rules as startup.
- Routes Twitch-supplied settings, HLS, segment, and Spade URLs through one
  persistent no-redirect/no-proxy client whose resolver rejects and pins mixed
  or non-public IPv4/IPv6 answers. Loopback HTTP is available only when code
  explicitly injects a loopback endpoint for local tests; the app's production
  construction path cannot be redirected to localhost. URL credentials are
  rejected and dynamic request errors retain only a sanitized failure class.
- Shares immutable prediction outcome IDs with owned runtime decisions through
  `Arc<str>`, removing the per-decision string allocation while preserving
  exact arithmetic, owned decisions, and string-identical JSON/wire fields.
  These crates are internal and unpublished; downstream serialized data does
  not change.
- Extends branch coverage and structured-input fuzzing to
  the new auth, endpoint-policy, prediction-decision, and application paths.
  The existing 60% critical-core branch floor remains intact and `tm-app` now
  has its own 46.0% ratchet instead of diluting the core aggregate.
- Removes the runtime command actor in favor of one serialized state mutex,
  merges transport-neutral events into `tm-domain`, and collapses test-only
  workspace packages into their owning crates. It also removes redundant
  transport-policy, pending-claim, build-script, mutation-matrix, duplicate
  advisory-audit, language-comparison, replay-wrapper, console-helper, regex,
  and Discord form-encoding surfaces while retaining coverage, fuzzing,
  parity, `cargo-deny`, reproducible builds, and runtime behavior.
- Logs the sanitized concrete `EventSub` failure beside its stable error class
  and classifies a missed keepalive deadline as `keepalive-timeout` instead of
  conflating normal liveness recovery with a rejected protocol payload.
- Bounds the first `EventSub` Welcome frame to 15 seconds and the complete
  connect/Welcome/subscription-setup attempt to four minutes. Each retry marks
  supervision activity without clearing degraded health, and sanitized timeout
  classes now distinguish connect, Welcome, full setup, subscription creation,
  subscription listing, and established keepalive stages.
- Reports a partially failed context-refresh cycle to task health only after
  all bounded child refreshes finish. Successful sibling updates remain
  applied, and the successful-refresh counter advances only for an entirely
  successful cycle.
- Uses a ten-minute live streak-priority budget derived from the current
  production sample's seven-minute p90 plus a bounded three-minute margin.
  The documented 30-minute inter-broadcast rule, one promotion per broadcast,
  campaign pinning, slot release, and fair-rotation ceiling remain unchanged.
- Restores prediction stealth amount variation as one application-selected
  integer offset in `1..=5`. The pure decision path accepts the offset as an
  input so tests remain deterministic, and minimum, balance, maximum, and
  top-predictor bounds remain enforced. This is amount variation, not an
  anti-detection guarantee.
- Selects the lowest-bandwidth explicitly playable HLS video variant and the
  newest complete valid media segment from playlist structure. The full media
  playlist is validated before returning, so malformed trailing segment state
  cannot hide behind an earlier valid entry. Relative URL resolution and
  public-HTTPS endpoint validation remain mandatory.
- Rejects unknown top-level and fixed nested configuration keys with their
  exact JSON paths after recognized legacy migrations run. Dynamic streamer
  login keys remain valid, failures do not rewrite the source file, and the Go
  `watch_streak_warm_start_cache` flag is migrated away because Rust manages
  its bounded streak cache internally. The former `betting.make_predictions`
  wrapper is migrated to the canonical `betting(make_predictions)` flag;
  matching duplicates are removed while conflicts and malformed wrappers fail
  without write-back. The old `watch_streams=true` marker is removed because
  running the miner already means watching; `false` and non-boolean values are
  rejected rather than silently changing operator intent.
- Keeps playback priming uncached after measuring the roughly 20-second
  selected-channel cadence and pinning the four-request preflight contract;
  local request-count savings alone did not prove credited-reward equivalence.
- Refreshes Twitch's retired `PlaybackAccessToken` persisted hash and sends the
  verified full read-only query in the same request. This restores playback
  priming immediately and keeps future hash retirement from stopping WATCH
  while Twitch continues to accept raw queries; strict task health still
  exposes schema or endpoint failures.
- Decodes the primary `spade_url` as a JSON string while accepting harmless
  whitespace and escaping. Missing or malformed primary shapes fail clearly;
  no alternate extraction chain is added.
- Stops stale, zero, or backward wall-clock gaps from changing confirmed watch
  progress. The accepted interval is bounded by two worst-case two-slot
  scheduler passes; longer gaps move the anchor without crediting or erasing
  points already confirmed.
- Documents that Python pickle cookie jars are never inspected or converted.
  Operators migrate safely through Rust device login and preserve the old
  secret file as a private backup outside the active data mount.
- Holds the spade endpoint to the same origin rules as playback. The URL is
  extracted from an unconstrained field inside Twitch's settings script and the
  minute-watched payload carries account identifiers, so it must now parse as a
  public HTTPS origin (or an explicitly injected loopback HTTP test endpoint)
  before any request is sent.
- Ignores `EventSub` message types and subscription types this build does not
  model, rather than treating them as protocol violations. An additive Twitch
  change previously dropped the socket, and because each reconnect re-derives
  capacity from the still-listed subscriptions of the dropped session, it could
  degrade into progressively smaller subscription sets. Payloads for
  subscription types the miner does act on still fail closed.
- Re-derives the active `EventSub` subscription count from Twitch after a
  session reconnect instead of reporting the previous session's numbers, and
  marks the resulting report verified.
- Decodes each `EventSub` frame once through a shared path, removing the
  duplicated text/binary handling in the welcome and listen loops, and parses
  each notification once instead of validating it twice.
- Classifies watch-selection metadata refresh failures as `metadata-refresh`
  on the `minute` task instead of leaving them as unclassified warnings, so a
  failing stream-info read stays visible to health and warning classification
  after the refresh moved out of the per-tick send path.
- Bounds a streak promotion to the broadcast that earned it. The record is
  released only by a different broadcast, never by a channel dropping out of
  the eligible set for a pass, and fair rotation reclaims the pass once
  promotions have deferred it for two rotation windows.
- Refreshes stream metadata inline once when the batched refresh has not landed
  or is older than five minutes, so a single failed refresh no longer fails
  every watch tick for that channel and no watch event is sent against
  metadata that may no longer describe the broadcast. Presence changes are
  detected by the batched refresh and the event transports rather than by every
  watch tick.
- Drops the unread `Stream.tags` field and builds the minute-watched payload
  directly from the runtime stream record.
- Resets credited watch progress through the runtime actor when a channel loses
  a watch slot, and gives a newly eligible streak channel at most one bounded
  promotion per broadcast and 15-minute rotation window. Fair rotation and
  Drop-campaign pinning remain intact.
- Enforces Twitch's documented 30-minute break before prioritizing a restarted
  stream for streak recovery, and reuses the refreshed stream snapshot for
  minute-watch payloads instead of issuing a second stream-info request on
  every watch tick.
- Makes prediction ties select the first outcome, matching the Go and Python
  parents, and continues a Drop claim batch after an individual mutation
  fails while retaining one aggregate task failure.
- Encrypts IRC authentication and chat traffic with certificate-verified TLS
  on port 6697. There is no plaintext or certificate-bypass fallback.
- Removes unused raw Twitch client facades and the empty updater directory,
  and corrects the persisted-operation and parity documentation.
- Decomposes EventSub connection handling, deterministic subscription planning,
  and protocol normalization; separates Twitch typed-response validation from
  HTTP execution and config setting composition from persistence/migration.
  Large private unit suites now live outside production source trees without
  exposing test hooks.
- Documents crate and public-interface invariants, shares one cohesive runtime
  effect context between EventSub and PubSub orchestration, and adds a
  dependency-free CI architecture gate for crate directions, transport-free
  domain logic, and production/test source separation. Consolidates duplicate
  container deployment guidance into the maintained operator and container
  guides.
- Matches channel-level Drop campaign IDs to typed inventory progress so a fully
  claimed campaign releases its watch pin instead of suppressing Twitch's spare
  points slot. New, incomplete, and temporarily unknown campaigns remain
  eligible.
- Replaces floating-point bet sizing with exact integer arithmetic, removes
  broad cast lint suppressions, and preserves integer prediction ordering above
  `f64` precision. Boundary tests cover extreme balances, percentages, and
  progress formatting.
- Adds reproducible Go/Rust and actor queue-capacity measurements. The measured
  queue differences are noise-scale, so the bounded capacity remains 64; the
  two-layer `scratch` runtime image is already near-minimal.
- Removes foreign console/avatar branding and stale internal review dumps while
  preserving license attribution. GitHub Actions now use Node 24-capable pins,
  secret scanning uses a checksum-verified native Gitleaks binary, and
  multiarch digest collection uses the native authenticated artifact API.
- Runs the guarded release canary only after a normal stop of the rollback
  service, preventing a fully utilized EventSub cost budget from rejecting the
  second session. Canary and deployment failures restore and verify rollback.
- Mines every eligible live channel through fair 15-minute turns in Twitch's two
  creditable watch slots. This preserves the platform's normal points/bonus rate
  while avoiding permanent priority starvation. An eligible Drop campaign now
  preempts immediately and pins its highest-ranked channel until completion or
  ineligibility. With `watch_one_stream_when_drops_active=false`, the second slot
  continues fair non-campaign rotation; when enabled, the existing explicit
  one-channel Drop policy remains unchanged.
- Restores the Python parent's live-playback preflight before minute-watch
  heartbeats: a typed read-only playback token, lowest-quality HLS playlist, and
  media-segment HEAD request. Direct Spade requests remain fail-closed when the
  playback chain is unavailable instead of reporting uncredited success.
- Retries read-only GQL requests when Twitch returns the observed HTTP-200
  envelope containing only fixed `service error` entries. Unknown or mixed GQL
  errors still fail closed, and mutations remain single-attempt.
- Keeps saved-session validation inside the process across transient network,
  rate-limit, and Twitch server failures with capped interruptible backoff, and
  separates task activity from task success so active recovery is reported as
  degraded without creating a container restart storm. Definitive auth
  rejection still enters device reauthorization, contract failures remain
  fail-closed, and silent or exited tasks remain fatal to supervision.
- Adds a versioned, bounded private streak cache, deterministic longest/expiring
  streak priorities, and opt-in 23.5-hour offline VOD/clip streak recovery with
  exact broadcast matching, live preemption, sanitized progress, and typed
  milestone confirmation. Archived-video edges with an unavailable null node
  are ignored individually, while every present node remains strictly typed.
- Adds periodic typed drop-progress console lines without additional inventory
  requests or raw campaign/drop identifiers.

- Refreshes the pinned GitHub Actions used for checkout, Rust, Go, artifacts,
  metadata, security scanning, and multi-architecture builds, and updates
  `regex`, `chrono`, `tokio`, `clap`, and `tokio-tungstenite`. These
  maintenance updates do not change the configuration schema.
- Recovers a tracked channel rename during a running session by resolving the
  current login from its stable channel ID, preserving the session's initial
  balance, retrying the watch request with the new identity, and temporarily
  releasing a slot when identity recovery cannot be completed safely.
- Replaces blanket short-restart streak suppression with explicit resolved
  state carryover across repeated sub-30-minute stream segments, uses a measured
  15-minute streak budget, and removes the unnecessary 30-second online delay.
- Separates drop farming from reward claiming, migrates legacy `claim_drops`
  choices without changing their effective behavior, optionally limits the
  watch set to one verified active campaign, and removes same-game watcher
  diversification that unnecessarily reduced channel-point throughput.
- Restores the independently supervised PubSub `/v1` compatibility transport
  for viewer prediction discovery/results, immediate points and bonus events,
  moments, raid IDs, and community goals while retaining EventSub as the
  preferred presence source.
- Adds per-streamer EventSub capacity/source reporting, bounded presence polling
  for overflow or outages, typed subscription create/list diagnostics, and
  per-topic-class PubSub LISTEN/message/reconnect health. Broadcaster EventSub
  predictions are selected only for the authenticated user's own channel when
  the validated token has a prediction read/manage scope; planning accounts for
  Twitch's current returned cost before creating any subscription. Create and
  list responses use their distinct documented pagination shapes.
- Adds bounded cross-transport mutation/prediction deduplication, a read-only
  dual-transport canary handshake, 2026 `stream.offline` fixture coverage, and
  normalized source-policy/capacity/batching parity vectors.
- Updates the pinned Go baseline to `91f00698314d`, adds its global
  `claim_moments` setting, and uses the same typed read-only `RewardList`
  contract to reconcile a completed watch streak on a still-live stream.
- Retains the 128 most recent prediction discovery IDs after active state is
  removed so bounded replays cannot schedule another mutation attempt.
- Validates viewer prediction IDs and result types, supports both observed
  prediction outcome counter shapes, and lets a late viewer result refine the
  final report without emitting a duplicate settlement notification.
- Keeps PubSub prediction updates connected through Twitch's intermediate
  `RESOLVE_PENDING` and `CANCEL_PENDING` states while restricting financial
  settlement to explicit terminal states.
- Routes periodic bonus discovery through the runtime's bounded claim-ID
  deduplication, preventing a context refresh and PubSub from submitting the
  same claim twice, and avoids replacing a fresh reward balance with a stale
  post-claim context response.
- Restores Python-style timestamp/level/operation log lines and adds a bounded,
  privacy-aware shutdown report with session metadata, completed prediction
  details, outcomes/results, and per-streamer point history.
- Adds task-aware runtime health checks, supervised task exit/panic handling,
  bounded reconnect backoff, and a privacy-safe support bundle.
- Counts fallback-presence health once per polling cycle rather than once per
  streamer, and starts device reauthorization only after a definitive saved-
  session rejection instead of after transient network/server failures.
- Keeps read-only canary mode free of directory/log writes and redacts IRC
  callback text plus local log paths when anonymized logging is enabled.
- Treats Twitch's null available-drops channel/list as an empty result, matching
  the Go miner while retaining strict campaign IDs for present entries.
- Restores the Python parent's campaign-aware `DROPS` watch priority: only a
  live, drop-farming-enabled channel with a validated active campaign is promoted,
  campaign state is invalidated on broadcast/game changes, and later configured
  priorities safely fill unused watch slots.
- Removes the dormant automatic updater and migrates/rejects legacy
  `auto_update` configuration safely.
- Adds atomic, backed-up config and cookie migration with a `--check-config`
  preview command.
- Adds build provenance, release-digest smoke tests, SBOM/provenance, pinned
  Actions, dependency/license/secret checks, coverage, and bounded parser
  fuzz-regression tests.
- Makes signed `v*` tags promote the already-built and canaried commit-SHA
  manifest instead of rebuilding it with fresh attestations. Release promotion
  verifies all platform revisions and attestations and fails unless the release
  tag resolves to the exact tested digest.
- Makes guarded deployment reject a healthy-looking stale status file from a
  prior same-revision session; acceptance now requires the current container's
  fresh session heartbeat plus complete task, EventSub, and PubSub recovery.
- Adds the read-only Twitch canary, protocol inventory, digest-pinned
  deployment/rollback instructions, migration guide, issue template, and
  contributor review checklist.

Release notes must identify the source revision, published image digest,
supported platforms, configuration migration impact, and rollback digest.
