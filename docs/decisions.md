# Decisions

Durable technical choices, the alternatives considered, and why. Replace an entry
when the decision changes.

## Response compression: gzip

Every HTTP client enables the `gzip` feature of `reqwest`, which decodes with
`flate2` and its pure-Rust `miniz_oxide` backend. The Drops inventory and channel
points responses are most of the miner's download and are repetitive JSON.

- Runner-up: `zstd`, which GQL also offers. It compressed a sample GQL answer
  slightly less than gzip and adds a C library to the static build. GQL does not
  offer `br`.
- Every response limit counts decompressed bytes, so a small compressed body
  cannot expand past it. Login, token and Helix answers share a 2 MiB limit in
  `tm-net`.

## Drops inventory reads: one per metadata interval

With Drops on, a metadata refresh pass reads the whole Drops inventory. When one
channel comes due, every online channel with metadata at least a minute old joins
that pass.

- Replaced: each channel refreshed only when it was two minutes old itself, so
  channels that started out of step cost up to one inventory read per pass.
- Runner-up: reuse an inventory answer for a while, which would judge Drop
  eligibility against older data.
- Trade-off: a Drop whose PubSub ready event is lost waits up to two minutes for
  its claim, where out-of-step channels could notice it on the next pass.

## Background tasks: no new supervised tasks by default

The runtime has 13 supervised tasks in default single-account mode. New periodic
work joins an existing task whose cadence fits (`integrity_helper` in
`session-watch`, `track_rewards` in `drop`) instead of adding a new task. The
one opt-in exception is `web-ui`, which is spawned only when `web_ui.enabled` is
true because an HTTP accept loop has no periodic host task.

- Why: each task adds a health timeout, a shutdown slot, a status row and an
  entry in the deploy script's readiness check, which pins task names.
- Runner-up: merging the low-frequency tasks (`session-watch`, `streak-cache`,
  `earnings-watch`) into one maintenance loop. Not done, because it changes the
  status output and deploy checks without changing what the miner does.

## Private atomic file I/O: zero-dependency `tm-fs` crate

`tm-fs` centralizes private (`0600` on Unix) atomic file replacement, private
append opens, and non-clobbering file creation (`write_private_new` using
`hard_link`) for `tm-auth`, `tm-config`, `tm-observability`, and `tm-app`.

- Replaced: seven separate atomic-write and permission helpers across four
  crates, where `runtime-status.json` previously used default permissions.
- Runner-up: placing file helpers in `tm-net` or `tm-domain`. Rejected to keep
  `tm-net` network-only and `tm-domain` pure.

## Session encryption: default-on with auto-generated `session.key`

When `TCPM_COOKIE_KEY_FILE` is unset and `TCPM_ALLOW_PLAINTEXT_SESSION=1` is not
set, the miner generates a private 256-bit `<work_dir>/session.key` after the
first validated startup and encrypts the session file and its `.bak` copy using
the existing AES-256-GCM format.

- Why: casual copies of `cookies/` alone are no longer plaintext, while the
  on-disk format stays compatible with 0.3.8+ (rolling back to 0.3.x works by
  pointing `TCPM_COOKIE_KEY_FILE` at `/data/session.key` or running
  `--decrypt-session`).
- Runner-up: keeping encryption strictly opt-in or pulling in OS keyring crates.
  External `TCPM_COOKIE_KEY_FILE` remains recommended for key/data separation
  and is still required if you want the key outside `/data`.

## Web UI: `hyper` 1.x server in `tm-web`, listener in `tm-net`

The opt-in local Web UI runs in a dedicated `tm-web` crate using `hyper`,
`hyper-util`, and `http-body-util` (already present in `Cargo.lock`), with TCP
binding isolated in `tm-net::bind_listener` and PBKDF2/HMAC auth in `tm-auth`.
Frontend assets are embedded vanilla HTML/CSS/JS with no build step and strict
CSP.

- Runner-up: `axum` + `tower-http` (adds dozens of transitive crates for eight
  routes) or a hand-rolled HTTP/1.1 parser (unnecessary parsing attack surface
  on an authenticated control plane).

## Client-Integrity renewal: opt-in external argv helper

`integrity_helper` executes a user-supplied absolute-path binary with direct
`Command::new` argv execution (never a shell), `env_clear()`, a 30 s timeout,
a 64 KiB stdout cap, and strict JSON validation (`token`, `expiration`).

- Why: Twitch's `Client-Integrity` attestation requires browser-side execution
  that does not belong inside a static `FROM scratch` Rust binary. Keeping it
  opt-in and external avoids shipping headless Chromium or reverse-engineered
  challenge scripts while giving operators a clean, bounded hook.

## Time zones: jiff

`tm-observability` uses `jiff` for log timestamps, the configured `timezone`, and
local day boundaries. The `tzdb-bundle-always` feature bundles the IANA database
into the binary, because the runtime image is built `FROM scratch` and has no
zoneinfo.

- Replaced: `chrono` and `chrono-tz`, which RustSec lists as unmaintained
  (RUSTSEC-2026-0543 and RUSTSEC-2026-0555) with no maintained release, so
  `cargo deny` failed on every pull request.
- Runner-up: `time`, which has no IANA zone support without another crate.
- Behavior differences: zone names are matched case-insensitively, and a time
  outside years -9999 to 9999 prints as `invalid-time` instead of panicking.
  An unknown system zone still falls back to UTC. A `TZ` variable set on the
  container now takes effect, because its name is looked up in the bundled
  database; before, the scratch image had no zoneinfo and used UTC.

## Web-first startup and in-UI Twitch Device Code login

When `web_ui.enabled` is true and `username` is blank or still set to the
placeholder, `tm-config` lets the process start and bring up the Web UI instead
of exiting during config validation. Operators then complete Twitch OAuth Device
Code login inside the UI, which discovers the account's normalized login from the
validation endpoint (`tm-auth::TwitchAuthClient::validate_token_identity`).
Deploying with `web_ui.enabled` still requires a CLI-generated
`web_ui.password_hash` (`--hash-web-password`).

- Why: self-hosted deployments can boot straight into an authenticated setup page
  without exposing an unauthenticated control plane on first launch.
- Runner-up: unauthenticated in-browser admin password setup on a fresh
  instance. Rejected because any client reaching the bound port before the
  operator could claim the dashboard.

## Single-account layout with atomic promotion to `accounts/<id>/`

Single-account installations keep their existing flat `<work_dir>/` layout
(`config.json`, `cookies/`, `session.key`, `ledger/`, and caches) and move into
`<work_dir>/accounts/<id>/` only when a second account is added via
`tm-config::promote_single_to_multi_account`. Promotion refuses symlinks, copies
state with atomic private writes before writing the per-account and root configs
(keeping `config.json.bak`), and removes the old root state copies only after
the updated root `config.json` is saved.

- Why: existing single-account volumes, backups, and rollbacks to earlier
  releases keep working unchanged until an operator adds a second account.
- Runner-up: always storing even a single account under `accounts/<id>/`. Not
  chosen because it breaks path compatibility for single-account setups that
  never add a second account.

## Web UI typography: embedded Latin-subset Geist and Geist Mono Variable WOFF2

`tm-web` embeds Latin-only `Geist` (`crates/tm-web/assets/geist-latin-var.woff2`,
29.1 KiB) and `Geist Mono` (`crates/tm-web/assets/geist-mono-latin-var.woff2`,
22.8 KiB) variable WOFF2 fonts under SIL OFL 1.1 (`GEIST-OFL.txt`) and serves
them same-origin at `/fonts/geist-latin-var.woff2` and
`/fonts/geist-mono-latin-var.woff2` with `ETag` and long-lived private caching.

- Why: gives both UI prose and tabular numeric telemetry, IDs, and logs matched
  optical metrics across Windows, Linux, and macOS in ~52.0 KiB total with zero
  external CDN requests, keeping `default-src 'self'` CSP intact and working
  offline on a Raspberry Pi.
- Runner-up: `Inter Variable` alone (47.1 KiB) paired with system monospace
  fallbacks (`Consolas` / `SF Mono` / `Liberation Mono`), which left monospace
  metrics mismatched across platforms.
