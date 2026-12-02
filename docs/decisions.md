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

The runtime has 13 supervised tasks. New periodic work joins an existing task
whose cadence fits instead of adding a 14th.

- Why: each task adds a health timeout, a shutdown slot, a status row and an
  entry in the deploy script's readiness check, which pins task names.
- Runner-up: merging the low-frequency tasks (`session-watch`, `streak-cache`,
  `earnings-watch`) into one maintenance loop. Not done, because it changes the
  status output and deploy checks without changing what the miner does.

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
