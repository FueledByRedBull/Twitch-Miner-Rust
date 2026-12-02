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
- GQL, page and playlist limits count decompressed bytes, so a small compressed
  body cannot expand past them. Auth and Helix reads had no limit before and
  still have none.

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
