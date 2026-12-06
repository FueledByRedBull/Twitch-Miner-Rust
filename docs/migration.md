# Go/Python-to-Rust Data Migration

This guide covers migration from both the Go and Python miners. Rust can reuse
the supported Go configuration and cookie layouts in place; Python cookie jars
are intentionally kept outside the active Rust data directory and are not
auto-converted.

For behavior-level differences from Go, see the
[parity matrix](parity-matrix.md). The
[protocol inventory](protocol-inventory.md) is the normative source for live
Twitch operation, playback, and transport contracts, and every current setting
is described in the [configuration reference](configuration.md).

## Go-era settings

All Go-era operational fields remain accepted unless they were unsafe or had no
working Rust implementation:

| Field group | Rust handling |
| --- | --- |
| Username, streamers, follower/game/watch selection | Preserved. |
| Logging, emojis, timestamps, console username, privacy, Discord | Preserved. |
| Drops, moments (`claim_moments` globally and per streamer), community goals, chat presence, `disable_at_in_nickname` | Improved; global and per-streamer controls are preserved. |
| Raid observation and auto-join | Preserved. EventSub observes the raid lifecycle and PubSub supplies the legacy raid ID. |
| Prediction and per-streamer override settings | Preserved. |
| `password`, `disable_ssl_cert_verification`, `watch_queue_logging`, `auto_update`, `watch_streak_warm_start_cache`, `smart_logging`, `betting.make_predictions`, `watch_streams` | Migrated or rejected as listed below. |

## Proxies and environment variables

Before 0.3.8, some connections followed `HTTP_PROXY`, `HTTPS_PROXY` and
`ALL_PROXY` because the HTTP library reads them by default, while the
WebSockets and chat ignored them. Now no connection reads them: only the
`proxy` setting counts, and it carries every connection with no direct
fallback. If you routed the miner through a proxy with those variables (in a
Compose file or the container environment, for example), move the address into
`proxy` before upgrading, as `socks5h://host:port` or `http://host:port`.
Otherwise the miner connects directly. The details are in the
[configuration reference](configuration.md#network-and-proxy).

## Moving a data directory

The Rust miner can reuse the Go layout when its data directory is mounted at
`/data`, including a legacy host directory named `twitch-miner-go`. The name is
only a host path; it does not select the Go implementation.

Before changing containers, copy the data directory somewhere outside the
mount. Do not upload or commit the copy: it contains cookies.

```sh
docker run --rm -v /host/twitch-miner-go:/data:ro <image-digest> \
  --data-dir /data --check-config
```

`--check-config` validates and previews the migration without writing. A
normal Rust startup performs a versioned config migration only when necessary:

- it adds `config_schema_version`;
- it fills missing supported defaults;
- it initializes a missing `farm_drops` field from the legacy `claim_drops`
  value, including per-streamer overrides, and adds the default single-watcher
  campaign control;
- it removes a legacy `auto_update=false` field;
- it removes empty `password`, `disable_ssl_cert_verification=false`, and
  `watch_queue_logging` fields; unsafe or malformed legacy values are rejected;
- it removes the Go `watch_streak_warm_start_cache` boolean because Rust always
  manages its bounded streak cache internally;
- it removes the boolean `smart_logging` field, which had no effect in the
  Rust miner; a non-boolean value is rejected;
- it converts the former `betting.make_predictions` wrapper to the canonical
  `betting(make_predictions)` flag, removes matching duplicates, and rejects
  conflicting or malformed wrappers without writing; and
- it removes the earlier `watch_streams=true` marker because running the miner
  already means watching, while `false` and non-boolean values are rejected;
  and
- it writes `<config>.bak` before the atomic replacement.

`auto_update=true` is rejected and must be removed manually. A newer schema
version is also rejected rather than overwritten. After these recognized
migrations, unknown root keys and unknown keys inside fixed nested sections are
rejected with an exact `config.<path>` error so spelling mistakes cannot pass
`--check-config` silently. Streamer logins remain dynamic keys inside
`streamer_overrides`. Preview or validation failure never rewrites the source
file or creates a backup.

Cookie files are decoded from the current JSON map and legacy JSON record-list
shapes only; changed cookie files are atomically replaced and retain a `.bak`
copy of their previous content. The application never copies data out of the
configured directory.

Python cookie jars are outside that migration boundary. They are commonly
Python pickle files, and loading a pickle can execute code. The Rust miner does
not inspect or deserialize them and does not include a pickle runtime or parser.
When moving from the Python miner, preserve its cookie file unchanged as a
private backup outside the active Rust data mount, then complete Rust's device
login so it creates `data/cookies/<username>.json`. Do not auto-convert, rename,
or delete the old secret file. Keep both the old backup and the new JSON session
private; never upload or commit either one.

If a migration fails, stop the Rust container, restore the `config.json.bak`
or cookie `.bak` file in the mounted data directory, and restart the previous
digest. Preserve the backups until the new digest has passed the monitoring
window.

## Session encryption and rolling back to 0.3.x

Starting in 0.4.0, session files are encrypted by default with an auto-generated
`session.key` in the data directory (unless `TCPM_COOKIE_KEY_FILE` is set or
`TCPM_ALLOW_PLAINTEXT_SESSION=1` opts out). The AES-256-GCM format is unchanged
from 0.3.8:

- If you roll back immediately with `scripts/deploy-with-rollback.ps1`, the
  script restores the pre-upgrade data backup, so 0.3.x sees the original files.
- If you roll back manually days later to a 0.3.8–0.3.10 image without restoring
  an older backup, set `TCPM_COOKIE_KEY_FILE=/data/session.key` on the 0.3.x
  container so it can decrypt the existing session, or run
  `--decrypt-session` with 0.4.0 first.
