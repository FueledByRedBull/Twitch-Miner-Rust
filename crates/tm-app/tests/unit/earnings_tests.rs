use super::*;

use std::fs;

// 2026-11-01T00:00:00Z, 2026-11-02T00:00:00Z and noon on the 2nd.
const NOV_1: u64 = 1_793_491_200;
const NOV_2: u64 = 1_793_577_600;
const NOW: u64 = 1_793_620_800;
const HOUR: u64 = 3_600;

fn reward(ts: u64, login: &str, reason: &str, points: i64) -> LedgerRecord {
    LedgerRecord::new(ts, "id", login, reason, points, None, None)
}

fn write_month(dir: &Path, month: &str, records: &[LedgerRecord], tail: &str) {
    fs::create_dir_all(dir.join(crate::ledger::LEDGER_DIR)).unwrap();
    let mut text = String::new();
    for record in records {
        text.push_str(&serde_json::to_string(record).unwrap());
        text.push('\n');
    }
    text.push_str(tail);
    fs::write(
        dir.join(crate::ledger::LEDGER_DIR)
            .join(format!("{month}.jsonl")),
        text,
    )
    .unwrap();
}

fn fixture() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write_month(
        dir.path(),
        "2026-10",
        &[reward(NOV_1 - HOUR, "alice", "WATCH", 10)],
        "",
    );
    write_month(
        dir.path(),
        "2026-11",
        &[
            reward(NOV_1 + HOUR, "alice", "WATCH", 10),
            reward(NOV_1 + 2 * HOUR, "bob", "CLAIM", 50),
            reward(NOV_2 + HOUR, "alice", "WATCH", 10),
            reward(NOV_2 + 2 * HOUR, "alice", "WATCH_STREAK", 300),
            reward(NOV_2 + 3 * HOUR, "bob", "WATCH", 10),
        ],
        "",
    );
    dir
}

fn rows(summary: &EarningsSummary) -> Vec<(&str, i64, u64)> {
    summary
        .rows
        .iter()
        .map(|row| (row.key.as_str(), row.points, row.rewards))
        .collect()
}

#[test]
fn groups_by_utc_day_oldest_first() {
    let dir = fixture();
    let summary = summarize(dir.path(), NOV_1 - 2 * HOUR, NOW, EarningsGrouping::Day).unwrap();
    assert_eq!(summary.total_points, 390);
    assert_eq!(summary.rewards, 6);
    assert_eq!(
        rows(&summary),
        vec![
            ("2026-10-31", 10, 1),
            ("2026-11-01", 60, 2),
            ("2026-11-02", 320, 3),
        ]
    );
}

#[test]
fn groups_by_channel_best_first() {
    let dir = fixture();
    let summary = summarize(dir.path(), NOV_1, NOW, EarningsGrouping::Channel).unwrap();
    assert_eq!(rows(&summary), vec![("alice", 320, 3), ("bob", 60, 2)]);
}

#[test]
fn groups_by_reason_best_first() {
    let dir = fixture();
    let summary = summarize(dir.path(), NOV_1, NOW, EarningsGrouping::Reason).unwrap();
    assert_eq!(
        rows(&summary),
        vec![("WATCH_STREAK", 300, 1), ("CLAIM", 50, 1), ("WATCH", 30, 3)]
    );
}

#[test]
fn window_excludes_older_rewards_and_ranks_ties_by_name() {
    let dir = tempfile::tempdir().unwrap();
    write_month(
        dir.path(),
        "2026-11",
        &[
            reward(NOV_2, "zed", "WATCH", 10),
            reward(NOV_2 + 1, "amy", "WATCH", 10),
            reward(NOV_1, "old", "WATCH", 999),
        ],
        "",
    );
    let summary = summarize(dir.path(), NOV_2, NOW, EarningsGrouping::Channel).unwrap();
    assert_eq!(rows(&summary), vec![("amy", 10, 1), ("zed", 10, 1)]);
}

#[test]
fn torn_last_line_is_reported_not_fatal() {
    let dir = tempfile::tempdir().unwrap();
    write_month(
        dir.path(),
        "2026-11",
        &[reward(NOV_2 + HOUR, "alice", "WATCH", 10)],
        "{\"v\":1,\"ts\":1793",
    );
    let text = earnings_output(dir.path(), NOW, 1, EarningsGrouping::Day, false).unwrap();
    assert!(text.contains("Total: 10 points from 1 rewards"), "{text}");
    assert!(
        text.contains("Skipped 1 unreadable ledger line(s)."),
        "{text}"
    );
}

#[test]
fn rate_runs_from_the_first_reward_in_the_window() {
    let dir = fixture();
    // 320 points over the 12 hours from the first reward on Nov 2 01:00 to noon.
    let summary = summarize(dir.path(), NOV_2, NOW, EarningsGrouping::Day).unwrap();
    assert_eq!(summary.first_reward, Some(NOV_2 + HOUR));
    let expected = 320.0 * 3_600.0 / f64::from(u32::try_from(NOW - (NOV_2 + HOUR)).unwrap());
    assert!((summary.points_per_hour() - expected).abs() < 1e-9);

    let empty = summarize(dir.path(), NOW, NOW + 10, EarningsGrouping::Day).unwrap();
    assert!(empty.points_per_hour().abs() < f64::EPSILON);
}

#[test]
fn text_and_json_output_cover_each_mode() {
    let dir = fixture();
    let text = earnings_output(dir.path(), NOW, 1, EarningsGrouping::Reason, false).unwrap();
    assert!(text.contains("Earnings for the last 1 day(s), up to 2026-11-02 UTC"));
    assert!(text.contains("Total: 320 points from 3 rewards"), "{text}");
    assert!(text.contains("By reason:"));
    assert!(text.contains("WATCH_STREAK"));

    let json = earnings_output(dir.path(), NOW, 1, EarningsGrouping::Channel, true).unwrap();
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(value["by"], "channel");
    assert_eq!(value["days"], 1);
    assert_eq!(value["total_points"], 320);
    assert_eq!(value["rows"][0]["key"], "alice");
    assert_eq!(value["rows"][0]["points"], 310);
    assert_eq!(value["to_unix"], NOW + 1);

    let none = earnings_output(
        dir.path(),
        NOW + 40 * 86_400,
        1,
        EarningsGrouping::Day,
        false,
    )
    .unwrap();
    assert!(none.contains("No rewards recorded in this period."));
}

#[test]
fn tracker_reports_session_today_and_ledger_health() {
    let tracker = EarningsTracker::default();
    tracker.configure(Some(Timezone::UTC), DayTotal::default());
    tracker.note_reward(&reward(NOV_2 + HOUR, "alice", "WATCH", 10));
    tracker.note_reward(&reward(NOV_2 + 2 * HOUR, "alice", "CLAIM", 50));
    tracker.note_dropped(2);
    tracker.note_write_failures(1);
    tracker.set_alarms(true, false);

    let status = tracker.status(NOV_2 + 3 * HOUR);
    assert_eq!(status.session_points, Some(60));
    assert_eq!(status.today_points, Some(60));
    assert_eq!(status.ledger_dropped_writes, 3);
    assert_eq!(status.ledger_write_failures, 1);
    assert!(status.earnings_stall && !status.drops_stall);

    // The next UTC day starts a new "today"; the session total keeps counting.
    tracker.note_reward(&reward(NOV_2 + 24 * HOUR + 5, "alice", "WATCH", 10));
    let status = tracker.status(NOV_2 + 24 * HOUR + 10);
    assert_eq!(status.session_points, Some(70));
    assert_eq!(status.today_points, Some(10));
    assert_eq!(tracker.status(NOV_2 + HOUR).today_points, Some(0));

    let redacted = status.without_points();
    assert_eq!(redacted.session_points, None);
    assert_eq!(redacted.today_points, None);
    assert_eq!(redacted.ledger_dropped_writes, 3);
}

#[test]
fn tracker_keeps_only_watch_and_claim_in_the_recent_window() {
    let tracker = EarningsTracker::default();
    tracker.configure(Some(Timezone::UTC), DayTotal::default());
    tracker.note_reward(&reward(NOV_2, "alice", "WATCH", 10));
    tracker.note_reward(&reward(NOV_2 + 60, "alice", "CLAIM", 50));
    tracker.note_reward(&reward(NOV_2 + 120, "alice", "WATCH_STREAK", 300));
    assert_eq!(tracker.watch_claim_points_since(NOV_2), 60);
    assert_eq!(tracker.watch_claim_points_since(NOV_2 + 61), 0);
    // Rewards older than the retention window are forgotten.
    tracker.note_reward(&reward(NOV_2 + 4 * HOUR, "alice", "WATCH", 10));
    assert_eq!(tracker.watch_claim_points_since(0), 10);
}

#[test]
fn status_without_an_earnings_block_still_loads() {
    let status: EarningsStatus = serde_json::from_str("{}").unwrap();
    assert_eq!(status, EarningsStatus::default());
}

#[test]
fn earnings_series_buckets_one_hour_and_categorizes_reasons() {
    let dir = tempfile::tempdir().unwrap();
    // 2026-11-02T12:23:45Z -> last 10m bucket starts at 12:20:00Z, first at 11:30:00Z.
    let now = NOW + 23 * 60 + 45;
    let first_bucket = NOV_2 + 11 * HOUR + 30 * 60;
    write_month(
        dir.path(),
        "2026-11",
        &[
            reward(first_bucket - 1, "alice", "WATCH", 999),
            reward(first_bucket, "alice", "WATCH", 10),
            reward(first_bucket + 600, "alice", "CLAIM", 50),
            reward(first_bucket + 600 + 30, "alice", "MOMENT", 25),
            reward(first_bucket + 600 + 60, "alice", "COMMUNITY_GOAL", 40),
            reward(first_bucket + 2 * 600, "alice", "WATCH_STREAK", 300),
            reward(first_bucket + 2 * 600 + 10, "alice", "STREAK", 150),
            reward(first_bucket + 3 * 600, "bob", "RAID", 250),
            reward(first_bucket + 4 * 600, "bob", "BONUS_OTHER", 15),
            reward(now, "alice", "WATCH", 20),
        ],
        "",
    );

    let series = earnings_series(dir.path(), "1h", now).unwrap();
    assert_eq!(series.range, "1h");
    assert_eq!(series.bucket_seconds, 600);
    assert_eq!(series.from_unix, first_bucket);
    assert_eq!(series.to_unix, now + 1);
    assert_eq!(series.buckets.len(), 6);
    assert!(series
        .buckets
        .windows(2)
        .all(|pair| pair[1].ts_unix - pair[0].ts_unix == series.bucket_seconds));
    assert_eq!(
        series
            .buckets
            .iter()
            .map(|b| b.label.as_str())
            .collect::<Vec<_>>(),
        vec!["11:30", "11:40", "11:50", "12:00", "12:10", "12:20"]
    );
    assert_eq!(series.buckets[0].watch, 10);
    assert_eq!(series.buckets[0].total, 10);
    assert_eq!(series.buckets[1].claim, 115);
    assert_eq!(series.buckets[1].total, 115);
    assert_eq!(series.buckets[2].streak, 450);
    assert_eq!(series.buckets[2].total, 450);
    assert_eq!(series.buckets[3].raid, 250);
    assert_eq!(series.buckets[4].other, 15);
    assert_eq!(series.buckets[5].watch, 20);
    assert_eq!(series.total_points, 860);
    assert_eq!(series.peak_bucket, 450);
    assert_eq!(series.skipped_lines, 0);
    let expected_rate = 860.0 * 3_600.0 / f64::from(u32::try_from(now + 1 - first_bucket).unwrap());
    assert!((series.points_per_hour - expected_rate).abs() < 1e-9);
}

#[test]
fn earnings_series_supports_24h_7d_and_30d_ranges_and_skips_corrupt_lines() {
    let dir = fixture();
    // Add a torn line to 2026-11 so skipped_lines is exercised too.
    let nov_path = dir
        .path()
        .join(crate::ledger::LEDGER_DIR)
        .join("2026-11.jsonl");
    let mut existing = fs::read_to_string(&nov_path).unwrap();
    existing.push_str("{corrupt-line\n");
    fs::write(&nov_path, existing).unwrap();

    // 24h ending at NOV_2 + 12h (2026-11-02T12:00:00Z): 12 x 2h buckets starting Nov 1 14:00Z.
    let s24 = earnings_series(dir.path(), "24h", NOW).unwrap();
    assert_eq!(s24.bucket_seconds, 7_200);
    assert_eq!(s24.buckets.len(), 12);
    assert!(s24
        .buckets
        .windows(2)
        .all(|pair| pair[1].ts_unix - pair[0].ts_unix == s24.bucket_seconds));
    assert_eq!(s24.buckets[0].label, "14:00");
    assert_eq!(s24.buckets[11].label, "12:00");
    assert_eq!(s24.total_points, 320);
    assert_eq!(s24.skipped_lines, 1);

    // 7d ending on Monday 2026-11-02: Tue..Mon across 2026-10 and 2026-11.
    let s7 = earnings_series(dir.path(), "7d", NOW).unwrap();
    assert_eq!(s7.bucket_seconds, 86_400);
    assert_eq!(s7.buckets.len(), 7);
    assert!(s7
        .buckets
        .windows(2)
        .all(|pair| pair[1].ts_unix - pair[0].ts_unix == s7.bucket_seconds));
    assert_eq!(
        s7.buckets
            .iter()
            .map(|b| b.label.as_str())
            .collect::<Vec<_>>(),
        vec!["Tue", "Wed", "Thu", "Fri", "Sat", "Sun", "Mon"]
    );
    assert_eq!(s7.total_points, 390);
    assert_eq!(s7.buckets[4].total, 10); // Sat Oct 31
    assert_eq!(s7.buckets[5].total, 60); // Sun Nov 01
    assert_eq!(s7.buckets[6].total, 320); // Mon Nov 02

    // 30d: 15 x 2-day buckets labeled MM-DD.
    let s30 = earnings_series(dir.path(), "30d", NOW).unwrap();
    assert_eq!(s30.bucket_seconds, 172_800);
    assert_eq!(s30.buckets.len(), 15);
    assert!(s30
        .buckets
        .windows(2)
        .all(|pair| pair[1].ts_unix - pair[0].ts_unix == s30.bucket_seconds));
    assert_eq!(s30.buckets[14].label.len(), 5);
    assert_eq!(s30.total_points, 390);
}

#[test]
fn earnings_series_exposes_bucket_seconds_and_partial_tail_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let now_unix = NOW + 1_234;
    for (range, expected_secs) in [
        ("1h", 600_u64),
        ("24h", 7_200_u64),
        ("7d", 86_400_u64),
        ("30d", 172_800_u64),
    ] {
        let series = earnings_series(dir.path(), range, now_unix).unwrap();
        assert_eq!(series.bucket_seconds, expected_secs);
        assert!(series
            .buckets
            .windows(2)
            .all(|pair| pair[1].ts_unix - pair[0].ts_unix == series.bucket_seconds));
        let last = series.buckets.last().unwrap();
        assert!(last.ts_unix <= series.to_unix - 1);
        assert!(series.to_unix - 1 < last.ts_unix + series.bucket_seconds);

        let json_str = serde_json::to_string(&series).unwrap();
        assert!(json_str.contains("\"bucket_seconds\""));
        let json_val: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        assert_eq!(json_val["bucket_seconds"], expected_secs);
    }
}

#[test]
fn earnings_series_handles_empty_ledger_and_rejects_unknown_range() {
    let dir = tempfile::tempdir().unwrap();
    let empty = earnings_series(dir.path(), "24h", NOW).unwrap();
    assert_eq!(empty.buckets.len(), 12);
    assert_eq!(empty.total_points, 0);
    assert_eq!(empty.peak_bucket, 0);
    assert!(empty.points_per_hour.abs() < f64::EPSILON);
    assert_eq!(empty.skipped_lines, 0);

    assert!(earnings_series(dir.path(), "90d", NOW).is_err());
}

#[test]
fn channel_points_24h_aggregates_lowercase_login_and_channel_id_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let window_start = NOW - 24 * HOUR;
    write_month(
        dir.path(),
        "2026-11",
        &[
            reward(window_start - 1, "Alice", "WATCH", 500),
            reward(window_start, "Alice", "WATCH", 10),
            reward(window_start + 60, "alice", "CLAIM", 50),
            LedgerRecord::new(NOW, "chan_999", "", "WATCH_STREAK", 300, None, None),
            reward(NOW + 1, "bob", "WATCH", 999),
        ],
        "",
    );

    let totals = channel_points_24h(dir.path(), NOW).unwrap();
    assert_eq!(totals.get("alice"), Some(&60));
    assert_eq!(totals.get("chan_999"), Some(&300));
    assert!(!totals.contains_key("bob"));
    assert_eq!(totals.len(), 2);
}
