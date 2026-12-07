use std::collections::BTreeSet;

use super::{
    diff_reward_snapshots, EarnedBadge, RewardChange, RewardGroupProgress, RewardProgressSnapshot,
};

fn group(campaign_id: &str, group_id: &str, current: i64, goal: i64) -> RewardGroupProgress {
    RewardGroupProgress {
        campaign_id: campaign_id.to_string(),
        group_id: group_id.to_string(),
        status: String::from("IN_PROGRESS"),
        current_minutes_watched: current,
        goal_minutes: goal,
    }
}

fn badge(set_id: &str, version: &str, title: &str) -> EarnedBadge {
    EarnedBadge {
        set_id: set_id.to_string(),
        version: version.to_string(),
        title: title.to_string(),
    }
}

#[test]
fn group_progress_computes_percent_and_quarter_safely() {
    let g = group("c1", "g1", 30, 60);
    assert_eq!(g.percent(), Some(50));
    assert_eq!(g.quarter(), Some(2));

    let over = group("c1", "g1", 90, 60);
    assert_eq!(over.percent(), Some(100));
    assert_eq!(over.quarter(), Some(4));

    let zero_goal = group("c1", "g1", 10, 0);
    assert_eq!(zero_goal.percent(), None);
    assert_eq!(zero_goal.quarter(), None);

    let negative = group("c1", "g1", -5, 60);
    assert_eq!(negative.percent(), Some(0));
    assert_eq!(negative.quarter(), Some(0));
}

#[test]
fn diff_detects_started_quarters_completed_and_badges() {
    let previous = RewardProgressSnapshot {
        in_progress: vec![group("c1", "g1", 10, 60)],
        completed_campaign_ids: BTreeSet::from([String::from("old")]),
        earned_badges: vec![badge("glitchcon", "1", "GlitchCon")],
    };
    let current = RewardProgressSnapshot {
        in_progress: vec![group("c1", "g1", 32, 60), group("c2", "g2", 0, 120)],
        completed_campaign_ids: BTreeSet::from([String::from("old"), String::from("c3")]),
        earned_badges: vec![
            badge("glitchcon", "1", "GlitchCon"),
            badge("summer-quest", "1", "Summer Quest"),
        ],
    };

    let changes = diff_reward_snapshots(&previous, &current);
    assert_eq!(
        changes,
        vec![
            RewardChange::QuestProgress {
                campaign_id: String::from("c1"),
                group_id: String::from("g1"),
                percent: 50,
            },
            RewardChange::QuestStarted {
                campaign_id: String::from("c2"),
                group_id: String::from("g2"),
            },
            RewardChange::QuestCompleted {
                campaign_id: String::from("c3"),
            },
            RewardChange::BadgeEarned {
                badge: badge("summer-quest", "1", "Summer Quest"),
            },
        ]
    );
}

#[test]
fn diff_does_not_repeat_unchanged_quarters_or_emit_100_percent_quarter() {
    let previous = RewardProgressSnapshot {
        in_progress: vec![group("c1", "g1", 46, 60)],
        ..RewardProgressSnapshot::default()
    };
    let current = RewardProgressSnapshot {
        in_progress: vec![group("c1", "g1", 60, 60)],
        ..RewardProgressSnapshot::default()
    };
    assert!(diff_reward_snapshots(&previous, &current).is_empty());
}

#[test]
fn active_reward_watch_targets_filter_unfinishable_sub_gated_and_completed() {
    use super::{active_reward_watch_targets, RewardCampaignSummary, RewardGroupGoal};
    use time::macros::datetime;

    let now = datetime!(2026-12-07 12:00 UTC);
    let mk_campaign =
        |id: &str, sitewide: bool, game: Option<&str>, ends_in_mins: i64, goal: i64, subs: i64| {
            RewardCampaignSummary {
                id: id.into(),
                name: id.into(),
                is_sitewide: sitewide,
                game_name: game.map(ToString::to_string),
                starts_at: Some(now - time::Duration::hours(1)),
                ends_at: Some(now + time::Duration::minutes(ends_in_mins)),
                groups: vec![RewardGroupGoal {
                    id: "g1".into(),
                    minute_watched_goal: goal,
                    subs_goal: subs,
                    reward_names: vec!["Badge".into()],
                }],
            }
        };

    let campaigns = vec![
        // Completed -> skipped
        mk_campaign("done", true, None, 120, 30, 0),
        // Sub-gated -> skipped
        mk_campaign("sub", true, None, 120, 30, 1),
        // Unfinishable (needs 60m, ends in 30m) -> skipped
        mk_campaign("impossible", false, Some("Valorant"), 30, 60, 0),
        // Feasible later deadline
        mk_campaign("later", true, None, 240, 30, 0),
        // Feasible earlier deadline (needs 45m, 15m already watched -> 30m left, ends in 60m)
        mk_campaign("urgent", false, Some("Apex Legends"), 60, 45, 0),
    ];
    let progress = RewardProgressSnapshot {
        in_progress: vec![group("urgent", "g1", 15, 45)],
        completed_campaign_ids: BTreeSet::from([String::from("done")]),
        earned_badges: Vec::new(),
    };

    let targets = active_reward_watch_targets(&campaigns, &progress, now);
    assert_eq!(targets.len(), 2);
    assert_eq!(targets[0].campaign_id, "urgent");
    assert_eq!(targets[0].remaining_minutes, 30);
    assert_eq!(targets[1].campaign_id, "later");
    assert_eq!(targets[1].remaining_minutes, 30);
}

#[test]
fn reward_watch_logins_steers_game_specific_only_and_never_locks_for_sitewide() {
    use super::{reward_watch_logins, RewardWatchTarget};
    use crate::{Game, Stream, Streamer};
    use time::macros::datetime;

    let now = datetime!(2026-12-07 12:00 UTC);
    let mk_streamer = |login: &str, game: &str, online: bool, discovered: bool| Streamer {
        username: login.into(),
        is_online: online,
        discovered,
        stream: Some(Stream {
            game: Some(Game::from_name(game)),
            ..Stream::default()
        }),
        ..Streamer::default()
    };

    let streamers = vec![
        mk_streamer("any_game", "Just Chatting", true, false),
        mk_streamer("discovered_apex", "Apex Legends", true, true),
        mk_streamer("excluded_game", "BlockedGame", true, false),
        mk_streamer("apex_streamer", "apex legends", true, false),
        mk_streamer("offline_apex", "Apex Legends", false, false),
    ];
    let sitewide_only = vec![RewardWatchTarget {
        campaign_id: "site".into(),
        is_sitewide: true,
        game_name: None,
        ends_at: Some(now + time::Duration::hours(2)),
        remaining_minutes: 15,
    }];
    assert!(
        reward_watch_logins(&streamers, &sitewide_only, &[], now).is_empty(),
        "sitewide quests already earn from any watched slot and must not pin one"
    );

    let mut targets = sitewide_only;
    targets.push(RewardWatchTarget {
        campaign_id: "apex".into(),
        is_sitewide: false,
        game_name: Some("Apex Legends".into()),
        ends_at: Some(now + time::Duration::hours(4)),
        remaining_minutes: 30,
    });

    let logins = reward_watch_logins(&streamers, &targets, &[String::from("blockedgame")], now);
    assert_eq!(logins, vec!["apex_streamer"]);
}
