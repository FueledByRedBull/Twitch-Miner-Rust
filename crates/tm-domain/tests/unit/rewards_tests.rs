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
