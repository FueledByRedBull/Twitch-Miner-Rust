use super::{StreakCandidate, WatchRotation};
use std::collections::HashMap;
use tm_domain::ChannelScore;
use tm_runtime::RuntimeTime;

fn ts(seconds: u64) -> RuntimeTime {
    RuntimeTime::UNIX_EPOCH + std::time::Duration::from_secs(seconds)
}

fn logins(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

fn streak(login: &str, broadcast_id: &str) -> StreakCandidate {
    StreakCandidate {
        login: login.to_owned(),
        broadcast_id: broadcast_id.to_owned(),
    }
}

#[test]
fn fair_rotation_waits_only_for_nearby_credit_with_a_fixed_deadline() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let campaigns = logins(&["alpha"]);
    for (release, credit) in [(960, Some(950)), (1_020, None)] {
        let mut rotation = WatchRotation::default();
        let mut credits = HashMap::from([(String::from("bravo"), ts(660))]);
        let streaks = [streak("bravo", "broadcast-b")];
        rotation.select_with_progress(
            &eligible,
            &campaigns,
            &streaks,
            &credits,
            &HashMap::new(),
            ts(0),
        );
        for now in [900, 920] {
            assert_eq!(
                rotation.select_with_progress(
                    &eligible,
                    &campaigns,
                    &streaks,
                    &credits,
                    &HashMap::new(),
                    ts(now)
                ),
                logins(&["alpha", "bravo"])
            );
        }
        if let Some(credit) = credit {
            credits.insert(String::from("bravo"), ts(credit));
        }
        assert_eq!(
            rotation.select_with_progress(
                &eligible,
                &campaigns,
                &[],
                &credits,
                &HashMap::new(),
                ts(release)
            ),
            logins(&["alpha", "charlie"])
        );
        assert_eq!(rotation.selection_reason("charlie"), "fair-rotation");
        assert!(rotation.fair_hold.is_none());
    }
    for credit in [None, Some(100), Some(900), Some(901)] {
        let mut rotation = WatchRotation::default();
        let credits = credit
            .map(|at| (String::from("bravo"), ts(at)))
            .into_iter()
            .collect();
        rotation.select_with_progress(&eligible, &campaigns, &[], &credits, &HashMap::new(), ts(0));
        assert_eq!(
            rotation.select_with_progress(
                &eligible,
                &campaigns,
                &[],
                &credits,
                &HashMap::new(),
                ts(900)
            ),
            logins(&["alpha", "charlie"])
        );
    }
}

#[test]
fn credit_wait_never_delays_forced_changes_or_fairness_ceiling() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let campaigns = logins(&["alpha"]);
    for case in 0..6 {
        let mut rotation = WatchRotation::default();
        let mut credits = HashMap::from([(String::from("bravo"), ts(660))]);
        rotation.select_with_progress(&eligible, &campaigns, &[], &credits, &HashMap::new(), ts(0));
        rotation.select_with_progress(
            &eligible,
            &campaigns,
            &[],
            &credits,
            &HashMap::new(),
            ts(900),
        );
        let mut eligible = eligible.clone();
        let mut campaigns = campaigns.clone();
        let mut streaks = Vec::new();
        match case {
            0 => credits.clear(), // stale metadata, transport or request failure
            1 => eligible.retain(|login| login != "bravo"),
            2 => {
                assert!(rotation.defer_stalled("bravo"));
            }
            3 => campaigns = logins(&["charlie"]),
            4 => streaks.push(streak("delta", "broadcast-d")),
            _ => {}
        }
        let now = if case == 5 { 1_800 } else { 920 };
        let selected = rotation.select_with_progress(
            &eligible,
            &campaigns,
            &streaks,
            &credits,
            &HashMap::new(),
            ts(now),
        );
        assert_ne!(selected, logins(&["alpha", "bravo"]), "case {case}");
        assert!(rotation.fair_hold.is_none(), "case {case}");
    }
}

#[test]
fn fair_rotation_waits_for_the_outgoing_slot_credit() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();
    let mut credits = HashMap::from([
        (String::from("alpha"), ts(660)),
        (String::from("bravo"), ts(670)),
    ]);
    rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(0));
    assert_eq!(
        rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(900)),
        logins(&["alpha", "bravo"])
    );
    credits.insert(String::from("alpha"), ts(950));
    assert_eq!(
        rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(960)),
        logins(&["bravo", "charlie"])
    );
    credits.insert(String::from("bravo"), ts(970));
    assert_eq!(
        rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(980)),
        logins(&["bravo", "charlie"])
    );
}

#[test]
fn credit_wait_ignores_the_channel_retained_by_a_three_channel_rotation() {
    let eligible = logins(&["alpha", "bravo", "charlie"]);
    let mut rotation = WatchRotation::default();
    let mut credits = std::collections::HashMap::from([(String::from("alpha"), ts(660))]);
    rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(0));
    assert_eq!(
        rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(900)),
        logins(&["alpha", "bravo"])
    );
    credits.insert(String::from("alpha"), ts(950));
    assert_eq!(
        rotation.select_with_progress(&eligible, &[], &[], &credits, &HashMap::new(), ts(1_020)),
        logins(&["bravo", "charlie"])
    );
}

#[test]
fn rotates_one_spare_slot_every_fifteen_minutes() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta", "echo"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(899)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(900)),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(1_800)),
        logins(&["charlie", "delta"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(2_700)),
        logins(&["delta", "echo"])
    );
}

#[test]
fn fair_rotation_gets_a_full_turn_before_another_streak_promotion() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let campaigns = logins(&["alpha"]);
    let mut rotation = WatchRotation::default();
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &campaigns, &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &campaigns, &[], ts(900)),
        logins(&["alpha", "charlie"])
    );
    assert_eq!(rotation.selection_reason("charlie"), "fair-rotation");
    let candidates = [streak("delta", "broadcast-d")];
    for seconds in [920, 1_799] {
        assert_eq!(
            rotation.select_with_campaigns(&eligible, &campaigns, &candidates, ts(seconds)),
            logins(&["alpha", "charlie"])
        );
    }
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &campaigns, &candidates, ts(1_800)),
        logins(&["alpha", "delta"])
    );
    assert_eq!(rotation.selection_reason("delta"), "streak-promotion");
}

#[test]
fn eligibility_replacement_gets_a_full_turn_before_rotation_or_promotion() {
    for pinned in [false, true] {
        let mut rotation = WatchRotation::default();
        let old = logins(&["alpha", "bravo", "charlie", "delta", "echo"]);
        let new = logins(&["alpha", "charlie", "delta", "echo"]);
        let campaigns = if pinned {
            logins(&["alpha"])
        } else {
            Vec::new()
        };
        rotation.select_with_campaigns(&old, &campaigns, &[], ts(0));
        let selected = rotation.select_with_campaigns(&new, &campaigns, &[], ts(890));
        assert_eq!(selected, logins(&["alpha", "charlie"]));
        for now in [900, 1789] {
            assert_eq!(
                rotation.select_with_campaigns(&new, &campaigns, &[streak("echo", "e")], ts(now)),
                selected
            );
        }
        assert_ne!(
            rotation.select_with_campaigns(&new, &campaigns, &[], ts(1790)),
            selected
        );
    }
    let mut rotation = WatchRotation::default();
    let old = logins(&["alpha", "bravo", "charlie", "delta"]);
    let new = logins(&["alpha", "bravo", "charlie"]);
    rotation.select_with_campaigns(&old, &[], &[], ts(0));
    rotation.select_with_campaigns(&new, &[], &[], ts(890));
    assert_eq!(
        rotation.select_with_campaigns(&new, &[], &[], ts(900)),
        logins(&["bravo", "charlie"])
    );
}

#[test]
fn removes_ineligible_channels_and_refills_without_waiting() {
    let mut rotation = WatchRotation::default();
    assert_eq!(
        rotation.select_with_campaigns(&logins(&["alpha", "bravo", "charlie"]), &[], &[], ts(0),),
        logins(&["alpha", "bravo"])
    );

    assert_eq!(
        rotation.select_with_campaigns(&logins(&["bravo", "charlie"]), &[], &[], ts(30),),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&logins(&["bravo", "charlie", "delta"]), &[], &[], ts(929),),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&logins(&["bravo", "charlie", "delta"]), &[], &[], ts(930),),
        logins(&["charlie", "delta"])
    );
}

#[test]
fn returns_every_available_channel_when_at_or_below_the_limit() {
    let mut rotation = WatchRotation::default();
    assert_eq!(
        rotation.select_with_campaigns(&logins(&["alpha"]), &[], &[], ts(0)),
        logins(&["alpha"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&logins(&["alpha", "bravo"]), &[], &[], ts(1)),
        logins(&["alpha", "bravo"])
    );
    assert!(rotation
        .select_with_campaigns(&[], &[], &[], ts(2))
        .is_empty());
}

#[test]
fn campaign_preempts_immediately_and_keeps_the_other_slot_rotating() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta", "echo"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["delta"]), &[], ts(100)),
        logins(&["delta", "alpha"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["delta"]), &[], ts(999)),
        logins(&["delta", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["delta"]), &[], ts(1_000)),
        logins(&["delta", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(1_001)),
        logins(&["bravo", "charlie"])
    );
}

#[test]
fn campaign_change_preempts_the_previous_campaign() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["delta", "charlie"]), &[], ts(0),),
        logins(&["delta", "alpha"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["charlie"]), &[], ts(1)),
        logins(&["charlie", "alpha"])
    );
}

#[test]
fn competing_campaigns_fill_and_rotate_the_spare_slot() {
    let eligible = logins(&["alpha", "bravo", "charlie"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &eligible, &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &eligible, &[], ts(900)),
        logins(&["alpha", "charlie"])
    );
}

#[test]
fn campaign_fallback_keeps_rotated_order_between_polls() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &eligible, &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &eligible, &[], ts(900)),
        logins(&["alpha", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &eligible, &[], ts(920)),
        logins(&["alpha", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &eligible, &[], ts(1_800)),
        logins(&["alpha", "delta"])
    );
}

#[test]
fn campaign_pin_changes_do_not_reset_spare_fairness() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["alpha"]), &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["bravo"]), &[], ts(600)),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &logins(&["alpha"]), &[], ts(1_200)),
        logins(&["alpha", "delta"])
    );
}

#[test]
fn all_campaign_spares_eventually_receive_service() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta", "echo"]);
    let mut rotation = WatchRotation::default();
    let mut observed = std::collections::HashSet::new();

    for seconds in (0..=9_000).step_by(20) {
        let selected = rotation.select_with_campaigns(&eligible, &eligible, &[], ts(seconds));
        observed.extend(selected.into_iter().skip(1));
    }

    assert_eq!(
        observed,
        logins(&["bravo", "charlie", "delta", "echo"])
            .into_iter()
            .collect()
    );
}

#[test]
fn watchdog_replacement_gets_a_turn_even_when_fair_rotation_is_due() {
    for campaigns in [Vec::new(), logins(&["alpha"])] {
        let eligible = logins(&["alpha", "bravo", "charlie"]);
        let mut rotation = WatchRotation::default();
        rotation.select_with_campaigns(&eligible, &campaigns, &[], ts(0));
        assert!(rotation.defer_stalled("bravo"));
        for seconds in [900, 920, 1_799] {
            let selected = rotation.select_with_campaigns(&eligible, &campaigns, &[], ts(seconds));
            assert!(selected.contains(&String::from("charlie")));
            assert!(!selected.contains(&String::from("bravo")));
        }
        assert!(rotation
            .select_with_campaigns(&eligible, &campaigns, &[], ts(1_800))
            .contains(&String::from("bravo")));
    }
}

#[test]
fn watchdog_can_defer_one_stalled_spare_without_changing_campaign_priority() {
    let eligible = logins(&["alpha", "bravo", "charlie"]);
    let mut rotation = WatchRotation::default();
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert!(rotation.defer_stalled("alpha"));
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(1)),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(rotation.selection_reason("charlie"), "watchdog-switch");

    let mut campaign_rotation = WatchRotation::default();
    assert_eq!(
        campaign_rotation.select_with_campaigns(&eligible, &logins(&["alpha"]), &[], ts(0),),
        logins(&["alpha", "bravo"])
    );
    assert!(!campaign_rotation.defer_stalled("alpha"));
}

#[test]
fn newly_available_spare_slot_starts_at_the_front_of_the_queue() {
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&logins(&["delta"]), &logins(&["delta"]), &[], ts(0),),
        logins(&["delta"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &logins(&["alpha", "bravo", "delta"]),
            &logins(&["delta"]),
            &[],
            ts(1_000),
        ),
        logins(&["delta", "alpha"])
    );
}

#[test]
fn streak_candidates_get_one_bounded_jump_without_starving_rotation() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[streak("charlie", "broadcast-c")],
            ts(100),
        ),
        logins(&["charlie", "alpha"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[
                streak("charlie", "broadcast-c"),
                streak("bravo", "broadcast-b"),
            ],
            ts(101),
        ),
        logins(&["charlie", "alpha"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[
                streak("charlie", "broadcast-c"),
                streak("bravo", "broadcast-b"),
            ],
            ts(1_000),
        ),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[
                streak("charlie", "broadcast-c"),
                streak("bravo", "broadcast-b"),
            ],
            ts(1_900),
        ),
        logins(&["charlie", "alpha"])
    );
}

#[test]
fn eligibility_blip_does_not_return_a_second_jump_for_the_same_broadcast() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[streak("charlie", "broadcast-c")],
            ts(100),
        ),
        logins(&["charlie", "alpha"])
    );

    // charlie leaves the eligible set for one pass, then returns on the same
    // broadcast. Its promotion record must survive the gap.
    assert_eq!(
        rotation.select_with_campaigns(&logins(&["alpha", "bravo", "delta"]), &[], &[], ts(200)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[streak("charlie", "broadcast-c")],
            ts(1_100),
        ),
        logins(&["bravo", "delta"])
    );
}

#[test]
fn a_new_broadcast_releases_the_promotion_record() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &[], ts(0)),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[streak("charlie", "broadcast-c1")],
            ts(100),
        ),
        logins(&["charlie", "alpha"])
    );
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[streak("charlie", "broadcast-c1")],
            ts(1_000),
        ),
        logins(&["alpha", "bravo"])
    );

    // charlie starts a different broadcast, which releases the record and
    // makes it eligible for exactly one more jump.
    assert_eq!(
        rotation.select_with_campaigns(
            &eligible,
            &[],
            &[streak("charlie", "broadcast-c2")],
            ts(1_900),
        ),
        logins(&["charlie", "alpha"])
    );
}

#[test]
fn fair_rotation_wins_once_streak_promotions_defer_it_too_long() {
    let eligible = (0..17)
        .map(|index| format!("s{index:02}"))
        .collect::<Vec<_>>();
    let candidates = eligible
        .iter()
        .map(|login| streak(login, &format!("broadcast-{login}")))
        .collect::<Vec<_>>();
    let mut rotation = WatchRotation::default();

    // Every eligible channel wants a streak jump, so promotions keep
    // resetting the rotation clock.
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &candidates, ts(0)),
        logins(&["s02", "s00"])
    );
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &candidates, ts(900)),
        logins(&["s01", "s02"])
    );

    // At the deferral ceiling fair rotation takes the pass back from
    // promotion, so the queue keeps turning over at production scale.
    assert_eq!(
        rotation.select_with_campaigns(&eligible, &[], &candidates, ts(1_800)),
        logins(&["s02", "s00"])
    );
}

fn better() -> ChannelScore {
    ChannelScore {
        yield_tier: 1,
        ..ChannelScore::default()
    }
}

fn scores(better_logins: &[&str]) -> HashMap<String, ChannelScore> {
    better_logins
        .iter()
        .map(|login| ((*login).to_owned(), better()))
        .collect()
}

fn select(
    rotation: &mut WatchRotation,
    eligible: &[String],
    scores: &HashMap<String, ChannelScore>,
    seconds: u64,
) -> Vec<String> {
    rotation.select_with_progress(eligible, &[], &[], &HashMap::new(), scores, ts(seconds))
}

#[test]
fn a_higher_scoring_waiting_channel_enters_at_a_fair_rotation() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta", "echo"]);
    let scores = scores(&["echo"]);
    let mut rotation = WatchRotation::default();

    assert_eq!(
        select(&mut rotation, &eligible, &scores, 0),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(
        select(&mut rotation, &eligible, &scores, 900),
        logins(&["bravo", "echo"])
    );
    assert_eq!(rotation.selection_reason("echo"), "score-jump");
    assert_eq!(rotation.selection_reason("bravo"), "fair-rotation");
    // Everyone else kept their order, so charlie is next in line again.
    assert_eq!(
        select(&mut rotation, &eligible, &scores, 1_800),
        logins(&["echo", "charlie"])
    );
    assert_eq!(rotation.selection_reason("charlie"), "fair-rotation");
    assert_eq!(
        select(&mut rotation, &eligible, &scores, 2_700),
        logins(&["charlie", "delta"])
    );
}

#[test]
fn the_first_of_several_equally_best_waiting_channels_enters() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"]);
    let mut scores = scores(&["delta", "echo"]);
    let mut rotation = WatchRotation::default();
    select(&mut rotation, &eligible, &scores, 0);
    assert_eq!(
        select(&mut rotation, &eligible, &scores, 900),
        logins(&["bravo", "delta"])
    );

    // A strictly better channel further back wins over the first of the rest.
    let mut rotation = WatchRotation::default();
    scores.insert(
        String::from("foxtrot"),
        ChannelScore {
            drops: true,
            ..ChannelScore::default()
        },
    );
    select(&mut rotation, &eligible, &scores, 0);
    assert_eq!(
        select(&mut rotation, &eligible, &scores, 900),
        logins(&["bravo", "foxtrot"])
    );
}

#[test]
fn the_channel_that_just_left_does_not_jump_back_in() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let scores = scores(&["alpha"]);
    let mut rotation = WatchRotation::default();
    select(&mut rotation, &eligible, &scores, 0);

    assert_eq!(
        select(&mut rotation, &eligible, &scores, 900),
        logins(&["bravo", "charlie"])
    );
    assert_eq!(rotation.selection_reason("charlie"), "fair-rotation");
}

#[test]
fn equal_scores_and_an_empty_map_rotate_exactly_like_fifo() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"]);
    let equal = eligible
        .iter()
        .map(|login| (login.clone(), better()))
        .collect::<HashMap<_, _>>();
    for campaigns in [Vec::new(), logins(&["delta"])] {
        let mut plain = WatchRotation::default();
        let mut empty = WatchRotation::default();
        let mut tied = WatchRotation::default();
        for seconds in (0..=14_400).step_by(20) {
            let expected = plain.select_with_campaigns(&eligible, &campaigns, &[], ts(seconds));
            for (rotation, scores) in [(&mut empty, HashMap::new()), (&mut tied, equal.clone())] {
                let selected = rotation.select_with_progress(
                    &eligible,
                    &campaigns,
                    &[],
                    &HashMap::new(),
                    &scores,
                    ts(seconds),
                );
                assert_eq!(selected, expected, "{seconds}s");
                for login in &selected {
                    assert_eq!(
                        rotation.selection_reason(login),
                        plain.selection_reason(login),
                        "{seconds}s {login}"
                    );
                }
            }
        }
    }
}

#[test]
fn every_fourth_fair_rotation_is_plain_fifo_so_a_low_scorer_gets_a_turn() {
    let eligible = logins(&["a", "b", "c", "d", "e", "f", "g"]);
    // g is the only channel that never scores above the others.
    let scores = scores(&["c", "d", "e", "f"]);
    let mut rotation = WatchRotation::default();
    select(&mut rotation, &eligible, &scores, 0);

    let mut selections = Vec::new();
    for turn in 1..=8 {
        selections.push(select(&mut rotation, &eligible, &scores, turn * 900));
    }

    assert_eq!(
        selections[..7],
        [
            logins(&["b", "c"]),
            logins(&["c", "d"]),
            logins(&["d", "e"]),
            logins(&["e", "f"]),
            logins(&["f", "c"]),
            logins(&["c", "d"]),
            logins(&["d", "e"]),
        ]
    );
    assert_eq!(selections[7], logins(&["e", "g"]));
    assert_eq!(rotation.selection_reason("g"), "fair-rotation");
}

#[test]
fn a_low_scoring_channel_waits_a_bounded_number_of_rotations() {
    let names = (0..9).map(|index| format!("c{index}")).collect::<Vec<_>>();
    let scores = scores(&names[1..8].iter().map(String::as_str).collect::<Vec<_>>());
    let mut rotation = WatchRotation::default();
    select(&mut rotation, &names, &scores, 0);

    let mut waited = None;
    for turn in 1..=40 {
        if select(&mut rotation, &names, &scores, turn * 900).contains(&names[8]) {
            waited = Some(turn);
            break;
        }
    }

    // At worst one FIFO step in four moves it forward.
    assert!(waited.is_some_and(|turn| turn <= 36));
}

#[test]
fn holding_for_a_credit_wins_over_any_score() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let campaigns = logins(&["alpha"]);
    let scores = scores(&["delta"]);
    let mut credits = HashMap::from([(String::from("bravo"), ts(660))]);
    let mut rotation = WatchRotation::default();
    let mut select = |credits: &HashMap<String, RuntimeTime>, seconds| {
        rotation.select_with_progress(&eligible, &campaigns, &[], credits, &scores, ts(seconds))
    };

    select(&credits, 0);
    for seconds in [900, 920] {
        assert_eq!(select(&credits, seconds), logins(&["alpha", "bravo"]));
    }
    credits.insert(String::from("bravo"), ts(950));
    assert_eq!(select(&credits, 960), logins(&["alpha", "delta"]));
    assert_eq!(rotation.selection_reason("delta"), "score-jump");
}

#[test]
fn scores_never_change_the_campaign_pin_or_a_streak_promotion() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let scores = scores(&["bravo", "charlie", "delta"]);

    let mut pinned = WatchRotation::default();
    let selected = pinned.select_with_progress(
        &eligible,
        &logins(&["alpha"]),
        &[],
        &HashMap::new(),
        &scores,
        ts(0),
    );
    assert_eq!(selected, logins(&["alpha", "bravo"]));
    assert_eq!(pinned.selection_reason("alpha"), "campaign-priority");
    let selected = pinned.select_with_progress(
        &eligible,
        &logins(&["alpha"]),
        &[],
        &HashMap::new(),
        &scores,
        ts(900),
    );
    assert_eq!(selected[0], "alpha");
    assert_eq!(pinned.selection_reason("alpha"), "campaign-priority");

    let mut promoted = WatchRotation::default();
    select(&mut promoted, &eligible, &scores, 0);
    let selected = promoted.select_with_progress(
        &eligible,
        &[],
        &[streak("charlie", "broadcast-c")],
        &HashMap::new(),
        &self::scores(&["delta"]),
        ts(100),
    );
    assert_eq!(selected, logins(&["charlie", "alpha"]));
    assert_eq!(promoted.selection_reason("charlie"), "streak-promotion");
}

#[test]
fn reward_quest_steering_pins_when_no_drop_campaign_is_active_and_yields_to_drops() {
    let eligible = logins(&["alpha", "bravo", "charlie"]);
    let mut rotation = WatchRotation::default();

    // Without an active Drop campaign, reward_logins pins the priority slot.
    let selected = rotation.select_with_rewards(
        &eligible,
        &[],
        &logins(&["charlie"]),
        &[],
        &HashMap::new(),
        &HashMap::new(),
        ts(0),
    );
    assert_eq!(selected, logins(&["charlie", "alpha"]));
    assert_eq!(rotation.selection_reason("charlie"), "reward-quest");

    // Once a Drop campaign becomes active on "bravo", Drops take the primary pin.
    let selected = rotation.select_with_rewards(
        &eligible,
        &logins(&["bravo"]),
        &logins(&["charlie"]),
        &[],
        &HashMap::new(),
        &HashMap::new(),
        ts(60),
    );
    assert_eq!(selected[0], "bravo");
    assert_eq!(rotation.selection_reason("bravo"), "campaign-priority");
}

#[test]
fn manual_pins_both_slots_override_auto_selection_and_track_streaks() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let campaigns = logins(&["alpha"]);
    let streaks = [streak("charlie", "b-c"), streak("delta", "b-d")];
    let pins = [Some(String::from("delta")), Some(String::from("charlie"))];
    let mut rotation = WatchRotation::default();

    for seconds in [0, 900, 1_800] {
        let selected = rotation.select_with_manual_pins(
            &eligible,
            &campaigns,
            &[],
            &streaks,
            &HashMap::new(),
            &HashMap::new(),
            &pins,
            ts(seconds),
        );
        assert_eq!(selected, logins(&["delta", "charlie"]));
        assert_eq!(rotation.selection_reason("delta"), "manual-pin");
        assert_eq!(rotation.selection_reason("charlie"), "manual-pin");
    }
    assert_eq!(
        rotation.promoted_streak_broadcasts.get("charlie"),
        Some(&String::from("b-c"))
    );
    assert_eq!(
        rotation.promoted_streak_broadcasts.get("delta"),
        Some(&String::from("b-d"))
    );
}

#[test]
fn manual_pin_slot_0_preserves_drops_priority_and_fair_rotation_on_free_slot() {
    let eligible = logins(&["alpha", "bravo", "charlie", "delta"]);
    let pins = [Some(String::from("delta")), None];
    let mut rotation = WatchRotation::default();

    // Drops > reward > points on the remaining free slot (slot 1).
    let selected = rotation.select_with_manual_pins(
        &eligible,
        &logins(&["bravo"]),
        &logins(&["charlie"]),
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &pins,
        ts(0),
    );
    assert_eq!(selected, logins(&["delta", "bravo"]));
    assert_eq!(rotation.selection_reason("delta"), "manual-pin");
    assert_eq!(rotation.selection_reason("bravo"), "campaign-priority");

    // Once Drops ends, reward-quest takes the free slot.
    let selected = rotation.select_with_manual_pins(
        &eligible,
        &[],
        &logins(&["charlie"]),
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &pins,
        ts(60),
    );
    assert_eq!(selected, logins(&["delta", "charlie"]));
    assert_eq!(rotation.selection_reason("delta"), "manual-pin");
    assert_eq!(rotation.selection_reason("charlie"), "reward-quest");

    // Without Drops or rewards, the single free slot rotates fairly over time.
    let first_auto = rotation.select_with_manual_pins(
        &eligible,
        &[],
        &[],
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &pins,
        ts(120),
    );
    assert_eq!(first_auto, logins(&["delta", "alpha"]));
    assert_eq!(rotation.selection_reason("alpha"), "watch-order");

    let rotated_auto = rotation.select_with_manual_pins(
        &eligible,
        &[],
        &[],
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &pins,
        ts(120 + 900),
    );
    assert_eq!(rotated_auto, logins(&["delta", "bravo"]));
    assert_eq!(rotation.selection_reason("delta"), "manual-pin");
    assert_eq!(rotation.selection_reason("bravo"), "fair-rotation");
}

#[test]
fn manual_pin_slot_1_places_pin_at_index_1_and_handles_single_eligible_channel() {
    let eligible = logins(&["alpha", "bravo", "charlie"]);
    let pins = [None, Some(String::from("charlie"))];
    let mut rotation = WatchRotation::default();

    let selected = rotation.select_with_manual_pins(
        &eligible,
        &logins(&["bravo"]),
        &[],
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &pins,
        ts(0),
    );
    assert_eq!(selected, logins(&["bravo", "charlie"]));
    assert_eq!(rotation.selection_reason("bravo"), "campaign-priority");
    assert_eq!(rotation.selection_reason("charlie"), "manual-pin");

    let only_pinned = rotation.select_with_manual_pins(
        &logins(&["charlie"]),
        &[],
        &[],
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &pins,
        ts(60),
    );
    assert_eq!(only_pinned, logins(&["charlie"]));
    assert_eq!(
        rotation.slot_assignments(&only_pinned),
        vec![(1, String::from("charlie"))]
    );
    assert_eq!(rotation.selection_reason("charlie"), "manual-pin");
}

#[test]
fn manual_pin_offline_falls_back_to_auto_and_reclaims_slot_when_back_online() {
    let all_online = logins(&["alpha", "bravo", "charlie", "delta"]);
    let delta_offline = logins(&["alpha", "bravo", "charlie"]);
    let pins = [None, Some(String::from("delta"))];
    let mut rotation = WatchRotation::default();

    assert_eq!(
        rotation.select_with_manual_pins(
            &all_online,
            &[],
            &[],
            &[],
            &HashMap::new(),
            &HashMap::new(),
            &pins,
            ts(0),
        ),
        logins(&["alpha", "delta"])
    );
    assert_eq!(rotation.selection_reason("delta"), "manual-pin");

    // While delta is offline, neither watch slot is wasted.
    assert_eq!(
        rotation.select_with_manual_pins(
            &delta_offline,
            &[],
            &[],
            &[],
            &HashMap::new(),
            &HashMap::new(),
            &pins,
            ts(60),
        ),
        logins(&["alpha", "bravo"])
    );
    assert_eq!(rotation.selection_reason("alpha"), "watch-order");
    assert_eq!(rotation.selection_reason("bravo"), "watch-order");

    // When delta returns, it reclaims slot 2 cleanly.
    assert_eq!(
        rotation.select_with_manual_pins(
            &all_online,
            &[],
            &[],
            &[],
            &HashMap::new(),
            &HashMap::new(),
            &pins,
            ts(120),
        ),
        logins(&["alpha", "delta"])
    );
    assert_eq!(rotation.selection_reason("delta"), "manual-pin");
}

#[test]
fn manual_pins_never_duplicate_and_watchdog_only_rotates_unpinned_slot() {
    let eligible = logins(&["alpha", "bravo", "charlie"]);
    let dup_pins = [Some(String::from("alpha")), Some(String::from("alpha"))];
    let mut rotation = WatchRotation::default();

    let selected = rotation.select_with_manual_pins(
        &eligible,
        &[],
        &[],
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &dup_pins,
        ts(0),
    );
    assert_eq!(selected, logins(&["alpha", "bravo"]));
    assert_eq!(selected.len(), 2);

    assert!(!rotation.defer_stalled("alpha"));
    assert!(rotation.defer_stalled("bravo"));

    let rotated = rotation.select_with_manual_pins(
        &eligible,
        &[],
        &[],
        &[],
        &HashMap::new(),
        &HashMap::new(),
        &dup_pins,
        ts(60),
    );
    assert_eq!(rotated, logins(&["alpha", "charlie"]));
    assert_eq!(rotation.selection_reason("alpha"), "manual-pin");
    assert_eq!(rotation.selection_reason("charlie"), "watchdog-switch");
}
