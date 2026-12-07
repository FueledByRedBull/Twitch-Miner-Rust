use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant as StdInstant};

use tm_domain::ChannelScore;
use tm_runtime::RuntimeTime;

const MINUTE_WATCHER_RESUME_GAP: i64 = 10 * 60;
const MAX_CONCURRENT_WATCHERS: usize = 2;
const WATCH_ROTATION_SECONDS: i64 = 15 * 60;
// Every fourth fair rotation ignores the scores, so a low-scoring channel waits
// a bounded number of rotations however many better ones queue behind it.
const FIFO_ROTATION_INTERVAL: u32 = 4;
// Streak promotions defer the fair rotation clock, so cap how long a channel at
// the front of the queue can hold its slot before fair rotation wins outright.
const MAX_ROTATION_DEFERRAL_SECONDS: i64 = 2 * WATCH_ROTATION_SECONDS;

#[derive(Debug, Clone)]
pub(crate) struct CachedSpadeUrl {
    pub(crate) url: String,
    pub(crate) fetched_at: StdInstant,
}

#[derive(Debug, Clone)]
pub(crate) enum SpadeCacheEntry {
    Ready(CachedSpadeUrl),
}

#[derive(Debug, Default)]
pub(crate) struct WatchRotation {
    queue: VecDeque<String>,
    pinned_campaign: Option<String>,
    pinned_is_reward: bool,
    spare_since: Option<RuntimeTime>,
    promoted_streak_broadcasts: HashMap<String, String>,
    last_voluntary_switch: Option<RuntimeTime>,
    last_fair_rotation: Option<RuntimeTime>,
    selection_reasons: HashMap<String, &'static str>,
    watchdog_rotation_pending: bool,
    fair_hold: Option<(RuntimeTime, Vec<(String, RuntimeTime)>)>,
    fair_rotations: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreakCandidate {
    pub(crate) login: String,
    pub(crate) broadcast_id: String,
}

impl WatchRotation {
    #[cfg(test)]
    fn select_with_campaigns(
        &mut self,
        eligible: &[String],
        campaigns: &[String],
        streaks: &[StreakCandidate],
        now: RuntimeTime,
    ) -> Vec<String> {
        self.select_with_progress(
            eligible,
            campaigns,
            streaks,
            &HashMap::new(),
            &HashMap::new(),
            now,
        )
    }

    /// `scores` break the tie at a fair rotation only: the queue stays FIFO and
    /// a channel without a score counts as the default one.
    #[cfg(test)]
    pub(crate) fn select_with_progress(
        &mut self,
        ordered_eligible: &[String],
        campaign_logins: &[String],
        streak_candidates: &[StreakCandidate],
        credit_times: &HashMap<String, RuntimeTime>,
        scores: &HashMap<String, ChannelScore>,
        now: RuntimeTime,
    ) -> Vec<String> {
        self.select_with_rewards(
            ordered_eligible,
            campaign_logins,
            &[],
            streak_candidates,
            credit_times,
            scores,
            now,
        )
    }

    /// Selects watch slots honoring Drop campaign priority first, then optional
    /// global reward/quest steering (`reward_logins`) when no Drop campaign holds
    /// the primary pin, and fair rotation with `scores` on remaining slots.
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    pub(crate) fn select_with_rewards(
        &mut self,
        ordered_eligible: &[String],
        campaign_logins: &[String],
        reward_logins: &[String],
        streak_candidates: &[StreakCandidate],
        credit_times: &HashMap<String, RuntimeTime>,
        scores: &HashMap<String, ChannelScore>,
        now: RuntimeTime,
    ) -> Vec<String> {
        let previous_spare_slots =
            MAX_CONCURRENT_WATCHERS - usize::from(self.pinned_campaign.is_some());
        let drop_pin = campaign_logins
            .iter()
            .find(|login| ordered_eligible.iter().any(|eligible| eligible == *login))
            .cloned();
        let (pinned_campaign, pinned_is_reward) = match drop_pin {
            Some(login) => (Some(login), false),
            None => match reward_logins
                .iter()
                .find(|login| ordered_eligible.iter().any(|eligible| eligible == *login))
                .cloned()
            {
                Some(login) => (Some(login), true),
                None => (None, false),
            },
        };
        let campaign_changed = self.pinned_campaign != pinned_campaign;
        if campaign_changed {
            self.fair_hold = None;
        }
        self.pinned_campaign = pinned_campaign;
        self.pinned_is_reward = pinned_is_reward;
        // One promotion per broadcast. A record is released only when the
        // channel reports a different broadcast, never when it drops out of the
        // eligible set for a pass, so a suspension or presence blip cannot hand
        // the same broadcast a second jump. Keys come from configured logins, so
        // the map stays bounded by the configured channel count.
        for candidate in streak_candidates {
            if self
                .promoted_streak_broadcasts
                .get(&candidate.login)
                .is_some_and(|promoted| promoted != &candidate.broadcast_id)
            {
                self.promoted_streak_broadcasts.remove(&candidate.login);
            }
        }

        // Twitch advances Drop progress on only one channel. Pin the first
        // ranked campaign and prefer non-campaign channels for the spare slot.
        // When every eligible channel is a campaign channel, the eligible
        // channels other than the pin are the real spare pool. Reconcile the
        // queue against that pool instead of rebuilding it on every pass.
        let mut spare_candidates = ordered_eligible
            .iter()
            .filter(|login| {
                if self.pinned_is_reward {
                    Some(*login) != self.pinned_campaign.as_ref()
                } else {
                    !campaign_logins.contains(login)
                }
            })
            .cloned()
            .collect::<Vec<_>>();
        if spare_candidates.is_empty() {
            spare_candidates = ordered_eligible
                .iter()
                .filter(|login| Some(*login) != self.pinned_campaign.as_ref())
                .cloned()
                .collect();
        }
        let selected_removed = self
            .queue
            .iter()
            .take(previous_spare_slots)
            .any(|login| !ordered_eligible.contains(login));
        self.queue
            .retain(|login| spare_candidates.iter().any(|candidate| candidate == login));
        for login in spare_candidates {
            if !self.queue.iter().any(|queued| queued == &login) {
                self.queue.push_back(login);
            }
        }

        if self.queue.is_empty() {
            self.spare_since = None;
            self.last_fair_rotation = None;
            self.last_voluntary_switch = None;
            self.selection_reasons.clear();
            self.watchdog_rotation_pending = false;
            self.fair_hold = None;
            if let Some(pinned) = &self.pinned_campaign {
                let reason = if self.pinned_is_reward {
                    "reward-quest"
                } else {
                    "campaign-priority"
                };
                self.selection_reasons.insert(pinned.clone(), reason);
            }
            return self.pinned_campaign.iter().cloned().collect();
        }

        if selected_removed {
            // An eligibility-driven replacement needs its own turn, just like
            // a watchdog replacement; the outgoing channel's deadline is stale.
            self.spare_since = Some(now);
            self.last_voluntary_switch = Some(now);
            self.fair_hold = None;
        }
        if self.spare_since.is_none() {
            self.spare_since = Some(now);
        }
        if self.last_fair_rotation.is_none() {
            self.last_fair_rotation = Some(now);
        }
        if self.watchdog_rotation_pending {
            // The watchdog already moved the queue. Give its replacement a
            // turn instead of rotating again and reselecting the stalled slot.
            self.spare_since = Some(now);
            self.last_voluntary_switch = Some(now);
            self.fair_hold = None;
        }

        let rotating_slots = MAX_CONCURRENT_WATCHERS - usize::from(self.pinned_campaign.is_some());
        let fair_rotation_overdue = self
            .last_fair_rotation
            .is_some_and(|last| (now - last).whole_seconds() >= MAX_ROTATION_DEFERRAL_SECONDS);
        let promotion_allowed = !fair_rotation_overdue
            && self
                .last_voluntary_switch
                .is_none_or(|last| (now - last).whole_seconds() >= WATCH_ROTATION_SECONDS);
        let promotion = promotion_allowed.then(|| {
            streak_candidates.iter().find_map(|candidate| {
                let position = self
                    .queue
                    .iter()
                    .position(|login| login == &candidate.login)?;
                let already_promoted = self.promoted_streak_broadcasts.get(&candidate.login)
                    == Some(&candidate.broadcast_id);
                (position >= rotating_slots && !already_promoted)
                    .then(|| (position, candidate.clone()))
            })
        });
        let mut fair_rotated = false;
        let mut score_jumped = None;
        if let Some(Some((position, candidate))) = promotion {
            if let Some(login) = self.queue.remove(position) {
                self.queue.push_front(login);
                self.promoted_streak_broadcasts
                    .insert(candidate.login, candidate.broadcast_id);
                self.last_voluntary_switch = Some(now);
                self.spare_since = Some(now);
                self.fair_hold = None;
            }
        } else if self.queue.len() > rotating_slots
            && self
                .spare_since
                .is_some_and(|started| (now - started).whole_seconds() >= WATCH_ROTATION_SECONDS)
        {
            let outgoing = self.queue.front().cloned().into_iter().collect::<Vec<_>>();
            if !self.hold_for_credit(
                &outgoing,
                credit_times,
                now,
                fair_rotation_overdue || campaign_changed,
            ) {
                if let Some(login) = self.queue.pop_front() {
                    self.queue.push_back(login);
                }
                score_jumped = self.prefer_higher_score(rotating_slots, scores);
                self.spare_since = Some(now);
                self.last_fair_rotation = Some(now);
                // Give the fair-selected channels their turn before a promotion
                // can replace them and interrupt newly started credit progress.
                self.last_voluntary_switch = Some(now);
                fair_rotated = true;
            }
        } else {
            self.fair_hold = None;
        }

        let selected = self
            .pinned_campaign
            .iter()
            .cloned()
            .chain(self.queue.iter().take(rotating_slots).cloned())
            .collect::<Vec<_>>();
        self.selection_reasons.clear();
        for login in &selected {
            let reason = if self.pinned_campaign.as_ref() == Some(login) {
                if self.pinned_is_reward {
                    "reward-quest"
                } else {
                    "campaign-priority"
                }
            } else if !fair_rotated
                && self
                    .last_voluntary_switch
                    .is_some_and(|promoted_at| promoted_at == now)
                && streak_candidates.iter().any(|candidate| {
                    candidate.login == *login
                        && self.promoted_streak_broadcasts.get(&candidate.login)
                            == Some(&candidate.broadcast_id)
                })
            {
                "streak-promotion"
            } else if self.watchdog_rotation_pending {
                "watchdog-switch"
            } else if score_jumped.as_ref() == Some(login) {
                "score-jump"
            } else if fair_rotated {
                "fair-rotation"
            } else {
                "watch-order"
            };
            self.selection_reasons.insert(login.clone(), reason);
        }
        self.watchdog_rotation_pending = false;
        for candidate in streak_candidates
            .iter()
            .filter(|candidate| selected.contains(&candidate.login))
        {
            self.promoted_streak_broadcasts
                .insert(candidate.login.clone(), candidate.broadcast_id.clone());
        }
        selected
    }

    /// Called right after a fair rotation moved the outgoing channel to the back.
    /// The channel FIFO would bring in gives way to the first waiting channel with
    /// the highest strictly greater score; everyone else keeps their order. The
    /// outgoing channel just had its turn, so it is not one of the waiting ones.
    /// Returns the channel that took the place.
    fn prefer_higher_score(
        &mut self,
        rotating_slots: usize,
        scores: &HashMap<String, ChannelScore>,
    ) -> Option<String> {
        self.fair_rotations = (self.fair_rotations + 1) % FIFO_ROTATION_INTERVAL;
        if self.fair_rotations == 0 {
            return None;
        }
        let score_of = |login: &String| scores.get(login).copied().unwrap_or_default();
        let entering = rotating_slots - 1;
        let waiting_end = self.queue.len().saturating_sub(1);
        let mut best_score = score_of(self.queue.get(entering)?);
        let mut best = None;
        for (position, login) in self
            .queue
            .iter()
            .enumerate()
            .take(waiting_end)
            .skip(rotating_slots)
        {
            let score = score_of(login);
            if score > best_score {
                best_score = score;
                best = Some(position);
            }
        }
        let login = self.queue.remove(best?)?;
        self.queue.insert(entering, login.clone());
        Some(login)
    }

    fn hold_for_credit(
        &mut self,
        outgoing: &[String],
        credits: &HashMap<String, RuntimeTime>,
        now: RuntimeTime,
        bypass: bool,
    ) -> bool {
        if bypass || outgoing.iter().any(|login| !credits.contains_key(login)) {
            self.fair_hold = None;
            return false;
        }
        if self.fair_hold.as_ref().is_some_and(|(_, prior)| {
            prior.len() != outgoing.len()
                || prior.iter().any(|(login, _)| !outgoing.contains(login))
        }) {
            self.fair_hold = None;
            return false;
        }
        // A recent observed watch reward can justify a short wait, never an
        // assumption that the server will award the next one on schedule.
        if self.fair_hold.is_none()
            && outgoing.iter().all(|login| {
                credits
                    .get(login)
                    .is_some_and(|last| (210..300).contains(&(now - *last).whole_seconds()))
            })
        {
            self.fair_hold = Some((
                now,
                outgoing
                    .iter()
                    .filter_map(|login| credits.get(login).map(|last| (login.clone(), *last)))
                    .collect(),
            ));
        }
        let hold = self.fair_hold.as_ref().is_some_and(|(started, prior)| {
            (0..120).contains(&(now - *started).whole_seconds())
                && !prior
                    .iter()
                    .all(|(login, last)| credits.get(login).is_some_and(|current| current > last))
        });
        if !hold {
            self.fair_hold = None;
        }
        hold
    }

    pub(crate) fn selection_reason(&self, login: &str) -> &'static str {
        self.selection_reasons
            .get(login)
            .copied()
            .unwrap_or("watch-order")
    }

    pub(crate) fn defer_stalled(&mut self, login: &str) -> bool {
        if self.pinned_campaign.as_deref() == Some(login) {
            return false;
        }
        let rotating_slots = MAX_CONCURRENT_WATCHERS - usize::from(self.pinned_campaign.is_some());
        if self.queue.len() <= rotating_slots {
            return false;
        }
        let Some(position) = self.queue.iter().position(|queued| queued == login) else {
            return false;
        };
        let Some(login) = self.queue.remove(position) else {
            return false;
        };
        self.queue.push_back(login);
        self.watchdog_rotation_pending = true;
        true
    }
}

pub(crate) fn minute_watcher_resume_gap(
    previous: RuntimeTime,
    current: RuntimeTime,
) -> Option<Duration> {
    let gap = (current - previous).whole_seconds();
    (gap >= MINUTE_WATCHER_RESUME_GAP).then(|| Duration::from_secs(gap.cast_unsigned()))
}

#[cfg(test)]
#[path = "../tests/unit/watching_tests.rs"]
mod tests;
