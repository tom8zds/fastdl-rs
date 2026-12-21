//! Body-time samples span consecutive validated responses on one connection.
//! DNS, request setup and server header delays do not masquerade as idle body
//! time. After headers arrive, quiet intervals count even without progress events.
use super::MIB;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_millis(1250);
const FLOWING_WINDOW: Duration = Duration::from_secs(2);
const PEER_WINDOW: Duration = Duration::from_secs(4);
const PEER_TIP: Duration = Duration::from_secs(1);
const TIP: Duration = Duration::from_millis(500);
const COOLDOWN: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Default)]
struct Point {
    at: Duration,
    bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Decision {
    healthy: f64,
    recent: f64,
    keep: f64,
    pub peer: bool,
    pub savings: f64,
}

#[derive(Default)]
pub(super) struct Health {
    history: VecDeque<Point>,
    completed: Duration,
    body: Option<Instant>,
    last_done: Option<Instant>,
    bytes: u64,
    last_byte: Duration,
    baseline: Option<(Duration, f64)>,
    startup: f64,
    trial: Option<(Decision, u64)>,
    disabled: bool,
    peer_disabled: bool,
    last_restart: Option<Instant>,
}

impl Health {
    fn elapsed(&self, now: Instant) -> Duration {
        self.completed
            + self
                .body
                .map_or(Duration::ZERO, |t| now.saturating_duration_since(t))
    }

    fn clear_history(&mut self) {
        self.history.clear();
        self.completed = Duration::ZERO;
        self.bytes = 0;
        self.last_byte = Duration::ZERO;
        self.body = None;
        self.last_done = None;
        self.baseline = None;
        self.startup = 0.;
    }

    pub fn begin(&mut self, now: Instant, setup: Duration) {
        if self
            .last_done
            .is_some_and(|t| now.saturating_duration_since(t) > Duration::from_secs(10))
        {
            self.clear_history();
        }
        self.last_done = None;
        self.body = Some(now);
        self.startup = setup.as_secs_f64().max(self.startup * 0.8);
        if self.history.is_empty() {
            self.history.push_back(Point::default());
        }
    }

    /// Keep two consecutive, independent body intervals as evidence. A single
    /// startup burst can never establish a healthy rate. Ignore tiny packet
    /// boundaries and very short spans distorted by pipe buffering.
    pub fn add(&mut self, now: Instant, delta: u64) {
        if self.body.is_none() || delta == 0 {
            return;
        }
        self.bytes += delta;
        let at = self.elapsed(now);
        self.last_byte = at;
        let sample = Point {
            at,
            bytes: self.bytes,
        };
        if let Some(previous) = self.history.back()
            && at.saturating_sub(previous.at) < Duration::from_millis(40)
        {
            return;
        }
        self.history.push_back(sample);
        while self.history.len() > 3 && at - self.history[1].at > PEER_WINDOW {
            self.history.pop_front();
        }
        let n = self.history.len();
        if n < 3 {
            return;
        }
        let a = self.history[n - 3];
        let b = self.history[n - 2];
        let total = sample.bytes - a.bytes;
        let span = at - a.at;
        let low_rate_sample = total >= MIB / 16 && span >= Duration::from_millis(400);
        let sustained = total >= MIB / 4 && span >= Duration::from_millis(200);
        let fast = total >= 2 * MIB && span >= Duration::from_millis(100);
        if !(low_rate_sample || sustained || fast) {
            return;
        }
        let r1 = (b.bytes - a.bytes) as f64 / (b.at - a.at).as_secs_f64();
        let r2 = (sample.bytes - b.bytes) as f64 / (at - b.at).as_secs_f64();
        let rate = r1.min(r2);
        if rate < (MIB / 8) as f64 {
            return;
        }
        // Anchor on a healthy period, not the previous pair. An incremental
        // decline must not ratchet the reference down to the degraded rate.
        // Cap the influence of one unusually fast pair in an established
        // stream. After eight body-seconds without corroboration, accept a
        // new steady level; total silence is handled by the idle cost model.
        let reference = match self.baseline {
            Some((t, base)) if at - t < Duration::from_secs(8) => {
                if rate < 0.80 * base {
                    return;
                }
                if rate > base {
                    base + 0.25 * (rate - base).min(0.60 * base)
                } else {
                    base + 0.05 * (rate - base)
                }
            }
            _ => rate,
        };
        self.baseline = Some((at, reference));
    }

    pub fn finish(&mut self, now: Instant) {
        if self.body.is_some() {
            self.completed = self.elapsed(now);
            self.body = None;
            self.last_done = Some(now);
        }
        if let Some((trial, replay)) = self.trial.take() {
            let elapsed = self.last_restart.map_or(f64::INFINITY, |start| {
                now.saturating_duration_since(start).as_secs_f64()
            });
            // A peer can be intrinsically faster. Only credit useful bytes
            // delivered by this slot, charging setup and the discarded prefix.
            let actual = if trial.peer {
                self.bytes.saturating_sub(replay) as f64 / elapsed.max(0.001)
            } else {
                self.bytes as f64 / self.completed.as_secs_f64().max(0.001)
            };
            if self.last_done.is_none()
                || actual < trial.healthy * 0.5
                || actual < trial.recent * 1.5
                || elapsed >= trial.keep
            {
                self.suppress(trial);
            }
        }
    }

    fn suppress(&mut self, trial: Decision) {
        // A poor peer comparison should not mask a later genuine stall.
        if trial.peer {
            self.peer_disabled = true;
        } else {
            self.disabled = true;
        }
    }

    pub fn failed(&mut self) {
        if let Some((trial, _)) = self.trial.take() {
            self.suppress(trial);
        }
        self.clear_history();
    }

    pub fn restarted(&mut self, now: Instant, decision: Decision, replay: u64) {
        self.clear_history();
        self.last_restart = Some(now);
        self.trial = Some((decision, replay));
    }

    fn rate(&self, at: Duration, window: Duration) -> f64 {
        let cutoff = at.saturating_sub(window);
        if self.last_byte <= cutoff {
            return 0.;
        }
        let start = self
            .history
            .iter()
            .rev()
            .find(|p| p.at <= cutoff)
            .map_or(0, |p| p.bytes);
        // Charge boundary packets to the new window. This overestimates the
        // current speed slightly, making a restart less likely under jitter.
        (self.bytes - start) as f64 / window.as_secs_f64()
    }

    /// Some(false) means a credible healthy comparison peer; None means
    /// insufficient evidence, never a vote for or against a shared slowdown.
    pub fn impaired(&self, now: Instant) -> Option<bool> {
        let (at, healthy) = self.baseline?;
        let t = self.elapsed(now);
        if self.body.is_none()
            && self
                .last_done
                .is_none_or(|d| now.saturating_duration_since(d) > TIP)
        {
            return None;
        }
        // Expire a stale reference after sustained traffic at a new rate,
        // but retain a known-good reference if this very body simply halted.
        if t - at > Duration::from_secs(20)
            && (self.body.is_none() || self.last_byte.saturating_sub(at) > Duration::from_secs(20))
        {
            return None;
        }
        Some(t - at >= Duration::from_millis(875) && self.rate(t, TIP) < healthy * 0.50)
    }

    /// A peer comparison counts only fully observed intervals, unlike rate()
    /// which rounds up in favor of keeping the current connection. Include
    /// quiet peers in the median so a common dip cannot raise the reference.
    pub fn comparison_rate(&self, now: Instant) -> Option<f64> {
        if self.body.is_none()
            && self
                .last_done
                .is_none_or(|t| now.saturating_duration_since(t) > TIP)
        {
            return None;
        }
        let t = self.elapsed(now);
        if t < PEER_WINDOW || self.history.len() < 5 || self.bytes < MIB / 2 || self.trial.is_some()
        {
            return None;
        }
        let lower = |window: Duration| {
            let start = self.history.iter().find(|p| p.at >= t - window);
            start.map_or(0., |p| (self.bytes - p.bytes) as f64 / window.as_secs_f64())
        };
        Some(lower(PEER_WINDOW).min(lower(PEER_TIP)))
    }

    /// A consistently slow response has no faster history of its own.
    /// Allow a trial only after multiple body samples on this lane, with
    /// neither a warming-up connection nor a recent recovery in progress.
    pub fn peer_decision(
        &self,
        now: Instant,
        remaining: u64,
        replay: u64,
        healthy: f64,
    ) -> Option<Decision> {
        let t = self.elapsed(now);
        if !self.available(now)
            || self.peer_disabled
            || remaining < 2 * MIB
            || self.last_byte < PEER_WINDOW
            || t.saturating_sub(self.last_byte) > TIP
            || self
                .body
                .is_some_and(|t| now.saturating_duration_since(t) < PEER_TIP)
            || self.impaired(now) == Some(true)
        {
            return None;
        }
        self.comparison_rate(now)?;
        let sustained = self.rate(t, PEER_WINDOW);
        let tip = self.rate(t, PEER_TIP);
        if sustained > healthy * 0.35 || tip > healthy * 0.45 {
            return None;
        }
        let recent = sustained.max(tip).max(healthy * 0.05).max(16. * 1024.);
        self.project(healthy, recent, remaining, replay, true)
    }

    /// Large pooled ranges can make an isolated dip look very expensive.
    /// Require two seconds of impaired body samples on a flowing connection.
    /// An idle timer, a wait for headers, or a gap between requests cannot
    /// supply this evidence. A full silent window retains the stall fast path.
    pub fn pooled_decision(&self, now: Instant, remaining: u64, replay: u64) -> Option<Decision> {
        let decision = self.decision(now, remaining, replay)?;
        if remaining > MIB && self.elapsed(now) - self.last_byte < WINDOW {
            let (at, healthy) = self.baseline?;
            if self.last_byte.saturating_sub(at) < FLOWING_WINDOW
                || self.rate(self.last_byte, FLOWING_WINDOW) > healthy * 0.30
            {
                return None;
            }
        }
        Some(decision)
    }

    fn available(&self, now: Instant) -> bool {
        !self.disabled
            && self.trial.is_none()
            && self
                .last_restart
                .is_none_or(|t| now.saturating_duration_since(t) >= COOLDOWN)
    }

    pub fn decision(&self, now: Instant, remaining: u64, replay: u64) -> Option<Decision> {
        if !self.available(now) || remaining < MIB / 2 || self.impaired(now) != Some(true) {
            return None;
        }
        let (at, healthy) = self.baseline?;
        let t = self.elapsed(now);
        if t - at < WINDOW {
            return None;
        }
        let sustained = self.rate(t, WINDOW);
        let tip = self.rate(t, TIP);
        if sustained > healthy * 0.30 || tip > healthy * 0.40 {
            return None;
        }
        // Use optimistic current and conservative replacement rates. Count the
        // incomplete block a second time only in the replacement projection.
        // A fixed fraction of a very fast baseline would predict a quick
        // finish even after a long, total stall. Relax that optimistic bound
        // gradually, without turning a single reporting gap into a restart.
        let silent = (t - self.last_byte).as_secs_f64();
        let mut floor = healthy * 0.05;
        if silent > 2. {
            floor = floor.min(MIB as f64 / (silent - 1.));
        }
        let recent = sustained.max(tip).max(floor).max(16. * 1024.);
        self.project(healthy, recent, remaining, replay, false)
    }

    fn project(
        &self,
        healthy: f64,
        recent: f64,
        remaining: u64,
        replay: u64,
        peer: bool,
    ) -> Option<Decision> {
        let keep = remaining as f64 / recent;
        let reconnect = 0.18 + self.startup * 1.5 + (remaining + replay) as f64 / (0.70 * healthy);
        let savings = keep - reconnect;
        (savings >= 0.75 && savings >= 0.35 * keep).then_some(Decision {
            healthy,
            recent,
            keep,
            peer,
            savings,
        })
    }
}

#[derive(Default)]
pub(super) struct Recovery {
    pub restarts: usize,
    pub peer_restarts: usize,
    pub replayed_bytes: u64,
    pub handoffs: usize,
    last: Option<Instant>,
}

impl Recovery {
    pub fn allowed(&self, now: Instant, size: u64) -> bool {
        let budget = (2 + size / (64 * MIB)).min(256) as usize;
        self.restarts < budget
            && self
                .last
                .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(3))
    }
    pub fn record(&mut self, now: Instant, replay: u64, peer: bool) {
        self.last = Some(now);
        self.restarts += 1;
        self.peer_restarts += usize::from(peer);
        self.replayed_bytes += replay;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(t: Instant, ms: u64) -> Instant {
        t + Duration::from_millis(ms)
    }
    fn fast(t: Instant) -> Health {
        let mut h = Health::default();
        h.begin(t, Duration::from_millis(20));
        h.add(at(t, 250), MIB);
        h.add(at(t, 500), MIB);
        h
    }

    fn steady(t: Instant, rate: u64, samples: u64) -> Health {
        let mut h = Health::default();
        h.begin(t, Duration::from_millis(20));
        for n in 1..=samples {
            h.add(at(t, n * 250), rate / 4);
        }
        h
    }

    #[test]
    fn peer_trials_require_sustained_and_recent_evidence_and_pay_setup_and_replay() {
        let t = Instant::now();
        let mut h = steady(t, MIB / 2, 15);
        let reference = (2 * MIB) as f64;
        assert!(
            h.peer_decision(at(t, 3750), 8 * MIB, 0, reference)
                .is_none()
        );
        let now = at(t, 4000);
        h.add(now, MIB / 8);
        assert!(h.decision(now, 8 * MIB, 0).is_none());
        assert!(
            h.peer_decision(now, 8 * MIB, 0, reference)
                .is_some_and(|d| d.peer)
        );
        assert!(h.peer_decision(now, MIB, 0, reference).is_none());
        h.startup = 1.25;
        assert!(h.peer_decision(now, 2 * MIB, MIB - 1, reference).is_none());
        assert!(h.peer_decision(now, 4 * MIB, 0, reference).is_some());
        // An upward step recovers within the tip, before the four-second
        // mean has caught up. Don't throw away a recovering response.
        h.startup = 0.02;
        h.add(at(now, 250), 3 * MIB / 4);
        assert!(
            h.peer_decision(at(now, 250), 8 * MIB, 0, reference)
                .is_none()
        );
        assert_eq!(h.comparison_rate(at(now, 1250)), Some(0.));
    }

    #[test]
    fn peer_feedback_uses_net_wall_rate_and_does_not_disable_stall_recovery() {
        let t = Instant::now();
        let reference = (2 * MIB) as f64;
        for (spent, useful) in [(4500, true), (8250, false), (18000, false)] {
            let mut h = steady(t, MIB / 2, 16);
            let now = at(t, 4000);
            let replay = 3 * MIB / 4;
            let d = h.peer_decision(now, 8 * MIB, replay, reference).unwrap();
            h.restarted(now, d, replay);
            // Fast body, variable connection setup. At 8.25 seconds the
            // wire average passes, but net delivery misses the threshold.
            let end = at(now, spent);
            let body = Duration::from_secs(3);
            h.begin(end - body, Duration::from_millis(spent) - body);
            h.add(end, 8 * MIB + replay);
            h.finish(end);
            assert_eq!(h.peer_disabled, !useful);
            h.failed();
            let next = at(end, 16000);
            h.begin(next, Duration::from_millis(20));
            for n in 1..=16 {
                h.add(at(next, n * 250), MIB / 8);
            }
            assert_eq!(
                h.peer_decision(at(next, 4000), 8 * MIB, 0, reference)
                    .is_some(),
                useful
            );
            assert!(h.decision(at(next, 5500), 8 * MIB, 0).is_some());
        }
    }

    #[test]
    fn idle_windows_and_transient_dips() {
        let start = Instant::now();
        let mut h = fast(start);
        assert!(h.decision(at(start, 1300), 2 * MIB, 0).is_none());
        assert!(h.decision(at(start, 1750), 2 * MIB, 0).is_some());
        h.add(at(start, 1780), MIB);
        assert!(h.decision(at(start, 1800), MIB, 0).is_none());
    }

    #[test]
    fn longer_pooled_bodies_require_confirmation_only_while_flowing() {
        let t = Instant::now();
        let mut h = fast(t);
        for step in 1..=6 {
            h.add(at(t, 500 + step * 250), MIB / 8);
        }
        // The previous projection would discard the running range after
        // 1.5 s at 1/8th speed. More time without a sample isn't confirmation.
        let normal = |h: &Health, ms| h.decision(at(t, ms), 4 * MIB, MIB / 4);
        let pooled = |h: &Health, ms| h.pooled_decision(at(t, ms), 4 * MIB, MIB / 4);
        assert!(normal(&h, 2000).is_some());
        assert!(pooled(&h, 2000).is_none());
        assert!(pooled(&h, 2750).is_none());

        let mut sustained = fast(t);
        for step in 1..=8 {
            sustained.add(at(t, 500 + step * 250), MIB / 8);
        }
        assert!(pooled(&sustained, 2500).is_some());
        h.add(at(t, 2250), MIB);
        h.add(at(t, 2500), MIB);
        assert!(pooled(&h, 2500).is_none());
        assert!(pooled(&fast(t), 1750).is_some());
    }

    #[test]
    fn one_burst_and_constant_slow_have_no_credible_decline() {
        let start = Instant::now();
        let mut h = Health::default();
        h.begin(start, Duration::ZERO);
        h.add(at(start, 300), 2 * MIB);
        assert!(h.decision(at(start, 3000), 2 * MIB, 0).is_none());
        for n in 1..=16 {
            let t = at(start, 300 + n * 250);
            h.add(t, MIB / 8);
            assert!(h.decision(t, MIB, 0).is_none());
        }
    }

    #[test]
    fn cost_includes_setup_remaining_and_unconfirmed_bytes() {
        let t = Instant::now();
        let mut h = fast(t);
        for n in 1..=5 {
            h.add(at(t, 500 + n * 250), MIB / 4);
        }
        let now = at(t, 1750);
        assert!(h.decision(now, MIB / 2 - 1, 0).is_none());
        assert!(h.decision(now, 2 * MIB, 0).is_some());
        assert!(h.decision(now, 2 * MIB, MIB - 1).is_none());
        h.startup = 1.2;
        assert!(h.decision(now, 2 * MIB, 0).is_none());
    }

    #[test]
    fn completed_ranges_supply_history_but_header_wait_is_not_decay() {
        let t = Instant::now();
        let mut h = fast(t);
        h.finish(at(t, 500));
        assert!(h.decision(at(t, 3000), 4 * MIB, 0).is_none());
        h.begin(at(t, 3000), Duration::from_millis(2500));
        assert!(h.decision(at(t, 3001), 4 * MIB, 0).is_none());
        h.add(at(t, 3600), MIB / 8);
        h.finish(at(t, 3600));
        h.begin(at(t, 3650), Duration::from_millis(50));
        h.add(at(t, 4400), MIB / 8);
        h.finish(at(t, 4400));
        // 1.35 seconds of impaired body time across two completed ranges.
        assert!(h.decision(at(t, 4400), 4 * MIB, 0).is_some());
        assert!(h.decision(at(t, 4400), MIB / 8, 0).is_none());
        h.failed();
        assert!(h.decision(at(t, 4500), 4 * MIB, 0).is_none());
    }

    #[test]
    fn ineffective_replacement_suppresses_later_attempts() {
        let t = Instant::now();
        for effective in [false, true] {
            let mut h = fast(t);
            let now = at(t, 1800);
            let d = h.decision(now, 2 * MIB, 0).unwrap();
            h.restarted(now, d, 0);
            h.begin(at(now, 10), Duration::from_millis(10));
            h.add(at(now, 250), MIB);
            h.add(at(now, 500), MIB);
            let end = at(now, if effective { 500 } else { 5000 });
            h.finish(end);
            assert_eq!(h.disabled, !effective);
            let next = at(end, 500);
            h.begin(next, Duration::from_millis(20));
            h.add(at(next, 250), MIB);
            h.add(at(next, 500), MIB);
            assert!(h.decision(at(next, 1800), 2 * MIB, 0).is_none());
            assert_eq!(h.decision(at(next, 16000), 2 * MIB, 0).is_some(), effective);
        }
    }

    #[test]
    fn bounded_global_budget_and_spacing() {
        let now = Instant::now();
        let mut r = Recovery::default();
        r.record(now, 17, true);
        assert!(!r.allowed(at(now, 2999), 8 * MIB));
        assert!(r.allowed(at(now, 3000), 8 * MIB));
        r.record(at(now, 3000), 23, false);
        assert!(!r.allowed(at(now, 9000), 8 * MIB));
        assert!(r.allowed(at(now, 9000), 512 * MIB));
        assert_eq!(r.replayed_bytes, 40);
        assert_eq!(r.restarts, 2);
        assert_eq!(r.peer_restarts, 1);
    }

    #[test]
    fn silent_fast_body_relaxes_floor_but_still_pays_reconnect_cost() {
        let t = Instant::now();
        let mut h = Health::default();
        h.begin(t, Duration::from_millis(20));
        h.add(at(t, 50), 2 * MIB);
        h.add(at(t, 100), 2 * MIB);
        assert!(h.decision(at(t, 1500), MIB, 0).is_none());
        assert!(h.decision(at(t, 4000), MIB, 0).is_some());
        assert!(h.decision(at(t, 22000), MIB, 0).is_some());
        assert!(h.decision(at(t, 22000), MIB / 4, 0).is_none());
        h.startup = 6.;
        assert!(h.decision(at(t, 4000), MIB, 0).is_none());
    }

    #[test]
    fn gradual_decay_is_not_absorbed_into_the_reference() {
        let t = Instant::now();
        let mut h = fast(t);
        let mut bytes = MIB;
        for n in 1..=14 {
            bytes = bytes * 88 / 100;
            h.add(at(t, 500 + n * 250), bytes);
        }
        // The rate has lost ~83% over 3.5 seconds without a single large drop.
        for n in 1..=8 {
            h.add(at(t, 4000 + n * 250), bytes);
        }
        assert!(h.decision(at(t, 6000), 4 * MIB, MIB / 4).is_some());
        // Stable operation at the lower speed eventually becomes the reference.
        for n in 1..=24 {
            h.add(at(t, 6000 + n * 250), bytes);
        }
        assert!(h.decision(at(t, 12000), 4 * MIB, MIB / 4).is_none());
    }

    #[test]
    fn an_isolated_fast_pair_in_a_jittery_stream_cannot_create_a_slump() {
        let t = Instant::now();
        let mut h = fast(t);
        for n in 1..=44 {
            let bytes = if n == 4 || n == 5 {
                12 * MIB
            } else if n % 2 == 0 {
                MIB * 9 / 10
            } else {
                MIB * 11 / 10
            };
            let now = at(t, 500 + n * 250);
            h.add(now, bytes);
            assert!(h.decision(now, 4 * MIB, MIB / 3).is_none());
        }
    }
    #[test]
    fn modest_lane_needs_separated_samples_then_an_actual_drop() {
        let t = Instant::now();
        let mut h = Health::default();
        h.begin(t, Duration::from_millis(30));
        for i in 1..=8 {
            h.add(at(t, i * 250), 96 * 1024);
            assert!(h.decision(at(t, i * 250), 2 * MIB, 0).is_none());
        }
        for i in 1..=6 {
            h.add(at(t, 2000 + i * 250), 8 * 1024);
        }
        assert!(h.decision(at(t, 3500), 2 * MIB, 128 * 1024).is_some());
    }
}
