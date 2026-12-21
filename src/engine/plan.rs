//! Storage blocks are stable. A request owns a contiguous run of missing blocks.
//! No pending run can overlap an assignment. Only its owner can release it.
use super::{MAX_CHUNKS, MIB};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
    ops::Range,
    time::{Duration, Instant},
};

pub fn block_width(size: u64) -> u64 {
    // Preserve the old 2,000,000 x 16 MiB upper bound with the same cap on state.
    let units = size.div_ceil(MAX_CHUNKS * MIB).clamp(1, 16);
    units.next_power_of_two() * MIB
}

/// Range-relative prefix retained by a live writer. The worker computes
/// this again at its actual write offset before acknowledging the split.
pub fn split_keep(written: u64, length: u64, width: u64) -> Option<u64> {
    if width == 0 || written >= length {
        return None;
    }
    // Both streams need enough *remaining* work to justify a second GET.
    let first = written.checked_add(4 * MIB)?.div_ceil(width);
    let last = length.checked_sub(4 * MIB)? / width;
    if first > last {
        return None;
    }
    let middle = written + (length - written) / 2;
    let nearest = middle / width + u64::from(middle % width >= width.div_ceil(2));
    nearest.clamp(first, last).checked_mul(width)
}

// Largest usable length first, then lowest file offset. A remainder from
// an HTTP cap can open in the middle. An acknowledged split already starts
// at the exact boundary where the other writer will stop.
type Gap = (usize, Reverse<usize>, usize, bool);

#[derive(Default)]
pub(super) struct Pending {
    runs: VecDeque<Range<usize>>,
    blocks: usize,
    tiny_end: Option<usize>,
    tiny_pending: bool,
    wide: usize,
    gaps: Option<BinaryHeap<Gap>>,
    batch: VecDeque<Range<usize>>,
}

impl Pending {
    pub fn new(states: &[u8], size: Option<u64>, width: u64) -> Self {
        let mut queue = Self {
            wide: (8 * MIB).div_ceil(width) as usize,
            ..Self::default()
        };
        let mut i = 0;
        while i < states.len() {
            if states[i] == b'2' {
                i += 1;
                continue;
            }
            let start = i;
            while i < states.len() && states[i] != b'2' {
                i += 1;
            }
            queue.blocks += i - start;
            queue.runs.push_back(start..i);
        }
        if size.is_some_and(|n| n % width != 0 && n % width <= width / 4) {
            queue.tiny_end = Some(states.len());
            queue.tiny_pending = states.last().is_some_and(|s| *s != b'2');
        }
        queue
    }

    pub fn is_empty(&self) -> bool {
        self.blocks == 0
    }

    pub fn useful_workers(&self, available: usize) -> usize {
        // Cold containers are expensive. Aim for roughly two full blocks of
        // work per worker on small jobs, without stranding isolated holes.
        let pieces =
            self.runs.len() + self.batch.len() + self.gaps.as_ref().map_or(0, BinaryHeap::len);
        let work = self.blocks.div_ceil(2).max(pieces);
        work.min(available)
    }

    pub fn put_back(&mut self, range: Range<usize>) {
        if !range.is_empty() {
            self.blocks += range.len();
            self.tiny_pending |= Some(range.end) == self.tiny_end;
            self.enqueue(range, false);
        }
    }

    fn enqueue(&mut self, range: Range<usize>, capped: bool) {
        let len = range.len() - usize::from(Some(range.end) == self.tiny_end);
        if let Some(gaps) = &mut self.gaps
            && len >= self.wide
        {
            gaps.push((len, Reverse(range.start), range.end, capped));
        } else if capped {
            self.runs.push_back(range);
        } else {
            self.runs.push_front(range);
        }
    }

    // Build the index once, only for large Auto downloads. Leave small
    // holes in the ordinary queue, even on highly fragmented resumes.
    pub fn spread_ready(&mut self, width: u64, lanes: usize) -> bool {
        let full = self.blocks - usize::from(self.tiny_pending);
        if lanes == 0 || (full / lanes) as u64 * width < 8 * MIB {
            return false;
        }
        if self.gaps.is_none() {
            self.gaps = Some(BinaryHeap::new());
            for gap in std::mem::take(&mut self.runs).into_iter().rev() {
                self.enqueue(gap, false);
            }
        }
        !self.batch.is_empty() || self.gaps.as_ref().is_some_and(|g| !g.is_empty())
    }

    // Pick the largest available intervals, bisecting the longest planned
    // one when that would supply more work than the next untouched hole.
    // Plan before granting any writer so earlier ranges can never overlap
    // the midpoint reserved for a later lane.
    fn prepare_batch(&mut self, max_blocks: usize, slots: usize) {
        let Some(gaps) = &mut self.gaps else {
            return;
        };
        while self.batch.len() < slots {
            let largest = self
                .batch
                .iter()
                .enumerate()
                .map(|(i, r)| {
                    let len = r.len() - usize::from(Some(r.end) == self.tiny_end);
                    (len, Reverse(r.start), i)
                })
                .max();
            if let Some((len, _, i)) = largest
                && len / 2 >= self.wide.div_ceil(2)
                && gaps.peek().is_none_or(|next| len / 2 > next.0)
            {
                let left = &mut self.batch[i];
                let middle = left.start + len / 2;
                let right = middle..left.end;
                left.end = middle;
                self.batch.push_back(right);
            } else if let Some((len, Reverse(start), end, capped)) = gaps.pop() {
                if capped && len / 2 >= max_blocks {
                    let middle = start + len / 2;
                    gaps.push((middle - start, Reverse(start), middle, false));
                    self.batch.push_back(middle..end);
                } else {
                    self.batch.push_back(start..end);
                }
            } else {
                break;
            }
        }
    }

    /// Called after spread_ready for each free worker in the same dispatch.
    /// The final small holes fall back to the ordinary claim path.
    pub fn claim_spread(&mut self, max_blocks: usize, slots: usize) -> Option<Range<usize>> {
        if slots == 0 || max_blocks == 0 {
            return None;
        }
        if self.batch.is_empty() {
            self.prepare_batch(max_blocks, slots);
        }
        let mut span = self.batch.pop_front()?;
        if span.len() > max_blocks {
            // Do not exceed the HTTP limit just to absorb a tiny final block.
            // Leave enough of its left neighbor for a useful next request.
            let short = usize::from(Some(span.end) == self.tiny_end);
            let leave = self.wide.div_ceil(2) + short;
            let take = max_blocks.min(span.len().saturating_sub(leave).max(1));
            let cut = span.start + take;
            self.enqueue(cut..span.end, true);
            span.end = cut;
        }
        self.blocks -= span.len();
        if Some(span.end) == self.tiny_end {
            self.tiny_pending = false;
        }
        Some(span)
    }

    pub fn fair_share(&self, lanes: usize, in_flight: usize) -> usize {
        // Include already assigned work when dividing the remaining load.
        // Eight blocks on four idle lanes should be 2/2/2/2, not 2/2/1/1
        // with another request wave. A short tail joins the preceding block.
        let short = self
            .runs
            .front()
            .is_some_and(|first| Some(first.end) == self.tiny_end && first.len() > 1);
        (self.blocks - usize::from(short) + in_flight).div_ceil(lanes)
    }

    pub fn claim(
        &mut self,
        wanted: usize,
        lanes: usize,
        idle: usize,
        in_flight: usize,
    ) -> Option<Range<usize>> {
        // A live change to manual sizing or a small final wave can leave
        // unclaimed broad spans. Restore them to the ordinary queue once.
        if !self.batch.is_empty() || self.gaps.as_ref().is_some_and(|g| !g.is_empty()) {
            self.runs.append(&mut self.batch);
            if let Some(gaps) = self.gaps.take() {
                self.runs.extend(
                    gaps.into_iter()
                        .map(|(_, Reverse(start), end, _)| start..end),
                );
            }
            self.runs
                .make_contiguous()
                .sort_unstable_by_key(|r| r.start);
        }
        let fair = self.fair_share(lanes, in_flight);
        let first = self.runs.front_mut()?;
        let free = self.blocks.saturating_sub(idle.saturating_sub(1)).max(1);
        let mut n = wanted.min(fair).min(free).min(first.len());
        if Some(first.end) == self.tiny_end && first.len() == n + 1 {
            n += 1;
        }
        let out = first.start..first.start + n;
        self.blocks -= n;
        if Some(out.end) == self.tiny_end {
            self.tiny_pending = false;
        }
        first.start += n;
        if first.start == first.end {
            self.runs.pop_front();
        }
        Some(out)
    }
}

pub(super) struct Assignment {
    pub span: Range<usize>,
    pub received: u64,
    pub confirmed: usize,
    pub sent: Instant,
    pub headers: Option<Instant>,
    pub bounded: bool,
    pub last: Instant,
}

impl Assignment {
    pub fn new(span: Range<usize>) -> Self {
        let now = Instant::now();
        Self {
            span,
            received: 0,
            confirmed: 0,
            sent: now,
            headers: None,
            bounded: false,
            last: now,
        }
    }
    pub fn rate(&self, now: Instant) -> f64 {
        let elapsed = now
            .duration_since(self.headers.unwrap_or(self.sent))
            .as_secs_f64();
        self.received as f64 / elapsed.max(0.001)
    }
    pub fn unconfirmed(&self) -> Range<usize> {
        self.span.start + self.confirmed..self.span.end
    }
    pub fn should_yield(&self, now: Instant, expected: u64, width: u64, idle: &Estimate) -> bool {
        if idle.rate <= 0. || self.received >= expected {
            return false;
        }
        // Don't restart a nearly complete body or churn on short requests.
        let elapsed = now.duration_since(self.sent);
        let delay = now.duration_since(self.last);
        if elapsed < Duration::from_millis(750) {
            return false;
        }
        let residual = expected - self.received;
        let restart = expected - self.confirmed as u64 * width;
        let peer = idle.latency + restart as f64 / idle.rate;
        if delay >= Duration::from_secs(2) && peer < delay.as_secs_f64() {
            return true;
        }
        let rate = self.rate(now);
        if rate <= 0. || rate * 2. >= idle.rate {
            return false;
        }
        residual as f64 / rate > peer + 0.8
    }
}

/// Integrate useful bytes over occupied wall time. Using elapsed seconds
/// rather than request count makes splitting a steady stream score-neutral.
#[derive(Default, Clone, Copy)]
struct Delivery {
    bytes: f64,
    seconds: f64,
    recent: [f64; 2],
}

impl Delivery {
    fn record(&mut self, bytes: u64, elapsed: Duration, complete: bool) {
        // Integrate a constant rate over this attempt with exponential decay.
        // Roughly one long Auto request of history stays relevant.
        const HORIZON: f64 = 12.;
        let seconds = elapsed.as_secs_f64().max(0.001);
        let rate = bytes as f64 / seconds;
        let keep = (-seconds / HORIZON).exp();
        let weight = HORIZON * (1. - keep);
        self.bytes = self.bytes * keep + rate * weight;
        self.seconds = self.seconds * keep + weight;
        self.recent = [if complete { rate } else { 0. }, self.recent[0]];
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct Estimate {
    pub rate: f64,
    delivery: Delivery,
    latest_rate: f64,
    latency: f64,
    last_len: usize,
    expensive_warm: u8,
}

impl Estimate {
    pub fn useful_rate(&self) -> f64 {
        if self.delivery.seconds > 0. {
            self.delivery.bytes / self.delivery.seconds
        } else {
            0.
        }
    }

    pub fn interrupted(&mut self, run: &Assignment, now: Instant, width: u64) {
        // An incomplete block must be replayed. It earns no credit until a
        // later attempt confirms it, but all time spent here still counts.
        self.delivery.record(
            run.confirmed as u64 * width,
            now.saturating_duration_since(run.sent),
            false,
        );
    }

    pub fn observe(&mut self, run: &Assignment, now: Instant) {
        self.delivery
            .record(run.received, now.saturating_duration_since(run.sent), true);
        if run.received == 0 {
            return;
        }
        let rate = run.rate(now);
        self.latest_rate = rate;
        let latency = run
            .headers
            .map(|t| t.duration_since(run.sent).as_secs_f64())
            .unwrap_or(0.);
        // EWMA. Container startup can inflate the first TTFB, so bound its
        // influence and let subsequent samples replace it quickly.
        let weight = if self.rate > 0. { 0.4 } else { 1.0 };
        self.rate += weight * (rate - self.rate);
        self.latency += weight * (latency.min(0.5) - self.latency);
        // Ignore the cold connection. Increase the target body time only
        // when setup is expensive on successive warm requests.
        self.expensive_warm = if self.last_len > 0 && latency >= 0.15 {
            self.expensive_warm.saturating_add(1)
        } else {
            0
        };
        self.last_len = run.span.len();
    }
    pub fn target(&self, width: u64) -> usize {
        if self.rate <= 0. {
            return (4 * MIB / width).max(1) as usize;
        }
        let seconds = if self.expensive_warm >= 2 {
            (1. + 5. * self.latency).min(2.5)
        } else {
            (0.9 + 4. * self.latency).min(2.)
        };
        let max = (16 * MIB / width).max(1) as usize;
        let requested = (self.rate * seconds / width as f64).round() as usize;
        requested.clamp(1, max.min(self.last_len.saturating_mul(2).max(1)))
    }

    fn pooled_bytes(&self) -> f64 {
        let [latest, prior] = self.delivery.recent;
        let mut seconds = 4. + 8. * self.latency;
        // Cold connections need a chance to amortize setup. A failure, on
        // the other hand, starts the next ordinary request at the minimum.
        let mut rate = self.rate.min(1.5 * self.latest_rate);
        if self.delivery.seconds > 0. {
            rate = rate.min(1.25 * self.useful_rate()).min(1.25 * latest);
        }
        let sustained = latest.min(prior);
        if sustained > 0. {
            // Only stretch the horizon after two successful requests. If
            // both can deliver one to two minimum ranges in four seconds,
            // move gradually from 4–8s to 8–10s of useful transfer time.
            // Limit a single burst to the same 1/8 margin as size hysteresis.
            let confidence = (sustained / MIB as f64 - 1.).clamp(0., 1.);
            seconds += confidence * (8. + 4. * self.latency - seconds);
            rate = rate.min(self.useful_rate()).min(sustained * 1.125);
        }
        rate * seconds
    }

    /// Group missing blocks without changing the storage or resume map.
    /// Only a job holding every worker can plan an exclusive final wave.
    pub fn pooled_target(
        &self,
        width: u64,
        request_mib: u64,
        exclusive_share: Option<usize>,
    ) -> usize {
        let blocks = |mib: u64| (mib * MIB / width).max(1) as usize;
        if request_mib != 0 {
            return blocks(request_mib.min(64));
        }
        let floor = blocks(4);
        if self.rate <= 0. {
            return floor;
        }
        // Grow at most 2x per completion, even on a very fast connection.
        let ceiling = blocks(32).min(self.last_len.saturating_mul(2).max(floor));
        let measured = (self.pooled_bytes() / width as f64).round() as usize;
        let mut target = measured.clamp(floor, ceiling);
        // A shared lane may move at the next boundary. Ignore one MiB of
        // extra jitter there, without delaying growth on larger storage blocks.
        let tolerance = if exclusive_share.is_none() {
            (MIB / width) as usize
        } else {
            0
        };
        if (floor..=ceiling).contains(&self.last_len)
            && target.abs_diff(self.last_len) <= (self.last_len / 8).max(tolerance)
        {
            target = self.last_len;
        }
        // Absorb a short final wave only if no peer job needs a worker.
        // Don't lengthen a slow request already held up by the minimum size.
        if let Some(fair) = exclusive_share
            && measured >= target
            && fair > target
            && fair <= ceiling.min(target + target / 4)
        {
            return fair;
        }
        target
    }

    pub fn penalize(&mut self) {
        self.rate *= 0.5;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stable_width_and_maximum_size() {
        for size in [1, 500 * MIB, 501 * MIB, MAX_CHUNKS * MIB] {
            assert_eq!(block_width(size), MIB);
        }
        assert_eq!(block_width(MAX_CHUNKS * MIB + 1), 2 * MIB);
        assert_eq!(block_width(MAX_CHUNKS * 16 * MIB), 16 * MIB);
    }

    #[test]
    fn live_midpoint_uses_current_position_and_keeps_useful_work_on_both_sides() {
        assert_eq!(
            split_keep(23 * MIB + MIB / 4, 64 * MIB, MIB),
            Some(44 * MIB)
        );
        assert_eq!(split_keep(2 * MIB + 1, 30 * MIB + 77, MIB), Some(16 * MIB));
        assert_eq!(split_keep(0, 8 * MIB, MIB), Some(4 * MIB));
        assert_eq!(split_keep(1, 8 * MIB + 1, MIB), None);
        assert_eq!(split_keep(2 * MIB, 9 * MIB, MIB), None);
        assert_eq!(split_keep(5 * MIB, 35 * MIB, 4 * MIB), Some(20 * MIB));
        assert_eq!(split_keep(0, 8 * MIB, 8 * MIB), None);
        assert_eq!(split_keep(0, 64 * MIB, 0), None);
        assert_eq!(split_keep(u64::MAX - 1, u64::MAX, MIB), None);
    }

    #[test]
    fn spread_reserves_disjoint_halves_then_quarters_and_keeps_the_short_tail() {
        let mut q = Pending::new(&[b'0'; 65], Some(64 * MIB + 137), MIB);
        assert!(q.spread_ready(MIB, 4));
        for (i, span) in [0..16, 32..48, 16..32, 48..65].into_iter().enumerate() {
            assert_eq!(q.claim_spread(128, 4 - i), Some(span));
        }
        assert!(q.is_empty());
        // Only after the active writer acknowledges its new prefix.
        q.put_back(56..65);
        assert!(q.spread_ready(MIB, 1));
        assert_eq!(q.claim_spread(128, 1), Some(56..65));
        assert!(q.is_empty());
        let mut too_short = Pending::new(&[b'0'; 8], Some(7 * MIB + 1), MIB);
        assert!(!too_short.spread_ready(MIB, 1));
        assert_eq!(too_short.claim(7, 1, 1, 0), Some(0..8));
    }

    #[test]
    fn fragmented_resume_uses_largest_holes_and_never_crosses_a_completed_block() {
        let mut states = [b'2'; 128];
        for gap in [0..3, 4..20, 28..92, 100..112, 115..119, 122..128] {
            states[gap].fill(b'0');
        }
        let mut q = Pending::new(&states, Some(128 * MIB), MIB);
        assert!(q.spread_ready(MIB, 4));
        for (i, expected) in [28..44, 60..92, 4..20, 44..60].into_iter().enumerate() {
            assert_eq!(q.claim_spread(128, 4 - i), Some(expected.clone()));
            states[expected].fill(b'2');
        }
        assert_eq!(q.claim_spread(128, 1), Some(100..112));
        states[100..112].fill(b'2');
        assert!(!q.spread_ready(MIB, 1));
        while let Some(span) = q.claim(4, 1, 1, 0) {
            assert!(states[span.clone()].iter().all(|&b| b == b'0'));
            states[span].fill(b'2');
        }
        assert!(q.is_empty() && states.iter().all(|&b| b == b'2'));
    }

    #[test]
    fn capped_sessions_spread_again_and_manual_switch_preserves_every_unclaimed_block() {
        let mut q = Pending::new(&[b'0'; 512], Some(512 * MIB), MIB);
        assert!(q.spread_ready(MIB, 1));
        assert_eq!(q.claim_spread(128, 1), Some(0..128));
        assert_eq!(q.claim_spread(128, 1), Some(320..448));
        let mut missing = [false; 512];
        missing[128..320].fill(true);
        missing[448..512].fill(true);
        while let Some(span) = q.claim(8, 1, 1, 0) {
            assert!(span.len() <= 8 && missing[span.clone()].iter().all(|&b| b));
            missing[span].fill(false);
        }
        assert!(q.is_empty() && missing.iter().all(|&b| !b));

        let mut q = Pending::new(&[b'0'; 129], Some(128 * MIB + 1), MIB);
        assert!(q.spread_ready(MIB, 1));
        assert_eq!(q.claim_spread(128, 1), Some(0..124));
        assert_eq!(q.claim(4, 1, 1, 0), Some(124..129));
        assert!(q.is_empty());
    }

    #[test]
    fn short_tail_joins_neighbor_and_holes_stay_skipped() {
        let mut q = Pending::new(b"00002200000", Some(10 * MIB + 137), MIB);
        assert_eq!(q.claim(4, 1, 1, 0), Some(0..4));
        assert_eq!(q.claim(4, 1, 1, 0), Some(6..11));
        assert!(q.is_empty());
        let mut q = Pending::new(b"00000000", Some(8 * MIB), MIB);
        for i in 0..4 {
            let start = i * 2;
            assert_eq!(q.claim(16, 4, 4 - i, start), Some(start..start + 2));
        }
        assert!(q.is_empty());
        let mut q = Pending::new(b"00000000000000000", Some(16 * MIB + 5), MIB);
        for i in 0..4 {
            let start = i * 4;
            let stop = if i == 3 { 17 } else { start + 4 };
            assert_eq!(q.claim(16, 4, 1, start), Some(start..stop));
        }
        assert!(q.is_empty());
    }

    #[test]
    fn costly_warm_setups_raise_the_bounded_target() {
        let mut e = Estimate::default();
        let mut r = Assignment::new(0..4);
        r.headers = Some(r.sent + Duration::from_millis(250));
        r.received = 4 * MIB;
        e.observe(&r, r.sent + Duration::from_millis(2250));
        assert_eq!(e.target(MIB), 4);
        e.observe(&r, r.sent + Duration::from_millis(2250));
        assert_eq!(e.target(MIB), 4);
        e.observe(&r, r.sent + Duration::from_millis(2250));
        assert_eq!(e.target(MIB), 5);
    }

    fn finish(e: &mut Estimate, blocks: usize, setup_ms: u64, body_ms: u64) {
        let mut r = Assignment::new(0..blocks);
        r.headers = Some(r.sent + Duration::from_millis(setup_ms));
        r.received = blocks as u64 * MIB;
        e.observe(&r, r.sent + Duration::from_millis(setup_ms + body_ms));
    }

    #[test]
    fn delivery_prefers_less_setup_over_a_faster_body_and_is_split_neutral() {
        let mut fast_body = Estimate::default();
        let mut productive = Estimate::default();
        finish(&mut fast_body, 4, 800, 2000);
        finish(&mut productive, 4, 50, 2200);
        assert!(fast_body.rate > productive.rate);
        assert!(fast_body.useful_rate() < productive.useful_rate());
        assert!((productive.useful_rate() - 4. * MIB as f64 / 2.25).abs() < 1e-6);

        let mut split = productive;
        finish(&mut productive, 8, 0, 4000);
        for _ in 0..4 {
            finish(&mut split, 2, 0, 1000);
        }
        assert!((split.useful_rate() - productive.useful_rate()).abs() < 1e-6);
    }

    #[test]
    fn interruptions_charge_all_time_but_only_retained_bytes() {
        let mut e = Estimate::default();
        let mut run = Assignment::new(0..4);
        run.received = MIB + MIB / 2;
        run.confirmed = 1;
        e.interrupted(&run, run.sent + Duration::from_secs(2), MIB);
        assert!((e.useful_rate() - MIB as f64 / 2.).abs() < 1e-6);
        // The next request replays the half block and retains three more.
        finish(&mut e, 3, 250, 5750);
        assert!((e.useful_rate() - MIB as f64 / 2.).abs() < 1e-6);
        run.confirmed = 0;
        e.interrupted(&run, run.sent + Duration::from_secs(5), MIB);
        assert!(e.useful_rate() < MIB as f64 / 3.);
        assert_eq!(e.pooled_target(MIB, 0, None), 4);
        assert_eq!(e.pooled_target(MIB, 32, None), 32);
    }

    #[test]
    fn sustained_fast_requests_grow_but_a_single_burst_does_not() {
        for setup in [300, 350] {
            let mut e = Estimate::default();
            finish(&mut e, 4, setup, 2000);
            assert_eq!(e.pooled_target(MIB, 0, None), 8);
            finish(&mut e, 8, setup, 4000);
            let next = e.pooled_target(MIB, 0, None);
            assert!((15..=16).contains(&next));
            finish(&mut e, next, setup, next as u64 * 500);
            assert!((15..=18).contains(&e.pooled_target(MIB, 0, None)));
            finish(&mut e, 16, setup, 32000);
            assert_eq!(e.pooled_target(MIB, 0, None), 4);
            finish(&mut e, 4, setup, 100);
            assert_eq!(e.pooled_target(MIB, 0, None), 4);
        }
    }

    #[test]
    fn pooled_ranges_grow_with_body_rate_and_setup_cost_but_back_off_quickly() {
        let mut e = Estimate::default();
        assert_eq!(e.pooled_target(MIB, 0, Some(usize::MAX)), 4);
        for (len, expected) in [(4, 8), (8, 16), (16, 32), (32, 32)] {
            let mut r = Assignment::new(0..len);
            r.headers = Some(r.sent + Duration::from_millis(100));
            r.received = len as u64 * MIB;
            e.observe(&r, r.sent + Duration::from_millis(100 + 100 * len as u64));
            assert_eq!(e.pooled_target(MIB, 0, Some(usize::MAX)), expected);
        }
        let mut slow = Assignment::new(0..32);
        slow.headers = Some(slow.sent + Duration::from_millis(100));
        slow.received = 32 * MIB;
        e.observe(&slow, slow.sent + Duration::from_millis(64100));
        assert_eq!(e.pooled_target(MIB, 0, Some(usize::MAX)), 4);
        assert_eq!(e.pooled_target(16 * MIB, 0, Some(usize::MAX)), 1);

        let target = |latency_ms| {
            let mut r = Assignment::new(0..8);
            r.headers = Some(r.sent + Duration::from_millis(latency_ms));
            r.received = 8 * MIB;
            let mut e = Estimate::default();
            e.observe(&r, r.sent + Duration::from_millis(latency_ms + 4000));
            e.pooled_target(MIB, 0, Some(usize::MAX))
        };
        assert_eq!(target(0), 8);
        assert_eq!(target(60), 8); // Ignore a one-block fluctuation.
        assert_eq!(target(250), 12);
        assert_eq!(target(900), 16);
    }

    #[test]
    fn competing_jobs_avoid_marginal_growth_and_leave_the_tail_available() {
        let e = Estimate {
            rate: MIB as f64,
            latest_rate: MIB as f64,
            last_len: 4,
            latency: 0.16,
            ..Estimate::default()
        };
        assert_eq!(e.pooled_target(MIB, 0, None), 4);
        assert_eq!(e.pooled_target(MIB, 0, Some(6)), 6);
        assert_eq!(e.pooled_target(MIB, 16, None), 16);
        let fast = Estimate {
            rate: 8. * MIB as f64,
            latest_rate: 8. * MIB as f64,
            ..e
        };
        assert_eq!(fast.pooled_target(MIB, 0, None), 8);
        let costly = Estimate { latency: 0.25, ..e };
        assert_eq!(costly.pooled_target(MIB, 0, None), 6);
        assert_eq!(
            Estimate {
                last_len: 2,
                ..costly
            }
            .pooled_target(2 * MIB, 0, None),
            3
        );
    }

    #[test]
    fn auto_absorbs_a_small_final_wave_without_stranding_peers_or_crossing_holes() {
        let e = Estimate {
            rate: MIB as f64,
            latest_rate: MIB as f64,
            last_len: 5,
            latency: 0.16,
            ..Estimate::default()
        };
        // Two lanes with 12 blocks formerly took 5 + 5, then 2 more.
        let mut q = Pending::new(b"0000000000000", Some(12 * MIB + 137), MIB);
        for (in_flight, expected) in [(0, 0..6), (6, 6..13)] {
            let desired = e.pooled_target(MIB, 0, Some(q.fair_share(2, in_flight)));
            assert_eq!(desired, 6);
            assert_eq!(q.claim(desired, 2, 1, in_flight), Some(expected));
        }
        assert!(q.is_empty());
        let mut holes = Pending::new(b"00002200000000", Some(14 * MIB), MIB);
        let desired = e.pooled_target(MIB, 0, Some(holes.fair_share(2, 0)));
        assert_eq!(holes.claim(desired, 2, 2, 0), Some(0..4));
        assert_eq!(e.pooled_target(MIB, 0, Some(7)), 5);
        assert_eq!(e.pooled_target(MIB, 4, Some(5)), 4);
        assert_eq!(Estimate::default().pooled_target(MIB, 0, Some(5)), 4);
        let slow = Estimate {
            latest_rate: MIB as f64 / 4.,
            ..e
        };
        assert_eq!(slow.pooled_target(MIB, 0, Some(5)), 4);
        let fast = Estimate {
            rate: 64. * MIB as f64,
            latest_rate: 64. * MIB as f64,
            ..e
        };
        assert_eq!(fast.pooled_target(MIB, 0, Some(11)), 10);
        assert_eq!(
            Estimate {
                last_len: 32,
                ..fast
            }
            .pooled_target(MIB, 0, Some(33)),
            32
        );
    }

    #[test]
    fn manual_targets_group_stable_blocks_and_leave_a_fair_tail() {
        let e = Estimate::default();
        for size in [1, 2, 4, 8, 16, 32, 64] {
            assert_eq!(e.pooled_target(MIB, size, Some(usize::MAX)), size as usize);
        }
        assert_eq!(e.pooled_target(16 * MIB, 1, Some(usize::MAX)), 1);
        assert_eq!(e.pooled_target(4 * MIB, 64, Some(usize::MAX)), 16);
        let mut q = Pending::new(b"000220000", Some(9 * MIB), MIB);
        let desired = e.pooled_target(MIB, 64, Some(usize::MAX));
        assert_eq!(q.claim(desired, 2, 2, 0), Some(0..3));
        assert_eq!(q.claim(desired, 2, 1, 3), Some(5..9));
        assert!(q.is_empty());
    }

    #[test]
    fn estimates_grow_shrink_and_avoid_unnecessary_yields() {
        let mut e = Estimate::default();
        let mut r = Assignment::new(0..4);
        r.headers = Some(r.sent + Duration::from_millis(100));
        r.received = 4 * MIB;
        e.observe(&r, r.sent + Duration::from_millis(200));
        assert_eq!(e.target(MIB), 8);
        let mut slow = Estimate::default();
        slow.observe(&r, r.sent + Duration::from_secs(10));
        assert_eq!(slow.target(MIB), 1);
        r.received = MIB;
        r.confirmed = 1;
        assert!(!r.should_yield(r.sent + Duration::from_millis(500), 4 * MIB, MIB, &e));
        assert!(r.should_yield(r.sent + Duration::from_millis(1100), 4 * MIB, MIB, &e));
        assert!(!r.should_yield(r.sent + Duration::from_millis(1100), 4 * MIB, MIB, &slow));
    }
}
