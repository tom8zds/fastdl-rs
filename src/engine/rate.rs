//! Display rates use actual wall time including request setup and idle gaps.
//! Keep them separate from the body-only recovery and sizing estimates.
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(5);

pub(super) fn average(bytes: u64, elapsed: Duration) -> f64 {
    if elapsed.is_zero() {
        return 0.;
    }
    bytes as f64 / elapsed.as_secs_f64()
}

pub(super) struct Window {
    samples: VecDeque<(Instant, u64)>,
    pub speed: f64,
}

impl Window {
    pub fn new(started: Instant, initial: u64) -> Self {
        Self {
            samples: VecDeque::from([(started, initial)]),
            speed: 0.,
        }
    }

    /// Sample on the regular report tick, never on ownership notifications.
    /// If a retry rolls progress back, wait for it to catch up before counting
    /// new traffic. Replayed bytes cannot produce a second speed burst.
    pub fn sample(&mut self, now: Instant, bytes: u64) -> f64 {
        let bytes = self.samples.back().map_or(bytes, |&(_, n)| bytes.max(n));
        self.samples.push_back((now, bytes));
        while self.samples.len() > 2 && now.duration_since(self.samples[1].0) >= WINDOW {
            self.samples.pop_front();
        }
        let (first, start) = self.samples[0];
        let elapsed = now.duration_since(first);
        self.speed = if elapsed <= WINDOW {
            average(bytes - start, elapsed)
        } else {
            // The oldest interval straddles the cutoff. Include only its
            // in-window fraction so uneven report times don't move the rate.
            let (next, end) = self.samples[1];
            let overlap = WINDOW - now.duration_since(next);
            let partial = average(end - start, next.duration_since(first)) * overlap.as_secs_f64();
            ((bytes - end) as f64 + partial) / WINDOW.as_secs_f64()
        };
        self.speed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn near(rate: f64, expected: f64) {
        assert!((rate - expected).abs() < 1e-6, "{rate} != {expected}");
    }

    #[test]
    fn uneven_intervals_and_request_boundaries_preserve_actual_throughput() {
        let start = Instant::now();
        let mut meter = Window::new(start, 10_000);
        for ms in [100, 650, 1020, 3000, 4999, 5090, 6000, 8160, 10200] {
            near(
                meter.sample(start + Duration::from_millis(ms), 10_000 + 3 * ms),
                3000.,
            );
        }
        let last = start + Duration::from_millis(10200);
        near(meter.sample(last + Duration::from_secs(1), 40_600), 2400.);
        near(meter.sample(last + Duration::from_secs(5), 40_600), 0.);
        near(meter.sample(last + Duration::from_secs(6), 43_600), 600.);
    }

    #[test]
    fn warmup_stalls_rollbacks_and_replays_never_make_extra_progress() {
        let start = Instant::now();
        let mut meter = Window::new(start, 0);
        let mut sample = |sec, bytes| meter.sample(start + Duration::from_secs(sec), bytes);
        near(sample(0, 0), 0.);
        near(sample(1, 0), 0.);
        near(sample(2, 2000), 1000.);
        near(sample(3, 1000), 2000. / 3.);
        near(sample(7, 1000), 0.);
        near(sample(8, 2000), 0.);
        near(sample(9, 2500), 100.);
        near(average(2500, Duration::from_secs(9)), 2500. / 9.);
        near(sample(40, 2500), 0.);
    }
}
