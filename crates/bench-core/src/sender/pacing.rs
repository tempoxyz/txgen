//! Account for send credit discarded by a constant-rate token bucket.
//!
//! A refill can cover several trips through the queue. Record which gates stopped
//! dispatch since the previous refill, not how long any one of them held it up.

use std::time::{Instant, SystemTime};

use serde::Serialize;

#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum Gate {
    #[default]
    None,
    Pending,
    Rpc,
    Keys,
    Multiple,
}

#[derive(Clone, Copy, Default, Serialize)]
struct Snapshot {
    started_ms: u64,
    elapsed_ns: u64,
    granted: u64,
    delays: u64,
    balance: f64,
    lost: f64,
    pending: f64,
    rpc: f64,
    keys: f64,
    multiple: f64,
    ungated: f64,
    outside_sender: f64,
    after_delay: f64,
}

#[derive(Default)]
pub(super) struct Pacing {
    start: Option<Instant>,
    stopped_by: Gate,
    input: Option<(Instant, Instant)>,
    delayed: bool,
    totals: Snapshot,
    samples: Vec<Snapshot>,
}

impl Pacing {
    pub(super) fn await_input(&mut self) {
        let now = Instant::now();
        self.input = Some((now, now));
    }

    pub(super) fn input_ready(&mut self) {
        if let Some((_, end)) = &mut self.input {
            *end = Instant::now();
        }
    }

    pub(super) fn blocked(&mut self, gate: Gate) {
        if self.stopped_by == Gate::None {
            self.stopped_by = gate;
        } else if self.stopped_by != gate {
            self.stopped_by = Gate::Multiple;
        }
    }

    pub(super) fn observe(
        &mut self,
        now: Instant,
        lost: f64,
        balance: f64,
        granted: bool,
        rate: f64,
    ) {
        let was_delayed = std::mem::replace(&mut self.delayed, !granted);
        let input = self.input.take();
        let gate = std::mem::take(&mut self.stopped_by);
        let start = self.start.get_or_insert_with(|| {
            self.totals.started_ms = crate::clock::unix_ms(SystemTime::now());
            now
        });
        let elapsed = now.duration_since(*start);
        let t = &mut self.totals;
        t.elapsed_ns = elapsed.as_nanos() as u64;
        t.granted += u64::from(granted);
        t.delays += u64::from(!granted);
        t.balance = balance;

        // The limiter can be constructed long before the first request.
        // Ignore overflow from setup, when there's no work to dispatch.
        if lost > 0.0 && !self.samples.is_empty() {
            t.lost += lost;
            match gate {
                Gate::None => {
                    t.ungated += lost;
                    if let Some((start, end)) = input {
                        // Tokens are discarded only after the bucket fills.
                        // Intersect that tail with the time between send calls.
                        // This includes reading and decoding input, reporting
                        // progress, and time the task spent off CPU.
                        let overflow_since =
                            |time| (now.duration_since(time).as_secs_f64() * rate).min(lost);
                        t.outside_sender += overflow_since(start) - overflow_since(end);
                    } else if was_delayed {
                        t.after_delay += lost;
                    }
                }
                Gate::Pending => t.pending += lost,
                Gate::Rpc => t.rpc += lost,
                Gate::Keys => t.keys += lost,
                Gate::Multiple => t.multiple += lost,
            }
        }

        // Reuse the limiter's timestamp. Logging here would stall the sender.
        if self
            .samples
            .last()
            .is_none_or(|last| last.elapsed_ns / 1_000_000_000 < elapsed.as_secs())
        {
            self.samples.push(*t);
        }
    }

    pub(super) fn report(&mut self) {
        if self.samples.is_empty() {
            return;
        }
        if self
            .samples
            .last()
            .is_some_and(|s| s.granted != self.totals.granted || s.delays != self.totals.delays)
        {
            self.samples.push(self.totals);
        }
        for sample in &self.samples {
            if let Ok(json) = serde_json::to_string(sample) {
                tracing::info!("sender pacing: {json}");
            }
        }
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sender::RateLimiterState;
    use std::time::Duration;

    #[test]
    fn overflow_counts_only_workload_time_and_partitions_mixed_stops() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let mut bucket = RateLimiterState { tokens: 10.0, last_refill: now, started: None };
        let mut send = |pacing: &mut Pacing, ms| {
            let at = now + Duration::from_millis(ms);
            let lost = bucket.refill(at, 1000.0, 10.0);
            bucket.tokens -= 1.0;
            pacing.observe(at, lost, bucket.tokens, true, 1000.0);
        };

        send(&mut pacing, 200);
        assert_eq!(pacing.totals.lost, 0.0);
        pacing.blocked(Gate::Pending);
        pacing.blocked(Gate::Pending);
        send(&mut pacing, 211);
        pacing.blocked(Gate::Keys);
        pacing.blocked(Gate::Rpc);
        send(&mut pacing, 215);
        send(&mut pacing, 1200);

        let t = pacing.totals;
        assert_eq!(pacing.samples.len(), 2);
        assert_eq!(t.pending, 10.0);
        assert_eq!(t.multiple, 3.0);
        assert_eq!(t.ungated, 984.0);
        assert_eq!(t.lost + t.balance + (t.granted - 1) as f64, 1000.0 + 9.0);
    }

    #[test]
    fn a_refill_without_a_grant_ends_the_previous_gap() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        pacing.observe(now, 0.0, 0.0, true, 1000.0);
        pacing.blocked(Gate::Rpc);
        pacing.observe(now, 0.0, 0.5, false, 1000.0);
        pacing.observe(now + Duration::from_secs(1), 3.5, 9.0, true, 1000.0);
        assert_eq!(pacing.totals.delays, 1);
        assert_eq!(pacing.totals.rpc, 0.0);
        assert_eq!(pacing.totals.ungated, 3.5);
        assert_eq!(pacing.totals.after_delay, 3.5);
    }

    #[test]
    fn reading_input_only_loses_credit_while_the_bucket_is_full() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        pacing.observe(now, 0.0, 0.0, true, 1000.0);
        // At 1,000/s, the bucket fills after 10 ms. Only the last
        // 4 ms of this 13 ms input read can account for lost credit.
        pacing.input = Some((now + Duration::from_millis(1), now + Duration::from_millis(14)));
        pacing.observe(now + Duration::from_millis(17), 7.0, 9.0, true, 1000.0);
        assert_eq!(pacing.totals.outside_sender, 4.0);
        assert_eq!(pacing.totals.ungated, 7.0);
    }
}
