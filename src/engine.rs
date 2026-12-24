//! Load generation: drives virtual users according to the configured load.

use std::collections::{BTreeMap, VecDeque};
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until};

use crate::{Config, Load, Sample, SampleOutcome, Stage, Trend, User};

/// [`Load::Ramping`] stops once the measured rate was more than this many seconds of the ramp
/// behind the generated one, for as many seconds in a row.
const MAX_LAG: u32 = 3;

/// How often [`Load::Ramping`] compares the rates, each time over the time since the last one.
const RATE_WINDOW: Duration = Duration::from_secs(1);

/// Upper bound on the duration of [`Load::Ramping`], which normally stops long before.
const MAX_RAMPING: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// Everything recorded during one measured phase.
#[derive(Default)]
pub(crate) struct Record {
    /// Durations of the requests that got a response.
    pub(crate) durations: Trend,
    pub(crate) errors: BTreeMap<String, u64>,
    /// Arrivals that found no idle virtual user.
    pub(crate) dropped: u64,
    pub(crate) elapsed: Duration,
}

impl Record {
    fn add(&mut self, outcome: Outcome) {
        match outcome.result {
            Ok(()) => self.durations.record(outcome.duration),
            Err(error) => *self.errors.entry(error).or_default() += 1,
        }
    }
}

struct Outcome {
    duration: Duration,
    result: Result<(), String>,
}

/// A virtual user reporting back: it finished a request (or got ready) and is idle again.
struct Done {
    vu: usize,
    outcome: Option<Outcome>,
    /// The code of the benchmark panicked, so this virtual user is gone.
    panicked: bool,
}

/// How a virtual user reports back.
struct Reporter {
    vu: usize,
    done: mpsc::UnboundedSender<Done>,
}

impl Reporter {
    /// Returns whether the engine is still there.
    fn report(&self, outcome: Option<Outcome>) -> bool {
        let done = Done {
            vu: self.vu,
            outcome,
            panicked: false,
        };
        self.done.send(done).is_ok()
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Fails if the engine is gone already.
            let _ = self.done.send(Done {
                vu: self.vu,
                outcome: None,
                panicked: true,
            });
        }
    }
}

enum Phase {
    /// Every virtual user sends its next request as soon as the last one finished.
    Closed,
    /// Requests arrive on a schedule, independent of how fast they complete.
    Open {
        ramps: Vec<Ramp>,
        /// Ends the phase early, once the target cannot keep up.
        monitor: Option<RateMonitor>,
    },
    /// Like `Closed`, but ends once this many requests were sent instead of at a deadline.
    Iterations(u64),
}

/// A linear change of the arrival rate (requests per second) over `duration`.
#[derive(Clone, Copy)]
struct Ramp {
    duration: f64,
    from: f64,
    to: f64,
}

/// Compares the generated with the measured rate during a ramp.
struct RateMonitor {
    ramp: Ramp,
    /// Offset of the end of the last window, and the responses received until then.
    last: Option<(f64, u64)>,
    /// Number of windows in a row, up to the last one, in which the target was too far behind.
    behind: u32,
}

impl RateMonitor {
    fn new(ramp: Ramp) -> Self {
        RateMonitor {
            ramp,
            last: None,
            behind: 0,
        }
    }

    /// Whether the target fell behind, given the `responses` received until `offset` into the
    /// ramp.
    fn saturated(&mut self, offset: Duration, responses: u64) -> bool {
        let offset = offset.as_secs_f64();
        let Some((start, before)) = self.last else {
            // Skip the first window, in which responses lag behind by their latency.
            if offset >= RATE_WINDOW.as_secs_f64() {
                self.last = Some((offset, responses));
            }
            return false;
        };
        let elapsed = offset - start;
        if elapsed < RATE_WINDOW.as_secs_f64() {
            return false;
        }
        self.last = Some((offset, responses));
        // The rate is linear, so its average over the window is the rate in the middle of it.
        let Ramp { duration, from, to } = self.ramp;
        let slope = (to - from) / duration;
        let generated = from + slope * (start + elapsed / 2.0);
        let measured = (responses - before) as f64 / elapsed;
        if generated - measured > f64::from(MAX_LAG) * slope {
            self.behind += 1;
        } else {
            self.behind = 0;
        }
        self.behind >= MAX_LAG
    }
}

/// Runs the warm-up, then `warmed_up`, and then the measured phase, reporting every request of the
/// measured phase to `observer` as it completes.
pub(crate) fn run<U: User>(
    runtime: &Runtime,
    config: &Config,
    users: impl FnMut(usize) -> U,
    routine: impl FnMut() -> U::Request,
    warmed_up: impl FnOnce(),
    observer: Option<std_mpsc::Sender<Sample>>,
) -> Record {
    let mut engine = runtime.block_on(async {
        let mut engine = Engine::start(config, users, routine).await;
        if !config.warm_up_time.is_zero() {
            engine.phase(Phase::Closed, config.warm_up_time).await;
        }
        engine
    });
    // Outside of the runtime, so that it may block.
    warmed_up();
    engine.observer = observer;
    let (phase, duration) = measured_phase(&config.load);
    runtime.block_on(engine.phase(phase, duration))
}

/// The phase that generates `load`, and how long it takes.
fn measured_phase(load: &Load) -> (Phase, Duration) {
    let (phase, duration) = match load {
        Load::ConstantVus { duration } => (Phase::Closed, *duration),
        Load::ConstantArrivalRate { rate, duration } => (
            Phase::Open {
                ramps: vec![Ramp {
                    duration: duration.as_secs_f64(),
                    from: *rate as f64,
                    to: *rate as f64,
                }],
                monitor: None,
            },
            *duration,
        ),
        Load::CustomEnvelope { start_rate, stages } => {
            let mut from = *start_rate as f64;
            let ramps = stages
                .iter()
                .map(|&Stage { duration, target }| {
                    let ramp = Ramp {
                        duration: duration.as_secs_f64(),
                        from,
                        to: target as f64,
                    };
                    from = target as f64;
                    ramp
                })
                .collect();
            (
                Phase::Open {
                    ramps,
                    monitor: None,
                },
                stages.iter().map(|stage| stage.duration).sum(),
            )
        }
        Load::Ramping {
            start_rate,
            inc_per_s,
        } => {
            assert!(*inc_per_s > 0, "gumo: inc_per_s must be positive");
            let (from, duration) = (*start_rate as f64, MAX_RAMPING.as_secs_f64());
            let ramp = Ramp {
                duration,
                from,
                to: from + *inc_per_s as f64 * duration,
            };
            let phase = Phase::Open {
                ramps: vec![ramp],
                monitor: Some(RateMonitor::new(ramp)),
            };
            (phase, MAX_RAMPING)
        }
        // Not bound by time: the phase ignores its duration.
        Load::SharedIterations { iterations } => (Phase::Iterations(*iterations), Duration::ZERO),
    };
    (phase, duration)
}

struct Engine<U: User, F> {
    routine: F,
    /// One request channel per virtual user.
    vus: Vec<mpsc::Sender<U::Request>>,
    idle: VecDeque<usize>,
    /// When each virtual user was handed its current request.
    sent: Vec<Instant>,
    done: mpsc::UnboundedReceiver<Done>,
    observer: Option<std_mpsc::Sender<Sample>>,
    /// Start of the current phase; samples are reported relative to it.
    phase_start: Instant,
}

impl<U: User, F: FnMut() -> U::Request> Engine<U, F> {
    /// Spawns the virtual users and waits until all of them are ready.
    async fn start(config: &Config, mut users: impl FnMut(usize) -> U, routine: F) -> Self {
        assert!(config.vus > 0, "gumo: vus must be positive");
        let (done_tx, done) = mpsc::unbounded_channel();
        let vus: Vec<_> = (0..config.vus)
            .map(|vu| {
                let (tx, rx) = mpsc::channel(1);
                let reporter = Reporter {
                    vu,
                    done: done_tx.clone(),
                };
                tokio::spawn(virtual_user(users(vu), rx, reporter));
                tx
            })
            .collect();
        let mut engine = Engine {
            routine,
            idle: VecDeque::with_capacity(vus.len()),
            sent: vec![Instant::now(); vus.len()],
            vus,
            done,
            observer: None,
            phase_start: Instant::now(),
        };
        while engine.idle.len() < engine.vus.len() {
            let Done {
                vu,
                outcome,
                panicked,
            } = engine.recv().await;
            assert!(!panicked, "gumo: a virtual user panicked");
            if let Some(Outcome { result: Err(e), .. }) = outcome {
                panic!("gumo: {e}");
            }
            engine.idle.push_back(vu);
        }
        engine
    }

    async fn recv(&mut self) -> Done {
        self.done
            .recv()
            .await
            .expect("gumo: all virtual users stopped")
    }

    fn handle(&mut self, done: Done, record: &mut Record) {
        assert!(!done.panicked, "gumo: a request panicked");
        if let Some(outcome) = done.outcome {
            if self.observer.is_some() {
                let outcome = match &outcome.result {
                    Ok(()) => SampleOutcome::Response {
                        duration: outcome.duration,
                    },
                    Err(error) => SampleOutcome::Error(error.clone()),
                };
                self.observe(self.sent[done.vu], outcome);
            }
            record.add(outcome);
        }
        self.idle.push_back(done.vu);
    }

    fn observe(&mut self, at: Instant, outcome: SampleOutcome) {
        let Some(observer) = &self.observer else {
            return;
        };
        let sample = Sample {
            offset: at.saturating_duration_since(self.phase_start),
            outcome,
        };
        if observer.send(sample).is_err() {
            // Nobody is listening anymore.
            self.observer = None;
        }
    }

    /// Hands the next request to an idle virtual user, if there is one.
    fn dispatch(&mut self) -> bool {
        let Some(vu) = self.idle.pop_front() else {
            return false;
        };
        let request = (self.routine)();
        self.sent[vu] = Instant::now();
        self.vus[vu]
            .try_send(request)
            .expect("gumo: an idle virtual user is not ready");
        self.observe(self.sent[vu], SampleOutcome::Sent);
        true
    }

    async fn phase(&mut self, phase: Phase, duration: Duration) -> Record {
        let mut record = Record::default();
        let start = Instant::now();
        self.phase_start = start;
        let deadline = start + duration;
        match phase {
            Phase::Closed => loop {
                if Instant::now() >= deadline {
                    break;
                }
                while self.dispatch() {}
                tokio::select! {
                    done = self.recv() => self.handle(done, &mut record),
                    _ = sleep_until(deadline) => break,
                }
            },
            Phase::Iterations(iterations) => {
                let mut sent = 0;
                while sent < iterations {
                    while sent < iterations && self.dispatch() {
                        sent += 1;
                    }
                    let done = self.recv().await;
                    self.handle(done, &mut record);
                }
            }
            Phase::Open { ramps, mut monitor } => {
                let mut deadline = deadline;
                for offset in arrivals(ramps) {
                    let sleep = sleep_until(start + offset);
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            done = self.recv() => self.handle(done, &mut record),
                            _ = &mut sleep => break,
                        }
                    }
                    while let Ok(done) = self.done.try_recv() {
                        self.handle(done, &mut record);
                    }
                    if let Some(monitor) = &mut monitor
                        && monitor.saturated(start.elapsed(), record.durations.count())
                    {
                        deadline = Instant::now();
                        break;
                    }
                    if !self.dispatch() {
                        record.dropped += 1;
                        self.observe(start + offset, SampleOutcome::Dropped);
                    }
                }
                let sleep = sleep_until(deadline);
                tokio::pin!(sleep);
                loop {
                    tokio::select! {
                        done = self.recv() => self.handle(done, &mut record),
                        _ = &mut sleep => break,
                    }
                }
            }
        }
        // Requests started before the deadline still count.
        while self.idle.len() < self.vus.len() {
            let done = self.recv().await;
            self.handle(done, &mut record);
        }
        record.elapsed = start.elapsed();
        record
    }
}

async fn virtual_user<U: User>(
    mut user: U,
    mut requests: mpsc::Receiver<U::Request>,
    reporter: Reporter,
) {
    let failed = |error: U::Error| Outcome {
        duration: Duration::ZERO,
        result: Err(error.to_string()),
    };
    if !reporter.report(user.ready().await.err().map(failed)) {
        return;
    }
    while let Some(request) = requests.recv().await {
        let outcome = match user.ready().await {
            Err(error) => failed(error),
            Ok(()) => {
                let start = Instant::now();
                let result = user.send(request).await;
                Outcome {
                    duration: start.elapsed(),
                    result: result.map_err(|error| error.to_string()),
                }
            }
        };
        if !reporter.report(Some(outcome)) {
            return;
        }
    }
}

/// Offsets from the phase start at which requests arrive.
///
/// The `n`-th request (counting from 0) arrives when the integral of the arrival rate reaches
/// `n + 1/2`, which spaces a constant rate evenly and sends nothing at a rate of zero.
fn arrivals(ramps: Vec<Ramp>) -> impl Iterator<Item = Duration> {
    let mut ramps = ramps.into_iter();
    let mut ramp = ramps.next();
    // Offset and integrated arrivals at the start of the current ramp.
    let mut start = 0.0;
    let mut arrived = 0.0;
    let mut n = 0u64;
    std::iter::from_fn(move || {
        loop {
            let Ramp { duration, from, to } = ramp?;
            let from = from.max(0.0);
            let to = to.max(0.0);
            // Solve from * t + slope / 2 * t^2 = remaining for t.
            let remaining = n as f64 + 0.5 - arrived;
            let slope = (to - from) / duration;
            let discriminant = from * from + 2.0 * slope * remaining;
            let t = if remaining <= 0.0 {
                0.0
            } else if discriminant < 0.0 || from + discriminant.sqrt() <= 0.0 {
                f64::INFINITY
            } else {
                // Numerically stable form of (-from + sqrt(discriminant)) / slope.
                2.0 * remaining / (from + discriminant.sqrt())
            };
            if t < duration {
                n += 1;
                return Some(Duration::from_secs_f64(start + t));
            }
            start += duration;
            arrived += (from + to) / 2.0 * duration;
            ramp = ramps.next();
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count(ramps: &[(f64, f64, f64)]) -> usize {
        let ramps = ramps
            .iter()
            .map(|&(duration, from, to)| Ramp { duration, from, to })
            .collect();
        let offsets: Vec<_> = arrivals(ramps).collect();
        assert!(offsets.windows(2).all(|w| w[0] <= w[1]));
        offsets.len()
    }

    #[test]
    fn constant_rate() {
        assert_eq!(count(&[(2.0, 100.0, 100.0)]), 200);
        assert_eq!(count(&[(2.0, 0.0, 0.0)]), 0);
    }

    #[test]
    fn ramps() {
        assert_eq!(count(&[(1.0, 0.0, 100.0), (1.0, 100.0, 0.0)]), 100);
        assert_eq!(count(&[(1.0, 0.0, 0.0), (1.0, 0.0, 10.0)]), 5);
        assert_eq!(count(&[(4.0, 50.0, 0.0)]), 100);
    }

    /// Feeds the monitor of a ramp from 900 by 100 requests per second one window per entry of
    /// `deviations`, each that far below the generated rate. Returns whether it saturated in each.
    fn saturated(deviations: &[u64]) -> Vec<bool> {
        let mut monitor = RateMonitor::new(Ramp {
            duration: 100.0,
            from: 900.0,
            to: 10_900.0,
        });
        // The first window is skipped, even without any response.
        assert!(!monitor.saturated(Duration::from_secs(1), 0));
        let mut responses = 0;
        (1..)
            .zip(deviations)
            .map(|(second, deviation)| {
                assert!(!monitor.saturated(Duration::from_millis(second * 1000 + 500), responses));
                responses += 950 + 100 * second - deviation;
                monitor.saturated(Duration::from_secs(second + 1), responses)
            })
            .collect()
    }

    #[test]
    fn saturates_after_three_seconds_beyond_the_maximum_deviation() {
        assert_eq!(saturated(&[301, 301, 301]), [false, false, true]);
        assert_eq!(saturated(&[299; 5]), [false; 5]);
        // Catching up in between starts over.
        assert_eq!(
            saturated(&[301, 301, 299, 301, 301, 301]),
            [false, false, false, false, false, true]
        );
    }

    #[test]
    fn zero_length_ramp() {
        assert_eq!(count(&[(0.0, 0.0, 100.0), (1.0, 100.0, 100.0)]), 100);
    }
}
