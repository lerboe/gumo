use std::cell::Cell;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use gumo::{Benchmark, Load, SampleOutcome, User};
use tokio::time::sleep;

fn benchmark(load: Load) -> Benchmark {
    Benchmark::default().warm_up_time(Duration::ZERO).load(load)
}

async fn slow() -> Result<(), Infallible> {
    sleep(Duration::from_millis(100)).await;
    Ok(())
}

#[test]
fn routine_runs_per_request() {
    let sent = Arc::new(AtomicUsize::new(0));
    let mut calls = 0;
    let load = Load::ConstantVus {
        duration: Duration::from_millis(300),
    };
    let metrics = benchmark(load)
        .vus(2)
        .measure(
            |b| {
                b.iter(|| {
                    calls += 1;
                    let sent = sent.clone();
                    async move {
                        sleep(Duration::from_millis(5)).await;
                        sent.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Infallible>("any value")
                    }
                })
            },
            None,
        )
        .metrics;
    assert!(metrics.iterations.count > 10, "{metrics:?}");
    assert_eq!(metrics.iterations.count, calls);
    assert_eq!(sent.load(Ordering::SeqCst) as u64, calls);
    assert!(metrics.iteration_duration.min() >= 5.0, "{metrics:?}");
}

#[test]
fn errors_are_counted_by_text() {
    let mut n = 0;
    let (observer, samples) = mpsc::channel();
    let measurement = benchmark(Load::SharedIterations { iterations: 100 })
        .vus(4)
        .measure(
            |b| {
                b.iter(|| {
                    n += 1;
                    let fails = n % 4 == 0;
                    async move { if fails { Err("refused") } else { Ok(()) } }
                })
            },
            Some(observer),
        );
    assert_eq!(measurement.errors["refused"], 25);
    assert_eq!(measurement.metrics.iterations.count, 100);
    assert_eq!(measurement.metrics.iterations_failed.value, 0.25);
    assert_eq!(measurement.metrics.iteration_duration.count(), 75);
    let (mut sent, mut answered, mut failed) = (0, 0, 0);
    for sample in samples {
        match sample.outcome {
            SampleOutcome::Sent => sent += 1,
            SampleOutcome::Response { .. } => answered += 1,
            SampleOutcome::Error(_) => failed += 1,
            SampleOutcome::Dropped => panic!("nothing is scheduled"),
        }
    }
    assert_eq!((sent, answered, failed), (100, 75, 25));
}

#[test]
fn warmed_up_is_called_between_warm_up_and_measurement() {
    for (threads, warm_up_time) in [(1, 100), (2, 100), (1, 0)] {
        let (started, finished) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
        let mut warm_up = None;
        let load = Load::SharedIterations { iterations: 20 };
        let measurement = benchmark(load)
            .threads(threads)
            .vus(2)
            .warm_up_time(Duration::from_millis(warm_up_time))
            .measure(
                |b| {
                    b.on_warmed_up(|| {
                        // Blocking is allowed, even on another runtime.
                        let runtime = tokio::runtime::Runtime::new().unwrap();
                        runtime.block_on(async { sleep(Duration::from_millis(200)).await });
                        let started = started.load(Ordering::SeqCst);
                        assert!(warm_up.replace(started).is_none(), "called twice");
                        assert_eq!(finished.load(Ordering::SeqCst), started);
                    })
                    .iter(|| {
                        started.fetch_add(1, Ordering::SeqCst);
                        let finished = finished.clone();
                        async move {
                            sleep(Duration::from_millis(5)).await;
                            finished.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, Infallible>(())
                        }
                    })
                },
                None,
            );
        let warm_up = warm_up.expect("not called");
        assert_eq!(warm_up > 0, warm_up_time > 0);
        assert_eq!(started.load(Ordering::SeqCst), warm_up + 20);
        let iterations = measurement.metrics.iterations;
        assert_eq!(iterations.count, 20);
        // 10 requests of about 5 ms per user, without the 200 ms in between.
        assert!(iterations.rate > 100.0, "{iterations:?}");
    }
}

/// Reconnects, slowly, after every failed request.
struct Connection {
    connected: bool,
    connects: Arc<AtomicUsize>,
}

impl User for Connection {
    /// Whether to succeed.
    type Request = bool;
    type Error = &'static str;

    async fn ready(&mut self) -> Result<(), &'static str> {
        if !self.connected {
            slow().await.unwrap();
            self.connected = true;
            self.connects.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn send(&mut self, succeed: bool) -> Result<(), &'static str> {
        assert!(self.connected);
        self.connected = succeed;
        succeed.then_some(()).ok_or("disconnected")
    }
}

#[test]
fn users_keep_their_state_and_getting_ready_is_not_measured() {
    let connects = Arc::new(AtomicUsize::new(0));
    let mut n = 0;
    let measurement = benchmark(Load::SharedIterations { iterations: 50 })
        .vus(2)
        .measure(
            |b| {
                b.iter_with_users(
                    |_| Connection {
                        connected: false,
                        connects: connects.clone(),
                    },
                    || {
                        n += 1;
                        n != 10
                    },
                )
            },
            None,
        );
    assert_eq!(measurement.errors["disconnected"], 1);
    // One per user, and one more after the failed request.
    assert_eq!(connects.load(Ordering::SeqCst), 3);
    let duration = measurement.metrics.iteration_duration;
    assert!(duration.max() < 50.0, "{duration:?}");
}

struct Unreachable;

impl User for Unreachable {
    type Request = ();
    type Error = &'static str;

    async fn ready(&mut self) -> Result<(), &'static str> {
        Err("cannot connect")
    }

    async fn send(&mut self, _: ()) -> Result<(), &'static str> {
        unreachable!("never ready")
    }
}

#[test]
#[should_panic(expected = "gumo: cannot connect")]
fn users_that_never_get_ready_abort() {
    benchmark(Load::ramping()).measure(|b| b.iter_with_users(|_| Unreachable, || ()), None);
}

#[test]
#[should_panic(expected = "gumo: a request panicked")]
fn panicking_requests_abort() {
    let mut n = 0;
    benchmark(Load::SharedIterations { iterations: 100 }).measure(
        |b| {
            b.iter(|| {
                n += 1;
                let result = if n == 10 { Err("broken") } else { Ok(n) };
                async move { Ok::<_, Infallible>(result.unwrap()) }
            })
        },
        None,
    );
}

#[test]
fn a_full_queue_drops_arrivals() {
    let load = Load::ConstantArrivalRate {
        rate: 100,
        duration: Duration::from_secs(1),
    };
    let metrics = benchmark(load)
        .vus(1)
        .queue(0)
        .measure(|b| b.iter(slow), None)
        .metrics;
    let sent = metrics.iterations.count;
    let dropped = metrics.dropped_iterations.count;
    assert!((5..=15).contains(&sent), "{metrics:?}");
    assert_eq!(sent + dropped, 100, "{metrics:?}");
}

#[test]
fn queued_arrivals_are_sent_and_their_wait_is_measured() {
    let load = Load::ConstantArrivalRate {
        rate: 100,
        duration: Duration::from_millis(100),
    };
    // 10 requests arrive within 100 ms, and the only virtual user takes 100 ms for each.
    for (queue, sent, max) in [(1_000, 10, 850.0), (3, 4, 300.0)] {
        let metrics = benchmark(load.clone())
            .vus(1)
            .queue(queue)
            .measure(|b| b.iter(slow), None)
            .metrics;
        assert_eq!(metrics.iterations.count, sent, "{metrics:?}");
        assert_eq!(metrics.dropped_iterations.count, 10 - sent, "{metrics:?}");
        assert!(metrics.iteration_duration.max() >= max, "{metrics:?}");
    }
}

#[test]
fn ramping_stops_once_the_target_falls_behind() {
    // One virtual user gets at most 10 responses per second. The generated rate averages 350 in
    // the fourth second, the first one more than 3 * 100 above that, so the sixth is the last.
    let metrics = benchmark(Load::ramping())
        .vus(1)
        .queue(0)
        .measure(|b| b.iter(slow), None)
        .metrics;
    let arrived = metrics.iterations.count + metrics.dropped_iterations.count;
    assert!((1750..=2000).contains(&arrived), "{metrics:?}");
}

#[test]
fn shared_iterations_send_exactly_that_many_on_one_thread() {
    let mut calls = 0;
    let metrics = benchmark(Load::SharedIterations { iterations: 1_000 })
        .threads(1)
        .vus(4)
        .measure(
            |b| {
                b.iter(|| {
                    calls += 1;
                    async { Ok::<_, Infallible>(()) }
                })
            },
            None,
        )
        .metrics;
    assert_eq!(metrics.iterations.count, 1_000, "{metrics:?}");
    assert_eq!(calls, 1_000);
}

#[test]
fn blocking_requests_wait_in_the_queue() {
    let load = Load::ConstantArrivalRate {
        rate: 100,
        duration: Duration::from_millis(100),
    };
    // 10 requests arrive within 100 ms, and each takes 100 ms.
    for (queue, sent, max) in [(1_000, 10, 850.0), (3, 4, 300.0), (0, 1, 100.0)] {
        let mut calls = 0;
        let metrics = benchmark(load.clone())
            .queue(queue)
            .measure(
                |b| {
                    b.iter_blocking(|| {
                        calls += 1;
                        std::thread::sleep(Duration::from_millis(100));
                    })
                },
                None,
            )
            .metrics;
        assert_eq!(calls, sent, "{metrics:?}");
        assert_eq!(metrics.iterations.count, sent, "{metrics:?}");
        assert_eq!(metrics.dropped_iterations.count, 10 - sent, "{metrics:?}");
        assert!(metrics.iteration_duration.max() >= max, "{metrics:?}");
        assert_eq!(metrics.vus_max, 1);
    }
}

#[test]
fn blocking_requests_follow_the_schedule() {
    let (observer, samples) = mpsc::channel();
    let load = Load::ConstantArrivalRate {
        rate: 1_000,
        duration: Duration::from_millis(500),
    };
    let metrics = benchmark(load)
        .measure(|b| b.iter_blocking(|| ()), Some(observer))
        .metrics;
    assert_eq!(metrics.iterations.count, 500, "{metrics:?}");
    assert!(metrics.iterations.rate <= 1_000.0, "{metrics:?}");
    assert!(metrics.iteration_duration.med() < 0.5, "{metrics:?}");
    let sent: Vec<_> = samples
        .into_iter()
        .filter(|sample| matches!(sample.outcome, SampleOutcome::Sent))
        .map(|sample| sample.offset)
        .collect();
    assert_eq!(sent.len(), 500);
    assert_eq!(sent[1] - sent[0], Duration::from_millis(1));
}

#[test]
fn blocking_requests_run_back_to_back_without_a_schedule() {
    let (calls, warm_up) = (Cell::new(0), Cell::new(0));
    let metrics = benchmark(Load::SharedIterations { iterations: 100 })
        .warm_up_time(Duration::from_millis(20))
        .measure(
            |b| {
                b.on_warmed_up(|| warm_up.set(calls.get()))
                    .iter_blocking(|| calls.set(calls.get() + 1))
            },
            None,
        )
        .metrics;
    assert!(warm_up.get() > 0);
    assert_eq!(calls.get(), warm_up.get() + 100);
    assert_eq!(metrics.iterations.count, 100, "{metrics:?}");

    let load = Load::ConstantVus {
        duration: Duration::from_millis(100),
    };
    let sleep = || std::thread::sleep(Duration::from_millis(10));
    let metrics = benchmark(load)
        .measure(|b| b.iter_blocking(sleep), None)
        .metrics;
    assert!((3..=10).contains(&metrics.iterations.count), "{metrics:?}");
}

#[test]
fn ramping_stops_once_blocking_code_falls_behind() {
    // As in `ramping_stops_once_the_target_falls_behind`.
    let metrics = benchmark(Load::ramping())
        .queue(0)
        .measure(
            |b| b.iter_blocking(|| std::thread::sleep(Duration::from_millis(100))),
            None,
        )
        .metrics;
    let arrived = metrics.iterations.count + metrics.dropped_iterations.count;
    assert!((1750..=2000).contains(&arrived), "{metrics:?}");
}
