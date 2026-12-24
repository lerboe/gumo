use std::convert::Infallible;
use std::time::Duration;

use gumo::{Benchmark, Load, Measurement, Stage};

async fn request() -> Result<(), Infallible> {
    tokio::time::sleep(Duration::from_millis(1)).await;
    Ok(())
}

fn summary(id: &str) -> Measurement {
    let path = format!(
        "{}/target/gumo/{id}/new/summary.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[test]
fn bench_writes_summary() {
    let mut b = Benchmark::default()
        .vus(4)
        .warm_up_time(Duration::from_millis(200))
        .load(Load::ConstantArrivalRate {
            rate: 200,
            duration: Duration::from_secs(1),
        });
    for _ in 0..2 {
        b.bench_function("self-check-constant", |b| b.iter(request));
    }
    let constant = summary("self-check-constant");
    let metrics = &constant.metrics;
    assert!(
        (150..=250).contains(&metrics.iterations.count),
        "{metrics:?}"
    );
    assert_eq!(metrics.iterations_failed.passes, 0);
    assert!(constant.errors.is_empty());
    let duration = &metrics.iteration_duration;
    assert!(
        duration.min() <= duration.med()
            && duration.med() <= duration.percentile(95.0)
            && duration.percentile(95.0) <= duration.max()
    );
    assert_eq!(duration.count(), metrics.iterations.count);
    let change = format!(
        "{}/target/gumo/self-check-constant/change/summary.json",
        env!("CARGO_MANIFEST_DIR")
    );
    assert!(std::path::Path::new(&change).exists());

    let mut group = b.benchmark_group("self-check-ramp");
    group
        .warm_up_time(Duration::ZERO)
        .load(Load::CustomEnvelope {
            start_rate: 0,
            stages: vec![
                Stage {
                    duration: Duration::from_secs(1),
                    target: 100,
                },
                Stage {
                    duration: Duration::from_secs(1),
                    target: 0,
                },
            ],
        });
    group.bench_function("get", |b| b.iter(request));
    group.finish();
    let ramp = summary("self-check-ramp/get").metrics;
    assert!((80..=120).contains(&ramp.iterations.count), "{ramp:?}");
    assert!((40.0..=60.0).contains(&ramp.iterations.rate), "{ramp:?}");
}
