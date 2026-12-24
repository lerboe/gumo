//! How many requests gumo sends per second from a single thread: `cargo bench -p cli`.
//!
//! The target is an in-process hyper server running on its own multi-threaded runtime, so that
//! the server is not the bottleneck. Every sample opens fresh connections and then sends
//! exactly as many requests as criterion asks for; connecting is not part of the measured time.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use cli::http::{Protocol, Target, clients};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use gumo::Load;
use http::{Request, Response};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;

/// Concurrent requests: HTTP/1.1 connections, or streams on a single HTTP/2 connection.
const CONCURRENCY: [usize; 3] = [1, 16, 64];

const TIMEOUT: Duration = Duration::from_secs(60);

/// Serves `ok` over HTTP/1.1 and HTTP/2 (prior knowledge) on a background runtime.
fn start_server() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("cannot bind");
    listener
        .set_nonblocking(true)
        .expect("cannot set non-blocking");
    let address = listener.local_addr().expect("no local address");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().expect("cannot build runtime");
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("bad listener");
            loop {
                let (stream, _) = listener.accept().await.expect("cannot accept");
                let _ = stream.set_nodelay(true);
                let service = service_fn(|_: Request<Incoming>| async {
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"ok"))))
                });
                tokio::spawn(async move {
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
    });
    address
}

/// Sends `iterations` requests and returns how long that took, excluding connection setup.
fn send(
    gumo: &mut Option<gumo::Benchmark>,
    target: &Arc<Target>,
    streams: usize,
    iterations: u64,
) -> Duration {
    let configured = gumo
        .take()
        .expect("gumo is put back after every sample")
        .load(Load::SharedIterations { iterations });
    let error_statuses = Arc::new(AtomicU64::new(0));
    let measurement = configured.measure(
        |b| {
            b.iter_with_users(
                clients(target.clone(), streams, TIMEOUT, error_statuses.clone()),
                || target.prepare(Request::get("/").body("").unwrap()),
            )
        },
        None,
    );
    *gumo = Some(configured);

    let metrics = measurement.metrics;
    assert_eq!(measurement.errors.len(), 0, "{:?}", measurement.errors);
    assert_eq!(metrics.iterations.count, iterations);
    if metrics.iterations.rate == 0.0 {
        return Duration::ZERO;
    }
    Duration::from_secs_f64(metrics.iterations.count as f64 / metrics.iterations.rate)
}

fn single_thread(c: &mut Criterion) {
    let address = format!("http://{}", start_server());
    let mut group = c.benchmark_group("single_thread");
    group.throughput(Throughput::Elements(1));
    for (name, protocol) in [("http1", Protocol::Http1), ("http2", Protocol::Http2)] {
        for concurrency in CONCURRENCY {
            let (connections, streams) = match protocol {
                Protocol::Http1 => (concurrency, 1),
                Protocol::Http2 => (1, concurrency),
            };
            let target = Arc::new(Target::new(&address, protocol));
            let mut gumo = Some(
                gumo::Benchmark::default()
                    .threads(1)
                    .vus(connections * streams)
                    .warm_up_time(Duration::ZERO),
            );
            group.bench_function(BenchmarkId::new(name, concurrency), |b| {
                b.iter_custom(|iterations| send(&mut gumo, &target, streams, iterations))
            });
        }
    }
    group.finish();
}

criterion_group!(benches, single_thread);
criterion_main!(benches);
