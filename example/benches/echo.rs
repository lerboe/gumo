//! Benchmarks the echo server with gumo: `cargo bench -p example [FILTER]`.
//!
//! gumo decides when to send a request and measures it; sending it is up to the benchmark, which
//! uses reqwest.

use std::net::SocketAddr;
use std::time::Duration;

use gumo::{Benchmark, BenchmarkId, Load, Stage, gumo_group, gumo_main};
use reqwest::{Client, ClientBuilder, RequestBuilder};

/// Starts the echo server on a free port in a background runtime.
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
            example::serve(listener).await.expect("server failed");
        });
    });
    address
}

fn client() -> ClientBuilder {
    Client::builder().timeout(Duration::from_secs(10))
}

/// Sends a request and reads the whole response; an error status is an error.
async fn send(request: RequestBuilder) -> reqwest::Result<()> {
    let response = request.send().await?.error_for_status()?;
    response.bytes().await?;
    Ok(())
}

/// Closed model: every virtual user sends its next request as soon as the last one is done.
fn echo_body_size(b: &mut Benchmark) {
    let url = format!("http://{}/echo", start_server());
    let client = client().build().unwrap();
    let mut group = b.benchmark_group("echo");
    for size in [0, 1024, 64 * 1024] {
        let body = vec![b'x'; size];
        group.bench_with_input(BenchmarkId::new("post", size), &body, |b, body| {
            b.iter(|| {
                send(
                    client
                        .post(&url)
                        .header("content-type", "application/octet-stream")
                        .body(body.clone()),
                )
            })
        });
    }
    group.finish();
}

/// The same load over HTTP/1.1, with a connection per virtual user, and over a single HTTP/2
/// connection.
fn protocols(b: &mut Benchmark) {
    let url = format!("http://{}/health", start_server());
    let mut group = b.benchmark_group("protocol");
    group.vus(64);
    for (name, client) in [
        ("http1", client().http1_only()),
        ("http2", client().http2_prior_knowledge()),
    ] {
        let client = client.build().unwrap();
        group.bench_function(name, |b| b.iter(|| send(client.get(&url))));
    }
    group.finish();
}

/// Open model: a fixed arrival rate, and a ramp up and back down. A fresh request per call.
fn arrival_rate(b: &mut Benchmark) {
    let server = format!("http://{}", start_server());
    let client = client().build().unwrap();
    let mut group = b.benchmark_group("arrival_rate");
    let mut n = 0u64;
    group.load(Load::ConstantArrivalRate {
        rate: 2_000,
        duration: Duration::from_secs(5),
    });
    group.bench_function("constant", |b| {
        b.iter(|| {
            n += 1;
            let request = client.post(format!("{server}/echo"));
            send(request.body(format!("request {n}")))
        })
    });
    group.load(Load::CustomEnvelope {
        start_rate: 0,
        stages: vec![
            Stage {
                duration: Duration::from_secs(3),
                target: 5_000,
            },
            Stage {
                duration: Duration::from_secs(3),
                target: 0,
            },
        ],
    });
    group.bench_function("ramp", |b| {
        b.iter(|| send(client.get(format!("{server}/health"))))
    });
    group.finish();
}

fn config() -> Benchmark {
    Benchmark::default()
        .vus(16)
        .warm_up_time(Duration::from_secs(1))
        .load(Load::ConstantVus {
            duration: Duration::from_secs(5),
        })
}

gumo_group! {
    name = benches;
    config = config();
    targets = echo_body_size, protocols, arrival_rate
}
gumo_main!(benches);
