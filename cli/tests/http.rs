use std::collections::HashSet;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use cli::http::{Protocol, Target, clients};
use gumo::{Benchmark, Load, Measurement};
use http::{Request, Response, StatusCode, Version};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;

#[derive(Default)]
struct Seen {
    connections: AtomicUsize,
    paths: Mutex<Vec<String>>,
    versions: Mutex<HashSet<Version>>,
}

/// Serves HTTP/1 and HTTP/2 (prior knowledge); `/slow` answers after a second, and
/// `/missing` with an error status.
fn server() -> (SocketAddr, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let state = seen.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                state.connections.fetch_add(1, Ordering::SeqCst);
                let state = state.clone();
                let service = service_fn(move |request: Request<Incoming>| {
                    let state = state.clone();
                    async move {
                        let path = request.uri().path().to_string();
                        state.versions.lock().unwrap().insert(request.version());
                        state.paths.lock().unwrap().push(path.clone());
                        if path == "/slow" {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                        let mut response = Response::new(Full::new(Bytes::from("ok")));
                        if path == "/missing" {
                            *response.status_mut() = StatusCode::NOT_FOUND;
                        }
                        Ok::<_, Infallible>(response)
                    }
                });
                tokio::spawn(async move {
                    let _ = auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
    });
    (address, seen)
}

/// Sends 100 requests over 2 connections with 4 streams each, or just 2 with HTTP/1.1. Returns
/// the measurement and the number of error statuses.
fn measure(
    address: &str,
    protocol: Protocol,
    mut path: impl FnMut() -> String,
) -> (Measurement, u64) {
    let streams = match protocol {
        Protocol::Http1 => 1,
        Protocol::Http2 => 4,
    };
    let target = Arc::new(Target::new(address, protocol));
    let error_statuses = Arc::new(AtomicU64::new(0));
    let measurement = Benchmark::default()
        .vus(2 * streams)
        .warm_up_time(Duration::ZERO)
        .load(Load::SharedIterations { iterations: 100 })
        .measure(
            |b| {
                b.iter_with_users(
                    clients(
                        target.clone(),
                        streams,
                        Duration::from_millis(200),
                        error_statuses.clone(),
                    ),
                    || target.prepare(Request::get(path()).body("").unwrap()),
                )
            },
            None,
        );
    (measurement, error_statuses.load(Ordering::Relaxed))
}

#[test]
fn http1_keeps_connections_open() {
    let (address, seen) = server();
    let mut n = 0;
    let path = || {
        n += 1;
        format!("/n/{n}")
    };
    // The path of the target is prepended.
    let (measurement, _) = measure(&format!("http://{address}/base/"), Protocol::Http1, path);
    assert_eq!(measurement.errors.len(), 0, "{:?}", measurement.errors);
    assert_eq!(measurement.metrics.iterations.count, 100);
    let paths = seen.paths.lock().unwrap();
    assert_eq!(paths.len(), 100);
    assert_eq!(paths.iter().collect::<HashSet<_>>().len(), 100);
    assert!(paths.contains(&"/base/n/1".to_string()));
    assert_eq!(seen.connections.load(Ordering::SeqCst), 2);
    assert_eq!(
        *seen.versions.lock().unwrap(),
        HashSet::from([Version::HTTP_11])
    );
}

#[test]
fn http2_multiplexes_streams() {
    let (address, seen) = server();
    let (measurement, _) = measure(&format!("http://{address}"), Protocol::Http2, || "/".into());
    assert_eq!(measurement.errors.len(), 0, "{:?}", measurement.errors);
    assert_eq!(measurement.metrics.iterations.count, 100);
    assert_eq!(measurement.metrics.vus_max, 8);
    assert_eq!(seen.connections.load(Ordering::SeqCst), 2);
    assert_eq!(
        *seen.versions.lock().unwrap(),
        HashSet::from([Version::HTTP_2])
    );
}

#[test]
fn error_statuses_are_responses() {
    let (address, _) = server();
    let address = format!("http://{address}");
    let (measurement, error_statuses) = measure(&address, Protocol::Http1, || "/missing".into());
    assert_eq!(measurement.errors.len(), 0, "{:?}", measurement.errors);
    assert_eq!(measurement.metrics.iteration_duration.count(), 100);
    assert_eq!(error_statuses, 100);
}

#[test]
fn reconnects_after_a_timeout() {
    let (address, seen) = server();
    let mut n = 0;
    let path = || {
        n += 1;
        // One per user, so that the remaining requests need a new connection.
        if n == 10 || n == 11 { "/slow" } else { "/" }.to_string()
    };
    let (measurement, _) = measure(&format!("http://{address}"), Protocol::Http1, path);
    assert_eq!(measurement.errors["request timed out"], 2);
    assert_eq!(measurement.metrics.iteration_duration.count(), 98);
    assert!(seen.connections.load(Ordering::SeqCst) > 2);
}
