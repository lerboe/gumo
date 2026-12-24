//! `gumo URL`: ramps the request rate against a URL and plots latency against the request rate,
//! live in the terminal.

use std::panic;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use gumo::http::uri::Scheme;
use gumo::http::{Request, Uri};
use gumo::{Benchmark, Load, Measurement, Protocol, Stage};

/// Ramps the request rate against a URL and plots latency against the request rate, live.
#[derive(Parser)]
#[command(name = "gumo", version)]
struct Args {
    /// The URL to send GET requests to, e.g. http://localhost:8080/health
    url: Uri,
    /// The request rate to ramp up to, in requests per second.
    #[arg(long, default_value_t = 10_000)]
    max_rate: usize,
    /// How long the ramp from 0 to the maximum rate takes, in seconds.
    #[arg(long, default_value_t = 60.0)]
    duration: f64,
    /// Number of connections, which bounds the number of concurrent requests.
    #[arg(long, default_value_t = 256)]
    connections: usize,
    /// Use HTTP/2 instead of HTTP/1.1.
    #[arg(long)]
    http2: bool,
    /// Concurrent streams per connection, for HTTP/2.
    #[arg(long, default_value_t = 1)]
    streams: usize,
    /// Request timeout, in seconds.
    #[arg(long, default_value_t = 10.0)]
    timeout: f64,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let Some(authority) = args.url.authority() else {
        eprintln!("gumo: {} has no host", args.url);
        return ExitCode::FAILURE;
    };
    let scheme = args.url.scheme().cloned().unwrap_or(Scheme::HTTP);
    if !(args.max_rate > 0 && args.duration > 0.0 && args.timeout > 0.0) {
        eprintln!("gumo: --max-rate, --duration and --timeout must be positive");
        return ExitCode::FAILURE;
    }
    let path: Uri = args
        .url
        .path_and_query()
        .map_or("/", |path| path.as_str())
        .parse()
        .expect("a path of a valid URI is a valid URI");

    let duration = Duration::from_secs_f64(args.duration);
    let benchmark = Benchmark::default()
        .target(format!("{scheme}://{authority}"))
        .protocol(if args.http2 {
            Protocol::Http2
        } else {
            Protocol::Http1
        })
        .connections(args.connections)
        .streams(args.streams)
        .warm_up_time(Duration::ZERO)
        .timeout(Duration::from_secs_f64(args.timeout))
        .load(Load::CustomEnvelope {
            start_rate: 0,
            stages: vec![Stage {
                duration,
                target: args.max_rate,
            }],
        });

    // Panics are errors of the load test, e.g. a refused connection.
    panic::set_hook(Box::new(|info| {
        let payload = info.payload();
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("gumo: the load test panicked");
        eprintln!("{message}");
    }));
    let measurement = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        benchmark.measure_with_plot(format!("GET {}", args.url), || {
            Request::get(path.clone()).body("").unwrap()
        })
    }));
    match measurement {
        Ok(measurement) => {
            print_summary(&args.url.to_string(), &measurement);
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::FAILURE,
    }
}

fn print_summary(url: &str, measurement: &Measurement) {
    let metrics = &measurement.metrics;
    let duration = &metrics.http_req_duration;
    println!("GET {url}");
    println!(
        "  duration:  min {:.3} ms, med {:.3} ms, p95 {:.3} ms, p99 {:.3} ms, max {:.3} ms",
        duration.min(),
        duration.med(),
        duration.percentile(95.0),
        duration.percentile(99.0),
        duration.max()
    );
    println!(
        "  http_reqs: {} ({:.1}/s), failed: {:.2}%",
        metrics.http_reqs.count,
        metrics.http_reqs.rate,
        metrics.http_req_failed.value * 100.0
    );
    if metrics.dropped_iterations.count > 0 {
        println!(
            "  dropped:   {} ({:.1}/s), raise --connections to send them",
            metrics.dropped_iterations.count, metrics.dropped_iterations.rate
        );
    }
    for (error, count) in &measurement.errors {
        println!("  error:     {error} ({count})");
    }
}
