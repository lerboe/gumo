# gumo: load generator benchmarking tool

[![Crates.io][crates-badge]][crates-url]
[![MIT licensed][mit-badge]][mit-url]
[![Build Status][actions-badge]][actions-url]

[crates-badge]: https://img.shields.io/crates/v/gumo.svg
[crates-url]: https://crates.io/crates/gumo
[mit-badge]: https://img.shields.io/badge/License-GPL_v3-blue.svg
[mit-url]: LICENSE
[actions-badge]: https://github.com/lerboe/gumo/actions/workflows/ci.yml/badge.svg
[actions-url]: https://github.com/lerboe/gumo/actions/workflows/ci.yml

gumo ([guete morge](https://studyinginswitzerland.com/swiss-greeting/)) is a benchmarking tool for servers. Unlike other code performance tools, e.g., [criterion](https://crates.io/crates/criterion), gumo allows you to benchmark at a constant load. This is important in order to quantify high latency artifacts, e.g., the p99 request latency. This is known as the [coordinated omission effect](https://redhatperf.github.io/post/coordinated-omission/). gumo is packaged as a [library][crates-url] and as a command-line tool.

## Library

The library schedules requests, measures how long they take and plots the result. What a request is
and how it is sent is up to the benchmark, so it works for HTTP as well as for a database or your own
protocol:

```rust
fn health(b: &mut Benchmark) {
    let client = reqwest::Client::new();
    b.bench_function("health", |b| {
        b.iter(|| {
            let request = client.get("http://localhost:3000/health");
            async move { request.send().await?.error_for_status()?.bytes().await }
        })
    });
}

gumo_group!(name = benches; vus = 16; load = Load::ramping(); targets = health);
gumo_main!(benches);
```

`iter` takes a function that returns the future of one request. Requests that need a state of their
own, such as a connection per virtual user, are sent by an implementation of `User`, passed to
`iter_with_users`. Code that blocks, such as a library that handles one request at a time, goes
through `iter_blocking`. gumo waits for every request to finish, so set a timeout in your client.

To tell the benchmarked system when the warm-up is over, e.g. to reset its statistics, pass a function
to `on_warmed_up`: `b.on_warmed_up(|| server.reset()).iter(...)`.

See [example/benches/echo.rs](example/benches/echo.rs) for a complete benchmark.

## Command-line tool

`gumo URL` benchmarks a web server. It ramps the request rate from 0 to 10,000 requests per second and plots, live in the
terminal, the measured p50 and p99 latency against the offered load:

```sh
cargo run --release -p cli -- http://localhost:3000/health
cargo run --release -p cli -- --help   # --max-rate, --duration, --connections, --http2, ...
```

## Benchmark arguments

Benchmarks written with the library accept arguments similar to criterion's, after `--`. They take
precedence over what is configured in code:

```sh
cargo bench --bench echo -- --help
cargo bench --bench echo -- 'post/(0|1024)$'        # only matching benchmarks; --exact, --list
cargo bench --bench echo -- --save-baseline main    # later: --baseline main
cargo bench --bench echo -- --plot=hdr-histogram    # or latency-throughput; --no-plot
```

In a terminal, every benchmark plots its results live: latency against the offered load for loads that
vary the rate, `Load::Ramping` and `Load::CustomEnvelope`, and the latency by percentile for all others.
`--plot` forces one of them, `--no-plot` turns plotting off. This requires the cargo feature `plot`,
which is enabled by default.
