use std::collections::BTreeMap;
use std::fmt::Display;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use args::Args;
use bytes::Bytes;
use http::Request;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use http;

mod args;
mod client;
mod engine;
#[cfg(feature = "plot")]
mod plot;
mod trend;
#[cfg(target_os = "linux")]
mod uring;

pub use trend::Trend;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Protocol {
    Http1,
    Http2,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Stage {
    pub duration: Duration,
    pub target: usize,
}

#[derive(Clone, Debug, Serialize)]
pub enum Load {
    ConstantVus {
        duration: Duration,
    },
    ConstantArrivalRate {
        rate: usize,
        duration: Duration,
    },
    CustomEnvelope {
        start_rate: usize,
        stages: Vec<Stage>,
    },
    /// Raises the arrival rate from `start_rate` by `inc_per_s` every second, until the target
    /// cannot keep up: for 3 seconds in a row, responses arrive at a rate more than
    /// `3 * inc_per_s` below the generated one. See [`Load::ramping`] for the defaults.
    Ramping {
        start_rate: usize,
        inc_per_s: usize,
    },
    /// Every virtual user sends its next request as soon as the last one finished, until
    /// `iterations` requests were sent in total.
    SharedIterations {
        iterations: u64,
    },
}

impl Load {
    /// [`Load::Ramping`] with its defaults: from 0, by 100 requests per second every second.
    pub fn ramping() -> Self {
        Load::Ramping {
            start_rate: 0,
            inc_per_s: 100,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct Config {
    target: String,
    protocol: Protocol,
    connections: usize,
    streams: usize,
    warm_up_time: Duration,
    timeout: Duration,
    load: Load,
}

impl Config {
    fn vus_max(&self) -> usize {
        match self.protocol {
            Protocol::Http1 => self.connections,
            Protocol::Http2 => self.connections * self.streams,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Counter {
    pub count: u64,
    pub rate: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Rate {
    pub passes: u64,
    pub fails: u64,
    pub value: f64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Metrics {
    pub http_req_duration: Trend,
    pub http_reqs: Counter,
    pub data_received: Counter,
    pub http_req_failed: Rate,
    /// Scheduled requests that were not sent because every virtual user was busy.
    pub dropped_iterations: Counter,
    pub vus_max: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Measurement {
    pub metrics: Metrics,
    pub status_codes: BTreeMap<u16, u64>,
    pub errors: BTreeMap<String, u64>,
}

/// An event of one request of the measured phase, reported live by [`Benchmark::measure`].
///
/// Every request is reported as [`SampleOutcome::Sent`], and later, with the same offset, as
/// either [`SampleOutcome::Response`] or [`SampleOutcome::Error`]; or only as
/// [`SampleOutcome::Dropped`]. Events arrive in the order they happened.
#[derive(Clone, Debug)]
pub struct Sample {
    /// When the request was sent (or, if dropped, scheduled), relative to the start of the
    /// measured phase.
    pub offset: Duration,
    pub outcome: SampleOutcome,
}

#[derive(Clone, Debug)]
pub enum SampleOutcome {
    /// The request was sent; its response or error follows.
    Sent,
    Response {
        status: u16,
        duration: Duration,
    },
    Error(String),
    /// The request was not sent because every virtual user was busy.
    Dropped,
}

pub struct Bencher<'a> {
    config: &'a Config,
    runtime: &'a tokio::runtime::Runtime,
    record: Option<engine::Record>,
    /// The plot to draw during the benchmark, and its title.
    #[cfg(feature = "plot")]
    plot: Option<(String, plot::Curve)>,
}

impl Bencher<'_> {
    /// Runs the benchmark, calling `routine` once for every request that is sent.
    ///
    /// Request URIs are paths (`/users?id=1`), relative to the target address.
    pub fn iter<B: Into<Bytes>, F: FnMut() -> Request<B>>(&mut self, mut routine: F) {
        let routine = || routine().map(Into::into);
        #[cfg(feature = "plot")]
        if let Some((title, curve)) = self.plot.take() {
            let (plot, samples) = plot::Plot::start(title, curve, plot::Screen::Inline);
            let record = self
                .runtime
                .block_on(engine::run(self.config, routine, Some(samples)));
            plot.finish();
            self.record = Some(record);
            return;
        }
        self.record = Some(
            self.runtime
                .block_on(engine::run(self.config, routine, None)),
        );
    }

    fn into_record(self, full_id: &str) -> engine::Record {
        self.record
            .unwrap_or_else(|| panic!("gumo: {full_id} did not call Bencher::iter"))
    }
}

#[derive(Clone, Debug, Default)]
pub struct BenchmarkId {
    function: Option<String>,
    parameter: Option<String>,
}

impl BenchmarkId {
    pub fn new(function: impl Into<String>, parameter: impl Display) -> Self {
        BenchmarkId {
            function: Some(function.into()),
            parameter: Some(parameter.to_string()),
        }
    }

    pub fn from_parameter(parameter: impl Display) -> Self {
        BenchmarkId {
            function: None,
            parameter: Some(parameter.to_string()),
        }
    }
}

impl From<&str> for BenchmarkId {
    fn from(function: &str) -> Self {
        BenchmarkId {
            function: Some(function.to_string()),
            parameter: None,
        }
    }
}

impl From<String> for BenchmarkId {
    fn from(function: String) -> Self {
        BenchmarkId {
            function: Some(function),
            parameter: None,
        }
    }
}

pub struct Benchmark {
    config: Config,
    args: Args,
    output_directory: PathBuf,
    runtime: tokio::runtime::Runtime,
}

impl Default for Benchmark {
    fn default() -> Self {
        Benchmark {
            config: Config {
                target: String::new(),
                protocol: Protocol::Http1,
                connections: 50,
                streams: 1,
                warm_up_time: Duration::from_secs(3),
                timeout: Duration::from_secs(60),
                load: Load::ConstantVus {
                    duration: Duration::from_secs(10),
                },
            },
            args: Args::default(),
            output_directory: cargo_target_directory().join("gumo"),
            runtime: runtime(0),
        }
    }
}

/// Builds the runtime that generates load: `threads` worker threads, the calling thread only
/// if `threads` is 1, or one worker per core if `threads` is 0.
fn runtime(threads: usize) -> tokio::runtime::Runtime {
    let mut builder = match threads {
        0 => tokio::runtime::Builder::new_multi_thread(),
        1 => tokio::runtime::Builder::new_current_thread(),
        threads => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(threads);
            builder
        }
    };
    builder
        .enable_all()
        .build()
        .expect("gumo: cannot build the tokio runtime")
}

impl Benchmark {
    /// Number of threads that generate load. `1` runs everything on the calling thread; the
    /// default, `0`, uses one thread per core.
    pub fn threads(mut self, threads: usize) -> Self {
        self.runtime = runtime(threads);
        self
    }

    /// Applies the command-line arguments of the benchmark binary; see `cargo bench -- --help`.
    /// They take precedence over what is configured in code, also for a [`BenchmarkGroup`].
    pub fn configure_from_args(mut self) -> Self {
        self.args =
            Args::from_command_line(std::env::args_os()).unwrap_or_else(|error| error.exit());
        self
    }

    pub fn target(mut self, target: impl Into<String>) -> Self {
        self.config.target = target.into();
        self
    }

    pub fn protocol(mut self, protocol: Protocol) -> Self {
        self.config.protocol = protocol;
        self
    }

    pub fn connections(mut self, connections: usize) -> Self {
        self.config.connections = connections;
        self
    }

    pub fn streams(mut self, streams: usize) -> Self {
        self.config.streams = streams;
        self
    }

    pub fn warm_up_time(mut self, warm_up_time: Duration) -> Self {
        self.config.warm_up_time = warm_up_time;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.timeout = timeout;
        self
    }

    pub fn load(mut self, load: Load) -> Self {
        self.config.load = load;
        self
    }

    pub fn benchmark_group(&mut self, name: impl Into<String>) -> BenchmarkGroup<'_> {
        BenchmarkGroup {
            config: self.config.clone(),
            benchmark: self,
            name: name.into(),
        }
    }

    pub fn bench_function<F: FnMut(&mut Bencher)>(&mut self, id: &str, f: F) -> &mut Self {
        self.benchmark_group(id)
            .bench_function(BenchmarkId::default(), f);
        self
    }

    /// Runs a single load test against the target, outside of any benchmark: nothing is written
    /// to disk or printed. Every request of the measured phase is sent to `observer` as it
    /// completes, which allows following the test live.
    pub fn measure<B: Into<Bytes>, F: FnMut() -> Request<B>>(
        &self,
        mut routine: F,
        observer: Option<mpsc::Sender<Sample>>,
    ) -> Measurement {
        assert!(!self.config.target.is_empty(), "gumo: no target address");
        let routine = || routine().map(Into::into);
        let record = self
            .runtime
            .block_on(engine::run(&self.config, routine, observer));
        measure(record, self.config.vus_max())
    }

    /// Like [`Benchmark::measure`], but plots latency against the request rate on the whole
    /// terminal until the user quits, which ends the process if the load test is still running.
    ///
    /// Nothing is plotted if the load does not vary the request rate, or if the standard output
    /// is not a terminal.
    #[cfg(feature = "plot")]
    pub fn measure_with_plot<B: Into<Bytes>, F: FnMut() -> Request<B>>(
        &self,
        title: impl Into<String>,
        routine: F,
    ) -> Measurement {
        let curve = plot::Curve::new(&self.config.load, None);
        let Some(curve) = curve.filter(|_| plot::Plot::is_supported()) else {
            return self.measure(routine, None);
        };
        let (plot, samples) = plot::Plot::start(title.into(), curve, plot::Screen::Full);
        let measurement = self.measure(routine, Some(samples));
        plot.finish();
        measurement
    }

    /// Sends a single request to check that the benchmark works.
    fn test<F: FnMut(&mut Bencher)>(&self, full_id: &str, mut config: Config, mut f: F) {
        config.connections = 1;
        config.streams = 1;
        config.warm_up_time = Duration::ZERO;
        config.load = Load::SharedIterations { iterations: 1 };
        let mut bencher = Bencher {
            config: &config,
            runtime: &self.runtime,
            record: None,
            #[cfg(feature = "plot")]
            plot: None,
        };
        f(&mut bencher);
        let measurement = measure(bencher.into_record(full_id), config.vus_max());
        assert!(
            measurement.metrics.http_req_failed.passes == 0,
            "gumo: {full_id} failed: status codes {:?}, errors {:?}",
            measurement.status_codes,
            measurement.errors
        );
        println!("{full_id}: ok");
    }

    fn run<F: FnMut(&mut Bencher)>(&self, config: &Config, ids: Vec<String>, mut f: F) {
        let full_id = ids.join("/");
        if !self.args.matches(&full_id) {
            return;
        }
        if self.args.list {
            println!("{full_id}: benchmark");
            return;
        }
        assert!(
            !config.target.is_empty(),
            "gumo: {full_id} has no target address"
        );

        let mut config = config.clone();
        self.args.configure(&mut config);
        if self.args.test {
            return self.test(&full_id, config, f);
        }

        let dir = ids.iter().fold(self.output_directory.clone(), |dir, id| {
            dir.join(make_filename_safe(id))
        });
        let new = dir.join("new");
        let base = dir.join("base");
        // What to compare against: the previous run, unless a baseline was named.
        let Args {
            save_baseline,
            baseline,
            baseline_lenient,
            ..
        } = &self.args;
        let reference = save_baseline
            .as_ref()
            .or(baseline.as_ref())
            .or(baseline_lenient.as_ref())
            .map_or_else(|| base.clone(), |name| dir.join(name));
        if let Some(name) = baseline {
            assert!(
                reference.join("summary.json").exists(),
                "gumo: {full_id} has no baseline named {name}"
            );
        }
        if new.exists() {
            if base.exists() {
                fs::remove_dir_all(&base).expect("gumo: cannot remove the old base");
            }
            fs::rename(&new, &base).expect("gumo: cannot move new to base");
        }
        fs::create_dir_all(&new).expect("gumo: cannot create the output directory");
        let benchmark = serde_json::json!({ "full_id": full_id, "config": config });
        write_json(&new.join("benchmark.json"), &benchmark);

        let mut bencher = Bencher {
            config: &config,
            runtime: &self.runtime,
            record: None,
            #[cfg(feature = "plot")]
            plot: self
                .curve(&full_id, &config.load, &base)
                .map(|curve| (full_id.clone(), curve)),
        };
        f(&mut bencher);
        let measurement = measure(bencher.into_record(&full_id), config.vus_max());
        let summary =
            serde_json::to_value(&measurement).expect("gumo: cannot serialize the summary");
        write_json(&new.join("summary.json"), &summary);

        let change = read_json(&reference.join("summary.json"))
            .and_then(|reference| relative_change(&summary, &reference));
        if save_baseline.is_some() {
            fs::create_dir_all(&reference).expect("gumo: cannot create the baseline directory");
            write_json(&reference.join("benchmark.json"), &benchmark);
            write_json(&reference.join("summary.json"), &summary);
        }
        let change_dir = dir.join("change");
        // A base without summary.json (crashed run) must not leave an older change behind.
        let _ = fs::remove_dir_all(&change_dir);
        if let Some(change) = &change {
            fs::create_dir_all(&change_dir).expect("gumo: cannot create the change directory");
            write_json(&change_dir.join("summary.json"), change);
        }
        print_measurement(&full_id, &measurement, change.as_ref());
    }

    /// The curve to plot, if the user asked for it and there is one. `last_run` is the directory
    /// with the results of the previous run.
    #[cfg(feature = "plot")]
    fn curve(&self, full_id: &str, load: &Load, last_run: &Path) -> Option<plot::Curve> {
        if !self.args.plot {
            return None;
        }
        if !plot::Plot::is_supported() {
            eprintln!("gumo: not plotting {full_id}, the output is not a terminal");
            return None;
        }
        let curve = plot::Curve::new(load, last_duration(last_run, load));
        if curve.is_none() {
            eprintln!("gumo: not plotting {full_id}, its load does not vary the request rate");
        }
        curve
    }
}

/// How long the run with its results in `dir` took, if it had the same load.
#[cfg(feature = "plot")]
fn last_duration(dir: &Path, load: &Load) -> Option<Duration> {
    let benchmark = read_json(&dir.join("benchmark.json"))?;
    if benchmark["config"]["load"] != serde_json::to_value(load).ok()? {
        return None;
    }
    let summary = read_json(&dir.join("summary.json"))?;
    let requests = &summary["metrics"]["http_reqs"];
    Duration::try_from_secs_f64(requests["count"].as_f64()? / requests["rate"].as_f64()?).ok()
}

pub struct BenchmarkGroup<'a> {
    benchmark: &'a Benchmark,
    name: String,
    config: Config,
}

impl BenchmarkGroup<'_> {
    pub fn target(&mut self, target: impl Into<String>) -> &mut Self {
        self.config.target = target.into();
        self
    }

    pub fn protocol(&mut self, protocol: Protocol) -> &mut Self {
        self.config.protocol = protocol;
        self
    }

    pub fn connections(&mut self, connections: usize) -> &mut Self {
        self.config.connections = connections;
        self
    }

    pub fn streams(&mut self, streams: usize) -> &mut Self {
        self.config.streams = streams;
        self
    }

    pub fn warm_up_time(&mut self, warm_up_time: Duration) -> &mut Self {
        self.config.warm_up_time = warm_up_time;
        self
    }

    pub fn timeout(&mut self, timeout: Duration) -> &mut Self {
        self.config.timeout = timeout;
        self
    }

    pub fn load(&mut self, load: Load) -> &mut Self {
        self.config.load = load;
        self
    }

    pub fn bench_function<F: FnMut(&mut Bencher)>(
        &mut self,
        id: impl Into<BenchmarkId>,
        f: F,
    ) -> &mut Self {
        let BenchmarkId {
            function,
            parameter,
        } = id.into();
        let ids = [Some(self.name.clone()), function, parameter];
        self.benchmark
            .run(&self.config, ids.into_iter().flatten().collect(), f);
        self
    }

    pub fn bench_with_input<I: ?Sized, F: FnMut(&mut Bencher, &I)>(
        &mut self,
        id: BenchmarkId,
        input: &I,
        mut f: F,
    ) -> &mut Self {
        self.bench_function(id, |b| f(b, input))
    }

    pub fn finish(self) {}
}

fn measure(record: engine::Record, vus_max: usize) -> Measurement {
    let engine::Record {
        durations,
        status_codes,
        errors,
        data_received,
        dropped,
        elapsed,
    } = record;
    let total = elapsed.as_secs_f64();
    let counter = |count: u64| Counter {
        count,
        rate: if total > 0.0 {
            count as f64 / total
        } else {
            0.0
        },
    };

    let errored: u64 = errors.values().sum();
    let count = durations.count() + errored;
    let failed = errored
        + status_codes
            .iter()
            .filter(|&(&status, _)| status >= 400)
            .map(|(_, &n)| n)
            .sum::<u64>();
    Measurement {
        metrics: Metrics {
            http_req_duration: durations,
            http_reqs: counter(count),
            data_received: counter(data_received),
            http_req_failed: Rate {
                passes: failed,
                fails: count - failed,
                value: if count > 0 {
                    failed as f64 / count as f64
                } else {
                    0.0
                },
            },
            dropped_iterations: counter(dropped),
            vus_max,
        },
        status_codes,
        errors,
    }
}

fn relative_change(new: &Value, base: &Value) -> Option<Value> {
    if let (Some(new), Some(base)) = (new.as_f64(), base.as_f64()) {
        return Some((new / base - 1.0).into());
    }
    let (Some(new), Some(base)) = (new.as_object(), base.as_object()) else {
        return None;
    };
    let change = new
        .iter()
        .filter_map(|(key, new)| Some((key.clone(), relative_change(new, base.get(key)?)?)))
        .collect();
    Some(Value::Object(change))
}

fn print_measurement(full_id: &str, measurement: &Measurement, change: Option<&Value>) {
    let Metrics {
        http_req_duration: duration,
        http_reqs: Counter { count, rate },
        http_req_failed,
        dropped_iterations,
        ..
    } = &measurement.metrics;
    println!("{full_id}");
    println!(
        "{:24}duration: [min {:.3} ms, med {:.3} ms, p95 {:.3} ms, max {:.3} ms]",
        "",
        duration.min(),
        duration.med(),
        duration.percentile(95.0),
        duration.max()
    );
    println!(
        "{:24}http_reqs: {count} ({rate:.1}/s), failed: {:.2}%",
        "",
        http_req_failed.value * 100.0
    );
    if dropped_iterations.count > 0 {
        println!(
            "{:24}dropped_iterations: {} ({:.1}/s)",
            "", dropped_iterations.count, dropped_iterations.rate
        );
    }
    for (error, count) in &measurement.errors {
        println!("{:24}error: {error} ({count})", "");
    }
    if let Some(change) = change {
        let percent = |metric: &str, key: &str| {
            change["metrics"][metric][key].as_f64().unwrap_or(f64::NAN) * 100.0
        };
        println!(
            "{:24}change: [med {:+.2}%, p95 {:+.2}%, rate {:+.2}%]",
            "",
            percent("http_req_duration", "med"),
            percent("http_req_duration", "p(95)"),
            percent("http_reqs", "rate"),
        );
    }
}

fn read_json(path: &Path) -> Option<Value> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

fn write_json(path: &Path, value: &Value) {
    let json = serde_json::to_vec_pretty(value).expect("gumo: cannot serialize JSON");
    fs::write(path, json).unwrap_or_else(|e| panic!("gumo: cannot write {}: {e}", path.display()));
}

fn make_filename_safe(id: &str) -> String {
    id.replace(['?', '"', '/', '\\', '*', '<', '>', ':', '|', '^'], "_")
}

fn cargo_target_directory() -> PathBuf {
    #[derive(Deserialize)]
    struct Metadata {
        target_directory: PathBuf,
    }

    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(dir);
    }
    std::env::var_os("CARGO")
        .and_then(|cargo| {
            let output = Command::new(cargo)
                .args(["metadata", "--format-version", "1", "--no-deps"])
                .output()
                .ok()?;
            serde_json::from_slice::<Metadata>(&output.stdout).ok()
        })
        .map_or_else(
            || PathBuf::from("target"),
            |metadata| metadata.target_directory,
        )
}

#[macro_export]
macro_rules! gumo_group {
    (name = $name:ident; config = $config:expr; targets = $($target:path),+ $(,)?) => {
        pub fn $name() {
            let mut benchmark: $crate::Benchmark = $config.configure_from_args();
            $( $target(&mut benchmark); )+
        }
    };
    ($name:ident, $($target:path),+ $(,)?) => {
        $crate::gumo_group!(name = $name; config = $crate::Benchmark::default(); targets = $($target),+);
    };
}

#[macro_export]
macro_rules! gumo_main {
    ($($group:path),+ $(,)?) => {
        fn main() {
            $( $group(); )+
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::thread;

    /// Answers every request with `status`.
    fn server(status: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                thread::spawn(move || {
                    let reader = BufReader::new(stream.try_clone().unwrap());
                    for line in reader.lines().map_while(Result::ok) {
                        if line.is_empty() {
                            let response =
                                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
                            let _ = stream.write_all(response.as_bytes());
                        }
                    }
                });
            }
        });
        format!("http://{address}")
    }

    /// Runs a benchmark named `id` in `directory`, returning how many requests it created.
    fn run(directory: &Path, status: &'static str, args: &[&str]) -> usize {
        let mut benchmark = Benchmark::default()
            .target(server(status))
            .connections(1)
            .warm_up_time(Duration::ZERO)
            .load(Load::SharedIterations { iterations: 5 });
        benchmark.output_directory = directory.to_path_buf();
        benchmark.args = Args::from_command_line([&["bench"], args].concat()).unwrap();
        let mut requests = 0;
        benchmark.bench_function("id", |b| {
            b.iter(|| {
                requests += 1;
                Request::get("/").body("").unwrap()
            })
        });
        requests
    }

    struct TemporaryDirectory(PathBuf);

    impl TemporaryDirectory {
        fn new(name: &str) -> Self {
            let name = format!("gumo-{name}-{}", std::process::id());
            TemporaryDirectory(std::env::temp_dir().join(name))
        }
    }

    impl Drop for TemporaryDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn list_filter_and_test_save_nothing() {
        let directory = TemporaryDirectory::new("list");
        assert_eq!(run(&directory.0, "200 OK", &["--list"]), 0);
        assert_eq!(run(&directory.0, "200 OK", &["other"]), 0);
        assert_eq!(run(&directory.0, "200 OK", &["--test"]), 1);
        assert!(!directory.0.exists());
    }

    #[test]
    #[should_panic(expected = "id failed")]
    fn test_fails_on_error_status() {
        let directory = TemporaryDirectory::new("test");
        run(&directory.0, "500 Internal Server Error", &["--test"]);
    }

    #[test]
    fn baselines() {
        let directory = TemporaryDirectory::new("baselines");
        let read = |path: &str| fs::read(directory.0.join("id").join(path)).unwrap();
        assert_eq!(run(&directory.0, "200 OK", &["--save-baseline", "main"]), 5);
        let saved = read("main/summary.json");
        assert_eq!(saved, read("new/summary.json"));

        run(&directory.0, "200 OK", &[]);
        run(&directory.0, "200 OK", &["--baseline", "main"]);
        assert_eq!(saved, read("main/summary.json"));
        let rate = |path: &str| {
            let summary: Value = serde_json::from_slice(&read(path)).unwrap();
            summary["metrics"]["http_reqs"]["rate"].as_f64().unwrap()
        };
        let expected = rate("new/summary.json") / rate("main/summary.json") - 1.0;
        assert!((rate("change/summary.json") - expected).abs() < 1e-9);

        run(&directory.0, "200 OK", &["--baseline-lenient", "missing"]);
        assert!(!directory.0.join("id/change").exists());
    }

    #[test]
    #[should_panic(expected = "no baseline named missing")]
    fn missing_baseline() {
        let directory = TemporaryDirectory::new("missing");
        run(&directory.0, "200 OK", &["--baseline", "missing"]);
    }

    #[cfg(feature = "plot")]
    #[test]
    fn last_duration_requires_the_same_load() {
        let directory = TemporaryDirectory::new("duration");
        run(&directory.0, "200 OK", &[]);
        let new = directory.0.join("id/new");
        let duration = |iterations| last_duration(&new, &Load::SharedIterations { iterations });
        assert!(duration(5).is_some_and(|duration| !duration.is_zero()));
        assert_eq!(duration(6), None);
        assert_eq!(last_duration(&directory.0, &Load::ramping()), None);
    }
}
