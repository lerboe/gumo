use std::collections::BTreeMap;
use std::fmt::Display;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use cli::Args;
#[cfg(feature = "plot")]
use cli::Plotting;
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod cli;
mod engine;
#[cfg(feature = "plot")]
mod plot;
mod trend;
mod user;

pub use trend::Trend;
pub use user::User;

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

    /// How a benchmark with this load is plotted: as a latency throughput curve if the load is
    /// meant to vary the request rate, or else as a histogram.
    pub fn default_vis(&self) -> Visualization {
        match self {
            Load::CustomEnvelope { .. } | Load::Ramping { .. } => Visualization::LatencyThroughput,
            Load::ConstantVus { .. }
            | Load::ConstantArrivalRate { .. }
            | Load::SharedIterations { .. } => Visualization::HdrHistogram,
        }
    }
}

/// What to plot during a benchmark.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Visualization {
    /// The p50 and p99 latency against the offered load, i.e. the request rate.
    LatencyThroughput,
    /// The distribution of all latencies: latency against the percentile.
    HdrHistogram,
}

#[derive(Clone, Debug, Serialize)]
struct Config {
    /// Number of virtual users, which bounds the number of concurrent requests.
    vus: usize,
    /// Number of arrivals that may wait for an idle virtual user.
    queue: usize,
    warm_up_time: Duration,
    load: Load,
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
    /// How long requests that succeeded took, including their time in the queue.
    pub iteration_duration: Trend,
    /// Requests that were sent, whether they succeeded or not.
    pub iterations: Counter,
    /// Share of requests that failed; `passes` counts those that did.
    pub iterations_failed: Rate,
    /// Scheduled requests that were not sent because every virtual user was busy and the queue
    /// full.
    pub dropped_iterations: Counter,
    pub vus_max: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Measurement {
    pub metrics: Metrics,
    pub errors: BTreeMap<String, u64>,
}

/// An event of one request of the measured phase, reported live by [`Benchmark::measure`].
///
/// Every request is reported as [`SampleOutcome::Sent`], and later, with the same offset, as
/// either [`SampleOutcome::Response`] or [`SampleOutcome::Error`]; or only as
/// [`SampleOutcome::Dropped`]. Events arrive in the order they happened.
#[derive(Clone, Debug)]
pub struct Sample {
    /// When the request arrived (or, if dropped, was scheduled), relative to the start of the
    /// measured phase.
    pub offset: Duration,
    pub outcome: SampleOutcome,
}

#[derive(Clone, Debug)]
pub enum SampleOutcome {
    /// The request was sent or queued; its response or error follows.
    Sent,
    Response {
        duration: Duration,
    },
    Error(String),
    /// The request was not sent because every virtual user was busy and the queue full.
    Dropped,
}

pub struct Bencher<'a> {
    config: &'a Config,
    runtime: &'a tokio::runtime::Runtime,
    record: Option<engine::Record>,
    observer: Option<mpsc::Sender<Sample>>,
    /// The plot to draw during the benchmark, instead of notifying the observer.
    #[cfg(feature = "plot")]
    plot: Option<(plot::View, plot::Screen)>,
}

impl<'a> Bencher<'a> {
    /// Runs the benchmark, calling `routine` once for every request. The future it returns sends
    /// the request and waits for the response, on a tokio runtime; how long it takes is measured.
    ///
    /// gumo waits for every future to finish, so there should be a limit to how long one can take.
    pub fn iter<T, E, R>(&mut self, routine: impl FnMut() -> R)
    where
        T: 'static,
        E: Display + Send + 'static,
        R: Future<Output = Result<T, E>> + Send + 'static,
    {
        self.on_warmed_up(|| ()).iter(routine);
    }

    /// Like [`Bencher::iter`], but for code that blocks: `routine` is called on this thread, once
    /// for every request, and returns when the request is answered. It may borrow and change local
    /// state.
    ///
    /// Requests are handled one at a time, whatever [`Benchmark::vus`] is. The others wait in the
    /// queue, see [`Benchmark::queue`].
    pub fn iter_blocking<T>(&mut self, routine: impl FnMut() -> T) {
        self.on_warmed_up(|| ()).iter_blocking(routine);
    }

    /// Like [`Bencher::iter`], but requests are sent by virtual users with a state of their own,
    /// e.g. a connection each. `users` creates them, given their index, and `routine` is called
    /// once for every request. Both are called on a tokio runtime.
    pub fn iter_with_users<U: User>(
        &mut self,
        users: impl FnMut(usize) -> U,
        routine: impl FnMut() -> U::Request,
    ) {
        self.on_warmed_up(|| ()).iter_with_users(users, routine);
    }

    /// Calls `f` once the warm-up is done, right before the measurement starts, e.g. to reset the
    /// statistics of the benchmarked system or to start profiling it:
    ///
    /// ```no_run
    /// # use std::sync::atomic::{AtomicU64, Ordering};
    /// # fn benchmark(b: &mut gumo::Benchmark, requests: &AtomicU64) {
    /// b.bench_function("health", |b| {
    ///     b.on_warmed_up(|| requests.store(0, Ordering::Relaxed))
    ///         .iter(|| async { Ok::<_, std::io::Error>(()) })
    /// });
    /// # }
    /// ```
    ///
    /// All requests of the warm-up are finished by then, and none is sent until `f` returns. `f`
    /// may block, and the time it takes is not measured. It is called even if there is no warm-up.
    pub fn on_warmed_up<W: FnOnce()>(&mut self, f: W) -> WarmedUpBencher<'_, 'a, W> {
        WarmedUpBencher {
            bencher: self,
            warmed_up: f,
        }
    }

    /// Keeps what `run` recorded, and plots the samples it sends if there is a plot to draw.
    fn record(&mut self, run: impl FnOnce(Option<mpsc::Sender<Sample>>) -> engine::Record) {
        #[cfg(feature = "plot")]
        if let Some((view, screen)) = self.plot.take() {
            let (plot, samples) = plot::Plot::start(view, screen);
            self.record = Some(run(Some(samples)));
            plot.finish();
            return;
        }
        self.record = Some(run(self.observer.take()));
    }

    fn into_measurement(self) -> Measurement {
        let record = self
            .record
            .expect("gumo: the benchmark did not call Bencher::iter");
        measure(record)
    }
}

/// A [`Bencher`] that calls a function once the warm-up is done, see [`Bencher::on_warmed_up`].
#[must_use = "the benchmark only runs when calling `iter`, `iter_blocking` or `iter_with_users`"]
pub struct WarmedUpBencher<'b, 'a, W> {
    bencher: &'b mut Bencher<'a>,
    warmed_up: W,
}

impl<W: FnOnce()> WarmedUpBencher<'_, '_, W> {
    /// See [`Bencher::iter`].
    pub fn iter<T, E, R>(self, routine: impl FnMut() -> R)
    where
        T: 'static,
        E: Display + Send + 'static,
        R: Future<Output = Result<T, E>> + Send + 'static,
    {
        self.iter_with_users(|_| user::Stateless::new(), routine);
    }

    /// See [`Bencher::iter_blocking`].
    pub fn iter_blocking<T>(self, routine: impl FnMut() -> T) {
        let WarmedUpBencher { bencher, warmed_up } = self;
        let config = bencher.config;
        bencher.record(|observer| engine::run_blocking(config, routine, warmed_up, observer));
    }

    /// See [`Bencher::iter_with_users`].
    pub fn iter_with_users<U: User>(
        self,
        users: impl FnMut(usize) -> U,
        routine: impl FnMut() -> U::Request,
    ) {
        let WarmedUpBencher { bencher, warmed_up } = self;
        let (runtime, config) = (bencher.runtime, bencher.config);
        bencher
            .record(|observer| engine::run(runtime, config, users, routine, warmed_up, observer));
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
                vus: 50,
                queue: 1_000,
                warm_up_time: Duration::from_secs(3),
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
    ///
    /// This also turns on plotting: unless there is a `--no-plot` argument, or the output is not a
    /// terminal, every benchmark shows a [`Visualization`].
    pub fn configure_from_args(mut self) -> Self {
        self.args =
            Args::from_command_line(std::env::args_os()).unwrap_or_else(|error| error.exit());
        self
    }

    /// Number of virtual users, which bounds the number of concurrent requests; 50 by default.
    pub fn vus(mut self, vus: usize) -> Self {
        self.config.vus = vus;
        self
    }

    /// Number of scheduled requests that may wait while every virtual user is busy; 1,000 by
    /// default. Their latency includes the wait. Requests that find the queue full are dropped.
    /// Loads without a schedule, such as [`Load::ConstantVus`], never queue.
    pub fn queue(mut self, queue: usize) -> Self {
        self.config.queue = queue;
        self
    }

    pub fn warm_up_time(mut self, warm_up_time: Duration) -> Self {
        self.config.warm_up_time = warm_up_time;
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

    fn bencher<'a>(&'a self, config: &'a Config) -> Bencher<'a> {
        Bencher {
            config,
            runtime: &self.runtime,
            record: None,
            observer: None,
            #[cfg(feature = "plot")]
            plot: None,
        }
    }

    /// Runs `f` outside of any benchmark: nothing is written to disk or printed. Every request of
    /// the measured phase is sent to `observer` as it completes, which allows following the load
    /// test live.
    pub fn measure(
        &self,
        f: impl FnOnce(&mut Bencher),
        observer: Option<mpsc::Sender<Sample>>,
    ) -> Measurement {
        let mut bencher = self.bencher(&self.config);
        bencher.observer = observer;
        f(&mut bencher);
        bencher.into_measurement()
    }

    /// Like [`Benchmark::measure`], but plots the load's [default visualization] on the whole
    /// terminal until the user quits, which ends the process if the load test is still running.
    ///
    /// Nothing is plotted if the standard output is not a terminal, or if the load has stages but
    /// they do not vary the request rate.
    ///
    /// [default visualization]: Load::default_vis
    #[cfg(feature = "plot")]
    pub fn measure_with_plot(
        &self,
        title: impl Into<String>,
        f: impl FnOnce(&mut Bencher),
    ) -> Measurement {
        let mut bencher = self.bencher(&self.config);
        if plot::Plot::is_supported() {
            let load = &self.config.load;
            bencher.plot = plot::View::new(title.into(), load.default_vis(), load, None)
                .map(|view| (view, plot::Screen::Full));
        }
        f(&mut bencher);
        bencher.into_measurement()
    }

    /// Sends a single request to check that the benchmark works.
    fn test<F: FnMut(&mut Bencher)>(&self, full_id: &str, mut config: Config, mut f: F) {
        config.vus = 1;
        config.warm_up_time = Duration::ZERO;
        config.load = Load::SharedIterations { iterations: 1 };
        let mut bencher = self.bencher(&config);
        f(&mut bencher);
        if let Some(error) = bencher.into_measurement().errors.keys().next() {
            panic!("gumo: {full_id} failed: {error}");
        }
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

        let mut bencher = self.bencher(&config);
        #[cfg(feature = "plot")]
        {
            bencher.plot = self
                .view(&full_id, &config.load, &base)
                .map(|view| (view, plot::Screen::Inline));
        }
        f(&mut bencher);
        let measurement = bencher.into_measurement();
        let summary =
            serde_json::to_value(&measurement).expect("gumo: cannot serialize the summary");
        write_json(&new.join("summary.json"), &summary);

        let change = read_json(&reference.join("summary.json"))
            .and_then(|reference| relative_change(&summary, &reference))
            // Results of older versions have different metrics.
            .filter(|change| change["metrics"]["iterations"].is_object());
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

    /// What to plot, if anything. `last_run` is the directory with the results of the previous run.
    #[cfg(feature = "plot")]
    fn view(&self, full_id: &str, load: &Load, last_run: &Path) -> Option<plot::View> {
        let (visualization, forced) = match self.args.plotting {
            Plotting::Off => return None,
            Plotting::Auto => (load.default_vis(), false),
            Plotting::Forced(visualization) => (visualization, true),
        };
        // Only explain why there is no plot if the user asked for it.
        if !plot::Plot::is_supported() {
            if forced {
                eprintln!("gumo: not plotting {full_id}, the output is not a terminal");
            }
            return None;
        }
        let last_run = last_duration(last_run, load);
        let view = plot::View::new(full_id.to_string(), visualization, load, last_run);
        if view.is_none() && forced {
            eprintln!("gumo: not plotting {full_id}, its load does not vary the request rate");
        }
        view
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
    let iterations = &summary["metrics"]["iterations"];
    Duration::try_from_secs_f64(iterations["count"].as_f64()? / iterations["rate"].as_f64()?).ok()
}

pub struct BenchmarkGroup<'a> {
    benchmark: &'a Benchmark,
    name: String,
    config: Config,
}

impl BenchmarkGroup<'_> {
    pub fn vus(&mut self, vus: usize) -> &mut Self {
        self.config.vus = vus;
        self
    }

    pub fn queue(&mut self, queue: usize) -> &mut Self {
        self.config.queue = queue;
        self
    }

    pub fn warm_up_time(&mut self, warm_up_time: Duration) -> &mut Self {
        self.config.warm_up_time = warm_up_time;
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

fn measure(record: engine::Record) -> Measurement {
    let engine::Record {
        durations,
        errors,
        dropped,
        elapsed,
        vus: vus_max,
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

    let failed: u64 = errors.values().sum();
    let count = durations.count() + failed;
    Measurement {
        metrics: Metrics {
            iteration_duration: durations,
            iterations: counter(count),
            iterations_failed: Rate {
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
        iteration_duration: duration,
        iterations: Counter { count, rate },
        iterations_failed,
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
        "{:24}iterations: {count} ({rate:.1}/s), failed: {:.2}%",
        "",
        iterations_failed.value * 100.0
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
            percent("iteration_duration", "med"),
            percent("iteration_duration", "p(95)"),
            percent("iterations", "rate"),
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
    (@run $benchmark:expr; targets = $($target:path),+ $(,)?) => {
        let mut benchmark: $crate::Benchmark = $benchmark.configure_from_args();
        $( $target(&mut benchmark); )+
    };
    (@run $benchmark:expr; $option:ident = $value:expr; $($rest:tt)+) => {
        $crate::gumo_group!(@run $benchmark.$option($value); $($rest)+);
    };
    (name = $name:ident; $($rest:tt)+) => {
        pub fn $name() {
            $crate::gumo_group!(@run $crate::Benchmark::default(); $($rest)+);
        }
    };
    ($name:ident, $($target:path),+ $(,)?) => {
        $crate::gumo_group!(name = $name; targets = $($target),+);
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

    /// Runs a benchmark named `id` in `directory`, returning how many requests it created.
    fn run(directory: &Path, result: Result<(), &'static str>, args: &[&str]) -> usize {
        let mut benchmark = Benchmark::default()
            .vus(1)
            .warm_up_time(Duration::ZERO)
            .load(Load::SharedIterations { iterations: 5 });
        benchmark.output_directory = directory.to_path_buf();
        benchmark.args = Args::from_command_line([&["bench"], args].concat()).unwrap();
        let mut requests = 0;
        benchmark.bench_function("id", |b| {
            b.iter(|| {
                requests += 1;
                async move { result }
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
    fn default_visualizations() {
        let duration = Duration::from_secs(1);
        let envelope = Load::CustomEnvelope {
            start_rate: 0,
            stages: Vec::new(),
        };
        for load in [Load::ramping(), envelope] {
            assert_eq!(load.default_vis(), Visualization::LatencyThroughput);
        }
        for load in [
            Load::ConstantVus { duration },
            Load::ConstantArrivalRate { rate: 1, duration },
            Load::SharedIterations { iterations: 1 },
        ] {
            assert_eq!(load.default_vis(), Visualization::HdrHistogram);
        }
    }

    #[test]
    fn list_filter_and_test_save_nothing() {
        let directory = TemporaryDirectory::new("list");
        assert_eq!(run(&directory.0, Ok(()), &["--list"]), 0);
        assert_eq!(run(&directory.0, Ok(()), &["other"]), 0);
        assert_eq!(run(&directory.0, Ok(()), &["--test"]), 1);
        assert!(!directory.0.exists());
    }

    #[test]
    #[should_panic(expected = "id failed: no answer")]
    fn test_fails_on_errors() {
        let directory = TemporaryDirectory::new("test");
        run(&directory.0, Err("no answer"), &["--test"]);
    }

    #[test]
    fn baselines() {
        let directory = TemporaryDirectory::new("baselines");
        let read = |path: &str| fs::read(directory.0.join("id").join(path)).unwrap();
        assert_eq!(run(&directory.0, Ok(()), &["--save-baseline", "main"]), 5);
        let saved = read("main/summary.json");
        assert_eq!(saved, read("new/summary.json"));

        run(&directory.0, Ok(()), &[]);
        run(&directory.0, Ok(()), &["--baseline", "main"]);
        assert_eq!(saved, read("main/summary.json"));
        let rate = |path: &str| {
            let summary: Value = serde_json::from_slice(&read(path)).unwrap();
            summary["metrics"]["iterations"]["rate"].as_f64().unwrap()
        };
        let expected = rate("new/summary.json") / rate("main/summary.json") - 1.0;
        assert!((rate("change/summary.json") - expected).abs() < 1e-9);

        run(&directory.0, Ok(()), &["--baseline-lenient", "missing"]);
        assert!(!directory.0.join("id/change").exists());
    }

    #[test]
    #[should_panic(expected = "no baseline named missing")]
    fn missing_baseline() {
        let directory = TemporaryDirectory::new("missing");
        run(&directory.0, Ok(()), &["--baseline", "missing"]);
    }

    #[cfg(feature = "plot")]
    #[test]
    fn last_duration_requires_the_same_load() {
        let directory = TemporaryDirectory::new("duration");
        run(&directory.0, Ok(()), &[]);
        let new = directory.0.join("id/new");
        let duration = |iterations| last_duration(&new, &Load::SharedIterations { iterations });
        assert!(duration(5).is_some_and(|duration| !duration.is_zero()));
        assert_eq!(duration(6), None);
        assert_eq!(last_duration(&directory.0, &Load::ramping()), None);
    }
}
