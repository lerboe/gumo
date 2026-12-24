//! Command-line arguments of benchmark binaries, modelled after criterion's.

use std::ffi::OsString;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use regex::Regex;

#[cfg(feature = "plot")]
use crate::Visualization;
use crate::{Config, Load, make_filename_safe};

/// Directories next to the baselines that are managed by gumo itself.
const RESERVED_BASELINES: [&str; 3] = ["new", "base", "change"];

/// What to plot during the benchmarks.
#[cfg(feature = "plot")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Plotting {
    /// Nothing. The default for benchmarks that do not take command-line arguments, e.g. in tests.
    #[default]
    Off,
    /// The default visualization of each load.
    Auto,
    Forced(Visualization),
}

/// Runs the gumo benchmarks of this binary.
#[derive(Clone, Debug, Default, Parser)]
pub(crate) struct Args {
    /// Only run benchmarks whose name matches this regular expression.
    filter: Option<String>,
    /// Only run the benchmark whose name is exactly FILTER.
    #[arg(long, requires = "filter")]
    exact: bool,
    /// List the benchmarks instead of running them.
    #[arg(long, conflicts_with = "test")]
    pub(crate) list: bool,
    /// Send a single request per benchmark to check that it works, without saving any results.
    #[arg(long)]
    pub(crate) test: bool,
    /// Plot this during every benchmark, instead of what suits its load best.
    #[cfg(feature = "plot")]
    #[arg(long, value_name = "VISUALIZATION", conflicts_with_all = ["list", "test"])]
    plot: Option<Visualization>,
    /// Do not plot anything.
    #[cfg(feature = "plot")]
    #[arg(long, conflicts_with = "plot")]
    no_plot: bool,
    /// Override the warm-up time of every benchmark.
    #[arg(long, value_name = "SECONDS", value_parser = seconds)]
    warm_up_time: Option<Duration>,
    /// Override how long every benchmark is measured. The stages of an envelope are scaled to
    /// this total; loads that do not end after a fixed time are not affected.
    #[arg(long, value_name = "SECONDS", value_parser = positive_seconds)]
    measurement_time: Option<Duration>,
    /// Save the results under this name, to compare against them later.
    #[arg(short, long, value_name = "NAME", value_parser = baseline)]
    pub(crate) save_baseline: Option<String>,
    /// Compare against the results saved under this name instead of the previous run, and fail
    /// if there are none.
    #[arg(short, long, value_name = "NAME", value_parser = baseline, conflicts_with = "save_baseline")]
    pub(crate) baseline: Option<String>,
    /// Like --baseline, but benchmarks without saved results are not compared.
    #[arg(long, value_name = "NAME", value_parser = baseline, conflicts_with_all = ["save_baseline", "baseline"])]
    pub(crate) baseline_lenient: Option<String>,

    // Passed by cargo, or to every test and benchmark binary alike.
    #[arg(long, hide = true)]
    bench: bool,
    #[arg(long, hide = true)]
    nocapture: bool,
    #[arg(long, hide = true)]
    show_output: bool,
    #[arg(long, hide = true)]
    include_ignored: bool,

    /// FILTER, compiled.
    #[arg(skip)]
    pattern: Option<Regex>,
    /// --plot and --no-plot, combined.
    #[cfg(feature = "plot")]
    #[arg(skip)]
    pub(crate) plotting: Plotting,
}

impl Args {
    pub(crate) fn from_command_line<I, T>(args: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let mut args = Args::try_parse_from(args)?;
        if let Some(filter) = &args.filter {
            let pattern = if args.exact {
                Regex::new(&format!("^{}$", regex::escape(filter)))
            } else {
                Regex::new(filter)
            };
            args.pattern = Some(pattern.map_err(|error| {
                Args::command().error(ErrorKind::ValueValidation, format!("FILTER: {error}"))
            })?);
        }
        #[cfg(feature = "plot")]
        {
            args.plotting = match args.plot {
                Some(visualization) => Plotting::Forced(visualization),
                None if args.no_plot => Plotting::Off,
                None => Plotting::Auto,
            };
        }
        Ok(args)
    }

    pub(crate) fn matches(&self, full_id: &str) -> bool {
        self.pattern
            .as_ref()
            .is_none_or(|pattern| pattern.is_match(full_id))
    }

    /// Applies the overrides to the configuration of a benchmark.
    pub(crate) fn configure(&self, config: &mut Config) {
        if let Some(warm_up_time) = self.warm_up_time {
            config.warm_up_time = warm_up_time;
        }
        let Some(time) = self.measurement_time else {
            return;
        };
        match &mut config.load {
            Load::ConstantVus { duration } | Load::ConstantArrivalRate { duration, .. } => {
                *duration = time;
            }
            Load::CustomEnvelope { stages, .. } => {
                let total: Duration = stages.iter().map(|stage| stage.duration).sum();
                if !total.is_zero() {
                    let factor = time.as_secs_f64() / total.as_secs_f64();
                    for stage in stages {
                        stage.duration = stage.duration.mul_f64(factor);
                    }
                }
            }
            Load::Ramping { .. } | Load::SharedIterations { .. } => {}
        }
    }
}

fn seconds(value: &str) -> Result<Duration, String> {
    let seconds: f64 = value.parse().map_err(|_| "not a number".to_string())?;
    Duration::try_from_secs_f64(seconds).map_err(|error| error.to_string())
}

fn positive_seconds(value: &str) -> Result<Duration, String> {
    match seconds(value)? {
        Duration::ZERO => Err("must be positive".to_string()),
        duration => Ok(duration),
    }
}

fn baseline(name: &str) -> Result<String, String> {
    if RESERVED_BASELINES.contains(&name) {
        return Err("this name is used by gumo itself".to_string());
    }
    if name.is_empty() || name.starts_with('.') || make_filename_safe(name) != name {
        return Err("not usable as a directory name".to_string());
    }
    Ok(name.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Benchmark, Stage};

    fn parse(args: &[&str]) -> Result<Args, clap::Error> {
        Args::from_command_line([&["bench", "--bench"], args].concat())
    }

    #[test]
    fn filters() {
        assert!(parse(&[]).unwrap().matches("echo/post/0"));
        let pattern = parse(&["post/(0|1)$"]).unwrap();
        assert!(pattern.matches("echo/post/0"));
        assert!(!pattern.matches("echo/post/1024"));
        let exact = parse(&["--exact", "echo/post/1"]).unwrap();
        assert!(exact.matches("echo/post/1"));
        assert!(!exact.matches("echo/post/1024"));
        assert!(!parse(&["--exact", "a.c"]).unwrap().matches("abc"));
    }

    #[test]
    fn rejects_invalid_arguments() {
        for args in [
            &["("][..],
            &["--exact"],
            &["--unknown"],
            &["--list", "--test"],
            &["--warm-up-time", "-1"],
            &["--measurement-time", "0"],
            &["--save-baseline", "new"],
            &["--save-baseline", "../elsewhere"],
            &["--save-baseline", "a", "--baseline", "b"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
    }

    #[cfg(feature = "plot")]
    #[test]
    fn plotting() {
        let plotting = |args| parse(args).map(|args| args.plotting).ok();
        assert_eq!(Args::default().plotting, Plotting::Off);
        assert_eq!(plotting(&[]), Some(Plotting::Auto));
        assert_eq!(plotting(&["--no-plot"]), Some(Plotting::Off));
        assert_eq!(
            plotting(&["--plot=hdr-histogram"]),
            Some(Plotting::Forced(Visualization::HdrHistogram))
        );
        assert_eq!(
            plotting(&["--plot=latency-throughput"]),
            Some(Plotting::Forced(Visualization::LatencyThroughput))
        );
        for args in [
            &["--plot"][..],
            &["--plot=other"],
            &["--plot=hdr-histogram", "--no-plot"],
        ] {
            assert_eq!(plotting(args), None, "{args:?}");
        }
    }

    #[test]
    fn overrides_times() {
        let args = parse(&["--warm-up-time", "0.5", "--measurement-time", "2"]).unwrap();
        let mut config = Benchmark::default().config;
        args.configure(&mut config);
        assert_eq!(config.warm_up_time, Duration::from_millis(500));
        let Load::ConstantVus { duration } = config.load else {
            panic!("the kind of load changed");
        };
        assert_eq!(duration, Duration::from_secs(2));

        let stage = |seconds| Stage {
            duration: Duration::from_secs(seconds),
            target: 10,
        };
        config.load = Load::CustomEnvelope {
            start_rate: 0,
            stages: vec![stage(1), stage(3)],
        };
        args.configure(&mut config);
        let Load::CustomEnvelope { stages, .. } = config.load else {
            panic!("the kind of load changed");
        };
        assert_eq!(stages[0].duration, Duration::from_millis(500));
        assert_eq!(stages[1].duration, Duration::from_millis(1500));
    }
}
