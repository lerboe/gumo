//! The latency distribution, as HdrHistogram plots it: latency against the percentile, with an x
//! axis that gives every further nine (90%, 99%, 99.9%, ...) the same space.

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::Color;

use super::{AxisOptions, Series, Visual, render_latencies};
use crate::{Sample, SampleOutcome, Trend};

/// Number of intervals the x axis is split into.
const STEPS: u32 = 240;

/// Latencies of all responses.
#[derive(Default)]
pub(super) struct Distribution {
    latencies: Trend,
    /// Whether latencies changed since the points were computed.
    dirty: bool,
    /// (number of nines, latency) points.
    points: Vec<(f64, f64)>,
}

impl Distribution {
    /// Nines on the x axis: as many as it takes to tell the slowest response from the others.
    fn nines(&self) -> u32 {
        let count = self.latencies.count().max(1) as f64;
        (count.log10().ceil() as u32).max(1)
    }
}

impl Visual for Distribution {
    fn add(&mut self, sample: &Sample) {
        if let SampleOutcome::Response { duration } = sample.outcome {
            self.latencies.record(duration);
            self.dirty = true;
        }
    }

    fn update(&mut self) {
        if !self.dirty {
            return;
        }
        let nines = f64::from(self.nines());
        self.points = (0..=STEPS)
            .map(|step| nines * f64::from(step) / f64::from(STEPS))
            .map(|nines| (nines, self.latencies.percentile(percentile(nines))))
            .collect();
        self.dirty = false;
    }

    fn render(&self, frame: &mut Frame, area: Rect) {
        let nines = self.nines();
        let x_axis = AxisOptions {
            title: "percentile",
            bounds: [0.0, nines.into()],
            labels: (0..=nines).map(format_percentile).collect(),
        };
        let series = [Series {
            name: None,
            color: Color::Cyan,
            points: &self.points,
        }];
        render_latencies("latency by percentile", &series, x_axis, frame, area);
    }
}

/// The percentile with this many nines, e.g. 99.9 for 3.
fn percentile(nines: f64) -> f64 {
    100.0 * (1.0 - 0.1f64.powf(nines))
}

fn format_percentile(nines: u32) -> String {
    let decimals = nines.saturating_sub(2) as usize;
    format!("{:.decimals$}%", percentile(nines.into()))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn distribution(count: u64) -> Distribution {
        let mut distribution = Distribution::default();
        for ms in 1..=count {
            distribution.add(&Sample {
                offset: Duration::ZERO,
                outcome: SampleOutcome::Response {
                    duration: Duration::from_millis(ms),
                },
            });
        }
        distribution.update();
        distribution
    }

    #[test]
    fn latency_by_percentile() {
        let points = distribution(1000).points;
        assert!(points.is_sorted_by(|a, b| a.0 < b.0 && a.1 <= b.1));
        for (nines, latency) in [(0.0, 1.0), (1.0, 900.0), (2.0, 990.0), (3.0, 1000.0)] {
            let point = points.iter().find(|(x, _)| *x == nines).unwrap();
            // Percentiles are only accurate to three digits.
            assert!((point.1 - latency).abs() <= 0.002 * latency, "{point:?}");
        }
    }

    #[test]
    fn axis_grows_with_the_number_of_responses() {
        for (count, nines) in [(0, 1), (1, 1), (10, 1), (11, 2), (100, 2), (1001, 4)] {
            assert_eq!(distribution(count).nines(), nines, "{count}");
        }
        let labels: Vec<_> = (0..=4).map(format_percentile).collect();
        assert_eq!(labels, ["0%", "90%", "99%", "99.9%", "99.99%"]);
    }
}
