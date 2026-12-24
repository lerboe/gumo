use std::time::Duration;

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use hdrhistogram::Histogram;
use hdrhistogram::serialization::V2DeflateSerializer;
use hdrhistogram::serialization::{Deserializer as HistogramDeserializer, Serializer as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser};

/// Significant decimal digits to which the histogram distinguishes durations.
const PRECISION: u8 = 3;

/// The largest value the histogram can resize to (146 years in nanoseconds).
const MAX_NANOS: u64 = i64::MAX as u64 / 2;

/// The distribution of durations. All statistics are in milliseconds, and 0 if nothing was
/// recorded.
///
/// Average, minimum and maximum are exact; percentiles are accurate to three significant digits.
#[derive(Clone, Debug)]
pub struct Trend {
    /// Durations in nanoseconds.
    histogram: Histogram<u64>,
    min: Duration,
    max: Duration,
    sum: Duration,
}

impl Default for Trend {
    fn default() -> Self {
        Trend {
            histogram: Histogram::new(PRECISION).expect("gumo: the precision is valid"),
            min: Duration::ZERO,
            max: Duration::ZERO,
            sum: Duration::ZERO,
        }
    }
}

impl Trend {
    pub fn record(&mut self, duration: Duration) {
        let nanos = duration.as_nanos().min(MAX_NANOS.into()) as u64;
        self.min = match self.count() {
            0 => duration,
            _ => self.min.min(duration),
        };
        self.max = self.max.max(duration);
        self.sum += duration;
        self.histogram
            .record(nanos)
            .expect("gumo: the histogram resizes to fit any duration");
    }

    /// Adds everything recorded in `other`.
    #[cfg(feature = "plot")]
    pub(crate) fn merge(&mut self, other: &Trend) {
        if other.count() == 0 {
            return;
        }
        self.min = match self.count() {
            0 => other.min,
            _ => self.min.min(other.min),
        };
        self.max = self.max.max(other.max);
        self.sum += other.sum;
        self.histogram
            .add(&other.histogram)
            .expect("gumo: the histogram resizes to fit any duration");
    }

    /// Number of recorded durations.
    pub fn count(&self) -> u64 {
        self.histogram.len()
    }

    pub fn avg(&self) -> f64 {
        match self.count() {
            0 => 0.0,
            count => millis(self.sum) / count as f64,
        }
    }

    pub fn min(&self) -> f64 {
        millis(self.min)
    }

    pub fn med(&self) -> f64 {
        self.percentile(50.0)
    }

    pub fn max(&self) -> f64 {
        millis(self.max)
    }

    /// The duration that `p` percent of the recorded durations do not exceed, e.g.
    /// `percentile(99.9)`.
    ///
    /// # Panics
    ///
    /// If `p` is not between 0 and 100.
    pub fn percentile(&self, p: f64) -> f64 {
        assert!(
            (0.0..=100.0).contains(&p),
            "gumo: percentile {p} is not between 0 and 100"
        );
        let nanos = self.histogram.value_at_quantile(p / 100.0);
        // The histogram rounds up to the end of a bucket, which may lie beyond the maximum.
        millis(Duration::from_nanos(nanos).clamp(self.min, self.max))
    }
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// The serialized form: common statistics for readers of the JSON, and the histogram (HdrHistogram
/// V2 + DEFLATE, in base64) to query any other percentile.
#[derive(Serialize, Deserialize)]
struct Summary {
    avg: f64,
    min: f64,
    #[serde(skip_deserializing)]
    med: f64,
    max: f64,
    #[serde(rename = "p(90)", skip_deserializing)]
    p90: f64,
    #[serde(rename = "p(95)", skip_deserializing)]
    p95: f64,
    #[serde(rename = "p(99)", skip_deserializing)]
    p99: f64,
    histogram: String,
}

impl Serialize for Trend {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut histogram = Vec::new();
        V2DeflateSerializer::new()
            .serialize(&self.histogram, &mut histogram)
            .map_err(ser::Error::custom)?;
        Summary {
            avg: self.avg(),
            min: self.min(),
            med: self.med(),
            max: self.max(),
            p90: self.percentile(90.0),
            p95: self.percentile(95.0),
            p99: self.percentile(99.0),
            histogram: BASE64_STANDARD.encode(histogram),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Trend {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let summary = Summary::deserialize(deserializer)?;
        let bytes = BASE64_STANDARD
            .decode(&summary.histogram)
            .map_err(de::Error::custom)?;
        let mut histogram: Histogram<u64> = HistogramDeserializer::new()
            .deserialize(&mut bytes.as_slice())
            .map_err(de::Error::custom)?;
        histogram.auto(true);
        let duration =
            |millis: f64| Duration::try_from_secs_f64(millis / 1000.0).map_err(de::Error::custom);
        let (min, max) = (duration(summary.min)?, duration(summary.max)?);
        if min > max {
            return Err(de::Error::custom("min is greater than max"));
        }
        Ok(Trend {
            min,
            max,
            sum: duration(summary.avg * histogram.len() as f64)?,
            histogram,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() <= expected * 0.001,
            "{actual} is not close to {expected}"
        );
    }

    fn trend() -> Trend {
        let mut trend = Trend::default();
        for ms in 1..=10_000 {
            trend.record(Duration::from_millis(ms));
        }
        trend
    }

    #[test]
    fn percentiles() {
        let trend = trend();
        assert_eq!(trend.count(), 10_000);
        assert_eq!(trend.min(), 1.0);
        assert_eq!(trend.max(), 10_000.0);
        assert_close(trend.avg(), 5000.5);
        for p in [1.0, 50.0, 90.0, 99.0, 99.9, 99.99] {
            assert_close(trend.percentile(p), p * 100.0);
        }
        assert_eq!(trend.percentile(100.0), trend.max());
    }

    #[test]
    fn empty() {
        let trend = Trend::default();
        let trend: Trend = serde_json::from_str(&serde_json::to_string(&trend).unwrap()).unwrap();
        assert_eq!(trend.count(), 0);
        for value in [
            trend.avg(),
            trend.min(),
            trend.percentile(99.0),
            trend.max(),
        ] {
            assert_eq!(value, 0.0);
        }
    }

    #[test]
    fn single_duration_is_exact() {
        let mut trend = Trend::default();
        trend.record(Duration::from_nanos(123_456_789));
        for value in [trend.min(), trend.percentile(0.0), trend.med(), trend.max()] {
            assert_eq!(value, 123.456789);
        }
    }

    #[test]
    fn serialization_keeps_every_percentile() {
        let trend = trend();
        let json = serde_json::to_value(&trend).unwrap();
        assert_eq!(json["p(99)"], trend.percentile(99.0));
        let mut read: Trend = serde_json::from_value(json).unwrap();
        for p in 0..=1000 {
            let p = f64::from(p) / 10.0;
            assert_eq!(read.percentile(p), trend.percentile(p));
        }
        assert_close(read.avg(), trend.avg());
        read.record(Duration::from_secs(1000));
        assert_eq!(read.max(), 1_000_000.0);
    }

    #[test]
    #[should_panic(expected = "not between 0 and 100")]
    fn percentile_out_of_range() {
        Trend::default().percentile(101.0);
    }
}
