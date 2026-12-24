//! Plots latency against the request rate, live in the terminal.

use std::io::{self, IsTerminal, stdout};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Once, mpsc};
use std::time::Duration;
use std::{panic, process, thread};

use ratatui::backend::CrosstermBackend;
use ratatui::crossterm::cursor::Show;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::crossterm::execute;
use ratatui::crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Style, Stylize};
use ratatui::symbols::Marker;
use ratatui::text::Line;
use ratatui::widgets::{Axis, Block, Chart, Dataset, GraphType, LegendPosition};
use ratatui::{DefaultTerminal, Frame, Terminal, TerminalOptions, Viewport};

use crate::{Load, Sample, SampleOutcome, Stage, Trend};

/// Number of request rate intervals the x axis is initially split into, one point of the curve
/// each. If the axis grows, there are up to twice as many.
const BUCKETS: usize = 100;
/// Height of an inline plot, in lines.
const INLINE_HEIGHT: u16 = 20;
/// The x axis of a ramp without a fixed end covers this much time at first, and grows by it.
const AXIS_INCREMENT: Duration = Duration::from_secs(30);
/// How much longer than the last run such a ramp is expected to take.
const AXIS_MARGIN: Duration = Duration::from_secs(10);

/// Where the plot is drawn.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Screen {
    /// Below the previous output. The plot closes when the load test ends, but stays visible.
    Inline = 1,
    /// On the whole terminal, until the user quits.
    Full = 2,
}

/// The screen currently drawn to, or 0.
static ACTIVE_SCREEN: AtomicU8 = AtomicU8::new(0);

/// A plot drawn by a background thread, while the load test runs on the current one.
pub(crate) struct Plot {
    thread: thread::JoinHandle<io::Result<()>>,
    /// Tells a finished load test from one that panicked.
    finished: mpsc::Sender<()>,
}

impl Plot {
    pub(crate) fn is_supported() -> bool {
        stdout().is_terminal()
    }

    /// Draws `curve` as soon as the first sample is sent to the returned channel.
    pub(crate) fn start(
        title: String,
        mut curve: Curve,
        screen: Screen,
    ) -> (Self, mpsc::Sender<Sample>) {
        let (sender, samples) = mpsc::channel();
        let (finished, is_finished) = mpsc::channel();
        let thread = thread::spawn(move || {
            // Until here the terminal is untouched: failing to connect is reported as usual.
            let Ok(sample) = samples.recv() else {
                return Ok(());
            };
            curve.add(sample);
            let result = open(screen).and_then(|mut terminal| {
                draw(
                    &title,
                    &mut curve,
                    screen,
                    &mut terminal,
                    &samples,
                    &is_finished,
                )
            });
            restore();
            result
        });
        (Plot { thread, finished }, sender)
    }

    /// Call once the load test finished; returns when the plot is closed.
    pub(crate) fn finish(self) {
        // Fails if the user already closed the plot.
        let _ = self.finished.send(());
        match self.thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => eprintln!("gumo: cannot plot: {error}"),
            Err(panic) => panic::resume_unwind(panic),
        }
    }
}

fn open(screen: Screen) -> io::Result<DefaultTerminal> {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let hook = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            restore();
            hook(info);
        }));
    });

    ACTIVE_SCREEN.store(screen as u8, Ordering::SeqCst);
    enable_raw_mode()?;
    let viewport = match screen {
        Screen::Inline => Viewport::Inline(INLINE_HEIGHT),
        Screen::Full => {
            execute!(stdout(), EnterAlternateScreen)?;
            Viewport::Fullscreen
        }
    };
    Terminal::with_options(
        CrosstermBackend::new(stdout()),
        TerminalOptions { viewport },
    )
}

/// Gives the terminal back, if a plot is using it.
fn restore() {
    let screen = ACTIVE_SCREEN.swap(0, Ordering::SeqCst);
    if screen == 0 {
        return;
    }
    // There is nothing left to try if the terminal cannot be restored.
    let _ = disable_raw_mode();
    if screen == Screen::Full as u8 {
        let _ = execute!(stdout(), LeaveAlternateScreen, Show);
    } else {
        let _ = execute!(stdout(), Show);
        // The cursor is in the last line of the plot.
        println!();
    }
}

fn draw(
    title: &str,
    curve: &mut Curve,
    screen: Screen,
    terminal: &mut DefaultTerminal,
    samples: &mpsc::Receiver<Sample>,
    is_finished: &mpsc::Receiver<()>,
) -> io::Result<()> {
    loop {
        while !curve.done {
            match samples.try_recv() {
                Ok(sample) => curve.add(sample),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    if is_finished.recv().is_err() {
                        // The load test panicked.
                        return Ok(());
                    }
                    curve.finish();
                }
            }
        }
        curve.update();
        let area = terminal
            .draw(|frame| render(title, curve, screen, frame))?
            .buffer
            .area;
        if screen == Screen::Inline {
            terminal.set_cursor_position((0, area.bottom().saturating_sub(1)))?;
            if curve.done {
                return Ok(());
            }
        }

        if event::poll(Duration::from_millis(100))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            let interrupt =
                key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL);
            let quit = matches!(key.code, KeyCode::Char('q') | KeyCode::Esc);
            if !curve.done && (interrupt || (quit && screen == Screen::Full)) {
                restore();
                eprintln!("gumo: aborted");
                process::exit(130);
            }
            if interrupt || quit {
                return Ok(());
            }
        }
    }
}

fn render(title: &str, curve: &Curve, screen: Screen, frame: &mut Frame) {
    let [status, chart] =
        Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(frame.area());

    let state = match (curve.done, screen) {
        (true, Screen::Inline) => "done".green(),
        (true, Screen::Full) => "done, press q to quit".green(),
        (false, Screen::Inline) => format!("{}, q to hide", curve.progress()).into(),
        (false, Screen::Full) => format!("{}, q to quit", curve.progress()).into(),
    };
    frame.render_widget(
        Line::from(vec![
            format!(" {title}").bold(),
            format!("  rate {:.0}/s", curve.rate_at(curve.elapsed)).into(),
            format!("  responses {}", curve.responses).into(),
            format!("  errors {}", curve.errors).red(),
            format!("  dropped {}", curve.dropped).magenta(),
            "  ".into(),
            state,
        ]),
        status,
    );

    let p50 = curve.points(|bucket| bucket.p50);
    let p99 = curve.points(|bucket| bucket.p99);
    let max_latency = nice_ceil(p99.iter().map(|&(_, y)| y).fold(0.0, f64::max) * 1.1);
    let datasets = vec![
        Dataset::default()
            .name("p50")
            .marker(Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::new().cyan())
            .data(&p50),
        Dataset::default()
            .name("p99")
            .marker(Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::new().yellow())
            .data(&p99),
    ];
    let (min, max) = (curve.min_rate, curve.max_rate);
    let x_labels = (0..=4).map(|i| format_rate(min + (max - min) * f64::from(i) / 4.0));
    let y_labels = (0..=4).map(|i| format_latency(max_latency * f64::from(i) / 4.0));
    let chart_widget = Chart::new(datasets)
        .block(Block::bordered().title(" latency vs. request rate ".bold()))
        .x_axis(
            Axis::default()
                .title("request rate [req/s]")
                .bounds([min, max])
                .labels(x_labels),
        )
        .y_axis(
            Axis::default()
                .title("latency")
                .bounds([0.0, max_latency])
                .labels(y_labels),
        )
        .legend_position(Some(LegendPosition::TopLeft))
        .hidden_legend_constraints((Constraint::Min(0), Constraint::Min(0)));
    frame.render_widget(chart_widget, chart);
}

/// The request rate over time.
enum Rate {
    /// Changes linearly in every stage.
    Envelope { start: f64, stages: Vec<Stage> },
    /// Rises by `slope` every second, without a fixed end.
    Ramping { start: f64, slope: f64 },
}

impl Rate {
    fn at(&self, offset: Duration) -> f64 {
        match self {
            Rate::Ramping { start, slope } => start + slope * offset.as_secs_f64(),
            Rate::Envelope { start, stages } => {
                let mut from = *start;
                let mut left = offset;
                for stage in stages {
                    let to = stage.target as f64;
                    if left < stage.duration {
                        let progress = left.as_secs_f64() / stage.duration.as_secs_f64();
                        return from + (to - from) * progress;
                    }
                    left -= stage.duration;
                    from = to;
                }
                from
            }
        }
    }
}

/// Latencies grouped by the request rate at the time the requests were sent.
pub(crate) struct Curve {
    rate: Rate,
    /// How long the load test takes; a guess for [`Rate::Ramping`].
    duration: Duration,
    /// Bounds of the x axis.
    min_rate: f64,
    max_rate: f64,
    /// Width of a bucket, in requests per second.
    width: f64,
    buckets: Vec<Bucket>,
    /// Bucket of the request that was sent or dropped last; more may follow.
    current: usize,
    /// Offset of the latest sample, i.e. how far the load test has progressed.
    elapsed: Duration,
    done: bool,
    responses: u64,
    errors: u64,
    dropped: u64,
}

#[derive(Default)]
struct Bucket {
    /// Response latencies.
    latencies: Trend,
    /// Requests sent but neither answered nor failed yet.
    in_flight: u64,
    /// Whether latencies changed since the percentiles were computed.
    dirty: bool,
    p50: f64,
    p99: f64,
}

impl Curve {
    /// Returns `None` if `load` does not vary the request rate. `last_run` is how long the same
    /// load took the last time.
    pub(crate) fn new(load: &Load, last_run: Option<Duration>) -> Option<Self> {
        let (rate, duration, min_rate, max_rate) = match load {
            Load::Ramping {
                start_rate,
                inc_per_s,
            } => {
                let rate = Rate::Ramping {
                    start: *start_rate as f64,
                    slope: *inc_per_s as f64,
                };
                // Whole seconds make for readable axis labels.
                let duration = last_run.map_or(AXIS_INCREMENT, |last_run| {
                    Duration::from_secs((last_run + AXIS_MARGIN).as_secs_f64().ceil() as u64)
                });
                let max_rate = rate.at(duration);
                (rate, duration, *start_rate as f64, max_rate)
            }
            Load::CustomEnvelope { start_rate, stages } => {
                let start = *start_rate as f64;
                let targets = stages.iter().map(|stage| stage.target as f64);
                let rate = Rate::Envelope {
                    start,
                    stages: stages.clone(),
                };
                (
                    rate,
                    stages.iter().map(|stage| stage.duration).sum(),
                    targets.clone().fold(start, f64::min),
                    targets.fold(start, f64::max),
                )
            }
            Load::ConstantVus { .. }
            | Load::ConstantArrivalRate { .. }
            | Load::SharedIterations { .. } => return None,
        };
        (max_rate > min_rate).then(|| Curve {
            rate,
            duration,
            min_rate,
            max_rate,
            width: (max_rate - min_rate) / BUCKETS as f64,
            buckets: Vec::new(),
            current: 0,
            elapsed: Duration::ZERO,
            done: false,
            responses: 0,
            errors: 0,
            dropped: 0,
        })
    }

    fn progress(&self) -> String {
        match self.rate {
            Rate::Ramping { .. } => format!("{} s", self.elapsed.as_secs()),
            Rate::Envelope { .. } => {
                let progress = self.elapsed.as_secs_f64() / self.duration.as_secs_f64();
                format!("{:.0}%", progress.min(1.0) * 100.0)
            }
        }
    }

    fn rate_at(&self, offset: Duration) -> f64 {
        self.rate.at(offset)
    }

    /// Extends the x axis of a ramp that takes longer than expected.
    fn grow(&mut self) {
        while self.elapsed > self.duration {
            self.duration += AXIS_INCREMENT;
        }
        self.max_rate = self.rate_at(self.duration);
        while (self.max_rate - self.min_rate) / self.width > 2.0 * BUCKETS as f64 {
            self.halve_buckets();
        }
    }

    /// Merges pairs of buckets, which bounds their number.
    fn halve_buckets(&mut self) {
        let mut buckets = std::mem::take(&mut self.buckets).into_iter();
        while let Some(mut bucket) = buckets.next() {
            if let Some(other) = buckets.next() {
                bucket.latencies.merge(&other.latencies);
                bucket.in_flight += other.in_flight;
            }
            bucket.dirty = true;
            self.buckets.push(bucket);
        }
        self.width *= 2.0;
        self.current /= 2;
    }

    /// The bucket of requests sent `offset` into the test.
    fn bucket_at(&mut self, offset: Duration) -> usize {
        let index = ((self.rate_at(offset) - self.min_rate) / self.width) as usize;
        let index = match self.rate {
            Rate::Ramping { .. } => index,
            // The maximum rate belongs to the last bucket.
            Rate::Envelope { .. } => index.min(BUCKETS - 1),
        };
        if index >= self.buckets.len() {
            self.buckets.resize_with(index + 1, Bucket::default);
        }
        index
    }

    fn add(&mut self, sample: Sample) {
        self.elapsed = self.elapsed.max(sample.offset);
        if matches!(self.rate, Rate::Ramping { .. }) && self.elapsed > self.duration {
            self.grow();
        }
        let index = self.bucket_at(sample.offset);
        let bucket = &mut self.buckets[index];
        match sample.outcome {
            SampleOutcome::Sent => {
                bucket.in_flight += 1;
                self.current = index;
            }
            SampleOutcome::Response { duration, .. } => {
                self.responses += 1;
                bucket.in_flight -= 1;
                bucket.latencies.record(duration);
                bucket.dirty = true;
            }
            SampleOutcome::Error(_) => {
                self.errors += 1;
                bucket.in_flight -= 1;
            }
            SampleOutcome::Dropped => {
                self.dropped += 1;
                self.current = index;
            }
        }
    }

    /// No more requests are sent, so the current bucket is complete too.
    fn finish(&mut self) {
        self.done = true;
    }

    /// Recomputes the percentiles of the buckets that got new samples.
    fn update(&mut self) {
        for bucket in self.buckets.iter_mut().filter(|bucket| bucket.dirty) {
            bucket.p50 = bucket.latencies.med();
            bucket.p99 = bucket.latencies.percentile(99.0);
            bucket.dirty = false;
        }
    }

    /// One (request rate, latency) point per complete bucket with responses: every request of
    /// it was answered or failed, and no more are being sent into it.
    fn points(&self, latency: impl Fn(&Bucket) -> f64) -> Vec<(f64, f64)> {
        self.buckets
            .iter()
            .enumerate()
            .filter(|&(i, bucket)| {
                (self.done || i != self.current)
                    && bucket.in_flight == 0
                    && bucket.latencies.count() > 0
            })
            .map(|(i, bucket)| {
                let rate = self.min_rate + (i as f64 + 0.5) * self.width;
                (rate, latency(bucket))
            })
            .collect()
    }
}

/// Rounds up to 1, 2 or 5 times a power of ten, for readable axis labels.
fn nice_ceil(value: f64) -> f64 {
    if value <= 0.0 {
        return 1.0;
    }
    let magnitude = 10f64.powf(value.log10().floor());
    [1.0, 2.0, 5.0, 10.0]
        .into_iter()
        .map(|step| step * magnitude)
        .find(|&nice| nice >= value)
        .unwrap_or(10.0 * magnitude)
}

fn format_rate(rate: f64) -> String {
    if rate >= 1000.0 {
        format!("{}k", (rate / 10.0).round() / 100.0)
    } else {
        format!("{rate:.0}")
    }
}

fn format_latency(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{} s", ms / 1000.0)
    } else {
        format!("{ms} ms")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAMPING: Load = Load::Ramping {
        start_rate: 50,
        inc_per_s: 100,
    };

    fn send(curve: &mut Curve, seconds: f64, latency: Duration) {
        let offset = Duration::from_secs_f64(seconds);
        for outcome in [
            SampleOutcome::Sent,
            SampleOutcome::Response {
                status: 200,
                duration: latency,
            },
        ] {
            curve.add(Sample { offset, outcome });
        }
    }

    #[test]
    fn only_varying_rates_have_a_curve() {
        let duration = Duration::from_secs(1);
        let envelope = |target| Load::CustomEnvelope {
            start_rate: 10,
            stages: vec![Stage { duration, target }],
        };
        assert!(Curve::new(&RAMPING, None).is_some());
        assert!(Curve::new(&envelope(0), None).is_some());
        assert!(Curve::new(&envelope(10), None).is_none());
        assert!(Curve::new(&Load::ConstantVus { duration }, None).is_none());
    }

    #[test]
    fn axis_is_guessed_from_the_last_run_and_grows() {
        let first = Curve::new(&RAMPING, None).unwrap();
        assert_eq!((first.min_rate, first.max_rate), (50.0, 3_050.0));

        let last_run = Some(Duration::from_millis(14_200));
        let mut curve = Curve::new(&RAMPING, last_run).unwrap();
        assert_eq!(curve.max_rate, 2_550.0);
        send(&mut curve, 25.0, Duration::from_millis(1));
        assert_eq!(curve.max_rate, 2_550.0);
        send(&mut curve, 25.1, Duration::from_millis(1));
        assert_eq!(curve.max_rate, 5_550.0);
    }

    #[test]
    fn growing_keeps_every_sample() {
        let mut curve = Curve::new(&RAMPING, None).unwrap();
        // This request stays in flight while its bucket is merged.
        let slow = Duration::from_millis(100);
        curve.add(Sample {
            offset: slow,
            outcome: SampleOutcome::Sent,
        });
        for second in 1..=600u32 {
            send(
                &mut curve,
                f64::from(second),
                Duration::from_millis(second.into()),
            );
        }
        curve.add(Sample {
            offset: slow,
            outcome: SampleOutcome::Response {
                status: 200,
                duration: Duration::from_millis(1),
            },
        });
        curve.finish();
        curve.update();
        assert!(curve.buckets.len() <= 2 * BUCKETS);
        assert!(curve.buckets.iter().all(|bucket| bucket.in_flight == 0));
        let count: u64 = curve.buckets.iter().map(|b| b.latencies.count()).sum();
        assert_eq!(count, 601);
        for (rate, latency) in curve.points(|bucket| bucket.p99) {
            // The latency is the second at which the request was sent.
            assert!(
                (rate - (50.0 + 100.0 * latency)).abs() <= curve.width,
                "{rate} {latency}"
            );
        }
    }

    #[test]
    fn envelope_may_fall_again() {
        let stage = |target| Stage {
            duration: Duration::from_secs(1),
            target,
        };
        let load = Load::CustomEnvelope {
            start_rate: 0,
            stages: vec![stage(100), stage(0)],
        };
        let mut curve = Curve::new(&load, None).unwrap();
        assert_eq!(curve.rate_at(Duration::from_millis(500)), 50.0);
        assert_eq!(curve.rate_at(Duration::from_millis(1750)), 25.0);
        assert_eq!(curve.rate_at(Duration::from_secs(3)), 0.0);
        send(&mut curve, 0.255, Duration::from_millis(1));
        // More requests may follow at the current rate.
        assert!(curve.points(|bucket| bucket.p50).is_empty());
        send(&mut curve, 1.0, Duration::from_millis(1));
        send(&mut curve, 1.745, Duration::from_millis(3));
        curve.finish();
        curve.update();
        // Percentiles are only accurate to three digits.
        let rounded = |latency: fn(&Bucket) -> f64| -> Vec<_> {
            let points = curve.points(latency).into_iter();
            points.map(|(rate, ms)| (rate, ms.round())).collect()
        };
        assert_eq!(rounded(|bucket| bucket.p50), [(25.5, 1.0), (99.5, 1.0)]);
        assert_eq!(rounded(|bucket| bucket.p99), [(25.5, 3.0), (99.5, 1.0)]);
    }
}
