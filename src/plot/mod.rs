//! Plots the results of a load test, live in the terminal.

mod hdr_hist;
mod lat_tput;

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
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Style, Stylize};
use ratatui::symbols::Marker;
use ratatui::text::Line;
use ratatui::widgets::{Axis, Block, Chart, Dataset, GraphType, LegendPosition};
use ratatui::{DefaultTerminal, Frame, Terminal, TerminalOptions, Viewport};

use crate::{Load, Sample, SampleOutcome, Visualization};
use hdr_hist::Distribution;
use lat_tput::Curve;

/// Height of an inline plot, in lines.
const INLINE_HEIGHT: u16 = 20;

/// Where the plot is drawn.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Screen {
    /// Below the previous output. The plot closes when the load test ends, but stays visible.
    Inline = 1,
    /// On the whole terminal, until the user quits.
    Full = 2,
}

/// What is drawn: one of the [`Visualization`]s.
trait Visual: Send {
    fn add(&mut self, sample: &Sample);

    /// Called after the last sample.
    fn finish(&mut self) {}

    /// Called before rendering, if there may be new samples.
    fn update(&mut self);

    /// Shown in the status line.
    fn status(&self) -> Option<String> {
        None
    }

    fn render(&self, frame: &mut Frame, area: Rect);
}

/// A visualization of one load test, below a status line.
pub(crate) struct View {
    title: String,
    load: Load,
    visual: Box<dyn Visual>,
    /// Offset of the latest sample, i.e. how far the load test has progressed.
    elapsed: Duration,
    done: bool,
    responses: u64,
    errors: u64,
    dropped: u64,
}

impl View {
    /// Returns `None` if `load` cannot be visualized this way: there is no latency throughput
    /// curve if the request rate does not vary. `last_run` is how long the same load took the
    /// last time.
    pub(crate) fn new(
        title: String,
        visualization: Visualization,
        load: &Load,
        last_run: Option<Duration>,
    ) -> Option<Self> {
        let visual: Box<dyn Visual> = match visualization {
            Visualization::LatencyThroughput => Box::new(Curve::new(load, last_run)?),
            Visualization::HdrHistogram => Box::new(Distribution::default()),
        };
        Some(View {
            title,
            load: load.clone(),
            visual,
            elapsed: Duration::ZERO,
            done: false,
            responses: 0,
            errors: 0,
            dropped: 0,
        })
    }

    fn add(&mut self, sample: &Sample) {
        self.elapsed = self.elapsed.max(sample.offset);
        match sample.outcome {
            SampleOutcome::Sent => {}
            SampleOutcome::Response { .. } => self.responses += 1,
            SampleOutcome::Error(_) => self.errors += 1,
            SampleOutcome::Dropped => self.dropped += 1,
        }
        self.visual.add(sample);
    }

    fn finish(&mut self) {
        self.done = true;
        self.visual.finish();
    }

    fn progress(&self) -> String {
        let (done, total) = match &self.load {
            Load::Ramping { .. } => return format!("{} s", self.elapsed.as_secs()),
            Load::SharedIterations { iterations } => {
                ((self.responses + self.errors) as f64, *iterations as f64)
            }
            Load::ConstantVus { duration } | Load::ConstantArrivalRate { duration, .. } => {
                (self.elapsed.as_secs_f64(), duration.as_secs_f64())
            }
            Load::CustomEnvelope { stages, .. } => {
                let total: Duration = stages.iter().map(|stage| stage.duration).sum();
                (self.elapsed.as_secs_f64(), total.as_secs_f64())
            }
        };
        format!("{:.0}%", (done / total).min(1.0) * 100.0)
    }

    fn render(&self, screen: Screen, frame: &mut Frame) {
        let [status, visual] =
            Layout::vertical([Constraint::Length(1), Constraint::Fill(1)]).areas(frame.area());

        let state = match (self.done, screen) {
            (true, Screen::Inline) => "done".green(),
            (true, Screen::Full) => "done, press q to quit".green(),
            (false, Screen::Inline) => format!("{}, q to hide", self.progress()).into(),
            (false, Screen::Full) => format!("{}, q to quit", self.progress()).into(),
        };
        let mut line = vec![format!(" {}", self.title).bold()];
        line.extend(self.visual.status().map(|s| format!("  {s}").into()));
        line.extend([
            format!("  responses {}", self.responses).into(),
            format!("  errors {}", self.errors).red(),
            format!("  dropped {}", self.dropped).magenta(),
            "  ".into(),
            state,
        ]);
        frame.render_widget(Line::from(line), status);
        self.visual.render(frame, visual);
    }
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

    /// Draws `view` as soon as the first sample is sent to the returned channel.
    pub(crate) fn start(mut view: View, screen: Screen) -> (Self, mpsc::Sender<Sample>) {
        let (sender, samples) = mpsc::channel();
        let (finished, is_finished) = mpsc::channel();
        let thread = thread::spawn(move || {
            // Until here the terminal is untouched: failing to connect is reported as usual.
            let Ok(sample) = samples.recv() else {
                return Ok(());
            };
            view.add(&sample);
            let result = open(screen).and_then(|mut terminal| {
                draw(&mut view, screen, &mut terminal, &samples, &is_finished)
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
    view: &mut View,
    screen: Screen,
    terminal: &mut DefaultTerminal,
    samples: &mpsc::Receiver<Sample>,
    is_finished: &mpsc::Receiver<()>,
) -> io::Result<()> {
    loop {
        while !view.done {
            match samples.try_recv() {
                Ok(sample) => view.add(&sample),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    if is_finished.recv().is_err() {
                        // The load test panicked.
                        return Ok(());
                    }
                    view.finish();
                }
            }
        }
        view.visual.update();
        let area = terminal
            .draw(|frame| view.render(screen, frame))?
            .buffer
            .area;
        if screen == Screen::Inline {
            terminal.set_cursor_position((0, area.bottom().saturating_sub(1)))?;
            if view.done {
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
            if !view.done && (interrupt || (quit && screen == Screen::Full)) {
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

/// An axis with evenly spaced labels.
struct AxisOptions {
    title: &'static str,
    bounds: [f64; 2],
    labels: Vec<String>,
}

/// A line in a chart.
struct Series<'a> {
    /// For the legend, which is not shown if there are no names.
    name: Option<&'static str>,
    color: Color,
    /// (x, latency) points.
    points: &'a [(f64, f64)],
}

fn render_latencies(
    title: &str,
    series: &[Series],
    x_axis: AxisOptions,
    frame: &mut Frame,
    area: Rect,
) {
    let latencies = series.iter().flat_map(|series| series.points);
    let max_latency = nice_ceil(latencies.map(|&(_, y)| y).fold(0.0, f64::max) * 1.1);
    let datasets = series
        .iter()
        .map(|series| {
            let dataset = Dataset::default()
                .marker(Marker::Braille)
                .graph_type(GraphType::Line)
                .style(Style::new().fg(series.color))
                .data(series.points);
            match series.name {
                Some(name) => dataset.name(name),
                None => dataset,
            }
        })
        .collect();
    let y_labels = (0..=4).map(|i| format_latency(max_latency * f64::from(i) / 4.0));
    let chart = Chart::new(datasets)
        .block(Block::bordered().title(format!(" {title} ").bold()))
        .x_axis(
            Axis::default()
                .title(x_axis.title)
                .bounds(x_axis.bounds)
                .labels(x_axis.labels),
        )
        .y_axis(
            Axis::default()
                .title("latency")
                .bounds([0.0, max_latency])
                .labels(y_labels),
        )
        .legend_position(Some(LegendPosition::TopLeft))
        .hidden_legend_constraints((Constraint::Min(0), Constraint::Min(0)));
    frame.render_widget(chart, area);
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

fn format_latency(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{} s", ms / 1000.0)
    } else {
        format!("{ms} ms")
    }
}
