//! OMB chart: Ozzy beside Iggy over the Iggy OMB suite,
//! with maximum rate and publish latency at maximum and fixed rates.
mod suite;

use super::style::{AXIS, GRID, MUTED, SERIES, TEXT, WIDTH, nice_step};
use ozzy_bench::automation::Result;
use plotters::style::RGBColor;
use std::{
    fmt::Write,
    path::{Path, PathBuf},
};
use suite::{Measure, Suite, Workload};

const IGGY: RGBColor = SERIES[0].color;
const OZZY: RGBColor = SERIES[2].color;
const LEFT: f64 = 20.0;
const TOP: f64 = 80.0;
const LABELS: f64 = 108.0;
const MAX_BAND: f64 = 30.0;
const FIXED_BAND: f64 = 22.0;
const AXIS_HEIGHT: f64 = 22.0;
const ROW_GAP: f64 = 76.0;
const FOOTER: f64 = 120.0;
/// Room right of the fixed-rate plot for its P99 columns.
const P99_COLUMNS: f64 = 140.0;
/// Room right of the longest bar for its records/s label.
const RATE_LABEL: f64 = 60.0;
/// Between the two panels at maximum rate.
const PANEL_GAP: f64 = 36.0;
/// Bar height, and how far a bar's payload part mixes toward white.
const BAR: f64 = 11.0;
const TINT: f64 = 0.25;

/// Draw `output/cluster/omb.svg`, or `output/single/omb.svg` for
/// single-broker runs, from the runner result directories.
pub(crate) fn render(dirs: &[PathBuf], output: &Path) -> Result<()> {
    let suite = suite::read(dirs)?;
    let (max, fixed): (Vec<_>, Vec<_>) = suite.workloads.iter().partition(|w| w.max);
    if max.is_empty() || fixed.is_empty() {
        return Err("the OMB chart needs maximum-rate and fixed-rate workloads".into());
    }
    let mut svg = String::new();
    let top_height = max.len() as f64 * MAX_BAND;
    let fixed_top = TOP + top_height + AXIS_HEIGHT + ROW_GAP;
    let footer_top = fixed_top + fixed.len() as f64 * FIXED_BAND + AXIS_HEIGHT + 24.0;
    let height = footer_top + FOOTER;
    header(&mut svg, &suite, height)?;
    // Both top panels share the rows; the latency panel repeats no names.
    let width = (f64::from(WIDTH) - 2.0 * LEFT - LABELS - PANEL_GAP) / 2.0;
    let rate = Panel::new(LEFT + LABELS, width, TOP, MAX_BAND, &max).linear(&max)?;
    rate.title(&mut svg, "Maximum rate (MB/s, higher is better)")?;
    rate.frame(&mut svg, &max)?;
    rate.bars(&mut svg, &max)?;
    rate.bar_key(&mut svg)?;
    let x = f64::from(WIDTH) - LEFT - width;
    let latency = Panel::new(x, width, TOP, MAX_BAND, &max)
        .log(&max)
        .unnamed();
    latency.title(&mut svg, "Publish latency at maximum rate (ms)")?;
    latency.frame(&mut svg, &max)?;
    latency.whiskers(&mut svg, &max)?;
    let width = f64::from(WIDTH) - 2.0 * LEFT - LABELS - P99_COLUMNS;
    let fixed_panel = Panel::new(LEFT + LABELS, width, fixed_top, FIXED_BAND, &fixed).log(&fixed);
    fixed_panel.title(
        &mut svg,
        "Publish latency at fixed rate (ms, lower is better)",
    )?;
    fixed_panel.frame(&mut svg, &fixed)?;
    fixed_panel.whiskers(&mut svg, &fixed)?;
    fixed_panel.p99_columns(&mut svg, &fixed)?;
    footer(&mut svg, &suite, footer_top)?;
    svg.push_str("</svg>\n");
    let kind = if suite.facts.brokers == 1 {
        "single"
    } else {
        "cluster"
    };
    let path = output.join(kind).join("omb.svg");
    std::fs::create_dir_all(path.parent().ok_or("chart path has no directory")?)?;
    std::fs::write(&path, svg)?;
    println!("{}", path.display());
    Ok(())
}

fn hex(color: RGBColor) -> String {
    format!("#{:02X}{:02X}{:02X}", color.0, color.1, color.2)
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Text anchor, font size and color.
struct Font(&'static str, u32, RGBColor);

/// `<text>` at `(x, y)`.
fn text(
    svg: &mut String,
    (x, y): (f64, f64),
    Font(anchor, size, color): Font,
    body: &str,
) -> Result<()> {
    writeln!(
        svg,
        "<text x=\"{x:.1}\" y=\"{y:.1}\" text-anchor=\"{anchor}\" font-size=\"{size}\" fill=\"{}\">{}</text>",
        hex(color),
        escape(body)
    )?;
    Ok(())
}

fn header(svg: &mut String, suite: &Suite, height: f64) -> Result<()> {
    writeln!(
        svg,
        "<svg viewBox=\"0 0 {WIDTH} {height:.0}\" xmlns=\"http://www.w3.org/2000/svg\" font-family=\"system-ui, -apple-system, sans-serif\">\n<rect x=\"0\" y=\"0\" width=\"{WIDTH}\" height=\"{height:.0}\" fill=\"#000000\"/>"
    )?;
    let center = f64::from(WIDTH) / 2.0;
    let brokers = if suite.facts.brokers == 1 {
        "Single broker"
    } else {
        "Three brokers"
    };
    writeln!(
        svg,
        "<text x=\"{center}\" y=\"17\" text-anchor=\"middle\" font-size=\"14\" font-weight=\"bold\" fill=\"#F9FAFB\">{brokers} on AWS: OpenMessaging Benchmark, Iggy suite</text>"
    )?;
    text(
        svg,
        (center, 31.0),
        Font("middle", 10, MUTED),
        suite.facts.hosts.get(),
    )
}

/// Footer: the series legend, then the run conditions.
fn footer(svg: &mut String, suite: &Suite, top: f64) -> Result<()> {
    let facts = &suite.facts;
    let (iggy, ozzy) = if facts.brokers == 1 {
        ("single node", "single broker, durable")
    } else {
        ("three-node VSR cluster", "three brokers, disk quorum")
    };
    let series = [
        (
            IGGY,
            format!(
                "Iggy {}: {iggy}, {}",
                facts.iggy_version.get(),
                facts.iggy_driver.get()
            ),
        ),
        (
            OZZY,
            format!(
                "Ozzy {}: {ozzy}, {}",
                facts.ozzy_version.get(),
                facts.ozzy_driver.get()
            ),
        ),
    ];
    let mut y = top;
    for (color, label) in series {
        writeln!(
            svg,
            "<line x1=\"{:.1}\" y1=\"{:.1}\" x2=\"{:.1}\" y2=\"{:.1}\" stroke=\"{}\" stroke-width=\"2\"/>",
            LEFT + 58.0,
            y - 4.0,
            LEFT + 74.0,
            y - 4.0,
            hex(color)
        )?;
        writeln!(
            svg,
            "<circle cx=\"{:.1}\" cy=\"{:.1}\" r=\"3.5\" fill=\"{}\" stroke=\"#000000\" stroke-width=\"1.5\"/>",
            LEFT + 66.0,
            y - 4.0,
            hex(color)
        )?;
        text(svg, (LEFT + 82.0, y), Font("start", 11, TEXT), &label)?;
        y += 18.0;
    }
    for note in notes(suite) {
        text(svg, (LEFT + 58.0, y + 2.0), Font("start", 10, MUTED), &note)?;
        y += 15.0;
    }
    Ok(())
}

/// Footer lines under the legend: the run conditions.
fn notes(suite: &Suite) -> Vec<String> {
    let facts = &suite.facts;
    vec![
        format!(
            "Payloads: {} (GH Archive JSON events); {} min warmup, {} min measurement",
            facts.corpus.get(),
            facts.warmup,
            facts.measurement
        ),
        "Maximum rate: mean of the steady 10 s periods; wire bytes from the NIC counters of the producer host"
            .to_owned(),
        "Publish latency: OMB send to acknowledgment; dot P99, whisker P50 to P99.9".to_owned(),
        "Workloads: pp-12 = 12 topics x 1 partition; part, bp, rp, drain-N = 1 topic x N partitions; last number = offered MB/s, or k records/s"
            .to_owned(),
    ]
}

#[derive(Clone, Copy)]
enum Scale {
    /// Zero to an upper bound, ticked every `step`.
    Linear { top: f64, step: f64 },
    /// Decades from `10^low` to `10^high`.
    Log(i32, i32),
}

/// A plot area with one row per workload.
struct Panel {
    x: f64,
    width: f64,
    y: f64,
    band: f64,
    rows: usize,
    scale: Scale,
    /// Workload names left of the plot.
    named: bool,
}

impl Panel {
    fn new(x: f64, width: f64, y: f64, band: f64, rows: &[&Workload]) -> Self {
        Self {
            x,
            width,
            y,
            band,
            rows: rows.len(),
            scale: Scale::Linear {
                top: 1.0,
                step: 1.0,
            },
            named: true,
        }
    }

    /// Without workload names, beside a panel of the same rows.
    fn unnamed(mut self) -> Self {
        self.named = false;
        self
    }

    /// Megabytes per second, up to the largest payload or wire rate, with
    /// room for its records/s label.
    fn linear(mut self, rows: &[&Workload]) -> Result<Self> {
        let top = rows
            .iter()
            .flat_map(|w| [w.iggy, w.ozzy].map(|m| mb_s(w, m).max(m.wire.unwrap_or(0.0))))
            .fold(0.0, f64::max);
        if !top.is_finite() || top <= 0.0 {
            return Err("no positive OMB rate".into());
        }
        let top = top * self.width / (self.width - RATE_LABEL);
        let step = nice_step(top, 6);
        self.scale = Scale::Linear {
            top: (top / step).ceil() * step,
            step,
        };
        Ok(self)
    }

    /// Whole decades around every P50 and P99.9.
    fn log(mut self, rows: &[&Workload]) -> Self {
        let values = rows
            .iter()
            .flat_map(|w| [w.iggy.p50, w.ozzy.p50, w.iggy.p999, w.ozzy.p999]);
        let low = values.clone().fold(f64::INFINITY, f64::min).max(0.01);
        let high = values.fold(1.0, f64::max);
        self.scale = Scale::Log(low.log10().floor() as i32, high.log10().ceil() as i32);
        self
    }

    fn height(&self) -> f64 {
        self.rows as f64 * self.band
    }

    fn at(&self, value: f64) -> f64 {
        let fraction = match self.scale {
            Scale::Linear { top, .. } => value / top,
            Scale::Log(low, high) => {
                (value.max(10f64.powi(low)).log10() - f64::from(low)) / f64::from(high - low)
            }
        };
        self.x + fraction.clamp(0.0, 1.0) * self.width
    }

    fn center(&self, row: usize) -> f64 {
        self.y + (row as f64 + 0.5) * self.band
    }

    /// Starts at the value axis' left end, above the first row.
    fn title(&self, svg: &mut String, title: &str) -> Result<()> {
        writeln!(
            svg,
            "<text x=\"{:.1}\" y=\"{:.1}\" text-anchor=\"start\" font-size=\"13\" font-weight=\"bold\" fill=\"#F9FAFB\">{}</text>",
            self.x,
            self.y - 12.0,
            escape(title)
        )?;
        Ok(())
    }

    /// Grid lines, the value axis, and workload names if `named`.
    fn frame(&self, svg: &mut String, rows: &[&Workload]) -> Result<()> {
        let bottom = self.y + self.height();
        for (value, label) in self.ticks() {
            let x = self.at(value);
            let opacity = if label.is_empty() { 0.45 } else { 1.0 };
            writeln!(
                svg,
                "<line x1=\"{x:.1}\" y1=\"{:.1}\" x2=\"{x:.1}\" y2=\"{bottom:.1}\" stroke=\"{}\" stroke-opacity=\"{opacity}\"/>",
                self.y,
                hex(GRID)
            )?;
            text(svg, (x, bottom + 14.0), Font("middle", 10, TEXT), &label)?;
        }
        writeln!(
            svg,
            "<line x1=\"{:.1}\" y1=\"{bottom:.1}\" x2=\"{:.1}\" y2=\"{bottom:.1}\" stroke=\"{}\"/>",
            self.x,
            self.x + self.width,
            hex(AXIS)
        )?;
        for (row, workload) in rows.iter().enumerate().filter(|_| self.named) {
            text(
                svg,
                (self.x - 8.0, self.center(row) + 3.5),
                Font("end", 10, TEXT),
                &workload.name,
            )?;
        }
        Ok(())
    }

    /// Tick values and labels; unlabeled ticks are minor grid lines.
    fn ticks(&self) -> Vec<(f64, String)> {
        match self.scale {
            Scale::Linear { top, step } => (0..=(top / step).round() as u32)
                .map(|i| f64::from(i) * step)
                .map(|v| (v, format!("{v:.0}")))
                .collect(),
            Scale::Log(low, high) => {
                let dense = high - low <= 2;
                let mut ticks = vec![];
                for decade in low..=high {
                    for (minor, mantissa) in [1.0, 2.0, 5.0].into_iter().enumerate() {
                        if decade == high && minor > 0 {
                            break;
                        }
                        let value = mantissa * 10f64.powi(decade);
                        let label = if minor == 0 || dense {
                            ms_label(value)
                        } else {
                            String::new()
                        };
                        ticks.push((value, label));
                    }
                }
                ticks
            }
        }
    }

    /// Top edge, measure and color of a row's two bars, Iggy above Ozzy.
    fn bar_tops(&self, row: usize, workload: &Workload) -> [(f64, Measure, RGBColor); 2] {
        let center = self.center(row);
        [
            (center - BAR - 1.0, workload.iggy, IGGY),
            (center + 1.0, workload.ozzy, OZZY),
        ]
    }

    /// Two bars per row: payload in a light tint, wire bytes on top, then
    /// records/s. Where the wire bar is longer, a surface gap marks the
    /// payload end inside it.
    fn bars(&self, svg: &mut String, rows: &[&Workload]) -> Result<()> {
        for (row, workload) in rows.iter().enumerate() {
            for (top, measure, color) in self.bar_tops(row, workload) {
                let payload = self.at(mb_s(workload, measure));
                bar(svg, (self.x, payload), top, tint(color))?;
                let wire = self.at(wire(measure)?);
                bar(svg, (self.x, wire), top, color)?;
                if wire > payload + 3.0 {
                    writeln!(
                        svg,
                        "<line x1=\"{payload:.1}\" y1=\"{top:.1}\" x2=\"{payload:.1}\" y2=\"{:.1}\" stroke=\"#000000\" stroke-width=\"2\"/>",
                        top + BAR
                    )?;
                }
                let label = format!("{} rec/s", count(measure.rate));
                let end = payload.max(wire) + 4.0;
                text(svg, (end, top + 9.0), Font("start", 9, TEXT), &label)?;
            }
        }
        Ok(())
    }

    /// Under the axis: what the dark and light parts of a bar measure.
    fn bar_key(&self, svg: &mut String) -> Result<()> {
        let y = self.y + self.height() + 34.0;
        let mut x = self.x;
        for (color, label) in [
            (MUTED, "wire: bytes the producer host sent"),
            (tint(MUTED), "payload: records/s x message size"),
        ] {
            bar(svg, (x, x + 14.0), y - 9.0, color)?;
            text(svg, (x + 19.0, y), Font("start", 10, MUTED), label)?;
            x += 230.0;
        }
        Ok(())
    }

    /// Per row, Iggy above Ozzy: a P50 to P99.9 whisker and a P99 dot.
    fn whiskers(&self, svg: &mut String, rows: &[&Workload]) -> Result<()> {
        let offset = (self.band / 5.0).min(5.0);
        for (row, workload) in rows.iter().enumerate() {
            let center = self.center(row);
            for (y, measure, color) in [
                (center - offset, workload.iggy, IGGY),
                (center + offset, workload.ozzy, OZZY),
            ] {
                let (from, to, dot) = (
                    self.at(measure.p50),
                    self.at(measure.p999),
                    self.at(measure.p99),
                );
                let color = hex(color);
                writeln!(
                    svg,
                    "<path d=\"M{from:.1} {:.1}V{:.1}M{from:.1} {y:.1}H{to:.1}M{to:.1} {:.1}V{:.1}\" stroke=\"{color}\" stroke-width=\"1.5\" fill=\"none\"/>\n<circle cx=\"{dot:.1}\" cy=\"{y:.1}\" r=\"3.5\" fill=\"{color}\" stroke=\"#000000\" stroke-width=\"1.5\"/>",
                    y - 3.0,
                    y + 3.0,
                    y - 3.0,
                    y + 3.0
                )?;
            }
        }
        Ok(())
    }

    /// P99 values right of the plot, one column per system.
    fn p99_columns(&self, svg: &mut String, rows: &[&Workload]) -> Result<()> {
        let right = self.x + self.width;
        for (column, name, pick) in [
            (
                right + 66.0,
                "Iggy P99",
                (|w: &Workload| w.iggy) as fn(&Workload) -> Measure,
            ),
            (right + 126.0, "Ozzy P99", |w: &Workload| w.ozzy),
        ] {
            text(svg, (column, self.y - 4.0), Font("end", 9, MUTED), name)?;
            for (row, workload) in rows.iter().enumerate() {
                let value = significant(pick(workload).p99);
                text(
                    svg,
                    (column, self.center(row) + 3.5),
                    Font("end", 10, TEXT),
                    &value,
                )?;
            }
        }
        Ok(())
    }
}

/// `color` mixed `TINT` of the way toward white.
fn tint(RGBColor(r, g, b): RGBColor) -> RGBColor {
    let mix =
        |channel: u8| (f64::from(channel) + (255.0 - f64::from(channel)) * TINT).round() as u8;
    RGBColor(mix(r), mix(g), mix(b))
}

/// A bar from `x` to `end` with a rounded data end.
fn bar(svg: &mut String, (x, end): (f64, f64), top: f64, color: RGBColor) -> Result<()> {
    let (end, r) = (end.max(x + 4.0), 3.0);
    writeln!(
        svg,
        "<path d=\"M{x:.1} {top:.1}H{:.1}Q{end:.1} {top:.1} {end:.1} {:.1}V{:.1}Q{end:.1} {:.1} {:.1} {:.1}H{x:.1}Z\" fill=\"{}\"/>",
        end - r,
        top + r,
        top + BAR - r,
        top + BAR,
        end - r,
        top + BAR,
        hex(color)
    )?;
    Ok(())
}

/// Payload megabytes per second (10^6 bytes).
fn mb_s(workload: &Workload, measure: Measure) -> f64 {
    measure.rate * workload.message_bytes / 1e6
}

/// Wire megabytes per second of a maximum-rate measure.
fn wire(measure: Measure) -> Result<f64> {
    measure
        .wire
        .ok_or_else(|| "a maximum-rate cell lacks wire bytes".into())
}

fn ms_label(value: f64) -> String {
    if value >= 1000.0 {
        format!("{:.0} s", value / 1000.0)
    } else if value >= 1.0 {
        format!("{value:.0}")
    } else {
        format!("{value}")
    }
}

/// A count to three significant digits, with a K or M suffix.
fn count(value: f64) -> String {
    if value >= 1e6 {
        format!("{}M", significant(value / 1e6))
    } else if value >= 1e3 {
        format!("{}K", significant(value / 1e3))
    } else {
        significant(value)
    }
}

/// Three significant digits.
fn significant(value: f64) -> String {
    if value >= 100.0 {
        format!("{value:.0}")
    } else if value >= 10.0 {
        format!("{value:.1}")
    } else {
        format!("{value:.2}")
    }
}

#[cfg(test)]
mod tests;
