use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt,
    fs::{self, File},
    io::{self, BufReader, ErrorKind, Read, Write},
    marker::PhantomData,
    path::{Path, PathBuf},
};

use anyhow::{Context, anyhow, ensure};
use clap::ValueEnum;
use plotters::{
    coord::{CoordTranslate, Shift},
    element::DashedPathElement,
    prelude::*,
};
use serde::{
    Deserialize, Deserializer,
    de::{
        DeserializeOwned, DeserializeSeed, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor,
        value::MapAccessDeserializer,
    },
};

use crate::{
    Result,
    backend::Backend,
    process::Control,
    workload::{MAX_LOAD_OBSERVATIONS, MAX_LOAD_RUNS},
};

const SIZE: (u32, u32) = (1600, 704);
const CONTEXT_HEIGHT: u32 = 34;
// A full workload can record over 1.9 million observations. Even at 500
// bytes per sample, its report is much larger than 128 MiB.
const INPUT_LIMIT: u64 = 4 * 1024 * 1024 * 1024;
const INPUT_LIMIT_ERROR: &str = "load report exceeds 4 GiB";

#[derive(clap::Args)]
pub(super) struct Args {
    /// JSON report from `workloads --suite load`.
    report: PathBuf,
    /// Recorded scenario to plot (inferred if the selection is unique).
    #[arg(long)]
    scenario: Option<String>,
    /// Recorded repetition to plot (inferred if the selection is unique).
    #[arg(long)]
    repetition: Option<u32>,
    /// Destination chart (.svg or .png); required unless listing groups.
    #[arg(long, required_unless_present = "list")]
    output: Option<PathBuf>,
    /// List recorded scenario/repetition pairs and their backends without writing a chart.
    #[arg(long, conflicts_with = "output")]
    list: bool,
}

struct Report {
    suite: String,
    status: Option<String>,
    profile: String,
    source_sha256: String,
    planned_runs: Option<usize>,
    current_run: Option<IgnoredAny>,
    run_count: usize,
}

#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "snake_case")]
enum ReportField {
    Suite,
    Status,
    Profile,
    SourceSha256,
    PlannedRuns,
    CurrentRun,
    Runs,
    #[serde(other)]
    Other,
}

struct ReadReport<S>(S);

impl<'de, S: DeserializeSeed<'de, Value = usize>> DeserializeSeed<'de> for ReadReport<S> {
    type Value = Report;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Report, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de, S: DeserializeSeed<'de, Value = usize>> Visitor<'de> for ReadReport<S> {
    type Value = Report;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a load report object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Report, A::Error> {
        fn field<'de, A: MapAccess<'de>, T: Deserialize<'de>>(
            map: &mut A,
            slot: &mut Option<T>,
            name: &'static str,
        ) -> Result<(), A::Error> {
            if slot.is_some() {
                return Err(A::Error::duplicate_field(name));
            }
            *slot = Some(map.next_value()?);
            Ok(())
        }

        let mut suite = None;
        let mut status = None;
        let mut profile = None;
        let mut source_sha256 = None;
        let mut planned_runs = None;
        let mut current_run = None;
        let mut run_count = None;
        let mut read_runs = Some(self.0);
        while let Some(key) = map.next_key()? {
            match key {
                ReportField::Suite => field(&mut map, &mut suite, "suite")?,
                ReportField::Status => field(&mut map, &mut status, "status")?,
                ReportField::Profile => field(&mut map, &mut profile, "profile")?,
                ReportField::SourceSha256 => field(&mut map, &mut source_sha256, "source_sha256")?,
                ReportField::PlannedRuns => field(&mut map, &mut planned_runs, "planned_runs")?,
                ReportField::CurrentRun => field(&mut map, &mut current_run, "current_run")?,
                ReportField::Runs => {
                    let seed = read_runs
                        .take()
                        .ok_or_else(|| A::Error::duplicate_field("runs"))?;
                    run_count = Some(map.next_value_seed(seed)?);
                }
                ReportField::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(Report {
            suite: suite.ok_or_else(|| A::Error::missing_field("suite"))?,
            status: status.flatten(),
            profile: profile.ok_or_else(|| A::Error::missing_field("profile"))?,
            source_sha256: source_sha256.unwrap_or_default(),
            planned_runs: planned_runs.flatten(),
            current_run: current_run.flatten(),
            run_count: run_count.ok_or_else(|| A::Error::missing_field("runs"))?,
        })
    }
}

// Derived structs also accept positional sequences. Gate each known object
// before handing its named fields to the derived decoder.
struct Object<T>(PhantomData<fn() -> T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::deserialize(MapAccessDeserializer::new(map))
    }
}

impl<'de, T: Deserialize<'de>> DeserializeSeed<'de> for Object<T> {
    type Value = T;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<T, D::Error> {
        deserializer.deserialize_map(self)
    }
}

fn named<'de, D: Deserializer<'de>, T: Deserialize<'de>>(deserializer: D) -> Result<T, D::Error> {
    Object(PhantomData).deserialize(deserializer)
}

struct Each<T, const LIMIT: usize, F>(F, PhantomData<fn() -> T>);

impl<T, const LIMIT: usize, F: FnMut(T)> Each<T, LIMIT, F> {
    fn new(consume: F) -> Self {
        Self(consume, PhantomData)
    }
}

struct RejectExtra<const LIMIT: usize>;

impl<const LIMIT: usize> serde::de::Expected for RejectExtra<LIMIT> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "an array with at most {LIMIT} entries")
    }
}

impl<'de, const LIMIT: usize> DeserializeSeed<'de> for RejectExtra<LIMIT> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
        Err(D::Error::invalid_length(LIMIT + 1, &self))
    }
}

impl<'de, T: Deserialize<'de>, const LIMIT: usize, F: FnMut(T)> DeserializeSeed<'de>
    for Each<T, LIMIT, F>
{
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<usize, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de, T: Deserialize<'de>, const LIMIT: usize, F: FnMut(T)> Visitor<'de> for Each<T, LIMIT, F> {
    type Value = usize;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        serde::de::Expected::fmt(&RejectExtra::<LIMIT>, formatter)
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<usize, A::Error> {
        for count in 0..LIMIT {
            let Some(item) = seq.next_element_seed(Object(PhantomData))? else {
                return Ok(count);
            };
            (self.0)(item);
        }
        let _ = seq.next_element_seed(RejectExtra::<LIMIT>)?;
        Ok(LIMIT)
    }
}

fn push_bounded<T, const LIMIT: usize>(items: &mut Vec<T>, item: T) {
    // Grow geometrically without reserving more slots than the input limit.
    let capacity = items.capacity();
    if capacity == items.len() {
        let next = capacity.saturating_mul(2).max(4).min(LIMIT);
        items.reserve_exact(next - capacity);
    }
    items.push(item);
}

fn bounded_vec<'de, D, T, const LIMIT: usize>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    let mut items = Vec::new();
    Each::<T, LIMIT, _>::new(|item| push_bounded::<T, LIMIT>(&mut items, item))
        .deserialize(deserializer)?;
    Ok(items)
}

// Keep the projection as ordinary structs: Serde skips unknown values instead
// of buffering them as it would for flattened fields.
#[derive(Deserialize)]
#[serde(rename = "Run")]
struct ListedRun {
    #[serde(deserialize_with = "named")]
    config: ListedConfig,
    repetition: u32,
}

#[derive(Deserialize)]
#[serde(rename = "Config")]
struct ListedConfig {
    scenario: String,
    backend: Backend,
}

type Group<'a> = (&'a str, u32);

impl ListedRun {
    fn group(&self) -> Group<'_> {
        (&self.config.scenario, self.repetition)
    }
}

#[derive(Deserialize)]
struct Run {
    #[serde(deserialize_with = "named")]
    config: Config,
    repetition: u32,
    #[serde(deserialize_with = "named")]
    database: Database,
    #[serde(deserialize_with = "bounded_vec::<_, _, MAX_LOAD_OBSERVATIONS>")]
    observations: Vec<Observation>,
}

#[derive(Deserialize)]
struct Config {
    backend: Backend,
    scenario: String,
    warmup_seconds: u32,
    load_seconds: u32,
    recovery_seconds: u32,
    timeout_seconds: u32,
    base_rate: u64,
    load_multiplier: u64,
    scopes: u32,
    workers: u32,
    capacity_per_scope: u32,
    receipt_capacity: u32,
    query_burst: u32,
    handler_delay_us: u64,
    sample_interval_ms: u64,
}

impl Config {
    fn arrivals_end(&self) -> f64 {
        f64::from(self.warmup_seconds)
            + f64::from(self.load_seconds)
            + f64::from(self.recovery_seconds)
    }

    fn load_rate(&self) -> Result<u64> {
        // Mirror benches/load.rs::Config::phases: only these scenarios step up.
        if matches!(
            self.scenario.as_str(),
            "sustained-step" | "sustained-hot-scope"
        ) {
            self.base_rate
                .checked_mul(self.load_multiplier)
                .with_context(|| {
                    format!(
                        "{}: configured load phase rate overflows (base_rate={}, load_multiplier={})",
                        self.backend, self.base_rate, self.load_multiplier
                    )
                })
        } else {
            Ok(self.base_rate)
        }
    }

    fn compare_workload(&self, other: &Self, load_rate: u64, other_load_rate: u64) -> Result<()> {
        let (left, right) = (self.backend, other.backend);
        macro_rules! compare {
            ($setting:ident, $a:expr, $b:expr) => {
                ensure!(
                    $a == $b,
                    "selected runs differ in {}: {left} has {}, {right} has {}",
                    stringify!($setting),
                    $a,
                    $b
                );
            };
            ($field:ident) => {
                compare!($field, self.$field, other.$field);
            };
        }
        compare!(warmup_seconds);
        compare!(load_seconds);
        compare!(recovery_seconds);
        compare!(timeout_seconds);
        compare!(base_rate);
        compare!(load_rate, load_rate, other_load_rate);
        compare!(scopes);
        compare!(workers);
        compare!(capacity_per_scope);
        compare!(receipt_capacity);
        compare!(query_burst);
        compare!(handler_delay_us);
        compare!(sample_interval_ms);
        Ok(())
    }
}

#[derive(Deserialize)]
struct Database {
    version: Option<String>,
}

#[derive(Deserialize)]
struct Observation {
    elapsed_us: f64,
    scheduled_outstanding: u64,
    #[serde(deserialize_with = "named")]
    memory: Memory,
}

#[derive(Deserialize)]
struct Memory {
    rss_kib: Option<u64>,
}

impl Observation {
    fn seconds(&self) -> f64 {
        self.elapsed_us / 1_000_000.0
    }

    fn rss_change_kib(&self, initial: u64) -> Option<f64> {
        let delta = i128::from(self.memory.rss_kib?) - i128::from(initial);
        Some(delta as f64)
    }
}

#[derive(Clone, Copy)]
enum Trace {
    Solid,
    LongDash,
    ShortDash,
    Dot,
}

impl Trace {
    fn draw<D, C>(
        self,
        area: &DrawingArea<D, C>,
        points: impl Iterator<Item = C::From> + Clone,
        color: RGBColor,
    ) -> Result<()>
    where
        D: DrawingBackend,
        D::ErrorType: std::error::Error + Send + Sync + 'static,
        C: CoordTranslate,
    {
        // Work in pixels so samples that land on the same point do not form
        // zero-length strokes, and dash lengths do not depend on the axes.
        let mut pixels = points.map(|point| area.map_coordinate(&point));
        let Some(first) = pixels.next() else {
            return Ok(());
        };
        let pixels = pixels
            .scan(first, |last, point| {
                let distinct = *last != point;
                *last = point;
                Some(distinct.then_some(point))
            })
            .flatten();
        let mut pixels = pixels.peekable();
        let screen = area.use_screen_coord();
        if pixels.peek().is_none() {
            return self.marker(&screen, first, color);
        }
        let (ink, gap) = match self {
            Self::Solid => {
                let style = color.stroke_width(4);
                let mut path = vec![first];
                for point in pixels {
                    if let &[.., previous, last] = path.as_slice()
                        && reverses_vertically(previous, last, point)
                    {
                        screen.draw(&PathElement::new(std::mem::take(&mut path), style))?;
                        path.push(last);
                    }
                    path.push(point);
                }
                screen.draw(&PathElement::new(path, style))?;
                return Ok(());
            }
            Self::LongDash => (16, 10),
            Self::ShortDash => (8, 8),
            Self::Dot => (2, 7),
        };
        let style = color.stroke_width(2);
        let mut tail = [first; 2];
        if pixels.clone().any(|point| {
            let [previous, last] = tail;
            tail = [last, point];
            reverses_vertically(previous, last, point)
        }) {
            draw_retracing_dashes(&screen, first, pixels, (ink, gap), style)
        } else {
            screen.draw(&DashedPathElement::new(
                std::iter::once(first).chain(pixels),
                ink,
                gap,
                style,
            ))?;
            Ok(())
        }
    }

    fn marker<D, C>(self, area: &DrawingArea<D, C>, point: C::From, color: RGBColor) -> Result<()>
    where
        D: DrawingBackend,
        D::ErrorType: std::error::Error + Send + Sync + 'static,
        C: CoordTranslate,
    {
        // Keep the silhouettes visible even when backends end at the same pixel.
        let stroke = color.stroke_width(2);
        match self {
            Self::Solid => area.draw(&Circle::new(point, 4, stroke))?,
            Self::LongDash => area.draw(
                &(EmptyElement::at(point) + Rectangle::new([(-11, -11), (11, 11)], stroke)),
            )?,
            Self::ShortDash => area.draw(
                &(EmptyElement::at(point)
                    + PathElement::new([(0, -9), (9, 7), (-9, 7), (0, -9)], stroke)),
            )?,
            Self::Dot => area.draw(&Cross::new(point, 2, stroke))?,
        }
        Ok(())
    }
}

fn reverses_vertically(a: (i32, i32), b: (i32, i32), c: (i32, i32)) -> bool {
    // A vertical U-turn is the only exact retrace with nondecreasing x.
    // Plotters' bitmap stroke polygon folds over itself there and can
    // cancel the entire excursion under the polygon fill rule.
    a.0 == b.0 && b.0 == c.0 && (a.1 < b.1 && b.1 > c.1 || a.1 > b.1 && b.1 < c.1)
}

fn draw_retracing_dashes<D>(
    screen: &DrawingArea<D, Shift>,
    first: (i32, i32),
    points: impl Iterator<Item = (i32, i32)>,
    (ink, gap): (i32, i32),
    style: ShapeStyle,
) -> Result<()>
where
    D: DrawingBackend,
    D::ErrorType: std::error::Error + Send + Sync + 'static,
{
    // Keep the dash phase across the turn, but stroke each visible piece
    // separately so a dash spanning the turn cannot self-cancel.
    let mut previous = first;
    let mut drawing = true;
    let mut left = f64::from(ink);
    for point in points {
        let (dx, dy) = (
            f64::from(point.0 - previous.0),
            f64::from(point.1 - previous.1),
        );
        let length = dx.hypot(dy);
        let mut distance = 0.0;
        let mut start = previous;
        while distance < length {
            let step = left.min(length - distance);
            distance += step;
            let end = if distance < length {
                let fraction = distance / length;
                (
                    (f64::from(previous.0) + dx * fraction) as i32,
                    (f64::from(previous.1) + dy * fraction) as i32,
                )
            } else {
                point
            };
            if drawing && start != end {
                screen.draw(&PathElement::new([start, end], style))?;
            }
            start = end;
            left -= step;
            if left == 0.0 {
                drawing = !drawing;
                left = f64::from(if drawing { ink } else { gap });
            }
        }
        previous = point;
    }
    Ok(())
}

impl Run {
    fn group(&self) -> Group<'_> {
        (&self.config.scenario, self.repetition)
    }

    fn series(&self) -> (&'static str, RGBColor, Trace) {
        match self.config.backend {
            Backend::Memory => ("Memory", RGBColor(31, 119, 180), Trace::Solid),
            Backend::Redb => ("redb", RGBColor(173, 76, 0), Trace::LongDash),
            Backend::Postgres => ("PostgreSQL", RGBColor(44, 160, 44), Trace::ShortDash),
            Backend::Redis => {
                let name = if self
                    .database
                    .version
                    .as_ref()
                    .is_some_and(|v| v.contains("Valkey"))
                {
                    "Valkey (Redis adapter)"
                } else {
                    "Redis adapter"
                };
                (name, RGBColor(214, 39, 40), Trace::Dot)
            }
        }
    }

    fn rss_baseline(&self) -> Option<u64> {
        self.observations.first()?.memory.rss_kib
    }

    fn rss_segments(
        &self,
        initial: u64,
    ) -> impl Iterator<Item = impl ExactSizeIterator<Item = (f64, f64)> + Clone + '_> + '_ {
        self.observations
            .split(|row| row.memory.rss_kib.is_none())
            .filter(|rows| !rows.is_empty())
            .map(move |rows| {
                rows.iter().map(move |row| {
                    (
                        row.seconds(),
                        row.rss_change_kib(initial)
                            .expect("RSS segment has measurements"),
                    )
                })
            })
    }
}

fn validate_report(report: &Report) -> Result<()> {
    ensure!(
        report.status.as_deref() == Some("complete"),
        "require a complete report (status must be \"complete\")"
    );
    ensure!(report.suite == "load", "require a sustained load report");
    ensure!(
        report.source_sha256.len() == 64
            && report.source_sha256.bytes().all(|b| b.is_ascii_hexdigit()),
        "load report is missing a valid SHA-256 source hash"
    );
    ensure!(
        matches!(report.profile.as_str(), "debug" | "release"),
        "load report has an invalid build profile"
    );
    ensure!(report.run_count != 0, "load report has no completed runs");
    ensure!(
        report.current_run.is_none()
            && report
                .planned_runs
                .is_none_or(|count| count == report.run_count),
        "complete load report does not match its planned run count or still has a current run"
    );
    Ok(())
}

fn group_matches(
    (group_scenario, group_repetition): Group<'_>,
    scenario: Option<&str>,
    repetition: Option<u32>,
) -> bool {
    scenario.is_none_or(|value| group_scenario == value)
        && repetition.is_none_or(|value| group_repetition == value)
}

fn groups<'a>(runs: impl IntoIterator<Item = Group<'a>>) -> BTreeSet<Group<'a>> {
    // Extend incrementally; FromIterator buffers all pairs before sorting.
    let mut groups = BTreeSet::new();
    groups.extend(runs);
    groups
}

fn no_matching_group(
    recorded: &impl fmt::Debug,
    scenario: Option<&str>,
    repetition: Option<u32>,
) -> anyhow::Error {
    anyhow!(
        "no recorded group matches --scenario {scenario:?} and --repetition {repetition:?}; \
         choose --scenario and --repetition from the recorded (scenario, repetition) pairs: {recorded:?}"
    )
}

fn duplicate_backend((scenario, repetition): Group<'_>, backend: Backend) -> anyhow::Error {
    anyhow!(
        "selected runs must have unique backends: duplicate {backend} in ({scenario:?}, {repetition})"
    )
}

#[derive(Default)]
struct ListedGroups {
    matching: BTreeMap<(String, u32), u8>,
    // Kept only until the first match, to explain a selection with no results.
    recorded: BTreeSet<(String, u32)>,
    duplicate: Option<anyhow::Error>,
}

impl ListedGroups {
    fn record(&mut self, run: ListedRun, scenario: Option<&str>, repetition: Option<u32>) {
        // Keep decoding after a duplicate: an invalid report still takes
        // precedence over a selection error.
        if self.duplicate.is_some() {
            return;
        }
        if !group_matches(run.group(), scenario, repetition) {
            if self.matching.is_empty() {
                self.recorded.insert((run.config.scenario, run.repetition));
            }
            return;
        }
        if self.matching.is_empty() {
            self.recorded.clear();
        }
        let backend = run.config.backend;
        let bit = 1 << backend as u8;
        match self.matching.entry((run.config.scenario, run.repetition)) {
            Entry::Vacant(group) => {
                group.insert(bit);
            }
            Entry::Occupied(mut group) => {
                if *group.get() & bit == 0 {
                    *group.get_mut() |= bit;
                } else {
                    let (name, number) = group.key();
                    self.duplicate = Some(duplicate_backend((name, *number), backend));
                }
            }
        }
    }

    fn write(
        self,
        report: &Report,
        scenario: Option<&str>,
        repetition: Option<u32>,
        mut out: impl Write,
    ) -> Result<()> {
        validate_report(report)?;
        if let Some(error) = self.duplicate {
            return Err(error);
        }
        if self.matching.is_empty() {
            return Err(no_matching_group(&self.recorded, scenario, repetition));
        }
        writeln!(out, "Scenario\tRepetition\tBackends")?;
        for ((scenario, repetition), present) in self.matching {
            write!(out, "{}\t{repetition}\t", scenario.escape_debug())?;
            let mut separator = "";
            for &backend in Backend::value_variants() {
                if present & (1 << backend as u8) != 0 {
                    write!(out, "{separator}{backend}")?;
                    separator = ",";
                }
            }
            writeln!(out)?;
        }
        out.flush()?;
        Ok(())
    }
}

const BACKENDS: usize = Backend::Redis as usize + 1;

fn selection<'a>(
    report: &Report,
    candidates: &'a [Run],
    other_groups: &BTreeSet<(String, u32)>,
    scenario: Option<&str>,
    repetition: Option<u32>,
) -> Result<Vec<&'a Run>> {
    validate_report(report)?;
    let Some(first) = candidates.first() else {
        return Err(no_matching_group(other_groups, scenario, repetition));
    };
    // Ambiguity wins over per-run errors, even after filling candidate slots.
    if !other_groups.is_empty() {
        let matching = groups(
            std::iter::once(first.group()).chain(
                other_groups
                    .iter()
                    .map(|(name, number)| (name.as_str(), *number)),
            ),
        );
        return Err(anyhow!(
            "ambiguous plot selection; specify --scenario and/or --repetition to select one \
             of the matching (scenario, repetition) pairs: {matching:?}"
        ));
    }
    let expected = &first.config;
    let expected_load_rate = expected.load_rate()?;
    // Validate in report order; slot by backend only for drawing order.
    let mut runs = [None; BACKENDS];
    for (index, run) in candidates.iter().enumerate() {
        let backend = run.config.backend;
        if runs[backend as usize].replace(run).is_some() {
            return Err(duplicate_backend(run.group(), backend));
        }
        if index != 0 {
            expected.compare_workload(&run.config, expected_load_rate, run.config.load_rate()?)?;
        }
        let arrivals_end = run.config.arrivals_end();
        let timeout = f64::from(run.config.timeout_seconds);
        ensure!(
            run.config.warmup_seconds > 0
                && run.config.load_seconds > 0
                && run.config.recovery_seconds > 0
                && arrivals_end < timeout,
            "selected run has invalid load phase durations"
        );
        let [_, .., final_row] = run.observations.as_slice() else {
            return Err(anyhow!(
                "{backend}: expected initial and final observations, found {}",
                run.observations.len()
            ));
        };
        let timeout_us = timeout * 1_000_000.0;
        let mut last = 0.0;
        for (index, point) in run.observations.iter().enumerate() {
            let elapsed_us = point.elapsed_us;
            ensure!(
                (last..=timeout_us).contains(&elapsed_us),
                "{backend}: observation {} has elapsed_us={elapsed_us}; expected {last}..={timeout_us}",
                index + 1
            );
            last = elapsed_us;
        }
        let arrivals_end_us = arrivals_end * 1_000_000.0;
        ensure!(
            last >= arrivals_end_us,
            "{backend}: final observation has elapsed_us={last}; planned arrivals end at {arrivals_end_us} µs"
        );
        ensure!(
            final_row.scheduled_outstanding == 0,
            "{backend}: final observation has scheduled_outstanding={}; expected zero outstanding work",
            final_row.scheduled_outstanding
        );
    }
    Ok(runs.into_iter().flatten().collect())
}

fn draw<D: DrawingBackend>(
    area: DrawingArea<D, Shift>,
    runs: &[&Run],
    args: &Args,
    report: &Report,
    control: &Control,
) -> Result<()>
where
    D::ErrorType: std::error::Error + Send + Sync + 'static,
{
    control.check()?;
    area.fill(&WHITE)?;
    let title = format!(
        "{} — repetition {} — {} local fixture",
        runs[0].config.scenario.escape_debug(),
        runs[0].repetition,
        report.profile
    );
    let content = area.titled(&title, ("sans-serif", 29))?;
    let (context, content) = content.split_vertically(CONTEXT_HEIGHT);
    let config = &runs[0].config;
    context.draw(&Text::new(
        format!(
            "Phases: warmup {} s / load {} s / recovery {} s  ·  Intended arrivals: base {} / load {} events/s  ·  Scopes: {}  ·  Workers: {}  ·  Sample interval: {} ms",
            config.warmup_seconds,
            config.load_seconds,
            config.recovery_seconds,
            config.base_rate,
            config.load_rate()?,
            config.scopes,
            config.workers,
            config.sample_interval_ms,
        ),
        (28, 6),
        ("sans-serif", 17),
    ))?;
    let (charts, footer) = content.split_vertically(SIZE.1 - CONTEXT_HEIGHT - 142);
    let (legend, footer) = footer.split_vertically(38);
    let legend = legend.margin(0, 0, 28, 28).split_evenly((1, runs.len()));
    let panels = charts.split_evenly((1, 2));
    let load_start = f64::from(config.warmup_seconds);
    let load_end = load_start + f64::from(config.load_seconds);
    let arrivals_end = config.arrivals_end();
    let last = runs
        .iter()
        .filter_map(|run| run.observations.last())
        .map(Observation::seconds)
        .fold(arrivals_end, f64::max);
    let has_rss = runs.iter().any(|run| run.rss_baseline().is_some());
    for (index, panel) in panels.iter().enumerate() {
        let rss = index == 1;
        let (mut low, mut high) = (0.0f64, 0.0f64);
        for run in runs {
            control.check()?;
            if rss {
                if let Some(initial) = run.rss_baseline() {
                    for y in run
                        .observations
                        .iter()
                        .filter_map(|row| row.rss_change_kib(initial))
                    {
                        low = low.min(y);
                        high = high.max(y);
                    }
                }
            } else {
                high = run
                    .observations
                    .iter()
                    .map(|v| v.scheduled_outstanding as f64)
                    .fold(high, f64::max);
            }
        }
        // A fixed 1 MiB margin makes page-sized changes nearly flat. Use
        // KiB for small nonzero ranges, with padding proportional to the data.
        let small_rss = rss && high > low && high - low < 1024.0;
        let (scale, unit) = if !rss {
            (1.0, "Events")
        } else if small_rss {
            (1.0, "KiB")
        } else {
            (1.0 / 1024.0, "MiB")
        };
        let spread = (high - low) * scale;
        let pad = if rss && spread > 0.0 {
            spread * 0.05
        } else {
            (spread * 0.05).max(1.0)
        };
        let min = if rss { low * scale - pad } else { 0.0 };
        let max = high * scale + pad;
        let label = if rss {
            "Client RSS change since first observation"
        } else {
            "Scheduled work still outstanding"
        };
        let mut chart = ChartBuilder::on(panel)
            .margin(18)
            .x_label_area_size(45)
            .y_label_area_size(65)
            .caption(label, ("sans-serif", 22))
            .build_cartesian_2d(0.0..last, min..max)?;
        chart
            .configure_mesh()
            .x_desc("Elapsed time (s)")
            .y_desc(unit)
            .y_label_formatter(&|v| {
                if rss || max < 10.0 {
                    format!("{v:.1}")
                } else {
                    format!("{v:.0}")
                }
            })
            .draw()?;
        chart.draw_series(std::iter::once(Rectangle::new(
            [(load_start, min), (load_end, max)],
            BLACK.mix(0.07).filled(),
        )))?;
        let dash = (max - min) / 39.0;
        chart.draw_series((0..20).map(|i| {
            let start = min + f64::from(i * 2) * dash;
            PathElement::new(
                [(arrivals_end, start), (arrivals_end, start + dash)],
                BLACK.mix(0.55),
            )
        }))?;
        if rss {
            chart
                .plotting_area()
                .draw(&PathElement::new([(0.0, 0.0), (last, 0.0)], BLACK.mix(0.4)))?;
        }
        let plot = chart.plotting_area();
        for run in runs {
            control.check()?;
            let (_, color, trace) = run.series();
            if rss {
                if let Some(initial) = run.rss_baseline() {
                    for points in run.rss_segments(initial) {
                        trace.draw(plot, points.map(|(x, kib)| (x, kib * scale)), color)?;
                    }
                }
            } else {
                let points = run
                    .observations
                    .iter()
                    .map(|p| (p.seconds(), p.scheduled_outstanding as f64));
                trace.draw(plot, points, color)?;
            }
        }
        if !rss {
            // Draw all final symbols over all lines, including coincident endpoints.
            for run in runs {
                let (_, color, trace) = run.series();
                let end = run
                    .observations
                    .last()
                    .expect("selected run has a final sample");
                trace.marker(
                    plot,
                    (end.seconds(), end.scheduled_outstanding as f64),
                    color,
                )?;
            }
        }
        if rss && !has_rss {
            chart.draw_series(std::iter::once(Text::new(
                "No initial RSS samples",
                (last * 0.4, pad / 3.0),
                ("sans-serif", 20),
            )))?;
        }
    }
    control.check()?;
    // Keep the shared legend out of both data panels, including the final drain.
    for (run, cell) in runs.iter().zip(legend) {
        let (name, color, trace) = run.series();
        trace.draw(&cell, [(0, 12), (52, 12)].into_iter(), color)?;
        trace.marker(&cell, (63, 12), color)?;
        cell.draw(&Text::new(name, (76, 3), ("sans-serif", 17)))?;
        let note = match run.rss_baseline() {
            Some(kib) => Cow::Owned(format!("Initial RSS: {:.1} MiB", kib as f64 / 1024.0)),
            None if has_rss => Cow::Borrowed("No initial RSS sample"),
            None => continue,
        };
        cell.draw(&Text::new(note, (76, 21), ("sans-serif", 14)))?;
    }
    footer.draw(&Text::new(
        "Shaded: load phase. Dashed rule: arrivals end. Symbols: final backlog or isolated RSS points. Backlog includes unsubmitted work. RSS gaps: missing; server RSS excluded.",
        (28, 14),
        ("sans-serif", 17),
    ))?;
    draw_provenance(&footer, &args.report, &report.source_sha256)?;
    area.present()?;
    Ok(())
}

fn draw_provenance<D: DrawingBackend>(
    footer: &DrawingArea<D, Shift>,
    report_path: &Path,
    source_sha256: &str,
) -> Result<()>
where
    D::ErrorType: std::error::Error + Send + Sync + 'static,
{
    let style = ("sans-serif", 14).into_text_style(footer);
    footer.draw_text(&format!("source {source_sha256}"), &style, (28, 37))?;

    let basename = report_path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy();
    let prefix = "Report: ";
    let mut label = format!("{prefix}{}", basename.escape_debug());
    let width = footer.dim_in_pixel().0 - 56;
    if footer.estimate_text_size(&label, &style)?.0 > width {
        // Keep both ends of the name and cut before escaping so no character
        // or escape sequence is split by the ellipsis.
        let abbreviate = |label: &mut String, retained: usize| {
            let left = basename.floor_char_boundary(retained / 2);
            let right = basename.ceil_char_boundary(basename.len() - retained.div_ceil(2));
            label.truncate(prefix.len());
            label.extend(basename[..left].escape_debug());
            label.push('…');
            label.extend(basename[right..].escape_debug());
        };
        let mut low = 0;
        let mut high = basename.len();
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            abbreviate(&mut label, mid);
            if footer.estimate_text_size(&label, &style)?.0 <= width {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        abbreviate(&mut label, low);
    }
    footer.draw_text(&label, &style, (28, 55))?;
    Ok(())
}

fn write_png(output: impl Write, size: (u32, u32), pixels: &[u8]) -> Result<()> {
    let mut encoder = png::Encoder::new(output, size.0, size.1);
    encoder.set_color(png::ColorType::Rgb);
    encoder.set_depth(png::BitDepth::Eight);
    encoder.set_compression(png::Compression::Fast);
    encoder.set_filter(png::FilterType::Sub);
    encoder.set_adaptive_filter(png::AdaptiveFilterType::Adaptive);
    let mut writer = encoder.write_header()?;
    writer.write_image_data(pixels)?;
    // Unlike the bitmap file backend, check both the final chunk and the flush.
    writer.finish()?;
    Ok(())
}

struct ReportInput<'a> {
    file: File,
    control: &'a Control,
    utf8_tail: [u8; 4],
    utf8_tail_len: usize,
}

impl Read for ReportInput<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.control.check().map_err(io::Error::other)?;
        let n = self.file.read(buffer)?;
        let invalid = || io::Error::new(ErrorKind::InvalidData, "load report is not UTF-8");
        let mut bytes = &buffer[..n];
        if self.utf8_tail_len != 0 {
            if n == 0 {
                return if buffer.is_empty() {
                    Ok(0)
                } else {
                    Err(invalid())
                };
            }
            // Only the prefix of an incomplete scalar is carried between reads.
            let width = self.utf8_tail[0].leading_ones() as usize;
            let count = (width - self.utf8_tail_len).min(n);
            self.utf8_tail[self.utf8_tail_len..self.utf8_tail_len + count]
                .copy_from_slice(&bytes[..count]);
            self.utf8_tail_len += count;
            if self.utf8_tail_len < width {
                return Ok(n);
            }
            str::from_utf8(&self.utf8_tail[..width]).map_err(|_| invalid())?;
            self.utf8_tail_len = 0;
            bytes = &bytes[count..];
        }
        // Serde may skip JSON values without checking their string encoding.
        if let Err(error) = str::from_utf8(bytes) {
            if error.error_len().is_some() {
                return Err(invalid());
            }
            let tail = &bytes[error.valid_up_to()..];
            self.utf8_tail[..tail.len()].copy_from_slice(tail);
            self.utf8_tail_len = tail.len();
        }
        Ok(n)
    }
}

fn read_report<T: DeserializeOwned>(
    path: &Path,
    control: &Control,
    consume: impl FnMut(T),
) -> Result<Report> {
    // Reject special files before opening; on Unix a racing FIFO must not block either.
    ensure!(
        fs::metadata(path)
            .context("locating load report")?
            .is_file(),
        "load report must be a regular file"
    );
    #[cfg(unix)]
    let input = {
        use rustix::fs::{Mode, OFlags, open};

        File::from(
            open(
                path,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .context("opening load report")?,
        )
    };
    #[cfg(not(unix))]
    let input = File::open(path).context("opening load report")?;
    let metadata = input.metadata().context("checking opened load report")?;
    ensure!(metadata.is_file(), "load report must be a regular file");
    ensure!(metadata.len() <= INPUT_LIMIT, INPUT_LIMIT_ERROR);
    // Check cancellation and UTF-8 on buffered refills, not individual bytes.
    let mut reader = BufReader::new(
        ReportInput {
            file: input,
            control,
            utf8_tail: [0; 4],
            utf8_tail_len: 0,
        }
        .take(INPUT_LIMIT + 1),
    );
    let mut decoder = serde_json::Deserializer::from_reader(&mut reader);
    let report = ReadReport(Each::<T, MAX_LOAD_RUNS, _>::new(consume))
        .deserialize(&mut decoder)
        .and_then(|report| decoder.end().map(|()| report));
    ensure!(reader.get_ref().limit() != 0, INPUT_LIMIT_ERROR);
    report.context("decoding load report")
}

fn output_entry(report: &Path, output: &Path) -> Result<Option<fs::Metadata>> {
    match output.symlink_metadata() {
        Ok(metadata) => {
            ensure!(metadata.is_file(), "plot output must be a regular file");
            #[cfg(unix)]
            let same_file = {
                use std::os::unix::fs::MetadataExt;

                let input = report.metadata().context("checking load report identity")?;
                input.dev() == metadata.dev() && input.ino() == metadata.ino()
            };
            #[cfg(not(unix))]
            let same_file = output.canonicalize().context("resolving plot output")?
                == report.canonicalize().context("resolving load report")?;
            ensure!(!same_file, "plot output must not replace the load report");
            Ok(Some(metadata))
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).context("checking plot output destination"),
    }
}

fn publish_chart(
    stage: tempfile::NamedTempFile,
    report: &Path,
    output: &Path,
    control: &Control,
) -> Result<()> {
    // Recheck after rendering and copy the mode of the entry about to be replaced.
    if let Some(entry) = output_entry(report, output)?
        && cfg!(unix)
    {
        stage
            .as_file()
            .set_permissions(entry.permissions())
            .context("setting staged chart permissions")?;
    }
    control.check()?;
    stage.persist(output).context("publishing load chart")?;
    Ok(())
}

pub(super) fn run(args: Args, control: &Control) -> Result<()> {
    control.check()?;
    if args.list {
        let scenario = args.scenario.as_deref();
        let mut groups = ListedGroups::default();
        let report = read_report(&args.report, control, |run| {
            groups.record(run, scenario, args.repetition);
        })?;
        control.check()?;
        return groups.write(&report, scenario, args.repetition, io::stdout().lock());
    }
    let output = args.output.as_deref().context("chart requires --output")?;
    let suffix = match output.extension().and_then(|v| v.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case("svg") => ".svg",
        Some(ext) if ext.eq_ignore_ascii_case("png") => ".png",
        _ => return Err(anyhow!("plot output must end in .svg or .png")),
    };
    let scenario = args.scenario.as_deref();
    let mut candidates = Vec::<Run>::with_capacity(BACKENDS + 1);
    let mut other_groups = BTreeSet::new();
    let report = read_report(&args.report, control, |run: Run| {
        let group = run.group();
        if !group_matches(group, scenario, args.repetition) {
            // These groups are only needed to explain an empty selection.
            if candidates.is_empty() {
                other_groups.insert((run.config.scenario, run.repetition));
            }
            return;
        }
        match candidates.first() {
            None => {
                other_groups.clear();
                candidates.push(run);
            }
            Some(first) if first.group() != group => {
                other_groups.insert((run.config.scenario, run.repetition));
            }
            // Keep the first group's runs in report order. One surplus
            // candidate is sufficient to detect a repeated backend.
            Some(_) if candidates.len() <= BACKENDS => candidates.push(run),
            Some(_) => {}
        }
    })?;
    control.check()?;
    let runs = selection(
        &report,
        &candidates,
        &other_groups,
        scenario,
        args.repetition,
    )?;
    control.check()?;
    output_entry(&args.report, output)?;
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let create_stage = || -> Result<_> {
        control.check()?;
        Ok(tempfile::Builder::new()
            .prefix(".uigram-plot-")
            .suffix(suffix)
            .tempfile_in(parent)?)
    };
    let stage = if suffix == ".svg" {
        // Plotters' SVG file backend drops its BufWriter without checking the flush.
        // Use its equivalent in-memory backend and check the actual staged write.
        let mut svg = String::new();
        draw(
            SVGBackend::with_string(&mut svg, SIZE).into_drawing_area(),
            &runs,
            &args,
            &report,
            control,
        )?;
        let mut stage = create_stage()?;
        stage
            .as_file_mut()
            .write_all(svg.as_bytes())
            .context("writing staged SVG chart")?;
        stage
    } else {
        let mut pixels = vec![0; SIZE.0 as usize * SIZE.1 as usize * 3];
        draw(
            BitMapBackend::with_buffer(&mut pixels, SIZE).into_drawing_area(),
            &runs,
            &args,
            &report,
            control,
        )?;
        let mut stage = create_stage()?;
        write_png(stage.as_file_mut(), SIZE, &pixels).context("writing staged PNG chart")?;
        stage
    };
    publish_chart(stage, &args.report, output, control)?;
    eprintln!(
        "Wrote {} from {} recorded runs",
        output.display(),
        runs.len()
    );
    Ok(())
}
