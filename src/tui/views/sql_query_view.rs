// Port of src/view/sql_query_view.rs onto the in-repo ratatui component
// framework (src/tui). Callers arrive with the provider ports.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use anyhow::{Result, anyhow};
use size::{Base, SizeFormatter, Style as SizeStyle};

use crate::common::{BAR_FILLED, render_bar};
use crate::interpreter::{
    BackgroundRunner, ContextArc, ProfileEventUnit, WorkerEvent,
    clickhouse::{Columns, column_as_string},
    options::OrderBy,
    profile_event_unit,
};
use crate::model::{Model, ModelContext, ModelHandle, ModelMessage};
use crate::tui::app::App;
use crate::tui::component::{Canvas, Component, OnEventView};
use crate::tui::event::{Event, EventResult};
use crate::tui::prompt::show_bottom_prompt_with_suggestions;
use crate::tui::style::{Color, StyledString};
use crate::tui::views::row_filter::{self, RowFilter};
use crate::tui::views::table_view::{
    TableModel, TableRow, TableSnapshot, TableView, TableViewItem,
};
use chrono::{DateTime, Local};
use chrono_tz::Tz;
use clickhouse_rs::types::SqlType;
use ratatui::layout::{Rect, Size};

/// Physical meaning of a numeric column, used to format its value for display
/// without losing the underlying number for sorting (see Field::Quantity).
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub enum Unit {
    Count,
    Bytes,
    Microseconds,
    Milliseconds,
    Seconds,
}

impl Unit {
    /// The unit of a profile event, by its name.
    pub fn for_profile_event(name: &str) -> Unit {
        match profile_event_unit(name) {
            ProfileEventUnit::Count => Unit::Count,
            ProfileEventUnit::Bytes => Unit::Bytes,
            ProfileEventUnit::Time { per_second } => {
                if per_second == 1e6 {
                    Unit::Microseconds
                } else if per_second == 1e3 {
                    Unit::Milliseconds
                } else {
                    Unit::Count
                }
            }
        }
    }

    fn format(self, v: f64) -> String {
        match self {
            Unit::Count => format_count(v),
            Unit::Bytes => SizeFormatter::new()
                .with_base(Base::Base2)
                .with_style(SizeStyle::Abbreviated)
                .format(v as i64),
            Unit::Microseconds => format_duration_ms(v / 1000.0),
            Unit::Milliseconds => format_duration_ms(v),
            Unit::Seconds => format_duration_ms(v * 1000.0),
        }
    }
}

fn format_count(v: f64) -> String {
    if v.abs() < 1000.0 {
        return format!("{}", v.round() as i64);
    }
    const UNITS: [&str; 5] = ["", "K", "M", "B", "T"];
    let mut x = v;
    let mut i = 0;
    while x.abs() >= 1000.0 && i < UNITS.len() - 1 {
        x /= 1000.0;
        i += 1;
    }
    format!("{:.2}{}", x, UNITS[i])
}

fn format_duration_ms(ms: f64) -> String {
    if ms < 1000.0 {
        return format!("{:.0}ms", ms);
    }
    let s = ms / 1000.0;
    if s < 60.0 {
        return format!("{:.2}s", s);
    }
    let m = s / 60.0;
    if m < 60.0 {
        return format!("{:.1}m", m);
    }
    format!("{:.1}h", m / 60.0)
}

#[derive(Clone, Debug, PartialEq, PartialOrd)]
pub enum Field {
    String(String),
    Float64(f64),
    Float32(f32),
    UInt64(u64),
    UInt32(u32),
    UInt16(u16),
    UInt8(u8),
    Int64(i64),
    Int32(i32),
    Int16(i16),
    Int8(i8),
    DateTime(DateTime<Local>),
    UInt64Map(Arc<BTreeMap<String, u64>>),
    // Numeric value rendered through Unit::format(); ordering stays numeric.
    Quantity(f64, Unit),
    // TODO: support more types
}

impl Field {
    // TODO: write this in a better way
    pub fn as_datetime(&self) -> Option<DateTime<Local>> {
        if let Field::DateTime(dt) = self {
            Some(*dt)
        } else {
            None
        }
    }
}

impl std::fmt::Display for Field {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // TODO: add human time formatter
        let fmt_bytes = SizeFormatter::new()
            // TODO: use Base10 for rows and Base2 for bytes
            .with_base(Base::Base2)
            .with_style(SizeStyle::Abbreviated);

        match *self {
            Self::String(ref value) => write!(f, "{}", value),
            Self::Float64(ref value) => write!(f, "{:.2}", value),
            Self::Float32(ref value) => write!(f, "{:.2}", value),
            Self::UInt64(ref value) => {
                if *value < 1_000 {
                    write!(f, "{}", value)
                } else {
                    write!(f, "{}", fmt_bytes.format(*value as i64))
                }
            }
            Self::UInt32(ref value) => write!(f, "{}", value),
            Self::UInt16(ref value) => write!(f, "{}", value),
            Self::UInt8(ref value) => write!(f, "{}", value),
            Self::Int64(ref value) => {
                if *value < 1_000 {
                    write!(f, "{}", value)
                } else {
                    write!(f, "{}", fmt_bytes.format(*value))
                }
            }
            Self::Int32(ref value) => write!(f, "{}", value),
            Self::Int16(ref value) => write!(f, "{}", value),
            Self::Int8(ref value) => write!(f, "{}", value),
            Self::DateTime(ref value) => write!(f, "{}", value),
            Self::UInt64Map(ref value) => write!(f, "{:?}", value),
            Self::Quantity(value, unit) => write!(f, "{}", unit.format(value)),
        }
    }
}

// No Debug derive: the framework's StyledString does not implement Debug.
#[derive(Clone, Default)]
// Fields:
// - list of fields
// - indices of fields to compare (columns_to_compare)
// - row color (see set_color_log_scale())
// - per-cell styled content for one column (see set_heatmap_column())
pub struct Row(
    pub Vec<Field>,
    Vec<usize>,
    Option<Color>,
    Option<(usize, StyledString)>,
);

impl PartialEq<Row> for Row {
    fn eq(&self, other: &Self) -> bool {
        for &idx in &self.1 {
            if self.0[idx] != other.0[idx] {
                return false;
            }
        }
        return true;
    }
}

impl TableRow for Row {
    type Key = String;
    fn key(&self) -> String {
        // Include field types and boundaries (formatted display values can
        // round numbers and are not unique).
        format!(
            "{:?}",
            self.1.iter().map(|&i| &self.0[i]).collect::<Vec<_>>()
        )
    }
}

impl TableViewItem<u8> for Row {
    fn to_column(&self, column: u8) -> String {
        return self.0[column as usize].to_string();
    }

    fn cmp(&self, other: &Self, column: u8) -> Ordering
    where
        Self: Sized,
    {
        let index = column as usize;
        let field_lhs = &self.0[index];
        let field_rhs = &other.0[index];
        return field_lhs.partial_cmp(field_rhs).unwrap();
    }

    fn to_column_styled(&self, column: u8) -> StyledString {
        if let Some((idx, ref styled)) = self.3
            && idx == column as usize
        {
            return styled.clone();
        }
        let text = self.to_column(column);
        match self.2 {
            Some(color) => StyledString::styled(text, color),
            None => StyledString::plain(text),
        }
    }
}

type RowCallback = Arc<dyn Fn(&mut App, Vec<&'static str>, Row) + Send + Sync>;

/// (bar_column_name, source_column_name)
type BarColumnConfig = (&'static str, &'static str);

/// (source_column_name, palette) - rows are bucketed into palette.len() bands
/// on a logarithmic scale between the min and max of the column across the
/// current result set, so the coloring is relative to the shown rows.
type ColorScaleConfig = (&'static str, Vec<Color>);

/// (heatmap_column_name, values_column_name) - the values column holds
/// comma-separated per-time-bucket sums (clickhouse-rs cannot read arrays),
/// rendered as one colored cell per bucket, normalized by the global max
/// across the current result set.
type HeatmapColumnConfig = (&'static str, &'static str);

const BAR_WIDTH: usize = 10;

const HEATMAP_SHADES: [char; 4] = ['░', '▒', '▓', '█'];

// Black→red→yellow→white ramp (channels saturate one after another)
fn heat_color(f: f64) -> Color {
    // Keep tiny non-zero buckets visible
    let f = f.max(0.15);
    let c = |v: f64| (v.clamp(0.0, 1.0) * 255.0) as u8;
    Color::Rgb(c(3.0 * f), c(3.0 * f - 1.0), c(3.0 * f - 2.0))
}

pub(crate) fn field_to_f64(field: &Field) -> f64 {
    match *field {
        Field::UInt64(v) => v as f64,
        Field::UInt32(v) => v as f64,
        Field::UInt16(v) => v as f64,
        Field::UInt8(v) => v as f64,
        Field::Int64(v) => v as f64,
        Field::Int32(v) => v as f64,
        Field::Int16(v) => v as f64,
        Field::Int8(v) => v as f64,
        Field::Float64(v) => v,
        Field::Float32(v) => v as f64,
        Field::Quantity(v, _) => v,
        _ => 0.0,
    }
}

pub struct SQLQueryView {
    model: ModelHandle<SQLQueryModel>,
    table: TableView<Row, u8>,
    columns: Vec<&'static str>,
    on_submit: Option<RowCallback>,
    filter: Arc<Mutex<String>>,
    map_keys: Arc<HashMap<&'static str, Vec<String>>>,

    /// Shared with the refresh callback, see set_query()
    query: Arc<Mutex<String>>,
    /// (column, value) of the row to select once a result contains it, see
    /// select_on_update()
    pending_selection: Option<(&'static str, String)>,
    bg_runner: BackgroundRunner,
}

enum SQLMessage {
    Data(Columns),
    Filter(String),
    Sort(u8, Ordering),
    Select(Option<(&'static str, String)>),
    Bars(Vec<BarColumnConfig>),
    Colors(ColorScaleConfig),
    Heatmap(HeatmapColumnConfig),
    Unit(&'static str, Unit),
    Source(&'static str, &'static str),
    Recompute,
}

impl ModelMessage for SQLMessage {
    type Key = std::mem::Discriminant<Self>;
    fn key(&self) -> Option<Self::Key> {
        match self {
            Self::Source(..) | Self::Unit(..) => None,
            _ => Some(std::mem::discriminant(self)),
        }
    }
}

struct SQLQueryModel {
    table: TableModel<u8>,
    columns_to_compare: Vec<usize>,
    columns: Vec<&'static str>,
    all_items: Arc<Vec<Row>>,
    map_keys: Arc<HashMap<&'static str, Vec<String>>>,
    filter: String,
    select: Option<(&'static str, String)>,
    no_color: bool,
    dirty: bool,
    bar_columns: Vec<BarColumnConfig>,
    color_scale: Option<ColorScaleConfig>,
    heatmap_column: Option<HeatmapColumnConfig>,
    value_units: Vec<(&'static str, Unit)>,
    value_sources: Vec<(&'static str, &'static str)>,
}

struct SQLSnapshot {
    table: TableSnapshot<Row, u8>,
    map_keys: Arc<HashMap<&'static str, Vec<String>>>,
    selection: Option<((&'static str, String), usize)>,
}

impl Model for SQLQueryModel {
    type Message = SQLMessage;
    type Snapshot = SQLSnapshot;
    fn update(&mut self, message: SQLMessage, ctx: &ModelContext<'_>) -> Result<()> {
        match message {
            SQLMessage::Data(block) => self.decode(block, ctx)?,
            SQLMessage::Filter(filter) => {
                self.filter = filter;
                return Ok(());
            }
            SQLMessage::Sort(col, order) => {
                self.table.order = Some((col, order));
                return Ok(());
            }
            SQLMessage::Select(select) => {
                self.select = select;
                return Ok(());
            }
            SQLMessage::Bars(config) => self.bar_columns = config,
            SQLMessage::Colors(config) => self.color_scale = Some(config),
            SQLMessage::Heatmap(config) => self.heatmap_column = Some(config),
            SQLMessage::Unit(column, unit) => {
                self.value_units.retain(|(c, _)| *c != column);
                self.value_units.push((column, unit));
            }
            SQLMessage::Source(dst, src) => {
                self.value_sources.retain(|(d, _)| *d != dst);
                self.value_sources.push((dst, src));
            }
            SQLMessage::Recompute => (),
        }
        self.dirty = true;
        Ok(())
    }

    fn snapshot(&mut self, ctx: &ModelContext<'_>) -> Result<SQLSnapshot> {
        if self.dirty {
            self.recompute_derived();
            self.dirty = false;
        }
        let filter = RowFilter::parse(&self.filter, &self.columns, |column| {
            self.value_units
                .iter()
                .find(|(c, _)| *c == column)
                .map(|(_, unit)| *unit)
        });
        let table = self.table.snapshot(
            self.all_items.clone(),
            |row| filter.is_empty() || filter.matches(&row.0),
            ctx,
        )?;
        let selection = self.select.as_ref().and_then(|(column, value)| {
            let i = self.columns.iter().position(|c| c == column)?;
            let pos = table.position(|row| row.0[i].to_string() == *value)?;
            Some(((*column, value.clone()), pos))
        });
        Ok(SQLSnapshot {
            table,
            selection,
            map_keys: self.map_keys.clone(),
        })
    }
}

impl SQLQueryView {
    /// Keys of a Map column (e.g. `_profile_events`) over the loaded rows,
    /// sorted.
    pub fn map_keys(&self, column: &str) -> Vec<String> {
        self.map_keys.get(column).cloned().unwrap_or_default()
    }

    /// Replaces the query (same columns) and refreshes right away.
    pub fn set_query(&mut self, query: String) {
        *self.query.lock().unwrap() = query;
        self.pending_selection = None;
        self.model.send(SQLMessage::Select(None));
        self.bg_runner.schedule();
    }

    /// Selects the row whose `column` renders as `value` in the next result
    /// that has one (results of a query replaced by set_query() may still be
    /// in flight, so it is not dropped on a miss).
    pub fn select_on_update(&mut self, column: &'static str, value: String) {
        self.pending_selection = Some((column, value));
        self.model
            .send(SQLMessage::Select(self.pending_selection.clone()));
    }

    pub fn set_title<S: Into<String>>(&mut self, title: S) {
        self.table.set_title(title);
    }

    pub fn recompute_derived(&mut self) {
        self.model.send(SQLMessage::Recompute);
    }
}

impl SQLQueryModel {
    fn decode(&mut self, block: Columns, ctx: &ModelContext<'_>) -> Result<()> {
        // Empty results may carry no schema. They still replace the previous
        // rows, including any completion candidates derived from those rows.
        if block.row_count() == 0 {
            self.all_items = Arc::default();
            self.map_keys = Arc::default();
            return Ok(());
        }
        let mut items = Vec::with_capacity(block.row_count());
        let mut keys = HashMap::<_, std::collections::BTreeSet<String>>::new();
        let columns = self
            .columns
            .iter()
            .map(|&column| {
                let col = block
                    .columns()
                    .iter()
                    .find(|c| c.name() == column)
                    .ok_or_else(|| anyhow!("Cannot get {} column", column))?;
                Ok((column, col.sql_type()))
            })
            .collect::<Result<Vec<_>>>()?;

        for i in 0..block.row_count() {
            if i % 1024 == 0 {
                ctx.check()?;
            }
            let mut row = Row::default();
            for &(column, ref ty) in &columns {
                let field = match ty {
                    SqlType::Float64 => Field::Float64(block.get::<_, _>(i, column)?),
                    SqlType::Float32 => Field::Float32(block.get::<_, _>(i, column)?),
                    SqlType::UInt64 => Field::UInt64(block.get::<_, _>(i, column)?),
                    SqlType::UInt32 => Field::UInt32(block.get::<_, _>(i, column)?),
                    SqlType::UInt16 => Field::UInt16(block.get::<_, _>(i, column)?),
                    SqlType::UInt8 => Field::UInt8(block.get::<_, _>(i, column)?),
                    SqlType::Int64 => Field::Int64(block.get::<_, _>(i, column)?),
                    SqlType::Int32 => Field::Int32(block.get::<_, _>(i, column)?),
                    SqlType::Int16 => Field::Int16(block.get::<_, _>(i, column)?),
                    SqlType::Int8 => Field::Int8(block.get::<_, _>(i, column)?),
                    SqlType::DateTime(_) => Field::DateTime(
                        block
                            .get::<DateTime<Tz>, _>(i, column)?
                            .with_timezone(&Local),
                    ),
                    SqlType::Map(SqlType::String, SqlType::UInt64) => Field::UInt64Map(Arc::new(
                        block
                            .get::<HashMap<String, u64>, _>(i, column)?
                            .into_iter()
                            .collect(),
                    )),
                    // String, LowCardinality(String), Enum8/16 and UUID all render as text
                    _ => Field::String(column_as_string(&block, i, column)?),
                };
                if let Field::UInt64Map(map) = &field {
                    keys.entry(column).or_default().extend(map.keys().cloned());
                }
                row.0.push(field);
            }
            row.1 = self.columns_to_compare.clone();
            items.push(row);
        }

        self.all_items = Arc::new(items);
        self.map_keys = Arc::new(
            keys.into_iter()
                .map(|(k, v)| (k, v.into_iter().collect()))
                .collect(),
        );
        return Ok(());
    }

    /// Recomputes everything derived from `all_items` (value sources, units,
    /// bars, colors, heatmaps) and re-applies the filter. Re-runnable without a
    /// new result block, so views can switch what a column shows client-side
    /// (e.g. the Query patterns metric switch) without re-querying.
    pub fn recompute_derived(&mut self) {
        self.apply_value_sources();
        self.apply_units();
        self.compute_bars();
        self.compute_colors();
        self.compute_heatmaps();
    }
}

impl SQLQueryView {
    fn set_filter(&mut self, text: &str) {
        *self.filter.lock().unwrap() = text.to_string();
        self.model.send(SQLMessage::Filter(text.to_owned()));
    }

    /// Completion candidates of the filter prompt (the numeric columns are
    /// told apart by the first loaded row).
    fn filter_suggestions(&self, text: &str, cursor: usize) -> Vec<String> {
        let first = self.table.all_rows().first();
        let columns: Vec<(String, bool)> = self
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| !column.starts_with('_'))
            .map(|(i, column)| {
                let numeric = first
                    .and_then(|row| row.0.get(i))
                    .is_some_and(|field| !matches!(field, Field::String(_) | Field::DateTime(_)));
                (column.to_string(), numeric)
            })
            .collect();
        row_filter::suggest(
            text,
            cursor,
            &columns,
            &self.map_keys(row_filter::PROFILE_EVENTS_COLUMN),
        )
    }

    pub fn set_bar_columns(&mut self, configs: Vec<BarColumnConfig>) {
        self.model.send(SQLMessage::Bars(configs));
    }

    pub fn set_color_log_scale(&mut self, column: &'static str, palette: Vec<Color>) {
        self.model.send(SQLMessage::Colors((column, palette)));
    }

    pub fn set_heatmap_column(&mut self, heatmap: &'static str, values: &'static str) {
        self.model.send(SQLMessage::Heatmap((heatmap, values)));
    }

    /// Tags a numeric column with a physical unit so its value is rendered via
    /// Unit::format() (sorting stays numeric). Re-tagging the same column
    /// overrides the previous unit (used when the column's meaning changes, e.g.
    /// the metric switch in the Query patterns view).
    pub fn set_value_unit(&mut self, column: &'static str, unit: Unit) {
        self.model.send(SQLMessage::Unit(column, unit));
    }

    /// Populates a displayed column from another (typically hidden) source
    /// column. Re-pointing the destination overrides the previous source; the
    /// source column itself is never mutated, so switches are idempotent. Used
    /// to flip the Query patterns "total" column between per-metric columns
    /// without re-querying.
    pub fn set_value_source(&mut self, dst: &'static str, src: &'static str) {
        self.model.send(SQLMessage::Source(dst, src));
    }
}

impl SQLQueryModel {
    fn apply_value_sources(&mut self) {
        for &(dst, src) in &self.value_sources {
            let (Some(dst_idx), Some(src_idx)) = (
                self.columns.iter().position(|c| *c == dst),
                self.columns.iter().position(|c| *c == src),
            ) else {
                continue;
            };
            for row in Arc::make_mut(&mut self.all_items) {
                row.0[dst_idx] = row.0[src_idx].clone();
            }
        }
    }

    fn apply_units(&mut self) {
        for &(column, unit) in &self.value_units {
            let Some(idx) = self.columns.iter().position(|c| *c == column) else {
                continue;
            };
            for row in Arc::make_mut(&mut self.all_items) {
                let v = field_to_f64(&row.0[idx]);
                row.0[idx] = Field::Quantity(v, unit);
            }
        }
    }
}
impl SQLQueryView {
    /// Overrides the displayed header of a column (column names come from the
    /// SQL aliases, which cannot contain spaces).
    pub fn set_column_title(&mut self, column: &'static str, title: &str) {
        if let Some(idx) = self.columns.iter().position(|c| *c == column) {
            self.table.set_column_title(idx as u8, title.to_string());
        }
    }

    /// Pins a column to a fixed width so it stops auto-resizing when content
    /// changes (useful for columns whose values can vary across modes).
    pub fn set_column_width(&mut self, column: &'static str, width: usize) {
        if let Some(idx) = self.columns.iter().position(|c| *c == column) {
            self.table.set_column_width(idx as u8, width);
        }
    }
}
impl SQLQueryModel {
    fn compute_colors(&mut self) {
        // Clear stale colors before potentially short-circuiting, otherwise toggling
        // no_color back on at runtime would leave the previously-coloured rows.
        for row in Arc::make_mut(&mut self.all_items) {
            row.2 = None;
        }
        if self.no_color {
            return;
        }
        let Some((column, ref palette)) = self.color_scale else {
            return;
        };
        if palette.is_empty() {
            return;
        }
        let Some(src_idx) = self.columns.iter().position(|c| *c == column) else {
            return;
        };

        // Clamp to avoid ln(0) (e.g. query_duration_ms has only 1ms resolution anyway)
        const EPS: f64 = 1e-3;
        let values = self
            .all_items
            .iter()
            .map(|row| field_to_f64(&row.0[src_idx]).max(EPS))
            .collect::<Vec<_>>();
        let Some(&min) = values.iter().min_by(|a, b| a.total_cmp(b)) else {
            return;
        };
        let max = *values.iter().max_by(|a, b| a.total_cmp(b)).unwrap();

        let range = (max / min).ln();
        for (row, value) in Arc::make_mut(&mut self.all_items).iter_mut().zip(values) {
            let band = if range > 0. {
                ((value / min).ln() / range * palette.len() as f64) as usize
            } else {
                0
            };
            row.2 = Some(palette[band.min(palette.len() - 1)]);
        }
    }

    fn compute_bars(&mut self) {
        if self.bar_columns.is_empty() {
            return;
        }

        let resolved: Vec<(usize, usize)> = self
            .bar_columns
            .iter()
            .filter_map(|(bar_name, src_name)| {
                let bar_idx = self.columns.iter().position(|c| c == bar_name)?;
                let src_idx = self.columns.iter().position(|c| c == src_name)?;
                Some((bar_idx, src_idx))
            })
            .collect();

        for &(bar_idx, src_idx) in &resolved {
            let max = self
                .all_items
                .iter()
                .map(|row| field_to_f64(&row.0[src_idx]))
                .fold(0.0_f64, f64::max);

            for row in Arc::make_mut(&mut self.all_items) {
                let value = field_to_f64(&row.0[src_idx]);
                row.0[bar_idx] = Field::String(render_bar(value, max, BAR_WIDTH));
            }
        }
    }

    fn compute_heatmaps(&mut self) {
        // Clear stale styled cells before potentially short-circuiting, otherwise
        // toggling no_color back on at runtime would leave the previously-coloured
        // cells (see compute_colors()).
        for row in Arc::make_mut(&mut self.all_items) {
            row.3 = None;
        }
        let Some((hm_name, val_name)) = self.heatmap_column else {
            return;
        };
        let Some(hm_idx) = self.columns.iter().position(|c| *c == hm_name) else {
            return;
        };
        let Some(val_idx) = self.columns.iter().position(|c| *c == val_name) else {
            return;
        };
        let no_color = self.no_color;

        let values: Vec<Vec<f64>> = self
            .all_items
            .iter()
            .map(|row| {
                row.0[val_idx]
                    .to_string()
                    .split(',')
                    .map(|v| v.parse::<f64>().unwrap_or(0.0))
                    .collect()
            })
            .collect();
        let max = values.iter().flatten().fold(0.0_f64, |acc, &v| acc.max(v));

        for (row, values) in Arc::make_mut(&mut self.all_items).iter_mut().zip(values) {
            let mut text = String::new();
            let mut styled = StyledString::new();
            for v in values {
                if v <= 0.0 || max <= 0.0 {
                    text.push(' ');
                    styled.append_plain(" ");
                    continue;
                }
                let f = (v / max).sqrt();
                if no_color {
                    let band = ((f * HEATMAP_SHADES.len() as f64).ceil() as usize)
                        .clamp(1, HEATMAP_SHADES.len());
                    text.push(HEATMAP_SHADES[band - 1]);
                } else {
                    text.push(BAR_FILLED);
                    styled.append_styled(BAR_FILLED.to_string(), heat_color(f));
                }
            }
            row.0[hm_idx] = Field::String(text);
            if !no_color {
                row.3 = Some((hm_idx, styled));
            }
        }
    }
}
impl SQLQueryView {
    pub fn set_on_submit<F>(&mut self, cb: F)
    where
        F: Fn(&mut App, Vec<&'static str>, Row) + Send + Sync + 'static,
    {
        self.on_submit = Some(Arc::new(cb));
    }

    pub fn new(
        context: ContextArc,
        view_name: &str,
        sort_by: &'static str,
        columns: Vec<&'static str>,
        columns_to_compare: Vec<&'static str>,
        wide_columns: Vec<&'static str>,
        query: String,
    ) -> Result<OnEventView<Self>> {
        // Shared by the closures below; Arc<str> (not &'static str) so that
        // dialogs with per-filter names do not have to leak them.
        let view_name: Arc<str> = Arc::from(view_name);
        let delay = context.lock().unwrap().options.view.delay_interval;

        let query = Arc::new(Mutex::new(query));
        let event_owner = context.lock().unwrap().worker.event_owner();
        let update_callback_context = context.clone();

        let columns = parse_columns(&columns);

        // Convert column names to indices
        let columns_to_compare: Vec<usize> = columns_to_compare
            .iter()
            .map(|&col_name| {
                columns
                    .iter()
                    .position(|&c| c == col_name)
                    .unwrap_or_else(|| panic!("Column '{}' not found in columns list", col_name))
            })
            .collect();
        for col_name in &wide_columns {
            assert!(
                columns.contains(col_name),
                "Wide column '{}' not found in columns list",
                col_name
            );
        }

        let mut table = TableView::<Row, u8>::new();
        for (i, column) in columns.iter().enumerate() {
            if column.starts_with('_') {
                continue;
            }
            let min_width = column.len();

            // Wide columns expand to fill the remaining width, all others are
            // capped at a reasonable maximum.
            if wide_columns.contains(column) {
                table.add_column(i as u8, column.to_string(), |c| c.width_min(min_width));
            } else {
                let max_width = 20;
                table.add_column(i as u8, column.to_string(), |c| {
                    c.width_min_max(min_width, max_width)
                });
            }
        }
        let sort_by_column = columns
            .iter()
            .position(|c| *c == sort_by)
            .expect("sort_by column not found in columns");
        // The configured `order_by:` (by the shown column name) wins over the
        // view's default
        let configured = context.lock().unwrap().view_order_by(&view_name);
        let (sort_by_column, order) = configured
            .as_deref()
            .and_then(|text| {
                let order_by = OrderBy::parse(text)?;
                let column = columns
                    .iter()
                    .position(|c| *c == order_by.column && !c.starts_with('_'))?;
                Some((column, order_by.descending))
            })
            .map(|(column, descending)| {
                let order = if descending {
                    Ordering::Greater
                } else {
                    Ordering::Less
                };
                (column, order)
            })
            .unwrap_or_else(|| {
                if let Some(text) = &configured {
                    log::warn!(
                        "{}: order_by '{}' is not a shown column, ignored",
                        view_name,
                        text
                    );
                }
                (sort_by_column, Ordering::Greater)
            });
        table.sort_by(sort_by_column as u8, order);
        let on_sort_context = context.clone();
        let on_sort_view_name = view_name.clone();
        let on_sort_columns = columns.clone();
        table.set_on_sort(move |_app, column, order| {
            let order_by = OrderBy {
                column: on_sort_columns[column as usize],
                descending: order == Ordering::Greater,
            };
            on_sort_context
                .lock()
                .unwrap()
                .set_view_order_by(&on_sort_view_name, order_by.to_setting());
        });
        let on_submit_view_name = view_name.clone();
        table.set_on_submit(move |app: &mut App, _row, index| {
            if index.is_none() {
                return;
            }

            let Some((on_submit, columns, item)) = app.call_on_name(
                &on_submit_view_name,
                |view: &mut OnEventView<SQLQueryView>| {
                    let view = view.get_inner_mut();
                    let columns = view.columns.clone();
                    let item = view.table.borrow_item(index.unwrap()).unwrap();
                    return (view.on_submit.clone(), columns, item.clone());
                },
            ) else {
                return;
            };
            if let Some(on_submit) = on_submit {
                on_submit(app, columns, item);
            }
        });

        let bg_runner_cv = context.lock().unwrap().background_runner_cv.clone();
        let bg_runner_generation = context.lock().unwrap().background_runner_generation.clone();
        let mut bg_runner = BackgroundRunner::new(delay, bg_runner_cv, bg_runner_generation);

        let filter_seed = context
            .lock()
            .unwrap()
            .view_filter_seed(&view_name)
            .unwrap_or_default();
        let filter = Arc::new(Mutex::new(filter_seed.clone()));
        let ctx = context.lock().unwrap();
        let model = ctx.ui_sink.model(SQLQueryModel {
            table: table.table_model(),
            columns: columns.clone(),
            columns_to_compare,
            all_items: Arc::default(),
            map_keys: Arc::default(),
            filter: filter_seed,
            dirty: false,
            select: None,
            no_color: ctx.options.view.no_color,
            bar_columns: Vec::new(),
            color_scale: None,
            heatmap_column: None,
            value_units: Vec::new(),
            value_sources: Vec::new(),
        });
        drop(ctx);
        let sort = model.sender();
        table.bind_sort(move |col, order| {
            sort.send(SQLMessage::Sort(col, order));
        });
        let data = model.sender();
        let target = crate::interpreter::BlockTarget::new(view_name.clone(), move |block| {
            data.send(SQLMessage::Data(block));
        });
        let update_callback_query = query.clone();
        bg_runner.start(move |force: bool| {
            let query = update_callback_query.lock().unwrap().clone();
            update_callback_context.lock().unwrap().worker.send_owned(
                &event_owner,
                force,
                WorkerEvent::SQLQuery(target.clone(), query),
            );
        });
        let view = SQLQueryView {
            model,
            table,
            columns,
            on_submit: None,
            filter,
            map_keys: Arc::default(),
            query,
            pending_selection: None,
            bg_runner,
        };

        // Wrap with OnEventView to add '/' key binding for filtering: the
        // rows narrow while typing, Tab completes column/event names
        let event_view = OnEventView::new(view).on_event('/', move |app: &mut App| {
            let set_filter = |app: &mut App, view_name: &str, text: &str| {
                app.call_on_name(view_name, |v: &mut OnEventView<SQLQueryView>| {
                    v.get_inner_mut().set_filter(text);
                });
            };
            let initial = app
                .call_on_name(&view_name, |v: &mut OnEventView<SQLQueryView>| {
                    v.get_inner_mut().filter.lock().unwrap().clone()
                })
                .unwrap_or_default();
            let edit_view_name = view_name.clone();
            let on_edit = move |app: &mut App, text: &str| set_filter(app, &edit_view_name, text);
            let suggest_view_name = view_name.clone();
            let suggest = Arc::new(move |app: &mut App, text: &str, cursor: usize| {
                app.call_on_name(&suggest_view_name, |v: &mut OnEventView<SQLQueryView>| {
                    v.get_inner_mut().filter_suggestions(text, cursor)
                })
                .unwrap_or_default()
            });
            let submit_view_name = view_name.clone();
            let on_submit = move |app: &mut App, text: &str| {
                log::info!("Set filter to '{}'", text);
                set_filter(app, &submit_view_name, text);
                app.pop_layer();
            };
            show_bottom_prompt_with_suggestions(app, "/", initial, on_edit, suggest, on_submit);
        });

        return Ok(event_view);
    }
}

impl Drop for SQLQueryView {
    fn drop(&mut self) {
        self.table.retire_rows();
    }
}

impl Component for SQLQueryView {
    fn sync(&mut self) -> bool {
        let Some(snapshot) = self.model.take_changed() else {
            return false;
        };
        self.map_keys = snapshot.map_keys;
        self.table.set_snapshot(snapshot.table);
        if let Some((request, row)) = snapshot.selection
            && self.pending_selection.as_ref() == Some(&request)
        {
            self.table.set_selected_row(row);
            self.pending_selection = None;
            self.model.send(SQLMessage::Select(None));
        }
        true
    }

    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, focused: bool) {
        self.table.draw(canvas, area, focused);
    }

    fn refresh(&mut self) -> bool {
        self.bg_runner.schedule();
        true
    }

    fn required_size(&mut self, max: Size) -> Size {
        self.table.required_size(max)
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        self.table.on_event(event)
    }

    fn take_focus(&mut self) -> bool {
        self.table.take_focus()
    }

    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        f(&mut self.table);
    }

    fn focus_name(&mut self, name: &str) -> bool {
        self.table.focus_name(name)
    }
}

fn parse_columns(columns: &[&'static str]) -> Vec<&'static str> {
    let mut result = Vec::new();
    for column in columns.iter() {
        // NOTE: this is broken for "x AS `foo bar`"
        let column_name = column.split(' ').next_back().unwrap();
        result.push(column_name);
    }
    return result;
}
