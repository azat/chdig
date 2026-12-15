//
// Port of src/view/queries_view.rs onto the in-repo retained ratatui
// component framework (src/tui).
//

use anyhow::{Error, Result};
use chrono::{DateTime, Local, TimeDelta};
use ratatui::layout::{Rect, Size};
use size::{Base, SizeFormatter, Style as SizeStyle};
use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::common::RelativeDateTime;
use crate::interpreter::queries_filter::{self, Field as FilterField, Filter};
use crate::interpreter::{
    BackgroundRunner, ContextArc, Query, TextLogArguments, WorkerEvent,
    clickhouse::{Columns, QueriesFilter, TraceType},
    options::{ColumnEntry, OrderBy, ViewOptions},
};
use crate::interpreter::{
    PROFILE_EVENTS_PREFIX, ProfileEventUnit, SETTINGS_PREFIX, profile_event_unit,
};
use crate::model::{Model, ModelContext, ModelHandle, ModelMessage};
use crate::tui::app::App;
use crate::tui::clipboard;
use crate::tui::component::{Canvas, Component, DummyView, Nameable, NamedView, OnEventView};
use crate::tui::dialog::Dialog;
use crate::tui::event::{Event, EventResult};
use crate::tui::linear::LinearLayout;
use crate::tui::navigation::Navigation;
use crate::tui::prompt::show_bottom_prompt_with_suggestions;
use crate::tui::resize::{Resizable, SizeConstraint};
use crate::tui::style::{Color, Modifier, Style, StyledString};
use crate::tui::text::TextView;
use crate::tui::text_search::TextSearchView;
use crate::tui::views::query_view::QueryView;
use crate::tui::views::sql_query_view::{Row as QueryResultRow, SQLQueryView, Unit};
use crate::tui::views::table_view::{
    TableColumn, TableModel, TableRow, TableSnapshot, TableView, TableViewItem,
};
use crate::tui::views::text_log_view::TextLogView;
use crate::utils::intern;
use crate::utils::{edit_query, find_common_hostname_prefix_and_suffix, get_query};

// ClickHouse may flush some system.* tables after system.query_log, likely it is only a precision
// error, so 1 second should be enough.
const QUERY_TIME_DRIFT_BUFFER_SECONDS: i64 = 1;

// count() OVER (PARTITION BY initial_query_id)
type QueryKey = (String, String); // (query_id, host_name)

fn query_key(q: &Query) -> QueryKey {
    (q.query_id.clone(), q.host_name.clone())
}

// Both aggregates group by initial_query_id without host_name: the subqueries of a distributed
// query run on the other hosts. Only the is_initial_query=0 rows are folded in, so two runs that
// reuse one query_id on different hosts (both is_initial_query=1) do not absorb each other.
fn queries_count_subqueries(queries: &mut HashMap<QueryKey, Query>) {
    // <initial_query_id, count()> over the subqueries
    let mut subqueries = HashMap::<String, u64>::new();
    for v in queries.values() {
        if !v.is_initial_query {
            *subqueries.entry(v.initial_query_id.clone()).or_default() += 1;
        }
    }
    for v in queries.values_mut() {
        v.subqueries = 1 + subqueries.get(&v.initial_query_id).copied().unwrap_or(0);
    }
}
fn sum_map<K, V>(m1: &HashMap<K, V>, m2: &HashMap<K, V>) -> HashMap<K, V>
where
    K: std::hash::Hash + std::cmp::Eq + Clone,
    V: std::ops::AddAssign + Copy,
{
    let mut dst = m1.clone();
    for (k, v) in m2.iter() {
        if let Some(new_v) = dst.get_mut(k) {
            *new_v += *v;
        } else {
            dst.insert(k.clone(), *v);
        }
    }
    return dst;
}
// if(is_initial_query, (sumMap(ProfileEvents) OVER (PARTITION BY initial_query_id)), ProfileEvents)
fn queries_sum_profile_events(queries: &mut HashMap<QueryKey, Query>) {
    // <initial_query_id, sumMap(ProfileEvents)> over the subqueries
    // Arc entries: a query without subqueries (the common case) keeps its own
    // map, only groups that actually aggregate allocate a summed copy.
    let mut profile_events = HashMap::<String, Arc<HashMap<String, u64>>>::new();
    for v in queries.values() {
        if v.is_initial_query {
            continue;
        }
        if let Some(pe) = profile_events.get_mut(&v.initial_query_id) {
            *pe = Arc::new(sum_map(pe, &v.profile_events));
        } else {
            profile_events.insert(v.initial_query_id.clone(), Arc::clone(&v.profile_events));
        }
    }
    for v in queries.values_mut() {
        if v.is_initial_query
            && let Some(pe) = profile_events.get(&v.initial_query_id)
        {
            v.profile_events = Arc::new(sum_map(pe, &v.profile_events));
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum QueriesColumn {
    Selection,
    HostName,
    SubQueries,
    Cpu,
    IOWait,
    CPUWait,
    User,
    Threads,
    Memory,
    DiskIO,
    IO,
    NetIO,
    Elapsed,
    QueryEnd,
    QueryId,
    NormalizedQueryHash,
    IsCancelled,
    InitialUser,
    Database,
    LogComment,
    Exception,
    Query,
    /// `ProfileEvents.<Name>`: one profile event (interned name, the
    /// column ids are `Copy`)
    ProfileEvent(&'static str),
    /// `Settings.<name>`: one query setting
    Setting(&'static str),
}

/// Stable label for each user-configurable queries column. Matches the header
/// strings passed to `TableView::add_column` (unless the `columns:` entry
/// aliases the column) so the settings dialog can show exactly what the user
/// sees in the table (the dynamic columns use the bare event/setting name as
/// the header). `Selection` is excluded — it is toggled implicitly when the
/// user selects rows.
pub fn query_column_id(column: QueriesColumn) -> Option<String> {
    Some(
        match column {
            QueriesColumn::Selection => return None,
            QueriesColumn::ProfileEvent(name) => {
                return Some(format!("{}{}", PROFILE_EVENTS_PREFIX, name));
            }
            QueriesColumn::Setting(name) => return Some(format!("{}{}", SETTINGS_PREFIX, name)),
            QueriesColumn::HostName => "host",
            QueriesColumn::SubQueries => "Q#",
            QueriesColumn::Cpu => "cpu",
            QueriesColumn::IOWait => "io_wait",
            QueriesColumn::CPUWait => "cpu_wait",
            QueriesColumn::User => "user",
            QueriesColumn::Threads => "thr",
            QueriesColumn::Memory => "mem",
            QueriesColumn::DiskIO => "disk",
            QueriesColumn::IO => "io",
            QueriesColumn::NetIO => "net",
            QueriesColumn::Elapsed => "elapsed",
            QueriesColumn::QueryEnd => "end",
            QueriesColumn::QueryId => "query_id",
            QueriesColumn::NormalizedQueryHash => "qhash",
            QueriesColumn::IsCancelled => "cancel",
            QueriesColumn::InitialUser => "init_user",
            QueriesColumn::Database => "db",
            QueriesColumn::LogComment => "log_comment",
            QueriesColumn::Exception => "exception",
            QueriesColumn::Query => "query",
        }
        .to_string(),
    )
}

/// Formats a profile event by its name: byte counters as sizes, time
/// counters as seconds, anything else as a plain count. For a running query
/// `value` is the per-second rate, rendered in the same units (a percentage
/// is reserved for the cpu/io_wait/cpu_wait columns).
fn format_profile_event(name: &str, value: f64, running: bool) -> String {
    match profile_event_unit(name) {
        ProfileEventUnit::Time { per_second } => format!("{:.2}", value / per_second),
        ProfileEventUnit::Bytes => SizeFormatter::new()
            .with_base(Base::Base2)
            .with_style(SizeStyle::Abbreviated)
            .format(value as i64),
        ProfileEventUnit::Count if running => format!("{:.1}", value),
        ProfileEventUnit::Count => format!("{}", value as u64),
    }
}

/// All user-configurable queries columns, in their natural display order.
pub const AVAILABLE_QUERY_COLUMNS: &[QueriesColumn] = &[
    QueriesColumn::HostName,
    QueriesColumn::SubQueries,
    QueriesColumn::QueryId,
    QueriesColumn::NormalizedQueryHash,
    QueriesColumn::Cpu,
    QueriesColumn::IOWait,
    QueriesColumn::CPUWait,
    QueriesColumn::User,
    QueriesColumn::Threads,
    QueriesColumn::Memory,
    QueriesColumn::DiskIO,
    QueriesColumn::IO,
    QueriesColumn::NetIO,
    QueriesColumn::Elapsed,
    QueriesColumn::IsCancelled,
    QueriesColumn::InitialUser,
    QueriesColumn::Database,
    QueriesColumn::LogComment,
    QueriesColumn::Exception,
    QueriesColumn::Query,
    QueriesColumn::QueryEnd,
];

/// The configured entry (with its alias) of the column `label`.
fn column_entry<'a>(entries: &'a [String], label: &str) -> Option<&'a String> {
    entries
        .iter()
        .find(|entry| ColumnEntry::parse(entry).id == label)
}

/// The column `order_by:` names: a column id, or an alias from `entries`.
pub fn query_column_by_name(entries: &[String], name: &str) -> Option<QueriesColumn> {
    let id = entries
        .iter()
        .map(|entry| ColumnEntry::parse(entry))
        .find(|entry| entry.alias == Some(name))
        .map_or(name, |entry| entry.id);
    query_column_by_id(id)
}

pub fn query_column_by_id(label: &str) -> Option<QueriesColumn> {
    if let Some(name) = label.strip_prefix(PROFILE_EVENTS_PREFIX) {
        return (!name.is_empty()).then(|| QueriesColumn::ProfileEvent(intern(name)));
    }
    if let Some(name) = label.strip_prefix(SETTINGS_PREFIX) {
        return (!name.is_empty()).then(|| QueriesColumn::Setting(intern(name)));
    }
    AVAILABLE_QUERY_COLUMNS
        .iter()
        .copied()
        .find(|c| query_column_id(*c).as_deref() == Some(label))
}

/// All configurable columns: the visible ones first, in their configured
/// (display) order, then the hidden ones in the natural order.
pub fn ordered_query_columns(query_columns: &[String]) -> Vec<QueriesColumn> {
    let mut columns: Vec<QueriesColumn> = query_columns
        .iter()
        .filter_map(|entry| query_column_by_id(ColumnEntry::parse(entry).id))
        .collect();
    for &col in AVAILABLE_QUERY_COLUMNS {
        if !columns.contains(&col) {
            columns.push(col);
        }
    }
    columns
}

/// The new `query_columns` after the table's columns were reordered to
/// `order`: configured columns that this table does not show (e.g. "end"
/// outside the last queries view, "host" outside the cluster mode) keep
/// their place relative to their configured neighbours. The entries are taken
/// from `current` (their aliases are kept).
fn reordered_query_columns(current: &[String], order: &[QueriesColumn]) -> Vec<String> {
    let mut result: Vec<String> = order
        .iter()
        .filter_map(|c| query_column_id(*c))
        .map(|label| column_entry(current, &label).cloned().unwrap_or(label))
        .collect();
    for (i, label) in current.iter().enumerate() {
        if result.contains(label) {
            continue;
        }
        let after = current[..i]
            .iter()
            .rev()
            .find_map(|prev| result.iter().position(|r| r == prev));
        match after {
            Some(pos) => result.insert(pos + 1, label.clone()),
            None => result.insert(0, label.clone()),
        }
    }
    result
}

/// Non-capturing closures coerce to `fn` pointers, so this stays a `const` slice.
pub type ColumnWidth = fn(TableColumn<QueriesColumn>) -> TableColumn<QueriesColumn>;

/// Main queries-view columns, in display order, paired with their width policy.
/// Excludes columns that have non-trivial placement: `HostName`/`SubQueries`
/// are prepended at index 0, `Selection` is toggled dynamically.
#[rustfmt::skip]
pub const QUERY_COLUMNS_WIDTH: &[(QueriesColumn, ColumnWidth)] = &[
    (QueriesColumn::QueryId,     |c| c.width_min_max(8, 16)),
    (QueriesColumn::NormalizedQueryHash, |c| c.width_min_max(5, 20)),
    (QueriesColumn::Cpu,         |c| c.width_min_max(3, 8)),
    (QueriesColumn::IOWait,      |c| c.width_min_max(7, 11)),
    (QueriesColumn::CPUWait,     |c| c.width_min_max(8, 12)),
    (QueriesColumn::User,        |c| c.width_min_max(4, 12)),
    (QueriesColumn::Threads,     |c| c.width_min_max(3, 6)),
    (QueriesColumn::Memory,      |c| c.width_min_max(3, 8)),
    (QueriesColumn::DiskIO,      |c| c.width_min_max(4, 8)),
    (QueriesColumn::IO,          |c| c.width_min_max(2, 8)),
    (QueriesColumn::NetIO,       |c| c.width_min_max(3, 8)),
    (QueriesColumn::Elapsed,     |c| c.width_min_max(7, 11)),
    (QueriesColumn::IsCancelled, |c| c.width_min_max(1, 6)),
    (QueriesColumn::InitialUser, |c| c.width_min_max(4, 16)),
    (QueriesColumn::Database,    |c| c.width_min_max(2, 16)),
    (QueriesColumn::LogComment,  |c| c.width_min_max(8, 32)),
    (QueriesColumn::Exception,   |c| c.width_min_max(8, 40)),
    (QueriesColumn::Query,       |c| c.width_min(20)),
    (QueriesColumn::QueryEnd,    |c| c.width_min_max(19, 25)),
];

impl PartialEq<Query> for Query {
    fn eq(&self, other: &Self) -> bool {
        return self.query_id == other.query_id && self.host_name == other.host_name;
    }
}

/// Projection-specific fields live here so filtering, selecting and changing
/// hostname prefixes never copy the SQL text, settings or profile events.
#[derive(Clone)]
struct QueryRow {
    query: Arc<Query>,
    display_host_name: Option<String>,
    selection: bool,
}

impl std::ops::Deref for QueryRow {
    type Target = Query;
    fn deref(&self) -> &Query {
        &self.query
    }
}

impl TableViewItem<QueriesColumn> for QueryRow {
    fn to_column(&self, column: QueriesColumn) -> String {
        let formatter = SizeFormatter::new()
            .with_base(Base::Base2)
            .with_style(SizeStyle::Abbreviated);

        match column {
            QueriesColumn::Selection => {
                if self.selection {
                    "x".to_string()
                } else {
                    " ".to_string()
                }
            }
            QueriesColumn::HostName => self
                .display_host_name
                .as_deref()
                .unwrap_or(&self.host_name)
                .to_string(),
            QueriesColumn::SubQueries => {
                if self.is_initial_query {
                    return self.subqueries.to_string();
                } else {
                    return 1.to_string();
                }
            }
            QueriesColumn::Cpu => format!("{:.1} %", self.cpu()),
            QueriesColumn::IOWait => format!("{:.1} %", self.io_wait()),
            QueriesColumn::CPUWait => format!("{:.1} %", self.cpu_wait()),
            QueriesColumn::User => self.user.clone(),
            QueriesColumn::Threads => self.threads.to_string(),
            QueriesColumn::Memory => formatter.format(self.memory),
            QueriesColumn::DiskIO => formatter.format(self.disk_io() as i64),
            QueriesColumn::IO => formatter.format(self.io() as i64),
            QueriesColumn::NetIO => formatter.format(self.net_io() as i64),
            QueriesColumn::Elapsed => format!("{:.2}", self.elapsed),
            QueriesColumn::QueryEnd => format!("{}", self.query_end_time_microseconds),
            QueriesColumn::QueryId => {
                if self.subqueries > 1 && self.is_initial_query {
                    return format!("-> {}", self.query_id);
                } else {
                    return self.query_id.clone();
                }
            }
            QueriesColumn::NormalizedQueryHash => self.normalized_query_hash.to_string(),
            QueriesColumn::IsCancelled => {
                if self.is_cancelled {
                    "x".to_string()
                } else {
                    " ".to_string()
                }
            }
            QueriesColumn::InitialUser => self.initial_user.clone(),
            QueriesColumn::Database => self.current_database.clone(),
            QueriesColumn::LogComment => self
                .settings
                .get("log_comment")
                .cloned()
                .unwrap_or_default(),
            QueriesColumn::Exception => self.exception.replace('\n', " "),
            QueriesColumn::Query => self.normalized_query.clone(),
            QueriesColumn::ProfileEvent(name) => {
                format_profile_event(name, self.profile_event(name), self.running)
            }
            QueriesColumn::Setting(name) => self.settings.get(name).cloned().unwrap_or_default(),
        }
    }

    fn cmp(&self, other: &Self, column: QueriesColumn) -> Ordering
    where
        Self: Sized,
    {
        match column {
            QueriesColumn::Selection => self.selection.cmp(&other.selection),
            QueriesColumn::HostName => self.host_name.cmp(&other.host_name),
            QueriesColumn::SubQueries => self.subqueries.cmp(&other.subqueries),
            QueriesColumn::Cpu => self.cpu().total_cmp(&other.cpu()),
            QueriesColumn::IOWait => self.io_wait().total_cmp(&other.io_wait()),
            QueriesColumn::CPUWait => self.cpu_wait().total_cmp(&other.cpu_wait()),
            QueriesColumn::User => self.user.cmp(&other.user),
            QueriesColumn::Threads => self.threads.cmp(&other.threads),
            QueriesColumn::Memory => self.memory.cmp(&other.memory),
            QueriesColumn::DiskIO => self.disk_io().total_cmp(&other.disk_io()),
            QueriesColumn::IO => self.io().total_cmp(&other.io()),
            QueriesColumn::NetIO => self.net_io().total_cmp(&other.net_io()),
            QueriesColumn::Elapsed => self.elapsed.total_cmp(&other.elapsed),
            QueriesColumn::QueryEnd => self
                .query_end_time_microseconds
                .cmp(&other.query_end_time_microseconds),
            QueriesColumn::QueryId => self.query_id.cmp(&other.query_id),
            QueriesColumn::NormalizedQueryHash => {
                self.normalized_query_hash.cmp(&other.normalized_query_hash)
            }
            QueriesColumn::IsCancelled => self.is_cancelled.cmp(&other.is_cancelled),
            QueriesColumn::InitialUser => self.initial_user.cmp(&other.initial_user),
            QueriesColumn::Database => self.current_database.cmp(&other.current_database),
            QueriesColumn::LogComment => self
                .settings
                .get("log_comment")
                .cmp(&other.settings.get("log_comment")),
            QueriesColumn::Exception => self.exception.cmp(&other.exception),
            QueriesColumn::Query => self.normalized_query.cmp(&other.normalized_query),
            QueriesColumn::ProfileEvent(name) => self
                .profile_event(name)
                .total_cmp(&other.profile_event(name)),
            QueriesColumn::Setting(name) => self.settings.get(name).cmp(&other.settings.get(name)),
        }
    }

    fn to_column_styled(&self, column: QueriesColumn) -> StyledString {
        let text = self.to_column(column);
        // Cancelled is exception_code = 394 — keep it as the more specific case so
        // it stays yellow rather than blending into the generic red exception row.
        let color = if self.is_cancelled {
            Some(Color::Yellow)
        } else if !self.exception.is_empty() {
            Some(Color::Red)
        } else {
            None
        };
        if color.is_none() && !self.is_new {
            return StyledString::plain(text);
        }
        let mut style = Style::default();
        if let Some(color) = color {
            style = style.fg(color);
        }
        if self.is_new {
            style = style.add_modifier(Modifier::BOLD);
        }
        StyledString::styled(text, style)
    }
}

impl TableRow for QueryRow {
    type Key = QueryKey;
    fn key(&self) -> QueryKey {
        query_key(self)
    }
}

enum QueriesMessage {
    Data(Columns),
    Filter(Filter, Option<String>),
    Sort(QueriesColumn, Ordering),
    Selection(Arc<HashSet<QueryKey>>),
}

impl ModelMessage for QueriesMessage {
    type Key = std::mem::Discriminant<Self>;
    fn key(&self) -> Option<Self::Key> {
        Some(std::mem::discriminant(self))
    }
}

type QuerySet = Arc<HashMap<QueryKey, Arc<Query>>>;

struct QueriesModel {
    table: TableModel<QueriesColumn>,
    items: QuerySet,
    rows: Option<Arc<Vec<QueryRow>>>,
    loaded: bool,
    query_id: Option<String>,
    selected: Arc<HashSet<QueryKey>>,
    options: ViewOptions,
    is_system_processes: bool,
    parsed_filter: Filter,
}

struct QueriesSnapshot {
    table: TableSnapshot<QueryRow, QueriesColumn>,
    // Actions on distributed queries need the hidden shards as well.
    items: QuerySet,
}

impl Model for QueriesModel {
    type Message = QueriesMessage;
    type Snapshot = QueriesSnapshot;
    fn update(&mut self, message: QueriesMessage, ctx: &ModelContext<'_>) -> Result<()> {
        match message {
            QueriesMessage::Data(block) => self.decode(block, ctx)?,
            QueriesMessage::Filter(filter, id) => {
                self.parsed_filter = filter;
                self.query_id = id;
            }
            QueriesMessage::Selection(selected) => self.selected = selected,
            QueriesMessage::Sort(col, order) => {
                self.table.order = Some((col, order));
                return Ok(());
            }
        }
        self.rows = None;
        Ok(())
    }
    fn snapshot(&mut self, ctx: &ModelContext<'_>) -> Result<QueriesSnapshot> {
        let rows = match &self.rows {
            Some(rows) => rows.clone(),
            None => {
                let rows = Arc::new(self.visible_queries(ctx)?);
                self.rows = Some(rows.clone());
                rows
            }
        };
        Ok(QueriesSnapshot {
            table: self.table.snapshot(rows, |_| true, ctx)?,
            items: self.items.clone(),
        })
    }
}

pub struct QueriesView {
    context: ContextArc,
    model: ModelHandle<QueriesModel>,
    table: TableView<QueryRow, QueriesColumn>,
    items: QuerySet,
    // For show only specific query
    query_id: Option<String>,
    // For multi selection
    selected_query_ids: HashSet<QueryKey>,
    has_selection_column: bool,
    // Is this running processes, or queries from system.query_log?
    is_system_processes: bool,
    // Used to filter queries: the text (shared with the settings dialog and
    // the refresh callback, which translates it to SQL) and its parsed form
    // applied to the loaded rows
    filter: Arc<Mutex<String>>,
    // Number of queries to render
    limit: Arc<Mutex<u64>>,
    view_name: Arc<str>,

    #[allow(unused)]
    bg_runner: BackgroundRunner,
}

#[derive(Debug, Clone)]
pub enum Type {
    ProcessList,
    SlowQueryLog,
    LastQueryLog,
}

impl QueriesModel {
    fn decode(&mut self, processes: Columns, ctx: &ModelContext<'_>) -> Result<()> {
        let mut items = HashMap::with_capacity(processes.row_count());

        for i in 0..processes.row_count() {
            if i % 256 == 0 {
                ctx.check()?;
            }
            let mut query = Query::from_clickhouse_block(&processes, i, self.is_system_processes)?;

            let key = query_key(&query);
            if let Some(prev_item) = self.items.get(&key) {
                query.prev_elapsed = Some(prev_item.elapsed);
                query.prev_profile_events = Some(prev_item.profile_events.clone());
            } else if self.loaded {
                query.is_new = true;
            }

            items.insert(key, query);
        }

        queries_count_subqueries(&mut items);
        if !self.options.no_subqueries {
            queries_sum_profile_events(&mut items);
        }

        self.items = Arc::new(
            items
                .into_iter()
                .map(|(key, query)| (key, Arc::new(query)))
                .collect(),
        );
        self.loaded = true;

        return Ok(());
    }

    fn visible_queries(&self, ctx: &ModelContext<'_>) -> Result<Vec<QueryRow>> {
        let project = |key: &QueryKey, query: &Arc<Query>| QueryRow {
            query: query.clone(),
            selection: self.selected.contains(key),
            display_host_name: None,
        };
        let mut items = Vec::new();
        if let Some(query_id) = &self.query_id {
            for (i, (key, query)) in self.items.iter().enumerate() {
                if i % 256 == 0 {
                    ctx.check()?;
                }
                if query.initial_query_id == *query_id {
                    items.push(project(key, query));
                }
            }
        } else {
            let mut query_ids = HashSet::new();
            for query in self.items.values() {
                query_ids.insert(&query.query_id);
            }

            for (i, (key, query)) in self.items.iter().enumerate() {
                if i % 256 == 0 {
                    ctx.check()?;
                }
                if self.options.group_by {
                    // In case of grouping, do not show initial queries if they have initial query.
                    if !query.is_initial_query && query_ids.contains(&query.initial_query_id) {
                        continue;
                    }
                }
                // The server applies the same filter, this narrows the rows
                // loaded before the filter changed (instantly while typing)
                if !self.parsed_filter.matches(query) {
                    continue;
                }
                items.push(project(key, query));
            }
        }

        // Compute stripped hostname for display (to_column uses display_host_name)
        if !self.options.no_strip_hostname_suffix && items.len() > 1 {
            let (common_prefix, common_suffix) =
                find_common_hostname_prefix_and_suffix(items.iter().map(|q| q.host_name.as_str()));

            if !common_prefix.is_empty() || !common_suffix.is_empty() {
                for item in &mut items {
                    let mut hostname = item.host_name.as_str();

                    if !common_prefix.is_empty()
                        && let Some(stripped) = hostname.strip_prefix(&common_prefix)
                    {
                        hostname = stripped;
                    }

                    if !common_suffix.is_empty()
                        && let Some(stripped) = hostname.strip_suffix(&common_suffix)
                    {
                        hostname = stripped;
                    }

                    item.display_host_name = Some(hostname.to_string());
                }
            }
        }

        Ok(items)
    }
}

impl QueriesView {
    fn sync_selection(&mut self) {
        self.model.send(QueriesMessage::Selection(Arc::new(
            self.selected_query_ids.clone(),
        )));
        if self.selected_query_ids.is_empty() {
            if self.has_selection_column {
                self.table.remove_column(0);
                self.has_selection_column = false;
            }
            return;
        }
        if !self.has_selection_column {
            self.table
                .insert_column(0, QueriesColumn::Selection, "v", |c| c.width(1));
            self.has_selection_column = true;
        }
    }

    fn show_flamegraph(&mut self, trace_type: Option<TraceType>) -> Result<()> {
        let (query_ids, min_query_start_microseconds, max_query_end_microseconds) =
            self.get_query_ids()?;
        let mut context_locked = self.context.lock().unwrap();
        if let Some(trace_type) = trace_type {
            context_locked.worker.send(
                true,
                WorkerEvent::QueryFlameGraph(
                    trace_type,
                    min_query_start_microseconds,
                    max_query_end_microseconds,
                    query_ids,
                ),
            );
        } else {
            context_locked.worker.send(
                true,
                WorkerEvent::LiveQueryFlameGraph(Some(query_ids), None),
            );
        }

        return Ok(());
    }

    fn show_flamegraph_diff(&mut self, trace_type: TraceType) -> Result<()> {
        let (groups, min_query_start_microseconds, max_query_end_microseconds) =
            self.get_query_id_groups()?;
        if groups.len() != 2 {
            return Err(Error::msg(format!(
                "Flamegraph diff requires exactly 2 queries selected with <Space>, got {}",
                groups.len()
            )));
        }
        let mut groups_iter = groups.into_iter();
        let query_ids_a = groups_iter.next().unwrap();
        let query_ids_b = groups_iter.next().unwrap();
        let mut context_locked = self.context.lock().unwrap();
        context_locked.worker.send(
            true,
            WorkerEvent::QueryFlameGraphDiff(
                trace_type,
                min_query_start_microseconds,
                max_query_end_microseconds,
                query_ids_a,
                query_ids_b,
            ),
        );

        return Ok(());
    }

    fn get_selected_query(&self) -> Result<Query> {
        let item_index = self.table.item().ok_or(Error::msg("No query selected"))?;
        let item = self
            .table
            .borrow_item(item_index)
            .ok_or(Error::msg("No such row anymore"))?;
        return Ok(item.query.as_ref().clone());
    }

    fn get_query_ids(&self) -> Result<(Vec<String>, DateTime<Local>, Option<DateTime<Local>>)> {
        let selected_query = self.get_selected_query()?;
        let current_query_id = selected_query.query_id.clone();
        let mut min_query_start_microseconds = selected_query.query_start_time_microseconds;
        let mut max_query_end_microseconds = Option::<DateTime<Local>>::None;

        let mut query_ids = Vec::new();

        // In case of multi selection ignore current row, but otherwise current query_id should be
        // added since it may not be contained in self.items already.
        if self.selected_query_ids.is_empty() {
            query_ids.push(current_query_id.clone());
        }

        if !self.selected_query_ids.is_empty() {
            for q in self.items.values() {
                // NOTE: we have to look at both here, since selected_query_ids contains
                // (query_id, host_name) not (initial_query_id, host_name), while we are
                // curious about both
                let key = query_key(q);
                let initial_key = (q.initial_query_id.clone(), q.host_name.clone());
                if self.selected_query_ids.contains(&initial_key)
                    || self.selected_query_ids.contains(&key)
                {
                    query_ids.push(q.query_id.clone());
                }
            }
        } else {
            for q in self.items.values() {
                if q.initial_query_id == current_query_id {
                    query_ids.push(q.query_id.clone());
                }
            }
        }

        // Update min_query_start_microseconds/max_query_end_microseconds
        {
            let query_ids_set = HashSet::<&String>::from_iter(query_ids.iter());
            for q in self.items.values() {
                if !query_ids_set.contains(&q.query_id) {
                    continue;
                }
                if q.query_start_time_microseconds < min_query_start_microseconds {
                    min_query_start_microseconds = q.query_start_time_microseconds;
                }
                if !self.is_system_processes {
                    if let Some(max) = max_query_end_microseconds {
                        if q.query_end_time_microseconds > max {
                            max_query_end_microseconds = Some(q.query_end_time_microseconds);
                        }
                    } else {
                        max_query_end_microseconds = Some(q.query_end_time_microseconds);
                    }
                }
            }
        }

        return Ok((
            query_ids,
            min_query_start_microseconds,
            max_query_end_microseconds,
        ));
    }

    /// Group selected queries by their initial_query_id so each logical distributed
    /// query becomes a single group of constituent query_ids. Preserves the selection
    /// order: the group whose initial_query_id first appears among the selected rows
    /// comes first.
    fn get_query_id_groups(
        &self,
    ) -> Result<(Vec<Vec<String>>, DateTime<Local>, Option<DateTime<Local>>)> {
        if self.selected_query_ids.len() < 2 {
            return Err(Error::msg(
                "Select at least 2 queries with <Space> to diff their flamegraphs",
            ));
        }

        // Dedup initial_query_ids for the selected rows, keeping insertion order so the
        // diff is deterministic (first-selected is "before", next "after").
        let mut initial_query_ids: Vec<String> = Vec::new();
        for q in self.items.values() {
            let key = query_key(q);
            let initial_key = (q.initial_query_id.clone(), q.host_name.clone());
            if (self.selected_query_ids.contains(&initial_key)
                || self.selected_query_ids.contains(&key))
                && !initial_query_ids.contains(&q.initial_query_id)
            {
                initial_query_ids.push(q.initial_query_id.clone());
            }
        }

        let mut min_start: Option<DateTime<Local>> = None;
        let mut max_end: Option<DateTime<Local>> = None;
        let mut groups: Vec<Vec<String>> = Vec::with_capacity(initial_query_ids.len());
        for iqid in &initial_query_ids {
            let mut group = Vec::new();
            for q in self.items.values() {
                if &q.initial_query_id != iqid {
                    continue;
                }
                group.push(q.query_id.clone());
                min_start = Some(match min_start {
                    Some(cur) => cur.min(q.query_start_time_microseconds),
                    None => q.query_start_time_microseconds,
                });
                if !self.is_system_processes {
                    max_end = Some(match max_end {
                        Some(cur) => cur.max(q.query_end_time_microseconds),
                        None => q.query_end_time_microseconds,
                    });
                }
            }
            if !group.is_empty() {
                groups.push(group);
            }
        }

        let min_start = min_start.ok_or_else(|| Error::msg("No queries matched selection"))?;
        return Ok((groups, min_start, max_end));
    }

    pub fn update_limit(&mut self, is_sub: bool) {
        let new_limit = if is_sub {
            self.limit.clone().lock().unwrap().saturating_sub(20)
        } else {
            self.limit.clone().lock().unwrap().saturating_add(20)
        };
        *self.limit.clone().lock().unwrap() = new_limit;
        log::debug!("Set limit to {}", new_limit);
    }

    fn action_show_query_logs(&mut self) -> Result<Option<EventResult>> {
        let (query_ids, min_query_start_microseconds, max_query_end_microseconds) =
            self.get_query_ids()?;
        let context_copy = self.context.clone();
        self.context
            .lock()
            .unwrap()
            .ui_sink
            .send(Box::new(move |app: &mut App| {
                app.present_logs(
                    "query_log",
                    "Logs:",
                    NamedView::new(
                        "query_log",
                        TextLogView::new(
                            "query_log",
                            context_copy,
                            TextLogArguments {
                                query_ids_subquery: None,
                                query_ids: Some(query_ids),
                                logger_names: None,
                                hostname: None,
                                message_filter: None,
                                max_level: None,
                                limit: None,
                                start: min_query_start_microseconds,
                                end: RelativeDateTime::from(max_query_end_microseconds),
                            },
                        ),
                    ),
                );
            }))
            .unwrap();
        Ok(Some(EventResult::consumed()))
    }

    fn action_show_flamegraph(
        &mut self,
        trace_type: Option<TraceType>,
    ) -> Result<Option<EventResult>> {
        self.show_flamegraph(trace_type)?;
        Ok(Some(EventResult::consumed()))
    }

    fn action_show_flamegraph_diff(
        &mut self,
        trace_type: TraceType,
    ) -> Result<Option<EventResult>> {
        self.show_flamegraph_diff(trace_type)?;
        Ok(Some(EventResult::consumed()))
    }

    fn action_query_profile_events(&mut self) -> Result<Option<EventResult>> {
        // Check if multiple queries are selected
        if self.selected_query_ids.len() > 1 {
            // Get the queries for diff view
            let queries: Vec<Query> = self
                .items
                .values()
                .filter(|q| self.selected_query_ids.contains(&query_key(q)))
                .map(|q| q.as_ref().clone())
                .collect();

            if queries.is_empty() {
                return Err(Error::msg("No queries selected"));
            }

            self.context
                .lock()
                .unwrap()
                .ui_sink
                .send(Box::new(move |app: &mut App| {
                    app.add_layer(
                        Dialog::around(
                            QueryView::new_diff(queries, "process")
                                .resized(SizeConstraint::AtLeast(120), SizeConstraint::AtLeast(35)),
                        )
                        .title("Profile Events Diff"),
                    );
                }))
                .unwrap();
        } else {
            let selected_query = self.get_selected_query()?;
            let context = self.context.clone();
            self.context
                .lock()
                .unwrap()
                .ui_sink
                .send(Box::new(move |app: &mut App| {
                    app.add_layer(
                        Dialog::around(
                            QueryView::new(selected_query, "process", &context)
                                .resized(SizeConstraint::AtLeast(120), SizeConstraint::AtLeast(35)),
                        )
                        .title("Profile Events"),
                    );
                }))
                .unwrap();
        }
        Ok(Some(EventResult::consumed()))
    }

    fn action_query_details(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        Ok(Some(EventResult::with_cb_once(move |app: &mut App| {
            app.add_layer(Dialog::info(selected_query.to_string()).title("Details"));
        })))
    }

    fn action_edit_query_and_execute(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();
        let database = selected_query.current_database.clone();
        let settings = selected_query.settings.clone();
        let mut context_locked = self.context.lock().unwrap();

        let query = edit_query(&query, &settings)?;
        context_locked
            .worker
            .send(true, WorkerEvent::ExecuteQuery(database, query));

        Ok(Some(EventResult::with_cb_once(|app: &mut App| {
            app.complete_clear()
        })))
    }

    fn action_show_query(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let sink = self.context.lock().unwrap().ui_sink.clone();
        crate::model::background(move || {
            let query = get_query(&selected_query.original_query, &selected_query.settings);
            let query = format!("USE {};\n{}", selected_query.current_database, query);
            let query = crate::tui::highlight_sql(&query);
            let _ = sink.send(Box::new(move |app: &mut App| {
                app.add_layer(
                    Dialog::around(TextSearchView::new("show_query", query))
                        .title("Query (/ ? n N to search)"),
                );
            }));
        });

        Ok(Some(EventResult::consumed()))
    }

    fn action_copy_query(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();

        if let Err(e) = clipboard::set_text(&query) {
            return Ok(Some(EventResult::with_cb_once(move |app: &mut App| {
                app.add_layer(Dialog::info(format!("Failed to copy to clipboard: {}", e)));
            })));
        }

        Ok(Some(EventResult::consumed()))
    }

    fn action_explain_syntax(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();
        let database = selected_query.current_database.clone();
        let settings = selected_query.settings.clone();
        let mut context_locked = self.context.lock().unwrap();
        context_locked
            .worker
            .send(true, WorkerEvent::ExplainSyntax(database, query, settings));
        Ok(Some(EventResult::consumed()))
    }

    fn action_explain_plan(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();
        let database = selected_query.current_database.clone();
        let mut context_locked = self.context.lock().unwrap();
        context_locked
            .worker
            .send(true, WorkerEvent::ExplainPlan(database, query));
        Ok(Some(EventResult::consumed()))
    }

    fn action_explain_pipeline(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();
        let database = selected_query.current_database.clone();
        let mut context_locked = self.context.lock().unwrap();
        context_locked
            .worker
            .send(true, WorkerEvent::ExplainPipeline(database, query));
        Ok(Some(EventResult::consumed()))
    }

    fn action_select(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let key = query_key(&selected_query);

        if self.selected_query_ids.contains(&key) {
            self.selected_query_ids.remove(&key);
        } else {
            self.selected_query_ids.insert(key);
        }
        self.sync_selection();

        Ok(Some(EventResult::consumed()))
    }

    fn action_select_all(&mut self) -> Result<Option<EventResult>> {
        let keys: Vec<QueryKey> = self
            .table
            .borrow_items()
            .iter()
            .map(TableRow::key)
            .collect();

        // Toggle: if all visible rows are already selected, deselect them
        if !keys.is_empty() && keys.iter().all(|k| self.selected_query_ids.contains(k)) {
            for key in &keys {
                self.selected_query_ids.remove(key);
            }
        } else {
            self.selected_query_ids.extend(keys);
        }
        self.sync_selection();

        Ok(Some(EventResult::consumed()))
    }

    fn action_show_all_queries(&mut self) -> Result<Option<EventResult>> {
        self.query_id = None;
        self.set_filter("");
        Ok(Some(EventResult::consumed()))
    }

    /// Applies the '/'-filter text: to the loaded rows right away, and to the
    /// server side with a refresh (rows beyond the LIMIT that match).
    pub fn set_filter(&mut self, text: &str) {
        let parsed = Filter::parse(text);
        let changed = {
            let mut current = self.filter.lock().unwrap();
            let changed = *current != text;
            *current = text.to_string();
            changed
        };
        self.model
            .send(QueriesMessage::Filter(parsed, self.query_id.clone()));
        if changed {
            log::info!("Set filter to '{}'", text);
            self.bg_runner.schedule();
        }
    }

    pub fn filter_text(&self) -> String {
        self.filter.lock().unwrap().clone()
    }

    /// Column labels of the profile events and settings seen in the loaded
    /// rows (the candidates for extra columns), sorted.
    pub fn column_candidates(&self) -> Vec<String> {
        let mut labels = BTreeSet::new();
        for query in self.items.values() {
            labels.extend(
                query
                    .profile_events
                    .keys()
                    .map(|name| format!("{}{}", PROFILE_EVENTS_PREFIX, name)),
            );
            labels.extend(
                query
                    .settings
                    .keys()
                    .map(|name| format!("{}{}", SETTINGS_PREFIX, name)),
            );
        }
        labels.into_iter().collect()
    }

    /// Values of a string filter field among the loaded rows, most frequent
    /// first (the completion candidates).
    pub fn filter_values(&self, field: FilterField) -> Vec<String> {
        const KINDS: &[&str] = &[
            "Select",
            "Insert",
            "Create",
            "Drop",
            "Alter",
            "Rename",
            "System",
            "Show",
            "Describe",
            "Explain",
            "Use",
            "Set",
            "KillQuery",
            "Optimize",
            "Truncate",
            "Detach",
            "Attach",
            "Grant",
            "Revoke",
            "Backup",
            "Restore",
            "Undrop",
        ];
        if field == FilterField::Kind {
            return KINDS.iter().map(|k| k.to_string()).collect();
        }
        if field == FilterField::PROFILE_EVENT_NAMES || field == FilterField::SETTING_NAMES {
            let mut names = BTreeSet::new();
            for query in self.items.values() {
                if field == FilterField::PROFILE_EVENT_NAMES {
                    names.extend(query.profile_events.keys().cloned());
                } else {
                    names.extend(query.settings.keys().cloned());
                }
            }
            return names.into_iter().collect();
        }
        let mut counts = HashMap::<String, usize>::new();
        for query in self.items.values() {
            let value = match field {
                FilterField::Setting(name) => query.settings.get(name).cloned().unwrap_or_default(),
                FilterField::User => query.user.clone(),
                FilterField::InitialUser => query.initial_user.clone(),
                FilterField::Host => query.host_name.clone(),
                FilterField::Database => query.current_database.clone(),
                FilterField::QueryId => query.query_id.clone(),
                FilterField::InitialQueryId => query.initial_query_id.clone(),
                FilterField::Hash => query.normalized_query_hash.to_string(),
                FilterField::LogComment => query
                    .settings
                    .get("log_comment")
                    .cloned()
                    .unwrap_or_default(),
                _ => return Vec::new(),
            };
            if !value.is_empty() {
                *counts.entry(value).or_default() += 1;
            }
        }
        let mut values: Vec<(String, usize)> = counts.into_iter().collect();
        values.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        values.into_iter().map(|(v, _)| v).collect()
    }

    fn action_show_queries_on_shards(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query_id = selected_query.query_id.clone();

        self.query_id = Some(query_id);
        self.model.send(QueriesMessage::Filter(
            Filter::parse(&self.filter.lock().unwrap()),
            self.query_id.clone(),
        ));

        Ok(Some(EventResult::consumed()))
    }

    fn action_explain_indexes(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();
        let database = selected_query.current_database.clone();
        let mut context_locked = self.context.lock().unwrap();
        context_locked
            .worker
            .send(true, WorkerEvent::ExplainPlanIndexes(database, query));
        Ok(Some(EventResult::consumed()))
    }

    fn action_explain_pipeline_graph(&mut self) -> Result<Option<EventResult>> {
        let selected_query = self.get_selected_query()?;
        let query = selected_query.original_query.clone();
        let database = selected_query.current_database.clone();
        let mut context_locked = self.context.lock().unwrap();
        context_locked.worker.send(
            true,
            WorkerEvent::ExplainPipelineShareGraph(database, query),
        );
        Ok(Some(EventResult::consumed()))
    }

    fn action_kill_query(&mut self) -> Result<Option<EventResult>> {
        // The <Space> selection when there is one, else the current row (the
        // selected keys are (query_id, host), so one id per query_id).
        let query_ids: Vec<String> = if self.selected_query_ids.is_empty() {
            vec![self.get_selected_query()?.query_id.clone()]
        } else {
            self.selected_query_ids
                .iter()
                .map(|(query_id, _)| query_id.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        };
        let title = if query_ids.len() == 1 {
            format!(
                "Are you sure you want to KILL QUERY with query_id = {}",
                query_ids[0]
            )
        } else {
            format!("Are you sure you want to KILL {} queries", query_ids.len())
        };
        let context_copy = self.context.clone();
        self.context
            .lock()
            .unwrap()
            .ui_sink
            .send(Box::new(move |app: &mut App| {
                let dialog = if query_ids.len() == 1 {
                    Dialog::new()
                } else {
                    Dialog::text(query_ids.join("\n"))
                };
                app.add_layer(
                    dialog
                        .title(title)
                        .button("Yes, I'm sure", move |app| {
                            context_copy
                                .lock()
                                .unwrap()
                                .worker
                                .send(true, WorkerEvent::KillQuery(query_ids.clone()));
                            app.pop_layer();
                        })
                        .button("Cancel", |app| {
                            app.pop_layer();
                        }),
                );
            }))
            .unwrap();
        Ok(Some(EventResult::consumed()))
    }

    fn action_export_perfetto(&mut self) -> Result<Option<EventResult>> {
        let (query_ids, min_query_start_microseconds, max_query_end_microseconds) =
            self.get_query_ids()?;

        let query_ids_set: HashSet<&String> = HashSet::from_iter(query_ids.iter());
        let queries: Vec<_> = self
            .items
            .values()
            .filter(|q| query_ids_set.contains(&q.query_id))
            .map(|q| q.as_ref().clone())
            .collect();

        let mut context_locked = self.context.lock().unwrap();
        context_locked.worker.send(
            true,
            WorkerEvent::PerfettoExport(
                queries.into(),
                query_ids,
                min_query_start_microseconds,
                max_query_end_microseconds,
            ),
        );
        Ok(Some(EventResult::consumed()))
    }

    fn action_increase_limit(&mut self) -> Result<Option<EventResult>> {
        self.update_limit(true);
        self.bg_runner.schedule();
        Ok(Some(EventResult::consumed()))
    }

    fn action_decrease_limit(&mut self) -> Result<Option<EventResult>> {
        self.update_limit(false);
        self.bg_runner.schedule();
        Ok(Some(EventResult::consumed()))
    }

    fn action_query_processors(&mut self) -> Result<Option<EventResult>> {
        let (query_ids, min_query_start_microseconds, max_query_end_microseconds) =
            self.get_query_ids()?;
        let columns = vec![
            "name",
            "count() count",
            "sum(elapsed_us)/1e6 elapsed_sec",
            "sum(input_wait_elapsed_us)/1e6 input_wait_sec",
            "sum(output_wait_elapsed_us)/1e6 output_wait_sec",
            "sum(input_rows) rows",
            "sum(input_bytes) bytes",
            "round(bytes/elapsed_sec,2)/1e6 MB_per_sec",
        ];
        let sort_by = "elapsed_sec";
        let table = "processors_profile_log";
        let dbtable = self
            .context
            .lock()
            .unwrap()
            .clickhouse
            .get_log_table_name(table);

        let max_query_end_with_buffer = max_query_end_microseconds.unwrap_or(Local::now())
            + TimeDelta::seconds(QUERY_TIME_DRIFT_BUFFER_SECONDS);

        let query = format!(
            r#"
            WITH
                fromUnixTimestamp64Nano({}) AS start_time_,
                fromUnixTimestamp64Nano({}) AS end_time_
            SELECT {}
            FROM {}
            WHERE
                    event_date >= toDate(start_time_) AND event_time >  toDateTime(start_time_) AND event_time_microseconds > start_time_
                AND event_date <= toDate(end_time_)   AND event_time <= toDateTime(end_time_)   AND event_time_microseconds <= end_time_
                AND query_id IN ('{}')
            GROUP BY name
            ORDER BY name ASC
            "#,
            min_query_start_microseconds
                .timestamp_nanos_opt()
                .ok_or(Error::msg("Invalid time"))?,
            max_query_end_with_buffer
                .timestamp_nanos_opt()
                .ok_or(Error::msg("Invalid time"))?,
            columns.join(", "),
            dbtable,
            query_ids.join("','"),
        );

        let context_copy = self.context.clone();
        self.context
            .lock()
            .unwrap()
            .ui_sink
            .send(Box::new(move |app: &mut App| {
                app.add_layer(Dialog::around(
                    LinearLayout::vertical()
                        .child(TextView::new("Processors:").center())
                        .child(DummyView.fixed_height(1))
                        .child(
                            SQLQueryView::new(
                                context_copy,
                                table,
                                sort_by,
                                columns,
                                vec!["name"],
                                vec!["name"],
                                query,
                            )
                            .unwrap_or_else(|_| panic!("Cannot get {}", table))
                            .with_name(table)
                            .resized(SizeConstraint::AtLeast(160), SizeConstraint::AtLeast(40)),
                        ),
                ));
            }))
            .unwrap();

        Ok(Some(EventResult::consumed()))
    }

    /// SQL bounds of the selected queries: `fromUnixTimestamp64Nano()` of the
    /// earliest start, of the latest end plus the drift buffer (for the
    /// `event_time <= toDateTime()` filters, which truncate to seconds), and
    /// of the latest end itself (for bucketing); `now64(6)` for both ends
    /// while the queries are still running (processes view).
    fn query_ids_window(&self) -> Result<(Vec<String>, String, String, String)> {
        let (query_ids, min_start, max_end) = self.get_query_ids()?;
        let nanos = |dt: DateTime<Local>| -> Result<String> {
            Ok(format!(
                "fromUnixTimestamp64Nano({})",
                dt.timestamp_nanos_opt().ok_or(Error::msg("Invalid time"))?
            ))
        };
        let start = nanos(min_start)?;
        let (end_buffered, end) = match max_end {
            Some(end) => (
                nanos(end + TimeDelta::seconds(QUERY_TIME_DRIFT_BUFFER_SECONDS))?,
                nanos(end)?,
            ),
            None => ("now64(6)".to_string(), "now64(6)".to_string()),
        };
        Ok((query_ids, start, end_buffered, end))
    }

    fn action_query_metric_log(&mut self) -> Result<Option<EventResult>> {
        let (query_ids, start_sql, end_sql, bucket_end_sql) = self.query_ids_window()?;
        let (_, min_start, max_end) = self.get_query_ids()?;
        let dbtable = self
            .context
            .lock()
            .unwrap()
            .clickhouse
            .get_log_table_name("query_metric_log");
        let ids_filter = format!("query_id IN ('{}')", query_ids.join("','"));
        // One row per second at most, so a short query gets a bucket per second
        let span_seconds = (max_end.unwrap_or_else(Local::now) - min_start).num_seconds();
        let buckets = span_seconds.clamp(1, 16);

        // Same shape as the Metric log view: ProfileEvent_* are per-interval
        // deltas (summed), memory_usage/peak_memory_usage are gauges (averaged,
        // max per sparkline bucket); the buckets span the query lifetime
        // (without the drift buffer, which for a short query would push all
        // rows into the middle bucket).
        let query = format!(
            r#"
            WITH {start} AS start_, {end} AS end_, {bucket_end} AS bucket_end_
            SELECT
                name,
                value,
                max,
                dyn,
                if(arrayMax(heights_) <= 0,
                   repeat('▁', {buckets}),
                   arrayStringConcat(
                       arrayMap(
                           h -> ['▁','▂','▃','▄','▅','▆','▇','█'][toUInt32(least(8, greatest(1, ceil(h / arrayMax(heights_) * 8))))],
                           heights_),
                       '')) AS spark
            FROM
            (
                SELECT
                    pair_.1 AS name,
                    startsWith(name, 'ProfileEvent_') AS is_delta_,
                    if(is_delta_, sum(pair_.2), avg(pair_.2)) AS value,
                    max(pair_.2) AS max,
                    if(avg(pair_.2) != 0, stddevPop(pair_.2) / abs(avg(pair_.2)), 0) AS dyn,
                    if(is_delta_, sumMap(map(bucket_, pair_.2)), maxMap(map(bucket_, pair_.2))) AS m_,
                    arrayMap(i -> m_[toUInt16(i)], range({buckets})) AS heights_
                FROM
                (
                    SELECT
                        arrayJoin(arrayConcat(
                            CAST(tupleToNameValuePairs(tuple(COLUMNS('^ProfileEvent_'))), 'Array(Tuple(String, Float64))'),
                            [('memory_usage', toFloat64(memory_usage)), ('peak_memory_usage', toFloat64(peak_memory_usage))]
                        )) AS pair_,
                        toUInt16(least({buckets} - 1, floor((toUnixTimestamp64Micro(event_time_microseconds) - toUnixTimestamp64Micro(start_)) * {buckets} / greatest(1, toUnixTimestamp64Micro(bucket_end_) - toUnixTimestamp64Micro(start_))))) AS bucket_
                    FROM {dbtable}
                    WHERE
                        event_date BETWEEN toDate(start_) AND toDate(end_) AND
                        event_time BETWEEN toDateTime(start_) AND toDateTime(end_) AND
                        {ids_filter}
                )
                GROUP BY name
                HAVING max != 0
            )
            SETTINGS enable_named_columns_in_function_tuple=1
            "#,
            start = start_sql,
            end = end_sql,
            bucket_end = bucket_end_sql,
            buckets = buckets,
            dbtable = dbtable,
            ids_filter = ids_filter,
        );

        let view_name = "query_metric_log_dialog";
        let columns = vec!["name", "value", "max", "dyn", "spark"];
        let title = format!("Metric log: {}", query_ids.join(", "));
        let chart_start = RelativeDateTime::Absolute(min_start);
        let chart_end = max_end.map_or(RelativeDateTime::Now, |end| {
            RelativeDateTime::Absolute(end + TimeDelta::seconds(QUERY_TIME_DRIFT_BUFFER_SECONDS))
        });
        let context = self.context.clone();
        self.context
            .lock()
            .unwrap()
            .ui_sink
            .send(Box::new(move |app: &mut App| {
                let mut view = SQLQueryView::new(
                    context,
                    view_name,
                    "dyn",
                    columns,
                    vec!["name"],
                    vec!["name"],
                    query,
                )
                .unwrap_or_else(|_| panic!("Cannot create {}", view_name));
                view.get_inner_mut().set_title(title);
                view.get_inner_mut().set_on_submit(
                    move |app: &mut App, columns: Vec<&'static str>, row: QueryResultRow| {
                        let Some(name) = columns
                            .iter()
                            .zip(row.0.iter())
                            .find_map(|(c, r)| (*c == "name").then(|| r.to_string()))
                        else {
                            return;
                        };
                        crate::tui::views::providers::show_metric_chart_range(
                            app,
                            "query_metric_log",
                            format!("avg(`{}`)", name),
                            Some(ids_filter.clone()),
                            name,
                            chart_start.clone(),
                            chart_end.clone(),
                        );
                    },
                );
                app.add_layer(Dialog::around(
                    view.with_name(view_name)
                        .resized(SizeConstraint::AtLeast(120), SizeConstraint::AtLeast(35)),
                ));
            }))
            .unwrap();

        Ok(Some(EventResult::consumed()))
    }

    fn action_query_threads(&mut self) -> Result<Option<EventResult>> {
        let (query_ids, start_sql, end_sql, _) = self.query_ids_window()?;
        let dbtable = self
            .context
            .lock()
            .unwrap()
            .clickhouse
            .get_log_table_name("query_thread_log");
        let ids_filter = format!("query_id IN ('{}')", query_ids.join("','"));

        // One row per thread attachment (a pool thread re-attached to the same
        // query logs again), so the row identity includes its finish time.
        let columns = vec![
            "thread_name",
            "thread_id",
            "master",
            "finished",
            "elapsed",
            "cpu",
            "io_wait",
            "cpu_wait",
            "read_rows",
            "read_bytes",
            "written_rows",
            "written_bytes",
            "peak_mem",
            "query_id",
        ];
        let query = format!(
            r#"
            WITH {start} AS start_, {end} AS end_
            SELECT
                thread_name,
                toUInt32(thread_id) AS thread_id,
                toUInt32(master_thread_id) AS master,
                event_time AS finished,
                query_duration_ms AS elapsed,
                if(elapsed > 0, ProfileEvents['OSCPUVirtualTimeMicroseconds'] / 1e3 / elapsed * 100, 0) AS cpu,
                if(elapsed > 0, ProfileEvents['OSIOWaitMicroseconds'] / 1e3 / elapsed * 100, 0) AS io_wait,
                if(elapsed > 0, ProfileEvents['OSCPUWaitMicroseconds'] / 1e3 / elapsed * 100, 0) AS cpu_wait,
                read_rows,
                read_bytes,
                written_rows,
                written_bytes,
                peak_memory_usage AS peak_mem,
                query_id
            FROM {dbtable}
            WHERE
                event_date BETWEEN toDate(start_) AND toDate(end_) AND
                event_time BETWEEN toDateTime(start_) AND toDateTime(end_) AND
                {ids_filter}
            ORDER BY cpu DESC
            "#,
            start = start_sql,
            end = end_sql,
            dbtable = dbtable,
            ids_filter = ids_filter,
        );

        let view_name = "query_thread_log_dialog";
        let title = format!("Threads: {}", query_ids.join(", "));
        let context = self.context.clone();
        let events_context = self.context.clone();
        self.context
            .lock()
            .unwrap()
            .ui_sink
            .send(Box::new(move |app: &mut App| {
                let mut view = SQLQueryView::new(
                    context,
                    view_name,
                    "cpu",
                    columns,
                    vec!["query_id", "thread_id", "finished"],
                    vec!["thread_name"],
                    query,
                )
                .unwrap_or_else(|_| panic!("Cannot create {}", view_name));
                {
                    let v = view.get_inner_mut();
                    v.set_title(title);
                    v.set_value_unit("elapsed", Unit::Milliseconds);
                    v.set_value_unit("read_rows", Unit::Count);
                    v.set_value_unit("written_rows", Unit::Count);
                    v.set_value_unit("read_bytes", Unit::Bytes);
                    v.set_value_unit("written_bytes", Unit::Bytes);
                    v.set_value_unit("peak_mem", Unit::Bytes);
                    v.set_on_submit(
                        move |app: &mut App, columns: Vec<&'static str>, row: QueryResultRow| {
                            show_thread_profile_events(
                                app,
                                events_context.clone(),
                                &dbtable,
                                &start_sql,
                                &end_sql,
                                columns,
                                row,
                            );
                        },
                    );
                }
                app.add_layer(Dialog::around(
                    view.with_name(view_name)
                        .resized(SizeConstraint::AtLeast(160), SizeConstraint::AtLeast(35)),
                ));
            }))
            .unwrap();

        Ok(Some(EventResult::consumed()))
    }

    fn action_query_views(&mut self) -> Result<Option<EventResult>> {
        let (query_ids, min_query_start_microseconds, max_query_end_microseconds) =
            self.get_query_ids()?;
        let columns = vec!["view_name", "view_duration_ms"];
        let sort_by = "view_duration_ms";
        let table = "query_views_log";
        let dbtable = self
            .context
            .lock()
            .unwrap()
            .clickhouse
            .get_log_table_name(table);

        let max_query_end_with_buffer = max_query_end_microseconds.unwrap_or(Local::now())
            + TimeDelta::seconds(QUERY_TIME_DRIFT_BUFFER_SECONDS);

        let query = format!(
            r#"
            WITH
                fromUnixTimestamp64Nano({}) AS start_time_,
                fromUnixTimestamp64Nano({}) AS end_time_
            SELECT {}
            FROM {}
            WHERE
                    event_date >= toDate(start_time_) AND event_time >  toDateTime(start_time_) AND event_time_microseconds > start_time_
                AND event_date <= toDate(end_time_)   AND event_time <= toDateTime(end_time_)   AND event_time_microseconds <= end_time_
                AND initial_query_id IN ('{}')
            ORDER BY view_duration_ms DESC
            "#,
            min_query_start_microseconds
                .timestamp_nanos_opt()
                .ok_or(Error::msg("Invalid time"))?,
            max_query_end_with_buffer
                .timestamp_nanos_opt()
                .ok_or(Error::msg("Invalid time"))?,
            columns.join(", "),
            dbtable,
            query_ids.join("','"),
        );

        let context_copy = self.context.clone();
        self.context
            .lock()
            .unwrap()
            .ui_sink
            .send(Box::new(move |app: &mut App| {
                app.add_layer(Dialog::around(
                    LinearLayout::vertical()
                        .child(TextView::new("Views:").center())
                        .child(DummyView.fixed_height(1))
                        .child(
                            SQLQueryView::new(
                                context_copy,
                                table,
                                sort_by,
                                columns,
                                vec!["view_name"],
                                vec!["view_name"],
                                query,
                            )
                            .unwrap_or_else(|_| panic!("Cannot get {}", table))
                            .with_name(table)
                            .resized(SizeConstraint::AtLeast(160), SizeConstraint::AtLeast(40)),
                        ),
                ));
            }))
            .unwrap();

        Ok(Some(EventResult::consumed()))
    }

    /// Ignore rustfmt max_width, otherwise callback actions looks ugly
    #[rustfmt::skip]
    pub fn new(
        context: ContextArc,
        processes_type: Type,
        view_name: &str,
        title: &str,
    ) -> OnEventView<Self> {
        let view_name: Arc<str> = Arc::from(view_name);

        // Macro to simplify adding view actions
        macro_rules! add_action {
            // With shortcut and method arguments
            ($ctx:expr, $view:expr, $desc:expr, $shortcut:expr, $method:ident($($args:expr),*)) => {
                $ctx.add_view_action($view, view_name.clone(), $desc, $shortcut, |v| {
                    v.downcast_mut::<QueriesView>().unwrap().$method($($args),*)
                })
            };
            // Without shortcut but with method arguments
            ($ctx:expr, $view:expr, $desc:expr, $method:ident($($args:expr),*)) => {
                $ctx.add_view_action_without_shortcut($view, view_name.clone(), $desc, |v| {
                    v.downcast_mut::<QueriesView>().unwrap().$method($($args),*)
                })
            };
            // With shortcut (char or Event), no arguments
            ($ctx:expr, $view:expr, $desc:expr, $shortcut:expr, $method:ident) => {
                $ctx.add_view_action($view, view_name.clone(), $desc, $shortcut, |v| {
                    v.downcast_mut::<QueriesView>().unwrap().$method()
                })
            };
            // Without shortcut, no arguments
            ($ctx:expr, $view:expr, $desc:expr, $method:ident) => {
                $ctx.add_view_action_without_shortcut($view, view_name.clone(), $desc, |v| {
                    v.downcast_mut::<QueriesView>().unwrap().$method()
                })
            };
        }

        let delay = context.lock().unwrap().options.view.delay_interval;

        let is_system_processes = matches!(processes_type, Type::ProcessList);
        let filter = context.lock().unwrap().queries_filter(&view_name);
        let parsed_filter = Filter::parse(&filter.lock().unwrap());
        let limit = context.lock().unwrap().queries_limit.clone();

        let event_owner = context.lock().unwrap().worker.event_owner();
        let update_callback_context = context.clone();
        let update_callback_filter = filter.clone();
        let update_callback_limit = limit.clone();
        let update_callback_process_type = processes_type.clone();
        let update_callback_view_name = view_name.clone();
        let update_callback = move |force: bool, target: crate::interpreter::BlockTarget| {
            let view_name = &update_callback_view_name;
            let mut context = update_callback_context.lock().unwrap();
            let filter = QueriesFilter {
                filter: Filter::parse(&update_callback_filter.lock().unwrap()),
                query_kind: context.view_query_kind(view_name),
            };
            let limit = context.view_limit(view_name, *update_callback_limit.lock().unwrap());

            let (start_time, end_time) = context.view_interval(view_name);

            match update_callback_process_type {
                Type::ProcessList => context.worker.send_owned(
                    &event_owner,
                    force,
                    WorkerEvent::ProcessList(target, filter, limit),
                ),
                Type::SlowQueryLog => context.worker.send_owned(
                    &event_owner,
                    force,
                    WorkerEvent::SlowQueryLog(target, filter, start_time, end_time, limit),
                ),
                Type::LastQueryLog => context.worker.send_owned(
                    &event_owner,
                    force,
                    WorkerEvent::LastQueryLog(target, filter, start_time, end_time, limit),
                ),
            }
        };

        let enabled_cols = context.lock().unwrap().queries_columns(&view_name);

        let is_last_query_log = matches!(processes_type, Type::LastQueryLog);
        let view_options = context.lock().unwrap().options.view.clone();
        // Only show hostname column when in cluster mode AND no host filter is active
        let (cluster, selected_host) = {
            let ctx = context.lock().unwrap();
            (ctx.options.clickhouse.cluster.is_some(), ctx.selected_host.clone())
        };
        let mut table = TableView::<QueryRow, QueriesColumn>::new();
        // The columns the table got (a configured one may be inapplicable)
        let mut added: Vec<QueriesColumn> = Vec::new();
        let mut add = |col: QueriesColumn, label: &str, width: ColumnWidth| {
            table.add_column(col, label, width);
            added.push(col);
        };
        // In the configured (display) order
        for entry in &enabled_cols {
            let entry = ColumnEntry::parse(entry);
            let Some(col) = query_column_by_id(entry.id) else {
                continue;
            };
            let label = entry.header(entry.id);
            match col {
                QueriesColumn::HostName => {
                    if cluster && selected_host.is_none() {
                        add(col, label, |c| c.width_min_max(4, 16));
                    }
                }
                QueriesColumn::SubQueries => {
                    if !view_options.no_subqueries {
                        add(col, label, |c| c.width_min_max(2, 5));
                    }
                }
                // QueryEnd is only useful for the LastQueryLog view.
                QueriesColumn::QueryEnd if !is_last_query_log => {}
                QueriesColumn::ProfileEvent(name) => {
                    add(col, entry.header(name), |c| c.width_min_max(4, 16));
                }
                QueriesColumn::Setting(name) => {
                    add(col, entry.header(name), |c| c.width_min_max(4, 24));
                }
                _ => {
                    if let Some(&(_, width)) = QUERY_COLUMNS_WIDTH.iter().find(|(c, _)| *c == col) {
                        add(col, label, width);
                    }
                }
            }
        }
        // Keep the options in sync on column removal via middle mouse press,
        // so that the settings dialog (F3) shows the column as hidden
        let remove_view_name = view_name.clone();
        table.set_on_remove_column(move |app, col| {
            let Some(label) = query_column_id(col) else {
                return;
            };
            let context = app.user_data::<ContextArc>().unwrap().clone();
            context
                .lock()
                .unwrap()
                .queries_columns_mut(&remove_view_name)
                .retain(|c| ColumnEntry::parse(c).id != label);
        });
        // ... and on reorder via header drag, so that the order is kept by
        // the other queries views and shown by the settings dialog
        let reorder_view_name = view_name.clone();
        table.set_on_reorder_columns(move |app, order| {
            let context = app.user_data::<ContextArc>().unwrap().clone();
            let mut ctx = context.lock().unwrap();
            let query_columns = ctx.queries_columns_mut(&reorder_view_name);
            *query_columns = reordered_query_columns(query_columns, &order);
        });
        let submit_view_name = view_name.clone();
        table.set_on_submit(move |app, _row, _index| {
            let context = app.user_data::<ContextArc>().unwrap().clone();
            let query_actions = context
                .lock()
                .unwrap()
                .view_actions
                .iter()
                .filter(|x| x.owner == submit_view_name)
                .map(|x| &x.description)
                .cloned()
                .collect();

            let view_name = submit_view_name.clone();
            crate::tui::fuzzy_actions(app, query_actions, move |app, action_text| {
                log::trace!("Triggering {:?} (from query row submit)", action_text);

                // Replay the action's event through the regular event flow
                // (the handler lives in this view's OnEventView).
                let event = context
                    .lock()
                    .unwrap()
                    .view_actions
                    .iter()
                    .find(|x| *x.description.text == *action_text && x.owner == view_name)
                    .map(|x| x.description.event.clone());
                if let Some(event) = event {
                    app.on_event(event);
                }
            });
        });

        let preferred_sort = if is_last_query_log {
            QueriesColumn::QueryEnd
        } else {
            QueriesColumn::Elapsed
        };

        // The configured `order_by:` wins over the view's default; the
        // fallback is the first registered column the table has (a column
        // not in the table would sort the rows without any header indicator).
        let configured = context.lock().unwrap().view_order_by(&view_name);
        let configured_sort = configured.as_deref().and_then(|text| {
            let order_by = OrderBy::parse(text)?;
            let col = query_column_by_name(&enabled_cols, order_by.column)
                .filter(|col| added.contains(col))?;
            let order = if order_by.descending {
                Ordering::Greater
            } else {
                Ordering::Less
            };
            Some((col, order))
        });
        if let Some(text) = &configured
            && configured_sort.is_none()
        {
            log::warn!("{}: order_by '{}' is not a shown column, ignored", view_name, text);
        }
        let sort_target = configured_sort.or_else(|| {
            let col = if added.contains(&preferred_sort) {
                Some(preferred_sort)
            } else {
                AVAILABLE_QUERY_COLUMNS
                    .iter()
                    .copied()
                    .find(|c| added.contains(c))
            };
            col.map(|c| (c, Ordering::Greater))
        });
        if let Some((col, order)) = sort_target {
            table.sort_by(col, order);
        }
        // Remember the sort the user sets in the table (F3 shows it, the
        // other queries views are not affected)
        let sort_view_name = view_name.clone();
        table.set_on_sort(move |app, col, order| {
            let Some(id) = query_column_id(col) else {
                return;
            };
            let context = app.user_data::<ContextArc>().unwrap().clone();
            let order_by = OrderBy {
                column: &id,
                descending: order == Ordering::Greater,
            };
            context
                .lock()
                .unwrap()
                .set_view_order_by(&sort_view_name, order_by.to_setting());
        });

        table.set_title(title);

        let bg_runner_cv = context.lock().unwrap().background_runner_cv.clone();
        let bg_runner_generation = context.lock().unwrap().background_runner_generation.clone();
        let mut bg_runner = BackgroundRunner::new(delay, bg_runner_cv, bg_runner_generation);
        let model = context.lock().unwrap().ui_sink.model(QueriesModel {
            table: table.table_model(), items: Arc::default(), rows: None,
            selected: Arc::default(), query_id: None, loaded: false, options: view_options,
            is_system_processes, parsed_filter,
        });
        let sort = model.sender();
        table.bind_sort(move |col, order| { sort.send(QueriesMessage::Sort(col, order)); });
        let data = model.sender();
        let target = crate::interpreter::BlockTarget::new(view_name.clone(), move |block| {
            data.send(QueriesMessage::Data(block));
        });
        bg_runner.start(move |force| update_callback(force, target.clone()));

        let processes_view = QueriesView {
            context: context.clone(),
            table,
            items: Arc::default(),
            model,
            query_id: None,
            selected_query_ids: HashSet::new(),
            has_selection_column: false,
            is_system_processes,
            filter,
            limit,
            view_name: view_name.clone(),
            bg_runner,
        };

        // TODO:
        // - pause/disable the table if the foreground view had been changed
        // - space - multiquery selection (KILL, flamegraphs, logs, ...)
        let mut event_view = OnEventView::new(processes_view);

        log::debug!("Adding views actions");
        let mut context = context.lock().unwrap();

        //
        // NOTE: Place most common first
        //
        add_action!(context, &mut event_view, "Query logs", 'l', action_show_query_logs);
        add_action!(context, &mut event_view, "Query live flamegraph", 'L', action_show_flamegraph(None));
        add_action!(context, &mut event_view, "Query profile events", action_query_profile_events);
        add_action!(context, &mut event_view, "Query details", action_query_details);
        add_action!(context, &mut event_view, "Query CPU flamegraph", action_show_flamegraph(Some(TraceType::CPU)));
        add_action!(context, &mut event_view, "Query Real flamegraph", action_show_flamegraph(Some(TraceType::Real)));
        add_action!(context, &mut event_view, "Query memory flamegraph", action_show_flamegraph(Some(TraceType::Memory)));
        add_action!(context, &mut event_view, "Query memory sample flamegraph", action_show_flamegraph(Some(TraceType::MemorySample)));
        add_action!(context, &mut event_view, "Query jemalloc sample flamegraph", action_show_flamegraph(Some(TraceType::JemallocSample)));
        add_action!(context, &mut event_view, "Query MemoryAllocatedWithoutCheck flamegraph", action_show_flamegraph(Some(TraceType::MemoryAllocatedWithoutCheck)));
        add_action!(context, &mut event_view, "Query events flamegraph", action_show_flamegraph(Some(TraceType::ProfileEvent)));
        add_action!(context, &mut event_view, "Export to Perfetto", action_export_perfetto);
        add_action!(context, &mut event_view, "Edit query and execute", Event::AltChar('E'), action_edit_query_and_execute);
        add_action!(context, &mut event_view, "Show query", 'S', action_show_query);
        add_action!(context, &mut event_view, "Copy query to clipboard", 'y', action_copy_query);
        add_action!(context, &mut event_view, "EXPLAIN SYNTAX", 's', action_explain_syntax);
        add_action!(context, &mut event_view, "EXPLAIN PLAN", 'e', action_explain_plan);
        add_action!(context, &mut event_view, "EXPLAIN PIPELINE", 'E', action_explain_pipeline);
        let filter_view_name = view_name.clone();
        context.add_view_action(&mut event_view, view_name.clone(), "Filter", '/', move |_v| {
            let view_name = filter_view_name.clone();
            return Ok(Some(EventResult::with_cb(move |app: &mut App| {
                let initial = app
                    .call_on_name(&view_name, |v: &mut OnEventView<QueriesView>| {
                        v.get_inner_mut().filter_text()
                    })
                    .unwrap_or_default();
                let edit_view_name = view_name.clone();
                let on_edit = move |app: &mut App, text: &str| {
                    app.call_on_name(&edit_view_name, |v: &mut OnEventView<QueriesView>| {
                        v.get_inner_mut().set_filter(text);
                    });
                };
                let suggest_view_name = view_name.clone();
                let suggest = Arc::new(move |app: &mut App, text: &str, cursor: usize| {
                    let view_name = suggest_view_name.clone();
                    // The candidates come from the rows loaded so far
                    let values = |field| {
                        app.call_on_name(&view_name, |v: &mut OnEventView<QueriesView>| {
                            v.get_inner_mut().filter_values(field)
                        })
                        .unwrap_or_default()
                    };
                    queries_filter::suggest(text, cursor, values)
                });
                let submit_view_name = view_name.clone();
                let on_submit = move |app: &mut App, text: &str| {
                    app.call_on_name(&submit_view_name, |v: &mut OnEventView<QueriesView>| {
                        v.get_inner_mut().set_filter(text);
                    });
                    app.pop_layer();
                };
                show_bottom_prompt_with_suggestions(app, "/", initial, on_edit, suggest, on_submit);
            })));
        });
        add_action!(context, &mut event_view, "Select", ' ', action_select);
        add_action!(context, &mut event_view, "Select all (toggle)", 'A', action_select_all);
        add_action!(context, &mut event_view, "Show all queries", '-', action_show_all_queries);
        // It is handy to use "Shift-" after "Shift+" to go back, instead of just "-"
        add_action!(context, &mut event_view, "Show all queries", '_', action_show_all_queries);
        add_action!(context, &mut event_view, "Show queries on shards", '+', action_show_queries_on_shards);
        add_action!(context, &mut event_view, "Query processors", action_query_processors);
        add_action!(context, &mut event_view, "Query views", action_query_views);
        add_action!(context, &mut event_view, "Query metric log", action_query_metric_log);
        add_action!(context, &mut event_view, "Query threads", action_query_threads);
        add_action!(context, &mut event_view, "Query CPU flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::CPU));
        add_action!(context, &mut event_view, "Query Real flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::Real));
        add_action!(context, &mut event_view, "Query memory flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::Memory));
        add_action!(context, &mut event_view, "Query memory sample flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::MemorySample));
        add_action!(context, &mut event_view, "Query jemalloc sample flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::JemallocSample));
        add_action!(context, &mut event_view, "Query MemoryAllocatedWithoutCheck flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::MemoryAllocatedWithoutCheck));
        add_action!(context, &mut event_view, "Query events flamegraph diff (select 2 with <Space>)", action_show_flamegraph_diff(TraceType::ProfileEvent));
        add_action!(context, &mut event_view, "EXPLAIN INDEXES", 'I', action_explain_indexes);
        add_action!(context, &mut event_view, "EXPLAIN PIPELINE graph=1 (share)", 'G', action_explain_pipeline_graph);
        add_action!(context, &mut event_view, "KILL query (all selected with <Space>)", 'K', action_kill_query);
        add_action!(context, &mut event_view, "Increase number of queries to render to 20", '(', action_increase_limit);
        add_action!(context, &mut event_view, "Decrease number of queries to render to 20", ')', action_decrease_limit);
        return event_view;
    }
}

/// ProfileEvents of one thread of the query (summed over its attachments).
fn show_thread_profile_events(
    app: &mut App,
    context: ContextArc,
    dbtable: &str,
    start_sql: &str,
    end_sql: &str,
    columns: Vec<&'static str>,
    row: QueryResultRow,
) {
    let field = |name: &str| {
        columns
            .iter()
            .zip(row.0.iter())
            .find_map(|(c, r)| (*c == name).then(|| r.to_string()))
    };
    let (Some(query_id), Some(thread_id)) = (field("query_id"), field("thread_id")) else {
        return;
    };
    let Ok(thread_id) = thread_id.parse::<u32>() else {
        return;
    };
    let query = format!(
        r#"
        WITH {start} AS start_, {end} AS end_
        SELECT event_name_ AS name, sum(event_value_) AS value
        FROM {dbtable}
        ARRAY JOIN mapKeys(ProfileEvents) AS event_name_, mapValues(ProfileEvents) AS event_value_
        WHERE
            event_date BETWEEN toDate(start_) AND toDate(end_) AND
            event_time BETWEEN toDateTime(start_) AND toDateTime(end_) AND
            query_id = '{query_id}' AND thread_id = {thread_id} AND event_value_ != 0
        GROUP BY name
        ORDER BY value DESC
        "#,
        start = start_sql,
        end = end_sql,
        dbtable = dbtable,
        query_id = query_id.replace('\\', "\\\\").replace('\'', "\\'"),
        thread_id = thread_id,
    );
    let view_name = "query_thread_profile_events";
    let mut view = SQLQueryView::new(
        context,
        view_name,
        "value",
        vec!["name", "value"],
        vec!["name"],
        vec!["name"],
        query,
    )
    .unwrap_or_else(|_| panic!("Cannot create {}", view_name));
    view.get_inner_mut()
        .set_title(format!("Thread {} profile events", thread_id));
    app.add_layer(Dialog::around(
        view.with_name(view_name)
            .resized(SizeConstraint::AtLeast(80), SizeConstraint::AtLeast(30)),
    ));
}

impl Drop for QueriesView {
    fn drop(&mut self) {
        log::debug!("Removing {} view actions", self.view_name);
        // Only own actions: with panes the replacement view is constructed
        // (and registers its actions) before this view is dropped.
        self.context
            .lock()
            .unwrap()
            .view_actions
            .retain(|a| a.owner != self.view_name);
        self.table.retire_rows();
        let items = std::mem::take(&mut self.items);
        crate::model::background(move || drop(items));
    }
}

impl Component for QueriesView {
    fn sync(&mut self) -> bool {
        let Some(snapshot) = self.model.take_changed() else {
            return false;
        };
        let old = std::mem::replace(&mut self.items, snapshot.items);
        crate::model::background(move || drop(old));
        self.table.set_snapshot(snapshot.table);
        let count = self.selected_query_ids.len();
        self.selected_query_ids
            .retain(|id| self.items.contains_key(id));
        if self.selected_query_ids.len() != count {
            self.sync_selection();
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
        true
    }

    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        f(&mut self.table);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_reordered_query_columns_keeps_hidden_neighbours() {
        // "host" (no cluster) and "end" (not the last queries view) are not in
        // the table; they must keep their place next to their neighbours.
        let current = labels(&["host", "Q#", "query_id", "cpu", "query", "end"]);
        let order = [
            QueriesColumn::Cpu,
            QueriesColumn::SubQueries,
            QueriesColumn::QueryId,
            QueriesColumn::Query,
        ];
        assert_eq!(
            reordered_query_columns(&current, &order),
            labels(&["host", "cpu", "Q#", "query_id", "query", "end"])
        );
    }

    #[test]
    fn test_reordered_query_columns_keeps_aliases() {
        let current = labels(&[
            "cpu",
            "ProfileEvents.SelectedRows as rows",
            "elapsed as time",
            "query",
        ]);
        let order = [
            QueriesColumn::Elapsed,
            QueriesColumn::ProfileEvent("SelectedRows"),
            QueriesColumn::Cpu,
            QueriesColumn::Query,
        ];
        assert_eq!(
            reordered_query_columns(&current, &order),
            labels(&[
                "elapsed as time",
                "ProfileEvents.SelectedRows as rows",
                "cpu",
                "query"
            ])
        );
        assert_eq!(
            column_entry(&current, "elapsed").map(String::as_str),
            Some("elapsed as time")
        );
        assert_eq!(column_entry(&current, "time"), None);
    }

    #[test]
    fn test_ordered_query_columns_visible_first_then_hidden() {
        let ordered = ordered_query_columns(&labels(&["query", "cpu"]));
        assert_eq!(ordered[0], QueriesColumn::Query);
        assert_eq!(ordered[1], QueriesColumn::Cpu);
        assert_eq!(ordered.len(), AVAILABLE_QUERY_COLUMNS.len());
        assert!(!ordered[2..].contains(&QueriesColumn::Query));
    }

    #[test]
    fn test_dynamic_columns_round_trip() {
        let event = query_column_by_id("ProfileEvents.SelectedRows").unwrap();
        assert_eq!(event, QueriesColumn::ProfileEvent("SelectedRows"));
        assert_eq!(
            query_column_id(event).as_deref(),
            Some("ProfileEvents.SelectedRows")
        );
        let setting = query_column_by_id("Settings.max_threads").unwrap();
        assert_eq!(setting, QueriesColumn::Setting("max_threads"));
        assert_eq!(
            query_column_id(setting).as_deref(),
            Some("Settings.max_threads")
        );
        assert_eq!(query_column_by_id("ProfileEvents."), None);
        assert_eq!(query_column_by_id("nosuch"), None);

        // Visible first (dynamic ones included), then the hidden builtins
        let ordered = ordered_query_columns(&labels(&["ProfileEvents.SelectedRows", "cpu"]));
        assert_eq!(ordered[0], event);
        assert_eq!(ordered[1], QueriesColumn::Cpu);
        assert_eq!(ordered.len(), AVAILABLE_QUERY_COLUMNS.len() + 1);
    }

    #[test]
    fn test_format_profile_event() {
        assert_eq!(format_profile_event("SelectedRows", 1234., false), "1234");
        assert_eq!(format_profile_event("SelectedRows", 12.34, true), "12.3");
        assert_eq!(
            format_profile_event("SelectedBytes", 2048., false),
            "2.00 KiB"
        );
        assert_eq!(
            format_profile_event("OSCPUVirtualTimeMicroseconds", 1_500_000., false),
            "1.50"
        );
        // A running query's rate keeps the event's own units
        assert_eq!(
            format_profile_event("OSCPUVirtualTimeMicroseconds", 500_000., true),
            "0.50"
        );
    }
}
