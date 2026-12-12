use crate::{
    interpreter::{
        ClickHouseAvailableQuirks, ContextArc, WorkerEvent,
        clickhouse::{RelatedTables, TableCatalog},
        options::ChDigViews,
    },
    tui::{
        App, Canvas, Component, Dialog, Event, EventResult, Nameable, Navigation, Resizable,
        SizeConstraint, ViewProvider,
        actions::ActionDescription,
        fuzzy_actions,
        views::{
            sql_query_view::{Field, Row as QueryResultRow, SQLQueryView},
            table_view::TableView,
        },
    },
};
use ratatui::layout::{Rect, Size};
use std::collections::HashMap;
use tokio::sync::watch;

type CatalogCache = watch::Receiver<Option<anyhow::Result<TableCatalog>>>;

pub struct TablesViewProvider;

impl ViewProvider for TablesViewProvider {
    fn name(&self) -> &'static str {
        "Tables"
    }

    fn view_type(&self) -> ChDigViews {
        ChDigViews::Tables
    }

    fn show(&self, app: &mut App, context: ContextArc, _instance: Option<&str>) {
        if app.focus_name("tables") {
            return;
        }

        let mut columns = vec![
            "database",
            "table",
            "engine",
            "uuid _uuid",
            "assumeNotNull(total_bytes) total_bytes",
            "assumeNotNull(total_rows) total_rows",
        ];

        let (cluster, has_background_schedule_pool, dbtable, clickhouse, selected_host) = {
            let ctx = context.lock().unwrap();
            (
                ctx.options.clickhouse.cluster.is_some(),
                ctx.clickhouse
                    .quirks
                    .has(ClickHouseAvailableQuirks::SystemBackgroundSchedulePool),
                ctx.clickhouse.get_table_name_no_history("tables"),
                ctx.clickhouse.clone(),
                ctx.selected_host.clone(),
            )
        };

        // Only show hostname column when in cluster mode AND no host filter is active
        let (columns_to_compare, distinct_host) = if cluster && selected_host.is_none() {
            columns.insert(0, "hostName() host");
            (vec!["host", "database", "table"], "host, ")
        } else {
            (vec!["database", "table"], "")
        };

        if has_background_schedule_pool {
            columns.push("tasks");
        }

        let host_filter = clickhouse.get_host_filter_clause(selected_host.as_ref());
        let host_where = if host_filter.is_empty() {
            String::new()
        } else {
            format!("AND 1 {}", host_filter)
        };

        let query = if has_background_schedule_pool {
            format!(
                r#"
                SELECT DISTINCT ON ({distinct_host}tables.database, tables.table, tables.uuid) {}
                FROM {} tables
                LEFT JOIN (SELECT table_uuid, count() tasks FROM {} GROUP BY table_uuid) bg ON tables.uuid = bg.table_uuid
                WHERE
                    engine NOT LIKE 'System%'
                    AND tables.database NOT IN ('INFORMATION_SCHEMA', 'information_schema')
                    {}
                ORDER BY database, table, total_bytes DESC
                "#,
                columns.join(", "),
                dbtable,
                clickhouse.get_table_name_no_history("background_schedule_pool"),
                host_where,
            )
        } else {
            format!(
                r#"
                SELECT DISTINCT ON ({distinct_host}database, table, uuid) {}
                FROM {}
                WHERE
                    engine NOT LIKE 'System%'
                    AND database NOT IN ('INFORMATION_SCHEMA', 'information_schema')
                    {}
                ORDER BY database, table, total_bytes DESC
                "#,
                columns.join(", "),
                dbtable,
                host_where,
            )
        };

        let mut view = SQLQueryView::new(
            context.clone(),
            "tables",
            "total_bytes",
            columns.clone(),
            columns_to_compare,
            vec!["database", "table"],
            query,
        )
        .unwrap_or_else(|_| panic!("Cannot get tables"));

        let catalog = context
            .lock()
            .unwrap()
            .worker
            .load_table_catalog(selected_host);
        view.get_inner_mut()
            .set_on_submit(move |app, columns, row| {
                show_table_actions(app, columns, row, catalog.clone())
            });
        view.get_inner_mut().set_title("Tables");

        app.present_view("tables", view.with_name("tables").full_screen());
    }
}

fn show_table_actions(
    app: &mut App,
    columns: Vec<&'static str>,
    row: QueryResultRow,
    catalog: CatalogCache,
) {
    let field = |name| {
        columns
            .iter()
            .zip(&row.0)
            .find_map(|(&c, v)| (c == name).then(|| v.to_string()))
    };
    let database = field("database").unwrap_or_default();
    let table = field("table").unwrap_or_default();
    let host = field("host");
    // XML dictionaries have no backing table, but can be followed back to
    // the Dictionary engine tables that read from them.
    let actions: &[&str] =
        if database.is_empty() && field("relation").as_deref() == Some("Dictionary target") {
            &["Show related tables"]
        } else {
            &[
                "Show table logs",
                "Show related tables",
                "Show table background tasks",
                "Show table background tasks log",
                "Show table parts",
                "Show asynchronous inserts",
                "Show table merges",
                "Show table mutations",
                "Show table part log",
                "SHOW CREATE TABLE",
            ]
        };
    let actions = actions
        .iter()
        .map(|&text| ActionDescription {
            text: text.into(),
            event: Event::Unknown(vec![]),
        })
        .collect();

    // TODO: Almost all table table from this list can be implemented:
    //
    //   select table from system.columns where name = 'table' and database = 'system'
    //
    fuzzy_actions(app, actions, move |app, selected| match selected.as_str() {
        "Show table logs" => {
            show_table_logs(
                app,
                columns.clone(),
                row.clone(),
                &["%{database}.{table}%", "%{_uuid_raw}%"],
            );
        }
        "Show table parts" => {
            show_table_parts(app, columns.clone(), row.clone());
        }
        "Show asynchronous inserts" => {
            show_table_asynchronous_inserts(app, columns.clone(), row.clone());
        }
        "Show table merges" => {
            show_table_merges(app, columns.clone(), row.clone());
        }
        "Show table mutations" => {
            show_table_mutations(app, columns.clone(), row.clone());
        }
        "Show table background tasks" => {
            show_table_background_tasks(app, columns.clone(), row.clone());
        }
        "Show table background tasks log" => {
            show_table_background_tasks_logs(app, columns.clone(), row.clone());
        }
        "Show table part log" => {
            show_table_part_log(app, columns.clone(), row.clone());
        }
        "SHOW CREATE TABLE" => {
            show_create_table(app, columns.clone(), row.clone());
        }
        "Show related tables" => {
            let show_host = app
                .user_data::<ContextArc>()
                .unwrap()
                .lock()
                .unwrap()
                .options
                .clickhouse
                .cluster
                .is_some();
            app.add_layer(RelatedTablesDialog::new(
                catalog.clone(),
                database.clone(),
                table.clone(),
                host.clone(),
                show_host,
            ));
        }
        _ => {}
    });
}

struct RelatedTablesDialog {
    dialog: Dialog,
    catalog: CatalogCache,
    database: String,
    table: String,
    host: Option<String>,
    show_host: bool,
    loading: bool,
}

impl RelatedTablesDialog {
    fn new(
        catalog: CatalogCache,
        database: String,
        table: String,
        host: Option<String>,
        show_host: bool,
    ) -> Self {
        Self {
            dialog: Dialog::text("Loading the table catalog…")
                .button("Cancel", |app| {
                    app.pop_layer();
                })
                .title(format!("Related tables for {database}.{table}")),
            catalog,
            database,
            table,
            host,
            show_host,
            loading: true,
        }
    }

    fn update(&mut self) {
        if !self.loading {
            return;
        }
        // Check for a closed sender before reading the result so a concurrent
        // send followed by close can't be mistaken for an interrupted load.
        let closed = self.catalog.is_closed();
        let related = match self.catalog.borrow().as_ref() {
            Some(Ok(catalog)) => {
                catalog.related_tables(&self.database, &self.table, self.host.as_deref())
            }
            Some(Err(error)) => Err(anyhow::anyhow!("Could not load the table catalog: {error}")),
            None if closed => Err(anyhow::anyhow!(
                "Table catalog load interrupted. Reopen Tables to retry."
            )),
            None => return,
        };
        let title = format!("Related tables for {}.{}", self.database, self.table);
        self.dialog = related_tables_dialog(title, related, self.catalog.clone(), self.show_host);
        self.dialog.take_focus();
        self.loading = false;
    }
}

impl Component for RelatedTablesDialog {
    fn required_size(&mut self, max: Size) -> Size {
        // Centered dialogs are laid out on each redraw, including the worker's
        // completion notification, even if another layer is on top.
        self.update();
        self.dialog.required_size(max)
    }

    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, focused: bool) {
        self.dialog.draw(canvas, area, focused);
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        self.dialog.on_event(event)
    }

    fn take_focus(&mut self) -> bool {
        self.dialog.take_focus()
    }
}

fn related_tables_dialog(
    title: String,
    related: anyhow::Result<RelatedTables>,
    catalog: CatalogCache,
    show_host: bool,
) -> Dialog {
    let RelatedTables {
        tables: related,
        unresolved_target,
    } = match related {
        Ok(result) => result,
        Err(error) => return Dialog::info(error.to_string()).title(title),
    };
    let title = if unresolved_target {
        format!("{title} (engine target unresolved)")
    } else {
        title
    };
    if related.is_empty() {
        return Dialog::info("No related tables found").title(title);
    }
    let columns = vec!["relation", "database", "table", "engine", "host", "_uuid"];
    let mut view = TableView::<QueryResultRow, u8>::new();
    for (index, &column) in columns.iter().enumerate() {
        if column != "_uuid" && (column != "host" || show_host) {
            view.add_column(index as u8, column, |c| c.width_min(column.len()));
        }
    }
    let rows: Vec<_> = related
        .into_iter()
        .map(|t| {
            let mut row = QueryResultRow::default();
            row.0 = [t.relation, t.database, t.table, t.engine, t.host, t.uuid]
                .map(Field::String)
                .into();
            row
        })
        .collect();
    view.set_items(rows.clone());
    view.set_selected_row(0);
    view.set_on_submit(move |app, _, index| {
        if let Some(row) = index.and_then(|i| rows.get(i)) {
            show_table_actions(app, columns.clone(), row.clone(), catalog.clone());
        }
    });
    Dialog::around(view.resized(SizeConstraint::AtLeast(100), SizeConstraint::AtLeast(12)))
        .title(title)
}

fn show_create_table(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map
        .get("database")
        .map(|s| s.to_owned())
        .unwrap_or_default();
    let table = map.get("table").map(|s| s.to_owned()).unwrap_or_default();

    let context = app.user_data::<ContextArc>().unwrap().clone();
    context
        .lock()
        .unwrap()
        .worker
        .send(true, WorkerEvent::ShowCreateTable(database, table));
}

fn show_table_logs(
    app: &mut App,
    columns: Vec<&'static str>,
    row: QueryResultRow,
    logger_names_patterns: &[&'static str],
) {
    super::query_result_show_logs_for_row(app, columns, row, logger_names_patterns, "table_logs");
}

fn show_table_background_tasks(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map.get("database").map(|s| s.to_owned());
    let table = map.get("table").map(|s| s.to_owned());

    let context = app.user_data::<ContextArc>().unwrap().clone();

    super::background_schedule_pool::show_background_schedule_pool(
        app,
        context,
        database,
        table,
        super::Presentation::Dialog,
    );
}

fn show_table_background_tasks_logs(
    app: &mut App,
    columns: Vec<&'static str>,
    row: QueryResultRow,
) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map.get("database").map(|s| s.to_owned());
    let table = map.get("table").map(|s| s.to_owned());

    let context = app.user_data::<ContextArc>().unwrap().clone();

    super::background_schedule_pool_log::show_background_schedule_pool_log(
        app,
        context,
        None,
        database,
        table,
        super::Presentation::Dialog,
    );
}

fn show_table_parts(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map
        .get("database")
        .map(|s| s.to_owned())
        .unwrap_or_default();
    let table = map.get("table").map(|s| s.to_owned()).unwrap_or_default();

    let context = app.user_data::<ContextArc>().unwrap().clone();
    context
        .lock()
        .unwrap()
        .worker
        .send(true, WorkerEvent::TableParts(database, table));
}

fn show_table_asynchronous_inserts(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map
        .get("database")
        .map(|s| s.to_owned())
        .unwrap_or_default();
    let table = map.get("table").map(|s| s.to_owned()).unwrap_or_default();

    let context = app.user_data::<ContextArc>().unwrap().clone();
    context
        .lock()
        .unwrap()
        .worker
        .send(true, WorkerEvent::AsynchronousInserts(database, table));
}

fn show_table_merges(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map.get("database").map(|s| s.to_owned());
    let table = map.get("table").map(|s| s.to_owned());

    let context = app.user_data::<ContextArc>().unwrap().clone();

    super::merges::show_merges(app, context, database, table, super::Presentation::Dialog);
}

fn show_table_mutations(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map.get("database").map(|s| s.to_owned());
    let table = map.get("table").map(|s| s.to_owned());

    let context = app.user_data::<ContextArc>().unwrap().clone();

    super::mutations::show_mutations(app, context, database, table, super::Presentation::Dialog);
}

fn show_table_part_log(app: &mut App, columns: Vec<&'static str>, row: QueryResultRow) {
    let row_data = row.0;
    let mut map = HashMap::<String, String>::new();
    columns.iter().zip(row_data.iter()).for_each(|(c, r)| {
        let value = r.to_string();
        map.insert(c.to_string(), value);
    });

    let database = map.get("database").map(|s| s.to_owned());
    let table = map.get("table").map(|s| s.to_owned());
    let table_uuid = map.get("_uuid").map(|s| s.to_owned());

    let context = app.user_data::<ContextArc>().unwrap().clone();

    super::part_log::show_part_log(
        app,
        context,
        database,
        table,
        table_uuid,
        super::Presentation::Dialog,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::buffer::Buffer;

    fn render(dialog: &mut RelatedTablesDialog) -> String {
        let size = dialog.required_size(Size::new(120, 10));
        let area = Rect::new(0, 0, size.width, size.height);
        let mut buf = Buffer::empty(area);
        dialog.draw(
            &mut Canvas {
                buf: &mut buf,
                cursor: None,
            },
            area,
            true,
        );
        buf.content.iter().map(|cell| cell.symbol()).collect()
    }

    #[test]
    fn open_dialog_observes_catalog_completion() {
        for (result, expected) in [
            (
                Some(Ok(TableCatalog::default())),
                "db.t is no longer in the catalog",
            ),
            (Some(Err(anyhow::anyhow!("access denied"))), "access denied"),
            (None, "load interrupted"),
        ] {
            let (sender, catalog) = watch::channel(None);
            let mut dialog =
                RelatedTablesDialog::new(catalog, "db".into(), "t".into(), None, false);
            assert!(render(&mut dialog).contains("Loading the table catalog"));
            if let Some(result) = result {
                sender.send(Some(result)).unwrap();
            }
            drop(sender);
            assert!(render(&mut dialog).contains(expected));
        }
    }
}
