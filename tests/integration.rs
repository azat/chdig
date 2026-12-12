mod common;

use chdig::common::RelativeDateTime;
use chdig::interpreter::clickhouse::{
    QueriesFilter, TraceType, column_as_string, parse_metric_log_block,
    parse_query_metric_log_block,
};
use chdig::interpreter::options::ClickHouseOptions;
use chdig::interpreter::perfetto::PerfettoTraceBuilder;
use chdig::interpreter::queries_filter::Filter;
use chdig::interpreter::{ClickHouse, ClickHouseQuirks, TextLogArguments};
use chdig::pastila::{PastilaConfig, upload_encrypted};
use chrono::{DateTime, Local, TimeDelta};
use perfetto_protos::trace::Trace;
use perfetto_protos::trace_packet::trace_packet::Data;
use protobuf::Message;
use std::collections::HashMap;

// All scenarios run sequentially against one shared server (see the runner at the bottom): with
// process-per-test runners (cargo-nextest) separate #[tokio::test]s would each bootstrap their
// own server. Each scenario still inserts rows with its own unique prefix and filters by it,
// since the data stays on the shared server.

fn like(pattern: &str) -> QueriesFilter {
    QueriesFilter {
        filter: Filter::parse(pattern),
        ..Default::default()
    }
}

fn window() -> (RelativeDateTime, RelativeDateTime) {
    (
        RelativeDateTime::Offset(TimeDelta::minutes(10)),
        RelativeDateTime::Now,
    )
}

fn perfetto_window() -> (DateTime<Local>, DateTime<Local>) {
    (Local::now() - TimeDelta::minutes(10), Local::now())
}

// Streamed perfetto fetches hand blocks to a callback; the tiny fixture
// results fit in a single block, which keeps the assertions in terms of one.
macro_rules! fetch_streamed {
    ($chdig:expr, $method:ident($($args:expr),* $(,)?)) => {{
        let mut blocks = Vec::new();
        $chdig
            .$method($($args,)* async |block| {
                blocks.push(block);
                true
            })
            .await
            .unwrap();
        assert!(blocks.len() <= 1, "fixture result spans multiple blocks");
        blocks.pop().unwrap_or_else(clickhouse_rs::Block::new)
    }};
}

async fn test_connect_and_version() {
    let Some(server) = common::server() else {
        return;
    };
    let chdig = server.chdig().await;
    let server_version = server.query("SELECT version()");
    assert!(
        chdig.version().contains(&server_version),
        "chdig version '{}' does not match server version '{}'",
        chdig.version(),
        server_version
    );

    // This user can run the probe following VERSION_DESCRIBE, but cannot read build_options.
    let url = format!(
        "tcp://it_version_reader@127.0.0.1:{}/system",
        server.tcp_port
    );
    let restricted = ClickHouse::new(ClickHouseOptions {
        url: Some(format!("{url}?connection_timeout=5s")),
        url_safe: url,
        ..server.chdig_options()
    })
    .await
    .unwrap();
    assert_eq!(restricted.version(), server_version);
}

async fn test_related_tables() {
    let Some(server) = common::server() else {
        return;
    };
    let db = "it_table_nav";
    server.query(&format!(
        "CREATE DATABASE {db}; USE {db};
         CREATE TABLE src (id UInt64, v String) ENGINE=Memory;
         CREATE TABLE dest AS src ENGINE=Memory;
         CREATE MATERIALIZED VIEW mv TO dest AS SELECT * FROM src;
         CREATE TABLE buf AS src ENGINE=Buffer(currentDatabase(), concat('s', 'rc'), 1,1,1,1,1,1,1);
         CREATE TABLE dist AS src ENGINE=Distributed('{}', {db}, src, rand());
         CREATE TABLE m AS src ENGINE=Merge(REGEXP('^{db}$'), '^src$');
         CREATE TABLE m_other AS src ENGINE=Merge('{db}', '^other$');
         CREATE DICTIONARY dict (id UInt64, v String) PRIMARY KEY id
             SOURCE(CLICKHOUSE(DB '{db}' TABLE 'src')) LAYOUT(HASHED()) LIFETIME(60);
         CREATE TABLE dict_reader (id UInt64, v String) ENGINE=Dictionary({db}.dict);",
        common::CLUSTER
    ));
    let has_alias =
        server.query("SELECT count() FROM system.table_engines WHERE name='Alias'") == "1";
    if has_alias {
        server.query(&format!("CREATE TABLE {db}.alias ENGINE=Alias(src)"));
    }

    // Both configured replicas point at the same host. Rows must be
    // navigable by host/UUID and not duplicated by the cluster read.
    let mut options = server.chdig_options();
    options.cluster = Some(common::CLUSTER.into());
    let chdig = ClickHouse::new(options).await.unwrap();
    let host = server.query("SELECT hostName()");
    let related = |rows: Vec<chdig::interpreter::clickhouse::RelatedTable>| {
        rows.into_iter()
            .map(|r| {
                assert_eq!(r.host, host);
                assert_eq!(r.database, db);
                assert!(!r.uuid.is_empty());
                (r.relation, r.table)
            })
            .collect::<Vec<_>>()
    };
    let catalog = chdig.load_table_catalog(None).await.unwrap();
    assert!(
        catalog
            .related_tables(db, "src", Some("missing-host"))
            .is_err()
    );
    let result = catalog.related_tables(db, "src", Some(&host)).unwrap();
    assert!(!result.unresolved_target);
    let rows = result.tables;
    let mut expected = vec![
        ("<- Buffer", "buf"),
        ("<- Distributed", "dist"),
        ("<- Merge", "m"),
        ("dependent MaterializedView", "mv"),
    ];
    if has_alias {
        expected.insert(0, ("<- Alias", "alias"));
    }
    assert_eq!(
        related(rows),
        expected
            .into_iter()
            .map(|(r, t)| (r.to_string(), t.to_string()))
            .collect::<Vec<_>>()
    );
    for (from, label, to) in [
        ("m", "Merge target", "src"),
        ("buf", "Buffer target", "src"),
        ("dist", "Distributed target", "src"),
        ("dict_reader", "Dictionary target", "dict"),
        ("dict", "<- Dictionary", "dict_reader"),
    ] {
        let result = catalog.related_tables(db, from, Some(&host)).unwrap();
        assert!(!result.unresolved_target, "{from}");
        assert_eq!(
            related(result.tables),
            [(label.to_string(), to.to_string())]
        );
    }
    server.query(&format!(
        "CREATE MATERIALIZED VIEW {db}.implicit ENGINE=Memory AS SELECT * FROM {db}.src"
    ));
    assert!(catalog.related_tables(db, "implicit", Some(&host)).is_err());
    let catalog = chdig.load_table_catalog(Some(&host)).await.unwrap();
    let has_column = |name: &str| {
        server.query(&format!(
            "SELECT count() FROM system.columns WHERE database = 'system' AND table = 'tables' AND name = '{name}'"
        )) == "1"
    };
    if has_column("target_table") {
        let rows = catalog.related_tables(db, "dest", None).unwrap().tables;
        assert_eq!(related(rows), [("mv writing here".into(), "mv".into())]);
    }
    let rows = related(catalog.related_tables(db, "implicit", None).unwrap().tables);
    assert!(rows.contains(&("view source".into(), "src".into())));
    if has_column("owner_table") {
        let inner = rows.iter().find(|(r, _)| r == "inner").unwrap().1.clone();
        assert!(rows.contains(&("mv target".into(), inner.clone())));
        assert!(
            chdig
                .show_create_table(db, &inner)
                .await
                .unwrap()
                .contains(&inner)
        );
        let rows = catalog
            .related_tables(db, &inner, Some(&host))
            .unwrap()
            .tables;
        assert!(related(rows).contains(&("owner".into(), "implicit".into())));
    }
}

async fn test_summary() {
    let Some(server) = common::server() else {
        return;
    };
    let chdig = server.chdig().await;
    let summary = chdig.get_summary(None).await.unwrap();
    assert!(summary.uptime.server > 0);
    assert!(summary.memory.os_total > 0);
    assert!(summary.cpu.count > 0);
    assert_eq!(summary.servers, 1);
}

async fn test_last_query_log() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log("it-last-1", "it_user_last", 5000, "SELECT 1 FROM it_last");
    server.insert_query_log("it-last-2", "it_user_last", 100, "SELECT 2 FROM it_last");

    let chdig = server.chdig().await;
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-last-%"), start, end, 100, None)
        .await
        .unwrap();

    assert_eq!(block.row_count(), 2);
    let mut rows: Vec<(String, String, f64, i64)> = block
        .rows()
        .map(|row| {
            (
                row.get::<String, _>("query_id").unwrap(),
                row.get::<String, _>("user").unwrap(),
                row.get::<f64, _>("elapsed").unwrap(),
                row.get::<i64, _>("peak_memory_usage").unwrap(),
            )
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        rows,
        vec![
            (
                "it-last-1".to_string(),
                "it_user_last".to_string(),
                5.0,
                1048576
            ),
            (
                "it-last-2".to_string(),
                "it_user_last".to_string(),
                0.1,
                1048576
            ),
        ]
    );
}

async fn test_last_query_log_normalized_query() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log(
        "it-norm-1",
        "it_user_norm",
        100,
        "SELECT 42, ''quoted'' FROM it_norm",
    );

    let chdig = server.chdig().await;
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-norm-%"), start, end, 100, None)
        .await
        .unwrap();

    assert_eq!(block.row_count(), 1);
    assert_eq!(
        block.get::<String, _>(0, "original_query").unwrap(),
        "SELECT 42, 'quoted' FROM it_norm"
    );
    let normalized = block.get::<String, _>(0, "normalized_query").unwrap();
    assert!(
        normalized.contains('?') && !normalized.contains("42"),
        "literals are not normalized: {normalized}"
    );
}

async fn test_last_query_log_query_kind() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log_kind("it-kind-1", "SELECT 1 FROM it_kind", "Select");
    server.insert_query_log_kind("it-kind-2", "INSERT INTO it_kind VALUES", "Insert");
    server.insert_query_log_kind("it-kind-3", "DROP TABLE it_kind", "Drop");

    let chdig = server.chdig().await;
    let (start, end) = window();

    let kinds = |kinds: &[&str]| QueriesFilter {
        filter: Filter::parse("it-kind-%"),
        query_kind: kinds.iter().map(|kind| kind.to_string()).collect(),
    };

    let block = chdig
        .get_last_query_log(&kinds(&["Select"]), start.clone(), end.clone(), 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1);
    assert_eq!(
        block.get::<String, _>(0, "query_id").unwrap(),
        "it-kind-1".to_string()
    );

    // A list composes as IN
    let block = chdig
        .get_last_query_log(
            &kinds(&["Insert", "Drop"]),
            start.clone(),
            end.clone(),
            100,
            None,
        )
        .await
        .unwrap();
    assert_eq!(block.row_count(), 2);

    // Empty = all kinds
    let block = chdig
        .get_last_query_log(&kinds(&[]), start, end, 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 3);
}

// The "Query patterns" view builds one fat query that computes all ~30 metrics
// (per-metric _total_<key> + _hm_<key> heatmap) in a single grouped scan. That
// generated SQL is easy to break (large format string, many aggregates), so run
// it against a real server and check the aggregation and heatmap shape.
async fn test_query_patterns() {
    let Some(server) = common::server() else {
        return;
    };
    // Three executions of the same normalized query -> one pattern, cnt=3.
    for (i, duration) in [100u64, 200, 300].into_iter().enumerate() {
        server.insert_query_log(
            &format!("it-qp-{i}"),
            "it_user_qp",
            duration,
            "SELECT 1 FROM it_qp",
        );
    }

    // internal_filter isolates this scenario's rows on the shared server.
    let sql = chdig::query_patterns_sql(
        "now() - INTERVAL 10 MINUTE",
        "now()",
        "system.query_log",
        "AND user = 'it_user_qp'",
        "",
        1000,
    );

    // Full (un-pruned) top-level query, so every metric expression is evaluated.
    let out = server.query(&format!("{sql}\nFORMAT TSVWithNames"));
    let mut lines = out.lines();
    let header: Vec<&str> = lines.next().unwrap().split('\t').collect();
    let row: Vec<&str> = lines.next().expect("one pattern row").split('\t').collect();
    assert!(lines.next().is_none(), "expected exactly one pattern");
    let col = |name: &str| -> &str {
        let i = header
            .iter()
            .position(|h| *h == name)
            .unwrap_or_else(|| panic!("missing column {name}: {header:?}"));
        row[i]
    };

    assert_eq!(col("cnt"), "3");
    // `total`/`heatmap` are placeholders the view sources from the metric columns.
    assert_eq!(col("total"), "0");
    assert_eq!(col("heatmap"), "");
    assert_eq!(col("_total_count"), "3");
    assert_eq!(col("_total_memory"), "3145728"); // 3 * 1 MiB
    assert_eq!(col("_total_total_duration"), "600"); // sum(query_duration_ms)
    assert_eq!(col("_total_max_duration"), "300");

    // One heatmap value per time bucket, summing to the row count.
    let hm: Vec<i64> = col("_hm_count")
        .split(',')
        .map(|v| v.parse().unwrap())
        .collect();
    assert_eq!(hm.len(), 40, "heatmap bucket count");
    assert_eq!(hm.iter().sum::<i64>(), 3);
}

async fn test_slow_query_log() {
    let Some(server) = common::server() else {
        return;
    };
    // Only queries slower than 1s are considered slow.
    server.insert_query_log("it-slow-1", "it_user_slow", 5000, "SELECT 1 FROM it_slow");
    server.insert_query_log("it-slow-2", "it_user_slow", 100, "SELECT 2 FROM it_slow");

    let chdig = server.chdig().await;
    let (start, end) = window();
    let block = chdig
        .get_slow_query_log(&like("it-slow-%"), start, end, 100, None)
        .await
        .unwrap();

    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-slow-1");
    assert_eq!(block.get::<f64, _>(0, "elapsed").unwrap(), 5.0);
}

// get_last_query_log/get_slow_query_log resolve initial_query_id differently depending on
// whether the server has https://github.com/ClickHouse/ClickHouse/pull/99436 (26.3+): older
// servers get a two-query workaround (initial_query_id IN a literal list), 26.3+ a single
// WITH ... GLOBAL IN subquery. Force both branches against the same real server and check both
// produce the same result, regardless of which one the server under test actually is.
async fn test_query_log_additional_table_filters_quirk_variations() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log(
        "it-quirk-1",
        "it_user_quirk",
        5000,
        "SELECT 1 FROM it_quirk",
    );
    server.insert_query_log("it-quirk-2", "it_user_quirk", 100, "SELECT 2 FROM it_quirk");

    let mut chdig = server.chdig().await;
    for version in ["26.2.1.1-stable", "26.3.1.1-stable"] {
        chdig.quirks = ClickHouseQuirks::new(version.to_string());

        let (start, end) = window();
        let last = chdig
            .get_last_query_log(&like("it-quirk-%"), start, end, 100, None)
            .await
            .unwrap();
        let mut last_ids: Vec<String> = (0..last.row_count())
            .map(|i| last.get::<String, _>(i, "query_id").unwrap())
            .collect();
        last_ids.sort();
        assert_eq!(
            last_ids,
            vec!["it-quirk-1".to_string(), "it-quirk-2".to_string()],
            "get_last_query_log mismatch for quirks version {version}"
        );

        let (start, end) = window();
        let slow = chdig
            .get_slow_query_log(&like("it-quirk-%"), start, end, 100, None)
            .await
            .unwrap();
        assert_eq!(
            slow.row_count(),
            1,
            "get_slow_query_log mismatch for quirks version {version}"
        );
        assert_eq!(slow.get::<String, _>(0, "query_id").unwrap(), "it-quirk-1");
    }
}

async fn test_query_log_out_of_window() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log("it-window-1", "it_user_window", 100, "SELECT 1");

    let chdig = server.chdig().await;
    // The fixture row is ~1 minute old, a window that ends 5 minutes ago must not see it.
    let start = RelativeDateTime::Offset(TimeDelta::minutes(10));
    let end = RelativeDateTime::Offset(TimeDelta::minutes(5));
    let block = chdig
        .get_last_query_log(&like("it-window-%"), start, end, 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 0);
}

fn find_rows<K: clickhouse_rs::types::ColumnType>(
    block: &clickhouse_rs::Block<K>,
    column: &str,
    value: &str,
) -> Vec<usize> {
    (0..block.row_count())
        .filter(|&i| {
            block
                .get::<String, _>(i, column)
                .map(|v| v == value)
                .unwrap_or(false)
        })
        .collect()
}

async fn test_processlist_and_kill_query() {
    let Some(server) = common::server() else {
        return;
    };
    let mut child = server.spawn_query(
        "it-proc-1",
        "SELECT sum(sleep(0.5)) FROM numbers(240) SETTINGS max_block_size=1",
    );

    let chdig = server.chdig().await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let block = chdig
            .get_processlist(like("it-proc-%"), 100, None)
            .await
            .unwrap();
        if block.row_count() == 1 {
            assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-proc-1");
            assert_eq!(block.get::<String, _>(0, "user").unwrap(), "default");
            assert!(block.get::<f64, _>(0, "elapsed").unwrap() >= 0.0);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "query did not show up in system.processes"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    chdig
        .kill_queries(&["it-proc-1".to_string()])
        .await
        .unwrap();
    // KILL QUERY ... SYNC waits for the query to die, so the client must exit with an error.
    let status = child.wait().unwrap();
    assert!(!status.success());
    let block = chdig
        .get_processlist(like("it-proc-%"), 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 0);
}

async fn test_execute_query() {
    let Some(server) = common::server() else {
        return;
    };
    let chdig = server.chdig().await;
    chdig.execute_query("default", "SELECT 1").await.unwrap();
    assert!(
        chdig
            .execute_query("default", "SELECT throwIf(1)")
            .await
            .is_err()
    );
}

async fn test_explains_and_show_create_table() {
    let Some(server) = common::server() else {
        return;
    };
    server.query("CREATE TABLE default.it_explain (key UInt64) ENGINE=MergeTree ORDER BY key");
    // An empty table is optimized to ReadNothing in the plan.
    server.query("INSERT INTO default.it_explain VALUES (1)");

    let chdig = server.chdig().await;

    let syntax = chdig
        .explain_syntax(
            "default",
            "SELECT key FROM it_explain WHERE 1=1",
            &HashMap::new(),
        )
        .await
        .unwrap();
    assert!(syntax.join("\n").contains("SELECT"), "{syntax:?}");

    let settings = HashMap::from([("max_threads".to_string(), "1".to_string())]);
    let syntax = chdig
        .explain_syntax("default", "SELECT key FROM it_explain", &settings)
        .await
        .unwrap();
    assert!(!syntax.is_empty());

    let plan = chdig
        .explain_plan("default", "SELECT key FROM it_explain")
        .await
        .unwrap();
    assert!(plan.join("\n").contains("ReadFromMergeTree"), "{plan:?}");

    let pipeline = chdig
        .explain_pipeline("default", "SELECT key FROM it_explain")
        .await
        .unwrap();
    assert!(!pipeline.is_empty());

    let graph = chdig
        .explain_pipeline_graph("default", "SELECT key FROM it_explain")
        .await
        .unwrap();
    assert!(graph.join("\n").contains("digraph"), "{graph:?}");

    let indexes = chdig
        .explain_plan_indexes("default", "SELECT key FROM it_explain WHERE key = 1")
        .await
        .unwrap();
    assert!(indexes.join("\n").contains("it_explain"), "{indexes:?}");

    let create = chdig
        .show_create_table("default", "it_explain")
        .await
        .unwrap();
    assert!(create.contains("ENGINE = MergeTree"), "{create}");
}

async fn test_text_log() {
    let Some(server) = common::server_with_table("text_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.text_log
            (hostname, event_date, event_time, event_time_microseconds,
             thread_id, level, logger_name, query_id, message)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 1, 'Information', 'ITLogger', 'it-text-1',
             'it info message'),
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 1, 'Trace', 'ITLogger', 'it-text-1',
             'it trace message')
        "#,
    );

    let chdig = server.chdig().await;
    let args = TextLogArguments {
        query_ids: Some(vec!["it-text-1".to_string()]),
        query_ids_subquery: None,
        logger_names: None,
        hostname: None,
        message_filter: None,
        max_level: None,
        start: Local::now() - TimeDelta::minutes(10),
        end: RelativeDateTime::Now,
        limit: None,
    };

    let collect_logs = async |args: &TextLogArguments| {
        let mut blocks = Vec::new();
        chdig
            .get_query_logs(args, async |block| {
                blocks.push(block);
                true
            })
            .await
            .unwrap();
        blocks
    };

    let blocks = collect_logs(&args).await;
    assert_eq!(blocks.iter().map(|b| b.row_count()).sum::<usize>(), 2);
    assert_eq!(
        blocks[0].get::<String, _>(0, "logger_name").unwrap(),
        "ITLogger"
    );

    let blocks = collect_logs(&TextLogArguments {
        max_level: Some("Information".to_string()),
        ..args.clone()
    })
    .await;
    assert_eq!(blocks.iter().map(|b| b.row_count()).sum::<usize>(), 1);
    assert_eq!(
        column_as_string(&blocks[0], 0, "level").unwrap(),
        "Information"
    );

    let blocks = collect_logs(&TextLogArguments {
        message_filter: Some("trace message".to_string()),
        ..args.clone()
    })
    .await;
    assert_eq!(blocks.iter().map(|b| b.row_count()).sum::<usize>(), 1);
    assert_eq!(
        blocks[0].get::<String, _>(0, "message").unwrap(),
        "it trace message"
    );
}

async fn test_flamegraph() {
    let Some(server) = common::server_with_table("trace_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.trace_log
            (hostname, event_date, event_time, event_time_microseconds,
             trace_type, thread_id, query_id, trace, symbols, size)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'CPU', 1, 'it-flame-1', [101, 102],
             ['it_leaf', 'it_main'], 0),
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'CPU', 1, 'it-flame-1', [101, 102],
             ['it_leaf', 'it_main'], 0),
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'Memory', 1, 'it-flame-1', [101, 102],
             ['it_leaf', 'it_main'], -4096)
        "#,
    );

    let chdig = server.chdig().await;
    let query_ids = vec!["it-flame-1".to_string()];

    let block = chdig
        .get_flamegraph(TraceType::CPU, Some(&query_ids), None, None, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1);
    assert_eq!(
        block.get::<String, _>(0, "human_trace").unwrap(),
        "it_main;it_leaf"
    );
    assert_eq!(block.get::<u64, _>(0, "weight").unwrap(), 2);

    let block = chdig
        .get_flamegraph(TraceType::Memory, Some(&query_ids), None, None, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<u64, _>(0, "weight").unwrap(), 4096);
}

async fn test_stack_traces_for_perfetto() {
    let Some(server) = common::server_with_table("trace_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.trace_log
            (hostname, event_date, event_time, event_time_microseconds,
             trace_type, thread_id, query_id, trace, symbols, size)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'CPU', 7, 'it-stack-1', [101, 102],
             ['it_leaf', 'it_main'], 0)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let samples = fetch_streamed!(
        chdig,
        stack_trace_samples_for_perfetto(Some(&["it-stack-1".to_string()]), start, end)
    );
    let stacks = fetch_streamed!(
        chdig,
        stack_traces_for_perfetto(Some(&["it-stack-1".to_string()]), start, end)
    );
    assert_eq!(samples.row_count(), 1);
    assert_eq!(column_as_string(&samples, 0, "trace_type").unwrap(), "CPU");
    assert_eq!(stacks.row_count(), 1);
    assert_eq!(
        stacks.get::<Vec<String>, _>(0, "stack").unwrap(),
        vec!["it_main".to_string(), "it_leaf".to_string()]
    );
    // Samples reference stacks via (host_name, stack_hash)
    assert_eq!(
        samples.get::<u64, _>(0, "stack_hash").unwrap(),
        stacks.get::<u64, _>(0, "stack_hash").unwrap()
    );
    assert_eq!(
        samples.get::<String, _>(0, "host_name").unwrap(),
        stacks.get::<String, _>(0, "host_name").unwrap()
    );
}

async fn test_stack_traces_by_thread_for_perfetto() {
    let Some(server) = common::server_with_table("trace_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.trace_log
            (hostname, event_date, event_time, event_time_microseconds,
             trace_type, thread_id, thread_name, query_id, trace, symbols, size)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'CPU', 909090, 'ITStackThread',
             'it-stack-thread-1', [201, 202], ['it_thread_leaf', 'it_thread_main'], 0)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let samples = fetch_streamed!(
        chdig,
        stack_trace_samples_for_perfetto(Some(&["it-stack-thread-1".to_string()]), start, end)
    );
    let stacks = fetch_streamed!(
        chdig,
        stack_traces_for_perfetto(Some(&["it-stack-thread-1".to_string()]), start, end)
    );
    assert_eq!(samples.row_count(), 1);
    assert_eq!(
        samples.get::<u64, _>(0, "thread_id").unwrap(),
        909090,
        "thread_id should be selected"
    );
    assert_eq!(
        samples.get::<String, _>(0, "thread_name").unwrap(),
        "ITStackThread"
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stack_by_thread.pftrace");
    let mut builder = PerfettoTraceBuilder::new(path.clone(), true, false, true, false).unwrap();
    builder.add_stack_frames(&stacks);
    builder.add_stack_samples(&samples);
    builder.build().unwrap();

    let bytes = std::fs::read(&path).unwrap();
    let trace = Trace::parse_from_bytes(&bytes).unwrap();

    let mut found_thread = false;
    for pkt in &trace.packet {
        if let Some(Data::ThreadDescriptor(td)) = &pkt.data
            && td.tid == Some(909090)
        {
            found_thread = true;
            assert!(
                td.thread_name
                    .as_deref()
                    .unwrap_or_default()
                    .ends_with("CPU Samples: ITStackThread (909090)"),
                "unexpected thread_name: {:?}",
                td.thread_name
            );
        }
    }
    assert!(
        found_thread,
        "expected a ThreadDescriptor keyed by the real thread_id"
    );
}

async fn test_trace_log_counters_for_perfetto() {
    let Some(server) = common::server_with_table("trace_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.trace_log
            (hostname, event_date, event_time, event_time_microseconds,
             trace_type, thread_id, query_id, event, increment)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'ProfileEvent', 1, 'it-cnt-1', 'SelectedRows', 42)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(
        chdig,
        trace_log_counters_for_perfetto(Some(&["it-cnt-1".to_string()]), start, end)
    );
    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<String, _>(0, "event").unwrap(), "SelectedRows");
    assert_eq!(block.get::<i64, _>(0, "increment").unwrap(), 42);
}

// merge() can resolve trace_log.trace_type to a plain Int8 when the underlying tables' Enum8
// definitions don't line up (e.g. --history spanning ClickHouse versions that added new trace
// types); real reproduction of that would need two tables with mismatched Enum8 defs, so instead
// ClickHouseOptions::trace_type_cast forces the decision directly (see ClickHouse::new()).
async fn test_trace_type_cast_quirk_variations() {
    let Some(server) = common::server_with_table("trace_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.trace_log
            (hostname, event_date, event_time, event_time_microseconds,
             trace_type, thread_id, query_id, trace, symbols, size, event, increment)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'CPU', 1, 'it-cast-1', [101, 102],
             ['it_leaf', 'it_main'], 0, '', 0),
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'ProfileEvent', 1, 'it-cast-1', [],
             [], 0, 'SelectedRows', 42)
        "#,
    );

    let (start, end) = perfetto_window();
    let query_ids = vec!["it-cast-1".to_string()];

    // None: auto-detected via system.columns - the fixture's trace_log is a real Enum8, so no
    // cast is applied. Some(true): force the cast on, as if merge() had resolved trace_type to
    // Int8. Every trace_type-filtering query must return the same rows either way, since
    // CAST(trace_type, Enum8(...)) against an already-Enum8 column is a no-op.
    for trace_type_cast in [None, Some(true)] {
        let chdig = ClickHouse::new(ClickHouseOptions {
            trace_type_cast,
            ..server.chdig_options()
        })
        .await
        .unwrap();
        assert_eq!(
            chdig.trace_type_cast_applied(),
            trace_type_cast.unwrap_or(false),
            "trace_type_cast_applied() mismatch for override {trace_type_cast:?}"
        );

        let flame = chdig
            .get_flamegraph(TraceType::CPU, Some(&query_ids), None, None, None)
            .await
            .unwrap();
        assert_eq!(
            flame.row_count(),
            1,
            "get_flamegraph mismatch for override {trace_type_cast:?}"
        );

        let counters = fetch_streamed!(
            chdig,
            trace_log_counters_for_perfetto(Some(&query_ids), start, end)
        );
        assert_eq!(
            counters.row_count(),
            1,
            "trace_log_counters_for_perfetto mismatch for override {trace_type_cast:?}"
        );
        assert_eq!(
            counters.get::<String, _>(0, "event").unwrap(),
            "SelectedRows"
        );

        // ProfileEvent rows are exported as samples too (events flamegraph), so the
        // fixture's counter row shows up here alongside the CPU one.
        let samples = fetch_streamed!(
            chdig,
            stack_trace_samples_for_perfetto(Some(&query_ids), start, end)
        );
        assert_eq!(
            samples.row_count(),
            2,
            "stack_trace_samples_for_perfetto mismatch for override {trace_type_cast:?}"
        );
        let mut trace_types: Vec<String> = (0..samples.row_count())
            .map(|i| column_as_string(&samples, i, "trace_type").unwrap())
            .collect();
        trace_types.sort();
        assert_eq!(trace_types, ["CPU", "ProfileEvent"]);
    }
}

async fn test_queries_for_perfetto() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log("it-pq-1", "it_user_pq", 200, "SELECT 1 FROM it_pq");

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(
        chdig,
        queries_for_perfetto(start, end, &Some(vec!["it-pq-1".to_string()]))
    );
    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-pq-1");
    assert_eq!(block.get::<f64, _>(0, "elapsed").unwrap(), 0.2);
}

async fn test_perfetto_query_scope() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log("it-scope-1", "it_user_scope", 100, "SELECT 1 FROM it_scope");
    // A child query of it-scope-1 (e.g. a remote query on another shard).
    server.query(
        r#"
        INSERT INTO system.query_log
            (hostname, type, event_date, event_time, event_time_microseconds,
             query_start_time, query_start_time_microseconds, query_duration_ms,
             current_database, query, query_id, initial_query_id, is_initial_query,
             user, initial_user)
        VALUES
            (hostName(), 'QueryFinish', toDate(now() - INTERVAL 1 MINUTE),
             now() - INTERVAL 1 MINUTE, now64(6) - INTERVAL 1 MINUTE,
             now() - INTERVAL 1 MINUTE, now64(6) - INTERVAL 1 MINUTE, 50,
             'default', 'SELECT 2 FROM it_scope', 'it-scope-2', 'it-scope-1', 0,
             'it_user_scope', 'it_user_scope')
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let scope = chdig
        .get_perfetto_query_scope("it-scope-1", start, end)
        .await
        .unwrap();
    let mut query_ids = scope.query_ids.unwrap();
    query_ids.sort();
    assert_eq!(query_ids, vec!["it-scope-1", "it-scope-2"]);
    assert!(scope.start <= scope.end);
}

async fn test_metric_log_for_perfetto() {
    let Some(server) = common::server_with_table("metric_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.metric_log
            (event_date, event_time, event_time_microseconds,
             ProfileEvent_Query, CurrentMetric_Query)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 5, 2)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let rows = parse_metric_log_block(&fetch_streamed!(chdig, metric_log_for_perfetto(start, end)));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].profile_events["Query"], 5);
    assert_eq!(rows[0].current_metrics["Query"], 2);
    assert!(rows[0].timestamp_ns > 0);
}

async fn test_asynchronous_metric_log_for_perfetto() {
    let Some(server) = common::server_with_table("asynchronous_metric_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.asynchronous_metric_log
            (event_date, event_time, metric, value)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE, 'ITTestMetric', 1.5)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, asynchronous_metric_log_for_perfetto(start, end));
    let rows = find_rows(&block, "metric", "ITTestMetric");
    assert_eq!(rows.len(), 1);
    assert_eq!(block.get::<f64, _>(rows[0], "value").unwrap(), 1.5);
}

async fn test_part_log_for_perfetto() {
    let Some(server) = common::server_with_table("part_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.part_log
            (hostname, event_type, event_date, event_time, event_time_microseconds,
             duration_ms, database, table, part_name, rows, size_in_bytes, query_id)
        VALUES
            (hostName(), 'NewPart', toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 10, 'default', 'it_part', 'all_1_1_0', 100, 1024,
             'it-part-1')
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(
        chdig,
        part_log_for_perfetto(Some(&["it-part-1".to_string()]), start, end)
    );
    assert_eq!(block.row_count(), 1);
    assert_eq!(
        column_as_string(&block, 0, "event_type").unwrap(),
        "NewPart"
    );
    assert_eq!(block.get::<String, _>(0, "part_name").unwrap(), "all_1_1_0");
    assert_eq!(block.get::<u64, _>(0, "rows").unwrap(), 100);
}

async fn test_otel_spans_for_perfetto() {
    let Some(server) = common::server_with_table("opentelemetry_span_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.opentelemetry_span_log
            (trace_id, span_id, parent_span_id, operation_name,
             start_time_us, finish_time_us, event_date, attribute)
        VALUES
            (generateUUIDv4(), 1, 0, 'ITSpan',
             toUnixTimestamp64Micro(now64(6) - INTERVAL 1 MINUTE),
             toUnixTimestamp64Micro(now64(6) - INTERVAL 1 MINUTE) + 1000,
             today(), map('clickhouse.query_id', 'it-otel-1'))
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(
        chdig,
        otel_spans_for_perfetto(Some(&["it-otel-1".to_string()]), start, end)
    );
    assert_eq!(block.row_count(), 1);
    assert_eq!(
        block.get::<String, _>(0, "operation_name").unwrap(),
        "ITSpan"
    );
    assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-otel-1");
}

async fn test_text_log_android_for_perfetto() {
    let Some(server) = common::server_with_table("text_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.text_log
            (hostname, event_date, event_time, event_time_microseconds,
             thread_id, thread_name, level, logger_name, query_id, message)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 424242, 'ITAndroidThread', 'Information',
             'ITAndroidLogger', 'it-android-1', 'it android message')
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(
        chdig,
        text_log_for_perfetto(Some(&["it-android-1".to_string()]), start, end)
    );
    assert_eq!(block.row_count(), 1);
    let host_name: String = block.get(0, "host_name").unwrap();
    assert!(!host_name.is_empty());

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("android.pftrace");
    let mut builder = PerfettoTraceBuilder::new(path.clone(), false, true, false, false).unwrap();
    builder.add_text_logs(&block);
    builder.build().unwrap();

    let bytes = std::fs::read(&path).unwrap();
    let trace = Trace::parse_from_bytes(&bytes).unwrap();

    let mut host_pid = None;
    for pkt in &trace.packet {
        if let Some(Data::ProcessTree(pt)) = &pkt.data {
            for p in &pt.processes {
                if p.cmdline.iter().any(|c| c == &host_name) {
                    host_pid = p.pid;
                }
            }
        }
    }
    let host_pid = host_pid.expect("expected a ProcessTree entry naming the log's hostname");

    let mut found_thread_name = false;
    for pkt in &trace.packet {
        if let Some(Data::ProcessTree(pt)) = &pkt.data {
            for t in &pt.threads {
                if t.tid == Some(424242) && t.tgid == Some(host_pid) {
                    assert_eq!(t.name.as_deref(), Some("ITAndroidThread"));
                    found_thread_name = true;
                }
            }
        }
    }
    assert!(
        found_thread_name,
        "expected a ProcessTree entry naming the log's thread_name"
    );

    let mut found_event = false;
    for pkt in &trace.packet {
        if let Some(Data::AndroidLog(alp)) = &pkt.data {
            for evt in &alp.events {
                if evt.pid == Some(host_pid) {
                    found_event = true;
                    assert_eq!(evt.tid, Some(424242), "thread_id should map to TID");
                }
            }
        }
    }
    assert!(
        found_event,
        "expected an AndroidLog event referencing the host's synthetic pid"
    );
}

async fn test_asynchronous_insert_log_for_perfetto() {
    let Some(server) = common::server_with_table("asynchronous_insert_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.asynchronous_insert_log
            (event_date, event_time, event_time_microseconds, database, table, format,
             query_id, bytes, status, flush_time, flush_time_microseconds)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'default', 'it_ai', 'Values',
             'it-ai-1', 10, 'Ok', now() - INTERVAL 1 MINUTE, now64(6) - INTERVAL 1 MINUTE)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, asynchronous_insert_log_for_perfetto(start, end));
    let rows = find_rows(&block, "query_id", "it-ai-1");
    assert_eq!(rows.len(), 1);
    assert_eq!(column_as_string(&block, rows[0], "status").unwrap(), "Ok");
    assert_eq!(block.get::<String, _>(rows[0], "table").unwrap(), "it_ai");
}

async fn test_error_log_for_perfetto() {
    let Some(server) = common::server_with_table("error_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.error_log
            (event_date, event_time, code, error, value, remote)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             60, 'UNKNOWN_TABLE', 3, 0)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, error_log_for_perfetto(start, end));
    let rows = find_rows(&block, "error", "UNKNOWN_TABLE");
    assert_eq!(rows.len(), 1);
    assert_eq!(block.get::<u64, _>(rows[0], "value").unwrap(), 3);
}

async fn test_blob_storage_log_for_perfetto() {
    let Some(server) = common::server_with_table("blob_storage_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.blob_storage_log
            (event_date, event_time, event_time_microseconds, event_type,
             query_id, disk_name, bucket, remote_path, data_size)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'Upload',
             'it-blob-1', 's3', 'it-bucket', 'it/path', 100)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, blob_storage_log_for_perfetto(start, end));
    let rows = find_rows(&block, "query_id", "it-blob-1");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        block.get::<String, _>(rows[0], "bucket").unwrap(),
        "it-bucket"
    );
    assert_eq!(block.get::<u64, _>(rows[0], "data_size").unwrap(), 100);
}

async fn test_session_log_for_perfetto() {
    let Some(server) = common::server_with_table("session_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.session_log
            (type, event_date, event_time, event_time_microseconds, user,
             auth_type, interface, client_address, client_name)
        VALUES
            ('LoginSuccess', toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'it_sess',
             'NO_PASSWORD', 'TCP', toIPv6('::1'), 'it client')
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, session_log_for_perfetto(start, end));
    let rows = find_rows(&block, "user", "it_sess");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        column_as_string(&block, rows[0], "type").unwrap(),
        "LoginSuccess"
    );
    assert_eq!(
        column_as_string(&block, rows[0], "interface").unwrap(),
        "TCP"
    );
}

async fn test_background_schedule_pool_log() {
    let Some(server) = common::server_with_table("background_schedule_pool_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.background_schedule_pool_log
            (event_date, event_time, event_time_microseconds, log_name,
             database, table, query_id, duration_ms)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'ITPool', 'default', 'it_bg', 'it-bg-1', 5)
        "#,
    );

    let chdig = server.chdig().await;

    let (start, end) = window();
    let query_ids = chdig
        .get_background_schedule_pool_query_ids(
            Some("ITPool".to_string()),
            "default".to_string(),
            "it_bg".to_string(),
            start,
            end,
            None,
        )
        .await
        .unwrap();
    assert_eq!(query_ids, vec!["it-bg-1"]);

    let (start, end) = window();
    let query_ids = chdig
        .get_background_schedule_pool_query_ids(
            None,
            "default".to_string(),
            "it_bg".to_string(),
            start,
            end,
            None,
        )
        .await
        .unwrap();
    assert_eq!(query_ids, vec!["it-bg-1"]);

    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, background_schedule_pool_log_for_perfetto(start, end));
    let rows = find_rows(&block, "query_id", "it-bg-1");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        block.get::<String, _>(rows[0], "log_name").unwrap(),
        "ITPool"
    );
}

async fn test_query_metrics_for_perfetto() {
    let Some(server) = common::server_with_table("query_metric_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.query_metric_log
            (event_date, event_time, event_time_microseconds, query_id,
             memory_usage, peak_memory_usage, ProfileEvent_SelectedRows)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'it-qm-1', 123, 456, 7)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let rows = parse_query_metric_log_block(&fetch_streamed!(
        chdig,
        query_metric_log_for_perfetto(Some(&["it-qm-1".to_string()]), start, end)
    ));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].memory_usage, 123);
    assert_eq!(rows[0].peak_memory_usage, 456);
    assert_eq!(rows[0].profile_events["SelectedRows"], 7);
}

async fn test_query_thread_log_for_perfetto() {
    let Some(server) = common::server_with_table("query_thread_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.query_thread_log
            (hostname, event_date, event_time, event_time_microseconds, query_id,
             thread_name, thread_id, query_duration_ms, peak_memory_usage)
        VALUES
            (hostName(), toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             now64(6) - INTERVAL 1 MINUTE, 'it-qt-1', 'ITThread', 1, 10, 99)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(
        chdig,
        query_thread_log_for_perfetto(Some(&["it-qt-1".to_string()]), start, end)
    );
    assert_eq!(block.row_count(), 1);
    assert_eq!(
        block.get::<String, _>(0, "thread_name").unwrap(),
        "ITThread"
    );
    assert_eq!(block.get::<i64, _>(0, "peak_memory_usage").unwrap(), 99);
}

async fn test_s3_queue_log_for_perfetto() {
    let Some(server) = common::server_with_table("s3queue_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.s3queue_log
            (event_date, event_time, database, table, file_name, rows_processed,
             status, processing_start_time, processing_end_time)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             'default', 'it_s3q', 'it.csv', 5,
             'Processed', now() - INTERVAL 1 MINUTE, now() - INTERVAL 1 MINUTE)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, s3_queue_log_for_perfetto(start, end));
    let rows = find_rows(&block, "file_name", "it.csv");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        column_as_string(&block, rows[0], "status").unwrap(),
        "Processed"
    );
    assert_eq!(block.get::<u64, _>(rows[0], "rows_processed").unwrap(), 5);
}

async fn test_azure_queue_log_for_perfetto() {
    let Some(server) = common::server_with_table("azure_queue_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.azure_queue_log
            (event_date, event_time, database, table, file_name, rows_processed,
             status, processing_start_time, processing_end_time)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             'default', 'it_azq', 'it.csv', 5,
             'Processed', now() - INTERVAL 1 MINUTE, now() - INTERVAL 1 MINUTE)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, azure_queue_log_for_perfetto(start, end));
    let rows = find_rows(&block, "file_name", "it.csv");
    assert_eq!(rows.len(), 1);
    assert_eq!(block.get::<String, _>(rows[0], "table").unwrap(), "it_azq");
}

async fn test_aggregated_zookeeper_log_for_perfetto() {
    let Some(server) = common::server_with_table("aggregated_zookeeper_log") else {
        return;
    };
    server.query(
        r#"
        INSERT INTO system.aggregated_zookeeper_log
            (event_date, event_time, session_id, parent_path, operation, count)
        VALUES
            (toDate(now() - INTERVAL 1 MINUTE), now() - INTERVAL 1 MINUTE,
             7, '/it', 'Get', 3)
        "#,
    );

    let chdig = server.chdig().await;
    let (start, end) = perfetto_window();
    let block = fetch_streamed!(chdig, aggregated_zookeeper_log_for_perfetto(start, end));
    let rows = find_rows(&block, "parent_path", "/it");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        column_as_string(&block, rows[0], "operation").unwrap(),
        "Get"
    );
    assert_eq!(block.get::<u64, _>(rows[0], "count").unwrap(), 3);
}

async fn test_warnings_and_cluster_hosts() {
    let Some(server) = common::server() else {
        return;
    };
    let chdig = server.chdig().await;
    // No assertions on the content - just that the queries work.
    chdig.get_warnings().await.unwrap();
    // No --cluster option means no hosts.
    assert!(chdig.get_cluster_hosts().await.unwrap().is_empty());
}

async fn test_history() {
    let Some(server) = common::server() else {
        return;
    };
    // A rotated log table, only visible through merge() with --history
    server.query("CREATE TABLE IF NOT EXISTS system.query_log_0 AS system.query_log");
    server.insert_query_log_into(
        "system.query_log_0",
        "it-hist-0",
        "it_user_hist",
        100,
        "SELECT 0 FROM it_hist",
    );
    server.insert_query_log("it-hist-1", "it_user_hist", 100, "SELECT 1 FROM it_hist");

    // Without --history only the live table is visible
    let chdig = server.chdig().await;
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-hist-%"), start, end, 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-hist-1");

    let chdig = ClickHouse::new(ClickHouseOptions {
        history: true,
        ..server.chdig_options()
    })
    .await
    .unwrap();
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-hist-%"), start, end, 100, None)
        .await
        .unwrap();
    let mut query_ids: Vec<String> = (0..block.row_count())
        .map(|i| block.get::<String, _>(i, "query_id").unwrap())
        .collect();
    query_ids.sort();
    assert_eq!(query_ids, vec!["it-hist-0", "it-hist-1"]);
}

async fn test_cluster() {
    let Some(server) = common::server() else {
        return;
    };
    server.insert_query_log("it-clu-1", "it_user_clu", 100, "SELECT 1 FROM it_clu");

    let chdig = ClickHouse::new(ClickHouseOptions {
        cluster: Some(common::CLUSTER.to_string()),
        ..server.chdig_options()
    })
    .await
    .unwrap();

    // Both "replicas" are the same server, so clusterAllReplicas() must return the row twice
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-clu-%"), start, end, 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 2);
    for i in 0..block.row_count() {
        assert_eq!(block.get::<String, _>(i, "query_id").unwrap(), "it-clu-1");
    }

    // DISTINCT hostName() collapses the two replicas into one host
    let hosts = chdig.get_cluster_hosts().await.unwrap();
    assert_eq!(hosts.len(), 1);
}

async fn test_hosts_summary() {
    let Some(server) = common::server() else {
        return;
    };

    // Not a cluster: nothing per host
    let chdig = server.chdig().await;
    assert!(chdig.get_hosts_summary().await.unwrap().is_empty());

    let chdig = ClickHouse::new(ClickHouseOptions {
        cluster: Some(common::CLUSTER.to_string()),
        ..server.chdig_options()
    })
    .await
    .unwrap();
    // Both "replicas" are the same host, so one (doubled) row
    let hosts = chdig.get_hosts_summary().await.unwrap();
    assert_eq!(hosts.len(), 1);
    let host = &hosts[0];
    assert!(!host.host.is_empty());
    assert!(host.uptime > 0);
    assert!(host.memory_total > 0);
    assert!(host.memory_resident > 0);
    assert!(host.cpu.count > 0);
    assert!(host.threads_total > 0);
    // The summary query itself is running on the host
    assert!(host.queries > 0);
}

async fn test_history_with_cluster() {
    let Some(server) = common::server() else {
        return;
    };
    server.query("CREATE TABLE IF NOT EXISTS system.query_log_0 AS system.query_log");
    server.insert_query_log_into(
        "system.query_log_0",
        "it-histclu-0",
        "it_user_histclu",
        100,
        "SELECT 0 FROM it_histclu",
    );
    server.insert_query_log(
        "it-histclu-1",
        "it_user_histclu",
        100,
        "SELECT 1 FROM it_histclu",
    );

    let chdig = ClickHouse::new(ClickHouseOptions {
        history: true,
        cluster: Some(common::CLUSTER.to_string()),
        ..server.chdig_options()
    })
    .await
    .unwrap();

    // clusterAllReplicas() over merge(): both rotated tables, each row from both "replicas"
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-histclu-%"), start, end, 100, None)
        .await
        .unwrap();
    let mut query_ids: Vec<String> = (0..block.row_count())
        .map(|i| block.get::<String, _>(i, "query_id").unwrap())
        .collect();
    query_ids.sort();
    assert_eq!(
        query_ids,
        vec![
            "it-histclu-0",
            "it-histclu-0",
            "it-histclu-1",
            "it-histclu-1"
        ]
    );
}

async fn test_custom_database() {
    let Some(server) = common::server() else {
        return;
    };
    server.query("CREATE DATABASE IF NOT EXISTS it_db");
    server.query("CREATE TABLE IF NOT EXISTS it_db.query_log AS system.query_log");
    server.insert_query_log_into(
        "it_db.query_log",
        "it-db-0",
        "it_user_db",
        100,
        "SELECT 0 FROM it_db",
    );
    server.insert_query_log("it-db-1", "it_user_db", 100, "SELECT 1 FROM it_db");

    // With --database only the custom database is visible, not system
    let chdig = ClickHouse::new(ClickHouseOptions {
        database: Some("it_db".to_string()),
        ..server.chdig_options()
    })
    .await
    .unwrap();
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-db-%"), start, end, 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-db-0");
}

async fn test_database_from_url() {
    let Some(server) = common::server() else {
        return;
    };
    server.query("CREATE DATABASE IF NOT EXISTS it_db_url");
    server.query("CREATE TABLE IF NOT EXISTS it_db_url.query_log AS system.query_log");
    server.insert_query_log_into(
        "it_db_url.query_log",
        "it-urldb-0",
        "it_user_urldb",
        100,
        "SELECT 0 FROM it_urldb",
    );
    server.insert_query_log("it-urldb-1", "it_user_urldb", 100, "SELECT 1 FROM it_urldb");

    // Full options parsing: the database from the URL must end up as the system tables database.
    // The empty config files keep it hermetic (no user configs from default paths).
    let options = chdig::interpreter::options::parse_from([
        "chdig",
        "--url",
        &format!("tcp://default@127.0.0.1:{}/it_db_url", server.tcp_port),
        "--chdig-config",
        "tests/configs/chdig_empty.yaml",
        "--config",
        "tests/configs/empty.xml",
    ])
    .unwrap();
    assert_eq!(options.clickhouse.database.as_deref(), Some("it_db_url"));

    let chdig = ClickHouse::new(options.clickhouse).await.unwrap();
    let (start, end) = window();
    let block = chdig
        .get_last_query_log(&like("it-urldb-%"), start, end, 100, None)
        .await
        .unwrap();
    assert_eq!(block.row_count(), 1);
    assert_eq!(block.get::<String, _>(0, "query_id").unwrap(), "it-urldb-0");
}

async fn test_pastila_upload() {
    let Some(server) = common::server() else {
        return;
    };
    server.query("CREATE DATABASE IF NOT EXISTS paste");
    server.query(
        "CREATE TABLE IF NOT EXISTS paste.data (fingerprint_hex String, hash_hex String, content String, is_encrypted UInt8) ENGINE = MergeTree ORDER BY ()",
    );

    let content = "chdig pastila upload test\n".repeat(1000);
    // With and without compression of the native protocol (LZ4 + CityHash checksum of the
    // INSERT block, verified by the server)
    for compression in ["none", "lz4"] {
        let config = PastilaConfig {
            clickhouse_host: format!(
                "tcp://default@127.0.0.1:{}/?compression={}",
                server.tcp_port, compression
            ),
            url: "https://pastila.example/".to_string(),
            compress: false,
        };
        let url = upload_encrypted(&content, &config, ".txt", |_| {})
            .await
            .unwrap();

        // {url}/?{fingerprint}/{hash}.txt#{key}GCM
        let (location, key) = url.split_once('#').unwrap();
        let key = key.strip_suffix("GCM").unwrap();
        let (fingerprint, hash) = location
            .strip_prefix("https://pastila.example/?")
            .and_then(|l| l.strip_suffix(".txt"))
            .and_then(|l| l.split_once('/'))
            .unwrap();

        // The same hash check as the pastila has (in CONSTRAINT), plus decryption
        let decrypted = server.query(&format!(
            "WITH base64Decode('{key}') AS key
            SELECT decrypt('aes-128-gcm', base64Decode(content), key, substring(key, 1, 12))
            FROM paste.data
            WHERE fingerprint_hex = '{fingerprint}' AND hash_hex = '{hash}'
                AND lower(hex(sipHash128(content))) = hash_hex AND is_encrypted
            FORMAT TSVRaw"
        ));
        assert_eq!(decrypted, content.trim_end(), "compression={compression}");
    }
}

common::integration_tests!(
    test_connect_and_version,
    test_related_tables,
    test_summary,
    test_last_query_log,
    test_last_query_log_normalized_query,
    test_last_query_log_query_kind,
    test_query_patterns,
    test_slow_query_log,
    test_query_log_additional_table_filters_quirk_variations,
    test_query_log_out_of_window,
    test_processlist_and_kill_query,
    test_execute_query,
    test_explains_and_show_create_table,
    test_text_log,
    test_flamegraph,
    test_stack_traces_for_perfetto,
    test_stack_traces_by_thread_for_perfetto,
    test_trace_log_counters_for_perfetto,
    test_trace_type_cast_quirk_variations,
    test_queries_for_perfetto,
    test_perfetto_query_scope,
    test_metric_log_for_perfetto,
    test_asynchronous_metric_log_for_perfetto,
    test_part_log_for_perfetto,
    test_otel_spans_for_perfetto,
    test_text_log_android_for_perfetto,
    test_asynchronous_insert_log_for_perfetto,
    test_error_log_for_perfetto,
    test_blob_storage_log_for_perfetto,
    test_session_log_for_perfetto,
    test_background_schedule_pool_log,
    test_query_metrics_for_perfetto,
    test_query_thread_log_for_perfetto,
    test_s3_queue_log_for_perfetto,
    test_azure_queue_log_for_perfetto,
    test_aggregated_zookeeper_log_for_perfetto,
    test_warnings_and_cluster_hosts,
    test_history,
    test_cluster,
    test_hosts_summary,
    test_history_with_cluster,
    test_custom_database,
    test_database_from_url,
    test_pastila_upload,
);
