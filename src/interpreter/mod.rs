// pub for clickhouse::Columns
mod background_runner;
pub mod clickhouse;
mod clickhouse_quirks;
mod context;
pub mod debug_metrics;
mod query;
mod worker;
pub(crate) use worker::BlockTarget;
// only functions
pub mod flamegraph;
pub mod options;
pub mod perfetto;
pub mod queries_filter;

pub use clickhouse::ClickHouse;
pub use clickhouse::TextLogArguments;
pub use clickhouse_quirks::ClickHouseAvailableQuirks;
pub use clickhouse_quirks::ClickHouseQuirks;
pub use context::Context;
pub use context::ContextArc;
pub use worker::EventOwner;
pub use worker::Worker;
pub use worker::{FlamegraphShareSlot, FlamegraphSlot, FlamegraphSource};
pub(crate) use worker::{
    fetch_and_populate_perfetto_trace, fetch_server_perfetto_sources,
    stream_queries_into_perfetto_trace,
};

pub type WorkerEvent = worker::Event;
pub type Query = query::Query;
pub use query::{PROFILE_EVENTS_PREFIX, ProfileEventUnit, SETTINGS_PREFIX, profile_event_unit};
pub type BackgroundRunner = background_runner::BackgroundRunner;
