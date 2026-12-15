// pub for integration tests (tests/)
pub mod common;
pub mod interpreter;
pub mod model;
pub mod pastila;
mod sql_lexer;
pub mod tui;
mod utils;
// pub for integration tests (tests/)
pub use tui::views::providers::query_patterns::query_patterns_sql;

mod bin;
pub use bin::chdig_build_app;
pub use bin::chdig_main;
pub use bin::chdig_main_async;
pub use bin::chdig_tui_async;
