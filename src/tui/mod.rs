//! Retained-component TUI framework over ratatui.
//!
//! Components own their state. Cross-component communication uses small
//! state bindings and weak typed handles. Input follows the focus path;
//! workers publish snapshots or enter the event loop through `UiSink`.

pub mod actions;
pub mod app;
pub mod checkbox;
pub mod clipboard;
pub mod component;
pub mod dialog;
pub mod edit;
pub mod event;
pub mod fuzzy;
pub mod highlight;
pub mod linear;
pub mod logger;
pub mod mux;
pub mod navigation;
pub mod panel;
pub mod prompt;
pub mod provider;
pub mod resize;
pub mod scroll;
pub mod select;
pub mod style;
pub mod tabs;
pub mod text;
pub mod text_search;
pub mod views;
pub mod workspace;

pub use app::{App, LayerId, TerminalGuard, UiCallback, UiSink};
pub use component::{Boxed, Canvas, Component, DummyView, FocusId, OnEventView};
pub use dialog::Dialog;
pub use edit::EditView;
pub use event::{Callback, Event, EventResult, Key, MouseButton, MouseEvent};
pub use fuzzy::{fuzzy_actions, fuzzy_select_strings};
pub use highlight::highlight_sql;
pub use linear::LinearLayout;
pub use mux::Mux;
pub use navigation::Navigation;
pub use panel::Panel;
pub use prompt::{show_bottom_prompt, submit_on_enter};
pub use provider::{ViewProvider, ViewRegistry};
pub use resize::{Resizable, ResizedView, SizeConstraint};
pub use scroll::{ScrollView, Scrollable};
pub use select::SelectView;
pub use style::StyledString;
pub use tabs::Tabs;
pub use text::TextView;
pub use text_search::TextSearchView;
pub mod state;
pub use state::{Inbox, State, ViewHandle};
