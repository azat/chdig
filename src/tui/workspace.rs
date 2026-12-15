//! The root owns the pane tree, header and optional left menu explicitly.
//! A slot is a provider/configuration identity, independent of how that
//! provider composes widgets. Pane IDs survive replacement of their content.
use super::{
    Canvas, Component, Event, EventResult, LinearLayout, State, TextView,
    actions::ViewAction,
    mux::{Id, Layout, Mux},
    style::StyledString,
    views::summary_view::SummaryView,
};
use ratatui::layout::{Rect, Size};
use std::collections::HashMap;

#[derive(Default)]
pub struct AppState {
    pub paused: State<StyledString>,
    pub status: State<StyledString>,
    pub debug: State<StyledString>,
    pub connection: State<StyledString>,
    pub version: State<StyledString>,
}

#[derive(Default)]
pub struct Workspace {
    pub(super) mux: Mux,
    slots: HashMap<Id, String>,
    keys: HashMap<Id, super::ViewHandle<State<Vec<String>>>>,
    queries: HashMap<Id, super::views::queries_view::QueriesHandle>,
    header: Option<LinearLayout>,
    pub(crate) summary: Option<SummaryView>,
    menu: Option<LinearLayout>,
    menu_width: u16,
}

impl Workspace {
    pub(super) fn new(state: &AppState, labels: StyledString, summary: SummaryView) -> Self {
        use super::{DummyView, Resizable};
        let text = |value: &State<StyledString>| TextView::empty().no_wrap().bind(value.clone());
        let header = LinearLayout::horizontal()
            .child(TextView::new(labels).no_wrap())
            .child(text(&state.paused))
            .child(DummyView.full_width())
            .child(text(&state.debug))
            .child(text(&state.status))
            .child(DummyView.fixed_width(1))
            .child(text(&state.connection))
            .child(DummyView.fixed_width(1))
            .child(text(&state.version));
        Self {
            header: Some(header),
            summary: Some(summary),
            ..Self::default()
        }
    }

    pub fn focused_slot(&self) -> Option<&str> {
        self.slots.get(&self.mux.focus()).map(String::as_str)
    }
    pub fn focus_slot(&mut self, slot: &str) -> bool {
        let Some((&id, _)) = self.slots.iter().find(|(_, name)| name.as_str() == slot) else {
            return false;
        };
        self.mux.set_focus(id);
        true
    }
    pub fn layout(&mut self, layout: Layout) -> Vec<Id> {
        self.queries.clear();
        self.keys.clear();
        self.slots.clear();
        self.mux.set_layout(layout)
    }
    pub fn present(&mut self, slot: &str, mut view: impl Component) {
        view.take_focus();
        let id = self.mux.replace_active(view);
        self.queries.remove(&id);
        self.keys.remove(&id);
        self.slots.insert(id, slot.into());
    }
    pub(crate) fn attach_keys(&mut self, handle: super::ViewHandle<State<Vec<String>>>) {
        self.keys.insert(self.mux.focus(), handle);
    }
    pub(crate) fn keys(&self, slot: &str) -> Option<super::ViewHandle<State<Vec<String>>>> {
        let (id, _) = self.slots.iter().find(|(_, name)| name.as_str() == slot)?;
        self.keys.get(id).cloned()
    }
    pub(crate) fn attach_queries(&mut self, handle: super::views::queries_view::QueriesHandle) {
        self.queries.insert(self.mux.focus(), handle);
    }
    pub(crate) fn queries(&self, slot: &str) -> Option<super::views::queries_view::QueriesHandle> {
        let (id, _) = self.slots.iter().find(|(_, name)| name.as_str() == slot)?;
        self.queries.get(id).cloned()
    }
    pub fn close(&mut self, id: Id) -> bool {
        if self.mux.remove_id(id).is_err() {
            return false;
        }
        self.slots.remove(&id);
        self.queries.remove(&id);
        self.keys.remove(&id);
        true
    }
    pub fn close_menu(&mut self) -> bool {
        self.menu.take().is_some()
    }
    pub fn open_menu(&mut self, menu: impl Component) {
        let mut menu = LinearLayout::vertical().child(menu);
        menu.take_focus();
        self.menu = Some(menu);
    }
    pub fn focused_actions(&mut self) -> Vec<ViewAction> {
        let mut actions = Vec::new();
        if let Some(view) = self.mux.active_view_mut() {
            view.actions(&mut actions);
        }
        actions
    }
}

impl Component for Workspace {
    fn draw(&mut self, canvas: &mut Canvas<'_>, mut area: Rect, focused: bool) {
        if let Some(menu) = &mut self.menu {
            self.menu_width = menu
                .required_size(Size::new(area.width, area.height))
                .width
                .min(area.width);
            menu.draw(
                canvas,
                Rect {
                    width: self.menu_width,
                    ..area
                },
                focused,
            );
            area.x += self.menu_width;
            area.width -= self.menu_width;
        }
        if let Some(header) = &mut self.header
            && area.height > 0
        {
            header.draw(canvas, Rect { height: 1, ..area }, false);
            area.y += 1;
            area.height -= 1;
        }
        if let Some(summary) = &mut self.summary {
            let height = summary
                .required_size(Size::new(area.width, area.height))
                .height
                .min(area.height);
            summary.draw(canvas, Rect { height, ..area }, false);
            area.y += height;
            area.height -= height;
        }
        self.mux.draw(canvas, area, focused && self.menu.is_none());
    }
    fn on_event(&mut self, event: &Event) -> EventResult {
        if let Some(menu) = &mut self.menu {
            if !matches!(event, Event::Mouse {position, ..} if position.x >= self.menu_width) {
                return menu.on_event(event);
            }
        }
        if matches!(event, Event::Mouse { .. })
            && let Some(summary) = &mut self.summary
        {
            let result = summary.on_event(event);
            if result.is_consumed() {
                return result;
            }
        }
        self.mux.on_event(event)
    }
    fn refresh(&mut self) -> bool {
        self.mux.refresh()
    }
    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        if let Some(menu) = &mut self.menu {
            f(menu);
        }
        if let Some(header) = &mut self.header {
            f(header);
        }
        if let Some(summary) = &mut self.summary {
            f(summary);
        }
        f(&mut self.mux);
    }
}
