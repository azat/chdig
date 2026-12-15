use crate::common::parse_datetime_or_date;
use crate::interpreter::{
    BackgroundRunner, ContextArc, FlamegraphShareSlot, FlamegraphSource, WorkerEvent,
    options::{ChDigViews, FlamelensPane, LayoutDirection, ResolvedLayout, ResolvedView},
};
use crate::tui::{
    self, App, Component, Dialog, DummyView, EditView, Event, EventResult, Key, LinearLayout,
    OnEventView, Resizable, SelectView, TextView, mux,
    style::{Color, Modifier, Style, StyledString},
    views::flamelens_view::FlamelensView,
};

use chrono::{DateTime, Local};
use ratatui::layout::{Rect, Size};
use std::sync::Arc;

/// Placeholder content of a freshly split pane. It must be focusable so that
/// the view selected in the views menu replaces this pane (present_view
/// targets the focused pane).
struct PaneStub {
    inner: TextView,
}

impl PaneStub {
    fn new() -> Self {
        Self {
            inner: TextView::new("Press F2 to choose a view").center(),
        }
    }
}

impl Component for PaneStub {
    fn draw(&mut self, canvas: &mut tui::Canvas<'_>, area: Rect, focused: bool) {
        self.inner.draw(canvas, area, focused);
    }

    fn required_size(&mut self, max: Size) -> Size {
        max
    }

    fn take_focus(&mut self) -> bool {
        true
    }
}

/// `1` in cluster mode, like top(1): the per-host rows of the summary header
fn toggle_summary_per_host(app: &mut App) {
    let context = app.user_data::<ContextArc>().unwrap().clone();
    let enabled = {
        let mut ctx = context.lock().unwrap();
        ctx.options.view.summary_per_host = !ctx.options.view.summary_per_host;
        ctx.options.view.summary_per_host
    };
    if let Some(view) = &mut app.workspace().summary {
        view.set_per_host(enabled);
    }
}

fn adjust_summary_hosts(app: &mut App, delta: i32) {
    if let Some(view) = &mut app.workspace().summary {
        view.adjust_host_rows(delta);
    }
}

fn toggle_debug_metrics(app: &mut App) {
    let ctx = app.user_data::<ContextArc>().unwrap().clone();
    let metrics = ctx.lock().unwrap().debug_metrics.clone();
    let shown = metrics.toggle_shown();
    // Paint immediately on both transitions so the user sees the toggle take effect
    // without waiting for the next refresh tick (and so stale numbers don't linger on hide).
    if shown {
        app.set_statusbar_debug(metrics.snapshot().to_string());
    } else {
        app.set_statusbar_debug("");
    }
}

/// Converts a resolved layout subtree into a Mux layout of PaneStub leaves
/// (an n-way split folds into nested binary splits), collecting the views in
/// placement order.
fn stub_layout(resolved: &ResolvedLayout, views: &mut Vec<ResolvedView>) -> mux::Layout {
    match resolved {
        ResolvedLayout::View(view) => {
            views.push(view.clone());
            mux::Layout::leaf(PaneStub::new())
        }
        ResolvedLayout::Split {
            direction,
            children,
        } => fold_split(*direction, children, views),
    }
}

fn fold_split(
    direction: LayoutDirection,
    children: &[(f32, ResolvedLayout)],
    views: &mut Vec<ResolvedView>,
) -> mux::Layout {
    if children.len() == 1 {
        return stub_layout(&children[0].1, views);
    }
    let (fraction, head) = &children[0];
    let total: f32 = children.iter().map(|(fraction, _)| fraction).sum();
    let first = stub_layout(head, views);
    let second = fold_split(direction, &children[1..], views);
    mux::Layout::Split {
        orientation: match direction {
            LayoutDirection::Horizontal => mux::Orientation::Horizontal,
            LayoutDirection::Vertical => mux::Orientation::Vertical,
        },
        // The tail's area shrinks at every fold step, so the fraction is
        // relative to what is left, not to the whole split.
        ratio: fraction / total,
        first: Box::new(first),
        second: Box::new(second),
    }
}

/// Left-menu select list with vim-style j/k navigation.
fn menu_select(select: SelectView) -> OnEventView<SelectView> {
    OnEventView::new(select)
        .on_pre_event_inner('k', |s: &mut SelectView, _| {
            s.select_up(1);
            Some(EventResult::consumed())
        })
        .on_pre_event_inner('j', |s: &mut SelectView, _| {
            s.select_down(1);
            Some(EventResult::consumed())
        })
}

fn make_menu_text() -> StyledString {
    let mut text = StyledString::new();
    let highlight = tui::style::highlight();

    text.append_plain("F1");
    text.append_styled("Help", highlight);
    text.append_plain("F2");
    text.append_styled("Views", highlight);
    text.append_plain("F3");
    text.append_styled("Settings", highlight);
    text.append_plain("F8");
    text.append_styled("Actions", highlight);

    text
}

/// Elide the middle of `s` with `…` so it fits `max` columns, keeping both
/// ends (for the statusbar: the "Processing …" head and the progress tail).
fn truncate_middle(s: &str, max: usize) -> String {
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= max {
        return s.to_string();
    }
    if max <= 1 {
        return "…".to_string();
    }
    let keep = max - 1;
    let tail = keep / 2;
    let head = keep - tail;
    let head_s: String = chars[..head].iter().collect();
    let tail_s: String = chars[chars.len() - tail..].iter().collect();
    format!("{}…{}", head_s, tail_s)
}

pub trait Navigation {
    /// Closes the left menu or the top layer. Returns false if there was
    /// nothing to close (i.e. only the main view is shown).
    fn pop_ui(&mut self) -> bool;
    /// Adds a new pane next to (or below) the focused one and opens the views
    /// menu to fill it.
    fn split_pane(&mut self, below: bool);
    /// Closes the focused pane. Returns false if it is the only one.
    fn close_pane(&mut self) -> bool;
    fn toggle_pause_updates(&mut self, reason: Option<&str>);
    fn refresh_view(&mut self);
    fn refresh_all(&mut self);
    fn seek_time_frame(&mut self, is_sub: bool);
    fn select_time_frame(&mut self);

    fn initialize_global_shortcuts(&mut self, context: ContextArc);
    fn initialize_views_menu(&mut self, context: ContextArc);
    fn chdig(&mut self, context: ContextArc);
    /// Builds the startup pane layout (`layout:` config section) and shows
    /// each of its views in its pane.
    fn apply_layout(&mut self, context: ContextArc);

    fn show_help_dialog(&mut self);
    fn show_settings_dialog(&mut self);
    fn show_views(&mut self);
    fn show_actions(&mut self);
    fn show_fuzzy_actions(&mut self);
    /// Renders a flamegraph in the TUI: into the pane holding the view named
    /// `target` (a flamegraph-view placeholder) when set, otherwise a
    /// fullscreen flamelens takeover or a pane below/above the focused one
    /// (view.flamelens_pane). With `live`, the flamegraph is refreshed every
    /// delay_interval until closed. `source`/`title` are retained by the viewer
    /// so its 'S' shortcut can re-fetch and share the graph.
    fn show_flamelens(
        &mut self,
        fl: flamelens::app::App,
        source: Option<FlamegraphSource>,
        title: String,
        live: bool,
        target: Option<Arc<str>>,
    );
    fn show_server_perfetto(&mut self);
    fn show_connection_dialog(&mut self);

    fn show_previous_view(&mut self);

    fn drop_main_view(&mut self);
    /// Replaces the focused pane content with `view` and focuses `focus` in it.
    fn present_view<V: Component + 'static>(&mut self, focus: &str, view: V);
    /// Shows a log view in a new pane to the right (default) or in a dialog
    /// (--logs-in-dialog). `view` must contain a view named `view_name`.
    fn present_logs<V: Component + 'static>(&mut self, view_name: &str, title: &str, view: V);

    fn set_statusbar_version(&mut self, main_content: impl Into<StyledString>);
    fn set_statusbar_content(&mut self, content: impl Into<StyledString>);
    fn set_statusbar_connection(&mut self, content: impl Into<StyledString>);
    fn set_statusbar_debug(&mut self, content: impl Into<StyledString>);
}

impl Navigation for App {
    fn pop_ui(&mut self) -> bool {
        if self.workspace().close_menu() {
            return true;
        }
        if self.screen_len() == 1 {
            return false;
        }

        self.pop_layer();
        true
    }

    fn show_previous_view(&mut self) {
        let context = self.user_data::<ContextArc>().unwrap().clone();
        let provider = {
            let mut ctx = context.lock().unwrap();
            let Some(previous_view) = ctx.view_history.pop() else {
                return;
            };
            // NOTE: not set_current_view(), otherwise Backspace will cycle
            // between the last two views instead of going back.
            ctx.current_view = Some(previous_view);
            ctx.view_registry.get_by_view_type(previous_view)
        };
        provider.show(self, context, None);
    }

    fn toggle_pause_updates(&mut self, reason: Option<&str>) {
        let is_paused;
        {
            let context = self.user_data::<ContextArc>().unwrap().clone();
            let mut context = context.lock().unwrap();
            context.worker.toggle_pause();
            is_paused = context.worker.is_paused();
        }

        let reason = reason.map(str::to_string);
        {
            let mut text = StyledString::new();
            if is_paused {
                let bold = Style::default().add_modifier(Modifier::BOLD);
                text.append_styled(" PAUSED", bold);
                if let Some(reason) = reason {
                    text.append_styled(format!(" ({})", reason), bold);
                }
                text.append_styled(
                    " press P to resume",
                    Style::default().add_modifier(Modifier::ITALIC),
                );
            }
            self.state.paused.set(text);
        }
    }

    fn refresh_view(&mut self) {
        log::trace!("Refresh the focused view");
        self.refresh_focused();
    }

    fn refresh_all(&mut self) {
        let context = self.user_data::<ContextArc>().unwrap().clone();
        let context = context.lock().unwrap();
        log::trace!("Toggle full refresh");
        context.trigger_full_refresh();
    }

    fn seek_time_frame(&mut self, is_sub: bool) {
        let context = self.user_data::<ContextArc>().unwrap().clone();
        let mut context = context.lock().unwrap();
        context.shift_time_interval(is_sub, 10);
        context.trigger_view_refresh();
    }

    fn select_time_frame(&mut self) {
        let start = tui::State::new(String::new());
        let end = tui::State::new(String::new());
        let start_edit = EditView::new().bind(start.clone());
        let end_edit = EditView::new().bind(end.clone());
        let on_submit = move |app: &mut App| {
            let start = start.get();
            let end = end.get();

            app.pop_layer();

            let new_begin = match parse_datetime_or_date(&start) {
                Ok(new) => new,
                Err(err) => {
                    app.add_layer(Dialog::info(err));
                    return;
                }
            };
            let new_end = match parse_datetime_or_date(&end) {
                Ok(new) => new,
                Err(err) => {
                    app.add_layer(Dialog::info(err));
                    return;
                }
            };
            log::debug!("Set time frame to ({}, {})", new_begin, new_end);
            let context = app.user_data::<ContextArc>().unwrap().clone();
            let mut context = context.lock().unwrap();
            context.options.view.start = new_begin.into();
            context.options.view.end = new_end.into();
            context.trigger_view_refresh();
        };

        let view = Dialog::new()
            .title("Set the time interval")
            .content(tui::submit_on_enter(
                LinearLayout::vertical()
                    .child(TextView::new(
                        "format: YYYY-MM-DDTHH:MM:SS[.ssssss][±hh:mm|Z]",
                    ))
                    .child(DummyView)
                    .child(TextView::new("start:"))
                    .child(start_edit)
                    .child(DummyView)
                    .child(TextView::new("end:"))
                    .child(end_edit),
                on_submit.clone(),
            ))
            .button("Submit", on_submit);
        self.add_layer(view);
    }

    fn chdig(&mut self, context: ContextArc) {
        self.set_user_data(context.clone());
        self.initialize_global_shortcuts(context.clone());
        self.initialize_views_menu(context.clone());

        self.root = Some(tui::workspace::Workspace::new(
            &self.state,
            make_menu_text(),
            tui::views::summary_view::SummaryView::new(context.clone()),
        ));

        {
            let ctx = context.lock().unwrap();
            self.set_statusbar_version(ctx.server_version.clone());
            self.set_statusbar_connection(ctx.options.clickhouse.connection_info());
        }

        // An explicit view on the CLI outranks the configured layout.
        let start_view = {
            let ctx = context.lock().unwrap();
            match (ctx.options.start_view(), &ctx.options.layout) {
                (None, Some(_)) => None,
                (start_view, _) => Some(start_view.unwrap_or(ChDigViews::Queries)),
            }
        };
        match start_view {
            Some(start_view) => {
                let provider = {
                    let mut ctx = context.lock().unwrap();
                    ctx.set_current_view(start_view);
                    ctx.view_registry.get_by_view_type(start_view)
                };
                provider.show(self, context.clone(), None);
            }
            None => self.apply_layout(context.clone()),
        }
    }

    fn apply_layout(&mut self, context: ContextArc) {
        // Validated in adjust_defaults(), hence the unwraps.
        let (resolved, focus) = {
            let ctx = context.lock().unwrap();
            ctx.options
                .layout
                .as_ref()
                .unwrap()
                .resolve(&ctx.options.views)
                .unwrap()
        };

        let mut views = Vec::new();
        let layout = stub_layout(&resolved, &mut views);
        let ids = self.workspace().layout(layout);
        // present_view() replaces the focused pane, so focusing each stub in
        // turn puts every view into its slot.
        for (id, view) in ids.iter().zip(views.iter()) {
            self.workspace().mux.set_focus(*id);
            let provider = context
                .lock()
                .unwrap()
                .view_registry
                .get_by_view_type(view.view_type);
            provider.show(self, context.clone(), view.instance.as_deref());
        }

        context.lock().unwrap().set_current_view(focus.view_type);
        let focus_name = match &focus.instance {
            Some(name) => name.clone(),
            None => {
                let ctx = context.lock().unwrap();
                ctx.view_registry
                    .get_by_view_type(focus.view_type)
                    .view_name()
                    .unwrap()
                    .to_string()
            }
        };
        self.workspace().focus_slot(&focus_name);
    }

    /// Ignore rustfmt max_width, otherwise callback actions looks ugly
    #[rustfmt::skip]
    fn initialize_global_shortcuts(&mut self, context: ContextArc) {
        let mut context = context.lock().unwrap();

        context.add_global_action(self, "Show help", Key::F1, |app| app.show_help_dialog());
        context.add_global_action(self, "Settings", Key::F3, |app| app.show_settings_dialog());

        context.add_global_action(self, "Views", Key::F2, |app| app.show_views());
        context.add_global_action(self, "Show actions", Key::F8, |app| app.show_actions());
        context.add_global_action(self, "Fuzzy actions", Event::CtrlChar('p'), |app| app.show_fuzzy_actions());

        if context.options.clickhouse.cluster.is_some() {
            context.add_global_action(self, "Filter by host", Event::CtrlChar('h'), |app| app.show_connection_dialog());
            context.add_global_action(self, "Toggle per-host summary", '1', toggle_summary_per_host);
            context.add_global_action(self, "Fewer hosts in the summary", '[', |app| adjust_summary_hosts(app, -1));
            context.add_global_action(self, "More hosts in the summary", ']', |app| adjust_summary_hosts(app, 1));
        }

        self.add_global_callback('F', |app| {
            let context = app.user_data::<ContextArc>().unwrap().clone();
            let provider = {
                let mut ctx = context.lock().unwrap();
                ctx.set_current_view(ChDigViews::CpuFlamegraph);
                ctx.view_registry.get_by_view_type(ChDigViews::CpuFlamegraph)
            };
            provider.show(app, context.clone(), None);
        });
        context.add_global_action_without_shortcut(self, "Server Perfetto Export", |app| app.show_server_perfetto());

        // If logging is done to file, console is always empty
        if context.options.service.log.is_none() {
            context.add_global_action(
                self,
                "chdig debug console",
                '~',
                crate::tui::logger::toggle_debug_console,
            );
        }
        context.add_global_action(self, "Toggle debug metrics", '!', toggle_debug_metrics);
        context.add_global_action(self, "Back/Close pane", Key::Esc, |app| { if !app.pop_ui() { app.close_pane(); } });
        context.add_global_action(self, "Back/Close pane/Quit", 'q', |app| { if !app.pop_ui() && !app.close_pane() { app.quit(); } });
        context.add_global_action(self, "Split pane (right)", Event::AltChar('='), |app| app.split_pane(false));
        context.add_global_action(self, "Split pane (below)", Event::AltChar('-'), |app| app.split_pane(true));
        context.add_global_action(self, "Quit forcefully", 'Q', |app| app.quit());
        context.add_global_action(self, "Back", Key::Backspace, |app| {
            if !app.pop_ui() {
                app.show_previous_view();
            }
        });
        context.add_global_action(self, "Toggle pause", 'p', |app| app.toggle_pause_updates(None));
        context.add_global_action(self, "Refresh the focused view", 'r', |app| app.refresh_view());
        context.add_global_action(self, "Refresh all (with summary)", 'R', |app| app.refresh_all());

        // Bindings T/t inspiried by atop(1) (so as this functionality)
        context.add_global_action(self, "Seek 10 mins backward", 'T', |app| app.seek_time_frame(true));
        context.add_global_action(self, "Seek 10 mins forward", 't', |app| app.seek_time_frame(false));
        context.add_global_action(self, "Set time interval", Event::AltChar('t'), |app| app.select_time_frame());
    }

    fn initialize_views_menu(&mut self, context: ContextArc) {
        crate::tui::views::providers::register(&mut context.lock().unwrap());
    }

    fn show_help_dialog(&mut self) {
        if self
            .dialogs
            .help
            .take()
            .is_some_and(|id| self.close_layer(id))
        {
            return;
        }

        let bold = Style::default().add_modifier(Modifier::BOLD);
        let mut text = StyledString::new();

        text.append_styled(
            format!("chdig v{version}\n", version = env!("CARGO_PKG_VERSION")),
            bold,
        );

        {
            let actions = self.workspace().focused_actions();
            let context = self.user_data::<ContextArc>().unwrap().clone();
            let context = context.lock().unwrap();

            text.append_styled("\nGlobal shortcuts:\n\n", bold);
            for shortcut in context.global_actions.iter() {
                text.append(shortcut.description.preview_styled());
            }

            text.append_styled("\nActions:\n\n", bold);
            for shortcut in actions {
                text.append(shortcut.description.preview_styled());
            }
        }

        text.append_styled("\nExtended navigation:\n\n", bold);
        text.append_styled(
            format!("{:>10} - reset selection/follow item in table\n", "Home"),
            bold,
        );
        text.append_styled(
            format!("{:>10} - move focus between panes\n", "Alt+Arrows"),
            bold,
        );
        text.append_styled(format!("{:>10} - resize panes\n", "Ctrl+Arrows"), bold);
        text.append_styled(
            format!(
                "{:>10} - zoom the focused pane (fullscreen on/off)\n",
                "Ctrl+x"
            ),
            bold,
        );

        text.append_plain(format!(
            "\nIssues and suggestions: {homepage}/issues",
            homepage = env!("CARGO_PKG_HOMEPAGE")
        ));

        self.dialogs.help = Some(self.open_layer(Dialog::info(text)));
    }

    fn show_settings_dialog(&mut self) {
        crate::tui::views::settings_view::show_settings_dialog(self);
    }

    fn show_views(&mut self) {
        if self.workspace().close_menu() {
            return;
        }
        let context = self.user_data::<ContextArc>().unwrap().clone();
        let mut select = SelectView::new().autojump();
        for action in &context.lock().unwrap().views_menu_actions {
            select.add_item_str(action.description.text.to_string());
        }
        select.set_on_submit(move |app, selected: &String| {
            app.workspace().close_menu();
            let callback = context
                .lock()
                .unwrap()
                .views_menu_actions
                .iter()
                .find(|a| *a.description.text == **selected)
                .map(|a| a.callback.clone());
            if let Some(cb) = callback {
                cb(app);
            }
        });
        self.workspace().open_menu(menu_select(select));
    }

    fn show_actions(&mut self) {
        if self.workspace().close_menu() {
            return;
        }
        let actions = self.workspace().focused_actions();
        if actions.is_empty() {
            return;
        }
        let mut select = SelectView::new().autojump();
        for action in &actions {
            select.add_item_str(action.description.text.to_string());
        }
        select.set_on_submit(move |app, selected: &String| {
            app.workspace().close_menu();
            if let Some(action) = actions.iter().find(|a| *a.description.text == **selected) {
                action.invoke(app);
            }
        });
        self.workspace().open_menu(menu_select(select));
    }

    fn show_fuzzy_actions(&mut self) {
        let actions = self.workspace().focused_actions();
        let context = self.user_data::<ContextArc>().unwrap().clone();
        let all_actions = {
            let context = context.lock().unwrap();
            context
                .global_actions
                .iter()
                .map(|x| &x.description)
                .chain(actions.iter().map(|a| &a.description))
                .chain(context.views_menu_actions.iter().map(|x| &x.description))
                .cloned()
                .collect()
        };

        tui::fuzzy_actions(self, all_actions, move |app, action_text| {
            log::trace!("Triggering {:?} (from fuzzy search)", action_text);

            // Global callbacks
            {
                let action_callback = context
                    .lock()
                    .unwrap()
                    .global_actions
                    .iter()
                    .find(|x| *x.description.text == *action_text)
                    .map(|a| a.callback.clone());
                if let Some(action_callback) = action_callback {
                    action_callback.as_ref()(app);
                }
            }

            if let Some(action) = actions.iter().find(|a| *a.description.text == *action_text) {
                action.invoke(app);
            }

            // View menus
            {
                let action_callback = context
                    .lock()
                    .unwrap()
                    .views_menu_actions
                    .iter()
                    .find(|x| *x.description.text == *action_text)
                    .map(|a| a.callback.clone());
                if let Some(action_callback) = action_callback {
                    action_callback.as_ref()(app);
                }
            }

            app.on_event(Event::Refresh);
        });
    }

    fn show_flamelens(
        &mut self,
        mut fl: flamelens::app::App,
        source: Option<FlamegraphSource>,
        title: String,
        live: bool,
        target: Option<Arc<str>>,
    ) {
        let context = self.user_data::<ContextArc>().unwrap().clone();
        // Retained (source + title) for the viewer's 'S' share shortcut, which
        // re-fetches and uploads the flamegraph. None for diff graphs.
        let share = source.clone().map(|s| (s, title));
        let live = if live {
            source.map(|source| {
                // Diff coloring is meaningful only for cumulative sources: a
                // stack_trace snapshot would recolor almost every frame on each
                // refresh.
                let diff = !matches!(source, FlamegraphSource::StackTrace(_));
                let slot = fl.enable_live(diff);
                let (delay, cv, generation, owner) = {
                    let ctx = context.lock().unwrap();
                    (
                        ctx.options.view.delay_interval,
                        ctx.background_runner_cv.clone(),
                        ctx.background_runner_generation.clone(),
                        ctx.worker.event_owner(),
                    )
                };
                let mut bg_runner = BackgroundRunner::new(delay, cv, generation);
                let cb_context = context.clone();
                let cb_owner = owner.clone();
                // start() forces an immediate first run, but the initial data
                // was fetched just now - skip it
                let first = std::sync::atomic::AtomicBool::new(true);
                bg_runner.start(move |force| {
                    if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    cb_context.lock().unwrap().worker.send_owned(
                        &cb_owner,
                        force,
                        WorkerEvent::UpdateFlameGraph(source.clone(), slot.clone().into()),
                    );
                });
                (bg_runner, owner)
            })
        } else {
            None
        };
        let pane = context.lock().unwrap().options.view.flamelens_pane;
        // Flamegraph views have their own slot (their config name); ad-hoc
        // flamegraphs (F and friends) share the "flamelens" one. An existing
        // pane holding the slot outranks flamelens_pane: the result is
        // rendered into it in place.
        let slot: &str = target.as_deref().unwrap_or("flamelens");
        let prev_focus = self.workspace().mux.focus();
        let has_flamelens_pane = self.workspace().focus_slot(slot);
        if pane == FlamelensPane::Off && !has_flamelens_pane {
            // The updates keep flowing while the fullscreen loop blocks the
            // UI thread: the worker feeds the slot directly, not via UiSink
            let mut live = live;
            let refresh = live.as_mut().map(|(runner, _)| runner);
            // 'S' shares the graph: enqueue the fetch+upload on the worker (the
            // result dialog queues until the fullscreen loop exits, but the
            // browser is opened from the worker right away).
            let on_share = share.map(|(source, title)| {
                let ctx = context.clone();
                Box::new(move |slot: FlamegraphShareSlot| {
                    ctx.lock().unwrap().worker.send(
                        true,
                        WorkerEvent::ShareFlameGraph(
                            source.clone(),
                            title.clone(),
                            Some(slot.into()),
                        ),
                    );
                }) as Box<dyn Fn(FlamegraphShareSlot)>
            });
            match crate::interpreter::flamegraph::show(fl, refresh, on_share) {
                Ok(true) => self.quit(),
                Ok(false) => {}
                Err(err) => self.add_layer(Dialog::info(err.to_string())),
            }
            // `live` is dropped here: the runner joins, EventOwner cancels
            // the in-flight update
            return;
        }

        let view = FlamelensView::new(fl, live, share);
        if has_flamelens_pane {
            // present_view replaces the focused pane (focus_name above).
            let slot_pane = self.workspace().mux.focus();
            self.present_view(slot, view);
            // A view pane filled in the background (layout startup) must not
            // steal focus; ad-hoc flamegraphs (no target) were just requested,
            // so moving focus to them is expected.
            if target.is_some() && slot_pane != prev_focus {
                self.workspace().mux.set_focus(prev_focus);
            }
            return;
        }
        let mux = &mut self.workspace().mux;
        let focused = mux.focus();
        if pane == FlamelensPane::Above {
            mux.add_above(PaneStub::new(), focused).unwrap();
        } else {
            mux.add_below(PaneStub::new(), focused).unwrap();
        }
        self.workspace().present(slot, view);
    }

    fn show_server_perfetto(&mut self) {
        let context = self.user_data::<ContextArc>().unwrap().clone();
        let (start_str, end_str) = {
            let ctx = context.lock().unwrap();
            (
                ctx.options.view.start.to_editable_string(),
                ctx.options.view.end.to_editable_string(),
            )
        };

        let start = tui::State::new(start_str);
        let end = tui::State::new(end_str);
        let start_edit = EditView::new().bind(start.clone());
        let end_edit = EditView::new().bind(end.clone());
        let on_submit = move |app: &mut App| {
            let start_str = start.get();
            let end_str = end.get();

            let start = match start_str.parse::<crate::common::RelativeDateTime>() {
                Ok(v) => v,
                Err(err) => {
                    app.add_layer(Dialog::info(format!("Invalid start: {}", err)));
                    return;
                }
            };
            let end = match end_str.parse::<crate::common::RelativeDateTime>() {
                Ok(v) => v,
                Err(err) => {
                    app.add_layer(Dialog::info(format!("Invalid end: {}", err)));
                    return;
                }
            };

            app.pop_layer();

            let start_dt: DateTime<Local> = start.into();
            let end_dt: DateTime<Local> = end.into();
            let context = app.user_data::<ContextArc>().unwrap().clone();
            let mut ctx = context.lock().unwrap();
            ctx.worker
                .send(true, WorkerEvent::ServerPerfettoExport(start_dt, end_dt));
        };

        let dialog = Dialog::new()
            .title("Server Perfetto Export")
            .content(tui::submit_on_enter(
                LinearLayout::vertical()
                    .child(TextView::new(
                        "Warning: server-wide export is heavy (~1.5 GiB/server\nfor 2 min). Consider reducing the time range.",
                    ))
                    .child(DummyView)
                    .child(TextView::new("start:"))
                    .child(
                        start_edit
                            .fixed_width(30),
                    )
                    .child(DummyView)
                    .child(TextView::new("end:"))
                    .child(
                        end_edit
                            .fixed_width(30),
                    ),
                on_submit.clone(),
            ))
            .button("Export", on_submit)
            .button("Cancel", |app| {
                app.pop_layer();
            });
        self.add_layer(dialog);
    }

    fn show_connection_dialog(&mut self) {
        let context_arc = self.user_data::<ContextArc>().unwrap().clone();
        let context = context_arc.lock().unwrap();

        let cluster = context.options.clickhouse.cluster.clone();
        if cluster.is_none() {
            drop(context);
            self.add_layer(Dialog::info(
                "Cluster mode is not enabled. Use --cluster option.",
            ));
            return;
        }

        let clickhouse = context.clickhouse.clone();
        let ui_sink = context.ui_sink.clone();
        drop(context);

        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let hosts = runtime.block_on(async { clickhouse.get_cluster_hosts().await });

            ui_sink
                .send(Box::new(move |app: &mut App| match hosts {
                    Ok(hosts) if !hosts.is_empty() => {
                        let context_arc = app.user_data::<ContextArc>().unwrap().clone();
                        let mut items: Vec<(String, String)> = Vec::with_capacity(hosts.len() + 1);
                        items.push(("<All hosts (reset filter)>".to_string(), String::new()));
                        for host in hosts {
                            items.push((host.clone(), host));
                        }

                        tui::fuzzy_select_strings(
                            app,
                            "Filter by host",
                            items,
                            move |app, selected_host| {
                                let current_view = {
                                    let mut context = context_arc.lock().unwrap();

                                    let url_safe = context.options.clickhouse.url_safe.clone();
                                    if selected_host.is_empty() {
                                        context.selected_host = None;
                                        log::info!("Reset host filter");
                                        app.set_statusbar_connection(url_safe);
                                    } else {
                                        context.selected_host = Some(selected_host.clone());
                                        log::info!("Set host filter to: {}", selected_host);
                                        app.set_statusbar_connection(format!(
                                            "{url_safe} (host: {selected_host})"
                                        ));
                                    }

                                    context
                                        .current_view
                                        .or(context.options.start_view())
                                        .unwrap_or(ChDigViews::Queries)
                                };

                                log::info!("Reopen {:?} view", current_view);

                                let provider = context_arc
                                    .lock()
                                    .unwrap()
                                    .view_registry
                                    .get_by_view_type(current_view);

                                // Other panes keep queries built with the old
                                // host filter: collapse to a single pane.
                                let workspace = app.workspace();
                                let focused = workspace.mux.focus();
                                for id in workspace.mux.panes() {
                                    if id != focused {
                                        workspace.close(id);
                                    }
                                }
                                app.drop_main_view();
                                provider.show(app, context_arc.clone(), None);

                                context_arc.lock().unwrap().trigger_view_refresh();
                            },
                        );
                    }
                    Ok(_) => {
                        app.add_layer(Dialog::info("No hosts found in cluster"));
                    }
                    Err(err) => {
                        app.add_layer(Dialog::info(format!(
                            "Failed to fetch cluster hosts: {}",
                            err
                        )));
                    }
                }))
                .unwrap();
        });
    }

    fn drop_main_view(&mut self) {
        while self.screen_len() > 1 {
            self.pop_layer();
        }

        self.workspace().present("", DummyView);
    }

    fn present_view<V: Component>(&mut self, slot: &str, view: V) {
        while self.screen_len() > 1 {
            self.pop_layer();
        }
        self.workspace().present(slot, view);
    }

    fn present_logs<V: Component + 'static>(&mut self, view_name: &str, title: &str, view: V) {
        let in_dialog = {
            let context = self.user_data::<ContextArc>().unwrap().clone();
            let ctx = context.lock().unwrap();
            ctx.options.view.logs_in_dialog
        };
        // A logs pane opened while a popup is on top would land under it,
        // easy to miss: pop up the logs too then.
        let in_dialog = in_dialog || self.screen_len() > 1;

        let content = LinearLayout::vertical()
            .child(TextView::new(title).center())
            .child(DummyView.fixed_height(1))
            .child(view);

        if in_dialog {
            self.add_layer(Dialog::around(content));
        } else {
            if !self.workspace().focus_slot(view_name) {
                let mux = &mut self.workspace().mux;
                mux.add_right_of(PaneStub::new(), mux.focus()).unwrap();
            }
            self.workspace().present(view_name, content);
        }
    }

    fn split_pane(&mut self, below: bool) {
        let mux = &mut self.workspace().mux;
        if mux.active_view().is_none() {
            return;
        }
        if below {
            mux.add_below(PaneStub::new(), mux.focus()).unwrap();
        } else {
            mux.add_right_of(PaneStub::new(), mux.focus()).unwrap();
        }
        self.show_views();
    }

    fn close_pane(&mut self) -> bool {
        let workspace = self.workspace();
        workspace.close(workspace.mux.focus())
    }

    fn set_statusbar_version(&mut self, main_content: impl Into<StyledString>) {
        let content: StyledString = main_content.into();
        self.state.version.set(StyledString::styled(
            content.source(),
            Style::default().add_modifier(Modifier::DIM),
        ));
    }

    fn set_statusbar_content(&mut self, content: impl Into<StyledString>) {
        let content: StyledString = content.into();

        // A long "Processing <view>..." message (the async-insert log actions
        // embed the whole matched query in the view name) overflows the
        // no_wrap status row and clips its own tail off-screen - which is
        // where the progress counter lives. Middle-elide to the width left by
        // the other row elements so both the head and the progress survive.
        let width = self.screen_size().width as usize;
        let menu = make_menu_text().source().chars().count();
        let reserved = menu
            + 2
            + self.state.connection.get().source().chars().count()
            + self.state.version.get().source().chars().count();
        let budget = width.saturating_sub(reserved);

        // width == 0 before the first draw (and in headless tests): leave the
        // message intact rather than eliding everything to "…".
        let content = match content.source() {
            src if width > 0 && src.chars().count() > budget => {
                StyledString::plain(truncate_middle(&src, budget))
            }
            _ => content,
        };
        self.state.status.set(content);
    }
    fn set_statusbar_connection(&mut self, content: impl Into<StyledString>) {
        self.state.connection.set(content.into());
    }
    fn set_statusbar_debug(&mut self, content: impl Into<StyledString>) {
        let src = content.into().source();
        self.state.debug.set(if src.is_empty() {
            StyledString::new()
        } else {
            StyledString::styled(format!("{src} "), Style::default().fg(Color::DarkGray))
        });
    }
}
