use ratatui::buffer::Buffer;
use ratatui::layout::{Rect, Size};

use super::event::{Event, EventResult};

/// Draw target: the frame buffer plus the cursor position requested by the
/// focused editable widget (bubbles up to the terminal).
pub struct Canvas<'a> {
    pub buf: &'a mut Buffer,
    pub cursor: Option<(u16, u16)>,
}

/// Retained UI element. The child traversal drives lifecycle, messages and
/// focus. Containers need no knowledge of the concrete children they wrap.
pub trait Component: Send + 'static {
    fn focusable(self, id: FocusId) -> FocusTarget<Self>
    where
        Self: Sized,
    {
        FocusTarget { id, view: self }
    }

    /// Process a UI message already deposited in this component's inbox.
    /// Returning the callback defers app mutations until the tree is released.
    fn receive(&mut self) -> Option<EventResult> {
        None
    }

    fn actions(&mut self, out: &mut Vec<super::actions::ViewAction>) {
        self.for_each_child(&mut |child| child.actions(out));
    }
    /// Install completed model snapshots before drawing. The app visits the
    /// children itself, including panes that are currently hidden.
    fn sync(&mut self) -> bool {
        false
    }

    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, focused: bool);

    /// Preferred size within `max` (used for dialog/layout sizing).
    fn required_size(&mut self, max: Size) -> Size {
        max
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        let _ = event;
        EventResult::Ignored
    }

    /// Whether the component accepts focus.
    fn take_focus(&mut self) -> bool {
        false
    }

    /// Visit direct children, including inactive tabs and panes.
    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        let _ = f;
    }

    /// Reloads the view's own data (the `r` shortcut), returning whether
    /// anything was reloaded. Containers forward to their focused child
    /// only, so `r` never touches the views of the other panes.
    fn refresh(&mut self) -> bool {
        let mut refreshed = false;
        self.for_each_child(&mut |child| refreshed |= child.refresh());
        refreshed
    }

    /// Containers adjust their focus along the successful path only.
    fn focus_target(&mut self, id: FocusId) -> bool {
        let mut found = false;
        self.for_each_child(&mut |child| {
            if !found {
                found = child.focus_target(id);
            }
        });
        found
    }
}

/// An opaque focus capability. It cannot be used to inspect the target.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FocusId(u64);
impl FocusId {
    pub fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}
impl Default for FocusId {
    fn default() -> Self {
        Self::new()
    }
}

pub struct FocusTarget<V> {
    id: FocusId,
    view: V,
}
impl<V: Component> Component for FocusTarget<V> {
    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, focused: bool) {
        self.view.draw(canvas, area, focused);
    }

    fn required_size(&mut self, max: Size) -> Size {
        self.view.required_size(max)
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        self.view.on_event(event)
    }

    fn take_focus(&mut self) -> bool {
        self.view.take_focus()
    }

    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        f(&mut self.view);
    }

    fn focus_target(&mut self, id: FocusId) -> bool {
        if self.id == id {
            self.view.take_focus()
        } else {
            self.view.focus_target(id)
        }
    }
}

/// Type-erased component (containers with heterogeneous children).
pub struct Boxed(pub Box<dyn Component>);

impl Boxed {
    pub fn new<V: Component + 'static>(view: V) -> Self {
        Boxed(Box::new(view))
    }
}

impl Component for Boxed {
    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, focused: bool) {
        self.0.draw(canvas, area, focused);
    }

    fn required_size(&mut self, max: Size) -> Size {
        self.0.required_size(max)
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        self.0.on_event(event)
    }

    fn take_focus(&mut self) -> bool {
        self.0.take_focus()
    }

    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        f(self.0.as_mut());
    }
}

/// Empty spacer.
#[derive(Default)]
pub struct DummyView;

impl Component for DummyView {
    fn draw(&mut self, _canvas: &mut Canvas<'_>, _area: Rect, _focused: bool) {}

    fn required_size(&mut self, _max: Size) -> Size {
        Size::new(1, 1)
    }
}

type PlainHandler = std::sync::Arc<dyn Fn(&mut super::app::App) + Send + Sync>;
type InnerHandler<V> = Box<dyn Fn(&mut V, &Event) -> Option<EventResult> + Send + Sync>;

/// Wrapper attaching extra event handlers to a view (cursive's OnEventView).
pub struct OnEventView<V> {
    inner: V,
    actions: Vec<super::actions::ViewAction>,
    receivers: Vec<Receiver<V>>,
    pre: Vec<(Event, PlainHandler)>,
    pre_inner: Vec<(Event, InnerHandler<V>)>,
    post: Vec<(Event, PlainHandler)>,
    post_inner: Vec<(Event, InnerHandler<V>)>,
}

type Receiver<V> = Box<dyn Fn(&mut V) -> Option<EventResult> + Send>;

impl<V: Component> OnEventView<V> {
    pub fn new(inner: V) -> Self {
        Self {
            inner,
            actions: Vec::new(),
            receivers: Vec::new(),
            pre: Vec::new(),
            pre_inner: Vec::new(),
            post: Vec::new(),
            post_inner: Vec::new(),
        }
    }

    pub fn get_inner_mut(&mut self) -> &mut V {
        &mut self.inner
    }

    /// Shortcuts and menus share one typed handler. Only its weak invocation
    /// capability and display metadata leave this component.
    pub fn action(
        &mut self,
        text: impl Into<std::sync::Arc<str>>,
        event: impl Into<Event>,
        handler: impl Fn(&mut V) -> anyhow::Result<Option<EventResult>> + Send + Sync + 'static,
    ) {
        let event = event.into();
        let run = std::sync::Arc::new(move |v: &mut V| match handler(v) {
            Ok(result) => result,
            Err(error) => Some(EventResult::with_cb_once(move |app| {
                app.add_layer(super::Dialog::info(error.to_string()))
            })),
        });
        let shortcut = run.clone();
        self.set_on_event_inner(event.clone(), move |v, _| shortcut(v));
        let target = self.listen(move |v, ()| run(v).unwrap_or(EventResult::Ignored));
        self.actions.push(super::actions::ViewAction {
            description: super::actions::ActionDescription {
                text: text.into(),
                event,
            },
            target,
        });
    }

    /// Bind while V is known. The sender knows only M; wrapping the returned
    /// view later doesn't change the address or require a different cast.
    pub fn listen<M: Send + 'static>(
        &mut self,
        handler: impl Fn(&mut V, M) -> EventResult + Send + 'static,
    ) -> super::ViewHandle<M> {
        let inbox = super::Inbox::default();
        let handle = inbox.handle();
        self.receivers.push(Box::new(move |v| {
            inbox.take().map(|message| handler(v, message))
        }));
        handle
    }

    /// Consumed before the inner view sees the event.
    pub fn on_pre_event<E, F>(mut self, event: E, cb: F) -> Self
    where
        E: Into<Event>,
        F: Fn(&mut super::app::App) + Send + Sync + 'static,
    {
        self.pre.push((event.into(), std::sync::Arc::new(cb)));
        self
    }

    /// Runs before the inner view; consumed only if the handler returns Some.
    pub fn on_pre_event_inner<E, F>(mut self, event: E, cb: F) -> Self
    where
        E: Into<Event>,
        F: Fn(&mut V, &Event) -> Option<EventResult> + Send + Sync + 'static,
    {
        self.pre_inner.push((event.into(), Box::new(cb)));
        self
    }

    /// Consumed if the inner view ignored the event.
    pub fn on_event<E, F>(mut self, event: E, cb: F) -> Self
    where
        E: Into<Event>,
        F: Fn(&mut super::app::App) + Send + Sync + 'static,
    {
        self.post.push((event.into(), std::sync::Arc::new(cb)));
        self
    }

    /// Runs if the inner view ignored the event.
    pub fn on_event_inner<E, F>(mut self, event: E, cb: F) -> Self
    where
        E: Into<Event>,
        F: Fn(&mut V, &Event) -> Option<EventResult> + Send + Sync + 'static,
    {
        self.post_inner.push((event.into(), Box::new(cb)));
        self
    }

    pub fn set_on_event_inner<E, F>(&mut self, event: E, cb: F)
    where
        E: Into<Event>,
        F: Fn(&mut V, &Event) -> Option<EventResult> + Send + Sync + 'static,
    {
        self.post_inner.push((event.into(), Box::new(cb)));
    }

    pub fn set_on_pre_event_inner<E, F>(&mut self, event: E, cb: F)
    where
        E: Into<Event>,
        F: Fn(&mut V, &Event) -> Option<EventResult> + Send + Sync + 'static,
    {
        self.pre_inner.push((event.into(), Box::new(cb)));
    }
}

impl<V: Component + 'static> Component for OnEventView<V> {
    fn actions(&mut self, out: &mut Vec<super::actions::ViewAction>) {
        out.extend(self.actions.iter().cloned());
        self.inner.actions(out);
    }
    fn receive(&mut self) -> Option<EventResult> {
        self.receivers
            .iter()
            .find_map(|receiver| receiver(&mut self.inner))
    }

    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, focused: bool) {
        self.inner.draw(canvas, area, focused);
    }

    fn required_size(&mut self, max: Size) -> Size {
        self.inner.required_size(max)
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        for (trigger, cb) in &self.pre {
            if trigger == event {
                let cb = cb.clone();
                return EventResult::Consumed(Some(std::sync::Arc::new(move |app| cb(app))));
            }
        }
        for (trigger, cb) in &self.pre_inner {
            if trigger == event
                && let Some(result) = cb(&mut self.inner, event)
            {
                return result;
            }
        }

        let result = self.inner.on_event(event);
        if result.is_consumed() {
            return result;
        }

        for (trigger, cb) in &self.post_inner {
            if trigger == event
                && let Some(result) = cb(&mut self.inner, event)
            {
                return result;
            }
        }
        for (trigger, cb) in &self.post {
            if trigger == event {
                let cb = cb.clone();
                return EventResult::Consumed(Some(std::sync::Arc::new(move |app| cb(app))));
            }
        }
        EventResult::Ignored
    }

    fn take_focus(&mut self) -> bool {
        self.inner.take_focus()
    }

    fn for_each_child(&mut self, f: &mut dyn FnMut(&mut dyn Component)) {
        f(&mut self.inner);
    }
}
