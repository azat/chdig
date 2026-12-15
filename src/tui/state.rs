//! Small UI bindings and messages. A binding represents a value, never a
//! widget. A handle addresses one lifetime of a view, even when it moves
//! between containers or another pane opens the same kind of view.
use super::App;
use std::sync::{Arc, Mutex, Weak};

#[derive(Default)]
pub struct State<T>(Arc<Mutex<(u64, T)>>);

impl<T> Clone for State<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> State<T> {
    pub fn new(value: T) -> Self {
        Self(Arc::new(Mutex::new((0, value))))
    }
    pub fn set(&self, value: T) {
        self.update(|old| *old = value);
    }
    pub fn update(&self, edit: impl FnOnce(&mut T)) {
        let mut state = self.0.lock().unwrap();
        edit(&mut state.1);
        state.0 += 1;
    }
    pub fn get(&self) -> T
    where
        T: Clone,
    {
        self.0.lock().unwrap().1.clone()
    }

    /// Each bound widget tracks its own revision so a second reader cannot
    /// consume the first one's notification. Reads of unchanged text don't copy.
    pub(crate) fn read_changed(&self, seen: &mut Option<u64>) -> Option<T>
    where
        T: Clone,
    {
        let state = self.0.lock().unwrap();
        if *seen == Some(state.0) {
            return None;
        }
        *seen = Some(state.0);
        Some(state.1.clone())
    }
}

/// Single UI-thread receiver. Workers enter through UiSink, not this inbox;
/// delivery finishes before the next key, even during a paste or key repeat.
pub struct Inbox<M>(Arc<Mutex<Option<M>>>);
pub struct ViewHandle<M>(Weak<Mutex<Option<M>>>);

impl<M> Default for Inbox<M> {
    fn default() -> Self {
        Self(Arc::default())
    }
}
impl<M> Inbox<M> {
    pub fn handle(&self) -> ViewHandle<M> {
        ViewHandle(Arc::downgrade(&self.0))
    }
    pub fn take(&self) -> Option<M> {
        self.0.lock().unwrap().take()
    }
}
impl<M> Clone for ViewHandle<M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<M> std::fmt::Debug for ViewHandle<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(std::any::type_name::<M>())
    }
}
impl<M> ViewHandle<M> {
    /// A closed view is a normal outcome for a delayed dialog or I/O result.
    /// Never hold the inbox lock across a component handler or callback.
    pub fn send(&self, app: &mut App, message: M) -> bool {
        let Some(slot) = self.0.upgrade() else {
            return false;
        };
        *slot.lock().unwrap() = Some(message);
        app.deliver();
        slot.lock().unwrap().take().is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tui::{
        Component, Dialog, DummyView, EditView, Event, EventResult, FocusId, LinearLayout,
        OnEventView, Resizable,
    };

    #[test]
    fn closing_a_covered_layer_invalidates_only_its_handle() {
        let mut app = App::new();
        let mut receiver = OnEventView::new(DummyView);
        let target = receiver
            .listen(|_, ()| EventResult::with_cb(|app| app.add_layer(Dialog::info("reply"))));
        let id = app.open_layer(Dialog::around(
            LinearLayout::vertical().child(receiver.full_width()),
        ));
        assert!(target.send(&mut app, ()));
        assert_eq!(app.screen_len(), 2);
        assert!(app.close_layer(id));
        assert!(!target.send(&mut app, ()));
        assert!(!app.close_layer(id));
        assert_eq!(app.screen_len(), 1);
    }

    #[test]
    fn captured_action_follows_its_owner_until_replacement() {
        fn pane(count: State<u32>) -> impl Component {
            let mut view = OnEventView::new(DummyView);
            view.action("increment", 'i', move |_| {
                count.update(|n| *n += 1);
                Ok(Some(EventResult::consumed()))
            });
            LinearLayout::vertical().child(view.full_screen())
        }
        let mut app = App::new();
        let first = State::default();
        let second = State::default();
        app.workspace().present("first", pane(first.clone()));
        let action = app.workspace().focused_actions().pop().unwrap();
        let mux = &mut app.workspace().mux;
        mux.add_right_of(DummyView, mux.focus()).unwrap();
        app.workspace().present("second", pane(second.clone()));
        action.invoke(&mut app);
        assert_eq!((first.get(), second.get()), (1, 0));
        assert_eq!(app.workspace().focused_slot(), Some("second"));
        assert!(app.workspace().focus_slot("first"));
        app.workspace().present("first", pane(second.clone()));
        action.invoke(&mut app);
        assert_eq!((first.get(), second.get()), (1, 0));
    }

    #[test]
    fn edits_see_external_changes_before_the_next_frame() {
        let state = State::new(String::new());
        let focus = FocusId::new();
        let mut app = App::new();
        app.add_layer(Dialog::around(
            LinearLayout::vertical().child(EditView::new()).child(
                EditView::new()
                    .bind(state.clone())
                    .focusable(focus)
                    .full_width(),
            ),
        ));
        assert!(app.focus_target(focus));
        state.set("λ".into());
        app.on_event(Event::Char('x'));
        assert_eq!(state.get(), "λx");
    }
}
