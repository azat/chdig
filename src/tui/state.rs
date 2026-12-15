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
