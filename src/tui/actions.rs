use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::app::App;
use super::event::Event;
use super::style::{Modifier, Style, StyledString};

/// A unique `Event::Action` for an action registered without a shortcut.
pub fn synthetic_event() -> Event {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    Event::Action(NEXT.fetch_add(1, Ordering::Relaxed))
}

#[derive(Clone)]
pub struct ActionDescription {
    /// Owned: views-menu entries are named after `views:` config keys.
    pub text: Arc<str>,
    pub event: Event,
}

impl ActionDescription {
    pub fn event_string(&self) -> String {
        match &self.event {
            Event::Char(c) => {
                // - It is hard to understand that nothing is a space
                // - And it overlaps with no shortcut actions
                if *c == ' ' {
                    "<Space>".to_string()
                } else {
                    c.to_string()
                }
            }
            Event::CtrlChar(c) => format!("Ctrl+{}", c),
            Event::AltChar(c) => format!("Alt+{}", c),
            Event::Key(k) => format!("{:?}", k),
            Event::Action(_) => "".to_string(),
            Event::Unknown(_) => "".to_string(),
            _ => panic!("{:?} is not supported", self.event),
        }
    }

    pub fn preview_styled(&self) -> StyledString {
        let mut text = StyledString::new();
        text.append_styled(
            format!("{:>10}", self.event_string()),
            Style::default().add_modifier(Modifier::BOLD),
        );
        text.append_plain(format!(" - {}\n", self.text));
        text
    }
}

pub type GlobalActionCallback = Arc<dyn Fn(&mut App) + Send + Sync>;

pub struct GlobalAction {
    pub description: ActionDescription,
    pub callback: GlobalActionCallback,
}

/// A menu captures the original action, not the current focus. Dropping the
/// owning view invalidates every copy, including those held by open menus.
#[derive(Clone)]
pub struct ViewAction {
    pub description: ActionDescription,
    pub(crate) target: super::ViewHandle<()>,
}

impl ViewAction {
    pub fn invoke(&self, app: &mut App) {
        self.target.send(app, ());
    }
}
