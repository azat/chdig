//! Replacement for cursive-flexi-logger-view: a flexi_logger LogWriter that
//! appends formatted records into a shared ring buffer, plus a DebugConsole
//! component rendering it (toggled as a fullscreen layer).

use flexi_logger::writers::LogWriter;
use flexi_logger::{DeferredNow, FormatFunction};
use log::Record;
use ratatui::layout::{Position, Rect, Size};
use ratatui::text::{Line, Span};
use regex::Regex;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use unicode_width::UnicodeWidthChar;

use super::app::App;
use super::component::{Canvas, Component};
use super::dialog::Dialog;
use super::event::{Event, EventResult, Key, MouseEvent};
use super::prompt::show_bottom_prompt;
use super::scroll::keep_row_visible;
use super::style::{Color, Style, invert_style, print_line};
use super::views::log_view::get_level_color;

const MAX_LINES: usize = 10_000;

struct LogBuffer {
    lines: VecDeque<(log::Level, String)>,
    /// Lines evicted from the front so far: `dropped + index` is a stable
    /// line id across evictions (used to keep the search match in place).
    dropped: usize,
}

static LOGS: Mutex<LogBuffer> = Mutex::new(LogBuffer {
    lines: VecDeque::new(),
    dropped: 0,
});

/// New-entries signal for the UI loop: log records arrive without a UI
/// wakeup, and polling for them with a redraw heartbeat costs a full frame
/// per tick forever. Instead the writer wakes the loop (coalesced: one
/// wakeup per pending flag transition, however many records queue up before
/// the loop consumes it).
static PENDING_REDRAW: AtomicBool = AtomicBool::new(false);
static UI_WAKER: Mutex<Option<Box<dyn Fn() + Send + Sync>>> = Mutex::new(None);

/// Register the UI loop waker the log writer signals on new records.
pub fn set_ui_waker(waker: Box<dyn Fn() + Send + Sync>) {
    *UI_WAKER.lock().unwrap() = Some(waker);
}

/// Consume the new-entries signal. Whether it warrants a redraw (i.e. the
/// console is visible) is the caller's decision; consuming it while the
/// console is hidden loses nothing since the console renders straight from
/// the ring buffer.
pub fn take_pending_redraw() -> bool {
    PENDING_REDRAW.swap(false, Ordering::AcqRel)
}

pub fn console_visible(app: &mut App) -> bool {
    app.dialogs.console.is_some_and(|id| app.contains_layer(id))
}

fn notify_ui() {
    if !PENDING_REDRAW.swap(true, Ordering::AcqRel)
        && let Some(waker) = UI_WAKER.lock().unwrap().as_ref()
    {
        waker();
    }
}

struct DebugConsoleWriter {
    format: FormatFunction,
}

impl LogWriter for DebugConsoleWriter {
    fn write(&self, now: &mut DeferredNow, record: &Record<'_>) -> std::io::Result<()> {
        let mut buffer = Vec::new();
        (self.format)(&mut buffer, now, record)?;
        let text = String::from_utf8_lossy(&buffer);

        {
            let mut logs = LOGS.lock().unwrap();
            // Multi-line messages become one buffer entry per line, so
            // scrolling and the ring capacity operate on display lines.
            for line in text.lines() {
                if logs.lines.len() >= MAX_LINES {
                    logs.lines.pop_front();
                    logs.dropped += 1;
                }
                logs.lines.push_back((record.level(), line.to_string()));
            }
        }
        notify_ui();
        Ok(())
    }

    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn format(&mut self, format: FormatFunction) {
        self.format = format;
    }
}

/// Log writer for `Logger::log_to_writer()` (colors are applied at draw time,
/// so the non-colored `with_thread` format is used).
pub fn log_writer() -> Box<dyn LogWriter> {
    Box::new(DebugConsoleWriter {
        format: flexi_logger::with_thread,
    })
}

/// Same colors as the server logs (LogView), which also makes the search
/// highlight (invert_style(), based on the text color) look the same.
fn level_style(level: log::Level) -> Style {
    let name = match level {
        log::Level::Error => "Error",
        log::Level::Warn => "Warning",
        log::Level::Info => "Information",
        log::Level::Debug => "Debug",
        log::Level::Trace => "Trace",
    };
    match get_level_color(name) {
        Color::Reset => Style::default(),
        color => Style::default().fg(color),
    }
}

/// Byte index in `line` after skipping `columns` display columns.
fn skip_columns(line: &str, columns: usize) -> usize {
    let mut width = 0;
    for (idx, ch) in line.char_indices() {
        if width >= columns {
            return idx;
        }
        width += ch.width().unwrap_or(0);
    }
    line.len()
}

fn columns(s: &str) -> usize {
    s.chars().map(|ch| ch.width().unwrap_or(0)).sum()
}

/// `line` from byte `start` on, with the `regex` matches highlighted (matches
/// are found on the whole line, so horizontal scrolling does not affect them).
fn render_line(line: &str, start: usize, style: Style, regex: Option<&Regex>) -> Line<'static> {
    let mut spans = Vec::new();
    let mut pos = start;
    if let Some(re) = regex {
        for m in re.find_iter(line).filter(|m| !m.is_empty()) {
            if m.end() <= pos {
                continue;
            }
            let match_start = m.start().max(pos);
            if match_start > pos {
                spans.push(Span::styled(line[pos..match_start].to_string(), style));
            }
            spans.push(Span::styled(
                line[match_start..m.end()].to_string(),
                invert_style(style),
            ));
            pos = m.end();
        }
    }
    if pos < line.len() {
        spans.push(Span::styled(line[pos..].to_string(), style));
    }
    Line::from(spans)
}

/// Scrollable view over the shared log ring buffer, following the tail until
/// the user scrolls away (scrolling back to the bottom re-enables following).
/// Supports less-style search (`/`, `?`, `n`, `N`).
#[derive(Default)]
pub struct DebugConsole {
    search: super::Inbox<(Regex, bool)>,
    offset_y: usize,
    offset_x: usize,
    stick_to_bottom: bool,
    last_area: Rect,
    regex: Option<Regex>,
    /// Stable id (see `LogBuffer::dropped`) of the matched line
    matched: Option<usize>,
    /// Set by a search, honored by the next draw
    scroll_to_match: bool,
}

impl DebugConsole {
    pub fn new() -> Self {
        Self {
            stick_to_bottom: true,
            ..Default::default()
        }
    }

    fn max_offset_y(&self) -> usize {
        let lines = LOGS.lock().unwrap().lines.len();
        lines.saturating_sub(self.last_area.height as usize)
    }

    /// Stable id of the first line matching the search at or after (before)
    /// the line with stable id `from`.
    fn find_line(&self, logs: &LogBuffer, from: usize, forward: bool) -> Option<usize> {
        let re = self.regex.as_ref()?;
        let len = logs.lines.len();
        if len == 0 {
            return None;
        }
        let from = from.saturating_sub(logs.dropped);
        let matches = |idx: usize| re.is_match(&logs.lines[idx].1);
        let found = if forward {
            (from..len).find(|&idx| matches(idx))
        } else {
            (0..=from.min(len - 1)).rev().find(|&idx| matches(idx))
        };
        found.map(|idx| idx + logs.dropped)
    }

    fn set_search(&mut self, regex: Regex, forward: bool) -> bool {
        self.regex = Some(regex);
        let logs = LOGS.lock().unwrap();
        // Like less: forward from the top of the screen, backward from its
        // bottom.
        let top = logs.dropped + self.offset_y;
        let from = if forward {
            top
        } else {
            top + (self.last_area.height as usize).saturating_sub(1)
        };
        self.matched = self.find_line(&logs, from, forward);
        self.scroll_to_match = self.matched.is_some();
        self.matched.is_some()
    }

    /// Jumps to the next (previous) match, wrapping around.
    fn step(&mut self, forward: bool) -> bool {
        let logs = LOGS.lock().unwrap();
        if self.regex.is_none() || logs.lines.is_empty() {
            return false;
        }
        let first = logs.dropped;
        let last = logs.dropped + logs.lines.len() - 1;
        let current = self
            .matched
            .filter(|&id| id >= first)
            .unwrap_or(first + self.offset_y);
        let next = if forward {
            self.find_line(&logs, current + 1, true)
                .or_else(|| self.find_line(&logs, first, true))
        } else {
            current
                .checked_sub(1)
                .filter(|&id| id >= first)
                .and_then(|from| self.find_line(&logs, from, false))
                .or_else(|| self.find_line(&logs, last, false))
        };
        if next.is_none() {
            return false;
        }
        self.matched = next;
        self.scroll_to_match = true;
        true
    }

    /// Scrolls (vertically and horizontally) to make the match visible.
    fn scroll_to_matched(&mut self, logs: &LogBuffer, area: Rect) {
        let Some(id) = self.matched else {
            return;
        };
        let Some(idx) = id.checked_sub(logs.dropped) else {
            // Evicted from the ring buffer
            self.matched = None;
            return;
        };
        let Some((_, line)) = logs.lines.get(idx) else {
            return;
        };
        let height = area.height as usize;
        let max_offset = logs.lines.len().saturating_sub(height);
        self.offset_y = keep_row_visible(self.offset_y, idx, height).min(max_offset);
        self.stick_to_bottom = self.offset_y >= max_offset;

        if let Some(m) = self.regex.as_ref().and_then(|re| re.find(line)) {
            let start = columns(&line[..m.start()]);
            let end = start + columns(m.as_str());
            let width = area.width as usize;
            if start < self.offset_x || end > self.offset_x + width {
                // Keep some context before the match
                self.offset_x = start.saturating_sub(width / 4);
            }
        }
    }

    fn prompt(&self, forward: bool) -> EventResult {
        let target = self.search.handle();
        EventResult::with_cb(move |app: &mut App| {
            let target = target.clone();
            let prefix = if forward { "/" } else { "?" };
            show_bottom_prompt(app, prefix, move |app: &mut App, text: &str| {
                let regex = match Regex::new(text) {
                    Ok(regex) => regex,
                    Err(err) => {
                        app.pop_layer();
                        app.add_layer(Dialog::info(format!("Invalid regex: {}", err)));
                        return;
                    }
                };
                app.pop_layer();
                target.send(app, (regex, forward));
            });
        })
    }

    fn scroll_by(&mut self, delta: isize) {
        let max = self.max_offset_y();
        if self.stick_to_bottom {
            self.offset_y = max;
        }
        self.offset_y = self.offset_y.saturating_add_signed(delta).min(max);
        self.stick_to_bottom = self.offset_y >= max;
    }
}

impl Component for DebugConsole {
    fn receive(&mut self) -> Option<EventResult> {
        let (regex, forward) = self.search.take()?;
        Some(if self.set_search(regex, forward) {
            EventResult::consumed()
        } else {
            EventResult::with_cb(|app| app.add_layer(Dialog::info("Pattern not found")))
        })
    }
    fn draw(&mut self, canvas: &mut Canvas<'_>, area: Rect, _focused: bool) {
        self.last_area = area;
        let logs = LOGS.lock().unwrap();
        let height = area.height as usize;
        let max_offset = logs.lines.len().saturating_sub(height);
        if self.stick_to_bottom {
            self.offset_y = max_offset;
        } else {
            self.offset_y = self.offset_y.min(max_offset);
        }
        if self.scroll_to_match {
            self.scroll_to_match = false;
            self.scroll_to_matched(&logs, area);
        }

        for (i, (level, line)) in logs
            .lines
            .iter()
            .skip(self.offset_y)
            .take(height)
            .enumerate()
        {
            // Horizontal scrolling: skip offset_x display columns
            let start = skip_columns(line, self.offset_x);
            print_line(
                canvas.buf,
                area.x,
                area.y + i as u16,
                area,
                &render_line(line, start, level_style(*level), self.regex.as_ref()),
            );
        }
    }

    fn required_size(&mut self, max: Size) -> Size {
        max
    }

    fn on_event(&mut self, event: &Event) -> EventResult {
        let page = self.last_area.height.max(1) as isize;
        match event {
            Event::Char('/') => return self.prompt(true),
            Event::Char('?') => return self.prompt(false),
            Event::Char(ch @ ('n' | 'N')) => {
                let forward = *ch == 'n';
                if self.step(forward) {
                    return EventResult::consumed();
                } else if self.regex.is_some() {
                    return EventResult::with_cb_once(|app: &mut App| {
                        app.add_layer(Dialog::info("Pattern not found"));
                    });
                }
                return EventResult::Ignored;
            }
            Event::Key(Key::Up) | Event::Char('k') => self.scroll_by(-1),
            Event::Key(Key::Down) | Event::Char('j') => self.scroll_by(1),
            Event::Key(Key::PageUp) | Event::Char('b') | Event::CtrlChar('b') => {
                self.scroll_by(-page)
            }
            Event::Key(Key::PageDown) | Event::Char('f') | Event::CtrlChar('f') => {
                self.scroll_by(page)
            }
            Event::CtrlChar('u') => self.scroll_by(-(page / 2).max(1)),
            Event::CtrlChar('d') => self.scroll_by((page / 2).max(1)),
            Event::Key(Key::Home) | Event::Char('g') => {
                self.offset_y = 0;
                self.offset_x = 0;
                self.stick_to_bottom = false;
            }
            Event::Key(Key::End) | Event::Char('G') => {
                self.stick_to_bottom = true;
            }
            Event::Key(Key::Left) | Event::Char('h') => {
                self.offset_x = self.offset_x.saturating_sub(8);
            }
            Event::Key(Key::Right) | Event::Char('l') => {
                self.offset_x += 8;
            }
            Event::Char('0') => {
                self.offset_x = 0;
            }
            Event::Mouse {
                position,
                event: mouse,
            } if self
                .last_area
                .contains(Position::new(position.x, position.y)) =>
            {
                match mouse {
                    MouseEvent::WheelUp => self.scroll_by(-3),
                    MouseEvent::WheelDown => self.scroll_by(3),
                    _ => return EventResult::Ignored,
                }
            }
            _ => return EventResult::Ignored,
        }
        EventResult::consumed()
    }

    fn take_focus(&mut self) -> bool {
        true
    }
}

/// Show the debug console as a fullscreen layer, or remove it if it is
/// already shown (bind to a single toggle key).
pub fn toggle_debug_console(app: &mut App) {
    if app
        .dialogs
        .console
        .take()
        .is_some_and(|id| app.close_layer(id))
    {
        return;
    }
    app.dialogs.console =
        Some(app.open_fullscreen(Dialog::around(DebugConsole::new()).title("Debug console")));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buffer(lines: &[&str], dropped: usize) -> LogBuffer {
        LogBuffer {
            lines: lines
                .iter()
                .map(|line| (log::Level::Info, line.to_string()))
                .collect(),
            dropped,
        }
    }

    fn console(regex: &str) -> DebugConsole {
        DebugConsole {
            regex: Some(Regex::new(regex).unwrap()),
            ..DebugConsole::new()
        }
    }

    #[test]
    fn test_find_line() {
        let logs = buffer(&["foo", "bar", "foo", "baz"], 0);
        let view = console("foo");
        assert_eq!(view.find_line(&logs, 0, true), Some(0));
        assert_eq!(view.find_line(&logs, 1, true), Some(2));
        assert_eq!(view.find_line(&logs, 3, true), None);
        assert_eq!(view.find_line(&logs, 3, false), Some(2));
        assert_eq!(view.find_line(&logs, 1, false), Some(0));
    }

    /// Line ids stay stable when the ring buffer evicts lines.
    #[test]
    fn test_find_line_after_eviction() {
        let logs = buffer(&["bar", "foo"], 10);
        let view = console("foo");
        assert_eq!(view.find_line(&logs, 0, true), Some(11));
        assert_eq!(view.find_line(&logs, 11, true), Some(11));
        assert_eq!(view.find_line(&logs, 12, true), None);
        assert_eq!(view.find_line(&logs, 100, false), Some(11));
    }

    #[test]
    fn test_render_line() {
        let re = Regex::new("b+").unwrap();
        let text = |line: &Line<'_>| -> Vec<String> {
            line.spans.iter().map(|s| s.content.to_string()).collect()
        };
        let line = render_line("abbcb", 0, Style::default(), Some(&re));
        assert_eq!(text(&line), ["a", "bb", "c", "b"]);
        assert_eq!(line.spans[1].style, invert_style(Style::default()));
        // Horizontally scrolled into the middle of a match
        let line = render_line("abbcb", 2, Style::default(), Some(&re));
        assert_eq!(text(&line), ["b", "c", "b"]);
        assert_eq!(line.spans[0].style, invert_style(Style::default()));
    }

    #[test]
    fn test_skip_columns() {
        assert_eq!(skip_columns("abc", 0), 0);
        assert_eq!(skip_columns("abc", 2), 2);
        assert_eq!(skip_columns("abc", 10), 3);
        // Wide chars take two columns
        assert_eq!(skip_columns("日本", 2), "日".len());
    }
}
