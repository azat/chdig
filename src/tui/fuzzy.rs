use fuzzy_matcher::FuzzyMatcher;
use fuzzy_matcher::skim::SkimMatcherV2;
use std::sync::Arc;

use super::actions::ActionDescription;
use super::app::App;
use super::component::OnEventView;
use super::edit::EditView;
use super::event::{Event, Key};
use super::linear::LinearLayout;
use super::panel::Panel;
use super::select::SelectView;

pub fn fuzzy_actions<F>(app: &mut App, actions: Vec<ActionDescription>, on_select: F)
where
    F: Fn(&mut App, String) + Send + Sync + 'static,
{
    let items: Vec<(String, String)> = actions
        .iter()
        .map(|a| {
            let text = a.text.to_string();
            (text.clone(), text)
        })
        .collect();
    fuzzy_select_strings(app, "Fuzzy search", items, on_select);
}

/// Modal fuzzy picker: an edit line filtering a list below it.
/// `items` are (label, value) pairs; `on_select` receives the value.
pub fn fuzzy_select_strings<F>(
    app: &mut App,
    title: &str,
    items: Vec<(String, String)>,
    on_select: F,
) where
    F: Fn(&mut App, String) + Send + Sync + 'static,
{
    if app.dialogs.fuzzy.is_some_and(|id| app.contains_layer(id)) {
        return;
    }

    let on_select: Arc<dyn Fn(&mut App, String) + Send + Sync> = Arc::new(on_select);

    let mut select = SelectView::<String>::new().autojump();
    for (label, value) in &items {
        select.add_item(label.clone(), value.clone());
    }
    {
        let on_select = on_select.clone();
        select.set_on_submit(move |app, value: &String| {
            let selected = value.clone();
            app.pop_layer();
            on_select(app, selected);
        });
    }

    enum Message {
        Filter(String),
        Up,
        Down,
        Submit,
    }
    let mut select = OnEventView::new(select);
    let handle = select.listen(move |view, msg| {
        match msg {
            Message::Up => view.select_up(1),
            Message::Down => view.select_down(1),
            Message::Submit => {
                view.set_selection(0);
                if let Some(selected) = view.selection().cloned() {
                    let cb = on_select.clone();
                    return super::EventResult::with_cb_once(move |app| {
                        app.pop_layer();
                        cb(app, selected);
                    });
                }
            }
            Message::Filter(query) => {
                view.clear();

                let matcher = SkimMatcherV2::default();
                let query_words: Vec<&str> = query.split_whitespace().collect();

                let mut matches: Vec<(i64, String, String)> = items
                    .iter()
                    .filter_map(|(label, value)| {
                        if query_words.is_empty() {
                            return Some((0, label.clone(), value.clone()));
                        }

                        let mut total_score = 0i64;
                        for word in &query_words {
                            match matcher.fuzzy_match(label, word) {
                                Some(score) => total_score += score,
                                None => return None,
                            }
                        }

                        Some((total_score, label.clone(), value.clone()))
                    })
                    .collect();

                matches.sort_by_key(|(score, _, _)| std::cmp::Reverse(*score));

                for (_, label, value) in matches {
                    view.add_item(label, value);
                }
            }
        }
        super::EventResult::consumed()
    });
    let edit = handle.clone();
    let submit = handle.clone();
    let up = handle.clone();
    let search = EditView::new()
        .on_edit(move |app, text, _| {
            edit.send(app, Message::Filter(text.to_owned()));
        })
        .on_submit(move |app, _content| {
            submit.send(app, Message::Submit);
        });

    let layout = LinearLayout::vertical().child(search).child(select);

    let dialog = OnEventView::new(Panel::new(layout).title(title.to_string()))
        .on_pre_event(Event::CtrlChar('k'), move |app| {
            up.send(app, Message::Up);
        })
        .on_pre_event(Event::CtrlChar('j'), move |app| {
            handle.send(app, Message::Down);
        })
        // Swallow Backspace on empty input (would otherwise trigger the
        // global Back action).
        .on_event(Key::Backspace, |_| {})
        .on_event(Event::CtrlChar('p'), |app| {
            app.pop_layer();
        })
        .on_event(Key::Esc, |app| {
            app.pop_layer();
        });

    app.dialogs.fuzzy = Some(app.open_layer(dialog));
}
