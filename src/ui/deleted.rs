//! Retained deletions and their surrounding context, grouped by chat or sender.

use std::borrow::Cow;
use std::collections::HashMap;

use egui::{Align, Align2, Frame, Layout, Margin, Rect, RichText, Sense, vec2};

use crate::app::App;
use crate::backend::{DeletedMessage, RetainedMessage};
use crate::capture::view::{SavedAttachment, SavedObservation};
use crate::i18n::Locale;
use crate::model::{Action, DeletedGrouping, Page};
use crate::theme::{self, Icon, Palette};

use super::widgets;

const LIST_WIDTH: f32 = 300.0;
const ROW_HEIGHT: f32 = 72.0;
pub const NARROW_WIDTH: f32 = 700.0;

pub fn search_id() -> egui::Id {
    egui::Id::new("deleted-messages-search")
}

pub fn sender_row_id(account: &str, sender: &str) -> egui::Id {
    egui::Id::new(("deleted-sender", account, sender))
}

pub fn chat_row_id(account: &str, chat: &str) -> egui::Id {
    egui::Id::new(("deleted-chat", account, chat))
}

fn selected_key(app: &App) -> Option<&String> {
    match app.deleted_grouping {
        DeletedGrouping::Chat => app.deleted_selected_chat.as_ref(),
        DeletedGrouping::Sender => app.deleted_selected_sender.as_ref(),
    }
}

/// Effective grouping and selection, including the visible-list fallback.
pub(crate) fn selected_context_scope(app: &App) -> Option<(DeletedGrouping, String)> {
    let groups = message_groups(app);
    let mut selected = selected_key(app).cloned();
    keep_visible_selection(&groups, &mut selected);
    selected.map(|key| (app.deleted_grouping, key))
}

/// The worker expands only deletion anchors, never recursively expands context.
pub(crate) fn selected_anchor_sequences(app: &App) -> Vec<i64> {
    let groups = message_groups(app);
    let mut selected = selected_key(app).cloned();
    keep_visible_selection(&groups, &mut selected);
    groups
        .iter()
        .find(|group| Some(&group.key) == selected.as_ref())
        .map(|group| anchor_sequences(app, group))
        .unwrap_or_default()
}

fn anchor_sequences(app: &App, group: &DeletedGroup) -> Vec<i64> {
    let mut sequences = group
        .rows
        .iter()
        .map(|&index| app.deleted_messages[index].saved.sequence)
        .collect::<Vec<_>>();
    sequences.sort_unstable();
    sequences.dedup();
    sequences
}

struct DeletedGroup {
    key: String,
    name: String,
    rows: Vec<usize>,
    latest: usize,
    latest_sequence: i64,
    matching: bool,
}

pub fn show(app: &mut App, ui: &mut egui::Ui) {
    let narrow = ui.ctx().content_rect().width() < NARROW_WIDTH;
    let palette = app.palette;
    let mut groups = message_groups(app);
    let mut selected = selected_key(app).cloned();
    keep_visible_selection(&groups, &mut selected);
    let mut show_thread = narrow && app.deleted_show_thread && selected.is_some();
    let mut actions = Vec::new();
    if !narrow {
        let panel = egui::Panel::left("deleted-sender-list")
            .resizable(false)
            .exact_size(LIST_WIDTH)
            .show_separator_line(false)
            .frame(
                Frame::new()
                    .fill(palette.sidebar())
                    .inner_margin(Margin::ZERO),
            )
            .show(ui, |ui| {
                sender_list(
                    app,
                    ui,
                    false,
                    &mut groups,
                    &mut selected,
                    &mut show_thread,
                    &mut actions,
                );
            });
        widgets::paint_edge_beside(ui, &palette, panel.response.rect);
        thread(app, ui, &groups, selected.as_deref(), false, &mut actions);
    } else if show_thread {
        thread(app, ui, &groups, selected.as_deref(), true, &mut actions);
    } else {
        Frame::new()
            .fill(palette.sidebar())
            .inner_margin(Margin::ZERO)
            .show(ui, |ui| {
                ui.set_min_size(ui.available_size());
                sender_list(
                    app,
                    ui,
                    true,
                    &mut groups,
                    &mut selected,
                    &mut show_thread,
                    &mut actions,
                );
            });
    }
    match app.deleted_grouping {
        DeletedGrouping::Chat => app.deleted_selected_chat = selected,
        DeletedGrouping::Sender => app.deleted_selected_sender = selected,
    }
    app.deleted_show_thread = show_thread;
    app.actions.extend(actions);
}

/// Privacy filtering precedes grouping, counts, previews, and search.
fn message_groups(app: &App) -> Vec<DeletedGroup> {
    let query = app.deleted_query.trim().to_lowercase();
    let mut groups: Vec<DeletedGroup> = Vec::new();
    let mut positions = HashMap::<String, usize>::new();
    for (index, row) in app.deleted_messages.iter().enumerate() {
        if !app
            .chat(&row.canonical_chat)
            .is_some_and(|chat| !chat.locked)
            || !matches_query(row, &query)
        {
            continue;
        }
        let key = match app.deleted_grouping {
            DeletedGrouping::Chat => row.canonical_chat.clone(),
            DeletedGrouping::Sender => sender_key(
                &row.sender_id,
                row.saved.outgoing,
                &row.canonical_chat,
                &row.saved.message_id,
            ),
        };
        let name = match app.deleted_grouping {
            DeletedGrouping::Chat => row.chat_name.as_str(),
            DeletedGrouping::Sender => sender_name(row),
        };
        if let Some(position) = positions.get(&key).copied() {
            let group = &mut groups[position];
            group.rows.push(index);
            if row.saved.sequence > group.latest_sequence {
                group.latest = index;
                group.latest_sequence = row.saved.sequence;
                group.name = name.to_owned();
            }
        } else {
            positions.insert(key.clone(), groups.len());
            groups.push(DeletedGroup {
                key,
                name: name.to_owned(),
                rows: vec![index],
                latest: index,
                latest_sequence: row.saved.sequence,
                matching: !query.is_empty(),
            });
        }
    }
    for group in &mut groups {
        group
            .rows
            .sort_by_key(|&index| app.deleted_messages[index].saved.sequence);
    }
    groups.sort_by(|a, b| {
        b.latest_sequence
            .cmp(&a.latest_sequence)
            .then_with(|| a.key.cmp(&b.key))
    });
    groups
}

pub(crate) fn sender_key(sender: &str, outgoing: bool, chat: &str, message: &str) -> String {
    if outgoing {
        "wassup:own-messages".to_owned()
    } else if sender.trim().is_empty() {
        format!("wassup:unknown-sender:{chat}:{message}")
    } else {
        sender.to_owned()
    }
}

fn sender_name(row: &DeletedMessage) -> &str {
    if row.saved.outgoing {
        "You"
    } else if row.sender_name.is_empty() {
        "Unknown sender"
    } else {
        &row.sender_name
    }
}

fn keep_visible_selection(groups: &[DeletedGroup], selected: &mut Option<String>) {
    if !groups
        .iter()
        .any(|group| Some(&group.key) == selected.as_ref())
    {
        *selected = groups.first().map(|group| group.key.clone());
    }
}

fn sender_list(
    app: &mut App,
    ui: &mut egui::Ui,
    narrow: bool,
    groups: &mut Vec<DeletedGroup>,
    selected: &mut Option<String>,
    show_thread: &mut bool,
    actions: &mut Vec<Action>,
) {
    let palette = app.palette;
    // Reserve the footer now, but register its controls after the list so
    // native Tab order follows the visible header, senders, and footer.
    let footer_line = ui
        .painter()
        .layout_no_wrap(
            "Search covers loaded messages.".to_owned(),
            theme::regular(11.5),
            palette.secondary,
        )
        .size()
        .y;
    let footer_height = 24.0
        + footer_line
        + if app.deleted_has_more {
            ui.spacing().interact_size.y + ui.spacing().item_spacing.y
        } else {
            0.0
        };
    let footer_rect = egui::Panel::bottom("deleted-list-footer")
        .resizable(false)
        .exact_size(footer_height)
        .show_separator_line(false)
        .frame(
            Frame::new()
                .fill(palette.sidebar())
                .inner_margin(Margin::same(12)),
        )
        .show(ui, |ui| ui.max_rect())
        .inner;
    Frame::new()
        .inner_margin(Margin::symmetric(14, 10))
        .show(ui, |ui| {
            let room = header_room(ui, 240.0);
            ui.add_space(room.top);
            ui.allocate_ui_with_layout(
                vec2(ui.available_width(), 38.0),
                Layout::left_to_right(Align::Center),
                |ui| {
                    ui.add_space(room.left);
                    if narrow
                        && theme::icon_button(
                            ui,
                            Icon::ArrowLeft,
                            18.0,
                            palette.secondary,
                            palette.text,
                            "Back to chats",
                        )
                        .clicked()
                    {
                        actions.push(Action::Open(Page::Chats));
                    }
                    let title_width = (ui.available_width() - 32.0 - room.right).max(0.0);
                    ui.allocate_ui_with_layout(
                        vec2(title_width, 28.0),
                        Layout::left_to_right(Align::Center),
                        |ui| {
                            theme::text(ui, "Deleted messages", theme::bold(20.0), palette.text);
                        },
                    );
                    ui.add_enabled_ui(!app.deleted_loading, |ui| {
                        if theme::icon_button(
                            ui,
                            Icon::Refresh,
                            17.0,
                            palette.secondary,
                            palette.text,
                            "Refresh saved messages",
                        )
                        .clicked()
                        {
                            actions.push(Action::RefreshDeleted);
                        }
                    });
                },
            );
            ui.add_space(5.0);
            ui.horizontal_wrapped(|ui| {
                small(ui, &palette, "Group by");
                for (mode, label) in [
                    (DeletedGrouping::Chat, "Chat"),
                    (DeletedGrouping::Sender, "Sender"),
                ] {
                    let response = ui.selectable_label(app.deleted_grouping == mode, label);
                    #[cfg(any(test, feature = "demo"))]
                    super::focus::name_button(
                        ui.ctx(),
                        &format!("Group deleted by {label}"),
                        response.id,
                    );
                    if response.clicked() {
                        actions.push(Action::SetDeletedGrouping(mode));
                    }
                }
            });
            ui.add_space(7.0);
            let width = ui.available_width();
            widgets::search_field(
                ui,
                &palette,
                search_id(),
                &mut app.deleted_query,
                "Search saved messages",
                width,
            );
            if let Some(error) = &app.deleted_error {
                ui.add_space(8.0);
                ui.add(
                    egui::Label::new(
                        RichText::new(error)
                            .font(theme::regular(12.0))
                            .color(palette.danger),
                    )
                    .wrap(),
                );
            }
        });
    *groups = message_groups(app);
    keep_visible_selection(groups, selected);
    let before_keyboard = selected.clone();
    search_keyboard(ui, groups, selected, show_thread, narrow);
    let reveal_selected = *selected != before_keyboard;
    let account = app.account().id.as_str();
    egui::ScrollArea::vertical()
        .id_salt(("deleted-senders-scroll", account))
        .auto_shrink([false, false])
        .show(ui, |ui| {
            ui.spacing_mut().item_spacing.y = 0.0;
            if groups.is_empty() {
                if app.deleted_loading {
                    skeleton_rows(ui, &palette);
                } else if app.deleted_error.is_none() {
                    Frame::new().inner_margin(Margin::same(20)).show(ui, |ui| {
                        ui.add_space(12.0);
                        let (title, detail) = if !app.deleted_query.trim().is_empty() {
                            ("No matching messages", "Try a different search or load older messages.")
                        } else if app.deleted_has_more {
                            ("No deletions in this page", "Load more to check older saved messages.")
                        } else {
                            ("No saved deletions yet", "Originals appear here when a captured message is removed from its chat.")
                        };
                        theme::text(ui, title, theme::semibold(14.0), palette.text);
                        ui.add_space(6.0);
                        small(ui, &palette, detail);
                    });
                }
            }
            for group in groups.iter() {
                let latest = &app.deleted_messages[group.latest];
                let id = match app.deleted_grouping {
                    DeletedGrouping::Chat => chat_row_id(account, &group.key),
                    DeletedGrouping::Sender => sender_row_id(account, &group.key),
                };
                let response = sender_row(ui, &palette, app.locale, id, group, latest, selected.as_deref() == Some(&group.key));
                if reveal_selected && selected.as_deref() == Some(&group.key) {
                    response.scroll_to_me(Some(Align::Center));
                }
                if response.clicked() {
                    *selected = Some(group.key.clone());
                    *show_thread = narrow;
                }
            }
        });
    let mut footer = ui.new_child(
        egui::UiBuilder::new()
            .id_salt("deleted-footer-controls")
            .max_rect(footer_rect)
            .layout(Layout::top_down(Align::Min)),
    );
    footer.set_clip_rect(footer_rect);
    if app.deleted_has_more
        && footer
            .add_enabled(!app.deleted_loading, egui::Button::new("Load more"))
            .clicked()
    {
        actions.push(Action::MoreDeleted);
    }
    small(&mut footer, &palette, "Search covers loaded messages.");
}

fn header_room(ui: &egui::Ui, content: f32) -> super::CaptionRoom {
    let mut room = super::caption_room(ui.ctx(), ui.max_rect(), content);
    if theme::macos_chrome(ui.ctx()) {
        let overhang = (theme::traffic_light_inset(ui.ctx()) - ui.max_rect().left()).max(0.0);
        if overhang > 0.0 {
            if content + overhang <= ui.available_width() {
                room.left = room.left.max(overhang);
            } else {
                // Narrow headers move below the traffic lights instead of clipping their title.
                room.top = room
                    .top
                    .max((theme::TOP_BAR_HEIGHT - ui.max_rect().top()).max(0.0));
            }
        }
    }
    room
}

fn search_keyboard(
    ui: &egui::Ui,
    groups: &[DeletedGroup],
    selected: &mut Option<String>,
    show_thread: &mut bool,
    narrow: bool,
) {
    if groups.is_empty() || !ui.memory(|memory| memory.has_focus(search_id())) {
        return;
    }
    let (down, up, enter) = ui.input_mut(|input| {
        (
            super::keys::take_plain(input, egui::Key::ArrowDown),
            super::keys::take_plain(input, egui::Key::ArrowUp),
            super::keys::take_plain(input, egui::Key::Enter),
        )
    });
    let current = groups
        .iter()
        .position(|group| Some(&group.key) == selected.as_ref())
        .unwrap_or(0);
    if down || up {
        let next = if down {
            (current + 1).min(groups.len() - 1)
        } else {
            current.saturating_sub(1)
        };
        *selected = Some(groups[next].key.clone());
    }
    if enter {
        *show_thread = narrow;
        ui.memory_mut(|memory| memory.surrender_focus(search_id()));
    }
}

fn sender_row(
    ui: &mut egui::Ui,
    palette: &Palette,
    locale: Locale,
    id: egui::Id,
    group: &DeletedGroup,
    latest: &DeletedMessage,
    selected: bool,
) -> egui::Response {
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), ROW_HEIGHT), Sense::hover());
    let response = ui
        .interact(rect, id, Sense::click())
        .on_hover_cursor(egui::CursorIcon::PointingHand);
    theme::reveal_focus(&response);
    let preview = preview_text(latest);
    response.widget_info(|| {
        egui::WidgetInfo::selected(
            egui::WidgetType::SelectableLabel,
            ui.is_enabled(),
            selected,
            format!("{}, {}, {}", group.name, message_count(group), preview),
        )
    });
    if ui.is_rect_visible(rect) {
        if selected || response.hovered() || response.has_focus() {
            ui.painter().rect_filled(
                rect.shrink2(vec2(6.0, 2.0)),
                6.0,
                if selected {
                    palette.surface_active
                } else {
                    palette.surface_hover
                },
            );
        }
        let avatar = Rect::from_center_size(rect.left_center() + vec2(32.0, 0.0), vec2(38.0, 38.0));
        widgets::paint_avatar(ui, palette, avatar, &group.name, &group.key, None);
        let left = rect.left() + 62.0;
        let stamp = crate::util::chat_stamp(locale, latest.saved.observed_at);
        let stamp_width = ui
            .painter()
            .layout_no_wrap(stamp.clone(), theme::regular(11.0), palette.secondary)
            .size()
            .x;
        let title = Rect::from_min_size(
            egui::pos2(left, rect.top() + 14.0),
            vec2((rect.right() - left - stamp_width - 28.0).max(0.0), 22.0),
        );
        let mut title_ui = ui.new_child(
            egui::UiBuilder::new()
                .id_salt(response.id.with("name"))
                .max_rect(title),
        );
        title_ui.set_clip_rect(title.intersect(ui.clip_rect()));
        theme::text(
            &mut title_ui,
            &group.name,
            theme::semibold(14.5),
            palette.text,
        );
        ui.painter().text(
            rect.right_top() + vec2(-14.0, 17.0),
            Align2::RIGHT_TOP,
            stamp,
            theme::regular(11.0),
            palette.secondary,
        );
        let count = group.rows.len().to_string();
        let preview_rect = Rect::from_min_size(
            egui::pos2(left, rect.top() + 38.0),
            vec2((rect.right() - left - 42.0).max(0.0), 20.0),
        );
        let mut preview_ui = ui.new_child(
            egui::UiBuilder::new()
                .id_salt(response.id.with("preview"))
                .max_rect(preview_rect),
        );
        preview_ui.set_clip_rect(preview_rect.intersect(ui.clip_rect()));
        theme::text(
            &mut preview_ui,
            preview,
            theme::regular(12.5),
            palette.secondary,
        );
        ui.painter().text(
            rect.right_top() + vec2(-16.0, 40.0),
            Align2::RIGHT_TOP,
            count,
            theme::medium(11.5),
            palette.secondary,
        );
    }
    theme::focus_outline(ui, response.id, rect.shrink(2.0), 6.0);
    response
}

fn preview_text(row: &DeletedMessage) -> String {
    if row.saved.text.trim().is_empty() {
        if row.saved.attachments.is_empty() {
            "Saved message".to_owned()
        } else {
            "Attachment".to_owned()
        }
    } else {
        row.saved
            .text
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    }
}

fn message_count(group: &DeletedGroup) -> String {
    let count = group.rows.len();
    let kind = if group.matching {
        "matching deleted"
    } else {
        "deleted"
    };
    let noun = if count == 1 { "message" } else { "messages" };
    format!("{count} {kind} {noun}")
}

fn thread(
    app: &App,
    ui: &mut egui::Ui,
    groups: &[DeletedGroup],
    selected: Option<&str>,
    narrow: bool,
    actions: &mut Vec<Action>,
) {
    let palette = app.palette;
    let group = groups
        .iter()
        .find(|group| Some(group.key.as_str()) == selected);
    Frame::new()
        .fill(palette.chat)
        .inner_margin(Margin::ZERO)
        .show(ui, |ui| {
            ui.set_min_size(ui.available_size());
            let Some(group) = group else {
                ui.centered_and_justified(|ui| {
                    ui.vertical_centered(|ui| {
                        theme::icon(ui, Icon::Archive, 36.0, palette.dim);
                        ui.add_space(12.0);
                        theme::text(ui, "Saved originals", theme::semibold(18.0), palette.text);
                        ui.add_space(5.0);
                        small(
                            ui,
                            &palette,
                            match app.deleted_grouping {
                                DeletedGrouping::Chat => {
                                    "Select a chat to read deleted messages and their context."
                                }
                                DeletedGrouping::Sender => {
                                    "Select a sender to read their deleted messages and context."
                                }
                            },
                        );
                    });
                });
                return;
            };
            let header_width = ui.available_width();
            let header = Frame::new()
                .fill(palette.panel)
                .inner_margin(Margin::symmetric(18, 10))
                .show(ui, |ui| {
                    ui.set_width((header_width - 36.0).max(0.0));
                    let room = header_room(ui, 200.0);
                    ui.add_space(room.top);
                    ui.horizontal(|ui| {
                        ui.add_space(room.left);
                        if narrow
                            && theme::icon_button(
                                ui,
                                Icon::ArrowLeft,
                                19.0,
                                palette.secondary,
                                palette.text,
                                match app.deleted_grouping {
                                    DeletedGrouping::Chat => "Back to deleted chats",
                                    DeletedGrouping::Sender => "Back to senders",
                                },
                            )
                            .clicked()
                        {
                            actions.push(Action::BackDeleted);
                        }
                        widgets::avatar(ui, &palette, &group.name, &group.key, 36.0, None);
                        ui.add_space(4.0);
                        ui.vertical(|ui| {
                            ui.set_width((ui.available_width() - room.right).max(0.0));
                            ui.add(
                                egui::Label::new(
                                    RichText::new(&group.name)
                                        .font(theme::semibold(16.0))
                                        .color(palette.text),
                                )
                                .wrap(),
                            );
                            small(ui, &palette, &message_count(group));
                        });
                    });
                    if app.deleted_grouping == DeletedGrouping::Chat {
                        ui.add_space(8.0);
                        ui.horizontal_wrapped(|ui| {
                            export_chat(ui, app, &group.key, actions);
                            small(ui, &palette, "Deleted messages + context");
                        });
                    }
                    if app.capture_export.is_some() {
                        ui.horizontal_wrapped(|ui| {
                            ui.spinner();
                            small(ui, &palette, "Exporting plaintext…");
                            if ui.small_button("Cancel export").clicked() {
                                actions.push(Action::CancelCaptureExport);
                            }
                        });
                    }
                    if let Some(error) = &app.deleted_context_error {
                        ui.add(
                            egui::Label::new(
                                RichText::new(error)
                                    .font(theme::regular(12.0))
                                    .color(palette.danger),
                            )
                            .wrap(),
                        );
                    }
                });
            ui.painter().hline(
                header.response.rect.x_range(),
                header.response.rect.bottom(),
                egui::Stroke::new(1.0, palette.outline),
            );

            let rows = thread_rows(app, group);
            let mut sections: Vec<(String, String, Vec<&RetainedMessage>)> = Vec::new();
            for row in rows.iter() {
                let chat = &row.message.canonical_chat;
                if !app.chat(chat).is_some_and(|chat| !chat.locked)
                    || !group
                        .rows
                        .iter()
                        .any(|&index| app.deleted_messages[index].canonical_chat == *chat)
                {
                    continue;
                }
                if let Some(section) = sections.iter_mut().find(|section| section.0 == *chat) {
                    section.2.push(row);
                } else {
                    sections.push((chat.clone(), row.message.chat_name.clone(), vec![row]));
                }
            }
            for (_, _, rows) in &mut sections {
                rows.sort_by_key(|row| (row.message.saved.sent_at, row.message.saved.sequence));
            }
            sections.sort_by_key(|(chat, _, rows)| {
                (
                    std::cmp::Reverse(
                        rows.iter()
                            .filter(|row| row.anchor)
                            .map(|row| row.message.saved.sequence)
                            .max()
                            .unwrap_or_default(),
                    ),
                    chat.clone(),
                )
            });
            let viewport_id =
                thread_viewport_id(app.account().id.as_str(), app.deleted_grouping, &group.key);
            let mut row_rects = Vec::new();
            let output = egui::ScrollArea::vertical()
                .id_salt((
                    "deleted-thread",
                    app.account().id.as_str(),
                    app.deleted_grouping == DeletedGrouping::Chat,
                    &group.key,
                ))
                .auto_shrink([false, false])
                .show_viewport(ui, |ui, viewport| {
                    Frame::new()
                        .inner_margin(Margin::symmetric(if narrow { 14 } else { 24 }, 16))
                        .show(ui, |ui| {
                            ui.set_width(ui.available_width());
                            for (chat, name, rows) in sections {
                                if app.deleted_grouping == DeletedGrouping::Sender {
                                    ui.add_space(8.0);
                                    ui.horizontal_wrapped(|ui| {
                                        theme::icon(
                                            ui,
                                            Icon::MessageCircle,
                                            14.0,
                                            palette.secondary,
                                        );
                                        theme::text(ui, &name, theme::semibold(14.0), palette.text);
                                        export_chat(ui, app, &chat, actions);
                                    });
                                    ui.add_space(6.0);
                                    ui.separator();
                                }
                                let mut previous_day = None;
                                for (index, row) in rows.into_iter().enumerate() {
                                    let saved = &row.message.saved;
                                    let day = crate::util::day_key(saved.sent_at);
                                    if day != previous_day {
                                        day_separator(ui, &palette, app.locale, saved.sent_at);
                                        previous_day = day;
                                    }
                                    if index > 0 && row.gap_before {
                                        context_note(ui, &palette, "Other messages omitted");
                                    }
                                    if row.missing_before {
                                        context_note(ui, &palette, "No earlier saved message");
                                    }
                                    let rect = ui
                                        .push_id(
                                            (&chat, &saved.message_id, "retained-message"),
                                            |ui| message_bubble(ui, app, row, actions),
                                        )
                                        .inner;
                                    row_rects.push((chat.clone(), saved.message_id.clone(), rect));
                                    if row.missing_after {
                                        context_note(ui, &palette, "No later saved message yet");
                                    }
                                    ui.add_space(9.0);
                                }
                                ui.add_space(12.0);
                            }
                        });
                    viewport.min.y
                });
            preserve_viewport(ui, viewport_id, &output, &row_rects);
        });
}

/// Keep a same-chat/sender projection while it gains anchors. A narrowed search
/// shows only matching originals, retaining their already loaded revision tails.
fn thread_rows<'a>(app: &'a App, group: &DeletedGroup) -> Cow<'a, [RetainedMessage]> {
    let expected = anchor_sequences(app, group);
    let same_scope = app
        .deleted_context_scope
        .as_ref()
        .is_some_and(|(mode, key)| *mode == app.deleted_grouping && *key == group.key);
    let previous_anchors = app
        .deleted_context
        .iter()
        .filter(|row| row.anchor)
        .map(|row| row.message.saved.sequence)
        .collect::<Vec<_>>();
    let keeps_previous = same_scope
        && !previous_anchors.is_empty()
        && previous_anchors
            .iter()
            .all(|sequence| expected.binary_search(sequence).is_ok());
    if keeps_previous && previous_anchors.len() == expected.len() {
        return Cow::Borrowed(&app.deleted_context);
    }
    let mut rows = if keeps_previous {
        app.deleted_context.clone()
    } else {
        Vec::new()
    };
    for &index in &group.rows {
        let original = &app.deleted_messages[index];
        let cached = same_scope
            .then(|| {
                app.deleted_context.iter().find(|row| {
                    row.message.canonical_chat == original.canonical_chat
                        && row.message.saved.message_id == original.saved.message_id
                })
            })
            .flatten();
        if let Some(existing) = rows.iter_mut().find(|row| {
            row.message.canonical_chat == original.canonical_chat
                && row.message.saved.message_id == original.saved.message_id
        }) {
            if !existing.anchor {
                existing.anchor = true;
                existing.message = anchor_with_cached_history(original, cached);
            }
        } else {
            rows.push(RetainedMessage {
                message: anchor_with_cached_history(original, cached),
                anchor: true,
                gap_before: false,
                missing_before: false,
                missing_after: false,
            });
        }
    }
    Cow::Owned(rows)
}

fn anchor_with_cached_history(
    original: &DeletedMessage,
    cached: Option<&RetainedMessage>,
) -> DeletedMessage {
    let mut message = original.clone();
    if let Some(cached) = cached {
        let first_page_end = message
            .saved
            .history
            .last()
            .map_or(0, |event| event.sequence);
        message.saved.history.extend(
            cached
                .message
                .saved
                .history
                .iter()
                .filter(|event| event.sequence > first_page_end)
                .cloned(),
        );
        if cached
            .message
            .saved
            .history
            .last()
            .is_some_and(|event| event.sequence > first_page_end)
        {
            message.saved.history_truncated = cached.message.saved.history_truncated;
        }
    }
    message
}

#[derive(Clone)]
struct ThreadViewport {
    anchor: Option<(String, String, f32)>,
    offset: f32,
}

fn thread_viewport_id(account: &str, grouping: DeletedGrouping, key: &str) -> egui::Id {
    egui::Id::new((
        "deleted-viewport-anchor",
        account,
        grouping == DeletedGrouping::Chat,
        key,
    ))
}

#[cfg(test)]
pub(crate) fn viewport_anchor(
    ctx: &egui::Context,
    account: &str,
    grouping: DeletedGrouping,
    key: &str,
) -> Option<(String, String, f32)> {
    ctx.data(|data| data.get_temp::<ThreadViewport>(thread_viewport_id(account, grouping, key)))?
        .anchor
}

/// Retain the message being read when context or inline histories grow above it.
/// User scrolling always wins; the initial top stays at the start of its context.
fn preserve_viewport(
    ui: &egui::Ui,
    memory_id: egui::Id,
    output: &egui::scroll_area::ScrollAreaOutput<f32>,
    rows: &[(String, String, Rect)],
) {
    let previous = ui
        .ctx()
        .data(|data| data.get_temp::<ThreadViewport>(memory_id));
    let user_scrolled = ui.input(|input| {
        input.smooth_scroll_delta.y != 0.0
            || input
                .raw
                .events
                .iter()
                .any(|event| matches!(event, egui::Event::MouseWheel { .. }))
            || input.pointer.any_down()
            || [
                egui::Key::PageUp,
                egui::Key::PageDown,
                egui::Key::Home,
                egui::Key::End,
                egui::Key::ArrowUp,
                egui::Key::ArrowDown,
                egui::Key::Space,
            ]
            .into_iter()
            .any(|key| input.key_pressed(key))
    }) || output.state.velocity().y.abs() > 0.1;
    if let Some(previous) = &previous
        && previous.offset > 0.5
        && !user_scrolled
        && (output.state.offset.y - output.inner).abs() < 0.5
        && (output.state.offset.y - previous.offset).abs() < 0.5
        && let Some((chat, message, relative_y)) = &previous.anchor
        && let Some((_, _, rect)) = rows
            .iter()
            .find(|(row_chat, row_id, _)| row_chat == chat && row_id == message)
    {
        let delta = rect.top() - output.inner_rect.top() - relative_y;
        let mut state = output.state;
        let max_offset = (output.content_size.y - output.inner_rect.height()).max(0.0);
        let corrected = (state.offset.y + delta).clamp(0.0, max_offset);
        if (corrected - state.offset.y).abs() >= 0.5 {
            state.offset.y = corrected;
            state.store(ui.ctx(), output.id);
            ui.ctx()
                .request_discard("retained context above the reading position changed");
            ui.ctx().data_mut(|data| {
                data.insert_temp(
                    memory_id,
                    ThreadViewport {
                        anchor: previous.anchor.clone(),
                        offset: corrected,
                    },
                )
            });
            return;
        }
    }
    let anchor = rows
        .iter()
        .find(|(_, _, rect)| rect.intersects(output.inner_rect))
        .map(|(chat, message, rect)| {
            (
                chat.clone(),
                message.clone(),
                rect.top() - output.inner_rect.top(),
            )
        });
    ui.ctx().data_mut(|data| {
        data.insert_temp(
            memory_id,
            ThreadViewport {
                anchor,
                // ScrollArea applies input after layout; keep the offset that painted the anchor.
                offset: output.inner,
            },
        )
    });
}

fn export_chat(ui: &mut egui::Ui, app: &App, chat: &str, actions: &mut Vec<Action>) {
    let response = ui
        .add_enabled(
            app.capture_export.is_none(),
            egui::Button::new("Export chat"),
        )
        .on_hover_text("Export all saved deletions and their context from this chat as plaintext");
    #[cfg(any(test, feature = "demo"))]
    super::focus::name_button(
        ui.ctx(),
        &format!("Export deleted chat {chat}"),
        response.id,
    );
    if response.clicked() {
        actions.push(Action::ExportDeletedChat {
            chat: chat.to_owned(),
        });
    }
}

fn context_note(ui: &mut egui::Ui, palette: &Palette, text: &str) {
    ui.add_space(5.0);
    ui.vertical_centered(|ui| {
        small(ui, palette, text);
    });
    ui.add_space(5.0);
}

fn day_separator(ui: &mut egui::Ui, palette: &Palette, locale: Locale, timestamp: i64) {
    ui.add_space(8.0);
    ui.vertical_centered(|ui| {
        widgets::chip(ui, palette, &crate::util::day_label(locale, timestamp));
    });
    ui.add_space(10.0);
}

/// These semantic roles follow the active palette, including custom themes.
fn message_palette(palette: &Palette, deleted: bool) -> (Palette, egui::Color32, egui::Color32) {
    let tone = if deleted {
        palette.warning
    } else {
        palette.link
    };
    let fill = theme::blend(palette.chat, tone, if palette.dark { 0.14 } else { 0.09 });
    let mut inside = *palette;
    inside.secondary = theme::readable_on(fill, palette.secondary, palette.text, 4.5);
    inside.dim = inside.secondary;
    inside.link = theme::readable_on(fill, palette.link, palette.text, 4.5);
    let label = theme::readable_on(fill, tone, palette.text, 4.5);
    (inside, fill, label)
}

fn message_bubble(
    ui: &mut egui::Ui,
    app: &App,
    retained: &RetainedMessage,
    actions: &mut Vec<Action>,
) -> Rect {
    let row = &retained.message;
    let deleted = !row.reason.is_empty();
    let (palette, fill, label_color) = message_palette(&app.palette, deleted);
    let width = ui.available_width().min(610.0);
    let history =
        row.saved.history.iter().filter(|observation| {
            observation.kind != "deleted" || !observation.attachments.is_empty()
        });
    let has_history = history.clone().next().is_some();
    let text_width = ui
        .painter()
        .layout_no_wrap(row.saved.text.clone(), theme::regular(14.0), palette.text)
        .size()
        .x;
    let width = if has_history {
        width
    } else {
        (text_width + 28.0).max(300.0).min(width)
    };
    let response = ui
        .with_layout(
            Layout::top_down(if row.saved.outgoing {
                Align::RIGHT
            } else {
                Align::LEFT
            }),
            |ui| {
                Frame::new()
                    .fill(fill)
                    .corner_radius(8)
                    .inner_margin(Margin::symmetric(13, 10))
                    .show(ui, |ui| {
                        ui.set_width((width - 26.0).max(0.0));
                        ui.with_layout(Layout::top_down(Align::LEFT), |ui| {
                            ui.spacing_mut().item_spacing.y = 4.0;
                            ui.horizontal_wrapped(|ui| {
                                theme::text(
                                    ui,
                                    sender_name(row),
                                    theme::semibold(12.5),
                                    palette.text,
                                );
                                theme::text(
                                    ui,
                                    if deleted { &row.reason } else { "Context" },
                                    theme::medium(11.5),
                                    label_color,
                                );
                            });
                            if !row.saved.text.is_empty() {
                                body(ui, &palette, &row.saved.text);
                            }
                            if row.saved.text.is_empty() && row.saved.attachments.is_empty() {
                                small(ui, &palette, "Saved message");
                            }
                            if !row.saved.attachments.is_empty() {
                                small(ui, &palette, &attachment_summary(&row.saved.attachments));
                                attachments(
                                    ui,
                                    &palette,
                                    &row.canonical_chat,
                                    &row.saved.attachments,
                                    app.capture_export.is_some(),
                                    actions,
                                );
                            }
                            if has_history {
                                ui.add_space(5.0);
                                ui.separator();
                                for observation in history {
                                    observation_row(
                                        ui,
                                        &palette,
                                        app.locale,
                                        &row.canonical_chat,
                                        observation,
                                        app.capture_export.is_some(),
                                        actions,
                                    );
                                    ui.add_space(5.0);
                                }
                            }
                            if row.saved.history_truncated {
                                let after = row
                                    .saved
                                    .history
                                    .last()
                                    .map(|observation| observation.sequence)
                                    .unwrap_or_default();
                                let key = (
                                    row.canonical_chat.clone(),
                                    row.saved.message_id.clone(),
                                    after,
                                );
                                let error_key =
                                    (row.canonical_chat.clone(), row.saved.message_id.clone());
                                if let Some(error) = app.deleted_history_errors.get(&error_key) {
                                    small(ui, &palette, error);
                                    if ui.small_button("Retry message history").clicked() {
                                        actions.push(Action::LoadDeletedHistory {
                                            chat: key.0,
                                            message: key.1,
                                            after,
                                        });
                                    }
                                } else {
                                    let sentinel =
                                        Rect::from_min_size(ui.cursor().min, vec2(1.0, 1.0));
                                    if ui.is_rect_visible(sentinel)
                                        && !app.deleted_history_loading.contains(&key)
                                    {
                                        actions.push(Action::LoadDeletedHistory {
                                            chat: key.0,
                                            message: key.1,
                                            after,
                                        });
                                    }
                                }
                            }
                            ui.add_space(3.0);
                            let sent = crate::util::moment_stamp(app.locale, row.saved.sent_at);
                            let mut timing = format!("Sent {sent}");
                            if let Some(received) =
                                row.saved.deletion_received_at.filter(|_| deleted)
                            {
                                timing.push_str(&format!(
                                    " · Deletion received {}",
                                    crate::util::moment_stamp(app.locale, received)
                                ));
                            } else if !deleted {
                                let saved =
                                    crate::util::moment_stamp(app.locale, row.saved.observed_at);
                                if saved != sent {
                                    timing.push_str(&format!(" · Saved {saved}"));
                                }
                            }
                            small(ui, &palette, &timing);
                        });
                    })
                    .response
            },
        )
        .inner;
    if ui.rect_contains_pointer(response.rect) && ui.input(|input| input.pointer.any_click()) {
        actions.push(Action::FocusDeletedMessage(row.saved.sequence));
    }
    response.rect
}

fn attachment_summary(attachments: &[SavedAttachment]) -> String {
    let saved = attachments
        .iter()
        .filter(|attachment| attachment.path.is_some())
        .count();
    let noun = if attachments.len() == 1 {
        "attachment"
    } else {
        "attachments"
    };
    if saved == attachments.len() {
        format!("{} {noun} saved", attachments.len())
    } else {
        format!("{} {noun} · {saved} saved", attachments.len())
    }
}

fn observation_row(
    ui: &mut egui::Ui,
    palette: &Palette,
    locale: Locale,
    chat: &str,
    observation: &SavedObservation,
    exporting: bool,
    actions: &mut Vec<Action>,
) {
    if observation.kind != "deleted" {
        small(
            ui,
            palette,
            &format!(
                "{} · {}",
                history_label(&observation.kind),
                crate::util::moment_stamp(locale, observation.observed_at)
            ),
        );
        if !observation.text.is_empty() {
            body(ui, palette, &observation.text);
        }
    }
    attachments(
        ui,
        palette,
        chat,
        &observation.attachments,
        exporting,
        actions,
    );
}

fn attachments(
    ui: &mut egui::Ui,
    palette: &Palette,
    chat: &str,
    attachments: &[SavedAttachment],
    exporting: bool,
    actions: &mut Vec<Action>,
) {
    for (index, attachment) in attachments.iter().enumerate() {
        ui.add_space(5.0);
        if let Some(path) = &attachment.path {
            let label = if attachments.len() > 1 {
                format!("Save attachment {}", index + 1)
            } else {
                "Save attachment".to_owned()
            };
            if ui
                .add_enabled(!exporting, egui::Button::new(label).small())
                .clicked()
            {
                actions.push(Action::ExportSavedAttachment {
                    chat: chat.to_owned(),
                    path: path.clone(),
                });
            }
        } else {
            let status = match attachment.status.as_str() {
                "queued" => "Attachment waiting to download",
                "downloading" => "Attachment downloading",
                "paused" => "Attachment download paused",
                "failed" => "Attachment unavailable",
                "oversized" => "Attachment exceeds the archive size limit",
                _ => "Attachment has no saved file",
            };
            small(ui, palette, status);
        }
        if let Some(error) = &attachment.error {
            small(ui, palette, error);
        }
    }
}

fn skeleton_rows(ui: &mut egui::Ui, palette: &Palette) {
    for _ in 0..3 {
        let (rect, _) =
            ui.allocate_exact_size(vec2(ui.available_width(), ROW_HEIGHT), Sense::hover());
        ui.painter()
            .circle_filled(rect.left_center() + vec2(32.0, 0.0), 19.0, palette.surface);
        for (offset, width) in [(18.0_f32, 120.0_f32), (40.0, 160.0)] {
            let line = Rect::from_min_size(
                rect.left_top() + vec2(62.0, offset),
                vec2(width.min((rect.width() - 78.0).max(0.0)), 9.0),
            );
            ui.painter().rect_filled(line, 4.0, palette.surface);
        }
    }
}

fn body(ui: &mut egui::Ui, palette: &Palette, text: &str) {
    ui.add(
        egui::Label::new(
            RichText::new(text)
                .font(theme::regular(14.0))
                .color(palette.text),
        )
        .wrap()
        .selectable(true),
    );
}

fn small(ui: &mut egui::Ui, palette: &Palette, text: &str) {
    ui.add(
        egui::Label::new(
            RichText::new(text)
                .font(theme::regular(11.5))
                .color(palette.secondary),
        )
        .wrap(),
    );
}

fn matches_query(row: &DeletedMessage, query: &str) -> bool {
    contains_query(
        &[
            &row.chat_name,
            sender_name(row),
            &row.saved.text,
            &row.reason,
        ],
        query,
    )
}

fn contains_query(fields: &[&str], query: &str) -> bool {
    let searchable = fields.join("\n").to_lowercase();
    query
        .split_whitespace()
        .all(|word| searchable.contains(word))
}

fn history_label(kind: &str) -> &str {
    match kind {
        "message" | "outgoing_pending" => "Original saved",
        "edited" => "Edit received",
        "deleted" => "Deletion received",
        "edit_requested" => "Edit requested",
        "edit_accepted" => "Edit accepted",
        "edit_uncertain" => "Edit outcome uncertain",
        "revoke_requested" => "Deletion requested",
        "revoke_accepted" => "Deletion accepted",
        "revoke_uncertain" => "Deletion outcome uncertain",
        "send_accepted" => "Send accepted",
        "send_uncertain" => "Send outcome uncertain",
        _ => "Saved observation",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn viewport_preservation_does_not_undo_user_scrolling() {
        fn frame(ctx: &egui::Context, wheel: f32, insert_context: bool) -> f32 {
            let mut events = vec![egui::Event::PointerMoved(egui::pos2(200.0, 200.0))];
            if wheel != 0.0 {
                events.push(egui::Event::MouseWheel {
                    unit: egui::MouseWheelUnit::Point,
                    delta: vec2(0.0, wheel),
                    modifiers: egui::Modifiers::NONE,
                    phase: egui::TouchPhase::Move,
                });
            }
            let mut scroll_id = egui::Id::NULL;
            let mut output = ctx.run_ui(
                egui::RawInput {
                    screen_rect: Some(Rect::from_min_size(egui::Pos2::ZERO, vec2(640.0, 400.0))),
                    events,
                    ..Default::default()
                },
                |ui| {
                    let mut rows = Vec::new();
                    let output = egui::ScrollArea::vertical()
                        .id_salt("synthetic-deleted-scroll")
                        .auto_shrink([false, false])
                        .show_viewport(ui, |ui, viewport| {
                            if insert_context {
                                ui.add_space(80.0);
                            }
                            for index in 0..40 {
                                let (rect, _) =
                                    ui.allocate_exact_size(vec2(400.0, 60.0), Sense::hover());
                                rows.push(("chat".into(), format!("message-{index}"), rect));
                            }
                            viewport.min.y
                        });
                    scroll_id = output.id;
                    preserve_viewport(ui, egui::Id::new("synthetic-anchor"), &output, &rows);
                },
            );
            output.textures_delta.clear();
            egui::scroll_area::State::load(ctx, scroll_id)
                .unwrap()
                .offset
                .y
        }

        let ctx = egui::Context::default();
        for _ in 0..3 {
            frame(&ctx, 0.0, false);
        }
        frame(&ctx, -120.0, false);
        for _ in 0..25 {
            frame(&ctx, 0.0, false);
        }
        let down = frame(&ctx, 0.0, false);
        assert!(
            (down - 120.0).abs() < 1.0,
            "wheel movement must remain after input ends: {down}"
        );
        frame(&ctx, 60.0, false);
        for _ in 0..25 {
            frame(&ctx, 0.0, false);
        }
        let up = frame(&ctx, 0.0, false);
        assert!(
            (up - 60.0).abs() < 1.0,
            "reverse scrolling must remain: {up}"
        );
        frame(&ctx, -2.0, false);
        for _ in 0..25 {
            frame(&ctx, 0.0, false);
        }
        let fine = frame(&ctx, 0.0, false);
        assert!(
            (fine - up - 2.0).abs() < 0.1,
            "small trackpad movements must not be cancelled: {fine}"
        );
        frame(&ctx, 0.0, true);
        let refreshed = frame(&ctx, 0.0, true);
        assert!(
            (refreshed - fine - 80.0).abs() < 1.0,
            "new context keeps the reading position: {refreshed}"
        );
    }

    #[test]
    fn deleted_and_context_bubbles_follow_theme_roles_with_readable_text() {
        let mut custom = Palette::dark();
        custom.warning = custom.accent;
        custom.link = custom.danger;
        for palette in [
            Palette::dark(),
            Palette::light(),
            Palette::messages(),
            Palette::messages_light(),
            custom,
        ] {
            for deleted in [false, true] {
                let (inside, fill, label) = message_palette(&palette, deleted);
                let tone = if deleted {
                    palette.warning
                } else {
                    palette.link
                };
                assert_eq!(
                    fill,
                    theme::blend(palette.chat, tone, if palette.dark { 0.14 } else { 0.09 })
                );
                for foreground in [inside.text, inside.secondary, label] {
                    assert!(
                        theme::contrast(foreground, fill) >= 4.5,
                        "message text must remain readable"
                    );
                }
            }
        }
    }

    #[test]
    fn loaded_original_filter_matches_words_across_fields_and_unicode() {
        let fields = ["Book club", "Élodie", "The old message"];
        assert!(contains_query(&fields, ""));
        assert!(contains_query(&fields, "élodie old"));
        assert!(contains_query(&fields, "club message"));
        assert!(!contains_query(&fields, "club missing"));
    }

    #[test]
    fn sender_identity_groups_own_messages_and_separates_unknown_people() {
        assert_eq!(
            sender_key("phone@s.whatsapp.net", true, "one@g.us", "one"),
            sender_key("lid@lid", true, "two@g.us", "two")
        );
        assert_ne!(
            sender_key("", false, "one@g.us", "one"),
            sender_key("", false, "one@g.us", "two")
        );
        assert_eq!(
            sender_key("canonical@s.whatsapp.net", false, "one@g.us", "one"),
            sender_key("canonical@s.whatsapp.net", false, "two@g.us", "two")
        );
    }
}
