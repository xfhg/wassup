//! Local chat placement and quiet-message policy.

use super::*;

impl App {
    pub fn in_backroom(&self, chat: &str) -> bool {
        self.backroom_chats.contains(chat)
    }

    /// Archive and lock folders take precedence over local placement.
    pub fn chat_in_list_section(&self, chat: &Chat) -> bool {
        self.backroom_loaded
            && (self.locked_folder_open()
                || (self.show_archived && chat.archived)
                || (self.in_backroom(&chat.id) == self.show_backroom
                    && !self.show_archived
                    && (!self.show_backroom || (!chat.archived && !chat.locked))))
    }

    pub fn backroom_candidates(&self) -> Vec<&Chat> {
        let needle = crate::util::search_key(self.backroom_picker_search.trim());
        let mut chats: Vec<_> = self
            .chats
            .iter()
            .filter(|chat| {
                self.backroom_loaded
                    && !chat.archived
                    && !chat.locked
                    && !self.in_backroom(&chat.id)
                    && !self.unlisted_stranger(chat)
                    && (needle.is_empty()
                        || self.name_matches(&self.chat_title(chat), &needle)
                        || chat.phone().is_some_and(|phone| phone.contains(&needle)))
            })
            .collect();
        chats.sort_by_cached_key(|chat| crate::util::search_key(&self.chat_title(chat)));
        chats
    }

    pub fn backroom_unread(&self) -> usize {
        self.chats
            .iter()
            .filter(|chat| {
                self.in_backroom(&chat.id) && !chat.archived && !chat.locked && chat.looks_unread()
            })
            .count()
    }

    pub(super) fn invalidate_list_search(&mut self) {
        self.search_request = self.search_request.wrapping_add(1);
        self.search_hits.clear();
        self.search_selected = None;
        self.search_due = None;
    }

    pub(super) fn close_section_chat(&mut self) {
        if let Some(id) = self.open_chat.clone() {
            if !self.events_hidden {
                self.park_composer();
                self.close_chat_search();
                self.picked_call = None;
            }
            self.leave_chat(&id);
        }
    }

    pub(super) fn show_backroom(&mut self, show: bool) {
        if self.show_backroom != show
            || self.show_archived
            || self.show_starred
            || self.locked_folder
            || self
                .open_chat
                .as_ref()
                .is_some_and(|id| self.in_backroom(id) != show)
        {
            self.close_section_chat();
            self.search.clear();
            self.invalidate_list_search();
        }
        if self.locked_folder {
            self.close_locked_folder();
        }
        self.show_backroom = show;
        self.show_archived = false;
        self.show_starred = false;
        self.unread_kept.clear();
        self.page = Page::Chats;
        self.sidebar_visible = true;
        if self.backroom_loaded
            && let Some(error) = self.backroom_error.take()
        {
            self.toast_error(error);
        }
    }

    pub(super) fn set_backroom(&mut self, chats: Vec<ChatId>, backroom: bool) {
        if !self.backroom_loaded || self.backroom_pending.is_some() || chats.is_empty() {
            return;
        }
        self.backroom_sequence = self.backroom_sequence.wrapping_add(1);
        let request = self.backroom_sequence;
        self.backroom_pending = Some(request);
        self.backend.send(Command::SetBackroom {
            request,
            chats,
            backroom,
        });
    }

    pub(super) fn apply_backroom(&mut self, chats: HashSet<ChatId>, moved: bool) {
        let initial = !self.backroom_loaded;
        let changed = self
            .backroom_chats
            .symmetric_difference(&chats)
            .cloned()
            .collect::<Vec<_>>();
        self.backroom_chats = chats;
        self.backroom_loaded = true;
        self.backroom_error = None;
        for id in &changed {
            if self.in_backroom(id) {
                self.clear_chat_notifications(id);
            }
        }
        if moved
            && self
                .open_chat
                .as_ref()
                .is_some_and(|id| changed.contains(id))
        {
            self.close_section_chat();
        } else if initial && let Some(id) = self.open_chat.clone() {
            self.show_backroom = self.in_backroom(&id);
        }
        if !changed.is_empty() {
            self.invalidate_list_search();
            if !self.search.trim().is_empty() {
                self.search_due = Some(Instant::now());
            }
        }
    }

    pub(super) fn backroom_changed(
        &mut self,
        request: u64,
        result: Result<HashSet<ChatId>, String>,
    ) {
        if self.backroom_pending != Some(request) {
            return;
        }
        self.backroom_pending = None;
        match result {
            Ok(chats) => {
                self.apply_backroom(chats, true);
                self.backroom_picker_selected.clear();
                if !self.events_hidden {
                    if matches!(self.dialog, Some(Dialog::Backroom)) {
                        self.dialog = None;
                    }
                    self.toast(crate::i18n::gettext(self.locale, "Chats moved"));
                }
            }
            Err(error) => {
                if self.events_hidden {
                    self.backroom_error = Some(error);
                } else {
                    self.toast_error(error);
                }
            }
        }
    }
}
