//! Local chat placement, kept inside the account's encrypted archive.

use std::collections::HashSet;

use rusqlite::params;

use super::{Archive, Result, SEARCH_COLUMNS, SEARCHED_TEXT, search_pattern, searched_message};
use crate::model::{ChatId, Message};

pub(super) const KEY: &str = "wassup_backroom_v1";

impl Archive {
    pub(crate) fn backroom(&self) -> Result<HashSet<ChatId>> {
        self.meta(KEY)?
            .map(|value| serde_json::from_str(&value).map_err(|_| rusqlite::Error::InvalidQuery))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    fn write_backroom(&self, chats: &HashSet<ChatId>) -> Result<()> {
        let mut ordered: Vec<_> = chats.iter().collect();
        ordered.sort();
        let json = serde_json::to_string(&ordered).map_err(|_| rusqlite::Error::InvalidQuery)?;
        self.set_meta(KEY, &json)
    }

    /// Validate the complete batch before changing any membership.
    pub(crate) fn set_backroom(&self, chats: &[ChatId], backroom: bool) -> Result<HashSet<ChatId>> {
        let mut saved = HashSet::new();
        self.with_durable_write(|| {
            let transaction = self.connection.unchecked_transaction()?;
            let mut members = self.backroom()?;
            for id in chats {
                if backroom {
                    let eligible = self
                        .chat(id)?
                        .is_some_and(|chat| !chat.archived && !chat.locked);
                    if !eligible {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                } else if id.is_empty() || (!members.contains(id) && self.chat(id)?.is_none()) {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }
            for id in chats {
                if backroom {
                    members.insert(id.clone());
                } else {
                    members.remove(id);
                }
            }
            self.write_backroom(&members)?;
            transaction.commit()?;
            saved = members;
            Ok(())
        })?;
        Ok(saved)
    }

    /// Called within the identity-mapping transaction.
    pub(super) fn merge_backroom(&self, from: &str, to: &str) -> Result<bool> {
        let mut members = self.backroom()?;
        let changed = members.remove(from);
        if changed {
            members.insert(to.to_owned());
            self.write_backroom(&members)?;
        }
        Ok(changed)
    }

    /// Select the section before LIMIT, so hidden matches cannot crowd out its results.
    pub(crate) fn search_messages_in_section(
        &self,
        needle: &str,
        limit: usize,
        backroom: bool,
        archived: bool,
    ) -> Result<Vec<Message>> {
        let members = self.backroom()?;
        let json = serde_json::to_string(&members).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let sql = format!(
            "SELECT {SEARCH_COLUMNS} FROM messages
             WHERE json_valid(content) AND {SEARCHED_TEXT} LIKE ?1 ESCAPE '\\'
             AND EXISTS (SELECT 1 FROM chats c WHERE c.id = messages.chat AND c.locked = 0
                 AND ((?5 = 1 AND c.archived = 1) OR (?5 = 0 AND (?4 = 0 OR c.archived = 0))))
             AND (?5 = 1 OR (EXISTS (SELECT 1 FROM json_each(?3) WHERE value = messages.chat)) = ?4)
             ORDER BY timestamp DESC, COALESCE(history_order, 9223372036854775807) DESC, rowid DESC
             LIMIT ?2"
        );
        self.connection
            .prepare(&sql)?
            .query_map(
                params![
                    search_pattern(needle),
                    limit as i64,
                    json,
                    backroom,
                    archived
                ],
                searched_message,
            )?
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Chat;

    fn chat(archive: &Archive, id: &str) {
        archive
            .upsert_chat(&Chat::new(id.into(), "Fixture".into()))
            .unwrap();
    }

    #[test]
    fn backroom_batch_is_atomic_and_survives_encrypted_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive.db");
        let key = [7; 32];
        let archive = Archive::open_with_key(&path, &key).unwrap();
        for id in ["a", "b", "locked"] {
            chat(&archive, id);
        }
        archive
            .connection
            .execute("UPDATE chats SET locked = 1 WHERE id = 'locked'", [])
            .unwrap();
        assert!(
            archive
                .set_backroom(&["a".into(), "locked".into()], true)
                .is_err()
        );
        assert!(archive.backroom().unwrap().is_empty());
        let expected = HashSet::from(["a".to_owned(), "b".to_owned()]);
        assert_eq!(
            archive
                .set_backroom(&["a".into(), "b".into(), "a".into()], true)
                .unwrap(),
            expected
        );
        drop(archive);
        let reopened = Archive::open_with_key(&path, &key).unwrap();
        assert_eq!(reopened.backroom().unwrap(), expected);
        assert!(Archive::in_memory().unwrap().backroom().unwrap().is_empty());
        assert_eq!(
            reopened.set_backroom(&["a".into()], false).unwrap(),
            HashSet::from(["b".into()])
        );
    }

    #[test]
    fn backroom_write_failure_preserves_the_complete_previous_set() {
        let archive = Archive::in_memory().unwrap();
        for id in ["a", "b", "c"] {
            chat(&archive, id);
        }
        archive.set_backroom(&["a".into()], true).unwrap();
        archive.connection.execute_batch("CREATE TRIGGER fail_backroom BEFORE UPDATE ON meta WHEN NEW.key = 'wassup_backroom_v1' BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
        assert!(
            archive
                .set_backroom(&["b".into(), "c".into()], true)
                .is_err()
        );
        assert_eq!(archive.backroom().unwrap(), HashSet::from(["a".into()]));
    }

    #[test]
    fn backroom_alias_merge_keeps_membership_and_rolls_back_on_failure() {
        let archive = Archive::in_memory().unwrap();
        chat(&archive, "9@lid");
        chat(&archive, "15550001@s.whatsapp.net");
        archive.set_backroom(&["9@lid".into()], true).unwrap();
        archive.connection.execute_batch("CREATE TRIGGER fail_backroom BEFORE UPDATE ON meta WHEN NEW.key = 'wassup_backroom_v1' BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
        assert!(archive.put_lid("9", "15550001").is_err());
        assert!(archive.backroom().unwrap().contains("9@lid"));
        assert!(archive.lids().unwrap().is_empty());
        archive
            .connection
            .execute_batch("DROP TRIGGER fail_backroom")
            .unwrap();
        archive.put_lid("9", "15550001").unwrap();
        assert_eq!(
            archive.backroom().unwrap(),
            HashSet::from(["15550001@s.whatsapp.net".into()])
        );
    }

    #[test]
    fn backroom_search_scopes_before_limit_and_preserves_privacy() {
        let archive = Archive::in_memory().unwrap();
        for id in ["main", "back", "archived", "locked"] {
            chat(&archive, id);
        }
        archive
            .set_backroom(&["back".into(), "archived".into(), "locked".into()], true)
            .unwrap();
        archive.connection.execute_batch("UPDATE chats SET archived = 1 WHERE id = 'archived'; UPDATE chats SET locked = 1 WHERE id = 'locked';").unwrap();
        for i in 0..120 {
            let id = i.to_string();
            let destination = if i % 2 == 0 { "main" } else { "back" };
            archive
                .insert_message(
                    &super::super::tests::message(destination, &id, i, false),
                    None,
                )
                .unwrap();
        }
        for id in ["archived", "locked"] {
            archive
                .insert_message(
                    &super::super::tests::message(id, "newest", 1000, false),
                    None,
                )
                .unwrap();
        }
        for backroom in [false, true] {
            let matches = archive
                .search_messages_in_section("message", 50, backroom, false)
                .unwrap();
            assert_eq!(matches.len(), 50);
            assert!(
                matches
                    .iter()
                    .all(|message| message.chat == if backroom { "back" } else { "main" })
            );
        }
        let archived = archive
            .search_messages_in_section("newest", 50, false, true)
            .unwrap();
        assert_eq!(archived.len(), 1);
        assert_eq!(archived[0].chat, "archived");
        assert!(
            archive
                .search_messages_in_section("message", 50, false, true)
                .unwrap()
                .iter()
                .all(|message| message.chat == "archived")
        );
        archive.set_backroom(&["archived".into()], false).unwrap();
        assert_eq!(
            archive
                .search_messages_in_section("newest", 50, false, false)
                .unwrap()[0]
                .chat,
            "archived"
        );
        archive
            .connection
            .execute("UPDATE meta SET value = 'invalid' WHERE key = ?1", [KEY])
            .unwrap();
        assert!(
            archive
                .search_messages_in_section("message", 50, false, false)
                .is_err()
        );
        assert!(archive.backroom().is_err());
    }

    #[test]
    fn backroom_alias_change_is_published_even_after_the_chat_row_was_removed() {
        let archive = Archive::in_memory().unwrap();
        chat(&archive, "9@lid");
        archive.set_backroom(&["9@lid".into()], true).unwrap();
        archive
            .connection
            .execute("DELETE FROM chats WHERE id = '9@lid'", [])
            .unwrap();
        assert!(archive.put_lid("9", "15550001").unwrap());
        assert_eq!(
            archive.backroom().unwrap(),
            HashSet::from(["15550001@s.whatsapp.net".into()])
        );
    }

    #[test]
    fn backroom_reset_failure_keeps_both_account_keys_and_stops_cleanup() {
        let archive = Archive::in_memory().unwrap();
        chat(&archive, "fixture");
        archive
            .set_meta(super::super::CAPTURE_ACCOUNT_KEY, "old-account")
            .unwrap();
        archive.set_backroom(&["fixture".into()], true).unwrap();
        archive.connection.execute_batch("CREATE TRIGGER fail_backroom_reset BEFORE DELETE ON meta WHEN OLD.key = 'wassup_backroom_v1' BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
        assert!(archive.clear().is_err());
        assert_eq!(
            archive
                .meta(super::super::CAPTURE_ACCOUNT_KEY)
                .unwrap()
                .as_deref(),
            Some("old-account")
        );
        assert!(archive.backroom().unwrap().contains("fixture"));
        assert!(archive.chat("fixture").unwrap().is_some());
    }
}
