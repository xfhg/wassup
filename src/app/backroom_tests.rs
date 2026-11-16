use super::*;

const MAIN: &str = "15550000001@s.whatsapp.net";
const QUIET: &str = "15550000002@s.whatsapp.net";
const GROUP: &str = "120363000000003@g.us";

fn fixture() -> (tempfile::TempDir, App) {
    let directory = tempfile::tempdir().unwrap();
    let mut app = App::headless(AppDirs::under(directory.path()), Settings::default()).0;
    app.chats = [MAIN, QUIET, GROUP]
        .into_iter()
        .map(|id| {
            let mut chat = Chat::new(id.into(), format!("Fixture {id}"));
            chat.last_activity = 1;
            chat.unread = 2;
            chat
        })
        .collect();
    app.window_focused = false;
    (directory, app)
}

fn membership(ids: &[&str]) -> HashSet<ChatId> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

fn message(chat: &str) -> Message {
    Message {
        id: "fixture-message".into(),
        chat: chat.into(),
        sender: MAIN.into(),
        sender_name: None,
        from_me: false,
        timestamp: crate::util::now(),
        content: Content::text("Fixture message"),
        status: Delivery::None,
        delivered_at: None,
        read_at: None,
        quoted: None,
        reactions: Vec::new(),
        history_order: None,
        edited: false,
        mentions: Vec::new(),
        forwarded: false,
        thumbnail: None,
    }
}

fn commands(app: &mut App) -> tokio::sync::mpsc::UnboundedReceiver<Command> {
    let (backend, commands) = Backend::recording();
    app.account_mut().backend = backend;
    commands
}

fn listed(app: &App) -> HashSet<ChatId> {
    app.visible_chats()
        .iter()
        .map(|chat| chat.id.clone())
        .collect()
}

#[test]
fn moves_wait_for_commit_and_ignore_failed_or_stale_results() {
    let (_directory, mut app) = fixture();
    let mut commands = commands(&mut app);
    let ctx = egui::Context::default();
    app.apply(
        Action::SetBackroom {
            chats: vec![QUIET.into(), GROUP.into()],
            backroom: true,
        },
        &ctx,
    );
    let first = app.backroom_pending.unwrap();
    assert!(
        matches!(commands.try_recv().unwrap(), Command::SetBackroom {
        request, chats, backroom: true,
    } if request == first && chats == [QUIET, GROUP])
    );
    assert!(app.backroom_chats.is_empty());
    assert_eq!(listed(&app).len(), 3);
    app.apply_backend_event(
        Event::BackroomChanged {
            request: first,
            result: Err("Fixture disk failure".into()),
        },
        true,
    );
    assert!(app.backroom_pending.is_none());
    assert!(app.backroom_chats.is_empty());

    app.apply(
        Action::SetBackroom {
            chats: vec![QUIET.into(), GROUP.into()],
            backroom: true,
        },
        &ctx,
    );
    let second = app.backroom_pending.unwrap();
    app.apply_backend_event(
        Event::BackroomChanged {
            request: first,
            result: Ok(membership(&[MAIN])),
        },
        true,
    );
    assert_eq!(app.backroom_pending, Some(second));
    assert!(app.backroom_chats.is_empty());
    app.apply_backend_event(
        Event::BackroomChanged {
            request: second,
            result: Ok(membership(&[QUIET, GROUP])),
        },
        true,
    );
    assert_eq!(listed(&app), membership(&[MAIN]));
    assert!(app.backroom_pending.is_none());

    app.apply(
        Action::SetBackroom {
            chats: vec![QUIET.into()],
            backroom: false,
        },
        &ctx,
    );
    let third = app.backroom_pending.unwrap();
    app.apply_backend_event(
        Event::BackroomChanged {
            request: third,
            result: Ok(membership(&[GROUP])),
        },
        true,
    );
    assert_eq!(listed(&app), membership(&[MAIN, QUIET]));
}

#[test]
fn committed_move_parks_text_and_attachments_without_reading_or_syncing_preferences() {
    let (directory, mut app) = fixture();
    let mut commands = commands(&mut app);
    let ctx = egui::Context::default();
    app.open_chat = Some(QUIET.into());
    app.chat_mut(QUIET).unwrap().muted_until = Some(0);
    app.composer = "Unsent fixture draft".into();
    let path = directory.path().join("fixture.txt");
    let attachment = app.stage(Pending::Document(path.clone()));
    app.apply(
        Action::SetBackroom {
            chats: vec![QUIET.into()],
            backroom: true,
        },
        &ctx,
    );
    let request = app.backroom_pending.unwrap();
    app.apply_backend_event(
        Event::BackroomChanged {
            request,
            result: Ok(membership(&[QUIET])),
        },
        true,
    );
    assert!(app.open_chat.is_none());
    assert!(!app.show_backroom);
    assert_eq!(app.drafts[QUIET], "Unsent fixture draft");
    assert_eq!(app.chat(QUIET).unwrap().unread, 2);
    let parked = &app.attachment_drafts[QUIET].pending;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].id, attachment);
    assert!(matches!(&parked[0].item, Pending::Document(saved) if saved == &path));
    let sent: Vec<_> = std::iter::from_fn(|| commands.try_recv().ok()).collect();
    assert!(
        !sent
            .iter()
            .any(|command| matches!(command, Command::MarkRead { .. }))
    );
    assert!(!app.chat(QUIET).unwrap().archived);
    assert!(!app.chat(QUIET).unwrap().locked);
    assert_eq!(app.chat(QUIET).unwrap().muted_until, Some(0));

    app.apply(Action::OpenChat(QUIET.into()), &ctx);
    assert!(app.show_backroom);
    assert_eq!(app.composer, "Unsent fixture draft");
    assert_eq!(app.pending[0].id, attachment);
}

#[test]
fn quiet_messages_include_mentions_and_replies_but_calls_still_notify() {
    let (_directory, mut app) = fixture();
    app.backroom_chats = membership(&[QUIET, GROUP]);
    app.me = Some("15550000009@s.whatsapp.net".into());
    app.account_mut().settings.limit_notifications = crate::settings::NotificationLimit::Group;
    let mut mention = message(GROUP);
    mention.mentions.push(crate::model::MentionRef {
        user: "15550000009".into(),
        id: app.me.clone().unwrap(),
    });
    let mut reply = message(GROUP);
    reply.quoted = Some(crate::model::Quoted {
        labelled: None,
        chat: None,
        id: "earlier".into(),
        sender: app.me.clone().unwrap(),
        sender_name: None,
        summary: "Fixture quote".into(),
        mentions: Vec::new(),
    });
    for incoming in [message(QUIET), message(GROUP), mention, reply] {
        app.maybe_notify(&incoming.chat, &incoming);
    }
    assert!(app.notifications.shown.is_empty());
    assert!(!app.wants_attention);
    app.maybe_notify(MAIN, &message(MAIN));
    assert_eq!(app.notifications.shown.len(), 1);

    app.handle_phone_only_call(crate::calls::CallUpdate {
        generation: 1,
        chat: QUIET.into(),
        direction: crate::model::CallDirection::Incoming,
        video: false,
        phase: crate::calls::CallPhase::Incoming,
        started: None,
        muted: false,
        camera_on: false,
        remote_video: false,
        video_requested: false,
        outcome: None,
        peer_audio: None,
        lost_devices: Vec::new(),
        microphone: None,
        speaker: None,
        camera: None,
        group: None,
    });
    assert_eq!(
        app.notifications.shown.len(),
        2,
        "Backroom keeps call alerts"
    );
}

#[test]
fn unread_totals_and_membership_are_isolated_per_account() {
    let (_directory, mut app) = fixture();
    app.backroom_chats = membership(&[QUIET, GROUP]);
    let (mut second, _) = Account::detached(
        &app.dirs,
        AccountId::parse("2").unwrap(),
        crate::settings::AccountSettings::default(),
    )
    .unwrap();
    second.chats = app.chats.clone();
    second.backroom_chats = membership(&[MAIN, GROUP]);
    app.accounts.push(second);
    assert_eq!(app.unread_chat_count_everywhere(), 2);
    assert_eq!(app.unread_chat_count_elsewhere(), 1);
    assert_eq!(app.backroom_unread(), 2);
    assert_eq!(app.unread_chats(ChatFilter::All), 1);
    app.show_backroom = true;
    assert_eq!(app.unread_chats(ChatFilter::All), 2);
    app.switch_account(&AccountId::parse("2").unwrap());
    assert_eq!(app.backroom_chats, membership(&[MAIN, GROUP]));
    assert_eq!(listed(&app), membership(&[QUIET]));
    app.switch_account(&AccountId::first());
    assert!(app.show_backroom);
    assert_eq!(listed(&app), membership(&[QUIET, GROUP]));
}

#[test]
fn folders_take_precedence_and_filters_do_not_restore_backroom_chats_to_main() {
    let (_directory, mut app) = fixture();
    let ctx = egui::Context::default();
    app.backroom_chats = membership(&[QUIET, GROUP]);
    for filter in [
        ChatFilter::All,
        ChatFilter::Unread,
        ChatFilter::Private,
        ChatFilter::Groups,
    ] {
        app.apply(Action::SetChatFilter(filter), &ctx);
        assert!(listed(&app).is_disjoint(&membership(&[QUIET, GROUP])));
    }
    app.apply(Action::SetChatFilter(ChatFilter::All), &ctx);
    app.apply(Action::ShowBackroom(true), &ctx);
    assert_eq!(listed(&app), membership(&[QUIET, GROUP]));
    app.chat_mut(QUIET).unwrap().archived = true;
    app.chat_mut(GROUP).unwrap().locked = true;
    assert!(listed(&app).is_empty());
    app.apply(Action::ShowArchived(true), &ctx);
    assert!(!app.show_backroom);
    assert_eq!(listed(&app), membership(&[QUIET]));
    app.settings.set_chat_lock_code(Some("fixture-code"));
    app.apply(Action::UnlockLockedFolder("fixture-code".into()), &ctx);
    assert_eq!(listed(&app), membership(&[GROUP]));
    assert!(!app.show_backroom);
    app.apply(Action::ShowBackroom(true), &ctx);
    app.chat_mut(QUIET).unwrap().archived = false;
    app.chat_mut(GROUP).unwrap().locked = false;
    assert_eq!(listed(&app), membership(&[QUIET, GROUP]));
}

#[test]
fn search_replies_must_match_request_section_and_current_membership() {
    let (_directory, mut app) = fixture();
    let ctx = egui::Context::default();
    app.backroom_chats = membership(&[QUIET]);
    app.apply(Action::Search("Fixture".into()), &ctx);
    app.request_search();
    let old = app.search_request;
    assert_eq!(listed(&app), membership(&[MAIN, GROUP]));
    app.apply(Action::ShowBackroom(true), &ctx);
    app.apply(Action::Search("Fixture".into()), &ctx);
    app.request_search();
    let current = app.search_request;
    for (request, backroom) in [(old, false), (old, true), (current, false)] {
        app.apply_backend_event(
            Event::SearchHits {
                query: "Fixture".into(),
                request,
                backroom,
                archived: false,
                messages: vec![message(MAIN)],
            },
            true,
        );
        assert!(app.search_hits.is_empty());
    }
    app.apply_backend_event(
        Event::SearchHits {
            query: "Fixture".into(),
            request: current,
            backroom: true,
            archived: false,
            messages: vec![
                message(MAIN),
                message(QUIET),
                message("unknown@s.whatsapp.net"),
            ],
        },
        true,
    );
    assert_eq!(app.search_hits.len(), 1);
    assert_eq!(app.search_hits[0].chat, QUIET);
    assert_eq!(listed(&app), membership(&[QUIET]));
}

#[test]
fn explicit_open_routes_follow_membership_and_calls_keep_their_layout() {
    let (_directory, mut app) = fixture();
    let ctx = egui::Context::default();
    app.backroom_chats = membership(&[QUIET]);
    for action in [
        Action::OpenChat(QUIET.into()),
        Action::StartChat {
            id: QUIET.into(),
            name: "Fixture".into(),
            dismiss_dialog: true,
        },
        Action::OpenMessage {
            chat: QUIET.into(),
            message: "fixture-message".into(),
        },
    ] {
        app.show_backroom = false;
        app.page = Page::Settings;
        app.apply(action, &ctx);
        assert_eq!(app.page, Page::Chats);
        assert!(app.show_backroom);
        assert_eq!(app.open_chat.as_deref(), Some(QUIET));
    }
    app.apply(Action::Open(Page::Calls), &ctx);
    app.show_backroom = false;
    app.apply(Action::OpenChat(QUIET.into()), &ctx);
    assert_eq!(app.page, Page::Calls);
    assert!(app.in_backroom(QUIET));
    app.composer = "Call view draft".into();
    app.apply(Action::Open(Page::Chats), &ctx);
    assert!(!app.show_backroom);
    assert!(app.open_chat.is_none());
    assert_eq!(app.drafts[QUIET], "Call view draft");
}

#[test]
fn archived_search_includes_archived_members_and_rejects_old_main_results() {
    let (_directory, mut app) = fixture();
    let ctx = egui::Context::default();
    app.backroom_chats = membership(&[QUIET, GROUP]);
    app.chat_mut(QUIET).unwrap().archived = true;
    app.apply(Action::ShowArchived(true), &ctx);
    app.apply(Action::Search("Fixture".into()), &ctx);
    app.request_search();
    assert_eq!(listed(&app), membership(&[QUIET]));
    let request = app.search_request;
    app.apply_backend_event(
        Event::SearchHits {
            query: "Fixture".into(),
            request,
            backroom: false,
            archived: false,
            messages: vec![message(MAIN)],
        },
        true,
    );
    assert!(app.search_hits.is_empty());
    app.apply_backend_event(
        Event::SearchHits {
            query: "Fixture".into(),
            request,
            backroom: false,
            archived: true,
            messages: vec![message(QUIET), message(GROUP), message(MAIN)],
        },
        true,
    );
    assert_eq!(app.search_hits.len(), 1);
    assert_eq!(app.search_hits[0].chat, QUIET);
    app.apply(Action::ShowArchived(false), &ctx);
    assert!(
        app.search_hits.is_empty(),
        "archived hits cannot appear in main search"
    );
    assert!(app.search_request > request);
    assert!(app.search_due.is_some());
}

#[test]
fn empty_sections_and_moved_chats_restore_correctly_from_history() {
    let (_directory, mut app) = fixture();
    let ctx = egui::Context::default();
    app.record_location();
    app.actions.push(Action::ShowBackroom(true));
    app.apply_actions(&ctx);
    app.apply(Action::NavigateBack, &ctx);
    assert!(!app.show_backroom);
    app.apply(Action::NavigateForward, &ctx);
    assert!(app.show_backroom);
    app.backroom_chats.insert(QUIET.into());
    assert!(app.show_location(
        Location {
            page: Page::Chats,
            chat: Some(QUIET.into()),
            backroom: false
        },
        &ctx
    ));
    assert!(app.show_backroom, "current placement wins over old history");
    assert_eq!(app.open_chat.as_deref(), Some(QUIET));
}

#[test]
fn arrivals_reconnect_and_chat_snapshots_preserve_placement() {
    let (_directory, mut app) = fixture();
    app.backroom_chats = membership(&[QUIET]);
    let mut updated = app.chat(QUIET).unwrap().clone();
    updated.unread += 1;
    updated.last_activity = crate::util::now();
    app.apply_backend_event(Event::ChatUpdated(Box::new(updated)), true);
    app.apply_backend_event(
        Event::Incoming {
            chat: QUIET.into(),
            message: Box::new(message(QUIET)),
        },
        true,
    );
    app.apply_backend_event(Event::Chats(app.chats.clone()), true);
    app.handle_link(LinkStatus::Connecting, true);
    assert!(app.in_backroom(QUIET));
    assert!(!listed(&app).contains(QUIET));
    assert!(app.notifications.shown.is_empty());
}

#[test]
fn unavailable_membership_hides_lists_and_alerts_until_a_snapshot_arrives() {
    let (_directory, mut app) = fixture();
    app.backroom_loaded = false;
    app.open_chat = Some(QUIET.into());
    assert!(listed(&app).is_empty());
    assert_eq!(app.unread_chat_count_everywhere(), 0);
    app.maybe_notify(MAIN, &message(MAIN));
    assert!(app.notifications.shown.is_empty());
    app.apply_backend_event(
        Event::Backroom {
            chats: membership(&[QUIET]),
        },
        true,
    );
    assert!(
        app.show_backroom,
        "restored chat chooses its loaded section"
    );
    assert_eq!(listed(&app), membership(&[QUIET]));
    app.apply_backend_event(
        Event::BackroomUnavailable("Fixture read failure".into()),
        true,
    );
    assert!(listed(&app).is_empty());
    assert!(app.open_chat.is_none());
    assert!(!app.backroom_loaded);
}

#[test]
fn restored_archived_member_does_not_open_under_backroom() {
    let (_directory, mut app) = fixture();
    app.backroom_loaded = false;
    app.open_chat = Some(QUIET.into());
    app.chat_mut(QUIET).unwrap().archived = true;
    app.apply_backend_event(
        Event::Backroom {
            chats: membership(&[QUIET]),
        },
        true,
    );
    app.apply_backend_event(Event::Chats(app.chats.clone()), true);
    assert!(!(app.show_backroom && app.open_chat.is_some()));
    assert!(
        app.in_backroom(QUIET),
        "archive precedence retains membership"
    );
}

#[test]
fn remote_archive_or_lock_closes_backroom_chat_without_losing_its_draft() {
    for locked in [false, true] {
        let (_directory, mut app) = fixture();
        app.backroom_chats = membership(&[QUIET]);
        app.show_backroom = true;
        app.open_chat = Some(QUIET.into());
        app.composer = "Draft before privacy update".into();
        let mut changed = app.chat(QUIET).unwrap().clone();
        changed.locked = locked;
        changed.archived = !locked;
        app.apply_backend_event(Event::ChatUpdated(Box::new(changed)), true);
        app.apply_actions(&egui::Context::default());
        assert!(app.open_chat.is_none());
        assert_eq!(app.drafts[QUIET], "Draft before privacy update");
        assert!(app.in_backroom(QUIET));
        assert!(!listed(&app).contains(QUIET));
    }
}

#[test]
fn hidden_accounts_move_results_do_not_close_the_active_composer() {
    let (_directory, mut app) = fixture();
    let (mut second, _) = Account::detached(
        &app.dirs,
        AccountId::parse("2").unwrap(),
        crate::settings::AccountSettings::default(),
    )
    .unwrap();
    let (backend, _commands, events) = Backend::recording_with_events();
    second.backend = backend;
    second.chats = app.chats.clone();
    second.open_chat = Some(QUIET.into());
    second.backroom_pending = Some(1);
    app.accounts.push(second);
    app.open_chat = Some(MAIN.into());
    app.composer = "Active account draft".into();
    events
        .send(Event::BackroomChanged {
            request: 1,
            result: Ok(membership(&[QUIET])),
        })
        .unwrap();
    app.handle_events();
    assert!(app.backroom_chats.is_empty());
    assert_eq!(app.open_chat.as_deref(), Some(MAIN));
    assert_eq!(app.composer, "Active account draft");
    assert!(app.accounts[1].backroom_chats.contains(QUIET));
    assert!(app.accounts[1].open_chat.is_none());
}
