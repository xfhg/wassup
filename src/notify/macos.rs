//! The native call that hands private content to Notification Center runs under
//! Wassup's revocation lock. Permission and delivery acknowledgements are async.

use super::*;
use block2::{DynBlock, RcBlock};
use objc2::rc::Retained;
use objc2::runtime::{Bool, NSObject, NSObjectProtocol, ProtocolObject};
use objc2::{AnyThread, define_class, msg_send};
use objc2_foundation::{NSArray, NSBundle, NSError, NSString, NSURL, NSUUID};
use objc2_user_notifications::{
    UNAuthorizationOptions, UNMutableNotificationContent, UNNotification, UNNotificationAttachment,
    UNNotificationDefaultActionIdentifier, UNNotificationPresentationOptions,
    UNNotificationRequest, UNNotificationResponse, UNNotificationSound, UNUserNotificationCenter,
    UNUserNotificationCenterDelegate,
};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, OnceLock};
use tokio::sync::{oneshot, watch};

// Notification Center holds a weak delegate. This singleton owns no mutable
// instance data. Individual click callbacks route through opaque request UUIDs.
static CLICKS: LazyLock<Mutex<HashMap<String, oneshot::Sender<bool>>>> =
    LazyLock::new(Mutex::default);

define_class!(
    #[unsafe(super(NSObject))]
    #[name = "WassupNotificationDelegate"]
    struct Delegate;

    unsafe impl NSObjectProtocol for Delegate {}
    unsafe impl UNUserNotificationCenterDelegate for Delegate {
        #[unsafe(method(userNotificationCenter:willPresentNotification:withCompletionHandler:))]
        fn present(
            &self,
            _center: &UNUserNotificationCenter,
            notification: &UNNotification,
            complete: &DynBlock<dyn Fn(UNNotificationPresentationOptions)>,
        ) {
            let mut options =
                UNNotificationPresentationOptions::Banner | UNNotificationPresentationOptions::List;
            if notification.request().content().sound().is_some() {
                options |= UNNotificationPresentationOptions::Sound;
            }
            complete.call((options,));
        }

        #[unsafe(method(userNotificationCenter:didReceiveNotificationResponse:withCompletionHandler:))]
        fn respond(
            &self,
            _center: &UNUserNotificationCenter,
            response: &UNNotificationResponse,
            complete: &DynBlock<dyn Fn()>,
        ) {
            let id = response.notification().request().identifier().to_string();
            let open =
                *response.actionIdentifier() == *unsafe { UNNotificationDefaultActionIdentifier };
            ClickRoute::respond(&id, open);
            complete.call(());
        }
    }
);

fn notification_center() -> Option<Retained<UNUserNotificationCenter>> {
    // currentNotificationCenter raises an Objective-C exception for an unbundled process.
    let bundle = NSBundle::mainBundle();
    if bundle.bundleIdentifier()?.to_string() != super::notification_app_id()
        || bundle.bundleURL().pathExtension()?.to_string() != "app"
    {
        return None;
    }
    let center = UNUserNotificationCenter::currentNotificationCenter();
    static DELEGATE: OnceLock<Option<Retained<Delegate>>> = OnceLock::new();
    let delegate = DELEGATE
        .get_or_init(|| {
            if center.delegate().is_some() {
                return None;
            }
            let delegate: Retained<Delegate> =
                unsafe { msg_send![super(Delegate::alloc().set_ivars(())), init] };
            center.setDelegate(Some(ProtocolObject::from_ref(&*delegate)));
            Some(delegate)
        })
        .as_ref()?;
    // Another SDK may have replaced the weak delegate after startup.
    let active = center.delegate()?;
    std::ptr::eq(
        Retained::as_ptr(&active).cast::<()>(),
        Retained::as_ptr(delegate).cast::<()>(),
    )
    .then_some(center)
}

struct ClickRoute(String);

impl ClickRoute {
    fn register(id: &str) -> (Self, oneshot::Receiver<bool>) {
        let (sender, receiver) = oneshot::channel();
        CLICKS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id.to_owned(), sender);
        (Self(id.to_owned()), receiver)
    }

    fn respond(id: &str, open: bool) {
        if let Some(click) = CLICKS.lock().unwrap_or_else(|p| p.into_inner()).remove(id) {
            let _ = click.send(open);
        }
    }
}

impl Drop for ClickRoute {
    fn drop(&mut self) {
        CLICKS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
    }
}

fn withdraw(id: &str) {
    let ids = NSArray::from_retained_slice(&[NSString::from_str(id)]);
    let center = UNUserNotificationCenter::currentNotificationCenter();
    center.removePendingNotificationRequestsWithIdentifiers(&ids);
    center.removeDeliveredNotificationsWithIdentifiers(&ids);
}

fn picture_file(path: &Path) -> Option<tempfile::NamedTempFile> {
    // Notification Center can move an attachment. Give it a private copy and
    // preserve the avatar in the account's cache.
    const LIMIT: u64 = 2 * 1024 * 1024;
    let file = std::fs::File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() > LIMIT {
        return None;
    }
    let reader = image::ImageReader::new(std::io::BufReader::new(file))
        .with_guessed_format()
        .ok()?;
    let extension = match reader.format()? {
        image::ImageFormat::Png => ".png",
        image::ImageFormat::Jpeg => ".jpg",
        image::ImageFormat::Gif => ".gif",
        _ => return None,
    };
    let mut copy = tempfile::Builder::new().suffix(extension).tempfile().ok()?;
    if std::io::copy(&mut reader.into_inner().take(LIMIT + 1), &mut copy).ok()? > LIMIT {
        return None;
    }
    Some(copy)
}

fn picture_attachment(
    path: &Path,
) -> Option<(tempfile::NamedTempFile, Retained<UNNotificationAttachment>)> {
    let copy = picture_file(path)?;
    let url = NSURL::from_file_path(copy.path())?;
    // No untyped options are passed. The URL names only our regular temporary file.
    let attachment = unsafe {
        UNNotificationAttachment::attachmentWithIdentifier_URL_options_error(
            &NSString::from_str("avatar"),
            &url,
            None,
        )
    }
    .ok()?;
    Some((copy, attachment))
}

async fn permission(center: &UNUserNotificationCenter) -> bool {
    // All deliveries can wait on one open system permission prompt. Revoking
    // the last delivery drops its private data without waiting for the user.
    static PROMPT: Mutex<Option<watch::Receiver<bool>>> = Mutex::new(None);
    let (mut grant, request) = {
        let mut active = PROMPT.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(active) = &*active {
            (active.clone(), None)
        } else {
            let (tx, rx) = watch::channel(false);
            *active = Some(rx.clone());
            (rx, Some(tx))
        }
    };
    if let Some(tx) = request {
        let reply = RcBlock::new(move |ok: Bool, error: *mut NSError| {
            PROMPT.lock().unwrap_or_else(|p| p.into_inner()).take();
            let _ = tx.send(ok.as_bool() && error.is_null());
        });
        center.requestAuthorizationWithOptions_completionHandler(
            UNAuthorizationOptions::Alert
                | UNAuthorizationOptions::Badge
                | UNAuthorizationOptions::Sound,
            &reply,
        );
    }
    grant.changed().await.is_ok() && *grant.borrow()
}

fn native_request(
    title: &str,
    body: &str,
    picture: Option<&Path>,
    sound: &NotificationSound,
) -> (
    String,
    Retained<UNNotificationRequest>,
    Option<tempfile::NamedTempFile>,
) {
    objc2::rc::autoreleasepool(|_| {
        let id = NSUUID::new().UUIDString();
        let content = UNMutableNotificationContent::new();
        content.setTitle(&NSString::from_str(title));
        content.setBody(&NSString::from_str(body));
        let native = match native_sound(sound) {
            fastframe_notifications::Sound::Default => Some(UNNotificationSound::defaultSound()),
            fastframe_notifications::Sound::Named(name) => {
                Some(UNNotificationSound::soundNamed(&NSString::from_str(&name)))
            }
            fastframe_notifications::Sound::Silent => None,
        };
        content.setSound(native.as_deref());
        let attachment = picture.and_then(picture_attachment);
        if let Some((_, image)) = &attachment {
            content.setAttachments(&NSArray::from_slice(&[&**image]));
        }
        let request =
            UNNotificationRequest::requestWithIdentifier_content_trigger(&id, &content, None);
        (id.to_string(), request, attachment.map(|(file, _)| file))
    })
}

// Keep the same limits as the other adapters before allocating native strings.
fn valid_text(title: &str, body: &str) -> bool {
    !title.is_empty()
        && title.len() <= 4096
        && body.len() <= 65_536
        && !title.contains('\0')
        && !body.contains('\0')
}

#[expect(clippy::too_many_arguments)]
pub(super) fn deliver(
    title: &str,
    body: &str,
    picture: Option<&Path>,
    sound: &NotificationSound,
    target: NotificationTarget,
    opened: Arc<Mutex<Vec<NotificationTarget>>>,
    wake: impl Fn() + Send + 'static,
    mut cancelled: oneshot::Receiver<Stop>,
    publication: Arc<Mutex<()>>,
    failed: impl FnOnce(),
) {
    if !before_showing(&mut cancelled) {
        return;
    }
    if !valid_text(title, body) {
        failed();
        return;
    }
    let Some(center) = objc2::rc::autoreleasepool(|_| notification_center()) else {
        failed();
        return;
    };
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
    else {
        failed();
        return;
    };
    runtime.block_on(async {
        tokio::select! {
            biased;
            _ = &mut cancelled => return,
            grant = permission(&center) => if !grant { failed(); return; }
        }
        let (id, request, picture) = native_request(title, body, picture, sound);
        let (answered, answer) = oneshot::channel();
        // The OS can finish importing its attachment after this listener is evicted.
        let answer_and_picture = Mutex::new(Some((answered, picture)));
        let withdrawn = Arc::new(AtomicBool::new(false));
        let closed = Arc::clone(&withdrawn);
        let ack_id = id.clone();
        let ack = RcBlock::new(move |error: *mut NSError| {
            // A clear can race the native acknowledgement. Repeat removal once
            // admission completes, even if the waiting worker already exited.
            if error.is_null() && closed.load(Ordering::SeqCst) {
                withdraw(&ack_id);
            }
            if let Some((tx, _file)) = answer_and_picture
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
            {
                let _ = tx.send(error.is_null());
            }
        });
        let Some((_route, mut click)) = submit_if_waiting(&publication, &mut cancelled, || {
            let route = ClickRoute::register(&id);
            center.addNotificationRequest_withCompletionHandler(&request, Some(&ack));
            route
        }) else {
            return;
        };
        drop(request);
        drop(ack);
        let close = || {
            withdrawn.store(true, Ordering::SeqCst);
            withdraw(&id);
        };
        tokio::select! {
            biased;
            stop = &mut cancelled => {
                if stop != Ok(Stop::Release) { close(); }
                return;
            }
            result = tokio::time::timeout(Duration::from_secs(30), answer) => {
                if !matches!(result, Ok(Ok(true))) { close(); failed(); return; }
            }
        }
        if !played_by_notification(sound) {
            play_sound(sound.clone());
        }
        tokio::select! {
            biased;
            stop = &mut cancelled => if stop != Ok(Stop::Release) { close(); },
            action = &mut click => if action == Ok(true) {
                opened.lock().unwrap_or_else(|p| p.into_inner()).push(target);
                wake();
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_content_keeps_the_desktop_text_limits() {
        assert!(valid_text("title", &"b".repeat(65_536)));
        assert!(!valid_text("", "body"));
        assert!(!valid_text("title", "contains\0nul"));
        assert!(!valid_text(&"a".repeat(4097), ""));
        assert!(!valid_text("title", &"b".repeat(65_537)));
    }

    #[test]
    fn a_native_response_completes_only_its_registered_delivery() {
        let (released, mut first_account) = ClickRoute::register("test-first");
        let (_active, mut second_account) = ClickRoute::register("test-second");
        drop(released);
        ClickRoute::respond("test-first", true);
        assert!(matches!(
            first_account.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        ));
        assert!(matches!(
            second_account.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        ClickRoute::respond("test-second", true);
        assert_eq!(second_account.try_recv(), Ok(true));
        let (_active, mut dismissed) = ClickRoute::register("test-dismissed");
        ClickRoute::respond("test-dismissed", false);
        assert_eq!(dismissed.try_recv(), Ok(false));
    }

    #[test]
    fn the_native_picture_uses_a_private_copy_of_the_cached_avatar() {
        let temp = tempfile::tempdir().unwrap();
        let avatar = temp.path().join("avatar");
        image::RgbaImage::new(1, 1)
            .save_with_format(&avatar, image::ImageFormat::Png)
            .unwrap();
        let copy = picture_file(&avatar).expect("a synthetic PNG can be staged");
        assert_ne!(copy.path(), avatar);
        assert_eq!(
            std::fs::read(copy.path()).unwrap(),
            std::fs::read(avatar).unwrap()
        );
    }

    #[test]
    #[ignore = "requires access to the macOS Launch Services type database"]
    fn macos_accepts_the_staged_picture_attachment() {
        let temp = tempfile::tempdir().unwrap();
        let avatar = temp.path().join("avatar");
        image::RgbaImage::new(1, 1)
            .save_with_format(&avatar, image::ImageFormat::Png)
            .unwrap();
        assert!(picture_attachment(&avatar).is_some());
    }
}
