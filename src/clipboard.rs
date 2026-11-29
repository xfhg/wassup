//! Wayland selections are served by their owner. Winit's event loop stops
//! dispatching when the window closes to the tray. Give text a background
//! owner at copy time so closing the window never has to reclaim a selection.

use wayland_client::globals::{Global, GlobalListContents, registry_queue_init};
use wayland_client::protocol::{wl_registry, wl_seat};
use wayland_client::{Connection, Dispatch, Proxy, QueueHandle};
use wl_clipboard_rs::copy::{MimeType, Options, Seat, Source};

/// Registered after the transcript plugin so copied messages retain their
/// headers and emoji. Image copies keep their existing platform handler.
pub struct CopyText;

impl egui::plugin::Plugin for CopyText {
    fn debug_name(&self) -> &'static str {
        "wassup-wayland-copy"
    }

    fn output_hook(&mut self, _: &egui::Context, output: &mut egui::FullOutput) {
        offer_text(&mut output.platform_output.commands, |text| {
            let Some(name) = seat_name() else {
                return false;
            };
            let mut options = Options::new();
            options.seat(Seat::Specific(name));
            options
                .copy(Source::Bytes(text.as_bytes().into()), MimeType::Text)
                .is_ok()
        });
    }
}

fn offer_text(commands: &mut Vec<egui::OutputCommand>, copy: impl FnOnce(&str) -> bool) {
    use egui::OutputCommand::{CopyImage, CopyText};
    // Platform commands are ordered. An image copied after text must win.
    let last = commands
        .iter()
        .rfind(|command| matches!(command, CopyText(_) | CopyImage(_)));
    if let Some(CopyText(text)) = last
        && copy(text)
    {
        commands.retain(|command| !matches!(command, CopyText(_) | CopyImage(_)));
    }
}

#[derive(Default)]
struct SeatName(Option<String>);

impl Dispatch<wl_registry::WlRegistry, GlobalListContents> for SeatName {
    fn event(
        _: &mut Self,
        _: &wl_registry::WlRegistry,
        _: wl_registry::Event,
        _: &GlobalListContents,
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
    }
}

impl Dispatch<wl_seat::WlSeat, ()> for SeatName {
    fn event(
        state: &mut Self,
        _: &wl_seat::WlSeat,
        event: wl_seat::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        if let wl_seat::Event::Name { name } = event {
            state.0 = Some(name);
        }
    }
}

// Winit exposes the active seat's clipboard, but not its name. When more
// than one seat is present, leave selection ownership with winit.
fn sole_seat(globals: &[Global]) -> Option<u32> {
    let mut seats = globals
        .iter()
        .filter(|global| global.interface == wl_seat::WlSeat::interface().name);
    let seat = seats.next()?;
    (seat.version >= 2 && seats.next().is_none()).then_some(seat.name)
}

fn seat_name() -> Option<String> {
    let connection = Connection::connect_to_env().ok()?;
    let (globals, mut queue) = registry_queue_init::<SeatName>(&connection).ok()?;
    let id = globals.contents().with_list(sole_seat)?;
    let _seat = globals
        .registry()
        .bind::<wl_seat::WlSeat, _, _>(id, 2, &queue.handle(), ());
    let mut name = SeatName::default();
    queue.roundtrip(&mut name).ok()?;
    if globals.contents().with_list(sole_seat) != Some(id) {
        return None;
    }
    name.0.filter(|name| !name.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use egui::OutputCommand::{CopyImage, CopyText};

    #[test]
    fn only_a_single_named_seat_can_receive_copied_text() {
        let seat = |name, version| Global {
            name,
            interface: "wl_seat".to_owned(),
            version,
        };
        assert_eq!(sole_seat(&[seat(7, 2)]), Some(7));
        assert_eq!(sole_seat(&[]), None);
        assert_eq!(sole_seat(&[seat(7, 1)]), None);
        assert_eq!(sole_seat(&[seat(7, 4), seat(9, 2)]), None);
        assert_eq!(sole_seat(&[seat(7, 2), seat(9, 1)]), None);
    }

    #[test]
    fn last_copy_wins_and_a_failed_offer_uses_normal_window_copy() {
        let image = || CopyImage(egui::ColorImage::example());
        let mut commands = vec![image(), CopyText("selected text".into())];
        offer_text(&mut commands, |_| false);
        assert!(matches!(commands.as_slice(), [CopyImage(_), CopyText(_)]));
        offer_text(&mut commands, |text| text == "selected text");
        assert!(commands.is_empty());
        commands.extend([CopyText("earlier".into()), image()]);
        offer_text(&mut commands, |_| panic!("the final copy is an image"));
        assert!(matches!(commands.as_slice(), [CopyText(_), CopyImage(_)]));
    }
}
