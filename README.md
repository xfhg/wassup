<p align="center">
  <img src="assets/brand/wassup-readme.png" alt="Wassup" width="256" height="256">
</p>

<h1 align="center">Wassup</h1>

A native WhatsApp client for macOS, written in Rust, that preserves remotely deleted
messages. 

- **Deleted messages:** browse by chat or sender, with surrounding context and
  visible revisions. Export a chat's deletions and context from its header.
- **Encrypted archive:** messages, revisions, and attachments in `~/Wassup`,
  unlocked automatically through macOS Keychain.
- **Backroom:** move chats out of the main list and silence their message alerts
  in Wassup. Calls stay unchanged; placement is encrypted and does not sync.

## Limits

Capture requires Wassup to be running and connected, with the Mac awake.
Only received messages and completed downloads are protected. View-once
media, calls, statuses, channels, and historical backfill are excluded.
Deleted and exports show only known, unlocked chats.

**Backups need both `~/Wassup` and its Keychain keys.** Recovery-key export is
not available yet. This is an unofficial client and can risk account suspension.

## Privacy controls

Changing or removing the Locked chats code requires the current code in Settings.
Forgotten app-password recovery unlinks every account and resumes unfinished cleanup
after a restart. The permanent capture archive and user-created sticker packs survive
relinking. The replacement phone starts with its own Recent and Favorite stickers.
If a saved account's identity cannot be verified, Wassup keeps its private history
closed until you restore its matching session or explicitly unlink that slot.

On macOS, locking Wassup cancels private banners still waiting for submission.
On Linux and Windows, setting an app password gives message and call notifications
generic text and removes sender pictures.

Opening a call link shows the destination, call mode and devices before you join.
Wassup fetches a link preview after you edit externally supplied message text.
Optional previews are suppressed on proxy routes that cannot enforce the private
network restriction. Proxy credentials require a literal loopback IP address.
Use a local tunnel if an upstream proxy needs credentials.

Clipboard files are copied for review. A GIF sends the cached MP4 used for its preview.
In-app audio playback supports up to 15 minutes at 48 kHz mono. Longer downloaded
files remain available. Completed plaintext exports remain in the location you chose.

## Build

Apple Silicon macOS requires the pinned [Rust toolchain](rust-toolchain.toml),
Xcode Command Line Tools, CMake, Python 3.11+, and one valid Apple Development
signing identity. Set `CODESIGN_IDENTITY` to an exact identity name or full
fingerprint when choosing another valid signer. Reuse the same signer for updates.

```sh
scripts/build-wassup-macos.sh
```

Creates `dist/Wassup.app`. Install and launch it manually.

MIT licensed. See [LICENSE](LICENSE) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).
Based on [ZapFast](https://github.com/crmne/zapfast).
