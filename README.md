<p align="center">
  <img src="assets/brand/wassup-readme.png" alt="Wassup" width="256" height="256">
</p>

<h1 align="center">Wassup</h1>

A native WhatsApp client for macOS, written in Rust.

## Backroom

Backroom is a separate chat list that Wassup stores locally for each account.
Moving a chat there silences its message alerts and keeps it out of the main
list, its search results, and the unread count. Calls still ring as usual.

Right-click a chat and choose **Move to Backroom**. Open **Backroom** in the
sidebar to read it. To move it back, right-click the chat and choose **Move to Chats**.

## Deleted messages

Wassup saves an encrypted copy of direct and group messages as they arrive,
along with edits it receives and attachments it finishes downloading. The copies
stay in `~/Wassup` on your Mac and unlock through macOS Keychain. If a message
is later deleted, open **Deleted** in the sidebar to read the saved original by
chat or sender, with any saved edits and nearby messages. Choose **Export chat**
in the chat header to save its deletions and context as plaintext.

## Limits

Capture requires Wassup to be running and connected, with the Mac awake.
Only received messages and completed downloads are protected. View-once
media, calls, statuses, channels, and historical backfill are excluded.
Deleted and exports show only known, unlocked chats.

**Backups need both `~/Wassup` and its Keychain keys.** Recovery-key export is
not available yet. This is an unofficial client and can risk account suspension.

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
