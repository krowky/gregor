# Gregor

> *"When Gregor Samsa woke one morning from troubled dreams…"* — a personal Kafka browser.

A cross-platform desktop app (Avalonia, .NET 10) for looking inside Kafka: browse and filter messages,
see consumer-group lag, and re-send messages. Read-only by default: browsing never commits offsets or joins groups.

## Features

- **Clusters**: add/edit connections (bootstrap servers, SSL/SASL PLAIN/SCRAM, optional Schema Registry with basic auth),
  test connection. Passwords in the OS keychain: DPAPI (Windows), Keychain (macOS), Secret Service (Linux).
- **Messages**: start from Newest / Oldest / Offset / Time, one partition or all, limit; JavaScript filter
  (`value.status === 'FAILED' && headers.source === 'shop'`) with inline syntax errors; a filter that runs over 1 s on one
  message (a loop that never ends) stops the read and says where. Newest + filter scans backwards
  until it has enough matches; **Load older** pages back without gaps or duplicates; live "N scanned" progress.
  Inspector with syntax-coloured JSON, key and headers; Copy JSON.
- **Schema Registry**: Avro, Protobuf (from the registry's .proto, no generated classes) and JSON Schema decode to
  JSON; filters work on decoded fields.
- **Consumer groups**: state, members, total lag, lag per partition; **Browse unconsumed**.
- **Reset offsets**: Earliest / Latest / Offset / Time / Shift by, all or one partition. Live preview (re-processed vs
  skipped), blocked while the group has active members, type the group name to confirm, refused if someone committed
  since the preview, **Undo**, and an audit log (`reset-audit.log`) with the previous offsets.
- **Produce / Re-send**: prefilled from the selected message, review step naming cluster and topic. Avro and JSON
  Schema values can be edited (re-encoded with the same schema, with readable errors like
  `value.currency must be one of: CZK, EUR`). Whatever you don't edit (key, value, headers) is re-sent byte-for-byte,
  including Protobuf and binary values, repeated headers and values longer than shown.
- **Keyboard**: Ctrl/⌘ K topics · Ctrl/⌘ F filter · Ctrl/⌘ Enter browse · Esc stop · Ctrl/⌘ L load older ·
  Ctrl/⌘ R re-send · F5 refresh · F1 all shortcuts.
- **Themes**: dark and light, following the OS. Built on Avalonia 12.

Tested with 1,000,000 messages: newest 500 in 0.25 s; 100k rows load in ~2 s (≈140 MB); a filter scans ~120k msg/s;
Stop is immediate.

Not yet: creating/deleting topics, ACLs, Kafka Connect, the web UI, editing Protobuf values.

## Download

Get the latest version from the **Releases** page. No .NET installation is needed.

| Platform | File | Start |
|---|---|---|
| Windows (x64) | `Gregor-…-windows-x64.zip` | Extract, run `Gregor.exe`. If SmartScreen appears: **More info → Run anyway**. |
| macOS (Apple Silicon) | `Gregor-…-macos-arm64.zip` | Move `Gregor.app` to Applications, then right-click → **Open** the first time. |
| macOS (Intel) | `Gregor-…-macos-x64.zip` | Same as above. |
| Linux (x64) | `Gregor-…-linux-x64.tar.gz` | Extract, run `./gregor`. |

Each download includes a short *Read me first.txt*.

## Getting started

1. Click **+ Add connection**, enter your bootstrap servers (e.g. `localhost:9092`) and, optionally, a Schema Registry
   URL. **Test connection**, then **Save**.
2. Pick a topic on the left: the newest messages load right away.
3. Press **F1** to see all keyboard shortcuts.

Connections are stored in your user settings folder; passwords go to your OS keychain where one is available. If
`connections.json` can't be read (for example after editing it by hand), Gregor starts with no connections and keeps the
file next to it as `connections.json.unreadable-<time>`, so nothing is lost. If the keychain is locked, editing a
connection keeps its saved passwords unless you type new ones. Every offset reset is recorded in `reset-audit.log` in the same folder.

## License

Copyright © 2026 Michal Chroust. Gregor is free software, licensed under the
[GNU General Public License v3.0 or later](LICENSE): you may use, share and modify it, and versions you distribute must
stay under the same license. The downloads also contain third-party components under their own licenses, listed in
[THIRD-PARTY-NOTICES.txt](THIRD-PARTY-NOTICES.txt).
