# Gregor

> *"When Gregor Samsa woke one morning from troubled dreams…"* — a personal Kafka browser.

A cross-platform desktop app (Avalonia, .NET 10) for looking inside Kafka: browse and filter messages,
see consumer-group lag, and re-send messages. Read-only by default: browsing never commits offsets or joins groups.

## Features

- **Clusters**: add/edit connections (bootstrap servers, SSL/SASL PLAIN/SCRAM, optional Schema Registry with basic auth),
  test connection. Passwords in the OS keychain: DPAPI (Windows), Keychain (macOS), Secret Service (Linux).
- **Messages**: start from Newest / Oldest / Offset / Time, one partition or all, limit; JavaScript filter
  (`value.status === 'FAILED' && headers.source === 'shop'`) with inline syntax errors. Newest + filter scans backwards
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
  `value.currency must be one of: CZK, EUR`); unchanged or Protobuf/binary values are sent byte-for-byte.
- **Keyboard**: Ctrl/⌘ K topics · Ctrl/⌘ F filter · Ctrl/⌘ Enter browse · Esc stop · Ctrl/⌘ L load older ·
  Ctrl/⌘ R re-send · F5 refresh · F1 all shortcuts.
- **Themes**: dark and light, following the OS. Built on Avalonia 12.

Tested with 1,000,000 messages: newest 500 in 0.25 s; 100k rows load in ~2 s (≈140 MB); a filter scans ~120k msg/s;
Stop is immediate.

Not yet: creating/deleting topics, ACLs, Kafka Connect, the web UI, editing Protobuf values.

## Download & run

Download builds from the repo's **Releases** page. To publish a version: bump `<Version>` in
`src/Gregor.Desktop/Gregor.Desktop.csproj`, optionally add `docs/release-notes/vX.Y.Z.md`, then run the **Release**
workflow from the Actions tab (or push a `vX.Y.Z` tag). It builds every platform and creates the release.

Locally, `./scripts/package.sh` builds the same self-contained packages (no .NET needed) into `dist/`
(`PLATFORMS="windows linux macos"` picks which):
Windows (`Gregor.exe`), macOS Apple Silicon and Intel (`Gregor.app`), Linux x64 (`gregor`). Each has a
"Read me first.txt" with the one-time OS security steps for unsigned apps.

## Run

```bash
docker compose up -d                        # Kafka on localhost:9092 + Schema Registry on :8081
dotnet run --project src/Gregor.Desktop
```

Add a connection: `localhost:9092`, Schema Registry `http://localhost:8081`.

## Tests

```bash
docker compose up -d
dotnet run --project tests/Gregor.E2E            # reseeds test data, then ~50 end-to-end checks
dotnet run --project tests/Gregor.Screenshots    # renders every screen headlessly → ./screenshots
```

E2E covers: browsing modes, limits, filters (incl. on Avro/Protobuf fields), cancellation, Newest+filter and Load older
paging, Browse unconsumed, produce, exact and edited re-send, consumer-group lag, reset offsets (preview, stale preview,
active group, undo, audit), Schema Registry Avro / Protobuf / JSON Schema, fallback without a registry. Set
`GREGOR_TEST_KEYRING=1` inside a desktop session to also test the Linux keychain. The screenshot runner uses its own config folder (`GREGOR_CONFIG_DIR`), never your saved connections.

## Layout

```
src/
  Gregor.Core      all Kafka logic — no UI, no HTTP
  Gregor.Desktop   Avalonia app (MVVM, CommunityToolkit.Mvvm), calls Core in-process
  Gregor.Api       ASP.NET Core (REST + SignalR) over the same Core, for a future web UI
tests/
  Gregor.E2E          end-to-end checks against the docker-compose cluster
  Gregor.Screenshots  headless renders of every screen
scripts/seed-test-data.sh
```

## Design rules

- **ViewModels stay thin.** Anything a web client would also need goes in Core.
- **Streaming = `IAsyncEnumerable<KafkaMessage>`.** Avalonia uses `await foreach`; SignalR streams it natively.
- **Browsing never commits offsets:** manual `Assign()`, auto-commit off, throwaway group id.
- **Every call takes a `CancellationToken`** (Stop button / websocket disconnect → consume loop stops).
- **Secrets behind `ISecretProtector`.** Windows: DPAPI. macOS: Keychain (`security`). Linux: Secret Service
  (`secret-tool`), falling back to the `chmod 600` connections file. `GREGOR_CONFIG_DIR` overrides the config folder.

## Web API

| Method | Route |
|---|---|
| GET  | `/api/clusters` |
| GET  | `/api/clusters/{id}/topics` |
| GET  | `/api/clusters/{id}/topics/{topic}/partitions` |
| GET  | `/api/clusters/{id}/consumer-groups` |
| GET  | `/api/clusters/{id}/consumer-groups/{groupId}/lag` |
| POST | `/api/clusters/{id}/produce` |
| Hub  | `/hubs/messages` → `stream("Browse", BrowseRequest)` |
