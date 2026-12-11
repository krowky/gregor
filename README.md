# Gregor

> *"When Gregor Samsa woke one morning from troubled dreams…"* — a personal Kafka browser.

A cross-platform desktop app (Avalonia, .NET 10) for looking inside Kafka: browse and filter messages,
see consumer-group lag, and re-send messages. Read-only by default: browsing never commits offsets or joins groups.

## v1 features

- **Clusters**: add/edit connections (bootstrap servers, SSL/SASL PLAIN/SCRAM, optional Schema Registry with basic auth), test connection.
- **Messages**: start from Newest / Oldest / Offset / Time, one partition or all, limit; JavaScript filter
  (`value.status === 'FAILED' && headers.source === 'shop'`) with inline syntax errors; **Load older** paging;
  inspector with syntax-coloured JSON, key and headers; Copy JSON.
- **Schema Registry**: Avro and JSON Schema values decode to JSON (filters work on decoded fields).
  Protobuf shows its schema id (decoding needs the .proto descriptors — v2).
- **Consumer groups**: state, members, total lag, lag per partition with progress; **Browse unconsumed**
  opens the topic at each partition's committed offset.
- **Produce / Re-send**: prefilled from the selected message, JSON validation, review step that names the cluster
  and topic before sending. Schema-encoded and binary values are re-sent byte-for-byte (editing them is v2).
- **Themes**: dark and light, following the OS.

Not in v1: resetting offsets, creating/deleting topics, ACLs, Kafka Connect, the web UI.

## Run

```bash
docker compose up -d                        # Kafka on localhost:9092 + Schema Registry on :8081
dotnet run --project src/Gregor.Desktop
```

Add a connection: `localhost:9092`, Schema Registry `http://localhost:8081`.

## Tests

```bash
docker compose up -d
dotnet run --project tests/Gregor.E2E            # reseeds test data, then 31 end-to-end checks
dotnet run --project tests/Gregor.Screenshots    # renders every screen headlessly → ./screenshots
```

E2E covers: browsing modes, limits, filters (incl. on Avro fields), cancellation, Load older, Browse unconsumed,
produce and exact re-send, consumer-group lag/details, Schema Registry Avro + JSON Schema, graceful fallback without
a registry. The screenshot runner uses its own config folder (`GREGOR_CONFIG_DIR`), never your saved connections.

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
- **Secrets behind `ISecretProtector`.** Windows: DPAPI (current user). macOS/Linux v1: connections file is `chmod 600`;
  Keychain/libsecret is v2. `GREGOR_CONFIG_DIR` overrides the config folder.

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
