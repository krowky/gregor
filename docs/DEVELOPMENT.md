# Development

## Run from source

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
