# Gregor

> *"When Gregor Samsa woke one morning from troubled dreams…"* — a personal Kafka browser.

One shared core, two hosts:

```
src/
  Gregor.Core      all Kafka logic — no UI, no HTTP
  Gregor.Desktop   Avalonia app, calls Core in-process
  Gregor.Api       ASP.NET Core (REST + SignalR) over the same Core, for a future web UI
```

## Run

```bash
docker compose up -d                       # local Kafka on localhost:9092
dotnet run --project src/Gregor.Desktop # desktop
dotnet run --project src/Gregor.Api     # optional web backend
```

In the app: *Add connection* → `localhost:9092` → pick a topic → it loads the newest messages.

Create some test data:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders
docker compose exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
> {"id":1,"status":"OK"}
> {"id":2,"status":"FAILED"}
```

Filter example: `value.status === 'FAILED'`

## Tests

End-to-end checks against the local broker (browsing modes, filters, cancellation, Load older, Browse unconsumed, produce/re-send, consumer-group lag, Schema Registry Avro + JSON Schema):

```bash
docker compose up -d                       # Kafka + Schema Registry
dotnet run --project tests/Gregor.E2E      # reseeds test data, then runs every check
```

## Design rules

- **ViewModels stay thin.** Anything a web client would also need goes in Core.
- **Streaming = `IAsyncEnumerable<KafkaMessage>`.** Avalonia uses `await foreach`; SignalR streams it natively.
- **Browsing never commits offsets:** manual `Assign()`, auto-commit off, throwaway group id.
- **Every call takes a `CancellationToken`** (tab closed / websocket disconnected → consume loop stops).
- **Secrets behind `IClusterConnectionStore`.** Desktop: file (→ OS keychain later). Web: per-user server-side store.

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

## Next steps

1. Schema Registry decoding (Avro/Protobuf) in `PayloadDecoder`
2. Consumer groups + lag view in desktop
3. Produce / re-send selected message dialog
4. Connection secrets → OS keychain; SASL/SSL fields in the UI
5. Batch UI updates for large reads; paging "older" from the oldest loaded offset
