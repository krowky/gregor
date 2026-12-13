# Development

## Run from source

```bash
podman compose up -d                        # Kafka on localhost:9092 + Schema Registry on :8081
dotnet run --project src/Gregor.Desktop
```

Add a connection: `localhost:9092`, Schema Registry `http://localhost:8081`.

The local cluster (`compose.yaml`) runs on [Podman](https://podman.io) with
[podman-compose](https://github.com/containers/podman-compose) as its compose provider:

- Linux: install `podman` and `podman-compose` from your distribution (e.g. `dnf install podman podman-compose`,
  `apt install podman podman-compose`).
- Windows and macOS: install Podman, run `podman machine init` once and `podman machine start` after each reboot,
  then `pip install podman-compose`.

`podman compose` uses the first compose provider it finds, and Docker's `docker-compose` comes before
`podman-compose`. With Docker's compose installed too, it fails with "failed to connect to the docker API at
unix:///run/podman/podman.sock". Choose podman-compose explicitly (add it to your shell profile to keep it):

```bash
export PODMAN_COMPOSE_PROVIDER=podman-compose
```

`podman compose down` stops it. `scripts/seed-test-data.sh` (run by the E2E tests) reaches the broker with
`podman exec gregor-kafka`, and needs bash (Git Bash on Windows).

## Tests

```bash
dotnet test --project tests/Gregor.Core.Tests    # unit + property tests for Core, no broker needed (~10 s)
dotnet test --project tests/Gregor.Desktop.Tests # property tests for ViewModels, no broker, no window (~2 s)
dotnet test --project tests/Gregor.Api.Tests     # the API in-process: stays local, returns no secrets (~2 s)
podman compose up -d
dotnet run --project tests/Gregor.E2E            # reseeds test data, then ~50 end-to-end checks
dotnet run --project tests/Gregor.Screenshots    # renders every screen headlessly → ./screenshots
```

E2E covers: browsing modes, limits, filters (incl. on Avro/Protobuf fields), cancellation, Newest+filter and Load older
paging, Browse unconsumed, produce, exact and edited re-send, consumer-group lag, reset offsets (preview, stale preview,
active group, undo, audit), Schema Registry Avro / Protobuf / JSON Schema, fallback without a registry. Set
`GREGOR_TEST_KEYRING=1` inside a desktop session to also test the Linux keychain. The screenshot runner uses its own config folder (`GREGOR_CONFIG_DIR`), never your saved connections.

CI (`.github/workflows/ci.yml`) builds everything and runs `Gregor.Core.Tests`, `Gregor.Desktop.Tests` and `Gregor.Api.Tests` on every pull request and push to
`main`, and runs `Gregor.Core.Tests` once more with `TZ=America/New_York`, because the runners are in UTC and would hide
code that reads a zone-less timestamp in the computer's own zone. E2E and screenshots need the local cluster and a look at the output, so they stay manual.

### Core property tests

`tests/Gregor.Core.Tests` (xUnit v3 + [CsCheck](https://github.com/AnthonyLloyd/CsCheck)) feeds the payload decoders
generated input: random bytes, plausible Protobuf field soup, and valid Protobuf / Avro messages with bytes flipped,
inserted or cut off. It checks that decoding never throws or blows up memory, that valid UTF-8 and JSON are always
recognised, and that valid messages (and edited Avro values) decode to exactly what was encoded. Avro values Gregor
shows (logical types, NaN and infinities included) must encode back to the same bytes, and an edit that doesn't fit
the schema must be refused with an error that names the field. Every Protobuf field kind (64-bit integers past 2^53,
NaN, maps with repeated or missing keys, timestamps under any culture) is checked against what proto3 JSON would show.
The Schema Registry is faked with NSubstitute.

Browsing and resets are tested the same way, without a broker:

- `BrowseTests` reads random topics through `FakeKafka.cs`: a log with offset gaps (also right before the high
  watermark), a low watermark above 0, out-of-order timestamps, and a consumer that behaves like librdkafka at its least
  convenient (partitions served in random order, empty polls, missing end-of-partition events, unknown position until
  the first fetch, a message after pause, pause state surviving a new assignment). Forward browses must return the
  first matches from the start position (also per-partition start offsets, as "Browse unconsumed" uses) and report the
  right ranges and whether anything older is left; "Load older" pages must never repeat or skip a match, must go
  backwards, and must be full unless nothing older is left or the scan limit stopped them. No browse may wait for the
  stall timeout when a partition is done. Facts pin down how much is read (Newest reads an even share of the limit per
  partition, then windows growing by 4), the stall safety net (a silent broker stops after 15 s of empty polls), errors
  reaching the caller, that stopping early or cancelling stops the reading thread even with messages buffered, and that
  a message keeps its raw bytes and headers exactly when its text and header dictionary can't give them back.
- `FilterTests`: random JavaScript filters over random messages agree with a small reference evaluator (a runtime error
  is "no match"); validation and compilation agree on any input and never run the expression; the per-message time
  and memory limits stop a runaway filter (with the browse reporting where) but never trip on ordinary ones. The time
  limit runs on the injected `TimeProvider`, so tests use a clock that ticks on every read.
- `ConnectionStoreTests` saves, edits, clears and deletes connections at random against a fake keychain that locks
  and unlocks, reopening the store in between: what is read back is what was saved, in order (an edit keeps its
  place); a password in the keychain is never in the file, and saving one connection while the keychain is locked never
  erases another's; the keychain keeps nothing of a deleted connection or a cleared password; the file is owner-only. A
  damaged `connections.json` is moved aside unchanged (`connections.json.unreadable-<time>`) and the store keeps
  working.
- `ResetTargetsTests` checks where a reset moves a group: inside the log, what the strategy says (exact arithmetic, no
  overflow), and Undo puts back exactly the previous offset.
- `ModelTests` pins the numbers the screens show: a group's lag, next offset and progress, a reset preview's lag
  before and after, and how payloads are pretty-printed and previewed.

- A failure prints a seed. Reproduce it with `CsCheck_Seed=<seed> dotnet test --project tests/Gregor.Core.Tests`.
- Property tests fix their iteration count; for a longer hunt, raise `iter:` locally (or use `time:` seconds).
- CsCheck's `Gen.Char` is ASCII only: use `TestSupport.Unicode(...)` for text so multi-byte UTF-8 is exercised.
- A stack overflow can't be caught, so it shows up as a crashed test host ("Stack overflow."), not a failed test.

### ViewModel property tests

`tests/Gregor.Desktop.Tests` drives ViewModels the way the window does (set properties, run commands only when they
can execute) with random sequences of steps, and checks invariants after every step. A failure prints the shortest
sequence of steps it found and a seed.

- Reset-offsets dialog: user input, Apply/Undo clicks, server answers arriving in any order or failing, other consumers
  committing or joining, and time passing.
- Messages screen: opening topics, switching clusters, changing the query, Browse, Load older, Stop and row selection,
  while reads deliver, finish or fail in any order. The grid may only show the cluster, topic and query on screen,
  never a message twice, and exactly what was read once reading is done; Load older continues the query on screen.
- Produce dialog: typing, Review/Back/Send/Cancel, and sends answered late, written or refused. Review is enabled
  exactly when the form can be sent, a send carries what was on screen, and the dialog closes once: with the result
  when the message was written, never as cancelled while a send may still write it.
- Re-send (`ResendTests`), on the real Core browse, decode, encode and produce over `FakeKafka.cs`: a message of any
  shape (JSON compact or indented, text, binary, Avro, JSON Schema, unknown schema, longer than shown; headers repeated,
  missing or binary) is read back, opened, reviewed and sent. Unchanged, it is produced byte for byte as it was; an
  edited key, value or header is exactly what was typed.
- Consumer groups screen: switching clusters, refresh, search, selection, Browse unconsumed and Reset offsets, while
  groups commit (also before the log start or past its end), gain or lose members, appear or disappear, and every
  call answers late or fails. Only the open cluster's groups that match the search are listed, in lag order; the
  details show a group in the list; the numbers agree (100% consumed exactly when nothing is left); a reset dialog
  opens for the group, topic and cluster that were clicked; and once all answers are in, a refresh shows the cluster as
  it is (`FakeGroups` answers with the state at the time of the call, so a slow answer is out of date).
- Connection dialog: edits, Test connection answered or failed in any order, Save and Cancel. Saving an unchanged
  connection gives it back exactly; a password the keychain couldn't give back is kept unless a new one is typed; a
  test result always describes the settings on screen; closing the dialog stops a test still running.

- `FakeCluster` is a scriptable `IClusterService`: each call waits until the test answers or fails it, so replies can
  be reordered. It applies resets with the same rules as `ClusterService` (blocker, stale-preview refusal).
- `FakeKafka.cs` and `TestSupport.cs` are linked in from `Gregor.Core.Tests`, so ViewModels can also run on the real
  Core services. `FakeKafkaClients.Produced` records what was produced.
- `FakeBrowser` is a scriptable `IMessageBrowser` whose reads the test drives message by message (`FakeTopics` serves
  partition lists the same way). Its streams resume on the UI loop, not the thread pool (so not `ReadAllAsync`).
- `UiLoop` is a single-threaded `SynchronizationContext` standing in for the UI thread; `Drain()` runs everything
  posted so far, so a test step ends with the ViewModel idle.
- Commands are run through `ExecuteAsync` and their tasks checked, so an exception that would crash the app fails the
  test instead of depending on where it gets rethrown.
- Time comes from `FakeTimeProvider`, so debounces run when the test advances the clock, not on a real timer.
- A fixed bug gets a regression `[Fact]` with the shortest sequence that found it.

### Mutation testing

[Stryker.NET](https://stryker-mutator.io/docs/stryker-net/introduction/) changes Core's code one small edit at a time
(`>` to `>=`, a removed call, `Any` to `All`) and runs the tests against each change; a change no test notices points at
code the tests don't really check. It takes about an hour, so it is run by hand now and then, not in CI:

```bash
dotnet tool restore
cd tests/Gregor.Core.Tests
CsCheck_Threads=1 DOTNET_GCHeapHardLimit=0x100000000 dotnet dotnet-stryker --test-runner mtp --project Gregor.Core.csproj \
  --test-project Gregor.Core.Tests.csproj --test-project ../Gregor.Desktop.Tests/Gregor.Desktop.Tests.csproj \
  --reporter Html --reporter Progress --concurrency 2
```

The report lands in `tests/Gregor.Core.Tests/StrykerOutput/` (ignored by git). The two variables keep memory in check:
a mutant can turn a bounded loop into an unbounded one, and with several test hosts running CsCheck on every core the
kernel otherwise kills them. Many survivors are equivalent (a check another one already covers, the order of
equal-cost work, exception message wording); read them as hints and write a test only where the behaviour matters.
Code only reachable with a broker (`ClusterService`, `KafkaClientFactory`) shows as uncovered: E2E covers it.

**Testability rule:** time comes from `TimeProvider` through DI (`TimeProvider.System` is registered in
`AddGregorCore`), never `DateTime.Now`/`DateTimeOffset.UtcNow` or `Task.Delay` without a `TimeProvider`. Kafka clients
come from `IKafkaClientFactory` and Schema Registry clients from `ISchemaRegistryClients`, so Core runs against any
implementation of the Confluent client interfaces. Logic that
needs no broker (like `ResetTargets`) is a plain function. ViewModels don't touch Avalonia's `Dispatcher`: they continue
on the UI thread's `SynchronizationContext` (`await`, `Progress<T>`). Dependencies are required constructor parameters;
don't add optional parameters or members that exist only for tests.

## Layout

```
src/
  Gregor.Core      all Kafka logic — no UI, no HTTP
  Gregor.Desktop   Avalonia app (MVVM, CommunityToolkit.Mvvm), calls Core in-process
  Gregor.Api       ASP.NET Core (REST + SignalR) over the same Core, for a future web UI
tests/
  Gregor.Core.Tests   unit + property tests for Core (no broker)
  Gregor.Desktop.Tests  property tests for ViewModels (no broker, no window)
  Gregor.Api.Tests    the API in-process (WebApplicationFactory): local-only, no secrets returned
  Gregor.E2E          end-to-end checks against the compose.yaml cluster
  Gregor.Screenshots  headless renders of every screen
scripts/seed-test-data.sh
```

## Licensing and dependencies

Gregor is GPL-3.0-or-later (`LICENSE`). Release packages bundle every NuGet package the desktop app uses plus the .NET
runtime, so they ship `THIRD-PARTY-NOTICES.txt` with all of those licenses.

- After adding, removing or upgrading a package, run `python3 scripts/third-party-notices.py` and commit the
  regenerated `THIRD-PARTY-NOTICES.txt`. It restores for all release platforms and reads what actually ships.
- A dependency under a license not seen before needs its SPDX text in `scripts/licenses/<id>.txt` (from
  [spdx/license-list-data](https://github.com/spdx/license-list-data/tree/main/text)); the script says so.
- Dependencies must be compatible with GPL-3.0: MIT, BSD, Apache-2.0, MPL-2.0, LGPL and OFL (fonts) are fine;
  GPL-2.0-only, SSPL, "non-commercial" and proprietary licenses are not.
- Fonts or other assets bundled inside a package can carry their own license (the Inter font is OFL-1.1); those are
  listed by hand in the script's `EXTRA_COMPONENTS`.

## Design rules

- **ViewModels stay thin.** Anything a web client would also need goes in Core.
- **Streaming = `IAsyncEnumerable<KafkaMessage>`.** Avalonia uses `await foreach`; SignalR streams it natively.
- **Browsing never commits offsets:** manual `Assign()`, auto-commit off, throwaway group id.
- **Every call takes a `CancellationToken`** (Stop button / websocket disconnect → consume loop stops).
- **Secrets behind `ISecretProtector`.** Windows: DPAPI. macOS: Keychain (`security`). Linux: Secret Service
  (`secret-tool`), falling back to the `chmod 600` connections file (a password stored there is marked `plain:`, so
  it can't be mistaken for a keychain reference). A stored value in no format Gregor writes reads as a password that
  couldn't be read; there is no support for older formats yet. Saving or deleting one connection leaves the other
  entries exactly as stored. `GREGOR_CONFIG_DIR` overrides the config folder.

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
