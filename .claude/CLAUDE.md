# Gregor: notes for Claude

Gregor is the owner's personal Kafka browser: a cross-platform desktop app (Avalonia 12, .NET 10), inspired by KaDeck.
The owner is a senior .NET/Angular/React developer based in Prague. User-facing docs: `README.md`.
Developer docs: `docs/DEVELOPMENT.md`; releasing: `docs/RELEASING.md`.

## Structure

- `src/Gregor.Core`: all Kafka logic (browse, filter, decode, produce, groups, reset offsets, secrets). No UI, no HTTP.
- `src/Gregor.Desktop`: Avalonia MVVM app (CommunityToolkit.Mvvm). Assembly name `Gregor`, so resources are `avares://Gregor/...`.
- `src/Gregor.Api`: ASP.NET Core REST + SignalR over the same Core, for a future web UI. No auth yet.
- `tests/Gregor.Core.Tests`: fast unit and property (fuzz-style) tests for Core, no broker needed (xUnit v3, CsCheck).
- `tests/Gregor.Desktop.Tests`: stateful property tests for ViewModels (random actions, reordered server answers,
  fake clock), no broker, no window.
- `tests/Gregor.Api.Tests`: the API in-process (WebApplicationFactory): local-only checks, no secrets returned.
- `tests/Gregor.E2E`: end-to-end checks against the `compose.yaml` cluster (Podman). Reseeds its own data.
- `tests/Gregor.Screenshots`: renders every screen headlessly into `./screenshots`, and drives some flows and keys.

## Rules that matter

- ViewModels stay thin; anything a web client would also need belongs in Core.
- Browsing must never commit offsets or join groups: manual `Assign()`, auto-commit off, throwaway group id.
- Streaming is `IAsyncEnumerable<KafkaMessage>`; every call takes a `CancellationToken`.
- Memory matters at 100k+ rows: `DecodedPayload` stores only the compact `Text` (pretty `Display` is computed on demand);
  raw bytes (`RawKey`/`RawValue`/`RawHeaders`) are kept only when `Text`/`Headers` aren't exactly the original; the grid's
  collection is replaced in one step, never row by row.
- Re-send sends whatever wasn't edited as the original bytes (`ResendTests` checks this for every payload shape).
- Filters are one JavaScript expression (checked with the parser before it is wrapped, so it can't run code while being
  validated), with per-message time and memory limits that stop the read with an error rather than silently not matching.
- Kafka offsets can have gaps: never rely on seeing offset `end-1` (see `MessageBrowser.ScanWindow`).
- Reset offsets keeps all its safeguards (preview, active-group block, type-to-confirm, stale-preview refusal, audit log, undo).
- Testability comes from the architecture, not from test hooks: time is `TimeProvider` from DI (never `DateTime.Now`
  or a bare `Task.Delay`), Kafka clients come from `IKafkaClientFactory` (tests use `FakeKafka.cs`) and Schema Registry
  clients from `ISchemaRegistryClients`, ViewModels use the `SynchronizationContext` (`await`, `Progress<T>`) instead of
  Avalonia's `Dispatcher`, dependencies are required constructor parameters, no optional or test-only members.
- "Load older" relies on the per-partition bound in `BrowseStats.Ranges`: every match at or above it was shown, none
  below. `BrowseTests` checks that pages never repeat or skip a message; keep it passing.
- The README is user-facing only: no build, test or release instructions there. Those go in `docs/`.
- License is GPL-3.0-or-later. New or upgraded packages must be GPL-3.0-compatible, and `THIRD-PARTY-NOTICES.txt`
  must be regenerated with `python3 scripts/third-party-notices.py` (see `docs/DEVELOPMENT.md`).

## How to verify changes

```bash
podman compose up -d            # Kafka :9092 + Schema Registry :8081 (needs a compose provider: podman-compose)
                                # if docker-compose is also installed: export PODMAN_COMPOSE_PROVIDER=podman-compose
dotnet build
dotnet test --project tests/Gregor.Core.Tests  # unit + property tests, no broker (about 10 s)
dotnet test --project tests/Gregor.Desktop.Tests  # ViewModel property tests, no broker (a few seconds)
dotnet test --project tests/Gregor.Api.Tests      # API in-process, no broker (a few seconds)
dotnet run --project tests/Gregor.E2E          # expect "N passed, 0 failed" (about 50)
dotnet run --project tests/Gregor.Screenshots  # then look at the PNGs for UI changes
```

- Payload bytes come from topics we don't control: decoding must never throw, recurse without a bound, or allocate
  from a length/count in the payload without checking it against the bytes left. `Gregor.Core.Tests` fuzzes this.
- Run Core tests and E2E after any Core change. For UI changes, regenerate screenshots and actually look at them: column clipping,
  fonts and overlays have all been caught that way.
- Large-topic behaviour was tested with 1M messages (6 partitions, ~600 B JSON). Re-check performance-sensitive changes
  the same way.
- Set `AVALONIA_TELEMETRY_OPTOUT=1`. `GREGOR_CONFIG_DIR` points the app at a throwaway config folder, so you never
  touch real saved connections.
- Network needs: `api.nuget.org` for packages; Docker Hub (`registry-1.docker.io`, `auth.docker.io`,
  `production.cloudflare.docker.com`) for the compose images (pulled by Podman). The project uses Podman, not Docker.

## Releases

The owner publishes releases by running the **Release** workflow (`.github/workflows/release.yml`) from the Actions
tab. The workflow uses `docs/release-notes/vX.Y.Z.md` from the commit it builds, and the packages take their version
from `<Version>` in `src/Gregor.Desktop/Gregor.Desktop.csproj`.

- Only prepare a release when the owner asks for one. Then bump `<Version>` and write `docs/release-notes/vX.Y.Z.md`
  covering everything user-visible since the last *published* release; the owner runs the workflow.
- Don't bump the version or write release notes as part of other changes: notes written early go stale as more lands.
- `<Version>` may be ahead of the last published release. Check what is actually published with
  `gh api repos/krowky/gregor/releases --jq '.[].tag_name'` rather than trusting the version number.

## Status and backlog

- Core and Desktop tests pass on Windows (Czech locale, checked 2026-12-12), and the owner has run the app on Windows;
  not yet run on macOS (built on Linux; the Linux build was run end to end). Mind the culture: format and parse with
  `CultureInfo.InvariantCulture`. Mind the timezone too: CI runs Core tests a second time in `America/New_York`.
- Web UI planned in **React** (Vite, TypeScript, TanStack Query/Virtual, Monaco) on top of `Gregor.Api`, but only
  after the owner has used the desktop app for a while. `Gregor.Api` needs auth and per-cluster permissions before it's
  exposed beyond localhost (until then it binds to loopback in code, accepts only localhost host names and refuses
  hub connections from other web pages: `LocalOnly.cs`), and a filter sandbox that one large built-in allocation can't get past (issue #17).
- Not yet built: editing Protobuf values, creating/deleting topics, ACLs, Kafka Connect.
