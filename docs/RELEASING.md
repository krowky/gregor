# Releasing

1. Bump `<Version>` in `src/Gregor.Desktop/Gregor.Desktop.csproj`.
2. Optionally add release notes as `docs/release-notes/vX.Y.Z.md`.
   If any package changed since the last release, run `python3 scripts/third-party-notices.py` and commit the result:
   every package ships `LICENSE.txt` and `THIRD-PARTY-NOTICES.txt`.
3. Actions tab → **Release** → Run workflow → enter `vX.Y.Z` (or push a `vX.Y.Z` tag).

The workflow builds Windows and Linux on Ubuntu and both macOS builds on a Mac runner (ad-hoc signed with `codesign`),
then creates the GitHub release with the four packages.

## Building packages locally

`./scripts/package.sh` builds the same self-contained packages (no .NET needed) into `dist/`.
`PLATFORMS="windows linux macos"` picks which. On Linux, macOS bundles are signed when `rcodesign` is installed
(`cargo install apple-codesign`).

Packages: Windows (`Gregor.exe`), macOS Apple Silicon and Intel (`Gregor.app`), Linux x64 (`gregor`), each with a
"Read me first.txt" covering the one-time OS security step for unsigned apps.

## Icon

Source: `assets/icon/gregor.svg`. The `.ico`, `.icns` and `.png` files next to it are rendered from it; the app copies
are in `src/Gregor.Desktop/Assets/`.
