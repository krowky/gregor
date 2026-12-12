#!/usr/bin/env bash
# Builds ready-to-run Gregor packages into ./dist. Each is self-contained (no .NET install needed).
#   PLATFORMS="windows linux macos" (default: all) picks what to build, e.g. PLATFORMS=macos on a Mac.
# macOS bundles are ad-hoc signed with `codesign` on a Mac, or `rcodesign` elsewhere (cargo install apple-codesign).
set -euo pipefail
cd "$(dirname "$0")/.."

PLATFORMS=${PLATFORMS:-"windows linux macos"}
want() { [[ " $PLATFORMS " == *" $1 "* ]]; }
VERSION=$(sed -n 's:.*<Version>\(.*\)</Version>.*:\1:p' src/Gregor.Desktop/Gregor.Desktop.csproj)
OUT=dist
rm -rf "$OUT" && mkdir -p "$OUT"
export DOTNET_NOLOGO=1 AVALONIA_TELEMETRY_OPTOUT=1

publish() { dotnet publish src/Gregor.Desktop -c Release -r "$1" -o "$OUT/.build/$1" >/dev/null; rm -f "$OUT/.build/$1"/*.pdb; }

readme() { # $1 = platform-specific first steps
cat <<EOF
Gregor $VERSION: a personal Kafka browser
==========================================

$1

First run
---------
1. Click "+ Add connection".
2. Bootstrap servers, e.g. localhost:9092. Schema Registry URL is optional (e.g. http://localhost:8081).
3. "Test connection", then Save. Pick a topic on the left.

Press F1 for keyboard shortcuts. Browsing never commits offsets or joins your consumer groups.
Connections live in your user settings folder (passwords in your OS keychain where available).
Every offset reset is recorded in reset-audit.log next to connections.json.
EOF
}

# --- Windows ---
if want windows; then
publish win-x64
mkdir -p "$OUT/.pkg/win" && cp "$OUT/.build/win-x64/Gregor.exe" "$OUT/.pkg/win/"
readme "Start: double-click Gregor.exe. Windows SmartScreen may say \"Windows protected your PC\" because the
app isn't signed with a commercial certificate: click \"More info\" → \"Run anyway\"." > "$OUT/.pkg/win/Read me first.txt"
(cd "$OUT/.pkg/win" && zip -qr "../../Gregor-$VERSION-windows-x64.zip" .)
fi

# --- macOS (.app bundles) ---
want macos && for arch in arm64 x64; do
  publish "osx-$arch"
  app="$OUT/.pkg/mac-$arch/Gregor.app"
  mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
  cp "$OUT/.build/osx-$arch/Gregor" "$app/Contents/MacOS/Gregor"
  chmod +x "$app/Contents/MacOS/Gregor"
  cp assets/icon/gregor.icns "$app/Contents/Resources/gregor.icns"
  cat > "$app/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>CFBundleName</key><string>Gregor</string>
  <key>CFBundleDisplayName</key><string>Gregor</string>
  <key>CFBundleIdentifier</key><string>app.gregor.desktop</string>
  <key>CFBundleExecutable</key><string>Gregor</string>
  <key>CFBundleIconFile</key><string>gregor</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>$VERSION</string>
  <key>CFBundleVersion</key><string>$VERSION</string>
  <key>LSMinimumSystemVersion</key><string>12.0</string>
  <key>NSHighResolutionCapable</key><true/>
  <key>NSPrincipalClass</key><string>NSApplication</string>
</dict></plist>
EOF
  if command -v codesign >/dev/null; then codesign --force --deep -s - "$app" && echo "macOS $arch: ad-hoc signed (codesign)"
  elif command -v rcodesign >/dev/null; then rcodesign sign "$app" >/dev/null 2>&1 && echo "macOS $arch: ad-hoc signed (rcodesign)"
  else echo "macOS $arch: NOT signed (no codesign/rcodesign)"; fi
  label=$([ "$arch" = arm64 ] && echo "Apple Silicon (M1 and newer)" || echo "Intel Macs")
  readme "This build is for $label.
Start: unzip, drag Gregor.app to Applications, then right-click it → Open → Open (needed once, because the
app isn't notarized by Apple). If macOS says the app is damaged or can't be opened, run once in Terminal:
    xattr -dr com.apple.quarantine /Applications/Gregor.app
    codesign --force --deep -s - /Applications/Gregor.app" > "$OUT/.pkg/mac-$arch/Read me first.txt"
  (cd "$OUT/.pkg/mac-$arch" && zip -qry "../../Gregor-$VERSION-macos-$arch.zip" .)
done

# --- Linux ---
if want linux; then
publish linux-x64
mkdir -p "$OUT/.pkg/linux/gregor"
cp "$OUT/.build/linux-x64/Gregor" "$OUT/.pkg/linux/gregor/gregor" && chmod +x "$OUT/.pkg/linux/gregor/gregor"
cp assets/icon/gregor-256.png "$OUT/.pkg/linux/gregor/gregor.png"
cat > "$OUT/.pkg/linux/gregor/gregor.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=Gregor
Comment=Kafka browser
Exec=gregor
Icon=gregor
Terminal=false
Categories=Development;
EOF
readme "Start: ./gregor (x64, glibc-based distributions). To add it to your app launcher: copy gregor to ~/.local/bin,
gregor.desktop to ~/.local/share/applications and gregor.png to ~/.local/share/icons/hicolor/256x256/apps/. Passwords go to GNOME Keyring/KWallet when secret-tool (libsecret-tools) is installed." \
  > "$OUT/.pkg/linux/gregor/Read me first.txt"
tar -C "$OUT/.pkg/linux" -czf "$OUT/Gregor-$VERSION-linux-x64.tar.gz" gregor
fi

rm -rf "$OUT/.build" "$OUT/.pkg"
ls -lh "$OUT"
