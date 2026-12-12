#!/usr/bin/env python3
"""Regenerates THIRD-PARTY-NOTICES.txt: the licenses of everything bundled into the release packages.

Each release package is one self-contained executable of Gregor.Desktop, so it contains every NuGet package the app
uses (directly or transitively, with their native libraries) plus the .NET runtime. This script restores the app for
all release platforms, reads which packages ship files, and writes their licenses and the notice files they carry.

Run it after adding, removing or upgrading a package:  python3 scripts/third-party-notices.py
"""
import glob
import hashlib
import json
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJECT = os.path.join(ROOT, "src", "Gregor.Desktop")
RIDS = ["win-x64", "osx-arm64", "osx-x64", "linux-x64"]  # keep in step with scripts/package.sh
OUTPUT = os.path.join(ROOT, "THIRD-PARTY-NOTICES.txt")
STANDARD_TEXTS = os.path.join(ROOT, "scripts", "licenses")  # SPDX texts for licenses given only as an expression
NOTICE_FILE = re.compile(r"(licen[cs]e|notice|third[-_ ]?party)", re.I)

# Packages that ship nothing into the app (build tooling, or assets for platforms we don't release).
NOT_SHIPPED = {"Avalonia.BuildServices"}

# Bundled inside a package but under its own license: the Inter fonts embedded in Avalonia.Fonts.Inter.
# (Version and copyright read from the fonts' name tables.)
EXTRA_COMPONENTS = [
    {"name": "Inter font", "version": "3.019", "license": "OFL-1.1",
     "copyright": "Copyright 2020 The Inter Project Authors (https://github.com/rsms/inter)",
     "url": "https://github.com/rsms/inter", "note": "embedded in Avalonia.Fonts.Inter"},
]


def nuget_root():
    out = subprocess.run(["dotnet", "nuget", "locals", "global-packages", "--list"],
                         capture_output=True, text=True, check=True).stdout
    return out.split("global-packages:", 1)[1].strip()


def restore():
    rids = ";".join(RIDS)
    subprocess.run(["dotnet", "restore", PROJECT, f"-p:RuntimeIdentifiers=\"{rids}\"", "-p:SelfContained=true"],
                   check=True, stdout=subprocess.DEVNULL)


def tag(nuspec, name):
    m = re.search(rf"<{name}(?:\s[^>]*)?>([^<]*)</{name}>", nuspec)
    return m.group(1).strip() if m else ""


def read_text(path):
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        return f.read().replace("\r\n", "\n").strip("\n")


def package_info(packages, name, version):
    folder = os.path.join(packages, name.lower(), version)
    nuspec = read_text(glob.glob(os.path.join(folder, "*.nuspec"))[0])
    license_expr = re.search(r'<license type="expression">([^<]*)</license>', nuspec)
    files = sorted(f for f in glob.glob(os.path.join(folder, "**", "*"), recursive=True)
                   if os.path.isfile(f) and NOTICE_FILE.search(os.path.basename(f))
                   and not f.endswith((".nupkg", ".sha512", ".nuspec", ".dll", ".so", ".dylib", ".xml")))
    return {
        "name": name, "version": version,
        "license": license_expr.group(1) if license_expr else "see notice below",
        "copyright": tag(nuspec, "copyright"),
        "url": tag(nuspec, "projectUrl") or tag(nuspec, "repository"),
        "files": files, "folder": folder,
    }


def main():
    restore()
    packages = nuget_root()
    with open(os.path.join(PROJECT, "obj", "project.assets.json"), encoding="utf-8") as f:
        assets = json.load(f)

    shipped = set()
    for libs in assets["targets"].values():
        for key, lib in libs.items():
            if lib.get("type") != "package":
                continue
            shipped_files = [p for kind in ("runtime", "native", "runtimeTargets", "resource")
                             for p in lib.get(kind, {}) if not p.endswith("_._")]
            if shipped_files and key.split("/")[0] not in NOT_SHIPPED:
                shipped.add(key)
    components = [package_info(packages, *key.split("/")) for key in sorted(shipped, key=str.lower)]

    # The .NET runtime is bundled too (self-contained). Its packs carry the license and notices.
    runtime_packs = [d for d in assets["project"]["frameworks"]["net10.0"].get("downloadDependencies", [])
                     if d["name"].startswith("Microsoft.NETCore.App.Runtime.")]
    runtime = None
    for pack in runtime_packs:
        version = pack["version"].strip("[]").split(",")[0].strip()
        folder = os.path.join(packages, pack["name"].lower(), version)
        if os.path.isdir(folder):
            runtime = {"name": ".NET runtime (Microsoft.NETCore.App)", "version": ".".join(version.split(".")[:2]),
                       "license": "MIT", "copyright": "Copyright (c) .NET Foundation and Contributors",
                       "url": "https://github.com/dotnet/dotnet", "folder": folder,
                       "files": [os.path.join(folder, n) for n in ("LICENSE.TXT", "THIRD-PARTY-NOTICES.TXT")
                                 if os.path.isfile(os.path.join(folder, n))]}
            break
    if runtime is None:
        sys.exit("No .NET runtime pack found in the NuGet cache; restore failed?")

    everything = components + [runtime] + EXTRA_COMPONENTS
    out = []
    out.append("Gregor: third-party notices")
    out.append("=" * 27)
    out.append("")
    out.append("Gregor is free software, licensed under the GNU General Public License v3.0 or later (see LICENSE).")
    out.append("The release packages also contain the third-party software listed below, each under its own license.")
    out.append("This file is generated by scripts/third-party-notices.py.")
    out.append("")
    out.append("Components")
    out.append("----------")
    for c in everything:
        out.append("")
        out.append(f"{c['name']} {c['version']}" + (f" ({c['note']})" if c.get("note") else ""))
        out.append(f"  License:   {c['license']}")
        if c["copyright"]:
            out.append(f"  Copyright: {c['copyright']}")
        if c["url"]:
            out.append(f"  Source:    {c['url']}")

    # Standard texts for every license named by expression, listing who it applies to.
    by_license = {}
    for c in everything:
        for lic in re.findall(r"[A-Za-z0-9.\-]+", c["license"]):
            if lic not in ("AND", "OR", "WITH", "see", "notice", "below"):
                by_license.setdefault(lic, []).append(c)
    out.append("")
    out.append("")
    out.append("License texts")
    out.append("=============")
    for lic in sorted(by_license):
        path = os.path.join(STANDARD_TEXTS, f"{lic}.txt")
        if not os.path.isfile(path):
            sys.exit(f"Missing standard text for {lic}: add scripts/licenses/{lic}.txt (from SPDX license-list-data)")
        out.append("")
        out.append("-" * 100)
        out.append(f"{lic}, as used by: " + ", ".join(f"{c['name']} {c['version']}" for c in by_license[lic]))
        out.append("(copyright holders as listed under Components above)")
        out.append("-" * 100)
        out.append("")
        # Drop SPDX's placeholder copyright line: the real holders are listed per component.
        text = "\n".join(line for line in read_text(path).split("\n") if not re.match(r"\s*Copyright \(c\) <", line))
        out.append(text.strip("\n"))

    # Notice files the components ship themselves, verbatim (identical files only once).
    out.append("")
    out.append("")
    out.append("Notices included with the components")
    out.append("====================================")
    seen = {}  # digest -> (file name, text, components shipping that exact file)
    for c in components + [runtime]:
        for path in c["files"]:
            text = read_text(path)
            digest = hashlib.sha256(text.encode()).hexdigest()
            entry = seen.setdefault(digest, (os.path.basename(path), text, []))
            entry[2].append(f"{c['name']} {c['version']}")
    for name, text, owners in seen.values():
        out.append("")
        out.append("-" * 100)
        out.append(f"{name}, included with: " + ", ".join(owners))
        out.append("-" * 100)
        out.append("")
        out.append(text)

    with open(OUTPUT, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(out).rstrip("\n") + "\n")
    print(f"Wrote {os.path.relpath(OUTPUT, ROOT)}: {len(everything)} components, "
          f"{len(by_license)} license texts, {len(seen)} notice files")


if __name__ == "__main__":
    main()
