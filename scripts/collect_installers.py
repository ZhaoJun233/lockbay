"""Flatten release bundles and write a GNU sha256sum manifest."""

import argparse
import glob
import hashlib
import os
from pathlib import Path
import re
import shutil


def collect(platform, patterns, output):
    manifest = f"{platform}-SHA256SUMS.txt"
    bundles = {}
    for pattern in patterns:
        matches = sorted(p for p in map(Path, glob.iglob(pattern, recursive=True)) if p.is_file())
        if not matches:
            raise ValueError(f"No installers matching {pattern}")
        for path in matches:
            if any(char in path.name for char in "\r\n\\"):
                raise ValueError(f"Unsupported installer name: {path.name!r}")
            dest = output / path.name
            if dest in bundles or dest == output / manifest:
                raise ValueError(f"Duplicate installer name: {path.name}")
            bundles[dest] = path

    output.mkdir(parents=True)
    lines = []
    for dest, source in bundles.items():
        shutil.copyfile(source, dest)
        with dest.open("rb") as bundle:
            digest = hashlib.file_digest(bundle, "sha256").hexdigest()
        lines.append(f"{digest}  {dest.name}\n")
    (output / manifest).write_text("".join(lines), encoding="utf-8", newline="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", default=os.getenv("PLATFORM"))
    parser.add_argument("--output", type=Path, default=Path("installers"))
    parser.add_argument("--bundle-paths", default=os.getenv("BUNDLE_PATHS", ""),
                        help="Newline-separated installer globs")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", args.platform or ""):
        parser.error("Provide a valid --platform or PLATFORM")
    patterns = [line.strip() for line in args.bundle_paths.splitlines() if line.strip()]
    if not patterns:
        parser.error("Provide installer patterns or BUNDLE_PATHS")
    try:
        collect(args.platform, patterns, args.output)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Installer collection failed: {exc}\n")


if __name__ == "__main__":
    main()
