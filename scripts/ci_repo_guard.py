"""Guard public repository paths, committed diffs, and release versions."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
FORBIDDEN = re.compile(
    rb"^(docs|models)/|HISTORY_BEHAVIOR\.md|(^|/)AGENTS\.md$|(^|/)CLAUDE\.md$|_(PLAN|DESIGN|AUDIT|REPORT)"
)
ROOT = Path(__file__).resolve().parent.parent


def git(*args: str, check: bool = True) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(["git", *args], cwd=ROOT, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, check=check)


def check_paths(head: str) -> None:
    paths = git("ls-tree", "-r", "--name-only", "-z", head).stdout.split(b"\0")
    matches = [path for path in paths if path and FORBIDDEN.search(path)]
    if matches:
        raise RuntimeError(f"Forbidden tracked paths: {matches!r}")


def commit_exists(sha: str) -> bool:
    return git("cat-file", "-e", f"{sha}^{{commit}}", check=False).returncode == 0


def diff_range(base: str | None, head: str) -> tuple[str, str]:
    if base == "0" * 40:
        return EMPTY_TREE, head
    if base:
        if not commit_exists(base):
            raise RuntimeError(f"Base commit is missing: {base}")
        return f"{base}..{head}", ""
    parent = git("rev-parse", "--verify", f"{head}^", check=False)
    if parent.returncode == 0:
        return f"{parent.stdout.decode().strip()}..{head}", ""
    return EMPTY_TREE, head


def check_diff(base: str | None, head: str) -> None:
    left, right = diff_range(base, head)
    args = ["diff", "--check", left] + ([right] if right else [])
    result = git(*args, check=False)
    if result.returncode:
        sys.stderr.buffer.write(result.stderr or result.stdout)
        raise RuntimeError(f"git diff --check failed for {left} {right}".strip())


def versions(tag: str | None) -> None:
    values = {
        "Cargo.toml": tomllib.loads((ROOT / "Cargo.toml").read_text("utf-8"))["workspace"]["package"]["version"],
        "src-tauri/tauri.conf.json": json.loads((ROOT / "src-tauri/tauri.conf.json").read_text("utf-8"))["version"],
        "src-tauri/Cargo.toml": tomllib.loads((ROOT / "src-tauri/Cargo.toml").read_text("utf-8"))["package"]["version"],
        "frontend/package.json": json.loads((ROOT / "frontend/package.json").read_text("utf-8"))["version"],
    }
    if len(set(values.values())) != 1:
        raise RuntimeError(f"Version manifests disagree: {values}")
    if tag:
        expected = tag.removeprefix("v")
        if not tag.startswith("v") or values["Cargo.toml"] != expected:
            raise RuntimeError(f"Release tag {tag!r} does not match manifest version {values['Cargo.toml']}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base")
    parser.add_argument("--head", default="HEAD")
    parser.add_argument("--tag")
    args = parser.parse_args()
    try:
        head = args.head if args.head != "HEAD" else (os.environ.get("PR_HEAD_SHA") or "HEAD")
        check_paths(head)
        base = args.base or os.environ.get("PR_BASE_SHA") or os.environ.get("PUSH_BEFORE_SHA")
        tag = args.tag or os.environ.get("RELEASE_TAG")
        check_diff(base, head)
        versions(tag)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError, RuntimeError) as exc:
        print(f"ci_repo_guard: {exc}", file=sys.stderr)
        return 1
    print("[PASS] Repository paths, committed diff, and versions are valid.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
