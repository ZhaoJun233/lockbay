"""Write a standalone report or append to the GitHub job summary."""

import argparse
import os
import re
import subprocess
from pathlib import Path

STEPS = {"guard", "schema", "verify", "stage", "tauri", "smoke", "package", "collect", "upload"}
STATUSES = {"success", "failure", "skipped", "cancelled"}


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally echoes untrusted input, including paths and credentials.
        super().error("invalid summary arguments (see --help)")


def rust_version():
    try:
        result = subprocess.run(["rustc", "--version"], capture_output=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"unavailable ({type(exc).__name__})"
    if result.returncode:
        return f"unavailable (exit {result.returncode})"
    version = re.match(rb"rustc (\d{1,3}\.\d{1,3}\.\d{1,3})\b", result.stdout)
    return version[0].decode() if version else "unavailable (invalid version)"


def main():
    parser = Parser(allow_abbrev=False)
    parser.add_argument("--output")
    parser.add_argument("--step", action="append", required=True, metavar="ID=STATUS")
    args = parser.parse_args()
    output = args.output if args.output is not None else os.getenv("GITHUB_STEP_SUMMARY")
    if not output:
        raise SystemExit("missing GITHUB_STEP_SUMMARY or --output")
    runner = os.getenv("RUNNER_OS", "")
    if runner not in {"Linux", "Windows", "macOS"}:
        runner = "unknown"
    job = os.getenv("JOB_STATUS")
    if job is not None and job not in STATUSES:
        raise SystemExit("invalid JOB_STATUS")
    rows = ["## Job summary", ""]
    if job:
        rows.append(f"- Job: {job}")
    rows.extend([
        f"- OS: {runner}", f"- Toolchain: {rust_version()}", "",
        "| Step | Status |", "| --- | --- |",
    ])
    failed = []
    for step in args.step:
        name, _, status = step.partition("=")
        if status not in STATUSES:
            raise SystemExit("invalid step status")
        if name not in STEPS:
            name = "[redacted]"
        rows.append(f"| {name} | {status} |")
        if status == "failure":
            failed.append(name)
    if job == "failure" or (job is None and failed):
        details = ", ".join(failed) or "outside listed steps"
        rows.extend(["", "### Failure diagnostics", "", f"Failed steps: {details}"])
    try:
        mode = "w" if args.output is not None else "a"
        with Path(output).open(mode, encoding="utf-8", newline="\n") as summary:
            summary.write("\n".join(rows) + "\n\n")
    except (OSError, ValueError) as exc:
        raise SystemExit(f"cannot write job summary ({type(exc).__name__})") from None


if __name__ == "__main__":
    main()
