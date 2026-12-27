"""Smoke-test a staged Lockbay daemon and CLI against an isolated workspace."""

import argparse
import json
import math
import os
from pathlib import Path
import queue
import re
import signal
import subprocess
import tempfile
import threading
import time
from urllib import error, parse, request

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

def binaries(args):
    pair = [args.daemon, args.cli]
    if not args.daemon:
        directory = args.bin_dir or Path("src-tauri/binaries")
        pair, triples = [], []
        for prefix in ("lockbayd-", "lockbay-"):
            matches = list(directory.glob(prefix + "*"))
            require(len(matches) == 1, f"Expected one {prefix}* in {directory}, found {len(matches)}")
            pair.append(matches[0])
            triples.append(matches[0].name.removesuffix(".exe").removeprefix(prefix))
        require(triples[0] and triples[0] == triples[1], "Missing or mismatched target triples")
    for path in pair:
        executable = path.suffix.lower() == ".exe" if os.name == "nt" else os.access(path, os.X_OK)
        require(path.is_file() and executable and path.stat().st_size, f"Invalid executable: {path}")
    return [path.absolute() for path in pair]

def redact(message):
    message = re.sub(r"(?im)^.*(?:authorization|daemon\.token).*$", "[redacted]", message)
    return re.sub(r"(?i)[0-9a-f]{64,}", "[redacted]", message)

class SmokeParser(argparse.ArgumentParser):
    def error(self, message):
        super().error(redact(message))

def read_listener(stream, ports):
    # Drain continuously, keeping only the listening port from untrusted stderr.
    with stream:
        for line in stream:
            match = re.fullmatch(rb"lockbayd listening on http://127\.0\.0\.1:([0-9]{1,5})", line.strip())
            if match:
                ports.put(int(match[1]))

def get_json(url, headers, timeout):
    req = request.Request(url)
    for name, value in headers.items():
        req.add_unredirected_header(name, value)
    opener = request.build_opener(request.ProxyHandler({}))
    with opener.open(req, timeout=timeout) as response:
        require(response.status == 200, f"Unexpected HTTP status {response.status}")
        value = json.load(response)
        require(isinstance(value, dict), "Expected JSON object")
        return value

def wait_ready(proc, ports, args):
    deadline = time.monotonic() + args.timeout
    base = None
    while (remaining := deadline - time.monotonic()) > 0:
        if proc.poll() is not None:
            raise RuntimeError(f"lockbayd exited with code {proc.returncode}")
        if not base:
            try:
                port = ports.get(timeout=min(remaining, 0.1))
            except queue.Empty:
                continue
            require(0 < port <= 65535 and args.port in (0, port), "Unexpected listening port")
            base = f"http://127.0.0.1:{port}"
            continue
        try:
            health = get_json(base + "/api/health", {}, min(remaining, 1))
        except error.HTTPError:
            raise
        except (ConnectionError, TimeoutError, error.URLError):
            time.sleep(0.1)
            continue
        require(health.get("app") == "lockbay", "Invalid daemon health")
        return base
    raise RuntimeError("Timed out waiting for lockbayd listening address or health")

def probe(base, data, cli):
    token = (data / "daemon.token").read_text(encoding="utf-8").strip()
    require(re.fullmatch(r"[0-9a-fA-F]{64}", token), "Invalid daemon credential")
    headers = {"Authorization": f"Bearer {token}", "X-Lockbay-Client": "desktop-ui"}
    url = base + "/api/workspaces"
    active = get_json(url, headers, 5).get("active_workspace_id")
    require(isinstance(active, str) and active.strip(), "Missing active workspace")
    url += "/" + parse.quote(active, safe="")
    cdp = get_json(url + "/preview/cdp-status", headers, 5)
    require(isinstance(cdp.get("available"), bool), "Invalid CDP availability")
    snapshot = get_json(url + "/agent-os/snapshot", headers, 5)
    mark = snapshot.get("watermark")
    require(isinstance(mark, str) and mark.isdecimal(), "Invalid snapshot watermark")
    require(isinstance(snapshot.get("goals"), list), "Invalid snapshot goals")
    command = [cli, "--api-url", base, "--data-dir", data, "health"]
    result = subprocess.run(command, capture_output=True, check=True, timeout=10)
    health = json.loads(result.stdout)
    require(isinstance(health, dict) and health.get("app") == "lockbay", "Invalid CLI health")

def stop(proc):
    if os.name == "nt":
        if proc.poll() is not None:
            return
        try:
            kill = ["taskkill", "/F", "/T", "/PID", str(proc.pid)]
            result = subprocess.run(kill, capture_output=True, timeout=10)
            # A concurrent exit can make taskkill report PID not found (128).
            if result.returncode not in (0, 128) and proc.poll() is None:
                result.check_returncode()
            proc.wait(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            proc.poll()
            os.killpg(proc.pid, 0)
            time.sleep(0.05)
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass  # The process group has exited.
    proc.wait(timeout=5)

def smoke(args):
    daemon, cli = binaries(args)
    temp = tempfile.TemporaryDirectory()
    try:
        ws, data = Path(temp.name) / "ws", Path(temp.name) / "data"
        ws.mkdir()
        command = [daemon, "--port", str(args.port), "--workspace", ws, "--data-dir", data,
                   "--ephemeral-parent-pid", str(os.getpid())]
        proc = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                start_new_session=os.name != "nt")
        try:
            ports = queue.Queue()
            threading.Thread(target=read_listener, args=(proc.stderr, ports), daemon=True).start()
            base = wait_ready(proc, ports, args)
            probe(base, data, cli)
        finally:
            stop(proc)
    finally:
        try:
            temp.cleanup()
        except PermissionError:  # Windows can briefly retain SQLite handles after termination.
            time.sleep(0.5)
            temp.cleanup()
    print(f"Lockbay native smoke passed at {base}")

def main():
    parser = SmokeParser(description=__doc__)
    parser.add_argument("--daemon", type=Path)
    parser.add_argument("--cli", type=Path)
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=15)
    args = parser.parse_args()
    if bool(args.daemon) != bool(args.cli) or (args.daemon and args.bin_dir):
        parser.error("Use --daemon and --cli together, or --bin-dir alone")
    if not 0 <= args.port <= 65535 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("Expected port 0..65535 and a finite positive timeout")
    try:
        smoke(args)
    except Exception as exc:  # Keep all failure diagnostics behind the redaction boundary.
        parser.exit(1, f"Native smoke failed: {type(exc).__name__}: {redact(str(exc))}\n")


if __name__ == "__main__":
    main()
