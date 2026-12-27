"""纯 Rust + Frontend 跨阶段一键质量门禁与源码物理体量静态扫描脚本（零第三方 Python 依赖）。"""

from __future__ import annotations

import ast
import asyncio
import os
import shutil
import sys
from collections.abc import Sequence
from pathlib import Path

from dev_probe import ensure_tauri_binary_placeholders

REPO_ROOT = Path(__file__).resolve().parent.parent
MAX_FILE_LINES = 250
MAX_PUBLIC_METHODS = 5
MAX_FUNC_ARGS = 5
IGNORED_PARTS = frozenset(
    {
        ".git",
        ".venv",
        "venv",
        "__pycache__",
        "node_modules",
        "dist",
        "build",
        "target",
        ".harness",
        ".lockbay",
    }
)
PROPERTY_NAMES = frozenset({"property", "cached_property"})


def _iter_files(base: Path, suffixes: tuple[str, ...]) -> list[Path]:
    if not base.is_dir():
        return []
    matched: list[Path] = []
    for path in base.rglob("*"):
        if path.is_file() and path.suffix in suffixes and not (set(path.parts) & IGNORED_PARTS):
            matched.append(path)
    return sorted(matched)


def _is_property(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    for dec in node.decorator_list:
        if isinstance(dec, ast.Name) and dec.id in PROPERTY_NAMES:
            return True
        if isinstance(dec, ast.Attribute) and dec.attr in PROPERTY_NAMES:
            return True
    return False


def _total_params(node: ast.FunctionDef | ast.AsyncFunctionDef) -> int:
    args = node.args
    variadic = int(args.vararg is not None) + int(args.kwarg is not None)
    return len(args.posonlyargs) + len(args.args) + len(args.kwonlyargs) + variadic


def _check_python_ast(rel: str, source: str) -> list[str]:
    errors: list[str] = []
    tree = ast.parse(source, filename=rel)
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            methods = [
                item.name
                for item in node.body
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef)
                and not item.name.startswith("_")
                and not _is_property(item)
            ]
            if len(methods) > MAX_PUBLIC_METHODS:
                errors.append(
                    f"{rel}:{node.lineno} class {node.name} has {len(methods)} public methods"
                )
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            param_count = _total_params(node)
            if param_count > MAX_FUNC_ARGS:
                errors.append(f"{rel}:{node.lineno} func {node.name} has {param_count} params (>5)")
    return errors


def _scan_budgets() -> tuple[int, list[str]]:
    py_files = _iter_files(REPO_ROOT / "scripts", (".py",))
    ts_files = [
        p
        for p in _iter_files(REPO_ROOT / "frontend" / "src", (".ts", ".tsx"))
        if not p.name.endswith(".d.ts")
    ]
    all_targets = [*py_files, *ts_files, *_iter_files(REPO_ROOT / "scripts", (".mjs",))]
    violations: list[str] = []
    for path in all_targets:
        rel = path.relative_to(REPO_ROOT).as_posix()
        source = path.read_text(encoding="utf-8")
        line_count = len(source.splitlines())
        if line_count > MAX_FILE_LINES:
            violations.append(f"{rel}: {line_count} lines exceeds {MAX_FILE_LINES}")
        if path.suffix == ".py":
            violations.extend(_check_python_ast(rel, source))
    return len(all_targets), violations


def _build_env() -> dict[str, str]:
    env = os.environ.copy()
    extra_bins = [
        str(Path(sys.executable).resolve().parent),
        str(Path.home() / ".cargo" / "bin"),
    ]
    env["PATH"] = os.pathsep.join([*extra_bins, env.get("PATH", "")])
    return env


def _resolve_cmd(binary: str, args: Sequence[str], env: dict[str, str]) -> list[str]:
    # Windows 下 pnpm 等工具为 .cmd 包装脚本，create_subprocess_exec 需传入解析后的完整路径。
    resolved = shutil.which(binary, path=env.get("PATH"))
    if resolved is None:
        raise RuntimeError(f"Required executable not found in PATH: {binary}")
    return [resolved, *args]


async def _exec_step(label: str, cmd: Sequence[str], cwd: Path, env: dict[str, str]) -> int:
    print(f"==> [{label}] {' '.join(cmd)}", flush=True)
    proc = await asyncio.create_subprocess_exec(*cmd, cwd=str(cwd), env=env)
    return await proc.wait()


def _collect_steps(env: dict[str, str]) -> list[tuple[str, list[str], Path]]:
    fe_dir = REPO_ROOT / "frontend"
    if not (fe_dir / "package.json").is_file() or not (fe_dir / "src").is_dir():
        raise RuntimeError("Required frontend/package.json or frontend/src is missing")
    tauri_dir = REPO_ROOT / "src-tauri"
    if not (tauri_dir / "Cargo.toml").is_file():
        raise RuntimeError("Required src-tauri/Cargo.toml is missing")
    tsc_args = (
        ["exec", "tsc", "-p", "tsconfig.app.json", "--noEmit"]
        if (fe_dir / "tsconfig.app.json").is_file()
        else ["exec", "tsc", "--noEmit"]
    )
    steps: list[tuple[str, list[str], Path]] = [
        ("lockbay-workspace", _resolve_cmd("cargo", ["xtask", "rust-checks"], env), REPO_ROOT),
        ("tsc", _resolve_cmd("pnpm", tsc_args, env), fe_dir),
    ]
    if (fe_dir / "tsconfig.test.json").is_file():
        steps.append(
            (
                "tsc-tests",
                _resolve_cmd("pnpm", ["exec", "tsc", "-p", "tsconfig.test.json", "--noEmit"], env),
                fe_dir,
            )
        )
    has_tests = (fe_dir / "tests").is_dir()
    biome_targets = ["src", "tests"] if has_tests else ["src"]
    steps.append(("biome", _resolve_cmd("pnpm", ["exec", "biome", "check", *biome_targets], env), fe_dir))
    if has_tests:
        # 限制多核 Windows 宿主上的并行转译争用，保持全部断言与超时不降级。
        steps.append(
            ("vitest", _resolve_cmd("pnpm", ["test", "--maxWorkers=2"], env), fe_dir)
        )
    steps.append(("ts-budgets", _resolve_cmd("node", ["scripts/check_ts_budgets.mjs"], env), REPO_ROOT))
    steps.append(("vite-build", _resolve_cmd("pnpm", ["exec", "vite", "build"], env), fe_dir))
    steps.append(("tauri-fmt", _resolve_cmd("cargo", ["fmt", "--check"], env), tauri_dir))
    steps.append(("tauri-check", _resolve_cmd("cargo", ["check", "--locked"], env), tauri_dir))
    steps.append(
        (
            "tauri-clippy",
            _resolve_cmd(
                "cargo", ["clippy", "--locked", "--all-targets", "--", "-D", "warnings"], env
            ),
            tauri_dir,
        )
    )
    return steps


async def _run_steps(steps: Sequence[tuple[str, list[str], Path]], env: dict[str, str]) -> int:
    stubs = await ensure_tauri_binary_placeholders(REPO_ROOT, env)
    try:
        first_failure = 0
        for label, cmd, cwd in steps:
            code = await _exec_step(label, cmd, cwd, env)
            if code != 0:
                print(
                    f"[FAIL] Step '{label}' failed with exit code {code}.",
                    file=sys.stderr,
                )
                first_failure = first_failure or code
        return first_failure
    finally:
        for stub in stubs:
            await asyncio.to_thread(stub.unlink, True)


def main() -> int:
    checked_count, violations = _scan_budgets()
    if violations:
        for item in violations:
            print(f"[BUDGET VIOLATION] {item}", file=sys.stderr)
        return 1
    print(f"[OK] Architecture scan passed ({checked_count} source files checked).")
    env = _build_env()
    steps = _collect_steps(env)
    exit_code = asyncio.run(_run_steps(steps, env))
    if exit_code == 0:
        print("[PASS] All active verification gates succeeded.")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
