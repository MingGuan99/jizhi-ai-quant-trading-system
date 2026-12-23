#!/usr/bin/env python3
"""从干净的公开源码提交构建 Windows 公开预览版 MSI 与引导 EXE。

脚本不生成任何安装包预设密码。运行时首次启动会自行生成每机随机凭据。
执行前必须保证 Git 工作树干净，并提供一个不含项目源码的 Python 3.13.16
嵌入式运行时目录（见 public_build/README.md）。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
MY_TRADER = REPO / "my_trader"
FRONTEND = MY_TRADER / "web_frontend"
TAURI = FRONTEND / "src-tauri"
RESOURCES = TAURI / "resources"
APP_STAGE = RESOURCES / "app"
EMBED_STAGE = RESOURCES / ".python-embedded"
BOOTSTRAP = REPO / "public_build" / "windows_setup_bootstrap"
RELEASES_URL = "https://github.com/MingGuan99/jizhi-ai-quant-trading-system/releases"
ISSUES_URL = "https://github.com/MingGuan99/jizhi-ai-quant-trading-system/issues"
BANNED_STAGE_NAMES = {
    "release_default_credentials.json",
    "登录凭证.txt",
    "credentials.env",
    "auth_state.json",
    ".env",
    ".ipc_secret",
    ".ipc_launch_token",
}


def run(cmd: list[str], cwd: Path = REPO) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=cwd, check=True)


def git(*args: str) -> str:
    return subprocess.check_output(
        ["git", *args], cwd=REPO, text=True, encoding="utf-8", errors="replace"
    ).strip()


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def fresh_dir(path: Path) -> None:
    expected = RESOURCES.resolve()
    target = path.resolve()
    if target.parent != expected and path.name != "output":
        raise RuntimeError(f"拒绝清理意外路径: {target}")
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def copy_public_sources(embedded_python: Path, commit: str, version: str) -> None:
    fresh_dir(APP_STAGE)
    fresh_dir(EMBED_STAGE)
    copy = lambda src, dst: shutil.copytree(  # noqa: E731
        src,
        dst,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        dirs_exist_ok=True,
    )
    copy(MY_TRADER / "my_trader_pkg", APP_STAGE / "my_trader_pkg")
    copy(MY_TRADER / "web_monitor", APP_STAGE / "web_monitor")
    copy(MY_TRADER / "strategies", APP_STAGE / "strategies")
    copy(MY_TRADER / "scripts", APP_STAGE / "scripts")
    copy(MY_TRADER / "configs" / "editions", APP_STAGE / "configs" / "editions")
    (APP_STAGE / "docs").mkdir(parents=True)
    shutil.copy2(
        MY_TRADER / "docs" / "customer" / "安装与使用指南.md",
        APP_STAGE / "docs" / "安装与使用指南.md",
    )
    for name in ("start_web.py", "pyproject.toml", "LICENSE"):
        shutil.copy2(MY_TRADER / name, APP_STAGE / name)
    for name in ("README.md", "COMMERCIAL.md", "SECURITY.md", "THIRD_PARTY_NOTICES.md", "NOTICE"):
        shutil.copy2(REPO / name, APP_STAGE / name)

    stamp = {
        "schema_version": 1,
        "commit": commit,
        "source_tree": git("rev-parse", "HEAD^{tree}"),
        "branch": git("branch", "--show-current") or "detached",
        "subject": git("show", "-s", "--format=%s", commit),
        "app_version": version,
        "version_source": "pyproject.toml",
        "source_kind": "public_git_commit",
        "built_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "license": "PolyForm-Noncommercial-1.0.0",
        "license_exceptions": ["my_trader/strategies/nt_examples: LGPL-3.0-only"],
    }
    (APP_STAGE / "my_trader_pkg" / "release_source_commit.json").write_text(
        json.dumps(stamp, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    (APP_STAGE / "my_trader_pkg" / "release_support_contact.json").write_text(
        json.dumps({"support_contact": ISSUES_URL}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )

    copy(embedded_python, EMBED_STAGE)
    if (EMBED_STAGE / "my_trader_pkg").exists() or (EMBED_STAGE / "web_monitor").exists():
        raise RuntimeError("嵌入式 Python 目录中意外含有项目源码")
    for p in (APP_STAGE, EMBED_STAGE):
        for child in p.rglob("*"):
            if child.is_file() and child.name.casefold() in BANNED_STAGE_NAMES:
                raise RuntimeError(f"暂存树包含禁止的凭据文件: {child}")
    if not (APP_STAGE / "web_monitor").is_dir() or not (APP_STAGE / "my_trader_pkg").is_dir():
        raise RuntimeError("暂存树缺少应用源码")

    env_path = FRONTEND / ".env.production"
    env_path.write_text(
        "\n".join(
            [
                "VITE_API_URL=http://127.0.0.1:8765",
                "VITE_WS_URL=ws://127.0.0.1:8765",
                f"VITE_APP_VERSION={version}",
            ]
        )
        + "\n",
        encoding="utf-8",
        newline="\n",
    )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--embedded-python", required=True, type=Path)
    ap.add_argument("--output", type=Path, default=REPO / "public_build" / "output")
    ap.add_argument("--source-commit", default="")
    args = ap.parse_args()

    status = git("status", "--porcelain", "--untracked-files=all")
    if status:
        raise SystemExit("工作树不干净，拒绝构建:\n" + status)
    commit = git("rev-parse", "HEAD")
    if args.source_commit and args.source_commit != commit:
        raise SystemExit(f"--source-commit={args.source_commit} 与 HEAD={commit} 不一致")
    tauri = json.loads((TAURI / "tauri.conf.json").read_text(encoding="utf-8"))
    pyproject = (MY_TRADER / "pyproject.toml").read_text(encoding="utf-8")
    version = tauri["version"]
    if f'version = "{version}"' not in pyproject:
        raise SystemExit("pyproject.toml 与 tauri.conf.json 版本不一致")

    embedded = args.embedded_python.resolve()
    if not (embedded / "python.exe").is_file():
        raise SystemExit(f"缺少嵌入式 Python: {embedded / 'python.exe'}")

    copy_public_sources(embedded, commit, version)
    if git("status", "--porcelain", "--untracked-files=all"):
        raise SystemExit("暂存后工作树出现意外未忽略文件，请先完善 .gitignore")

    pnpm = shutil.which("pnpm.cmd") or shutil.which("pnpm")
    node = shutil.which("node")
    cargo = shutil.which("cargo")
    if not pnpm or not node or not cargo:
        raise SystemExit("缺少 node / pnpm / cargo 构建工具")
    run([node, "--version"])
    run([pnpm, "--version"])
    run([cargo, "--version"])
    run([pnpm, "install", "--frozen-lockfile"], cwd=FRONTEND)
    build_started = time.time()
    result = subprocess.run(
        [pnpm, "run", "build:tauri"],
        cwd=FRONTEND,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    print(result.stdout, flush=True)
    known_light_wrapper_failure = (
        result.returncode != 0
        and "failed to run" in result.stdout
        and "light.exe" in result.stdout
    )
    controlled_light_collection = False
    target_name = ""
    msis = sorted((TAURI / "target" / "release" / "bundle" / "msi").glob("*.msi"))
    if result.returncode == 0:
        if len(msis) != 1:
            raise SystemExit(f"预期恰好一个 MSI，实际: {msis}")
        msi = msis[0]
        target_name = msi.name
    elif known_light_wrapper_failure:
        # Tauri 的 light 包装器在本机已写出有效 MSI 后仍可能返回非零。
        # 只接受同次构建的官方 light 产物，并保留这份非零包装退出码在清单中。
        msi = TAURI / "target" / "release" / "wix" / "x64" / "output.msi"
        wixpdb = msi.with_suffix(".wixpdb")
        if not msi.is_file() or not wixpdb.is_file():
            raise SystemExit("light 包装失败后没有发现 output.msi / output.wixpdb")
        if msi.stat().st_mtime < build_started - 2 or wixpdb.stat().st_mtime < build_started - 2:
            raise SystemExit("output.msi 或 output.wixpdb 不是本次构建新产物")
        matched = re.search(r"Running light to produce (.+?\.msi)", result.stdout)
        if matched:
            target_name = Path(matched.group(1).strip().strip('"')).name
        else:
            target_name = f"{tauri['productName']}_{version}_x64_zh-CN.msi"
        controlled_light_collection = True
    else:
        raise SystemExit(f"build:tauri 失败，退出码 {result.returncode}")

    if f"_{version}_" not in target_name:
        raise SystemExit(f"MSI 名称未体现版本 {version}: {target_name}")

    run([cargo, "build", "--release", "--locked", "--manifest-path", str(BOOTSTRAP / "Cargo.toml")])
    boot = BOOTSTRAP / "target" / "release" / "xtquant-setup-bootstrap.exe"
    if not boot.is_file():
        raise SystemExit(f"未找到引导 EXE: {boot}")

    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    out_msi = args.output / target_name
    shutil.copy2(msi, out_msi)
    setup_name = Path(target_name).stem.removesuffix("_zh-CN") + "-Setup.exe"
    out_setup = args.output / setup_name
    shutil.copy2(boot, out_setup)

    artifacts = [
        {"name": out_msi.name, "size_bytes": out_msi.stat().st_size, "sha256": sha256(out_msi)},
        {"name": out_setup.name, "size_bytes": out_setup.stat().st_size, "sha256": sha256(out_setup)},
    ]
    manifest = {
        "schema_version": "public-release-build/v1",
        "version": version,
        "source_commit": commit,
        "source_tree": git("rev-parse", "HEAD^{tree}"),
        "built_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source_repository": "https://github.com/MingGuan99/jizhi-ai-quant-trading-system",
        "release_url": RELEASES_URL,
        "build": {
            "python": "3.13.16 (embedded, preinstalled dependency cache)",
            "node": subprocess.check_output([node, "--version"], text=True).strip(),
            "pnpm": subprocess.check_output([pnpm, "--version"], text=True).strip(),
            "cargo": subprocess.check_output([cargo, "--version"], text=True).strip(),
        },
        "signature": "unsigned",
        "credentials": "first-run per-machine random admin password; no packaged default credential",
        "build_notes": {
            "tauri_wrapper_exit_code": result.returncode,
            "controlled_light_collection": controlled_light_collection,
        },
        "artifacts": artifacts,
    }
    (args.output / "public_release_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    (args.output / "SHA256SUMS.txt").write_text(
        "".join(f"{a['sha256']}  {a['name']}\n" for a in artifacts),
        encoding="utf-8",
        newline="\n",
    )
    print(json.dumps(artifacts, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
