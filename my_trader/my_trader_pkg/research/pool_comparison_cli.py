"""以当前 Web 会话调用历史池比较服务。"""

from __future__ import annotations

import argparse
import getpass
import http.client
import re
import sys
from contextlib import closing
from datetime import date
from io import TextIOWrapper
from pathlib import Path
from urllib.parse import urlencode

_RESOURCE = "/api/research/pool-comparisons"
_ID_PATTERN = re.compile(r"[0-9a-f]{32}\Z")
_KEY_PATTERN = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}\Z")
_READ_ACTIONS = {"options", "list", "detail", "days", "diff", "backtests"}


def _arguments(argv: list[str] | None) -> tuple[argparse.ArgumentParser, argparse.Namespace]:
    parser = argparse.ArgumentParser(description="从本机 Web 服务管理历史股票池比较")
    parser.add_argument(
        "action", choices=sorted(_READ_ACTIONS | {"preflight", "create", "cancel", "retry"})
    )
    parser.add_argument("--port", type=int, default=8765, help="本机 Web 服务端口")
    parser.add_argument("--json-file", type=Path, help="预检的输入文件，或创建任务的预检回执文件")
    parser.add_argument("--comparison-id")
    parser.add_argument("--attempt-id")
    parser.add_argument("--day", type=date.fromisoformat)
    parser.add_argument("--idempotency-key")
    parser.add_argument(
        "--token-stdin", action="store_true", help="从标准输入首行读取 Web 会话凭据"
    )
    opts = parser.parse_args(argv)
    if not 1 <= opts.port <= 65535:
        parser.error("端口须为 1–65535")
    for identity in (opts.comparison_id, opts.attempt_id):
        if identity is not None and not _ID_PATTERN.fullmatch(identity):
            parser.error("资源 ID 须是 32 位十六进制")
    if opts.action in {"preflight", "create"} and opts.json_file is None:
        parser.error("该操作需要 --json-file")
    if opts.action in {"create", "retry"} and not _KEY_PATTERN.fullmatch(
        opts.idempotency_key or ""
    ):
        parser.error("该操作需要有效的 --idempotency-key")
    if opts.action not in {"options", "list", "preflight", "create"} and opts.comparison_id is None:
        parser.error("该操作需要 --comparison-id")
    if opts.action == "retry" and opts.attempt_id is None:
        parser.error("重试需要 --attempt-id")
    if opts.action == "diff" and opts.day is None:
        parser.error("逐日差异需要 --day")
    return parser, opts


def _request(opts: argparse.Namespace) -> tuple[str, bytes | None]:
    from my_trader_pkg.research.platform_experiment import encoded, read_json

    if opts.action in {"preflight", "create"}:
        payload = read_json(opts.json_file)
        if opts.action == "preflight":
            return f"{_RESOURCE}/preflight", encoded(payload)
        if not payload["preflight_id"] or not payload["input_manifest_sha256"]:
            raise ValueError("预检未提供有效封存身份")
        return _RESOURCE, encoded(
            {
                **payload["request"],
                "preflight_id": payload["preflight_id"],
                "input_manifest_sha256": payload["input_manifest_sha256"],
            }
        )
    if opts.action == "list":
        return _RESOURCE, None
    if opts.action == "options":
        return f"{_RESOURCE}/options", None
    base = f"{_RESOURCE}/{opts.comparison_id}"
    if opts.action == "retry":
        return f"{base}/retry", encoded({"attempt_id": opts.attempt_id})
    if opts.action == "detail":
        return (f"{base}/attempts/{opts.attempt_id}" if opts.attempt_id else base), None
    suffix = f"days/{opts.day.isoformat()}/diff" if opts.action == "diff" else opts.action
    query = (
        f"?{urlencode({'attempt_id': opts.attempt_id})}"
        if opts.attempt_id and opts.action != "cancel"
        else ""
    )
    return f"{base}/{suffix}{query}", None


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if isinstance(stream, TextIOWrapper):
            stream.reconfigure(encoding="utf-8")
    parser, opts = _arguments(argv)
    try:
        resource, body = _request(opts)
    except (OSError, TypeError, ValueError, KeyError) as exc:
        parser.error(f"读取请求失败：{exc}")
    token = (
        sys.stdin.readline() if opts.token_stdin else getpass.getpass("Web 会话凭据：")
    ).strip()
    if not token:
        parser.error("需要有效 Web 会话凭据")
    headers = {"Authorization": f"Bearer {token}"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if opts.idempotency_key:
        headers["Idempotency-Key"] = opts.idempotency_key
    method = "GET" if opts.action in _READ_ACTIONS else "POST"
    try:
        with closing(http.client.HTTPConnection("127.0.0.1", opts.port, timeout=30)) as conn:
            conn.request(method, resource, body=body, headers=headers)
            response = conn.getresponse()
            sys.stdout.buffer.write(response.read() + b"\n")
            return 0 if 200 <= response.status < 300 else 1
    except (OSError, http.client.HTTPException):
        print("无法连接本机历史比较服务", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
