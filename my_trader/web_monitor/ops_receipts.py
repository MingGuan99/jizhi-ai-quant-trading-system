"""运行期验收收据生成器：只读核对显式验收收据，原子写两份运行期收据。

## 为什么需要本模块

``/api/intel/ops/status``（``routers/intel_themes.py``）只消费状态根下的
``platform_readiness.json`` 与 ``deferred_domains.json``。仓库此前**只有读取方**，
注释里承诺的「运行期收据生成器」从未落地，故运维页永远显示 ``state_missing`` /
``core_receipts_missing``。本模块补上写入方，但不改变读取侧语义。

## 诚实边界（不得放宽）

- **不把通用 PASS 推断成安装验收**：``core_delivery``/聚合器/组件测试的 PASS 不是
  安装候选验收；``passed`` 只能来自 ``<state>/acceptance/`` 下带身份、证据摘要的
  显式收据。缺收据一律 ``deferred``（待验收），不是失败，也不是 READY。
- **身份绑定核心账本**：``candidate_id``/``source_revision`` 取自只读核心账本
  ``core_schema_meta``；收据自带身份与账本不一致时判 ``blocked``，防止旧候选收据
  点亮新安装。
- **证据必须可核**：``passed`` 要求 ``evidence_ref`` + 完整 ``evidence_sha256``，
  证据文件须落在状态根内且摘要相符，否则 ``blocked``。
- 本模块不执行收据中的命令、不连接引擎、不改核心账本、不写状态根之外的文件。

## 收据格式 ``platform-acceptance-receipt.v1``

``<state>/acceptance/core.json`` 与 ``<state>/acceptance/<domain>.json``::

    {
      "schema_version": "platform-acceptance-receipt.v1",
      "domain": "core" | "nt_replay" | "rag" | "embedding" | "pit" | "theme",  # 必填且须与文件名一致
      "status": "passed" | "deferred" | "blocked",
      "generated_at": "2026-12-14T03:00:00+00:00",
      "candidate_id": "…",            # passed 必填；须与核心账本一致
      "source_revision": "…",          # passed 必填；须与核心账本一致
      "evidence_ref": "acceptance/evidence/theme-20d.json",  # passed 必填
      "evidence_sha256": "<64 位 hex>",  # passed 必填，须与证据文件摘要一致
      "reason_code": "…"               # deferred/blocked 的原因（可选，只接受本模块登记的原因码）
    }

``status`` 兼容 ``PASS``/``PASSED``、``WAITING``、``FAILED`` 等等价写法。域集合与
责任方/解除条件沿用 ``ops_evidence.OPS_DOMAIN_DEFAULTS``（UI 与后端唯一常量）。
收据文件本身也必须位于状态根内（符号链接按解析后路径判定），跨域误放的收据判
``receipt_domain_mismatch``，不会被当作本域通过证据。

## 运行方式

- 常驻进程启动时由 ``start_background_projection()`` 立即投影一次，其后按
  ``MT_OPS_RECEIPT_INTERVAL_S``（默认 6 小时）刷新；``MT_OPS_RECEIPT_PROJECTION=0``
  可关闭。pytest 进程（``PYTEST_CURRENT_TEST`` 存在）只允许显式传入状态根，避免
  入口脚本被测试执行时把真实状态根写脏。
- 人工/验收后：``python -m web_monitor.ops_receipts --state-root <STATE>``；
  ``--dry-run`` 只打印不落盘。
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import logging
import os
import re
import threading
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import assert_writable_runtime_path, terminal_state_root
from my_trader_pkg.env_utils import env_bool, env_int, env_str_raw
from my_trader_pkg.intel.platform_service import CorePlatformService

from .ops_evidence import OPS_DOMAIN_DEFAULTS

logger = logging.getLogger(__name__)

READINESS_FILENAME = "platform_readiness.json"
DOMAINS_FILENAME = "deferred_domains.json"
ACCEPTANCE_DIRNAME = "acceptance"
CORE_RECEIPT_FILENAME = "core.json"
RECEIPT_SCHEMA = "platform-acceptance-receipt.v1"
PROJECTION_SCHEMA_VERSION = 1
MAX_RECEIPT_BYTES = 256 * 1024
MAX_EVIDENCE_BYTES = 16 * 1024 * 1024

PROJECTION_ENV = "MT_OPS_RECEIPT_PROJECTION"
INTERVAL_ENV = "MT_OPS_RECEIPT_INTERVAL_S"
TEST_MARKER_ENV = "PYTEST_CURRENT_TEST"
DEFAULT_INTERVAL_S = 6 * 3600
MIN_INTERVAL_S = 300

CORE_OWNER = "core-platform"
CORE_ACTIVATION_PREDICATE = "核心候选收据闭合后生成 platform_readiness.json"

# 原因码是页面「原因」列的稳定枚举；新增码须同步本模块测试。
REASON_RECEIPT_MISSING = "receipt_missing"
REASON_RECEIPT_INVALID = "receipt_invalid"
REASON_EVIDENCE_MISSING = "evidence_missing"
REASON_EVIDENCE_UNVERIFIED = "evidence_unverified"
REASON_EVIDENCE_OUTSIDE_ROOT = "evidence_outside_state_root"
REASON_RECEIPT_DOMAIN_MISMATCH = "receipt_domain_mismatch"
REASON_CANDIDATE_MISMATCH = "candidate_mismatch"
REASON_SOURCE_REVISION_MISMATCH = "source_revision_mismatch"
REASON_CANDIDATE_UNVERIFIED = "candidate_unverified"
REASON_ACCEPTANCE_WAITING = "acceptance_waiting"
REASON_ACCEPTANCE_BLOCKED = "acceptance_blocked"
REASON_CORE_RECEIPT_MISSING = "core_receipt_missing"
REASON_CORE_LEDGER_UNAVAILABLE = "core_ledger_unavailable"

_STATUS_ALIASES = {
    "PASS": "passed",  # nosec B105 - 状态枚举别名，非凭据/口令
    "PASSED": "passed",
    "OK": "passed",
    "READY": "passed",
    "DEFERRED": "deferred",
    "WAITING": "deferred",
    "PENDING": "deferred",
    "BLOCKED": "blocked",
    "FAILED": "blocked",
    "FAIL": "blocked",
    "ERROR": "blocked",
}
_HEX64 = re.compile(r"[0-9a-f]{64}")
_KNOWN_REASONS = frozenset(
    {
        REASON_RECEIPT_MISSING,
        REASON_RECEIPT_INVALID,
        REASON_RECEIPT_DOMAIN_MISMATCH,
        REASON_EVIDENCE_MISSING,
        REASON_EVIDENCE_UNVERIFIED,
        REASON_EVIDENCE_OUTSIDE_ROOT,
        REASON_CANDIDATE_MISMATCH,
        REASON_SOURCE_REVISION_MISMATCH,
        REASON_CANDIDATE_UNVERIFIED,
        REASON_ACCEPTANCE_WAITING,
        REASON_ACCEPTANCE_BLOCKED,
        REASON_CORE_RECEIPT_MISSING,
        REASON_CORE_LEDGER_UNAVAILABLE,
    }
)


def _iso_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _normalize_status(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if raw.lower() in {"passed", "deferred", "blocked"}:
        return raw.lower()
    return _STATUS_ALIASES.get(raw.upper())


def _reason(value: object, fallback: str) -> str:
    """只接受登记过的原因码，避免把自由文本或未登记 token 灌进页面枚举列。"""
    if isinstance(value, str):
        token = value.strip()
        if token in _KNOWN_REASONS:
            return token
    return fallback


def _read_receipt(
    state_root: Path, filename: str, expected_domain: str
) -> tuple[dict[str, Any] | None, str | None]:
    """读取并校验单份验收收据；收据必须位于状态根内且声明本域。"""
    path = _resolve_within_root(state_root, f"{ACCEPTANCE_DIRNAME}/{filename}")
    if path is None:
        return None, REASON_RECEIPT_INVALID
    try:
        if not path.is_file():
            return None, REASON_RECEIPT_MISSING
        if path.stat().st_size > MAX_RECEIPT_BYTES:
            return None, REASON_RECEIPT_INVALID
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, RecursionError, json.JSONDecodeError):
        return None, REASON_RECEIPT_INVALID
    if not isinstance(payload, dict) or payload.get("schema_version") != RECEIPT_SCHEMA:
        return None, REASON_RECEIPT_INVALID
    if _normalize_status(payload.get("status")) is None:
        return None, REASON_RECEIPT_INVALID
    if payload.get("domain") != expected_domain:
        # 收据只能证明自己声明的域；把 theme 收据放进 pit.json 不得点亮 pit。
        return None, REASON_RECEIPT_DOMAIN_MISMATCH
    return payload, None


def _resolve_within_root(state_root: Path, ref: object) -> Path | None:
    """证据与收据只允许落在状态根内：绝对路径、符号链接同样受此约束。"""
    if not _text(ref):
        return None
    root: Path | None = None
    candidate: Path | None = None
    try:
        root = state_root.resolve()
        path = Path(str(ref))
        candidate = path.resolve() if path.is_absolute() else (root / path).resolve()
    except (OSError, ValueError, RuntimeError):
        candidate = None
    if root is None or candidate is None:
        return None
    if candidate == root or root not in candidate.parents:
        return None
    return candidate


def _verify_evidence(state_root: Path, receipt: dict[str, Any]) -> tuple[str | None, str | None]:
    """核验 passed 收据的证据引用与摘要；返回 (可展示的 evidence_ref, 阻断原因)。"""
    ref = receipt.get("evidence_ref")
    digest = receipt.get("evidence_sha256")
    if not _text(ref):
        return None, REASON_EVIDENCE_MISSING
    if not isinstance(digest, str) or _HEX64.fullmatch(digest) is None:
        return None, REASON_EVIDENCE_UNVERIFIED
    path = _resolve_within_root(state_root, ref)
    if path is None:
        return None, REASON_EVIDENCE_OUTSIDE_ROOT
    try:
        if path.stat().st_size > MAX_EVIDENCE_BYTES:
            return None, REASON_EVIDENCE_UNVERIFIED
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None, REASON_EVIDENCE_UNVERIFIED
    if actual != digest:
        return None, REASON_EVIDENCE_UNVERIFIED
    return str(ref), None


def _ledger_identity(
    summary: dict[str, Any] | None,
) -> tuple[str | None, str | None, str | None]:
    """从核心账本摘要取 (candidate_id, source_revision, 不可用原因)。"""
    if not isinstance(summary, dict) or summary.get("state") == "blocked":
        return None, None, REASON_CORE_LEDGER_UNAVAILABLE
    data = summary.get("data")
    if not isinstance(data, dict):
        return None, None, REASON_CORE_LEDGER_UNAVAILABLE
    candidate = data.get("candidate_id")
    revision = data.get("source_revision")
    if not _text(candidate) or not _text(revision):
        # 账本可读但身份不完整时同样不能绑定收据：fail-closed，不依赖 summary 细节。
        return None, None, REASON_CORE_LEDGER_UNAVAILABLE
    return str(candidate), str(revision), None


def _identity_conflict(
    receipt: dict[str, Any],
    candidate_id: str | None,
    source_revision: str | None,
    ledger_error: str | None,
) -> str | None:
    """收据身份必须与当前核心账本一致，否则返回阻断原因。"""
    declared_candidate = receipt.get("candidate_id")
    declared_revision = receipt.get("source_revision")
    if ledger_error is not None:
        # 账本不可读时无法把收据绑定到当前安装；有身份声明也无从核对。
        return REASON_CANDIDATE_UNVERIFIED
    if (
        _text(declared_candidate)
        and candidate_id is not None
        and str(declared_candidate) != candidate_id
    ):
        return REASON_CANDIDATE_MISMATCH
    if (
        _text(declared_revision)
        and source_revision is not None
        and str(declared_revision) != source_revision
    ):
        return REASON_SOURCE_REVISION_MISMATCH
    return None


def _evaluate(
    root: Path,
    receipt: dict[str, Any] | None,
    read_error: str | None,
    candidate_id: str | None,
    source_revision: str | None,
    ledger_error: str | None,
    *,
    missing_reason: str,
    deferred_reason: str,
    blocked_reason: str,
) -> tuple[str, str | None, str | None]:
    """把一份收据映射为 (status, reason_code, evidence_ref)。"""
    if receipt is None:
        if read_error == REASON_RECEIPT_MISSING:
            return "deferred", ledger_error or missing_reason, None
        # 文件存在但不可解析/超限/不合 schema：这是损坏，不是「还没生成」。
        return "blocked", read_error or blocked_reason, None
    status = _normalize_status(receipt.get("status"))
    if status is None:
        return "blocked", read_error or blocked_reason, None
    if status == "blocked":
        return "blocked", _reason(receipt.get("reason_code"), blocked_reason), None
    if status == "deferred":
        return "deferred", _reason(receipt.get("reason_code"), deferred_reason), None
    # passed 必须声明与账本一致的安装身份；只有证据摘要不足以绑定当前安装。
    if not _text(receipt.get("candidate_id")) or not _text(receipt.get("source_revision")):
        return "blocked", REASON_CANDIDATE_UNVERIFIED, None
    conflict = _identity_conflict(receipt, candidate_id, source_revision, ledger_error)
    if conflict is not None:
        return "blocked", conflict, None
    evidence_ref, evidence_error = _verify_evidence(root, receipt)
    if evidence_error is not None:
        return "blocked", evidence_error, None
    return "passed", None, evidence_ref


def _domain_row(
    root: Path,
    domain: str,
    blocker_id: str,
    owner: str,
    predicate: str,
    candidate_id: str | None,
    source_revision: str | None,
    ledger_error: str | None,
) -> dict[str, Any]:
    receipt, read_error = _read_receipt(root, f"{domain}.json", domain)
    status, reason, evidence_ref = _evaluate(
        root,
        receipt,
        read_error,
        candidate_id,
        source_revision,
        ledger_error,
        missing_reason=REASON_RECEIPT_MISSING,
        deferred_reason=REASON_ACCEPTANCE_WAITING,
        blocked_reason=REASON_ACCEPTANCE_BLOCKED,
    )
    return {
        "domain": domain,
        "blocker_id": blocker_id,
        "status": status,
        "enabled_by_default": False,
        "consumer_policy": "no_production_reader_or_writer",
        "output_policy": "no_research_or_backtest_input",
        "owner": owner,
        "activation_predicate": predicate,
        "evidence_ref": evidence_ref,
        "reason_code": reason,
    }


def project(
    state_root: Path,
    *,
    generated_at: str | None = None,
    ledger_summary: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """只读计算两份收据载荷；不写文件。

    ``ledger_summary`` 仅用于测试注入；缺省走只读核心账本服务。
    """
    root = Path(state_root)
    summary = (
        ledger_summary
        if ledger_summary is not None
        else CorePlatformService.from_state_root(root).summary()
    )
    candidate_id, source_revision, ledger_error = _ledger_identity(summary)
    timestamp = generated_at or _iso_now()

    receipt, read_error = _read_receipt(root, CORE_RECEIPT_FILENAME, "core")
    core_status, core_reason, core_evidence = _evaluate(
        root,
        receipt,
        read_error,
        candidate_id,
        source_revision,
        ledger_error,
        missing_reason=REASON_CORE_RECEIPT_MISSING,
        deferred_reason=REASON_ACCEPTANCE_WAITING,
        blocked_reason=REASON_ACCEPTANCE_BLOCKED,
    )
    core = {
        "status": core_status,
        "reason_code": core_reason,
        "owner": CORE_OWNER,
        "activation_predicate": CORE_ACTIVATION_PREDICATE,
        "evidence_ref": core_evidence,
    }
    domains = [
        _domain_row(
            root,
            domain,
            blocker,
            owner,
            predicate,
            candidate_id,
            source_revision,
            ledger_error,
        )
        for domain, blocker, owner, predicate in OPS_DOMAIN_DEFAULTS
    ]
    core_ready = core["status"] == "passed"
    full_ready = core_ready and all(item["status"] == "passed" for item in domains)
    readiness = {
        "schema_version": PROJECTION_SCHEMA_VERSION,
        "generated_at": timestamp,
        "source_revision": source_revision,
        "candidate_id": candidate_id,
        "platform_scope": "core",
        "core_ready": core_ready,
        "full_ready": full_ready,
        "core": core,
    }
    domains_payload = {
        "generated_at": timestamp,
        "source_revision": source_revision,
        "candidate_id": candidate_id,
        "domains": domains,
    }
    return readiness, domains_payload


def _atomic_write(path: Path, payload: dict[str, Any], *, state_root: Path) -> None:
    """先落同目录临时文件再 replace；只允许写状态根内。"""
    assert_writable_runtime_path(path, roots=(state_root,), context="ops_receipts")
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False, indent=2) + "\n"
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
    try:
        tmp.write_text(text, encoding="utf-8", newline="\n")
        os.replace(tmp, path)
    finally:
        with contextlib.suppress(OSError):
            tmp.unlink()


def write(
    state_root: Path, readiness: dict[str, Any], domains: dict[str, Any]
) -> tuple[Path, Path]:
    """原子写入两份收据，返回落点。"""
    root = Path(state_root)
    readiness_path = root / READINESS_FILENAME
    domains_path = root / DOMAINS_FILENAME
    _atomic_write(readiness_path, readiness, state_root=root)
    _atomic_write(domains_path, domains, state_root=root)
    return readiness_path, domains_path


def project_and_write(
    state_root: Path | None = None, *, generated_at: str | None = None
) -> tuple[Path, Path]:
    """投影并落盘；供常驻进程与运维命令共用。"""
    root = Path(state_root) if state_root is not None else terminal_state_root()
    readiness, domains = project(root, generated_at=generated_at)
    return write(root, readiness, domains)


# ── 常驻进程后台刷新 ─────────────────────────────────────────────────────


_start_lock = threading.Lock()
_background_thread: threading.Thread | None = None


def _projection_loop(state_root: Path, stop: threading.Event, interval_s: int) -> None:
    while not stop.is_set():
        try:
            readiness_path, _ = project_and_write(state_root)
            readiness = json.loads(readiness_path.read_text(encoding="utf-8"))
            core = readiness.get("core")
            status = core.get("status") if isinstance(core, dict) else None
            logger.info("运维验收收据已刷新: core=%s", status)
        except (OSError, ValueError, TypeError, RuntimeError):
            # 观测设施不得拖垮宿主进程；盲捕 Exception 会顶破 python_noqa 棘轮。
            logger.exception("运维验收收据投影失败（不影响宿主服务）")
        if stop.wait(interval_s):
            return


def start_background_projection(
    state_root: Path | None = None,
    *,
    interval_s: int | None = None,
    stop: threading.Event | None = None,
) -> threading.Thread | None:
    """启动后台收据投影线程；禁用、重复启动或状态根不可用时返回现有/None。

    只读证据 + 原子写状态根，失败只记日志：验收观测设施不得阻断 Web 启动。
    未显式给 ``state_root`` 且当前在 pytest 进程内（入口脚本被测试 exec 执行）时
    一律不启动：这些进程没有隔离状态根，写 ``hx-terminal`` 会把真实运行状态写脏。
    """
    global _background_thread
    if not env_bool(PROJECTION_ENV, True):
        logger.info("运维验收收据后台投影已禁用（%s=0）", PROJECTION_ENV)
        return None
    if state_root is None and env_str_raw(TEST_MARKER_ENV).strip():
        logger.info("pytest 进程跳过运维验收收据后台投影（避免写真实状态根）")
        return None
    with _start_lock:
        if _background_thread is not None and _background_thread.is_alive():
            logger.debug("运维验收收据后台投影已在运行，复用现有线程")
            return _background_thread
        root = Path(state_root) if state_root is not None else terminal_state_root()
        interval = (
            interval_s if interval_s is not None else env_int(INTERVAL_ENV, DEFAULT_INTERVAL_S)
        )
        interval = max(MIN_INTERVAL_S, int(interval))
        thread = threading.Thread(
            target=_projection_loop,
            args=(root, stop if stop is not None else threading.Event(), interval),
            name="ops-acceptance-receipts",
            daemon=True,
        )
        thread.start()
        _background_thread = thread
        return thread


# ── 运维命令 ─────────────────────────────────────────────────────────────


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="生成运维验收收据（platform_readiness/deferred_domains）"
    )
    parser.add_argument(
        "--state-root", type=Path, default=None, help="状态根（缺省 terminal_state_root()）"
    )
    parser.add_argument("--dry-run", action="store_true", help="只计算，不落盘")
    parser.add_argument("--print", dest="print_payload", action="store_true", help="打印完整载荷")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    root = args.state_root if args.state_root is not None else terminal_state_root()
    readiness, domains = project(root)
    if not args.dry_run:
        write(root, readiness, domains)
    if args.print_payload:
        print(
            json.dumps(
                {"readiness": readiness, "deferred_domains": domains},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
    else:
        core = readiness["core"]
        deferred = sum(1 for item in domains["domains"] if item["status"] != "passed")
        print(
            "ops-receipts: "
            f"core={core['status']} reason={core['reason_code']} "
            f"deferred_domains={deferred} candidate={readiness['candidate_id']} "
            f"dry_run={args.dry_run}"
        )
    return 0


if __name__ == "__main__":  # pragma: no cover - 命令入口
    raise SystemExit(main())
