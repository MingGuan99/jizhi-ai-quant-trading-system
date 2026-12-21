"""历史回补 env 导入的共享合同与只读助手（``intel.env_import`` 内部模块，2026-11-20）。

从 ``env_import`` 拆出以压住单文件行数阈值：错误码/泳道常量、来源收据解析与
env/pool/target 只读读取都在这里；主流程与 CLI 仍在 ``env_import``。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.common.historical_sandbox import (
    is_same_or_descendant,
    norm_path,
)

#: 唯一接受的产物 purpose / run_kind（回补语义，绝不写 production）
PURPOSE = "backfill"
RUN_KIND = "backfill"
#: 生产身份默认值（存量行缺 purpose 字段时按此处理，方向 fail-closed）
PURPOSE_PRODUCTION = "production"
RUN_KIND_PRODUCTION = "production"

#: 受控泳道（与 ``pools_ui.LANES`` 的 st/ms/bc 取值一致；本入口只覆盖这三条泳道）
LANE_ST = "st"
LANE_MS = "ms"
LANE_BC = "bc"
LANES = (LANE_ST, LANE_MS, LANE_BC)
#: 各泳道历史回补的沙箱 / 收据 / 导入收据目录名（与生成侧同一命名口径）
SANDBOX_SUBDIR = {
    LANE_ST: "st_historical_sandbox",
    LANE_MS: "ms_historical_sandbox",
    LANE_BC: "bc_historical_sandbox",
}
RECEIPT_SUBDIR = {
    LANE_ST: "st_historical",
    LANE_MS: "ms_historical",
    LANE_BC: "bc_historical",
}
IMPORT_SUBDIR = {
    LANE_ST: "st_env_import",
    LANE_MS: "ms_env_import",
    LANE_BC: "bc_env_import",
}
ENV_KIND = {LANE_ST: "st_env_row", LANE_MS: "ms_env_file", LANE_BC: "bc_env_row"}

#: 错误码（fail-closed 可诊断；CLI 与收据均带 ``error_code``）
ERROR_PURPOSE = "HIST_ENV_PURPOSE_ARG"
ERROR_LANE = "HIST_ENV_LANE"
ERROR_DATE = "HIST_ENV_DATE"
ERROR_DUPLICATE_DAY = "HIST_ENV_DUPLICATE_DAY"
ERROR_OPERATOR = "HIST_ENV_OPERATOR_MISSING"
ERROR_NOT_TRADING_DAY = "HIST_ENV_NOT_TRADING_DAY"
ERROR_NOT_HISTORICAL = "HIST_ENV_NOT_HISTORICAL"
ERROR_SOURCE_MISSING = "HIST_ENV_SOURCE_MISSING"
ERROR_SOURCE_NOT_BACKFILL = "HIST_ENV_SOURCE_NOT_BACKFILL"
ERROR_SOURCE_DAY_MISSING = "HIST_ENV_SOURCE_DAY_MISSING"
ERROR_SOURCE_ENV_MISSING = "HIST_ENV_SOURCE_ENV_MISSING"
ERROR_SOURCE_POOL_MISSING = "HIST_ENV_SOURCE_POOL_MISSING"
ERROR_SOURCE_POOL_MISMATCH = "HIST_ENV_SOURCE_POOL_MISMATCH"
ERROR_SOURCE_IS_TARGET = "HIST_ENV_SOURCE_IS_TARGET"
ERROR_PRODUCTION_ROW = "HIST_ENV_PRODUCTION_ROW"
ERROR_TARGET_MISSING = "HIST_ENV_TARGET_MISSING"
ERROR_TARGET_UNREADABLE = "HIST_ENV_TARGET_UNREADABLE"

#: st_env 写入面字段（与 ``IntelStore.st_env_upsert`` 关键字参数同集合；逐列照搬源行）
_ST_ENV_FIELDS = (
    "stage",
    "stage_score",
    "thermo_stage",
    "thermo_score",
    "limit_up_cnt",
    "limit_down_cnt",
    "max_board",
    "promote_rate",
    "one_to_two",
    "two_to_three",
    "break_rate",
    "yest_board_prem",
    "mainline_conc",
    "env_coeff",
)

#: bc_env 写入面字段（与 ``IntelStore.bc_env_upsert`` 关键字参数同集合；逐列照搬源行）
_BC_ENV_FIELDS = (
    "stage",
    "weekday_adjust",
    "ice_streak",
    "bottom_signal_score",
    "overload_index",
    "fusing_state",
    "env_coeff",
    "thermo_stage",
)


class EnvImportError(RuntimeError):
    """导入前置/输入/身份不满足合同（显式失败，目标侧零写入）。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


# ------------------------------------------------------------------ 通用助手


def _parse_day(text: str) -> _dt.date:
    return _dt.datetime.strptime(text, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _payload_sha256(payload: Any) -> str:
    """规范化载荷哈希（键排序、禁 NaN）—— 行/文件身份的可复算锚。"""
    canon = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _read_json(path: Path, *, code: str, what: str) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise EnvImportError(code, f"{what}不可读或不是合法 JSON: {path} ({exc})") from exc


def _payload_of(row: Any) -> dict[str, Any]:
    """既有 env 的载荷视图（st 行 dict 取 ``payload``；ms 文件即载荷本体）。"""
    if not isinstance(row, dict):
        return {}
    payload = row.get("payload")
    if isinstance(payload, dict):
        return payload
    return {} if "payload" in row else row


def _env_identity(payload: dict[str, Any]) -> tuple[str, str]:
    """env 载荷 → (purpose, run_kind)；缺字段一律按生产（fail-closed 方向）。"""
    purpose = str(payload.get("purpose") or PURPOSE_PRODUCTION)
    run_kind = str(payload.get("run_kind") or RUN_KIND_PRODUCTION)
    return purpose, run_kind


def _is_backfill_identity(payload: dict[str, Any]) -> bool:
    """可覆盖判据：**同 purpose** 且 run_kind 一致，二者缺一即受保护。"""
    return _env_identity(payload) == (PURPOSE, RUN_KIND)


def _row_tier(row: Any, lane: str) -> str:
    """env 档位：st/bc 读行 ``stage`` 列，ms 读载荷 ``env_stage``（口径各归其主）。"""
    if not isinstance(row, dict):
        return ""
    if lane in (LANE_ST, LANE_BC):
        return str(row.get("stage") or "").strip()
    return str(_payload_of(row).get("env_stage") or "").strip()


def _degraded_reasons(payload: dict[str, Any]) -> list[str]:
    """降级原因：bc 用 ``degrade_reasons``，st/ms 用 ``notes``（各泳道既有字段）。"""
    raw = payload.get("degrade_reasons")
    if not isinstance(raw, list):
        raw = payload.get("notes")
    if not isinstance(raw, list):
        return []
    return [str(item) for item in raw]


# ------------------------------------------------------------------ 来源解析与白名单


def _resolve_source_sandbox(state_root: Path, lane: str, source_run: str | Path) -> Path:
    """``--source-run`` 接受 run_id（相对 state_root 解析）或显式目录。

    bc 的沙箱根固定为 ``bc_historical_sandbox``（其内直接是 ``intel/``，无 run 子目录），
    按目录传入即可；st/ms 仍支持 run_id 或显式 run 目录。
    """
    raw = str(source_run).strip()
    if not raw:
        raise EnvImportError(ERROR_SOURCE_MISSING, "缺少 --source-run（沙箱 run_id 或目录）")
    direct = Path(raw)
    if direct.is_dir():
        sandbox = direct.resolve()
    else:
        sandbox = (
            Path(state_root) / "data" / "intel_replay" / SANDBOX_SUBDIR[lane] / raw
        ).resolve()
    if not sandbox.is_dir():
        raise EnvImportError(
            ERROR_SOURCE_MISSING,
            f"沙箱 run 目录不存在（--source-run={raw}，lane={lane}）: {sandbox}",
        )
    return sandbox


def _locate_source_receipt(
    state_root: Path, lane: str, sandbox_dir: Path
) -> tuple[Path, dict[str, Any]]:
    """定位同 run 的历史回补收据（状态根收据目录优先，其次 run 目录内）。"""
    run_id = sandbox_dir.name
    candidates = (
        Path(state_root) / "data" / "intel_replay" / RECEIPT_SUBDIR[lane] / run_id / "receipt.json",
        sandbox_dir / "receipt.json",
    )
    for path in candidates:
        if path.is_file():
            payload = _read_json(path, code=ERROR_SOURCE_NOT_BACKFILL, what="历史回补收据")
            if not isinstance(payload, dict):
                raise EnvImportError(ERROR_SOURCE_NOT_BACKFILL, f"历史回补收据不是对象: {path}")
            return path, payload
    searched = ", ".join(str(item) for item in candidates)
    raise EnvImportError(
        ERROR_SOURCE_NOT_BACKFILL,
        f"缺同 run 的历史回补收据，无法证明来源是 purpose=backfill 的沙箱产物；已查: {searched}",
    )


def _assert_backfill_receipt(
    receipt: dict[str, Any],
    *,
    lane: str,
    run_id: str,
    sandbox_dir: Path | None,
) -> None:
    """收据身份自证：run_kind / execution_blocked / promotion_eligible / run_id / 目录。

    ``sandbox_dir`` 为 ``None`` 时不核对 ``sandbox_run_dir``：bc 收据的该字段指向
    收据目录（按日一跑），沙箱一致性由 ``evidence.sandbox`` 另行自证。
    """
    declared_purpose = str(receipt.get("purpose") or "").strip()
    checks = {
        "run_kind": receipt.get("run_kind") == RUN_KIND,
        "execution_blocked": receipt.get("execution_blocked") is True,
        "promotion_eligible": receipt.get("promotion_eligible") is False,
        "run_id": str(receipt.get("run_id") or "") == run_id,
        "purpose": (not declared_purpose)
        or declared_purpose in (PURPOSE, f"{lane}_historical_backfill"),
    }
    bad = [name for name, ok in checks.items() if not ok]
    if bad:
        raise EnvImportError(
            ERROR_SOURCE_NOT_BACKFILL,
            f"历史回补收据身份不符（只接受 purpose=backfill 的沙箱产物）: {', '.join(bad)}",
        )
    if sandbox_dir is None:
        return
    declared_dir = str(receipt.get("sandbox_run_dir") or "").strip()
    if not declared_dir:
        raise EnvImportError(
            ERROR_SOURCE_NOT_BACKFILL, "历史回补收据缺 sandbox_run_dir，无法与源目录自证一致"
        )
    if norm_path(Path(declared_dir)) != norm_path(sandbox_dir):
        raise EnvImportError(
            ERROR_SOURCE_NOT_BACKFILL,
            f"历史回补收据声明的沙箱目录与 --source-run 不一致: {declared_dir} != {sandbox_dir}",
        )


def _bc_receipt_declares_sandbox(receipt: dict[str, Any], sandbox_dir: Path) -> bool:
    """bc 收据是否自证「数据出自该沙箱」：``evidence.sandbox`` 优先，其次 run 目录。"""
    evidence = receipt.get("evidence")
    declared_data = ""
    declared_run = ""
    if isinstance(evidence, dict):
        declared_data = str(evidence.get("sandbox") or "").strip()
        declared_run = str(evidence.get("sandbox_run_dir") or "").strip()
    declared_run = declared_run or str(receipt.get("sandbox_run_dir") or "").strip()
    data_dir = sandbox_dir / "intel"
    if declared_data and norm_path(Path(declared_data)) == norm_path(data_dir):
        return True
    return bool(declared_run) and norm_path(Path(declared_run)) in {
        norm_path(sandbox_dir),
        norm_path(data_dir),
    }


def _locate_bc_receipt(
    state_root: Path, sandbox_dir: Path, day: _dt.date
) -> tuple[Path, dict[str, Any], str]:
    """按业务日定位 bc 历史回补收据（bc 按日一跑，收据目录名即 run_id）。

    只接受 ``SEALED_HISTORICAL`` + 自证数据出自目标沙箱的收据；同一天命中多份即
    fail-closed（不静默挑一份，避免导入非预期的回补批次）。
    """
    root = Path(state_root) / "data" / "intel_replay" / RECEIPT_SUBDIR[LANE_BC]
    matches: list[tuple[Path, dict[str, Any], str]] = []
    for receipt_path in sorted(root.glob("*/receipt.json")) if root.is_dir() else ():
        payload = _read_json(receipt_path, code=ERROR_SOURCE_NOT_BACKFILL, what="bc 历史回补收据")
        if not isinstance(payload, dict):
            raise EnvImportError(
                ERROR_SOURCE_NOT_BACKFILL, f"bc 历史回补收据不是对象: {receipt_path}"
            )
        if str(payload.get("business_day") or "") != day.isoformat():
            continue
        if payload.get("status") != "SEALED_HISTORICAL":
            continue
        run_id = receipt_path.parent.name
        if str(payload.get("run_id") or "") != run_id:
            continue
        # 新版收据用 evidence.sandbox 自证；旧版（如 2026-11-15 的 11-13 回补）无该字段，
        # 改由后置 product_payload_hash 与沙箱 pool 产物对齐（见 _assert_bc_receipt_product）。
        if not _bc_receipt_declares_sandbox(payload, sandbox_dir) and not str(
            payload.get("product_payload_hash") or ""
        ):
            continue
        matches.append((receipt_path, payload, run_id))
    if not matches:
        raise EnvImportError(
            ERROR_SOURCE_NOT_BACKFILL,
            f"{day.isoformat()} 缺可自证出自该沙箱的 bc 历史回补收据（lane=bc）；"
            f"已查 {root}/*/receipt.json，无法证明来源是 purpose=backfill 的沙箱产物",
        )
    if len(matches) > 1:
        names = ", ".join(run_id for _, _, run_id in matches)
        raise EnvImportError(
            ERROR_SOURCE_NOT_BACKFILL,
            f"{day.isoformat()} 命中多份 bc 历史回补收据，禁止静默挑选: {names}",
        )
    receipt_path, payload, run_id = matches[0]
    _assert_backfill_receipt(payload, lane=LANE_BC, run_id=run_id, sandbox_dir=None)
    return receipt_path, payload, run_id


def _resolve_source_receipts(
    state_root: Path, lane: str, sandbox_dir: Path, days: list[_dt.date]
) -> dict[_dt.date, tuple[Path, dict[str, Any], str]]:
    """逐日解析来源收据：bc 按日定位；st/ms 同一批收据覆盖全部目标日。"""
    if lane == LANE_BC:
        return {day: _locate_bc_receipt(state_root, sandbox_dir, day) for day in days}
    receipt_path, receipt = _locate_source_receipt(state_root, lane, sandbox_dir)
    run_id = sandbox_dir.name
    _assert_backfill_receipt(receipt, lane=lane, run_id=run_id, sandbox_dir=sandbox_dir)
    return {day: (receipt_path, receipt, run_id) for day in days}


def _assert_source_is_not_target(sandbox_dir: Path, production_cfg: Any) -> None:
    """源沙箱不得等于/包含目标 data 目录或库（防把生产库当源自证）。"""
    sandbox_data = sandbox_dir / "intel"
    target_data = Path(production_cfg.data_dir)
    target_db = Path(production_cfg.db_path)
    if is_same_or_descendant(sandbox_data, target_data) or is_same_or_descendant(
        target_data, sandbox_data
    ):
        raise EnvImportError(
            ERROR_SOURCE_IS_TARGET,
            f"源沙箱 data 与目标 data 目录重叠（禁止把生产库当回补源）: {sandbox_data}",
        )
    sandbox_db = sandbox_data / "intel.sqlite"
    if sandbox_db.is_file() and target_db.is_file():
        try:
            same = sandbox_db.samefile(target_db)
        except OSError:  # 文件系统竞态（源库被并发删除等）按不同文件处理
            same = False
        if same:
            raise EnvImportError(
                ERROR_SOURCE_IS_TARGET, f"源沙箱库与目标生产库是同一文件: {sandbox_db}"
            )


def _sealed_day_result(receipt: dict[str, Any], day: _dt.date, lane: str) -> dict[str, Any]:
    """该日在历史回补收据里必须是 ``SEALED_HISTORICAL``（否则沙箱 env 是半成品）。"""
    if lane == LANE_BC:
        if str(receipt.get("business_day") or "") != day.isoformat():
            raise EnvImportError(
                ERROR_SOURCE_DAY_MISSING,
                f"bc 收据业务日与目标日不一致: {receipt.get('business_day')!r} != "
                f"{day.isoformat()}",
            )
        if receipt.get("status") != "SEALED_HISTORICAL":
            raise EnvImportError(
                ERROR_SOURCE_DAY_MISSING,
                f"{day.isoformat()} 的 bc 历史回补收据不是 SEALED_HISTORICAL"
                f"（实际 {receipt.get('status')!r}），沙箱 env 不是有效结论",
            )
        return receipt
    results = receipt.get("results")
    if not isinstance(results, list):
        raise EnvImportError(ERROR_SOURCE_DAY_MISSING, "历史回补收据缺 results，无法核该日状态")
    for row in results:
        if isinstance(row, dict) and str(row.get("business_day") or "") == day.isoformat():
            if row.get("status") != "SEALED_HISTORICAL":
                raise EnvImportError(
                    ERROR_SOURCE_DAY_MISSING,
                    f"{day.isoformat()} 在历史回补收据里不是 SEALED_HISTORICAL"
                    f"（实际 {row.get('status')!r}），沙箱 env 不是有效结论",
                )
            return row
    raise EnvImportError(
        ERROR_SOURCE_DAY_MISSING,
        f"{day.isoformat()} 不在历史回补收据的 results 内（lane={lane}），拒绝导入非本次回补产物",
    )


# ------------------------------------------------------------------ 源 env / 源 pool


def _pool_path(cfg: Any, lane: str, day: _dt.date) -> Path:
    """当日 pool 文件路径（复用各泳道权威产物路径器，不另拼路径）。"""
    if lane == LANE_ST:
        from my_trader_pkg.intel.st.pool_artifacts import st_pool_file_path

        return st_pool_file_path(cfg, "st.scan", day)
    if lane == LANE_MS:
        from my_trader_pkg.intel.ms.pools import ms_pool_file_path

        return ms_pool_file_path(cfg, "ms.scan", day)
    from my_trader_pkg.intel.bc.pools import bc_pool_file_path

    return bc_pool_file_path(cfg, "bc.scan", day)


def _ms_env_file_path(cfg: Any, day: _dt.date) -> Path:
    """ms_env 文件路径（复用 ms 泳道唯一生产者口径 ``ms.pools._env_file_path``）。"""
    from my_trader_pkg.intel.ms.pools import _env_file_path

    return _env_file_path(cfg, day)


def _read_source_env(lane: str, sandbox_cfg: Any, day: _dt.date) -> dict[str, Any]:
    """读源 env：返回 payload / 列值 / 档位 / 降级原因 / 物理来源 / 载荷哈希。"""
    from my_trader_pkg.intel.store import IntelStore

    if lane == LANE_ST:
        db_path = Path(sandbox_cfg.db_path)
        if not db_path.is_file():
            raise EnvImportError(ERROR_SOURCE_MISSING, f"源沙箱库不存在: {db_path}")
        try:
            with IntelStore.open_read_only(db_path) as store:
                row = store.st_env_by_date(day.isoformat())
        except (sqlite3.Error, FileNotFoundError) as exc:
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING, f"源沙箱库 st_env 不可读: {db_path} ({exc})"
            ) from exc
        if not isinstance(row, dict):
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING,
                f"源沙箱缺 {day.isoformat()} 的 st_env 行（回补未落 env，不能导入）",
            )
        payload = _payload_of(row)
        if not payload:
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING, f"源沙箱 {day.isoformat()} st_env 载荷为空"
            )
        return {
            "payload": payload,
            "columns": {name: row.get(name) for name in _ST_ENV_FIELDS},
            "tier": _row_tier(row, lane),
            "degraded": bool(payload.get("degraded")),
            "degraded_reasons": _degraded_reasons(payload),
            "source": str(db_path),
            "sha256": _payload_sha256(payload),
        }
    if lane == LANE_BC:
        db_path = Path(sandbox_cfg.db_path)
        if not db_path.is_file():
            raise EnvImportError(ERROR_SOURCE_MISSING, f"源沙箱库不存在: {db_path}")
        try:
            with IntelStore.open_read_only(db_path) as store:
                row = store.bc_env_by_date(day)
        except (sqlite3.Error, FileNotFoundError) as exc:
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING, f"源沙箱库 bc_env 不可读: {db_path} ({exc})"
            ) from exc
        if not isinstance(row, dict):
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING,
                f"源沙箱缺 {day.isoformat()} 的 bc_env 行（bc 回补未落环境层，不能导入）",
            )
        payload = _payload_of(row)
        if not payload:
            raise EnvImportError(
                ERROR_SOURCE_ENV_MISSING, f"源沙箱 {day.isoformat()} bc_env 载荷为空"
            )
        return {
            "payload": payload,
            "columns": {name: row.get(name) for name in _BC_ENV_FIELDS},
            "tier": _row_tier(row, lane),
            "degraded": bool(payload.get("degraded")),
            "degraded_reasons": _degraded_reasons(payload),
            "source": str(db_path),
            "sha256": _payload_sha256(payload),
        }
    path = _ms_env_file_path(sandbox_cfg, day)
    if not path.is_file():
        raise EnvImportError(
            ERROR_SOURCE_ENV_MISSING, f"源沙箱缺 {day.isoformat()} 的 ms_env 文件: {path}"
        )
    payload = _read_json(path, code=ERROR_SOURCE_ENV_MISSING, what="源 ms_env")
    if not isinstance(payload, dict) or not payload:
        raise EnvImportError(ERROR_SOURCE_ENV_MISSING, f"源 ms_env 载荷非法: {path}")
    return {
        "payload": payload,
        "columns": {},
        "tier": _row_tier(payload, lane),
        "degraded": bool(payload.get("degraded")),
        "degraded_reasons": _degraded_reasons(payload),
        "source": str(path),
        "sha256": _payload_sha256(payload),
    }


def _read_source_pool(
    lane: str,
    sandbox_cfg: Any,
    day: _dt.date,
    env_payload: dict[str, Any],
    *,
    env_tier: str,
) -> dict[str, Any]:
    """核源 pool 文件：存在 + payload_hash 复算 + 业务日 + 与源 env 的跨锚一致。"""
    path = _pool_path(sandbox_cfg, lane, day)
    if not path.is_file():
        raise EnvImportError(
            ERROR_SOURCE_POOL_MISSING, f"源沙箱缺 {day.isoformat()} 的 pool 文件: {path}"
        )
    payload = _read_json(path, code=ERROR_SOURCE_POOL_MISMATCH, what="源 pool 产物")
    if not isinstance(payload, dict):
        raise EnvImportError(ERROR_SOURCE_POOL_MISMATCH, f"源 pool 产物不是对象: {path}")
    entries = payload.get("entries")
    if not isinstance(entries, list):
        raise EnvImportError(ERROR_SOURCE_POOL_MISMATCH, f"源 pool 产物缺 entries: {path}")
    if lane == LANE_ST:
        from my_trader_pkg.intel.st.pool_artifacts import payload_hash
    elif lane == LANE_MS:
        from my_trader_pkg.intel.ms.pools import payload_hash
    else:
        from my_trader_pkg.intel.bc.pools import payload_hash
    recomputed = payload_hash(entries)
    if payload.get("payload_hash") != recomputed:
        raise EnvImportError(
            ERROR_SOURCE_POOL_MISMATCH,
            f"源 pool 产物 payload_hash 与 entries 复算不一致（产物被改动过？）: {path}",
        )
    declared_day = str(payload.get("date") or "")
    if declared_day not in (day.isoformat(), day.strftime("%Y%m%d")):
        raise EnvImportError(
            ERROR_SOURCE_POOL_MISMATCH,
            f"源 pool 产物业务日与目标日不一致: {declared_day} != {day.isoformat()}",
        )
    if lane == LANE_ST:
        pool_scan_id = str(payload.get("scan_id") or "")
        env_scan_id = str(env_payload.get("scan_id") or "")
        if not pool_scan_id or pool_scan_id != env_scan_id:
            raise EnvImportError(
                ERROR_SOURCE_POOL_MISMATCH,
                "源 st_env 与源 pool 产物的 scan_id 不一致（env 不是该批产物）: "
                f"env={env_scan_id!r} pool={pool_scan_id!r}",
            )
    elif lane == LANE_MS:
        env_day = str(env_payload.get("date") or "")
        if env_day not in (day.isoformat(), day.strftime("%Y%m%d")):
            raise EnvImportError(
                ERROR_SOURCE_POOL_MISMATCH,
                f"源 ms_env 业务日与目标日不一致: {env_day!r} != {day.isoformat()}",
            )
    else:
        pool_scan_id = str(payload.get("scan_id") or "")
        env_scan_id = str(env_payload.get("scan_id") or "")
        if not pool_scan_id or pool_scan_id != env_scan_id:
            raise EnvImportError(
                ERROR_SOURCE_POOL_MISMATCH,
                "源 bc_env 与源 pool 产物的 scan_id 不一致（env 不是该批产物）: "
                f"env={env_scan_id!r} pool={pool_scan_id!r}",
            )
        product_env = payload.get("env")
        if isinstance(product_env, dict) and product_env.get("stage") not in (None, ""):
            product_stage = str(product_env.get("stage"))
            if product_stage != env_tier:
                raise EnvImportError(
                    ERROR_SOURCE_POOL_MISMATCH,
                    "源 bc_env 档位与源 pool 产物的 env.stage 不一致: "
                    f"env={env_tier!r} pool={product_stage!r}",
                )
    return {
        "path": str(path),
        "sha256": _file_sha256(path),
        "payload_hash": recomputed,
        "entries_n": len(entries),
        "scan_id": str(payload.get("scan_id") or "") or None,
    }


def _assert_bc_receipt_product(receipt: dict[str, Any], pool: dict[str, Any]) -> None:
    """bc 收据与沙箱 pool 产物对齐：``product_payload_hash`` / ``entries_n`` 必须一致。

    这是没有 ``evidence.sandbox`` 的旧版 bc 收据的替代自证：收据里记录的成品载荷哈希
    必须等于沙箱内 pool 产物 entries 的复算哈希，证明 env/pool 与收据是同一批回补产物。
    """
    declared_hash = str(receipt.get("product_payload_hash") or "")
    if not declared_hash or declared_hash != pool["payload_hash"]:
        raise EnvImportError(
            ERROR_SOURCE_POOL_MISMATCH,
            "bc 收据的 product_payload_hash 与沙箱 pool 产物复算不一致"
            f"（产物被改动或不是该批回补）: receipt={declared_hash!r} "
            f"pool={pool['payload_hash']!r}",
        )
    declared_n = receipt.get("entries_n")
    if isinstance(declared_n, int) and declared_n != pool["entries_n"]:
        raise EnvImportError(
            ERROR_SOURCE_POOL_MISMATCH,
            f"bc 收据 entries_n 与沙箱 pool 产物不一致: receipt={declared_n} "
            f"pool={pool['entries_n']}",
        )


# ------------------------------------------------------------------ 目标侧状态与身份


def _target_env(
    lane: str, production_cfg: Any, day: _dt.date
) -> tuple[Any, str] | tuple[None, str]:
    """读目标日既有 env（st/bc=行 / ms=文件）；返回 (既有对象|None, 目标坐标)；只读。"""
    from my_trader_pkg.intel.store import IntelStore

    if lane in (LANE_ST, LANE_BC):
        db_path = Path(production_cfg.db_path)
        if not db_path.is_file():
            raise EnvImportError(ERROR_TARGET_MISSING, f"目标生产库不存在: {db_path}")
        table = "st_env" if lane == LANE_ST else "bc_env"
        target = f"{table}@{db_path}:{day.isoformat()}"
        try:
            with IntelStore.open_read_only(db_path) as store:
                if lane == LANE_ST:
                    # 写侧覆盖检测需读原始行（含历史回补/重建行），不能按消费侧血缘过滤。
                    return store.st_env_by_date(day.isoformat(), include_blocked=True), target
                return store.bc_env_by_date(day), target
        except sqlite3.Error as exc:
            raise EnvImportError(
                ERROR_TARGET_UNREADABLE, f"目标生产库 {table} 不可读: {db_path} ({exc})"
            ) from exc
    data_dir = Path(production_cfg.data_dir)
    if not data_dir.is_dir():
        raise EnvImportError(ERROR_TARGET_MISSING, f"目标 data 目录不存在: {data_dir}")
    path = _ms_env_file_path(production_cfg, day)
    if not path.is_file():
        return None, str(path)
    payload = _read_json(path, code=ERROR_TARGET_UNREADABLE, what="目标 ms_env")
    if not isinstance(payload, dict):
        raise EnvImportError(ERROR_TARGET_UNREADABLE, f"目标 ms_env 不是对象: {path}")
    return payload, str(path)


def _replaced_identity(existing: Any, lane: str, target: str) -> dict[str, Any]:
    """被替换身份的摘要（收据用；完整旧行/旧文件另归档到 ``replaced/``）。"""
    payload = _payload_of(existing)
    purpose, run_kind = _env_identity(payload)
    lineage = payload.get("env_import")
    import_run_id = ""
    imported_at = ""
    if isinstance(lineage, dict):
        import_run_id = str(lineage.get("run_id") or "")
        imported_at = str(lineage.get("imported_at") or "")
    return {
        "purpose": purpose,
        "run_kind": run_kind,
        "stage": _row_tier(existing, lane),
        "payload_sha256": _payload_sha256(payload),
        "import_run_id": import_run_id,
        "imported_at": imported_at,
        "target": target,
    }


def _canonical_product_present(lane: str, production_cfg: Any, day: _dt.date) -> bool:
    """目标日是否已有生产规范池产物（如实留痕，不读内容、不改写）。

    池名是受控常量（``st.scan`` / ``ms.scan`` / ``bc.scan``），路径器不会抛 —— 故意
    不设 except 兜底：真实异常必须炸出来，不得折叠成「产物不存在」。
    """
    return _pool_path(production_cfg, lane, day).is_file()


def _validate_days(days: list[_dt.date], today: _dt.date) -> list[_dt.date]:
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    if not days:
        raise EnvImportError(ERROR_DATE, "缺少目标业务日（--date YYYYMMDD，可重复）")
    if len(set(days)) != len(days):
        raise EnvImportError(ERROR_DUPLICATE_DAY, "目标业务日重复")
    ordered = sorted(days)
    for day in ordered:
        if not is_trading_day_strict(_dt.datetime.combine(day, _dt.time(10))):
            raise EnvImportError(ERROR_NOT_TRADING_DAY, f"{day.isoformat()} 不是交易日")
        if day >= today:
            raise EnvImportError(
                ERROR_NOT_HISTORICAL,
                f"{day.isoformat()} 不早于北京今日 {today.isoformat()}："
                "当日 env 只由生产批写，导入不得冒充当日",
            )
    return ordered


def _public_plan(plan: dict[str, Any]) -> dict[str, Any]:
    """前置计划/结果对外的字段面（隐藏内部读数对象，保留全部血缘）。"""
    return {
        key: value for key, value in plan.items() if key not in ("env", "existing", "env_payload")
    }
