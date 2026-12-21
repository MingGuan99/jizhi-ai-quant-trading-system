"""研究池发布信封和显式读取结果。

``pool_read_envelope_v1`` 摘要保护本次发布的业务载荷和来源元数据，与
C-06 各泳道自持的业务幂等 ``payload_hash`` 不同；不更改后者的输入域。
研究池未绑定策略/账户时明确 unknown/blocked_for_execution，不能据此放行交易。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import re
import uuid
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import CN_TZ, as_cn

SCHEMA_VERSION = "pool_read_v1"
HASH_CONTRACT = "pool_read_envelope_v1"
#: 允许「取 ≤ as_of 的最新有效发布」的核心池来源（发布节奏非日频）。
#: 2026-12-03 用户授权：`lt_core`（季度）之外扩入 `mt_core`（月频）——月频产品若只按
#: ``as_of`` 同日匹配，每月除 1 日外恒 MISSING（见 pools_ui_core_rows 的同源说明）。
LATEST_NOT_AFTER_SOURCES = frozenset({"lt_core", "mt_core"})
PROVENANCE_FIELDS = (
    "asset_class",
    "venue",
    "mode",
    "profile",
    "lane_id",
    "strategy_id",
    "account_id",
    "run_id",
    "biz_date",
    "as_of",
    "snapshot_id",
    "source_id",
    "schema_version",
    "payload_hash",
)
FINAL_SOURCES = {
    "high_pool",
    "horizon_short",
    "horizon_mid",
    "horizon_long",
    "lt_core",
    "mt_core",
    "st_core",
}


class PoolReadStatus(StrEnum):
    VALID_NONEMPTY = "VALID_NONEMPTY"
    VALID_EMPTY = "VALID_EMPTY"
    MISSING = "MISSING"
    STALE = "STALE"
    INVALID = "INVALID"
    UNREADABLE = "UNREADABLE"
    DEGRADED = "DEGRADED"


class PoolContractError(ValueError):
    """外部池载荷违反发布合同；不用于吞调用方编程错误。"""


def close_scan_generated_at(raw: Any) -> dt.datetime:
    """解析收盘扫描产物的有时区生成时间，统一投影为北京时间。"""
    return as_cn(_timestamp(raw, "扫描产物生成时间"))


def _close_scan_generated_window(day: dt.date) -> tuple[dt.datetime, dt.datetime]:
    """业务日 D 收盘扫描产物的合法生成窗口 ``[D 00:00, 下一交易日 09:15)``。

    2026-11-27 23:11 / 2026-11-30 用户裁决（``pool_contract.md``「生成时点与『正常生产』
    口径」）：D 的池产物只要在 ``next_trading_day(D)`` 09:15 前生成，即为正常生产；跨零点
    运行仍以 D 为业务日，下游不得按自然日拒收或降权。故这里校验「业务日身份 + 是否落在
    窗口内」，而不是 ``generated_at.date() == day``；更早（早于 D 当日）或更晚（到达
    09:15 及以后）仍拒绝。截止算术唯一家是
    ``market.trading_session.carry_over_deadline``；交易日历不可核时 fail-closed。
    """
    from my_trader_pkg.market.trading_session import carry_over_deadline

    try:
        deadline = carry_over_deadline(day)
    except Exception as exc:  # 交易日历不可核: 不按自然日猜窗口, 一律拒绝
        raise PoolContractError("扫描产物生成时间窗口无法核对（交易日历不可用）") from exc
    return dt.datetime.combine(day, dt.time(0, 0), CN_TZ), deadline


def read_close_scan_artifact(
    path: Path,
    day: dt.date,
    env: dict[str, Any] | None,
    payload_hash: Callable[[list[Any]], str],
    *,
    allow_degraded: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """读取当日有效收盘扫描，并证实文件和库环境属于同次发布。

    ``allow_degraded=True`` 只放宽「降级标记须为 False」一项（仍须是布尔值），其余身份核对
    不变：供 ``bc_research`` 派发核「已发布」用（冰川池审计 D-01，降级扫描由研究批
    ``source_degraded`` 分支消费）。缺省 False，既有调用方语义不变。
    """
    raw = path.read_bytes()
    payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("date") != day.isoformat():
        raise PoolContractError("扫描产物业务日不一致")
    entries = payload.get("entries")
    if not isinstance(entries, list) or any(not isinstance(item, dict) for item in entries):
        raise PoolContractError("扫描产物 entries 非法")

    def degraded_ok(flag: Any) -> bool:  # 按身份比较：0/1 等非布尔值一律不算合法标记
        return flag is False or (allow_degraded and flag is True)

    if payload.get("snapshot_id") != "close" or not degraded_ok(payload.get("degraded")):
        raise PoolContractError("扫描产物不是有效收盘结论")
    if payload.get("payload_hash") != payload_hash(entries):
        raise PoolContractError("扫描产物业务摘要不符")
    if not env or env.get("biz_date") != day.isoformat() or not env.get("stage"):
        raise PoolContractError("扫描环境缺失或错日")
    if not isinstance(env.get("payload"), dict) or not degraded_ok(env["payload"].get("degraded")):
        raise PoolContractError("扫描环境不可消费")
    scan_id = payload.get("scan_id")
    if not scan_id or env["payload"].get("scan_id") != scan_id:
        raise PoolContractError("扫描产物与环境不属于同次扫描")
    generated = close_scan_generated_at(payload.get("generated_at"))
    window_start, window_end = _close_scan_generated_window(day)
    if not window_start <= generated < window_end:
        raise PoolContractError("扫描产物生成时间与业务日不一致")
    return payload, {
        "path": str(path),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "scan_id": scan_id,
        "generated_at": generated.isoformat(),
        "business_day": day.isoformat(),
    }


@dataclass(frozen=True)
class PoolPublicationWait:
    """文件等待证据，present 不代表池内容或结论已验证。"""

    source: str
    biz_date: dt.date
    path: Path
    io_status: str
    note: str = ""


@dataclass(frozen=True)
class PoolReadRequest:
    source: str
    biz_date: dt.date
    as_of: dt.datetime | None
    selection: str
    snapshot_id: str | None = None
    validity_days: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.source, str):
            raise TypeError("source 必须是字符串")
        sources = FINAL_SOURCES | {"deployed", "ms_core"} | {f"mc_series_{k}" for k in range(1, 6)}
        if self.source not in sources:
            raise ValueError(f"未知池源: {self.source!r}")
        if type(self.biz_date) is not dt.date:
            raise TypeError("biz_date 必须是 date（不能是 datetime）")
        if self.selection == "current_view":
            if self.as_of is not None:
                raise ValueError("current_view 不支持历史 as_of，必须显式为 None")
        else:
            if not isinstance(self.as_of, dt.datetime):
                raise TypeError("as_of 必须是 datetime")
            if self.as_of.tzinfo is None or self.as_of.utcoffset() is None:
                raise ValueError("as_of 必须声明时区")
        if self.selection not in {
            "as_of",
            "canonical",
            "snapshot",
            "latest_not_after_as_of",
            "current_view",
        }:
            raise ValueError("未知快照选择方式")
        if self.selection == "snapshot":
            if not isinstance(self.snapshot_id, str):
                raise TypeError("snapshot 选择必须给 snapshot_id")
            if not re.fullmatch(r"[a-zA-Z0-9_]+", self.snapshot_id):
                raise ValueError("snapshot_id 非法")
        elif self.snapshot_id is not None:
            raise ValueError("仅 snapshot 选择可以携带 snapshot_id")
        if self.selection == "latest_not_after_as_of":
            # 跨日「取 ≤ as_of 的最新有效发布」原先只对 lt_core（季度）开放。
            # 2026-12-03 裁决（用户授权，审计留痕在本提交）：`mt_core` 是**月频**发布
            # （scheduled_tasks.toml: mt_core monthly day=1），而 ``as_of`` 选择只匹配
            # ``<source>_<当日>.json`` ⇒ 每月除 1 日外一律 MISSING，客户侧看到「中线核心池
            # 缺失」红条，12-01 的有效发布（VALID_EMPTY）被永久忽略。现把同一口径扩到
            # mt_core，仍要求显式 validity_days（过期即不选，避免陈旧成员冒充当期）。
            if self.source not in LATEST_NOT_AFTER_SOURCES:
                raise ValueError(
                    "跨日最新发布选择仅适用于季度/月频核心池: "
                    + "/".join(sorted(LATEST_NOT_AFTER_SOURCES))
                )
            if type(self.validity_days) is not int:
                raise TypeError("跨日选择必须给整数 validity_days")
            if self.validity_days < 0:
                raise ValueError("validity_days 不能为负数")
        elif self.validity_days is not None:
            raise ValueError("仅跨日选择可以携带 validity_days")
        if (self.source in {"ms_core", "deployed"}) != (self.selection == "current_view"):
            raise ValueError("ms_core/deployed 只支持明确 current_view；native 池只支持快照选择")


@dataclass(frozen=True)
class PoolRecord:
    code: str
    instrument: str
    grade: str | None
    position_cap: str
    cap_pct: float | None
    source: str
    asof: str


@dataclass(frozen=True)
class PoolReadResult:
    request: PoolReadRequest
    status: PoolReadStatus
    path: Path | None
    records: tuple[PoolRecord, ...] = ()
    entries: tuple[dict[str, Any], ...] = ()
    payload: dict[str, Any] = field(default_factory=dict)
    provenance: dict[str, Any] = field(default_factory=dict)
    raw_count: int = 0
    selected_count: int = 0
    conclusion_valid: bool | None = None
    note: str = ""
    valid_until: str | None = None
    read_started_at: dt.datetime | None = None
    observed_degraded_snapshot_ids: tuple[str, ...] = ()
    selected_conclusion_valid: bool | None = None
    latest_publication: dict[str, Any] = field(default_factory=dict)
    #: 跨日选择中无法证明时间身份、且不在本次选择范围的快照：业务日早于所选版本，
    #: 或晚于请求业务日（只留痕，不参与选择）。
    skipped_unverifiable_snapshots: tuple[dict[str, str], ...] = ()
    #: 已准入但读侧无法投影的条目及原因（`position_cap_unparseable` / `code_unroutable`）。
    dropped_admitted: tuple[dict[str, str], ...] = ()

    @property
    def as_of_supported(self) -> bool:
        return self.request.selection != "current_view"

    def __bool__(self) -> bool:
        raise TypeError("池结果必须显式检查 status；禁止隐式布尔或旧 list 合同")

    @property
    def usable(self) -> bool:
        return self.status in {PoolReadStatus.VALID_NONEMPTY, PoolReadStatus.VALID_EMPTY}

    @property
    def asof(self) -> str:
        return str(self.provenance.get("biz_date", "")).replace("-", "")


@dataclass(frozen=True)
class PoolConsumerContext:
    """来源证据和消费身份分开；身份绑定状态不替代引擎实盘/审批风控闸。"""

    source_id: str
    snapshot_id: str
    envelope_hash: str
    read_status: PoolReadStatus
    strategy_id: str
    account_id: str
    profile: str
    mode: str

    @property
    def identity_bound(self) -> bool:
        return all(
            value not in {"", "unknown", "blocked"}
            for value in (
                self.strategy_id,
                self.account_id,
                self.profile,
                self.mode,
            )
        )


def consumer_context(
    result: PoolReadResult,
    *,
    strategy_id: str,
    account_id: str,
    profile: str,
    mode: str,
) -> PoolConsumerContext:
    """仅引用发布摘要，不回填来源信封；未绑定身份明确保持阻断状态。"""
    for value in (strategy_id, account_id, profile, mode):
        if not isinstance(value, str):
            raise TypeError("消费身份必须为字符串")
    return PoolConsumerContext(
        result.request.source,
        str(result.provenance.get("snapshot_id", "unknown")),
        str(result.provenance.get("payload_hash", "unknown")),
        result.status,
        strategy_id or "unknown",
        account_id or "unknown",
        profile or "unknown",
        mode or "unknown",
    )


def _require(condition: bool, note: str) -> None:
    if not condition:
        raise PoolContractError(note)


def _date(raw: Any, name: str) -> dt.date:
    _require(isinstance(raw, str), f"{name} 必须是 ISO 日期字符串")
    try:
        parsed = dt.date.fromisoformat(raw)
    except ValueError as exc:
        raise PoolContractError(f"{name} 日期非法") from exc
    _require(parsed.isoformat() == raw, f"{name} 必须是 YYYY-MM-DD")
    return parsed


def _timestamp(raw: Any, name: str) -> dt.datetime:
    _require(isinstance(raw, str), f"{name} 必须是有时区的 ISO 时间")
    try:
        parsed = dt.datetime.fromisoformat(raw)
    except ValueError as exc:
        raise PoolContractError(f"{name} 时间非法") from exc
    _require(parsed.tzinfo is not None and parsed.utcoffset() is not None, f"{name} 缺时区")
    return parsed


def envelope_hash(payload: dict[str, Any]) -> str:
    """UTF-8、键排序、默认 JSON 分隔符、数组原序；禁止非有限数。

    摘要域是整个发布文档，仅排除 read_envelope.payload_hash 自身；原顶层
    业务 payload_hash、generated_at、结论和所有新元数据均纳入。
    """
    document = dict(payload)
    envelope = dict(document["read_envelope"])
    envelope.pop("payload_hash", None)
    document["read_envelope"] = envelope
    return hashlib.sha256(
        json.dumps(document, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
    ).hexdigest()


def attach_pool_envelope(
    payload: dict[str, Any],
    *,
    source: str,
    snapshot_id: str,
    as_of: dt.datetime,
    conclusion_valid: bool,
    run_id: str | None = None,
) -> dict[str, Any]:
    """发布者在最终业务闸回写、选槽后调用；不负责落盘或改变业务哈希。"""
    if not isinstance(payload, dict):
        raise TypeError("发布 payload 必须是对象")
    if source == "ms_core":
        raise ValueError("ms_core 只支持审批表当前视图，不能制造发布快照")
    if run_id is not None and (not isinstance(run_id, str) or not run_id):
        raise TypeError("显式 run_id 必须是非空字符串")
    if type(conclusion_valid) is not bool:
        raise TypeError("conclusion_valid 必须是 bool")
    if not isinstance(as_of, dt.datetime) or as_of.tzinfo is None or as_of.utcoffset() is None:
        raise TypeError("发布 as_of 必须是有时区 datetime")
    if not isinstance(snapshot_id, str) or not re.fullmatch(r"[a-zA-Z0-9_]+", snapshot_id):
        raise ValueError("发布 snapshot_id 非法")
    biz_date = _date(payload.get("date"), "date")
    PoolReadRequest(
        source,
        biz_date,
        None if source in {"ms_core", "deployed"} else as_of,
        "current_view" if source in {"ms_core", "deployed"} else "canonical",
    )
    lane = (
        "mc"
        if source.startswith("mc_series_")
        else source.removesuffix("_core")
        if source.endswith("_core")
        else "unknown"
    )
    version_id = run_id or uuid.uuid4().hex
    file_stem = snapshot_id
    snapshot_id = f"{file_stem}__v_{version_id}"
    out = dict(payload)
    out["conclusion_valid"] = conclusion_valid
    out["snapshot_id"] = snapshot_id
    out["read_envelope"] = {
        "asset_class": "equity",
        "venue": "a_share",
        "mode": "unknown",
        "profile": "unknown",
        "lane_id": lane,
        "strategy_id": "unknown",
        "account_id": "unknown",
        "run_id": version_id,
        "biz_date": biz_date.isoformat(),
        "as_of": as_of.isoformat(),
        "snapshot_id": snapshot_id,
        "source_id": source,
        "schema_version": SCHEMA_VERSION,
        "payload_hash": "",
        "hash_contract": HASH_CONTRACT,
        "identity_status": "blocked_for_execution",
        "scope": "pool_research",
        "read_capability": "current_deployment_view"
        if source == "deployed"
        else "published_snapshot",
        "file_name": f"{file_stem}.json",
        "snapshot_order": int(match.group(1))
        if (match := re.search(r"__r(\d+)$", file_stem))
        else 0,
    }
    out["read_envelope"]["payload_hash"] = envelope_hash(out)
    return out


def validate_pool_payload(payload: Any, source: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """所有条目先验证，随后才准入投影；混合坏条目不能静默跳过。"""
    _require(isinstance(payload, dict), "JSON 根必须是对象")
    _require(source != "ms_core", "ms_core 不支持文件快照")
    biz_date = _date(payload.get("date"), "date")
    _require(type(payload.get("conclusion_valid")) is bool, "conclusion_valid 必须是 bool")
    if source == "deployed":
        codes = payload.get("codes")
        _require(isinstance(codes, list), "deployed.codes 必须是列表")
        grades = payload.get("grades", {})
        _require(isinstance(grades, dict), "deployed.grades 必须是对象")
        for index, code in enumerate(codes):
            _require(isinstance(code, str), f"deployed.codes[{index}] 必须是字符串")
        status = payload.get("status")
        _require(isinstance(status, str), "部署状态必须是字符串")
        _require(status in {"active", "pending"}, "部署状态非法")
        entries = [
            {
                "code": code,
                "final": {
                    "admitted": payload["status"] == "active",
                    "needs_review": False,
                    "grade": grades.get(code, payload.get("grade")),
                    "position_cap": "",
                },
            }
            for code in codes
        ]
    else:
        entries = payload.get("entries")
        _require(isinstance(entries, list), "entries 必须是列表")
    for index, entry in enumerate(entries):
        _require(isinstance(entry, dict), f"entries[{index}] 必须是对象")
        code = entry.get("code")
        _require(
            isinstance(code, str)
            and re.fullmatch(r"\d{6}(?:\.(?:SH|SZ|BJ|XTQUANT))?", code) is not None,
            f"entries[{index}].code 非法",
        )
        if source in FINAL_SOURCES or source == "deployed":
            final: Any = entry.get("final")
            _require(isinstance(final, dict), f"entries[{index}].final 必须是对象")
            for key in ("admitted", "needs_review"):
                _require(type(final.get(key)) is bool, f"entries[{index}].final.{key} 必须是 bool")
            _require(
                final.get("grade") is None or isinstance(final.get("grade"), str),
                "grade 必须是字符串或 null",
            )
            _require(isinstance(final.get("position_cap", ""), str), "position_cap 必须是字符串")
    envelope = payload.get("read_envelope")
    _require(isinstance(envelope, dict), "缺少 read_envelope")
    for key in PROVENANCE_FIELDS:
        _require(
            isinstance(envelope.get(key), str) and bool(envelope[key]), f"来源字段 {key} 缺失/非法"
        )
    _require(envelope["schema_version"] == SCHEMA_VERSION, "不支持的 schema_version")
    _require(envelope.get("hash_contract") == HASH_CONTRACT, "不支持的 hash_contract")
    _require(envelope["source_id"] == source, "source_id 与请求不一致")
    _require(
        envelope["asset_class"] == "equity" and envelope["venue"] == "a_share", "资产/市场身份非法"
    )
    _require(envelope["mode"] in {"unknown", "backtest", "paper", "live"}, "mode 身份非法")
    _require(
        envelope.get("scope") == "pool_research"
        and envelope.get("identity_status") == "blocked_for_execution",
        "研究身份边界非法",
    )
    capability = "current_deployment_view" if source == "deployed" else "published_snapshot"
    _require(envelope.get("read_capability") == capability, "读取能力非法")
    _require(_date(envelope["biz_date"], "biz_date") == biz_date, "业务日证据不一致")
    _timestamp(envelope["as_of"], "as_of")
    for key in (
        "source_id",
        "biz_date",
        "as_of",
        "snapshot_id",
        "schema_version",
        "run_id",
        "payload_hash",
    ):
        _require(envelope[key] not in {"unknown", "blocked"}, f"读取必需身份 {key} 不可未知")
    _require(
        re.fullmatch(r"[a-zA-Z0-9_]+", envelope["snapshot_id"]) is not None, "snapshot_id 非法"
    )
    file_name = envelope.get("file_name")
    _require(
        isinstance(file_name, str) and re.fullmatch(r"[a-zA-Z0-9_]+\.json", file_name) is not None,
        "快照 file_name 非法",
    )
    _require(
        envelope["snapshot_id"] == f"{Path(file_name).stem}__v_{envelope['run_id']}",
        "快照版本身份不一致",
    )
    _require(type(envelope.get("snapshot_order")) is int, "快照序号非法")
    order_match = re.search(r"__r(\d+)\.json$", file_name)
    _require(
        envelope["snapshot_order"] == (int(order_match.group(1)) if order_match else 0),
        "快照序号与文件身份不一致",
    )
    day_match = re.search(r"_(\d{8})(?:__r\d+)?\.json$", file_name)
    _require(
        day_match is not None and day_match.group(1) == biz_date.strftime("%Y%m%d"),
        "快照文件业务日与载荷不一致",
    )
    if source.startswith("horizon_"):
        _require(payload.get("horizon") == source.removeprefix("horizon_"), "horizon 身份不一致")
    expected_lane = (
        "mc"
        if source.startswith("mc_series_")
        else source.removesuffix("_core")
        if source.endswith("_core")
        else "unknown"
    )
    _require(envelope["lane_id"] == expected_lane, "lane_id 身份不一致")
    try:
        digest = envelope_hash(payload)
    except (ValueError, TypeError) as exc:
        raise PoolContractError("载荷不可序列化或含非有限数") from exc
    _require(envelope["payload_hash"] == digest, "发布完整性摘要不匹配")
    if source == "mt_core":
        from my_trader_pkg.intel.mt.pools import payload_hash

        _require(payload.get("payload_hash") == payload_hash(entries), "MT 业务摘要不匹配")
    return envelope, entries


def decode_pool_json(raw: str) -> Any:
    """解析池 JSON，拒绝折叠重复字段后再核验发布摘要。"""

    def object_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        fields = {}
        for key, value in pairs:
            if key in fields:
                raise PoolContractError(f"JSON 对象键重复: {key}")
            fields[key] = value
        return fields

    return json.loads(raw, object_pairs_hook=object_fields)


def read_pool_snapshot(path: Path, request: PoolReadRequest) -> PoolReadResult:
    """单次读盘，无 exists/stat/mtime 与内容之间的检查竞态，无旧 schema 回退。"""
    if not isinstance(path, Path) or not isinstance(request, PoolReadRequest):
        raise TypeError("path/request 类型非法")
    read_started_at = dt.datetime.now(tz=dt.UTC)
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        return PoolReadResult(request, PoolReadStatus.MISSING, path, note=str(exc))
    except UnicodeDecodeError as exc:
        return PoolReadResult(request, PoolReadStatus.INVALID, path, note=f"UTF-8 非法: {exc}")
    except OSError as exc:
        return PoolReadResult(request, PoolReadStatus.UNREADABLE, path, note=str(exc))

    try:
        payload = decode_pool_json(raw)
    except (json.JSONDecodeError, PoolContractError) as exc:
        return PoolReadResult(request, PoolReadStatus.INVALID, path, note=f"JSON 非法: {exc}")
    try:
        envelope, entries = validate_pool_payload(payload, request.source)
    except PoolContractError as exc:
        evidence = payload if isinstance(payload, dict) else {}
        provenance = evidence.get("read_envelope")
        return PoolReadResult(
            request,
            PoolReadStatus.INVALID,
            path,
            payload=evidence,
            provenance=provenance if isinstance(provenance, dict) else {},
            note=str(exc),
        )
    evidence = dict(
        payload=payload,
        provenance=envelope,
        entries=tuple(entries),
        raw_count=len(entries),
        conclusion_valid=payload["conclusion_valid"],
        selected_conclusion_valid=payload["conclusion_valid"],
        read_started_at=read_started_at,
    )
    stamp = _date(envelope["biz_date"], "biz_date")
    published = _timestamp(envelope["as_of"], "as_of")
    if envelope["file_name"] != path.name:
        return PoolReadResult(
            request, PoolReadStatus.INVALID, path, note="快照文件名与 file_name 不一致", **evidence
        )
    if request.selection == "snapshot" and envelope["snapshot_id"] != request.snapshot_id:
        return PoolReadResult(
            request, PoolReadStatus.INVALID, path, note="快照选择不一致", **evidence
        )
    until = None
    if request.selection == "latest_not_after_as_of":
        validity_days = request.validity_days
        if validity_days is None:
            raise ValueError("季度请求缺少 validity_days")
        until_day = stamp + dt.timedelta(days=validity_days)
        until = until_day.strftime("%Y%m%d")
        date_valid = stamp <= request.biz_date <= until_day
    else:
        date_valid = stamp == request.biz_date
    cutoff = request.as_of if request.as_of is not None else read_started_at
    if not date_valid or stamp > cutoff.astimezone(CN_TZ).date() or published > cutoff:
        return PoolReadResult(
            request,
            PoolReadStatus.STALE,
            path,
            note="业务日期/有效期/发布时间不满足请求",
            valid_until=until,
            **evidence,
        )
    if payload["conclusion_valid"] is False:
        return PoolReadResult(
            request,
            PoolReadStatus.DEGRADED,
            path,
            note="上游没有有效结论；不得撤回或清仓",
            valid_until=until,
            **evidence,
        )
    from my_trader_pkg.intel.pool_universe_provider import (
        code_to_instrument,
        parse_position_cap_pct,
    )

    records = []
    dropped_admitted: list[dict[str, str]] = []
    for entry in entries:
        final = entry.get("final", {})
        if (request.source in FINAL_SOURCES or request.source == "deployed") and (
            final["admitted"] is False
            or (request.source.startswith("horizon_") and final["needs_review"])
        ):
            continue
        code = entry["code"].split(".")[0]
        instrument = code_to_instrument(code)
        if instrument is None:
            # 已准入条目不可路由：剔除原因留痕，不得与「上游没给候选」同形。
            dropped_admitted.append({"code": code, "reason": "code_unroutable"})
            continue
        cap = final.get("position_cap", "")
        # 「未给定仓帽」与「给了坏仓帽」是两件事（ST-N13 裁决：无 position_cap 的
        # 沿用条目仍是有效合同）。缺字段/空串按 None 语义保留，由消费方保守处理；
        # 只有**显式给出却解析不出**的值才算剔除并留痕（审计 20261201 §2.2 CT-3）。
        cap_given = cap is not None and str(cap).strip() != ""
        cap_pct = parse_position_cap_pct(cap) if cap_given else None
        if (
            request.source in {"mt_core", "st_core"}
            and cap_given
            and (cap_pct is None or not math.isfinite(cap_pct))
        ):
            dropped_admitted.append({"code": code, "reason": "position_cap_unparseable"})
            continue
        records.append(
            PoolRecord(
                code,
                instrument,
                final.get("grade"),
                cap if isinstance(cap, str) else "",
                cap_pct,
                request.source,
                stamp.strftime("%Y%m%d"),
            )
        )
    status = PoolReadStatus.VALID_NONEMPTY if records else PoolReadStatus.VALID_EMPTY
    note = ""
    if dropped_admitted:
        reason_counts: dict[str, int] = {}
        for item in dropped_admitted:
            reason_counts[item["reason"]] = reason_counts.get(item["reason"], 0) + 1
        detail = "、".join(f"{reason}={count}" for reason, count in sorted(reason_counts.items()))
        note = f"已准入条目被剔除 {len(dropped_admitted)} 条（{detail}）"
        if not records:
            # 全丢不是「上游有效空结论」：与坏 cap / 不可路由的载荷不可区分时按非法读。
            status = PoolReadStatus.INVALID
            note = f"{note}；无可选记录，不得当作有效空结论"
    return PoolReadResult(
        request,
        status,
        path,
        records=tuple(records),
        selected_count=len(records),
        valid_until=until,
        note=note,
        dropped_admitted=tuple(dropped_admitted),
        **evidence,
    )
