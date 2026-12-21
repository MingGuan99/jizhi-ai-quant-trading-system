"""股票池只读权威：显式来源、业务日、时点/当前视图与七态结果。

native 快照按验证后的发布时间选择，请求缺失、上游无结论和真空分别留痕。
MS/deployed 是明确当前视图，不能声称支持历史 PIT；PIT事实截面保持既有封存权威。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import re
import sqlite3
import time
from collections.abc import Collection
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.pool_read_contract import (
    PoolPublicationWait,
    PoolReadRequest,
    PoolReadResult,
    PoolReadStatus,
    PoolRecord,
    read_pool_snapshot,
)

logger = logging.getLogger("intel.pool_universe_provider")
_CAP_RE = re.compile(r"\s*(\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)\s*%\s*")
_CAP_MAX_PCT = 100.0
VALID_HORIZONS = ("short", "mid", "long")
HORIZON_SOURCES = tuple(f"horizon_{h}" for h in VALID_HORIZONS)
SERIES_K = (1, 2, 3, 4, 5)
SERIES_SOURCES = tuple(f"mc_series_{k}" for k in SERIES_K)
VALID_SOURCES = (
    "high_pool",
    "deployed",
    *HORIZON_SOURCES,
    *SERIES_SOURCES,
    "lt_core",
    "mt_core",
    "ms_core",
    "st_core",
)


def available_sources() -> tuple[str, ...]:
    """菜单沿用发行范围；词汇表包含研究源并不代表已装配。"""
    from my_trader_pkg.common.edition_scope import momentum_confirm_chain_available

    ok, _reason = momentum_confirm_chain_available()
    return (
        VALID_SOURCES
        if ok
        else tuple(source for source in VALID_SOURCES if source not in SERIES_SOURCES)
    )


def parse_position_cap_pct(raw: Any) -> float | None:
    """解析 position_cap 字符串 (如 "15%") → 0.15; 失败返 None.

    空/非法值返 None 而非 0 —— None 语义是「未给定, 由消费方保守处理」,
    0 语义是「禁止开仓」, 两者不可混淆。(迁自 intel/paper_universe, 语义原样)

    严格输入域（审计 20261201 §2.2 CT-3）：
    - bool 不是数值（``True`` 曾被 ``float()`` 读成 1.0 = 100% 仓帽）；
    - 负数与非有限值（nan/inf）一律 None —— 不在解析时剥离符号（``-5%`` 曾读成 0.05）；
    - 百分数文本必须整体匹配 ``<数值>%``，不再从自由文本里搜索数字；指数形态保留，
      容纳生产 ``f"{cap:g}%"`` 会写出的 ``1e-05%`` 这类极小正值；
    - 百分数上限 100%（单票仓帽不可能超过账户资金 100%）。
    """
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
        if not math.isfinite(v) or v < 0.0 or v > _CAP_MAX_PCT:
            return None
        # 数值形态: >1 视为百分数 (15 → 0.15), ≤1 视为比例 (0.15 → 0.15)
        return v / 100.0 if v > 1.0 else v
    match = _CAP_RE.fullmatch(str(raw))
    if match is None:
        return None
    try:
        pct = float(match.group(1))
    except ValueError:
        return None
    if not math.isfinite(pct) or pct < 0.0 or pct > _CAP_MAX_PCT:
        return None
    return pct / 100.0


def code_to_instrument(code: str) -> str | None:
    """A 股代码 → NT instrument_id 字符串 (交易所 venue 形, 如 "600127.SH").

    权威源 = ``adapters.common.code_resolver.resolve_xt_code`` (920 段北交所必须
    先于 9XX→SH; 禁止本模块维护前缀表)。#3821 曾改走 ExchangeResolver, 但 920 段
    与 15x/16x (深 ETF) 路由语义缺失 (920001→SH / 159915→SH 实证), 已改回。
    带点输入 (如 "000002.SZ") 按代码段权威**重路由** —— 后缀不参与判定,
    "600127.BJ" 也会归位 "600127.SH" (代码段是唯一权威; 统一了旧
    strategies/pool_universe 的归一契约与旧 intel/paper_universe 的拒点契约,
    取并集)。解析失败 → None, 调用方跳过并留痕 —— 错路由交易所比不跑更糟。
    """
    code = str(code or "").strip().split(".")[0]
    if not code:
        return None
    try:
        from my_trader_pkg.adapters.common.code_resolver import resolve_xt_code

        resolved = resolve_xt_code(f"{code}.XTQUANT")
    except ValueError:
        logger.warning("code_to_instrument: 交易所解析失败, 跳过 %s", code, exc_info=True)
        return None
    if not resolved or resolved.endswith(".XTQUANT"):
        return None
    return resolved


def _default_data_dir() -> Path:
    from my_trader_pkg.intel.config import IntelConfig

    return IntelConfig.from_env().data_dir


def _published_slot(path: Path) -> Path | None:
    """规范槽或同业务日 ``__rNNN`` 归档槽中已出现的首个发布; 都没有返 None.

    失败形态 (conclusion_valid=False) 永不占规范槽、只写归档槽
    (``pool_snapshot_immutability`` / ``high_pool_conclusion`` 选槽权威),
    只盯规范槽会让降级日必等满窗口 (审计 20261124 RD-13)。
    """
    if path.exists():
        return path
    pattern = re.compile(rf"^{re.escape(path.stem)}__r\d+\.json$")
    archives: list[Path] = []
    try:
        archives = sorted(p for p in path.parent.iterdir() if pattern.fullmatch(p.name))
    except FileNotFoundError:
        logger.debug("池目录不存在, 无归档槽: %s", path.parent)
    return archives[0] if archives else None


def _wait_for_file(path: Path, wait_sec: float, poll_s: float = 10.0) -> bool:
    """有界等待池发布出现 (规范槽或归档槽); 超时返 False (调用方按空池处理).

    只等发布出现、不等 admitted 条目 —— 文件已存在但空池/缺 admitted/降级是生成侧的
    诚实结果, 立即返回, 内容与结论由读取合同另行校验。(吸收
    run_paper_portfolio._wait_for_high_pool_file, 2026-08-24 实测 auction_pipeline
    链尾落盘漂过 09:30 整点 71s。)
    """
    present = _published_slot(path) is not None
    if wait_sec <= 0 or present:
        return present
    deadline = time.monotonic() + wait_sec
    while _published_slot(path) is None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            logger.info("等待 %.0fs 后池文件仍未落盘 (%s), 按空池处理", wait_sec, path.name)
            return False
        time.sleep(min(poll_s, remaining))
    return True


def _source_path(source: str, base: Path, day: _dt.date, series_dir: Path | None) -> Path:
    stamp = day.strftime("%Y%m%d")
    if source == "high_pool":
        return base / "high_pool" / f"high_pool_{stamp}.json"
    if source == "deployed":
        return base / "deployed" / f"deployed_pool_{stamp}.json"
    if source.startswith("horizon_"):
        return base / "horizon_pools" / f"{source.removeprefix('horizon_')}_pool_{stamp}.json"
    if source.startswith("mc_series_"):
        return (
            series_dir if series_dir is not None else base / "series"
        ) / f"series_{source.removeprefix('mc_series_')}_{stamp}.json"
    return base / f"{source.removesuffix('_core')}_pools" / f"{source}_{stamp}.json"


_FILENAME_DAY_RE = re.compile(r"_(\d{8})(?:__r\d+)?\.json$")


def _filename_biz_day(path: Path | None) -> _dt.date | None:
    """坏文件无可信信封时只能按文件名定位业务日；不可辨返 None（调用方按阻断处理）。"""
    match = _FILENAME_DAY_RE.search(path.name) if path is not None else None
    day = None
    if match is not None:
        try:
            stamp = match.group(1)
            day = _dt.date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:]))
        except ValueError:
            logger.warning("池文件名业务日非法, 按不可辨处理: %s", path)
    return day


def _validated_wait_seconds(wait_sec: float) -> float:
    if isinstance(wait_sec, bool) or not isinstance(wait_sec, (int, float)):
        raise TypeError("wait_sec 必须是有限非负数")
    if not math.isfinite(wait_sec) or wait_sec < 0:
        raise ValueError("wait_sec 必须是有限非负数")
    return float(wait_sec)


def wait_for_publication(
    source: str,
    day: _dt.date,
    *,
    wait_sec: float,
    data_dir: Path | None = None,
) -> PoolPublicationWait:
    """实时paper先完成既有有限等待，再由调用方声明真正决策as_of。

    不读取内容，不改变历史cutoff，不为其他源创建等待窗口或替代池。
    """
    from my_trader_pkg.common.tz_utils import now_cn

    PoolReadRequest(source, day, now_cn(), "canonical")
    if source != "high_pool":
        raise ValueError("发布等待仅适用于既有 high_pool 实时窗口")
    wait_sec = _validated_wait_seconds(wait_sec)
    if data_dir is not None and not isinstance(data_dir, Path):
        raise TypeError("data_dir 必须为 Path")
    path = _source_path(
        source, data_dir if data_dir is not None else _default_data_dir(), day, None
    )
    try:
        present = _wait_for_file(path, wait_sec)
        published = _published_slot(path) if present else None
    except OSError as exc:
        return PoolPublicationWait(source, day, path, "unreadable", str(exc))
    if published is None:
        return PoolPublicationWait(source, day, path, "missing")
    return PoolPublicationWait(source, day, published, "present")


def _load_ms_current_view(request: PoolReadRequest, base: Path) -> PoolReadResult:
    """现有双签当前表视图；读取时摘要不是历史版本或运行批次身份。"""
    import hashlib
    import sqlite3
    from dataclasses import replace
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.ms.cli import approved_payload_valid
    from my_trader_pkg.intel.store import read_only_rows

    started = now_cn()
    cfg = replace(IntelConfig.from_env(), data_dir=base)
    path = cfg.db_path

    def result(
        status: PoolReadStatus,
        note: str = "",
        rows: Collection[Any] = (),
        records: Collection[Any] = (),
    ) -> PoolReadResult:
        digest = hashlib.sha256(
            json.dumps(list(rows), ensure_ascii=False, sort_keys=True, allow_nan=False).encode(
                "utf-8"
            )
        ).hexdigest()
        provenance = {
            "asset_class": "equity",
            "venue": "a_share",
            "mode": "unknown",
            "profile": "unknown",
            "lane_id": "ms",
            "strategy_id": "unknown",
            "account_id": "unknown",
            "run_id": "unknown",
            "biz_date": request.biz_date.isoformat(),
            "as_of": "unknown",
            "snapshot_id": "unknown",
            "source_id": "ms_core",
            "schema_version": "pool_read_v1",
            "payload_hash": digest,
            "hash_contract": "live_approval_rows_v1",
            "read_capability": "live_approval_view",
            "identity_status": "blocked_for_execution",
            "as_of_supported": False,
        }
        return PoolReadResult(
            request,
            status,
            path,
            records=tuple(records),
            entries=tuple(rows),
            provenance=provenance,
            raw_count=len(rows),
            selected_count=len(records),
            conclusion_valid=status in {PoolReadStatus.VALID_EMPTY, PoolReadStatus.VALID_NONEMPTY},
            read_started_at=started,
            note=note,
        )

    if request.biz_date != started.date():
        return result(PoolReadStatus.INVALID, "live_approval_view 不支持历史业务日/as_of")
    if cfg.ms_shadow:
        return result(PoolReadStatus.DEGRADED, "ms_core 影子期没有可消费审批结论")
    try:
        path.stat()
        raw_rows = read_only_rows(
            path,
            "SELECT * FROM ms_pool_entries WHERE layer='core' AND exited_at IS NULL "
            "AND substr(entered_at,1,10)<=? AND next_review>=? ORDER BY code",
            (request.biz_date.isoformat(), request.biz_date.isoformat()),
        )
    except FileNotFoundError as exc:
        return result(PoolReadStatus.MISSING, str(exc))
    except (OSError, sqlite3.Error) as exc:
        return result(PoolReadStatus.UNREADABLE, str(exc))
    rows = []
    records = []
    for row in raw_rows:
        try:
            payload = json.loads(row["payload"])
        except (TypeError, json.JSONDecodeError) as exc:
            return result(PoolReadStatus.INVALID, f"审批载荷 JSON 非法: {exc}")
        if not isinstance(payload, dict):
            return result(PoolReadStatus.INVALID, "审批载荷必须是对象")
        try:
            json.dumps(payload, allow_nan=False)
        except (ValueError, TypeError) as exc:
            return result(PoolReadStatus.INVALID, f"审批载荷含不可验证值: {exc}")
        rows.append(dict(row))
        if not approved_payload_valid(payload) or payload["shadow"]:
            continue
        if payload["approved_at"][:10] > request.biz_date.isoformat():
            continue
        cap_raw = payload["position_cap"]
        cap_pct = parse_position_cap_pct(cap_raw)
        cap_limit = {
            "board_leader": cfg.ms_board_single_cap_pct,
            "trend_surge": cfg.ms_trend_single_cap_pct,
        }.get(row["path_type"])
        if (
            cap_pct is None
            or not math.isfinite(cap_pct)
            or cap_limit is None
            or cap_pct > cap_limit / 100.0
        ):
            continue
        code = str(row["code"])
        instrument = code_to_instrument(code)
        if instrument is not None:
            records.append(
                PoolRecord(
                    code,
                    instrument,
                    None,
                    cap_raw,
                    cap_pct,
                    "ms_core",
                    request.biz_date.strftime("%Y%m%d"),
                )
            )
    return result(
        PoolReadStatus.VALID_NONEMPTY if records else PoolReadStatus.VALID_EMPTY,
        rows=rows,
        records=records,
    )


def load_universe(
    source: str,
    day: _dt.date,
    *,
    as_of: _dt.datetime | None,
    selection: str,
    snapshot_id: str | None = None,
    validity_days: int | None = None,
    wait_sec: float = 0.0,
    data_dir: Path | None = None,
    series_dir: Path | None = None,
) -> PoolReadResult:
    """显式快照或当前视图读取；不兼容旧list/None，也不以mtime猜最新。

    无法证明时间身份的坏文件（非法/不可读/消失）：文件名业务日严格早于所选版本与最新发布、
    或严格晚于请求业务日（必然不在本次选择范围）时跳过并留痕
    （``skipped_unverifiable_snapshots``，审计 20261124 RD-04 / 20261201 CT-4）；
    与所选版本同日或更新且仍落在请求日内、业务日不可辨，或没有任何合法候选时
    仍原样返回该坏结果（fail-closed）。
    """
    request = PoolReadRequest(source, day, as_of, selection, snapshot_id, validity_days)
    wait_sec = _validated_wait_seconds(wait_sec)
    for directory in (data_dir, series_dir):
        if directory is not None and not isinstance(directory, Path):
            raise TypeError("目录必须为 Path")
    base = data_dir if data_dir is not None else _default_data_dir()
    if source == "ms_core":
        return _load_ms_current_view(request, base)
    if source in SERIES_SOURCES and series_dir is None and data_dir is None:
        from my_trader_pkg.intel.momentum_confirm.config import McConfig

        series_dir = McConfig.from_env().series_dir
    canonical = _source_path(source, base, day, series_dir)
    if selection == "snapshot":
        if snapshot_id is None or "__v_" not in snapshot_id:
            raise ValueError("snapshot_id 必须声明发布版本")
        path = canonical.with_name(snapshot_id.rsplit("__v_", 1)[0] + ".json")
        return read_pool_snapshot(path, request)
    if selection in {"canonical", "current_view"}:
        return read_pool_snapshot(canonical, request)
    if as_of is None:
        raise ValueError("快照选择必须声明 as_of")
    if source == "high_pool" and wait_sec:
        # 只等待明确请求的主链首发布；其他源不猜任何等待时序。
        try:
            if not _wait_for_file(canonical, wait_sec):
                return PoolReadResult(
                    request, PoolReadStatus.MISSING, canonical, note="有界等待后快照仍缺失"
                )
        except OSError as exc:
            return PoolReadResult(request, PoolReadStatus.UNREADABLE, canonical, note=str(exc))
    if selection == "latest_not_after_as_of":
        # 跨日选择按「池名 + 任意业务日」匹配候选文件。2026-12-03 裁决把该口径从
        # lt_core（季度）扩到 mt_core（月频）后，原先写死的 ``lt_core`` 前缀会让
        # mt_core 一个候选都匹配不到（回落到当日文件 ⇒ MISSING）。这里改为从 canonical
        # 词干剥掉尾部业务日得到池名前缀，两种来源共用同一实现。
        stem = canonical.stem
        prefix = stem[:-9] if len(stem) > 9 and stem[-9] == "_" and stem[-8:].isdigit() else stem
        pattern = re.compile(rf"^{re.escape(prefix)}_(\d{{8}})(?:__r\d+)?\.json$")
    else:
        pattern = re.compile(rf"^{re.escape(canonical.stem)}(?:__r\d+)?\.json$")
    try:
        candidates = sorted(
            path for path in canonical.parent.iterdir() if pattern.fullmatch(path.name)
        )
    except FileNotFoundError:
        return read_pool_snapshot(canonical, request)
    except OSError as exc:
        return PoolReadResult(request, PoolReadStatus.UNREADABLE, canonical, note=str(exc))
    if not candidates:
        return read_pool_snapshot(canonical, request)
    visible = []
    rejected = []
    unverifiable = []
    for path in candidates:
        result = read_pool_snapshot(path, request)
        if result.status in {
            PoolReadStatus.INVALID,
            PoolReadStatus.UNREADABLE,
            PoolReadStatus.MISSING,
        }:
            # 无法证明时间身份：选定版本后再按文件名业务日裁决是否阻断。
            unverifiable.append(result)
            continue
        published = _dt.datetime.fromisoformat(result.provenance["as_of"])
        snapshot_day = _dt.date.fromisoformat(result.provenance["biz_date"])
        if published <= as_of and snapshot_day <= day:
            # 排序键先业务日、再发布时点、再归档序：旧业务日迟发的快照不得抢占新业务日。
            visible.append((snapshot_day, published, result.provenance["snapshot_order"], result))
        else:
            rejected.append(result)
    if not visible:
        if unverifiable:
            # 没有合法候选可选：坏文件可能就是应读版本，不得报缺失或退旧。
            return unverifiable[-1]
        return (
            rejected[-1]
            if rejected
            else PoolReadResult(
                request, PoolReadStatus.MISSING, canonical, note="请求时点前无可验证快照"
            )
        )
    from dataclasses import replace

    # 有有效期内的发布时，迟发的过期快照不参与排序。全过期时仍返回已可见的过期证据。
    ranked = [item for item in visible if item[3].status != PoolReadStatus.STALE] or visible
    latest = max(ranked, key=lambda item: (item[0], item[1], item[2]))[3]
    valid = [item for item in ranked if item[3].usable]
    selected = max(valid, key=lambda item: (item[0], item[1], item[2]))[3] if valid else latest
    if request.validity_days is not None and selected.usable and as_of is not None:
        # 有效期必须在选择阶段真正生效（原先只随 request 传递、无人校验）：跨日选择
        # 会拿到「上一个发布日」的产品，若它已超出有效期，如实降为 STALE，
        # 不把陈旧成员冒充当期（lt_core 120 天 / mt_core 45 天）。
        age_days = (as_of.date() - _dt.date.fromisoformat(selected.provenance["biz_date"])).days
        if age_days > request.validity_days:
            return PoolReadResult(
                request,
                PoolReadStatus.STALE,
                selected.path,
                note=(f"发布超出有效期 validity_days={request.validity_days} age_days={age_days}"),
            )
    floor_day = min(
        _dt.date.fromisoformat(selected.provenance["biz_date"]),
        _dt.date.fromisoformat(latest.provenance["biz_date"]),
    )
    for bad in unverifiable:
        bad_day = _filename_biz_day(bad.path)
        if bad_day is not None and bad_day > day:
            # 业务日晚于请求日的坏文件即使合法也会被 snapshot_day <= day 排除，
            # 不可能是应读版本：按 rejected 留痕，不阻断更早日期的历史/补读（CT-4）。
            continue
        if bad_day is None or bad_day >= floor_day:
            # 与所选版本同日或更新（或业务日不可辨）的坏文件可能就是应读版本：fail-closed。
            return bad
    skipped = tuple(
        {"file_name": bad.path.name, "status": bad.status.value, "note": bad.note}
        for bad in unverifiable
        if bad.path is not None
    )
    for item in skipped:
        logger.warning(
            "跨日读取跳过不可验证文件 %s (%s: %s)：早于所选版本 %s 或晚于请求业务日 %s，"
            "不在本次选择范围",
            item["file_name"],
            item["status"],
            item["note"],
            selected.provenance["snapshot_id"],
            day.isoformat(),
        )
    selected = replace(selected, skipped_unverifiable_snapshots=skipped)
    degraded = tuple(
        item[3].provenance["snapshot_id"]
        for item in visible
        if item[3].status == PoolReadStatus.DEGRADED
    )
    health = {
        "status": latest.status.value,
        "provenance": latest.provenance,
        "conclusion_valid": latest.conclusion_valid,
        "note": latest.note,
        "path": str(latest.path),
        "raw_count": latest.raw_count,
    }
    if latest.status == PoolReadStatus.DEGRADED:
        return replace(
            selected,
            status=PoolReadStatus.DEGRADED,
            conclusion_valid=False,
            note="截至请求时最新发布没有有效结论；保留已有有效版本但禁止据此新增开仓/清仓",
            observed_degraded_snapshot_ids=degraded,
            latest_publication=health,
        )
    return replace(selected, observed_degraded_snapshot_ids=degraded, latest_publication=health)


def get_pool_asof(db_path: Path | str, ts: _dt.datetime) -> list[dict[str, Any]]:
    """采集→回测 as-of 取数（信息采集 SPEC §13.6 契约六）。

    R2-B5 (B5a-F1): 数据源切换为 pool_snapshots 快照链 (time_axis 单权威
    委托) —— 原 pool_entries 活表截面在「出池→冷却期满再入」后对冷却期内
    ts 误判在池 (upsert 再入清空 exited_at, 历史退出事实不可恢复, 前视
    泄漏进历史截面)。无 ≤ts 快照版本 → [] (诚实缺段, 禁回退最新截面)。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.intel.store import read_only_rows
    from my_trader_pkg.intel.time_axis import PoolSnapshotReadError
    from my_trader_pkg.intel.time_axis import get_pool_asof as _snapshot_asof

    # R2-B5 (盲审 P3/P4): 时区统一 CN_TZ (原 astimezone() 随机器时区); 读路径
    # 走只读适配器 (IntelStore 会建库/跑迁移/WAL, 回测读侧不该有写副作用)
    ref = ts.astimezone(CN_TZ) if ts.tzinfo else ts.replace(tzinfo=CN_TZ)

    class _ReadOnlySnapshots:
        """只读封存链适配器（七态契约见 ``pool_read_contract.PoolReadStatus``）。

        2026-10-15（PIT 读取可信性）：本适配器原来把**三类故障**统一折叠成 ``[]``，
        与「该时点确实无截面」在返回值上同形 ⇒ 损坏/被篡改的快照会被消费方读成
        「无截面」而静默放行。现改为：**只有「无 ≤ts 快照」才返回空**，
        读取失败与完整性失败一律抛 :class:`PoolSnapshotReadError`（fail-visible）。
        """

        def __init__(self, path: Path):
            self._path = path

        @staticmethod
        def _unreadable(exc: Exception) -> PoolSnapshotReadError:
            return PoolSnapshotReadError("unreadable", f"池封存截面不可读: {exc}")

        @staticmethod
        def _ledger_failed(exc: Exception) -> PoolSnapshotReadError:
            return PoolSnapshotReadError("ledger_failed", f"池封存台账读取失败: {exc}")

        def snapshot_asofs(self, d: _dt.date) -> list[str]:
            try:
                rows = read_only_rows(
                    self._path,
                    "SELECT as_of FROM snapshot_seals WHERE kind='pool' AND biz_date=? "
                    "AND state='sealed' AND provenance='sealed'",
                    (d.isoformat(),),
                )
            except (OSError, sqlite3.Error, RuntimeError, ValueError) as exc:
                raise self._unreadable(exc) from exc
            return [str(r[0]) for r in rows]

        def snapshot_payloads(self, d: _dt.date, as_of: str = "") -> list[Any]:
            try:
                seals = read_only_rows(
                    self._path,
                    "SELECT row_count,payload_hash FROM snapshot_seals WHERE kind='pool' "
                    "AND biz_date=? AND as_of=? AND state='sealed' AND provenance='sealed'",
                    (d.isoformat(), as_of),
                )
            except (OSError, sqlite3.Error, RuntimeError, ValueError) as exc:
                raise self._ledger_failed(exc) from exc
            # 台账无该 as_of 行 = 确实无该段（诚实缺段，不是故障）→ []
            if not seals:
                return []
            try:
                rows = read_only_rows(
                    self._path,
                    "SELECT payload_json FROM pool_snapshots WHERE snapshot_date=? AND as_of=? "
                    "ORDER BY event_key",
                    (d.isoformat(), as_of),
                )
            except (OSError, sqlite3.Error, RuntimeError, ValueError) as exc:
                raise self._unreadable(exc) from exc
            from my_trader_pkg.intel.store import snapshot_payload_hash

            try:
                payloads = [json.loads(r[0]) for r in rows]
            except (TypeError, json.JSONDecodeError) as exc:
                raise PoolSnapshotReadError(
                    "integrity_failed", f"池快照行非法 JSON: {exc}"
                ) from exc
            if (
                len(payloads) != seals[0]["row_count"]
                or snapshot_payload_hash(payloads) != seals[0]["payload_hash"]
            ):
                # 完整性失败必须上浮：篡改/损坏不得被读成「无截面」
                raise PoolSnapshotReadError(
                    "integrity_failed",
                    "池快照封存数量或摘要不匹配",
                )
            return payloads

    payloads = _snapshot_asof(_ReadOnlySnapshots(Path(db_path)), ref.date(), ts)
    out: list[dict[str, Any]] = []
    for payload in payloads:
        # snapshot_payloads 返回逐 event_key 的行 dict (非 {"entries": [...]} 信封)
        if not isinstance(payload, dict) or not payload.get("code"):
            continue
        out.append(
            {
                "code": str(payload.get("code")),
                "name": str(payload.get("name") or ""),
                "theme_id": payload.get("theme_id"),
                "pool_tag": str(payload.get("pool_tag") or ""),
                "entered_at": str(payload.get("entered_at") or ""),
                "exited_at": payload.get("exited_at"),
            }
        )
    return out


def get_watch_asof(data_dir: Path | str, ts: _dt.datetime) -> dict[str, Any] | None:
    """只取时点之前完成封存的 SQLite 截面；JSON 仅为发布投影。"""
    from my_trader_pkg.intel.store import read_only_rows, read_sealed_watch_payload

    ref = ts.astimezone(CN_TZ) if ts.tzinfo else ts.replace(tzinfo=CN_TZ)
    db = Path(data_dir) / "intel.sqlite"
    if not db.exists():
        return None
    try:
        rows = read_only_rows(
            db,
            "SELECT biz_date,as_of FROM snapshot_seals WHERE kind='watch' "
            "AND state='sealed' AND provenance='sealed' AND biz_date || ' ' || as_of <= ? "
            "ORDER BY biz_date DESC,as_of DESC LIMIT 1",
            (ref.strftime("%Y-%m-%d %H:%M"),),
        )
        if not rows:
            return None
        return read_sealed_watch_payload(
            db, _dt.date.fromisoformat(rows[0]["biz_date"]), rows[0]["as_of"]
        )
    except Exception as exc:
        logger.warning("get_watch_asof: 完成封存不可验证: %s", exc)
        return None


def main(argv: list[str] | None = None) -> int:
    """只读CLI必须声明选择能力，不把今天/最新隐式补齐。"""
    import argparse

    parser = argparse.ArgumentParser(description="统一池显式读取")
    parser.add_argument("--source", choices=available_sources(), required=True)
    parser.add_argument("--date", required=True, help="YYYY-MM-DD业务日")
    parser.add_argument(
        "--selection",
        choices=("as_of", "canonical", "snapshot", "latest_not_after_as_of", "current_view"),
        required=True,
    )
    parser.add_argument("--as-of", help="native快照必须给有时区ISO时间；current_view不允许给")
    parser.add_argument("--snapshot-id")
    parser.add_argument("--validity-days", type=int)
    args = parser.parse_args(argv)
    result = load_universe(
        args.source,
        _dt.date.fromisoformat(args.date),
        as_of=_dt.datetime.fromisoformat(args.as_of) if args.as_of else None,
        selection=args.selection,
        snapshot_id=args.snapshot_id,
        validity_days=args.validity_days,
    )
    print(
        json.dumps(
            {
                "source": result.request.source,
                "status": result.status.value,
                "requested_as_of": result.request.as_of.isoformat()
                if result.request.as_of
                else None,
                "as_of_supported": result.as_of_supported,
                "provenance": result.provenance,
                "read_started_at": result.read_started_at.isoformat()
                if result.read_started_at
                else None,
                "note": result.note,
                "universe": [record.__dict__ for record in result.records],
            },
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if result.usable else 2


if __name__ == "__main__":
    raise SystemExit(main())
