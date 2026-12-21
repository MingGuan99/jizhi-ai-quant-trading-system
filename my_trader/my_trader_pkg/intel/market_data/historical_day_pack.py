"""历史业务日全市场行情输入包（``purpose=backfill``，2026-11-19）。

**为什么需要独立入口**（2026-11-19 现场证据）：

1. 11-17 的当日输入包两次发布失败，``publication-failed.json`` 原文
   「日线引用晚于本业务日，属补录，不能作为当日生产导入身份」——
   次日 00:15 采到的数据被正确判为补录，**当日生产身份必须被拒绝**，
   于是 ``bc_scan`` 从来没有合法输入，BC 11-17 永远空；
2. 11-19 缺 11-18 的盘后快照（``cutoff=2026-11-18`` 的 ``daily-history-run``
   不存在），``universe 11-19`` 回补被 ``UNIVERSE_BACKFILL_DETAIL_MISSING``
   正确拒绝，随后 bc/st 全断；
3. 既有 ``BACKFILL_LANES={"universe"}`` 只封 ``stock_daily/calendar/sector_members/
   instrument_detail``，**不含** ``limit_pool`` / ``index_daily`` / ``financial``，
   因此 ``bc.historical_backfill`` / ``st.historical_backfill`` 拿不到可消费的历史包。

本入口**只补参数给定业务日的全市场事实包**，**不改** bc/st 的语义闸、**不改**
``BACKFILL_LANES``、不写生产 switch、不推进日线水位、不冒充当日导入：

- 全部数据集按业务日从 xtdata 只读重建（``fill_data=False`` 逐点显式）；
  ``limit_pool`` 用日线 OHLC + 涨跌幅档位推导（权威算法仍是
  ``intel.board_series_common``），不等第三方涨停池归档；
- ``stock_daily`` 回看默认 1700 自然日（≈1128 交易日，覆盖 250 交易日动量与
  lt_core 的 726 根 PE 3 年分位 / 1100 根峰窗口），仅历史回补腿使用；盘后日批仍
  22 根/票 + ``deep_window_ref`` 深窗引用。可用 ``--daily-lookback-days`` 显式覆盖；
  该判据是**数据可得性检查**：
  请求窗口早于 xtdata 可取深度时按实际可得数据**降级并留痕**
  （``lookback_actual=<n>`` 交易日 + ``shortfall`` 写进 capture.json/收据/包 scope），
  不因窗口不足整日拒封；
- ``purpose`` 只接受 ``backfill``；业务日必须**早于**真实观测日（同一自然日
  内封当日属生产身份，本入口按同日真实性 fail-closed 拒绝）；
- 缺任一 required 数据集（``stock_daily`` / ``calendar`` / ``sector_members`` /
  ``limit_pool`` / ``index_daily`` / ``financial``）即拒封并给可诊断错误码，
  绝不用空占位、绝不写空包；
- 同日重跑幂等：新包落**新** run 目录，``index.json`` 里该业务日的
  ``purpose=backfill`` 指针被替换并记录被替换身份；``purpose != backfill``
  的同日条目一律拒绝覆盖（``HISTDAY_STABLE_PURPOSE_CONFLICT``）。

产物布局（``--output-root`` 就是本 home，生产缺省
``<state-root>/data/lakehouse/historical-day-pack``）::

    <home>/index.json                     # 逐业务日的当前 backfill 包指针 + 被替换身份
    <home>/runs/<run_id>/pack.json        # MarketInputPack（purpose=backfill）
    <home>/runs/<run_id>/receipt.json     # 封包收据（rows/datasets/sha256/observed_day）
    <home>/runs/<run_id>/stock_daily.json # 各数据集原件（既有 pack schema）

CLI::

    python -m my_trader_pkg.intel.market_data.historical_day_pack \\
        --date YYYYMMDD --purpose backfill --operator <署名> --reason <原因> \\
        --output-root <home> [--daily-lookback-days 500] \\
        [--documents-replay-heartbeat <心跳 JSON>]

**公告/资讯不属本包**：公告是 intel 采集模块的责任，仓库已有 L1/L2 全量回放
（``run_batch --backfill-source <src> --backfill-since/--backfill-until``）把
documents 落在目标日。本入口只用 ``--documents-replay-heartbeat`` 把该次回放的
心跳事实（ok/rc/source_health）绑进收据作证据，**不代采、不伪造条数**。
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import sys
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

if TYPE_CHECKING:
    from .historical_supplement import HistoricalPack

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.lakehouse.daily_history import normalize
from my_trader_pkg.intel.universe_label import afterclose_universe_label
from my_trader_pkg.market.trading_session import is_trading_day_strict

from .business_hash import business_payload_hash
from .daily_aux_inputs import build_daily_aux_inputs, share_capital_checks
from .daily_inputs import _window, _write_new
from .errors import MarketInputError
from .historical_day_capture import (
    DAILY_LOOKBACK_DAYS,
    DOMAIN_SAMPLE_SIZE,
    INSTRUMENT_DETAIL_DOMAIN_RULE,
    capture_market_day,
    parse_day_text,
    validate_daily_lookback_days,
)
from .historical_day_errors import (
    ERR_DATE_NOT_HISTORICAL,
    ERR_DATE_NOT_TRADING,
    ERR_DOCUMENTS_REPLAY_INVALID,
    ERR_INDEX_UNREADABLE,
    ERR_PURPOSE_FORBIDDEN,
    ERR_REQUIRED_DATASET_MISSING,
    ERR_STABLE_PURPOSE_CONFLICT,
    HistoricalDayPackError,
)
from .index_inputs import IndexHistoryUnavailable, build_index_inputs
from .limit_inputs import build_limit_inputs
from .pack import file_sha256
from .producer import build_market_input_pack
from .supplemental_inputs import PROVIDER_PROFILE
from .universe_backfill import _sealed_daily_rows

#: 唯一允许的用途；任何 ``production`` 写入都在入口处拒绝（不靠下游兜）。
PURPOSE_BACKFILL = "backfill"

#: 索引更新的跨进程锁文件名（锁粒度 = ``index.json``，残留无害）。
INDEX_LOCK_NAME = "index.json.lock"

#: 包种类标记：消费侧据此要求数据集齐全，不与「universe 回补包」混淆。
PACK_KIND = "historical_day"

#: 本 home 的目录名（默认落在 ``<state-root>/data/lakehouse/historical-day-pack``）。
PACK_HOME = "historical-day-pack"

#: 必封数据集：缺任一即 fail-closed 拒封；bc_scan 的 required 输入亦由这些组成。
REQUIRED_DATASETS: tuple[str, ...] = (
    "stock_daily",
    "calendar",
    "sector_members",
    "limit_pool",
    "index_daily",
    "financial",
)

#: 尽力封存的数据集：取不到只记缺口，不阻断封包（bc/st 消费侧可回退 live 明细）。
BEST_EFFORT_DATASETS: tuple[str, ...] = ("instrument_detail",)

#: 包/收据里的 PIT 近似（如实披露，不宣称还原当时生产池）。
PIT_APPROXIMATIONS = (
    "name_st_current_approximation",
    "instrument_detail_current_snapshot",
    "delisted_absent",
)

#: 指数历史窗口（与 ``market_data_sync`` 既有口径一致）。
_INDEX_BARS = 274


def _stamp(day: dt.date) -> str:
    return day.strftime("%Y%m%d")


def _aux_checks(name: str, spec: Mapping[str, Any], codes: list[str]) -> dict[str, bool]:
    """辅助数据集的独立核对（与 ``daily_inputs._auxiliary_checks`` 同口径的显式子集）。"""
    rows = spec.get("payload")
    if not isinstance(rows, list) or not rows:
        return {"nonempty_object_rows": False}
    symbols = [row.get("symbol") for row in rows if isinstance(row, Mapping)]
    coverage = spec.get("coverage") or {}
    checks = {
        "nonempty_object_rows": True,
        "unique_official_symbols": len(set(symbols)) == len(symbols) == len(rows),
        "official_scope_exact": set(symbols) == set(codes),
        "truthful_coverage": coverage.get("expected_n") == len(codes)
        and coverage.get("observed_n") == len(rows),
    }
    if name == "instrument_detail":
        checks["instrument_names_present"] = all(
            isinstance(row.get("name"), str) and bool(row.get("name")) for row in rows
        )
        # 股本只能是有限正数或显式缺失；历史日包的股本是观测日当期快照（非 PIT）。
        captured = (spec.get("capability_evidence") or {}).get("metadata_captured_at")
        checks.update(
            share_capital_checks(
                rows,
                coverage,
                business_day=str(spec.get("latest_data_day")),
                captured_day=dt.datetime.fromisoformat(str(captured))
                .astimezone(CN_TZ)
                .date()
                .isoformat(),
            )
        )
    return checks


def _dataset_specs(
    *,
    view: Any,
    xtdata: Any,
    day: dt.date,
    observed_at: dt.datetime,
    run_id: str,
    captures_root: Path,
    capture_meta: dict[str, Any],
    statuses: dict[str, Any],
    progress: Any,
) -> dict[str, dict[str, Any]]:
    """构造 6+1 份数据集 spec；单数据集失败只记 status，由调用方统一 fail-closed。"""
    codes = list(view.codes)
    source_observed_at = observed_at.isoformat()
    capabilities = {
        "source_observed_at": source_observed_at,
        "metadata_captured_at": source_observed_at,
        "producer_run_id": run_id,
        "business_date_source": "official_time_ms_cn_tz",
    }
    specs: dict[str, dict[str, Any]] = {}

    frame, coverage, calendar_rows = _window(
        view,
        day,
        # 历史日包必须带深窗口：长周期动量/资金流因子要 250 交易日以上历史，
        # 不能沿用生产日包的 22 根（旧口径会把 stock_daily 截成 ~22 交易日，
        # 历史重建的动量维恒为空）。窗口起点用捕获请求起点，实际可得深度由
        # ``view.frames`` 决定，短缺口在 capture 的 ``daily_window.shortfall`` 留痕。
        history_bars=-1,
        window_start=parse_day_text(capture_meta["window"]["start"]),
    )
    checks = dict(coverage.pop("checks"))
    normalize(frame, symbols=set(codes), cutoff=day)
    checks["raw_fields_finite_time_and_unique"] = True
    prices = _sealed_daily_rows(frame)
    view.evidence["input_sha256"] = file_sha256_bytes(
        json.dumps(prices, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
    )
    capabilities["source_reference_sha256"] = view.evidence["input_sha256"]
    specs["stock_daily"] = {
        "payload": prices,
        "checks": checks,
        "coverage": coverage,
        "latest_data_day": day.isoformat(),
        "capability_evidence": {
            "capability": "stock_daily",
            "provider_id": PROVIDER_PROFILE["provider_id"],
            "source_kind": PROVIDER_PROFILE["source_kind"],
            "role": "primary",
            **capabilities,
            "business_payload_sha256": business_payload_hash(prices),
            "rows": len(prices),
        },
    }
    specs["calendar"] = {
        "payload": calendar_rows,
        "checks": {
            "official_nonempty": bool(calendar_rows),
            "unique": len({(row["market"], row["date"]) for row in calendar_rows})
            == len(calendar_rows),
            "ends_on_business_day": any(
                row["market"] == "SH" and row["date"] == _stamp(day) for row in calendar_rows
            ),
        },
        "coverage": {"rows": len(calendar_rows), "markets": ["SH", "SZ"]},
        "latest_data_day": day.isoformat(),
        "capability_evidence": {
            "capability": "calendar",
            "provider_id": PROVIDER_PROFILE["provider_id"],
            "source_kind": PROVIDER_PROFILE["source_kind"],
            **capabilities,
            "rows": len(calendar_rows),
        },
    }

    sector_spec = dict(
        build_daily_aux_inputs(view, day, dataset="sector_members", allow_capture_lag=True)[
            "sector_members"
        ]
    )
    sector_spec["checks"] = _aux_checks("sector_members", sector_spec, codes)
    specs["sector_members"] = sector_spec

    try:
        detail_spec = dict(
            build_daily_aux_inputs(view, day, dataset="instrument_detail", allow_capture_lag=True)[
                "instrument_detail"
            ]
        )
        detail_spec["checks"] = _aux_checks("instrument_detail", detail_spec, codes)
        specs["instrument_detail"] = detail_spec
        statuses["instrument_detail"] = {"status": "CAPTURED"}
    except (ValueError, TypeError, KeyError) as exc:
        statuses["instrument_detail"] = {
            "status": "BLOCKED",
            "error": f"{type(exc).__name__}: {exc}",
        }
        progress(f"instrument_detail 缺口（不阻断封包）: {type(exc).__name__}: {exc}")

    # 明细与日线必须同域：两者都从 ``view.codes``（已按 OpenDate 裁剪）取标的，
    # 这里再显式对账行级符号集合，把任何口径漂移（例如明细/日线各自取域）记进
    # capture.json/收据，不靠下游 coverage 分母掩盖。
    detail_spec = specs.get("instrument_detail") or {}
    detail_payload = detail_spec.get("payload")
    if isinstance(detail_payload, list):
        detail_symbols = {str(row.get("symbol")) for row in detail_payload}
        price_symbols = {str(row.get("symbol")) for row in prices}
        mismatch = sorted(detail_symbols ^ price_symbols)
        capture_meta["instrument_detail_domain"] = {
            "domain_rule": INSTRUMENT_DETAIL_DOMAIN_RULE,
            "business_day": day.isoformat(),
            "status": "SEALED",
            # 覆盖率分母口径：分母 = 该业务日应有成员数（裁剪后域），不是今日名册。
            "coverage_denominator": "business_day_members",
            "membership_expected_n": len(codes),
            "official_universe_n": int(capture_meta.get("codes_expected_n") or len(codes)),
            "excluded_new_listing_n": int(capture_meta.get("excluded_new_listing_n") or 0),
            "excluded_delisted_n": int(capture_meta.get("excluded_delisted_n") or 0),
            "instrument_detail_symbols_n": len(detail_symbols),
            "stock_daily_symbols_n": len(price_symbols),
            "domain_mismatch_n": len(mismatch),
            "domain_mismatch_sample": mismatch[:DOMAIN_SAMPLE_SIZE],
        }
    else:
        capture_meta["instrument_detail_domain"] = {
            "domain_rule": INSTRUMENT_DETAIL_DOMAIN_RULE,
            "business_day": day.isoformat(),
            "status": "BLOCKED",
            "domain_mismatch_n": None,
        }

    try:
        specs.update(build_limit_inputs(view, day, historical_available_at=observed_at))
        statuses["limit_pool"] = {"status": "CAPTURED"}
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        statuses["limit_pool"] = {"status": "BLOCKED", "error": f"{type(exc).__name__}: {exc}"}

    try:
        from my_trader_pkg.intel.market_data_sync import _INDEX_SYMBOLS

        specs.update(
            build_index_inputs(
                xtdata,
                day,
                symbols=_INDEX_SYMBOLS,
                provider_profile=PROVIDER_PROFILE,
                observed_at=observed_at,
                calendars=view.calendars,
                bars_per_symbol=_INDEX_BARS,
                historical_available_at=observed_at,
            )
        )
        statuses["index_daily"] = {"status": "CAPTURED"}
    except IndexHistoryUnavailable as exc:
        statuses["index_daily"] = {
            "status": "BLOCKED",
            "error": f"IndexHistoryUnavailable: {exc}",
            "missing_start": exc.start,
            "missing_end": exc.end,
        }
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        statuses["index_daily"] = {"status": "BLOCKED", "error": f"{type(exc).__name__}: {exc}"}

    try:
        specs.update(_financial_specs(xtdata, codes, day, observed_at, captures_root))
        statuses["financial"] = {"status": "CAPTURED"}
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        statuses["financial"] = {"status": "BLOCKED", "error": f"{type(exc).__name__}: {exc}"}

    for name, spec in specs.items():
        spec.setdefault("latest_data_day", day.isoformat())
        spec.setdefault("source_observed_at", source_observed_at)
        spec.setdefault("fill_data", False)
        spec.setdefault("price_basis", "none")
        spec.setdefault("coverage", {"rows": len(spec["payload"]), "expected_n": len(codes)})
        capability = spec.setdefault("capability_evidence", {})
        if isinstance(capability, dict):
            capability.setdefault("capability", name)
            capability.setdefault("source_observed_at", source_observed_at)
    capture_meta["rows"] = {name: len(spec["payload"]) for name, spec in specs.items()}
    return specs


def _financial_specs(
    xtdata: Any, codes: list[str], day: dt.date, observed_at: dt.datetime, captures_root: Path
) -> dict[str, dict[str, Any]]:
    """财务四表：一次拉取原始披露面，再按业务日披露窗口投影（复用既有实现）。"""
    from my_trader_pkg.intel.lt import factors

    from .historical_supplement import (
        capture_financial_raw,
        prepare_financial_projection,
        project_financial_inputs,
    )

    start = day - dt.timedelta(days=factors.days_in_years(4))
    capture = capture_financial_raw(
        xtdata,
        codes,
        start=start,
        end=day,
        output_root=captures_root,
        observed_at=observed_at,
    )
    raw = capture.pop("raw")
    prepared = prepare_financial_projection(raw, codes, start=capture["start"], end=capture["end"])
    del raw
    return project_financial_inputs(
        prepared, day, symbols=codes, capture=capture, observed_at=observed_at
    )


def file_sha256_bytes(raw: bytes) -> str:
    """字节 sha256（与 ``pack.file_sha256`` 同口径，用于内存载荷摘要）。"""
    import hashlib

    return hashlib.sha256(raw).hexdigest()


def _read_documents_replay(path: Path) -> dict[str, Any]:
    """把公告回放心跳绑进收据（只读证据，不代采、不伪造条数）。

    心跳由 ``run_batch._write_heartbeat`` 写，**不含 since/until**；因此这里只
    绑定「哪个批次、ok/rc、message、source_health」，窗口归属由操作者命令行
    与 ``reason`` 留痕（收据同时记 ``requested_business_day`` 供核对）。
    """
    if not path.is_file():
        raise HistoricalDayPackError(ERR_DOCUMENTS_REPLAY_INVALID, f"公告回放心跳不存在: {path}")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HistoricalDayPackError(
            ERR_DOCUMENTS_REPLAY_INVALID, f"公告回放心跳不可读: {exc}"
        ) from exc
    if not isinstance(payload, Mapping):
        raise HistoricalDayPackError(ERR_DOCUMENTS_REPLAY_INVALID, "公告回放心跳不是对象")
    batch = str(payload.get("batch") or "")
    return {
        "status": "REPLAYED" if payload.get("ok") is True else "FAILED",
        "batch": batch,
        "source": batch.removeprefix("backfill_"),
        "ok": payload.get("ok") is True,
        "rc": payload.get("rc"),
        "ts": payload.get("ts"),
        "message": payload.get("message"),
        "source_health": payload.get("source_health") or [],
        "heartbeat": {"path": str(path), "sha256": file_sha256(path)},
    }


def _read_index(home: Path) -> dict[str, Any]:
    path = home / "index.json"
    if not path.is_file():
        return {"schema_version": 1, "days": {}}
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HistoricalDayPackError(
            ERR_INDEX_UNREADABLE, f"历史日包索引不可读，拒绝覆盖: {exc}"
        ) from exc
    if not isinstance(document, Mapping) or not isinstance(document.get("days"), Mapping):
        raise HistoricalDayPackError(ERR_INDEX_UNREADABLE, "历史日包索引不是 {days: {...}} 对象")
    return {"schema_version": 1, "days": dict(document["days"])}


def _update_index(home: Path, entry: dict[str, Any]) -> dict[str, Any]:
    """同日 ``purpose=backfill`` 幂等替换；``production`` 同键一律拒绝。

    读取、合并、原子替换整体在同一跨进程文件锁内（锁粒度 = ``index.json``），
    否则两个写者各自读到旧索引后，后替换者会吞掉先写的已封存业务日。
    取不到锁即拒绝，绝不无锁写索引。
    """
    home.mkdir(parents=True, exist_ok=True)
    stack = contextlib.ExitStack()
    try:
        stack.enter_context(exclusive_file_lock(home / INDEX_LOCK_NAME))
    except OSError as exc:
        stack.close()
        raise HistoricalDayPackError(
            ERR_INDEX_UNREADABLE, f"历史日包索引锁获取失败，拒绝写索引: {exc}"
        ) from exc
    with stack:
        return _update_index_locked(home, entry)


def _update_index_locked(home: Path, entry: dict[str, Any]) -> dict[str, Any]:
    document = _read_index(home)
    days: dict[str, Any] = dict(document["days"])
    previous = days.get(entry["business_day"])
    replaced: dict[str, Any] | None = None
    if isinstance(previous, Mapping):
        if previous.get("purpose") != PURPOSE_BACKFILL:
            raise HistoricalDayPackError(
                ERR_STABLE_PURPOSE_CONFLICT,
                "同日已有非 backfill 身份的包，拒绝覆盖（不把补录包写成生产包）",
                details={
                    "business_day": entry["business_day"],
                    "existing_purpose": previous.get("purpose"),
                },
            )
        replaced = {
            key: previous.get(key)
            for key in ("run_id", "pack_path", "pack_file_sha256", "pack_sha256", "created_at")
        }
    entry = dict(entry)
    entry["replaced"] = replaced
    days[entry["business_day"]] = entry
    document = {
        "schema_version": 1,
        "generated_at": now_cn().isoformat(),
        "days": {day: days[day] for day in sorted(days)},
    }
    atomic_write_json(home / "index.json", document)
    return entry


def seal_historical_day_pack(
    day: dt.date,
    *,
    xtdata: Any,
    home: Path,
    operator: str,
    reason: str,
    purpose: str = PURPOSE_BACKFILL,
    observed_at: dt.datetime | None = None,
    documents_replay_heartbeat: Path | None = None,
    daily_lookback_days: int = DAILY_LOOKBACK_DAYS,
    progress: Any = None,
) -> dict[str, Any]:
    """按业务日从 xtdata 重建全市场输入包；失败即抛 ``HistoricalDayPackError``。"""
    log = progress or (lambda message: None)
    daily_lookback_days = validate_daily_lookback_days(daily_lookback_days)
    operator = str(operator or "").strip()
    reason = str(reason or "").strip()
    if not operator or not reason:
        raise HistoricalDayPackError(
            ERR_PURPOSE_FORBIDDEN, "显式历史日封包必须留痕 --operator 与 --reason"
        )
    if purpose != PURPOSE_BACKFILL:
        raise HistoricalDayPackError(
            ERR_PURPOSE_FORBIDDEN,
            f"历史日包只允许 purpose={PURPOSE_BACKFILL}，收到 {purpose!r}（禁止补录包冒充生产包）",
            details={"purpose": purpose},
        )
    if not is_trading_day_strict(day):
        raise HistoricalDayPackError(
            ERR_DATE_NOT_TRADING, f"{day.isoformat()} 不是真实交易日，无盘后全市场截面"
        )
    observed = observed_at or now_cn()
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise HistoricalDayPackError(ERR_DATE_NOT_HISTORICAL, "观测时点必须带时区")
    observed_day = observed.astimezone(CN_TZ).date()
    if day >= observed_day:
        raise HistoricalDayPackError(
            ERR_DATE_NOT_HISTORICAL,
            f"目标日 {day.isoformat()} 不早于观测日 {observed_day.isoformat()}："
            "同一自然日只走当日生产身份，历史包不得冒充（同日真实性）",
            details={"business_day": day.isoformat(), "observed_day": observed_day.isoformat()},
        )
    home = Path(home)
    if not home.is_absolute():
        raise HistoricalDayPackError(ERR_INDEX_UNREADABLE, "输出根必须是绝对路径")
    # run_id 同时是 collection 文件名的一段；长 run_id + 深状态根会越过
    # MAX_PATH=260（既有 ``_output`` 注释同源约束），故压到 27 字符。
    run_id = f"hd-{_stamp(day)}-{observed.astimezone(CN_TZ):%H%M%S}-{uuid4().hex[:8]}"
    run_dir = home / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    log(f"历史日封包开始: day={day.isoformat()} observed={observed.isoformat()} run={run_id}")
    log(f"日线回看窗口: {daily_lookback_days} 自然日（长周期因子口径）")
    view, capture_meta = capture_market_day(
        xtdata,
        day,
        run_id=run_id,
        observed_at=observed,
        lookback_days=daily_lookback_days,
    )
    shortfall = capture_meta["shortfall"]
    daily_window = capture_meta["daily_window"]
    # 回看判据是**数据可得性**检查：请求窗口早于 xtdata 可取深度时按实际可得数据
    # 降级并留痕（lookback_actual=<n> 交易日），不因窗口不足整日拒封。
    log(
        "日线回看实际: "
        f"lookback_actual={daily_window['lookback_actual_trading_days']} 交易日 "
        f"（请求 {daily_window['requested_lookback_days']} 自然日 / "
        f"实得 {daily_window['lookback_actual_calendar_days']} 自然日，"
        f"降级={daily_window['lookback_degraded']}）"
    )
    if shortfall:
        log(
            "日线窗口短缺口（按实际可得数据降级，不整日拒绝）: "
            f"请求 {shortfall['requested_start']} / 实际 {shortfall['actual_start']} "
            f"（缺 {shortfall['missing_lookback_days']} 自然日，"
            f"可用 {shortfall['available_calendar_days']} 交易日，"
            f"lookback_actual={daily_window['lookback_actual_trading_days']}）"
        )
    statuses: dict[str, Any] = {}
    specs = _dataset_specs(
        view=view,
        xtdata=xtdata,
        day=day,
        observed_at=observed,
        run_id=run_id,
        captures_root=run_dir / "captures",
        capture_meta=capture_meta,
        statuses=statuses,
        progress=log,
    )
    capture_reference = _write_new(
        run_dir / "capture.json",
        {
            "capture_run_id": run_id,
            "business_day": day.isoformat(),
            "purpose": PURPOSE_BACKFILL,
            "operator": operator,
            "reason": reason,
            "source_observed_at": observed.isoformat(),
            "observed_day": observed_day.isoformat(),
            "input_sha256": view.evidence["input_sha256"],
            "provider_profile": dict(PROVIDER_PROFILE),
            "fill_data": False,
            "price_basis": "none",
            **capture_meta,
        },
    )
    as_of = now_cn()
    as_of_text = as_of.isoformat()
    expires_at = (as_of + dt.timedelta(days=365)).isoformat()
    identity = SimpleNamespace(
        business_day=day,
        calendar_sha256=capture_reference["sha256"],
        security_master_sha256=capture_reference["sha256"],
        stock_daily_sha256=view.evidence["input_sha256"],
        path=Path(capture_reference["path"]),
        file_sha256=capture_reference["sha256"],
        historical_available_at=observed.isoformat(),
        source_observed_at=observed.isoformat(),
        expires_at=as_of + dt.timedelta(days=365),
    )
    from .historical_supplement import seal_historical_datasets

    sealed = seal_historical_datasets(
        # 历史上这里传的是手工构造的只读身份面（字段与 HistoricalPack 同名同义），
        # seal_historical_datasets 只按属性读取、不会把它当可变 pack 使用；
        # 真实 HistoricalPack 需要磁盘上的 pack JSON，而本入口正是要产出该 pack。
        cast("HistoricalPack", identity),
        specs,
        output_root=run_dir,
        observed_at=observed,
        statuses=statuses,
        capture_evidence={
            "capture_reference": capture_reference,
            "source_observed_at": observed.isoformat(),
        },
        producer_run_id=run_id,
        as_of=as_of,
        # 采集快照/收据直接落 run 目录（``<run>/snapshots``），不再叠
        # ``supplement-history-<hex>/collection`` 两层：Windows MAX_PATH=260 下
        # 历史日包的 run 名 + 快照名会把路径顶破（门禁长 TEMP 实测 293 字符）。
        collection_root=run_dir,
    )
    datasets: dict[str, Any] = dict(sealed["datasets"])
    missing = [name for name in REQUIRED_DATASETS if name not in datasets]
    if missing:
        raise HistoricalDayPackError(
            ERR_REQUIRED_DATASET_MISSING,
            "历史日包缺少 required 数据集，拒封（不用空占位）: " + ", ".join(missing),
            details={
                "business_day": day.isoformat(),
                "missing": missing,
                "statuses": statuses,
                "sealed": sorted(datasets),
            },
        )
    refs = {
        name: {
            "reference": item["reference"],
            "manifest_ref": item["manifest_ref"],
            "legacy_adapter": "json_rows_v1",
            "coverage": item["coverage"],
            "latest_data_day": day.isoformat(),
            "fill_data": False,
            "price_basis": "none",
            "capability_evidence": item["capability_evidence"],
        }
        for name, item in datasets.items()
    }
    scope = {
        "run_kind": "backfill",
        "execution_blocked": True,
        "promotion_eligible": False,
        "historical_backfill": True,
        "historical_available_at": observed.isoformat(),
        "source_observed_at": observed.isoformat(),
        "observed_day": observed_day.isoformat(),
        "auxiliary_snapshot_cutoff": day.isoformat(),
        "target_cutoff": day.isoformat(),
        "target_biz_date": afterclose_universe_label(day).isoformat(),
        "pack_kind": PACK_KIND,
        "required_datasets": list(REQUIRED_DATASETS),
        "source_reference": capture_reference,
        "snapshot_id": run_id,
        "operator": operator,
        "reason": reason,
        "pit_approximations": list(PIT_APPROXIMATIONS),
        "membership_scope": "official_a_share_universe",
        "capture_window": capture_meta["window"],
        # 2026-11-19 阻断 B：日历深度必须覆盖全部标的 OpenDate（不是固定 375/560
        # 自然日）。实际窗口/请求起点/理由随包固化，消费端与审计可直接核对，
        # 不再出现「包里只有近 375 个交易日 → 早于窗口的 IPO 全判 detail_missing」。
        "calendar_window": capture_meta["calendar_window"],
        # 2026-11-19 扩窗：stock_daily 深度必须覆盖长周期因子（250 交易日动量）。
        # 实际窗口/请求窗口/动量深度/短缺口随包固化（与 calendar_window 同型留痕）。
        "daily_window": capture_meta["daily_window"],
        # 明细域规则/裁剪计数随包固化（纯展示/诊断）：消费端不必解析 capture.json
        # 就能核对 instrument_detail 与 stock_daily 是否同域（同一业务日、同一裁剪规则）。
        "instrument_detail": {
            "domain_rule": capture_meta["instrument_detail_domain"]["domain_rule"],
            "status": capture_meta["instrument_detail_domain"]["status"],
            "domain_mismatch_n": capture_meta["instrument_detail_domain"]["domain_mismatch_n"],
            # 覆盖率分母口径：分母 = 该业务日应有成员数（裁剪后域），今日名册只作对照。
            "coverage_denominator": "business_day_members",
            "membership_expected_n": int(capture_meta.get("membership_expected_n") or 0),
            "official_universe_n": int(capture_meta.get("official_universe_n") or 0),
            "excluded_new_listing_n": capture_meta["excluded_new_listing_n"],
            "excluded_new_listing_sample": capture_meta["excluded_new_listing_sample"],
            "excluded_delisted_n": int(capture_meta.get("excluded_delisted_n") or 0),
            "excluded_delisted_sample": capture_meta.get("excluded_delisted_sample") or [],
        },
    }
    pack = build_market_input_pack(
        pack_metadata={
            "pack_id": run_id,
            "purpose": PURPOSE_BACKFILL,
            "business_day": day.isoformat(),
            "cutoff_id": "afterclose",
            "as_of": as_of_text,
            "created_at": as_of_text,
            "expires_at": expires_at,
            "producer_release": "historical-day-pack-v1",
            "historical_backfill": True,
            "historical_available_at": observed.isoformat(),
            "expected_scope": scope,
        },
        provider_profile=dict(PROVIDER_PROFILE),
        dataset_refs=refs,
        collection_receipts={name: item["collection_receipt"] for name, item in datasets.items()},
    )
    pack_ref = _write_new(run_dir / "pack.json", pack.as_dict())
    rows = {name: len(item["payload"]) for name, item in specs.items() if name in datasets}
    documents = (
        _read_documents_replay(Path(documents_replay_heartbeat))
        if documents_replay_heartbeat is not None
        else {"status": "NOT_PROVIDED"}
    )
    receipt = {
        "status": "SEALED_BACKFILL",
        "business_day": day.isoformat(),
        "purpose": PURPOSE_BACKFILL,
        "pack_kind": PACK_KIND,
        "run_id": run_id,
        "operator": operator,
        "reason": reason,
        "source_observed_at": observed.isoformat(),
        "observed_day": observed_day.isoformat(),
        "historical_available_at": observed.isoformat(),
        "execution_blocked": True,
        "promotion_eligible": False,
        "created_at": as_of_text,
        "expires_at": expires_at,
        "required_datasets": list(REQUIRED_DATASETS),
        "rows": rows,
        "datasets": {
            name: {
                "reference": item["reference"],
                "rows": rows.get(name),
                "coverage": item["coverage"],
                "fill_data": False,
                "price_basis": "none",
            }
            for name, item in datasets.items()
        },
        "gap_datasets": {
            name: value
            for name, value in statuses.items()
            if name not in datasets or value.get("status") == "BLOCKED"
        },
        "capture": {"reference": capture_reference, **capture_meta},
        "calendar_window": capture_meta["calendar_window"],
        "daily_window": capture_meta["daily_window"],
        # 回看口径（收据顶层直读）：请求窗口 vs 实际可得窗口，降级必须留痕。
        "lookback_actual": capture_meta["daily_window"]["lookback_actual_trading_days"],
        "lookback_requested": capture_meta["daily_window"]["requested_lookback_days"],
        "lookback_degraded": capture_meta["daily_window"]["lookback_degraded"],
        "shortfall": capture_meta["shortfall"],
        # 质量原件根随包记录（消费端仍须显式 --quality-root；pack.py 禁止从包推导
        # 存储根，这里只是操作者可见的留痕，不是消费侧默认值）。
        "quality_store": str(sealed.get("quality_store") or ""),
        "pack": {
            "path": pack_ref["path"],
            "file_sha256": pack_ref["sha256"],
            "pack_sha256": pack.pack_sha256,
            "pack_id": run_id,
        },
        "documents_replay": documents,
        "pit_approximations": list(PIT_APPROXIMATIONS),
    }
    receipt_ref = _write_new(run_dir / "receipt.json", receipt)
    entry = _update_index(
        home,
        {
            "business_day": day.isoformat(),
            "purpose": PURPOSE_BACKFILL,
            "pack_kind": PACK_KIND,
            "run_id": run_id,
            "pack_path": pack_ref["path"],
            "pack_file_sha256": pack_ref["sha256"],
            "pack_sha256": pack.pack_sha256,
            "receipt_path": receipt_ref["path"],
            "datasets": sorted(datasets),
            "rows": rows,
            "created_at": as_of_text,
            "observed_day": observed_day.isoformat(),
            "source_observed_at": observed.isoformat(),
            "calendar_window": capture_meta["calendar_window"],
            "daily_window": capture_meta["daily_window"],
            "lookback_actual": capture_meta["daily_window"]["lookback_actual_trading_days"],
            "lookback_degraded": capture_meta["daily_window"]["lookback_degraded"],
        },
    )
    return {**receipt, "receipt": receipt_ref, "replaced": entry["replaced"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="历史业务日全市场行情输入包（purpose=backfill）")
    parser.add_argument("--date", required=True, help="业务日 YYYYMMDD")
    parser.add_argument("--purpose", default=PURPOSE_BACKFILL, help="只允许 backfill")
    parser.add_argument("--operator", required=True, help="操作者署名（留痕）")
    parser.add_argument("--reason", required=True, help="封包原因（留痕）")
    parser.add_argument(
        "--daily-lookback-days",
        type=int,
        default=DAILY_LOOKBACK_DAYS,
        help=(
            "stock_daily 回看自然日数（默认 "
            f"{DAILY_LOOKBACK_DAYS}，覆盖 250 交易日动量；显式覆盖会写进 "
            "capture.json/收据，窗口被截断时记 shortfall）"
        ),
    )
    parser.add_argument("--output-root", type=Path, default=None, help="历史日包 home（绝对路径）")
    parser.add_argument("--state-root", type=Path, default=None, help="状态根（推导 home）")
    parser.add_argument("--documents-replay-heartbeat", type=Path, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        daily_lookback_days = validate_daily_lookback_days(args.daily_lookback_days)
    except HistoricalDayPackError as exc:
        print(
            json.dumps(
                {"status": "BLOCKED", "code": exc.code, "error": str(exc), "details": exc.details},
                ensure_ascii=False,
                allow_nan=False,
                default=str,
            )
        )
        return 2
    try:
        day = dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
    except ValueError:
        parser.error("--date 必须为 YYYYMMDD")
    if args.purpose != PURPOSE_BACKFILL:
        print(
            json.dumps(
                {
                    "status": "BLOCKED",
                    "code": ERR_PURPOSE_FORBIDDEN,
                    "error": "只允许 --purpose backfill",
                },
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    if args.output_root is not None:
        home = args.output_root
    elif args.state_root is not None:
        home = args.state_root.resolve() / "data" / "lakehouse" / PACK_HOME
    else:
        parser.error("必须给 --output-root 或 --state-root")
    if args.dry_run:
        print(
            json.dumps(
                {
                    "dry_run": True,
                    "business_day": day.isoformat(),
                    "purpose": PURPOSE_BACKFILL,
                    "home": str(home),
                    "required_datasets": list(REQUIRED_DATASETS),
                    "trading_day": is_trading_day_strict(day),
                    "daily_lookback_days": daily_lookback_days,
                },
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
            )
        )
        return 0
    # 发行版安装在含中文的路径时，xtdatacenter 读不了连接配置；本入口直连 xtdata，
    # 首次取数前须复用 ``adapters/xtquant`` 的唯一权威修补，否则行情批一律报
    # 「无法连接xtquant服务」（2026-11-19 对照实验实证，同 #10913/#10918）。
    from my_trader_pkg.adapters.xtquant import ensure_xtdata_ini

    ensure_xtdata_ini()
    from my_trader_pkg.intel.market_data_sync import _arm_faulthandler

    import xtquant.xtdata as xtdata

    armed = _arm_faulthandler(3600)
    try:
        result = seal_historical_day_pack(
            day,
            xtdata=xtdata,
            home=home,
            operator=args.operator,
            reason=args.reason,
            documents_replay_heartbeat=args.documents_replay_heartbeat,
            daily_lookback_days=daily_lookback_days,
            progress=lambda message: print(message, flush=True),
        )
    except HistoricalDayPackError as exc:
        print(
            json.dumps(
                {
                    "status": "BLOCKED",
                    "code": exc.code,
                    "error": str(exc),
                    "details": exc.details,
                },
                ensure_ascii=False,
                allow_nan=False,
                default=str,
            )
        )
        return 2
    except (OSError, ValueError, KeyError, TypeError, MarketInputError) as exc:
        print(
            json.dumps(
                {"status": "BLOCKED", "error": f"{type(exc).__name__}: {exc}"},
                ensure_ascii=False,
                allow_nan=False,
                default=str,
            )
        )
        return 2
    finally:
        if armed:
            import faulthandler

            faulthandler.cancel_dump_traceback_later()
    print(
        json.dumps(
            {
                "status": result["status"],
                "business_day": result["business_day"],
                "purpose": result["purpose"],
                "observed_day": result["observed_day"],
                "rows": result["rows"],
                "datasets": sorted(result["datasets"]),
                "daily_window": result["daily_window"],
                "lookback_actual": result["lookback_actual"],
                "lookback_degraded": result["lookback_degraded"],
                "shortfall": result["shortfall"],
                "pack": result["pack"],
                "replaced": result["replaced"],
            },
            ensure_ascii=False,
            allow_nan=False,
            default=str,
        )
    )
    return 0


__all__ = [
    "BEST_EFFORT_DATASETS",
    "HistoricalDayPackError",
    "PACK_HOME",
    "PACK_KIND",
    "PURPOSE_BACKFILL",
    "REQUIRED_DATASETS",
    "main",
    "seal_historical_day_pack",
]


if __name__ == "__main__":
    sys.exit(main())
