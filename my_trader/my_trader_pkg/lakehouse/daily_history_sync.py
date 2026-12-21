"""日线增量捕获：优先复用本地缓存，只对确认尾部/内部缺口标的做一次共同窗口下载。"""

from __future__ import annotations

import bisect
import datetime as dt
import faulthandler
import re
from collections import Counter
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.lakehouse.daily_history import VALUES
from my_trader_pkg.lakehouse.daily_history_job import digest, load, stock_symbols
from my_trader_pkg.lakehouse.daily_history_quality import valid_date
from my_trader_pkg.market.xtdata_bar_dates import normalize_daily_trade_dates

# 官方日线可取历史地板（xtquant_datadir.md：日及以上 1990 全历史）。
HISTORY_FLOOR = dt.date(1990, 1, 1)
# 缺口优先模式回看自然日数：覆盖上次成功水位附近的恢复窗口（只影响读帧，不影响下载起点）。
PLAN_LOOKBACK_DAYS = 31
# 本地读帧批大小，沿用既有 400 口径。
READ_BATCH = 400
# 下载硬限秒数（日线全市场，沿用既有盘后批口径）。
DOWNLOAD_TIMEOUT_S = 1800

# 选择原因：必须落盘可核验，禁止只留在内存。
SELECT_CACHE_COMPLETE = "CACHE_COMPLETE"
SELECT_CACHE_TAIL_COMPLETE_INTERNAL_GAP = "CACHE_TAIL_COMPLETE_INTERNAL_GAP"
SELECT_TAIL_GAP = "TAIL_GAP"
SELECT_UNKNOWN_METADATA = "UNKNOWN_METADATA"
SELECT_UNKNOWN_CALENDAR = "UNKNOWN_CALENDAR"
SELECT_NOT_LISTED = "NOT_LISTED_YET"
SELECT_FULL_HISTORY = "FULL_HISTORY_AUTHORIZED"

# 官方元信息采集口径（official-metadata.json）。v2 起增采当期股本 FloatVolume/TotalVolume；
# 版本号随文件进入固定引用，旧版引用不得按「业务事实一致」静默复用（见
# ``_validate_current_official_inputs``）。
OFFICIAL_METADATA_SCHEMA_VERSION = 2
OFFICIAL_METADATA_IDENTITY_FIELDS = (
    "InstrumentName",
    "PriceTick",
    "OpenDate",
    "ExpireDate",
    "InstrumentStatus",
    "IsTrading",
)


def run_private_stage(
    xtdata: Any, biz_date: dt.date, *, producer_identity: dict[str, str] | None = None
) -> dict[str, Any]:
    """盘后批已持市场锁；显式生产湖仓配置写入，阶段收据先于后续分钟线落盘。"""
    from sqlalchemy.engine import make_url

    from my_trader_pkg.lakehouse.daily_history_job import import_run
    from my_trader_pkg.lakehouse.iceberg_catalog import IcebergCatalogConfig

    cfg = IcebergCatalogConfig.from_config()
    result: dict[str, Any] = {
        "status": "FAILED",
        "biz_date": biz_date.isoformat(),
        "source_code_sha": "UNKNOWN",
        "control_run_id": "UNKNOWN",
        "producer_identity_origin": "UNKNOWN",
    }
    try:
        if (
            not cfg.catalog_uri
            or not cfg.warehouse
            or cfg.namespace != "hx"
            or cfg.name != "hx"
            or cfg.catalog_type != "sql"
        ):
            raise ValueError("盘后日线必须显式配置 hx 湖仓位置，禁止回落代码目录")
        url = make_url(cfg.catalog_uri)
        if url.drivername != "sqlite" or not url.database:
            raise ValueError("盘后日线当前要求既有 SQLite catalog")
        catalog_path = Path(url.database)
        if not catalog_path.is_absolute() or catalog_path.name != "catalog.db":
            raise ValueError("湖仓 catalog 必须为绝对目录下的 catalog.db")
        home = catalog_path.resolve().parent
        if Path(cfg.warehouse).resolve() != home / "warehouse":
            raise ValueError("湖仓 catalog 与 warehouse 配置不属于同一已声明目录")
        state_dir = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
        if not state_dir or not Path(state_dir).is_absolute() or Path(state_dir).resolve() != home:
            raise ValueError("MT_LAKEHOUSE_DAILY_STATE_DIR 必须显式绑定 catalog.db 父目录")
    except (ValueError, TypeError) as exc:
        return {**result, "error": str(exc)}
    try:
        if producer_identity is not None:
            if set(producer_identity) != {"source_code_sha", "control_run_id"}:
                raise ValueError("producer_identity 必须只含 source_code_sha/control_run_id")
            code_sha = producer_identity["source_code_sha"]
            control_run = producer_identity["control_run_id"]
            if (
                not isinstance(code_sha, str)
                or re.fullmatch(r"[0-9a-f]{40}", code_sha) is None
                or not isinstance(control_run, str)
                or re.fullmatch(r"[0-9a-f]{32}", control_run) is None
            ):
                raise ValueError("producer_identity 的 SOURCE SHA 或 CONTROL run 格式无效")
            # 受控身份由 caller 验证；DATA 只记录来源，不猜 git/installation 身份。
            result.update(
                source_code_sha=code_sha,
                control_run_id=control_run,
                producer_identity_origin="CALLER_SUPPLIED",
            )
        run_dir = capture_locked(home, xtdata, end=biz_date)
        # 捕获返回即个股 1d 下载已真实发生；盘后批只有此后才可跳过常规 1d 增量下载。
        result["captured"] = True
        if load(run_dir / "input-manifest.json")["cutoff"] != biz_date.strftime("%Y%m%d"):
            raise ValueError("官方捕获截止日不等于本槽业务日，拒绝冒充当日更新")
        manifest = load(run_dir / "after-frames-manifest.json")
        if not manifest.get("exports"):
            # 无缺口时不造空帧、不触发 import_run；保持唯一写方和水位不变。
            result.update(status="SKIPPED_NO_GAPS", run_id=run_dir.name, rows=0)
            result["selection"] = load(run_dir / "input-manifest.json").get("selection")
            result["capture_manifest"] = str(run_dir / "after-frames-manifest.json")
            stage_path = home / "daily-history-runs" / f"stage-{uuid4().hex}.json"
            result["stage_receipt"] = str(stage_path)
            stage_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_json(stage_path, result, durable=True)
            return result
        receipt = import_run(home, run_dir)
        result.update(
            {
                key: receipt[key]
                for key in (
                    "status",
                    "run_id",
                    "cutoff",
                    "rows",
                    "inserted",
                    "updated",
                    "snapshot_id",
                    "quality_status",
                    "unexplained_calendar_gaps",
                    "receipt",
                    "gap_report",
                    "daily_market_input",
                    "daily_market_sha256",
                    "mode",
                    "selection",
                    "download_window",
                    "degraded",
                )
            }
        )
    except Exception as exc:
        result["error"] = repr(exc)
    stage_path = home / "daily-history-runs" / f"stage-{uuid4().hex}.json"
    result["stage_receipt"] = str(stage_path)
    atomic_write_json(stage_path, result, durable=True)
    return result


def _frame_dates(frame: Any) -> set[dt.date]:
    """本地帧 → 真实交易日集合（UTC 毫秒按 ``Asia/Shanghai`` 归一），不填充、不补日。

    缺 ``time`` 列或坏时间戳即抛 ``DailyBarDateError``：SDK 索引标签按宿主时区
    格式化，美东主机上比北京慢一天，回退索引会让整条池子数据错位一天。
    """
    if frame is None or len(frame) == 0:
        return set()
    return set(normalize_daily_trade_dates(frame, context="daily_history_sync._frame_dates"))


def build_calendar_index(calendars: dict[str, Any]) -> dict[str, list[dt.date] | None]:
    """按市场**只解析一次**官方交易日历；缺失或含非法日期记 None（不猜日历）。

    旧实现每条标的都重解析并全历排序（5000 标的 × ~9000 日），盘后槽位吃不住；
    这里一次建索引，后续按窗口二分切片。
    """
    index: dict[str, list[dt.date] | None] = {}
    for market, payload in calendars.items():
        raw = ((payload or {}).get("dates")) or []
        parsed = [valid_date(value) for value in raw]
        if not parsed or any(day is None for day in parsed):
            index[market] = None
        else:
            index[market] = sorted(day for day in parsed if day is not None)
    return index


def _market_calendar(
    calendar_index: dict[str, list[dt.date] | None], code: str
) -> list[dt.date] | None:
    """按标的后缀市场取已建索引的日历；未知市场即 None。"""
    return calendar_index.get(code.rsplit(".", 1)[-1])


def _expected_days(calendar: list[dt.date], start: dt.date, last: dt.date) -> list[dt.date]:
    """取 [start, last] 窗口内的官方交易日（二分切片，避免每标全历扫描）。"""
    return calendar[bisect.bisect_left(calendar, start) : bisect.bisect_right(calendar, last)]


def assess_symbol(
    code: str,
    *,
    observed: set[dt.date],
    calendar: list[dt.date] | None,
    metadata: dict[str, Any],
    cutoff: dt.date,
    window_start: dt.date,
    previous_universe: set[str] | None = None,
) -> dict[str, Any]:
    """单标的缓存评估：observed / expected / internal_missing / tail_start + 选择原因。

    只统计窗口 max(window_start, 上市日) ~ min(退市日, cutoff) 内的官方交易日；
    窗口外历史不在此证明，由 history_status 明确标 UNKNOWN（禁止伪造完整）。
    """
    detail = metadata.get(code) or {}
    opening = valid_date(detail.get("OpenDate"))
    expiration_raw = str(detail.get("ExpireDate", ""))
    expiration = valid_date(expiration_raw)
    record: dict[str, Any] = {
        "code": code,
        "observed": 0,
        "expected": 0,
        "internal_missing": [],
        "tail_start": None,
        "tail_start_proven": False,
        "missing_dates": [],
        "selection": SELECT_UNKNOWN_METADATA,
        "metadata_status": "OK",
        "metadata_anomalies": [],
        "history_status": "UNKNOWN",
        "history_reason": "UNKNOWN_LISTING_DATE",
    }
    if opening is None or opening < HISTORY_FLOOR:
        # 上市元信息缺失/非法 ⇒ 只记 UNKNOWN，禁止据此把全市场起点回退到 1990。
        record["metadata_status"] = "UNKNOWN_LISTING_DATE"
        record["metadata_anomalies"] = ["UNKNOWN_LISTING_DATE"]
        return record
    if opening > cutoff:
        record.update(
            metadata_status="NOT_LISTED_YET",
            selection=SELECT_NOT_LISTED,
            history_status="UNKNOWN",
            history_reason="LISTED_AFTER_CUTOFF",
        )
        return record
    if calendar is None:
        record.update(
            selection=SELECT_UNKNOWN_CALENDAR,
            history_reason="UNKNOWN_TRADING_CALENDAR",
        )
        return record
    last = cutoff
    if expiration_raw not in ("", "0", "00000000", "99999999"):
        if expiration is None or expiration < opening:
            # 与 audit_table 同口径：非法退市日不采用，只记异常，仍以 cutoff 为界。
            record["metadata_anomalies"] = ["INVALID_EXPIRATION_NOT_USED"]
        else:
            last = min(expiration, cutoff)
    effective_start = max(window_start, opening)
    expected = _expected_days(calendar, effective_start, last)
    observed_in_window = {day for day in observed if effective_start <= day <= last}
    observed_expected = observed_in_window & set(expected)
    missing = [day for day in expected if day not in observed_expected]
    last_observed = max(observed_expected) if observed_expected else None
    if last_observed is None:
        tail_start = missing[0] if missing else None
        internal: list[dt.date] = []
    else:
        tail_days = [day for day in missing if day > last_observed]
        internal = [day for day in missing if day <= last_observed]
        tail_start = tail_days[0] if tail_days else None
    record.update(
        observed=len(observed_expected),
        expected=len(expected),
        internal_missing=[day.strftime("%Y%m%d") for day in internal],
        tail_start=None if tail_start is None else tail_start.strftime("%Y%m%d"),
        tail_start_proven=tail_start is None or last_observed is not None,
        missing_dates=[day.strftime("%Y%m%d") for day in missing],
    )
    if tail_start is not None:
        record["selection"] = SELECT_TAIL_GAP
    elif internal:
        record["selection"] = SELECT_CACHE_TAIL_COMPLETE_INTERNAL_GAP
    else:
        record["selection"] = SELECT_CACHE_COMPLETE
    # 证明范围：上次水位覆盖过的算已导入；新进清单只有上市日落窗口内才可称证明。
    if previous_universe is not None and code in previous_universe:
        record["history_status"] = "PROVEN_BY_WATERMARK"
        record["history_reason"] = "PREVIOUS_RUN_IMPORTED"
    elif previous_universe is not None and opening >= window_start:
        record["history_status"] = "PROVEN_IN_WINDOW"
        record["history_reason"] = "LISTING_INSIDE_WINDOW"
    elif previous_universe is None:
        record["history_reason"] = "PREVIOUS_UNIVERSE_UNKNOWN"
    else:
        # 新股/新进清单且上市早于窗口起点 ⇒ 窗口外历史未证明（超窗记 UNKNOWN）。
        record["history_reason"] = "HISTORY_BEYOND_WINDOW"
    return record


def assess_cache(
    xtdata: Any,
    symbols: list[str],
    *,
    calendars: dict[str, Any],
    metadata: dict[str, Any],
    cutoff: dt.date,
    window_start: dt.date,
    previous_universe: set[str] | None = None,
    on_read_error: Callable[[str | None, Exception], None] | None = None,
    calendar_index: dict[str, list[dt.date] | None] | None = None,
) -> dict[str, dict[str, Any]]:
    """本地缓存评估唯一入口：走 read_local_frames（显式 data_dir + fill_data=False）。

    calendar_index 可由调用方预建并复用（盘后批只解析一次官方日历）。
    """
    from my_trader_pkg.intel import market_data_sync as sync

    index = calendar_index if calendar_index is not None else build_calendar_index(calendars)
    frames = sync.read_local_frames(
        xtdata,
        symbols,
        period="1d",
        start_time=window_start.strftime("%Y%m%d"),
        end_time=cutoff.strftime("%Y%m%d"),
        fields=VALUES,
        batch=READ_BATCH,
        on_read_error=on_read_error,
    )
    return {
        code: assess_symbol(
            code,
            observed=_frame_dates(frames.get(code)),
            calendar=_market_calendar(index, code),
            metadata=metadata,
            cutoff=cutoff,
            window_start=window_start,
            previous_universe=previous_universe,
        )
        for code in symbols
    }


def plan_download(states: dict[str, dict[str, Any]], *, cutoff: dt.date) -> dict[str, Any]:
    """选中明确尾部或内部缺口标的，并给出唯一共同下载窗口。

    窗口解析：SDK 只接受一次共同区间，起点取选中标的真实 tail_start 的最早值；
    内部缺口则取其最早 missing_dates；绝不向下游谎称每个标的拥有自己的 start。
    """
    selected = sorted(
        code
        for code, state in states.items()
        if state["selection"] in {SELECT_TAIL_GAP, SELECT_CACHE_TAIL_COMPLETE_INTERNAL_GAP}
    )
    counts = Counter(state["selection"] for state in states.values())
    window: dict[str, Any] | None = None
    if selected:
        starts: list[dt.date | None] = []
        for code in selected:
            state = states[code]
            start = valid_date(state.get("tail_start"))
            if start is None:
                missing = [valid_date(value) for value in state.get("missing_dates", [])]
                start = min((day for day in missing if day is not None), default=None)
            starts.append(start)
        real_starts = [day for day in starts if day is not None]
        window = {
            "start": min(real_starts).strftime("%Y%m%d"),
            "end": cutoff.strftime("%Y%m%d"),
            "shared": True,
            "symbols": len(selected),
        }
    return {
        "download_symbols": selected,
        "counts": dict(sorted(counts.items())),
        "window": window,
    }


def classify_gaps(
    before: dict[str, dict[str, Any]],
    after: dict[str, dict[str, Any]],
    *,
    cutoff: dt.date,
) -> dict[str, Any]:
    """下载后分账：原有缺日 / 已补日 / 仍缺日 / 内部缺口 / 未证明历史，四类不混淆。"""
    symbols: list[dict[str, Any]] = []
    totals = {
        "pre_existing_missing": 0,
        "filled_by_download": 0,
        "still_missing_after_download": 0,
        "internal_gap_after_download": 0,
        "tail_gap_after_download": 0,
        "unproven_history_codes": 0,
    }
    for code in sorted(after):
        prior = before.get(code) or {}
        current = after[code]
        before_missing = set(prior.get("missing_dates") or [])
        after_missing = set(current.get("missing_dates") or [])
        filled = sorted(before_missing - after_missing)
        still = sorted(after_missing)
        internal = list(current.get("internal_missing") or [])
        unproven = current.get("history_status") == "UNKNOWN"
        tail = current.get("tail_start")
        totals["pre_existing_missing"] += len(before_missing)
        totals["filled_by_download"] += len(filled)
        totals["still_missing_after_download"] += len(still)
        totals["internal_gap_after_download"] += len(internal)
        totals["tail_gap_after_download"] += 1 if tail else 0
        totals["unproven_history_codes"] += 1 if unproven else 0
        if before_missing or after_missing or unproven:
            symbols.append(
                {
                    "code": code,
                    "selection": current["selection"],
                    "pre_existing_missing": sorted(before_missing),
                    "filled_by_download": filled,
                    "still_missing_after_download": still,
                    "internal_gap_after_download": internal,
                    "tail_start": tail,
                    "history_status": current.get("history_status"),
                    "history_reason": current.get("history_reason"),
                }
            )
    return {"cutoff": cutoff.isoformat(), **totals, "symbols": symbols}


def watermark_cutoff(watermark: dict[str, Any]) -> dt.date | None:
    """水位 cutoff 兼容解析：8 位 YYYYMMDD 与 10 位 ISO YYYY-MM-DD 都认。

    生产唯一写方 daily_history_job.import_run 落盘 ISO 形态（cutoff.isoformat()，
    实测 stock-daily-watermark.json 为 "2026-10-29"），历史批次可能仍是 8 位；
    两种都必须可读，非法格式返回 None 由调用方 fail-closed（只改读方、不改写方合同）。
    """
    raw = watermark.get("cutoff")
    parsed = valid_date(raw)
    if parsed is not None:
        return parsed
    if isinstance(raw, str) and len(raw) == 10 and raw[4] == "-" and raw[7] == "-":
        # ISO 形态按位重组为 8 位再走同一严格校验；非法月/日仍返回 None，
        # 不靠异常吞掉失败 —— 解析不出即“未知”，调用方 fail-closed。
        return valid_date(raw[:4] + raw[5:7] + raw[8:])
    return None


def _previous_universe(home: Path, watermark: dict[str, Any]) -> set[str] | None:
    """上次成功批的标的清单；缺失即未知（不回退全市场 1990，只把历史记 UNKNOWN）。"""
    run_id = watermark.get("run_id")
    if not isinstance(run_id, str) or re.fullmatch(r"[0-9A-Za-z._-]+", run_id) is None:
        return None
    path = home / "daily-history-runs" / f"{run_id}-universe.json"
    if not path.exists():
        return None
    symbols_prev: set[str] | None
    try:
        symbols_prev = set(stock_symbols(load(path)))
    except (OSError, ValueError, KeyError, TypeError):
        # 读不到/结构异常 ⇒ 上次清单未知（None），调用方把历史记 UNKNOWN，
        # 绝不回退成“全市场已导入”；不在此处落确定空值。
        symbols_prev = None
    return symbols_prev


def capture_increment(home: Path, *, port: int, full_history: bool = False) -> Path:
    """缺口优先增量：默认只下载确认尾部/内部缺口标的；显式全史模式修复更早缺口。"""
    from my_trader_pkg.intel import market_data_sync as sync
    from my_trader_pkg.intel.config import IntelConfig
    from xtquant import xtdata

    home = home.resolve()
    cfg = IntelConfig.from_env()
    lock = cfg.data_dir / "locks" / "market_data_sync.lock"
    acquired, _ = sync._acquire_sync_lock(lock, wait_max_s=0)
    if not acquired:
        raise RuntimeError("已有活的行情同步；本次拒绝并发下载")
    try:
        xtdata.connect(ip="127.0.0.1", port=port)
        now = dt.datetime.now(CN_TZ)
        end = now.date() if now.time() >= dt.time(15, 30) else now.date() - dt.timedelta(days=1)
        return capture_locked(home, xtdata, end=end, full_history=full_history)
    finally:
        sync._release_sync_lock(lock)


def _market_calendars(xtdata: Any, end: dt.date) -> dict[str, Any]:
    """官方交易日历（含截止日）；任一市场为空即拒绝，不猜节假日。"""
    calendars: dict[str, Any] = {}
    for market in ["SH", "SZ", "BJ"]:
        raw = xtdata.get_trading_dates(market, "19900101", end.strftime("%Y%m%d"), -1)
        dates = sorted(
            {dt.datetime.fromtimestamp(float(t) / 1000, CN_TZ).strftime("%Y%m%d") for t in raw}
        )
        if not dates:
            raise ValueError(f"官方交易日历为空: {market}")
        calendars[market] = {"dates": dates}
    return calendars


def _official_metadata(xtdata: Any, symbols: list[str]) -> dict[str, Any]:
    """逐标的官方元信息（只采所需字段，不把供应方财务 NaN 当行情数值）。

    身份字段原样保留；当期股本只收有限正数，NaN/0/负数/非数值记 ``None``
    （显式缺失，由辅助投影写进 ``metadata_missing``），既不降零，也不让
    ``allow_nan=False`` 的落盘把整份采集打失败。
    """
    from my_trader_pkg.intel.market_data.daily_aux_inputs import (
        SHARE_CAPITAL_FIELDS,
        share_capital_value,
    )

    metadata: dict[str, Any] = {}
    for code in symbols:
        detail = xtdata.get_instrument_detail(code, True)
        if not detail:
            raise ValueError(f"官方元信息为空: {code}")
        metadata[code] = {key: detail.get(key) for key in OFFICIAL_METADATA_IDENTITY_FIELDS}
        metadata[code].update(
            {key: share_capital_value(detail.get(key)) for key in SHARE_CAPITAL_FIELDS}
        )
    return metadata


def _identity_facts(data: dict[str, Any]) -> dict[str, Any]:
    """元信息里决定引用复用的身份事实（标的集合 + 6 个身份字段）；行非对象原样保留以判不一致。"""
    return {
        code: (
            {key: row.get(key) for key in OFFICIAL_METADATA_IDENTITY_FIELDS}
            if isinstance(row, dict)
            else row
        )
        for code, row in data.items()
    }


def _validate_current_official_inputs(
    reference: dict[str, Any],
    universe: dict[str, Any],
    symbols: list[str],
    metadata: dict[str, Any],
    calendar_index: dict[str, list[dt.date] | None],
    *,
    recapture_legacy: bool,
) -> None:
    """旧固定引用可复用的前提是其业务范围仍与本轮官方事实一致。

    ``recapture_legacy``：业务时钟（北京时间）当日仍是截止日时才拒绝旧版（无口径版本）
    引用并重采；跨日重跑沿用旧引用（股本在辅助投影里按显式缺失处理），否则重采引用
    的观测日晚于业务日，按补录口径整份日包被拒。
    """
    previous = load(Path(reference["official_stock_list"]["path"]))
    if not isinstance(previous, dict) or stock_symbols(previous) != symbols:
        raise ValueError("固定引用股票集合与本轮官方范围不一致")
    if previous.get("primary_sector") != universe["primary_sector"] or any(
        stock_symbols({"symbols": previous[key]}) != stock_symbols({"symbols": universe[key]})
        for key in ("primary", "secondary")
    ):
        raise ValueError("固定引用沪深/京市清单与本轮官方范围不一致")
    previous_metadata = load(Path(reference["metadata"]["path"]))
    if not isinstance(previous_metadata, dict):
        raise ValueError("固定引用元信息不是对象")
    version = previous_metadata.get("schema_version")
    if version != OFFICIAL_METADATA_SCHEMA_VERSION and (recapture_legacy or version is not None):
        # 旧版引用缺当期股本字段：当日内重采一次补上；未知版本一律不复用。
        raise ValueError("固定引用元信息采集口径版本过旧，需按本轮字段重采")
    # 复用只比身份字段：当期股本以本业务日首次封存的快照为准（同一业务日更晚的股本
    # 反映业务日之后的送转/解禁，不得让已封存的当日引用失效或被改写）。
    previous_data = previous_metadata.get("data")
    if (
        not isinstance(previous_data, dict)
        or _identity_facts(previous_data) != _identity_facts(metadata)
        or previous_metadata.get("errors")
    ):
        raise ValueError("固定引用元信息与本轮官方业务事实不一致")
    previous_calendars = load(Path(reference["official_calendar"]["path"]))
    if (
        not isinstance(previous_calendars, dict)
        or build_calendar_index(previous_calendars["data"]) != calendar_index
    ):
        raise ValueError("固定引用交易日历与本轮官方业务事实不一致")


def capture_locked(home: Path, xtdata: Any, *, end: dt.date, full_history: bool = False) -> Path:
    """已有市场锁的同步批共用入口：缺口优先，SDK 只做一次共同窗口下载。

    - 缓存充分（窗口内官方交易日全在本地）的标的不进下载集合；
    - 只有「明确尾部或内部缺口 + 上市元信息合法」的标的进入下载集合；
    - 下载窗口 = 选中标的 tail_start/最早内部缺日 ~ 官方 cutoff（单窗口共用）；
    - 隐式增量（full_history=False）无既有水位即 fail-closed，不猜窗口、不回退 1990；
    - full_history=True 保留原授权路径（全标的从 1990 起一次下载）。
    """
    from my_trader_pkg.intel import market_data_sync as sync

    home = home.resolve()
    now = dt.datetime.now(CN_TZ)
    calendars = _market_calendars(xtdata, end)
    # 官方日历每次捕获只解析一次，避免逐标的全历重复解析/排序。
    calendar_index = build_calendar_index(calendars)
    cutoff = valid_date(max(calendars["SH"]["dates"]))
    if cutoff is None:
        raise ValueError("官方截止日无效")
    # 只读所需板块；枚举全表会被无关板块名称的 SDK 解码错误击穿。
    sectors: dict[str, list[str]] = {}
    for sector in ("沪深A股", "京市A股"):
        members = xtdata.get_stock_list_in_sector(sector)
        if not isinstance(members, list) or any(
            not isinstance(code, str) or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", code) is None
            for code in members
        ):
            raise ValueError(f"官方A股板块清单不可用: {sector}")
        sectors[sector] = sorted(set(members))
    primary, secondary = sectors["沪深A股"], sectors["京市A股"]
    if not primary:
        raise ValueError("官方沪深A股清单为空，拒绝生成日线捕获")
    codes = sorted(set(primary) | set(secondary))
    universe = {
        "symbols": codes,
        "primary_sector": "沪深A股",
        "primary": primary,
        "secondary": secondary,
        "captured_at": now.isoformat(),
        "historical_membership": "UNKNOWN",
    }
    symbols = stock_symbols(universe)
    if not symbols:
        raise ValueError("官方A股清单无有效股票，拒绝生成日线捕获")
    metadata = _official_metadata(xtdata, symbols)
    watermark_path = home / "stock-daily-watermark.json"
    watermark: dict[str, Any] | None = load(watermark_path) if watermark_path.exists() else None
    # 候选目录解析失败会把「读不到」当成「没有」⇒ 全市场被判缺口并触发全市场下载；
    # 故必须在评估/下载前显式拒绝（fail-closed），不得把失败当空结论。
    local_dirs = sync._local_read_dirs()
    if not local_dirs:
        raise ValueError(
            "本地数据目录候选解析为空（xtquant 未连接/未配置 XTQUANT_DATA_DIR），"
            "无法证明缓存状态，不推进私有库水位"
        )
    states: dict[str, dict[str, Any]] = {}
    previous_universe: set[str] | None = None
    if full_history:
        mode = "FULL_HISTORY"
        plan_floor = HISTORY_FLOOR
        download_symbols = list(symbols)
        download_window: dict[str, Any] | None = {
            "start": HISTORY_FLOOR.strftime("%Y%m%d"),
            "end": cutoff.strftime("%Y%m%d"),
            "shared": True,
            "symbols": len(download_symbols),
        }
        selection_counts = {SELECT_FULL_HISTORY: len(download_symbols)}
        degraded = {
            "planning_read_errors": 0,
            "metadata_unknown": 0,
            "calendar_unknown": 0,
            "internal_gap_symbols": 0,
            "history_unproven": 0,
            "tail_start_unproven": 0,
        }
    else:
        if watermark is None:
            raise ValueError(
                "隐式增量缺少既有水位 stock-daily-watermark.json，拒绝猜测下载窗口；"
                "确需重建历史请显式使用 --full-history"
            )
        previous_cutoff = watermark_cutoff(watermark)
        if previous_cutoff is None:
            raise ValueError(
                "既有水位 cutoff 无效（支持 YYYYMMDD/YYYY-MM-DD），拒绝在无法复算窗口时下载"
            )
        mode = "GAP_FIRST"
        plan_floor = min(previous_cutoff - dt.timedelta(days=PLAN_LOOKBACK_DAYS), cutoff)
        previous_universe = _previous_universe(home, watermark)
        planning_errors: list[dict[str, str]] = []
        states = assess_cache(
            xtdata,
            symbols,
            calendars=calendars,
            metadata=metadata,
            cutoff=cutoff,
            window_start=plan_floor,
            previous_universe=previous_universe,
            calendar_index=calendar_index,
            on_read_error=lambda directory, error: planning_errors.append(
                {"directory": str(directory), "error": repr(error)}
            ),
        )
        if planning_errors:
            raise ValueError(
                "本地缓存读取失败，不推进私有库水位（无法证明缓存状态时拒绝下载）: "
                + planning_errors[0]["error"]
            )
        plan = plan_download(states, cutoff=cutoff)
        download_symbols = plan["download_symbols"]
        download_window = plan["window"]
        selection_counts = plan["counts"]
        degraded = {
            "planning_read_errors": 0,
            "metadata_unknown": selection_counts.get(SELECT_UNKNOWN_METADATA, 0),
            "calendar_unknown": selection_counts.get(SELECT_UNKNOWN_CALENDAR, 0),
            "internal_gap_symbols": selection_counts.get(
                SELECT_CACHE_TAIL_COMPLETE_INTERNAL_GAP, 0
            ),
            "history_unproven": sum(
                1 for state in states.values() if state["history_status"] == "UNKNOWN"
            ),
            "tail_start_unproven": sum(
                1
                for state in states.values()
                if state["selection"] == SELECT_TAIL_GAP and not state["tail_start_proven"]
            ),
        }
    # SDK 缓存完整只证明无需下载，不能证明湖仓已导入。两种缺口必须分别留痕。
    capture_symbols = list(symbols) if full_history else list(download_symbols)
    target_import = {"status": "FULL_HISTORY", "reason": SELECT_FULL_HISTORY}
    if not full_history:
        target_ready = False
        target_import = {"status": "CATCH_UP", "reason": "TARGET_NOT_IMPORTED_FOR_CUTOFF"}
        if (
            watermark is not None
            and watermark.get("status") == "IMPORTED"
            and previous_cutoff == cutoff
        ):
            run_id = watermark.get("run_id")
            try:
                if not isinstance(run_id, str) or re.fullmatch(r"[0-9A-Za-z._-]+", run_id) is None:
                    raise ValueError("水位缺少合法 run_id")
                receipt_path = home / "daily-history-runs" / f"{run_id}.json"
                receipt = load(receipt_path)
                reference = load(receipt_path.with_name(f"{run_id}-reference.json"))
                if not isinstance(receipt, dict) or not isinstance(reference, dict):
                    raise ValueError("导入收据或固定引用不是对象")
                if any(
                    receipt.get(key) != watermark.get(key)
                    for key in ("run_id", "status", "cutoff", "source_observed_at")
                ):
                    raise ValueError("水位与导入收据不一致")
                if str(receipt.get("snapshot_id")) != reference.get("snapshot_id"):
                    raise ValueError("导入收据与固定引用 snapshot 不一致")
                receipt_ref = reference["import_receipt"]
                if Path(receipt_ref["path"]).resolve() != receipt_path.resolve():
                    raise ValueError("固定引用不属于本轮导入收据")
                # 复用 import_run 发布的固定引用及摘要，不扫描 latest 或另建质量判据。
                for name in (
                    "import_receipt",
                    "table_metadata",
                    "official_stock_list",
                    "metadata",
                    "official_calendar",
                ):
                    item = reference[name]
                    if digest(Path(item["path"])) != item["sha256"]:
                        raise ValueError(f"固定引用摘要冲突: {name}")
                _validate_current_official_inputs(
                    reference,
                    universe,
                    symbols,
                    metadata,
                    calendar_index,
                    recapture_legacy=now.date() == cutoff,
                )
                target_ready = True
                target_import = {"status": "IMPORTED", "reason": "FIXED_REFERENCE_VERIFIED"}
            except (OSError, ValueError, KeyError, TypeError) as exc:
                target_import["reason"] = f"TARGET_REFERENCE_UNAVAILABLE: {exc}"
        if not target_ready:
            capture_symbols = sorted(
                set(download_symbols)
                | {
                    code
                    for code, state in states.items()
                    if state["selection"] == SELECT_CACHE_COMPLETE
                }
            )
    run_dir = home / "daily-captures" / (now.strftime("%Y%m%d-%H%M%S-") + uuid4().hex[:8])
    run_dir.mkdir(parents=True)
    save = lambda name, value: atomic_write_json(run_dir / name, value, durable=True)
    save("official-universe.json", universe)
    save(
        "official-metadata.json",
        {
            "schema_version": OFFICIAL_METADATA_SCHEMA_VERSION,
            "data": metadata,
            "errors": {},
            "captured_at": now.isoformat(),
        },
    )
    save("official-calendars.json", {"data": calendars, "captured_at": now.isoformat()})
    save(
        "input-manifest.json",
        {
            "cutoff": cutoff.strftime("%Y%m%d"),
            "start": plan_floor.strftime("%Y%m%d"),
            "fill_data": False,
            "dividend_type": "none",
            "candidate_dirs": local_dirs,
            "source": "xtquant",
            "mode": mode,
            "capture_run_id": run_dir.name,
            "watermark": None
            if watermark is None
            else {key: watermark.get(key) for key in ("cutoff", "run_id", "status")},
            "selection": {
                "counts": selection_counts,
                "download_symbols": download_symbols,
                "target_import": target_import,
            },
            "download_window": download_window,
            "degraded": degraded,
        },
    )
    save(
        "cache-selection.json",
        {
            "mode": mode,
            "cutoff": cutoff.strftime("%Y%m%d"),
            "window_start": plan_floor.strftime("%Y%m%d"),
            "previous_universe_known": previous_universe is not None,
            "selection": selection_counts,
            "download_window": download_window,
            # 全史授权路径不做缓存评估，故此处允许为空（不伪造评估结果）。
            "symbols": [states[code] for code in symbols if code in states],
        },
    )
    errors: list[dict[str, str]] = []

    def failed(directory: Any, error: Exception) -> None:
        errors.append({"directory": str(directory), "error": repr(error)})

    observed_after: dict[str, set[dt.date]] = {}
    # 捕获含湖仓待补但 SDK 缓存完整的标的；下载仍严格限于源缓存缺口。
    with (run_dir / "timeout.log").open("w", encoding="utf-8") as timeout_log:
        if download_window is not None and download_symbols:
            faulthandler.dump_traceback_later(DOWNLOAD_TIMEOUT_S, exit=True, file=timeout_log)
            try:
                sync.download_symbols(
                    xtdata,
                    download_symbols,
                    period="1d",
                    start=download_window["start"],
                    end=download_window["end"],
                    on_progress=lambda p: print({"stage": "download", **p}, flush=True),
                )
            finally:
                faulthandler.cancel_dump_traceback_later()
        faulthandler.dump_traceback_later(DOWNLOAD_TIMEOUT_S, exit=True, file=timeout_log)
        try:
            exports = []
            import pandas as pd

            # 五年窗口规避 SDK 5000 柱限制。
            for year in range(plan_floor.year, cutoff.year + 1, 5):
                low = max(plan_floor, dt.date(year, 1, 1))
                high = min(cutoff, dt.date(year + 4, 12, 31))
                for i in range(0, len(capture_symbols), READ_BATCH):
                    frames = sync.read_local_frames(
                        xtdata,
                        capture_symbols[i : i + READ_BATCH],
                        period="1d",
                        start_time=low.strftime("%Y%m%d"),
                        end_time=high.strftime("%Y%m%d"),
                        fields=VALUES,
                        batch=READ_BATCH,
                        on_read_error=failed,
                    )
                    parts = []
                    for code, frame in frames.items():
                        # 入库业务日与缺口评估同源：只认 UTC 毫秒 time 归一到
                        # Asia/Shanghai 的交易日，缺 time 即抛错（不回退 SDK 索引）。
                        trade_days = normalize_daily_trade_dates(
                            frame, context=f"daily_history_sync.capture[{code}]"
                        )
                        observed_after.setdefault(code, set()).update(trade_days)
                        frame = frame.copy()
                        frame["stock_code"] = code
                        frame["business_date"] = [day.strftime("%Y%m%d") for day in trade_days]
                        parts.append(frame.reset_index(drop=True))
                    if parts:
                        frame = pd.concat(parts, ignore_index=True)
                        target = run_dir / f"{year}-{i}.parquet"
                        frame.to_parquet(target, index=False)
                        exports.append(
                            {
                                "path": str(target),
                                "sha256": digest(target),
                                "rows": len(frame),
                                "captured_at": dt.datetime.now(CN_TZ).isoformat(),
                            }
                        )
                    print(
                        {
                            "stage": "capture",
                            "year": year,
                            "finished": min(i + READ_BATCH, len(capture_symbols)),
                            "total": len(capture_symbols),
                            "read_errors": len(errors),
                        },
                        flush=True,
                    )
            if mode == "GAP_FIRST":
                after_states = {}
                for code in symbols:
                    if code not in download_symbols:
                        # 未选中的标的没有重新读帧；复用评估前状态，避免“未读取”被误报为空。
                        after_states[code] = states[code]
                        continue
                    after_states[code] = assess_symbol(
                        code,
                        observed=observed_after.get(code, set()),
                        calendar=_market_calendar(calendar_index, code),
                        metadata=metadata,
                        cutoff=cutoff,
                        window_start=plan_floor,
                        previous_universe=previous_universe,
                    )
                gap_report = classify_gaps(states, after_states, cutoff=cutoff)
                save(
                    "after-stock-day-gaps.json",
                    {
                        "fill_data": False,
                        "read_errors": errors,
                        "mode": mode,
                        "window_start": plan_floor.strftime("%Y%m%d"),
                        "window_end": cutoff.strftime("%Y%m%d"),
                        "gap_classification": gap_report,
                    },
                )
            else:
                save(
                    "after-stock-day-gaps.json",
                    {
                        "fill_data": False,
                        "read_errors": errors,
                        "mode": mode,
                        "window_start": plan_floor.strftime("%Y%m%d"),
                        "window_end": cutoff.strftime("%Y%m%d"),
                    },
                )
            save(
                "after-frames-manifest.json",
                {
                    "exports": exports,
                    "component_status": "RETURNED_WITH_ERRORS" if errors else "NORMAL_RETURN",
                    "capture_symbols": capture_symbols,
                    "capture_mode": mode,
                },
            )
            if errors:
                raise ValueError("源目录读取出错，不推进私有库水位")
        finally:
            faulthandler.cancel_dump_traceback_later()
    return run_dir
