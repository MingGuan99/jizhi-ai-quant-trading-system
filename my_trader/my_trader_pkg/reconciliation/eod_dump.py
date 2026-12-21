"""EOD 数据 dump — HFT Engine 收盘前自动拉柜台成交/持仓数据落盘.

本机进程 ``hx-eod-reconcile.service`` 是独立进程,无法直接复用 HFT Engine 主进程
里已经登录的 huaxin client;解决方案:让 HFT Engine 主进程在收盘前/盘前主动
调 ``ec.query_trades`` / ``ec.query_all_positions`` 把柜台数据 dump 到
``logs/eod_*_YYYYMMDD.json``,本机进程 timer 15:10 触发 ``eod_reconcile.py`` 时
通过 ``--counterparty-*`` 参数读这些 dump.

提供的工具函数
--------------
- ``convert_trade_records``    华鑫 FFI 成交记录 → EodReconciler 统一格式
- ``convert_position_records`` 华鑫 FFI 持仓记录 → EodReconciler 统一格式
- ``dump_counterparty_data``   调 query_trades + query_all_positions 落盘到
                               ``logs/eod_counterparty_*_YYYYMMDD.json``
- ``dump_opening_baseline``    调 query_all_positions 经 ``EodReconciler.
                               snapshot_opening_baseline`` 落盘到
                               ``logs/opening_baseline_YYYYMMDD.json``

S-011 修复 (2026-05-24)
-----------------------
之前 ``eod_reconcile.py`` 在 本机进程 路径上 ``counterparty_*`` 全部为 None,
``EodReconciler.generate_report`` 跳过「六、柜台交叉验证」「七、柜台持仓
交叉验证」两节,自动 EOD 对账实际只跑「四、内部一致性」(本地日志和自己比),
从不与券商成交/持仓比对.
"""

from __future__ import annotations

import json
import logging
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.constants import EXCHANGE_FULL_TO_SUFFIX, MARKET_ID_TO_EXCHANGE
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)


# ── 华鑫 direction 字符 → 统一 BUY/SELL ─────────────────────────────────────
# 与 adapters/huaxin/order_events._HUAXIN_DIRECTION_TO_SIDE 同构;复制一份避免
# eod_dump 反向引用 adapters.huaxin 子包(后者 import 巨大、自带 cython 依赖).
_DIRECTION_TO_SIDE: dict[str, str] = {
    "0": "BUY",
    "1": "SELL",
}


def _format_instrument_id(security_id: str, exchange_char: str) -> str:
    """华鑫 (security_id, exchange_char) → ``"600000.SH"`` 形式 instrument_id.

    ``exchange_char`` 是 ASCII 字符 "1"/"2"/"4"(港股通额外有 "3"),由 FFI 解析
    c_uint8 后 ``chr()`` 得到.

    返回空字符串的情况(跳过该记录,不在 dump 里塞坏数据):
      1. ``security_id`` 为空
      2. ``exchange_char`` 未注册到 ``MARKET_ID_TO_EXCHANGE``(常见为 garbage byte)
      3. 对应的 exchange_full 在 ``EXCHANGE_FULL_TO_SUFFIX`` 中没有 suffix
    已知支持的 market_id: "1"→SH / "2"→SZ / "3"→HK / "4"→BJ.
    """
    if not security_id:
        return ""
    exchange_full = MARKET_ID_TO_EXCHANGE.get(exchange_char)
    if not exchange_full:
        return ""
    suffix = EXCHANGE_FULL_TO_SUFFIX.get(exchange_full)
    if not suffix:
        return ""
    return f"{security_id}.{suffix}"


def convert_trade_records(raw_records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """华鑫 FFI 成交查询记录 → ``EodReconciler.set_counterparty_trades`` 期望格式.

    Args:
        raw_records: ``ec.query_trades(symbol="")`` 返回的 list of dict,字段见
            ``adapters/huaxin/ffi_structs.py:_HxTradeReturnC``(direction='0'/'1',
            security_id, exchange_char='1'/'2'/'4', price, volume, trade_id,
            order_sys_id, ts_ns 等).

    Returns:
        统一格式 list of dict,每条含 ``instrument_id`` ``side`` ``price``
        ``quantity`` ``trade_id`` ``order_id`` ``ts_event``(纳秒).
        若 direction 非 0/1(ETF 申购/赎回)或 instrument_id 解析失败,该记录被
        跳过并记一行 debug 日志,不抛.
    """
    out: list[dict[str, Any]] = []
    for rec in raw_records:
        direction = str(rec.get("direction", ""))
        side = _DIRECTION_TO_SIDE.get(direction)
        if side is None:
            logger.debug(
                "convert_trade_records: 跳过 direction=%r(非 BUY/SELL 二级市场成交) trade_id=%r",
                direction,
                rec.get("trade_id"),
            )
            continue
        instrument_id = _format_instrument_id(
            rec.get("security_id", ""),
            str(rec.get("exchange_char", "")),
        )
        if not instrument_id:
            logger.debug(
                "convert_trade_records: 跳过 security_id=%r exchange_char=%r 无法构造 instrument_id",
                rec.get("security_id"),
                rec.get("exchange_char"),
            )
            continue
        out.append(
            {
                "instrument_id": instrument_id,
                "side": side,
                "price": float(rec.get("price", 0.0)),
                "quantity": float(rec.get("volume", 0)),
                "trade_id": str(rec.get("trade_id", "")),
                "order_id": str(rec.get("order_sys_id", "")),
                "ts_event": int(rec.get("ts_ns", 0)),
            }
        )
    return out


def convert_position_records(
    raw_records: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """华鑫 FFI 持仓查询记录 → ``EodReconciler.set_counterparty_positions`` 格式.

    Args:
        raw_records: ``ec.query_all_positions()`` 返回的 list of dict,字段见
            ``adapters/huaxin/ffi_structs.py:_HxPositionC``(security_id,
            exchange_char, current_position, open_pos_cost, today_total_open_volume
            等).

    Returns:
        ``{instrument_id: {long_volume, short_volume, avg_price}}``.
        A 股不允许净空仓,short_volume 固定 0;若有多条同 instrument_id 记录
        (跨股东账号),后续记录覆盖前者并打 warning,提示部署侧排查.
        instrument_id 解析失败的记录被跳过,不抛.
    """
    out: dict[str, dict[str, Any]] = {}
    for rec in raw_records:
        instrument_id = _format_instrument_id(
            rec.get("security_id", ""),
            str(rec.get("exchange_char", "")),
        )
        if not instrument_id:
            logger.debug(
                "convert_position_records: 跳过 security_id=%r exchange_char=%r",
                rec.get("security_id"),
                rec.get("exchange_char"),
            )
            continue
        if instrument_id in out:
            logger.warning(
                "convert_position_records: instrument_id=%s 重复出现,以后入为准 "
                "(可能多股东账号;请确认 deploy 是否按账户拆分 dump 文件)",
                instrument_id,
            )
        current_position = int(rec.get("current_position", 0))
        # avg_price = open_pos_cost / current_position(跨日累计成本均价).
        # 0 仓时柜台一般也返回 0,避免除零.
        open_pos_cost = float(rec.get("open_pos_cost", 0.0))
        avg_price = (open_pos_cost / current_position) if current_position > 0 else 0.0
        out[instrument_id] = {
            "long_volume": max(current_position, 0),
            "short_volume": 0,
            "avg_price": avg_price,
        }
    return out


def _resolve_date_str(date_str: str | None) -> str:
    """返回 ``YYYYMMDD``,默认取 Asia/Shanghai 当日.

    与 EodReconciler.save_report / snapshot_opening_baseline 的命名约定对齐,
    避免 本机进程 在海外服务器上(UTC)生成隔日的 dump 文件而 reconcile 读不到.
    """
    if date_str:
        return date_str
    return now_cn().strftime("%Y%m%d")


def _atomic_write_json(path: Path, payload: Any) -> None:
    """原子写 JSON: 先写 ``.tmp`` 再 rename,避免 reader 读到半截文件.

    eod_reconcile.py 用 ``json.load`` 一次性读,若 dump 进程被 SIGKILL 落了半截
    文件,reconcile 会 ``JSONDecodeError`` 然后 ``sys.exit(2)`` 直接挂.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, allow_nan=False)
    tmp.replace(path)


def _has_unified_counterparty_api(exec_client: Any) -> bool:
    """exec_client 是否提供统一格式柜台查询（xtquant 通道；华鑫走下方 FFI 路径）。

    D14: xtquant ``XtQuantLiveExecClient`` 声明类常量
    ``SUPPORTS_UNIFIED_COUNTERPARTY_QUERY = True`` 并实现 ``query_counterparty_trades`` /
    ``query_counterparty_positions``（已是 EodReconciler 统一格式, instrument_id 归一化
    为 .XTQUANT）; 华鑫 ``HuaxinExecutionClient`` 无此常量 → 走 ``query_trades`` +
    ``convert_trade_records`` FFI 路径。

    用**字面 True 类常量 + `is True`**而非 ``callable(getattr(...))`` 检测方法存在:
    ``AsyncMock`` / ``MagicMock`` 会把任意属性自动伪造成可调用对象（既有
    ``test_eod_dump.py`` 用 ``AsyncMock`` 当华鑫 client）, ``callable(getattr(...))`` 对其
    恒 True → 误把华鑫路由到 xtquant; 而 Mock 属性 ``is True`` 恒 False, 检测稳健。
    """
    return getattr(exec_client, "SUPPORTS_UNIFIED_COUNTERPARTY_QUERY", False) is True


async def _dump_unified_counterparty_data(
    exec_client: Any,
    log_dir: Path,
    ds: str,
    timeout: float,
) -> tuple[str | None, str | None]:
    """XT 统一查询按侧发布完整快照；原元数据先标未知，成功后绑定数据摘要。"""
    import hashlib

    paths: list[str | None] = []
    for kind in ("trades", "positions"):
        path = log_dir / f"eod_counterparty_{kind}_{ds}.json"
        meta_path = path.with_suffix(".meta.json")
        meta = {
            "date": ds,
            "snapshot_ts_iso": now_cn().isoformat(),
            "source": f"xtquant.query_counterparty_{kind}",
            "query_status": "UNKNOWN",
            "data_sha256": None,
            "query_error": "capture_not_confirmed",
        }
        try:
            # 首写失败绝不查询；旧 SUCCESS 可能仍在，只能代表其原捕获快照。
            _atomic_write_json(meta_path, meta)
            query = getattr(exec_client, f"query_counterparty_{kind}")
            payload = await query(timeout=timeout)
            # 与 _atomic_write_json 的文本模式编码完全一致（Windows 包括 CRLF）。
            data = json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False)
            import os

            published = data.replace("\n", os.linesep).encode("utf-8")
            _atomic_write_json(path, payload)
            committed = {
                **meta,
                "query_status": "SUCCESS",
                "data_sha256": hashlib.sha256(published).hexdigest(),
                "query_error": None,
                "raw_count": len(payload),
                kind: payload,
            }
            _atomic_write_json(meta_path, committed)
            paths.append(str(path))
            logger.info("EOD counterparty %s 已 dump (xtquant): %s", kind, path)
        except Exception as exc:
            # 初始 UNKNOWN 已发布时保留该拒读状态；不得用旧数据补本次失败。
            paths.append(None)
            logger.error("EOD counterparty %s dump 失败 (xtquant): %s", kind, exc, exc_info=True)
    return paths[0], paths[1]


async def dump_counterparty_data(
    exec_client: Any,
    log_dir: Path | str,
    *,
    date_str: str | None = None,
    timeout: float = 15.0,
) -> tuple[str | None, str | None]:
    """收盘后调 ``query_trades`` + ``query_all_positions`` 并 dump 到 JSON.

    Args:
        exec_client: HuaxinExecutionClient(必须 ``is_connected`` 且 trader 已附加)
        log_dir: dump 输出目录(通常 ``my_trader/logs``)
        date_str: ``YYYYMMDD``,默认 Asia/Shanghai 当日
        timeout: 每次 query 单次超时

    Returns:
        ``(trades_path, positions_path)``,失败的那一侧返回 None.
        失败仅 logger.error,不抛,让收盘流程继续——dump 文件缺失会导致 reconcile
        跳过对应章节(行为不变),但**不能**反过来把 HFT Engine 关停流程搞挂.
    """
    log_dir = Path(log_dir)
    ds = _resolve_date_str(date_str)

    # D14: xtquant 通道经统一格式查询 dump（华鑫走下方 FFI 路径）。
    if _has_unified_counterparty_api(exec_client):
        return await _dump_unified_counterparty_data(exec_client, log_dir, ds, timeout)

    trades_path: str | None = None
    positions_path: str | None = None

    # ── 成交 ───────────────────────────────────────────────────────────────
    try:
        raw_trades = await exec_client.query_trades(symbol="", timeout=timeout)
        converted = convert_trade_records(raw_trades)
        payload = {
            "date": ds,
            "snapshot_ts_iso": now_cn().isoformat(),
            "source": "ec.query_trades",
            "raw_count": len(raw_trades),
            "trades": converted,
        }
        path = log_dir / f"eod_counterparty_trades_{ds}.json"
        _atomic_write_json(path, payload["trades"])
        # 同时写一份带元信息的 .meta.json 便于排障,但 reconcile 只读 trades 数组.
        _atomic_write_json(path.with_suffix(".meta.json"), payload)
        trades_path = str(path)
        logger.info(
            "EOD counterparty trades 已 dump: %s (raw=%d 转换后=%d)",
            path,
            len(raw_trades),
            len(converted),
        )
    except Exception as e:
        logger.error("EOD counterparty trades dump 失败: %s", e, exc_info=True)

    # ── 持仓 ───────────────────────────────────────────────────────────────
    try:
        raw_positions = await exec_client.query_all_positions(timeout=timeout)
        converted_pos = convert_position_records(raw_positions)
        path = log_dir / f"eod_counterparty_positions_{ds}.json"
        _atomic_write_json(path, converted_pos)
        meta = {
            "date": ds,
            "snapshot_ts_iso": now_cn().isoformat(),
            "source": "ec.query_all_positions",
            "raw_count": len(raw_positions),
            "positions": converted_pos,
        }
        _atomic_write_json(path.with_suffix(".meta.json"), meta)
        positions_path = str(path)
        logger.info(
            "EOD counterparty positions 已 dump: %s (raw=%d 转换后=%d)",
            path,
            len(raw_positions),
            len(converted_pos),
        )
    except Exception as e:
        logger.error("EOD counterparty positions dump 失败: %s", e, exc_info=True)

    return trades_path, positions_path


def dump_counterparty_asset(
    log_dir: Path | str,
    *,
    date_str: str | None = None,
) -> str | None:
    """BUG-XTA-106 (XTA round1 审计 2026-08-19): 收盘窗口 dump 柜台资产到 JSON.

    经 ``adapters.common.fund_query`` 全局单源（xtquant/华鑫通道 provider 均实现
    ``query_fund_balance``）取柜台真值，写 ``eod_counterparty_asset_YYYYMMDD.json``
    供 ``tools/eod_reconcile.py`` 自动发现注入 ``set_counterparty_asset``（此前
    生产零调用，EOD 资产对账恒跳过、可用/冻结资金从未对账）。

    字段键对齐 ``EodReconciler._add_asset_check`` 的读取口径（``cash`` 行），
    不走 ``query_investor`` 的 ``available_fund`` 键（BUG-XTA-303 映射坑）。

    Returns:
        成功写入的文件路径; provider 未注入/不可用或返回 timestamp=0（底层
        不可用契约）时返回 None —— 文件缺失侧 reconcile 跳过资产节（行为
        与 trades/positions dump 一致），不产生假对账红。
    """
    log_dir = Path(log_dir)
    ds = _resolve_date_str(date_str)
    try:
        from my_trader_pkg.adapters.common.fund_query import get_fund_query_provider

        provider = get_fund_query_provider()
        if provider is None or not getattr(provider, "is_available", False):
            logger.warning(
                "EOD counterparty asset dump 跳过: FundQueryProvider 不可用 (%s)",
                type(provider).__name__ if provider is not None else "None",
            )
            return None
        balance = provider.query_fund_balance()
        if getattr(balance, "timestamp", 0) <= 0:
            logger.warning(
                "EOD counterparty asset dump 跳过: provider 返回 timestamp=0（底层不可用）"
            )
            return None
        # P1-21（2026-10-18）：假值默认收敛为「默认 None + ``or 0.0`` 显式兜底」，
        # 缺失/None → 0.0 与历史逐字节等价；资金字段 None 不穿透到 EOD 落盘。
        payload = {
            "total_asset": float(getattr(balance, "total_asset", None) or 0.0),
            "cash": float(getattr(balance, "available_fund", None) or 0.0),
            "frozen_cash": float(getattr(balance, "frozen_fund", None) or 0.0),
            "market_value": float(getattr(balance, "market_value", None) or 0.0),
            "profit": float(getattr(balance, "total_pnl", None) or 0.0),
            "snapshot_ts_iso": now_cn().isoformat(),
            "source": f"fund_query.{type(provider).__name__}",
        }
        path = log_dir / f"eod_counterparty_asset_{ds}.json"
        _atomic_write_json(path, payload)
        logger.info(
            "EOD counterparty asset 已 dump: %s (total_asset=%.2f)", path, payload["total_asset"]
        )
        return str(path)
    except Exception as e:
        logger.error("EOD counterparty asset dump 失败: %s", e, exc_info=True)
        return None


def _valid_nav(value: Any) -> float | None:
    """NAV 值域校验 (24h 审计 20260825): 拒 bool (int 子类) 与非有限值.

    昨日 NAV 是 ``total_pnl = 今日 NAV − 昨日 NAV`` 的基准输入; 基准被
    NaN/bool 污染后 total_pnl 恒为 NaN/量级错乱, 与柜台 equity 差永假红。
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    f = float(value)
    return f if math.isfinite(f) else None


def _prev_trade_date_nav(log_dir: Path, ds: str) -> float | None:
    """回溯至多 10 个自然日, 找最近一次 eod_local_nav_pnl dump 的 nav.

    周末/节假日无文件自动回溯 (EOD 对账本就不在非交易日产出 dump);
    10 日无历史视为新账户/新装 (无昨权益基准), 返回 None。
    """
    cur = datetime.strptime(ds, "%Y%m%d").replace(tzinfo=CN_TZ)
    for _ in range(10):
        cur -= timedelta(days=1)
        prev_ds = cur.strftime("%Y%m%d")
        path = log_dir / f"eod_local_nav_pnl_{prev_ds}.json"
        if not path.exists():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            nav = _valid_nav(data.get("nav"))
            if nav is not None:
                return nav
            logger.warning("历史 NAV dump 值域非法 (bool/非有限), 跳过该日: %s", path)
        except Exception as e:
            logger.warning("读取历史 NAV dump 失败: %s (%s)", path, e)
            continue
    return None


def dump_counterparty_pnl(
    log_dir: Path | str,
    *,
    date_str: str | None = None,
    nav: float | None = None,
) -> str | None:
    """DQ-XTA-12 (XTA round1 审计裁决 2026-08-19): 收盘窗口 dump 柜台侧当日盈亏.

    口径裁决 (方案 §7.1-③): 当日盈亏**自算为主** ——
    pnl_daily = 今日 equity_total − 昨日 EOD equity_total − 当日净入金;
    净入金暂按 0 假设 (银证转账流水探测未接, 有出入金的交易日须人工核对,
    payload assumption 字段留痕)。柜台字段仅对照: ``float_pnl`` 取自
    provider canonical 快照 (XtPosition.float_profit 汇总), 柜台若提供
    XtAsset.profit 落入 ``profit_raw`` 对照槽 (pending-empirical 双轨标定)。

    写 ``eod_counterparty_pnl_YYYYMMDD.json`` 供 eod_reconcile.py 自动发现
    注入 ``set_counterparty_pnl``; 无昨日 NAV 基准时返回 None —— 文件缺失
    reconcile 跳过盈亏节 (S-011: 柜台未注入不做对账, 防恒假红)。
    """
    log_dir = Path(log_dir)
    ds = _resolve_date_str(date_str)
    try:
        from my_trader_pkg.adapters.common.fund_query import get_fund_query_provider

        provider = get_fund_query_provider()
        if provider is None or not getattr(provider, "is_available", False):
            logger.warning(
                "EOD counterparty pnl dump 跳过: FundQueryProvider 不可用 (%s)",
                type(provider).__name__ if provider is not None else "None",
            )
            return None
        snap = provider.query_canonical() if hasattr(provider, "query_canonical") else None
        if snap is None or snap.as_of_ns <= 0:
            logger.warning("EOD counterparty pnl dump 跳过: canonical 快照无数据")
            return None

        today_nav = nav
        if today_nav is None:
            try:
                from my_trader_pkg.position.portfolio_access import PortfolioAccess

                today_nav = PortfolioAccess.get_instance().get_total_equity()
            except Exception:
                today_nav = None
        if today_nav is None:
            logger.warning("EOD counterparty pnl dump 跳过: 今日 NAV 不可得")
            return None

        yesterday_nav = _prev_trade_date_nav(log_dir, ds)
        if yesterday_nav is None:
            logger.info("EOD counterparty pnl dump 跳过: 无昨日 NAV 快照 (自算基准缺失, 首日/新装)")
            return None

        pnl_daily_derived = float(today_nav) - yesterday_nav
        float_pnl = snap.pnl_float
        payload = {
            "date": ds,
            "close_pnl": round(pnl_daily_derived - float_pnl, 4),
            "float_pnl": round(float_pnl, 4),
            "total_pnl": round(pnl_daily_derived, 4),
            "equity_today": round(float(today_nav), 4),
            "equity_yesterday": round(yesterday_nav, 4),
            "profit_raw": snap.pnl_daily,
            "derived": True,
            "assumption": "当日净入金按 0 假设 (出入金流水探测未接)",
            "snapshot_ts_iso": datetime.now(tz=UTC).isoformat(),
            "source": f"fund_query.{type(provider).__name__}",
        }
        path = log_dir / f"eod_counterparty_pnl_{ds}.json"
        _atomic_write_json(path, payload)
        logger.info(
            "EOD counterparty pnl 已 dump: %s (pnl_daily=%.2f, float_pnl=%.2f)",
            path,
            pnl_daily_derived,
            float_pnl,
        )
        return str(path)
    except Exception as e:
        logger.error("EOD counterparty pnl dump 失败: %s", e, exc_info=True)
        return None


async def dump_opening_baseline(
    exec_client: Any,
    log_dir: Path | str | None = None,
    *,
    date_str: str | None = None,
    timeout: float = 15.0,
) -> str | None:
    """盘前调 ``query_all_positions`` 并经 ``EodReconciler.snapshot_opening_baseline``
    落盘到 ``logs/opening_baseline_YYYYMMDD.json``.

    复用 ``EodReconciler.snapshot_opening_baseline`` 让 dump 与 reconcile 用同一
    份 schema(``positions`` 内层带 ``avg_price`` 等),避免另起一个口径分支.
    ``log_dir`` 仅做参数兼容;实际落盘路径由 ``_OPENING_BASELINE_DIR``(走
    ConfigManager 的 ``eod.baseline_dir``)决定——和 ``load_opening_baseline``
    读路径严格一致.

    Returns:
        baseline 文件路径,失败返回 None.失败仅 logger.error 不抛.
    """
    ds = _resolve_date_str(date_str)
    # 仅用于日志,实际落盘走 EodReconciler 内部约定.
    _ = log_dir

    # D14: xtquant 通道用统一格式持仓查询作开盘基线（华鑫走下方 FFI 路径）。
    if _has_unified_counterparty_api(exec_client):
        try:
            from my_trader_pkg.reconciliation.eod_reconciliation import (
                EodReconciler,
                get_daily_journal,
            )

            converted = await exec_client.query_counterparty_positions(timeout=timeout)
            reconciler = EodReconciler(get_daily_journal())
            path = reconciler.snapshot_opening_baseline(converted, date_str=ds)
            if path is None:
                logger.error("opening_baseline snapshot 落盘失败 (xtquant, IO 错误)")
                return None
            logger.info("opening_baseline 已 dump (xtquant): %s (转换后=%d)", path, len(converted))
            return path
        except Exception as e:
            logger.error("opening_baseline dump 失败 (xtquant): %s", e, exc_info=True)
            return None

    try:
        from my_trader_pkg.reconciliation.eod_reconciliation import EodReconciler, get_daily_journal

        raw_positions = await exec_client.query_all_positions(timeout=timeout)
        converted = convert_position_records(raw_positions)
        reconciler = EodReconciler(get_daily_journal())
        path = reconciler.snapshot_opening_baseline(converted, date_str=ds)
        if path is None:
            logger.error("opening_baseline snapshot 落盘失败(IO 错误,详见上一行日志)")
            return None
        logger.info(
            "opening_baseline 已 dump: %s (raw=%d 转换后=%d)",
            path,
            len(raw_positions),
            len(converted),
        )
        return path
    except Exception as e:
        logger.error("opening_baseline dump 失败: %s", e, exc_info=True)
        return None


async def dump_local_nav_pnl(
    log_dir: Path | str,
    *,
    date_str: str | None = None,
) -> tuple[float | None, float | None]:
    """收盘后读取本地 NAV 与当日盈亏并 dump 到 JSON 供 EOD 对账使用.

    由 HFT Engine 主进程收盘窗口调用 (``eod_dump_loop``)；
    ``EodReconciler.generate_report`` 的对账报告 C-4 §1 (资产总值) 与 §6 (当日盈亏)
    之前因本地 NAV/PnL 未注入而跳过对账，现在通过本 dump + ``eod_reconcile.py
    --local-nav-pnl`` 在生产接线。

    NAV 来源: ``PortfolioAccess.get_total_equity()`` (现金 + 持仓市值，经 MDV 取价)。
    当日盈亏与柜台 ``dump_counterparty_pnl`` 对齐：今日 NAV − 昨日
    ``eod_local_nav_pnl`` NAV（无昨日基准则 ``total_pnl=None``，对账跳过，
    防用 NT 累计 realized+unrealized 与柜台当日 equity 差恒假红）。
    realized/unrealized 仍写入 payload 供展示，不充当 ``total_pnl``。

    Returns:
        ``(nav, total_pnl)``，失败时对应项为 None。
    """
    log_dir = Path(log_dir)
    ds = _resolve_date_str(date_str)
    nav: float | None = None
    realized: float | None = None
    unrealized: float | None = None

    # ── NAV ──
    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        nav = pa.get_total_equity()
        if nav is None:
            logger.warning(
                "EOD local NAV: PortfolioAccess total_equity 为 None "
                "(资金/持仓未就绪或 MDV 不可用)，跳过 NAV dump"
            )
        else:
            # 写侧值域闸 (24h 审计 20260825): 脏 NAV 落盘会毒化明日
            # total_pnl 基准 (NaN 会原样写进 JSON), 拒收写 None
            valid_nav = _valid_nav(nav)
            if valid_nav is None:
                logger.warning("EOD local NAV 值域非法 (bool/非有限): %r, 视为缺失", nav)
                nav = None
    except Exception as e:
        logger.error("EOD local NAV 读取出错: %s", e, exc_info=True)

    # ── PnL (从 NT Portfolio) ──
    try:
        from nautilus_trader.model import Currency
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        portfolio = pa._portfolio_ref()
        if portfolio is not None and hasattr(portfolio, "realized_pnls"):
            cny = Currency.from_str("CNY")
            realized_map = portfolio.realized_pnls(target_currency=cny)
            if realized_map:
                realized = float(sum(v.as_double() for v in realized_map.values()))
            if hasattr(portfolio, "unrealized_pnls"):
                unrealized_map = portfolio.unrealized_pnls(target_currency=cny)
                if unrealized_map:
                    unrealized = float(sum(v.as_double() for v in unrealized_map.values()))
        else:
            logger.warning(
                "EOD local PnL: NT Portfolio 未就绪或无 realized_pnls 方法，跳过 PnL dump"
            )
    except Exception as e:
        logger.error("EOD local PnL 从 NT Portfolio 读取失败: %s", e, exc_info=True)

    yesterday_nav = _prev_trade_date_nav(log_dir, ds)
    total_pnl: float | None = None
    if nav is not None and yesterday_nav is not None:
        total_pnl = float(nav) - yesterday_nav

    payload = {
        "date": ds,
        "snapshot_ts_iso": now_cn().isoformat(),
        "nav": nav,
        "realized_pnl": realized,
        "unrealized_pnl": unrealized,
        "total_pnl": total_pnl,
        "equity_yesterday": yesterday_nav,
        "pnl_basis": "equity_delta" if total_pnl is not None else None,
    }

    path = log_dir / f"eod_local_nav_pnl_{ds}.json"
    try:
        _atomic_write_json(path, payload)
        logger.info(
            "EOD local NAV/PnL 已 dump: %s (nav=%s, total_pnl=%s)",
            path,
            nav,
            total_pnl,
        )
    except Exception as e:
        logger.error("EOD local NAV/PnL dump 写入失败: %s", e, exc_info=True)

    return nav, total_pnl
