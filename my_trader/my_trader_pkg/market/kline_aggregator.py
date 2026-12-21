"""K 线聚合层 —— 从 Parquet 分时数据计算 OHLCV 柱线.

数据来源: ``data/quotes/symbol=XXX/date=YYYY-MM-DD/part-N.parquet``
输出格式: ``[{t, o, h, l, c, v}, ...]``，对齐 klinecharts 前端 KLineData.

设计:
- DuckDB 优先（一条 SQL 完成聚合 + 分区裁剪）
- 退回 pyarrow + pandas 手工聚合
- 路径白名单 + 参数化绑定防注入
- 本地 Parquet 缺失时回落到 xtdata（miniqmt 通道：见 xtdata_history.py），
  仍失败则**返回空数组**（fail-closed，2026-09-28 起）；xtdata 旁路可用
  ``MT_MARKET_DATA_KLINE_XTDATA_FALLBACK=0`` 关闭；合成兜底**默认关闭**，需显式
  ``MT_MARKET_DATA_KLINE_DEMO_FALLBACK=1`` 才开启（仅开发/演示机）.
"""

from __future__ import annotations

import logging
import math
import re as _re
import threading
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_bool, env_float, env_str
from my_trader_pkg.common.tz_utils import cn_trading_day


def _cst_day_start_ms(date: str) -> int:
    """MKT-001 (anchor-wave3): 分区日期（CST）0 点的 epoch 毫秒.

    日内分钟偏移（t）的基准 —— 09:30 CST = 基准 + 570 分钟；集合竞价 09:20
    得 -10。旧实现把「日内时刻常量」直接减在 epoch ms 上，产出 epoch 级 t。
    """
    from datetime import datetime as _dt

    from my_trader_pkg.common.tz_utils import CN_TZ as _CN_TZ

    midnight = _dt.strptime(date, "%Y-%m-%d").replace(tzinfo=_CN_TZ)
    return int(midnight.timestamp() * 1000)


from my_trader_pkg.market.kline_aggregator_duckdb import _aggregate_duckdb

logger = logging.getLogger(__name__)

_INSTRUMENT_ID_RE = _re.compile(
    r"^[A-Za-z0-9_\-]{1,32}\.(SH|SZ|BJ|SSE|SZSE|BJE|CFFEX|DCE|SHFE|CZCE|GFEX)$"
)
_DATE_RE = _re.compile(r"^\d{4}-\d{2}-\d{2}$")
_PERIOD_RE = _re.compile(r"^(?:(?:1|5|15|30|60)m|1d|1w|1M|1y)$")

# 复权类型白名单. 与 ``adapters.xtquant.xtdata_history._FQ_ALLOWED`` 同步;
# 这里独立一份是为了避免 web_monitor 路由 import xtdata_history (容易把 xtquant
# 引入失败的告警噪声带到 Web 启动栈).
_FQ_ALLOWED: frozenset[str] = frozenset({"none", "front", "back"})

# 后端 bars 缓存. 同一组 (instrument_id, period, start_date, end_date, limit)
# 短窗口内重复请求很常见 (前端多 K 线面板 / Tauri + 浏览器同时打开 /
# left-scroll 节流 timeout), 每次都打 DuckDB / pyarrow / xtdata fallback 浪费.
# TTL 默认 2s — 短到对最新 bar 实时性影响可忽略 (本来就有 quote_update 走
# WS 推增量更新, 见 WS 增量推 commit), 长到能合并秒级突发. ``before_ts`` 由
# 调用方 (web_monitor) 后过滤, 不参与 cache key (相同基础 bars 后过滤即可).
_KLINE_BARS_CACHE: dict[tuple, tuple[float, list[dict[str, Any]]]] = {}
_KLINE_BARS_CACHE_LOCK = threading.Lock()
_KLINE_BARS_CACHE_MAX = 256
_KLINE_BARS_CACHE_TTL_SEC = max(
    0.0, min(env_float("MT_MARKET_DATA_KLINE_CACHE_TTL_SEC", 2.0), 60.0)
)

# AUD-E2-503 (PR #3543 独立复审 2026-08-17): 缺日提示节流表 —— bars 缓存 TTL
# 仅 2s, 前端轮询下同一缺口每次缓存过期都会重扫目录 (list_missing_dates 全量
# iterdir) + 重打 warning 刷屏。同 (标的, 区间) 的提示按此窗口去重。
_MISSING_DAYS_WARN_WINDOW_SEC = max(
    0.0, env_float("MT_MARKET_DATA_KLINE_MISSING_WARN_TTL_SEC", 300.0)
)
_MISSING_DAYS_WARN_AT: dict[tuple[str, str, str], float] = {}
_MISSING_DAYS_WARN_LOCK = threading.Lock()


def _kline_cache_get(key: tuple) -> list[dict[str, Any]] | None:
    if _KLINE_BARS_CACHE_TTL_SEC <= 0:
        return None
    now = time.monotonic()
    with _KLINE_BARS_CACHE_LOCK:
        entry = _KLINE_BARS_CACHE.get(key)
        if entry is None:
            return None
        ts, bars = entry
        if now - ts > _KLINE_BARS_CACHE_TTL_SEC:
            _KLINE_BARS_CACHE.pop(key, None)
            return None
        return bars


def _kline_cache_put(key: tuple, bars: list[dict[str, Any]]) -> None:
    if _KLINE_BARS_CACHE_TTL_SEC <= 0 or not bars:
        return
    with _KLINE_BARS_CACHE_LOCK:
        if len(_KLINE_BARS_CACHE) >= _KLINE_BARS_CACHE_MAX:
            # 简单 FIFO 淘汰: dict 在 Python 3.7+ 保插入序, 拿最旧 key 丢掉.
            try:
                oldest = next(iter(_KLINE_BARS_CACHE))
                _KLINE_BARS_CACHE.pop(oldest, None)
            except StopIteration:
                logger.debug("K线缓存为空免淘汰继续: %d", len(_KLINE_BARS_CACHE), exc_info=True)
        _KLINE_BARS_CACHE[key] = (time.monotonic(), bars)


def _kline_cache_invalidate(instrument_id: str | None = None) -> None:
    """手动失效 K 线 TTL 缓存（测试 seam / 运维排障用）.

    R8-G5-KSLIM-02: 原 docstring 声称「quote_update 高频更新时提前过期」的
    生产接线从未发生（rg 全仓零生产调用方）——现按实际用途如实描述。
    ``instrument_id=None`` 时清整表; 否则只清该标的的条目.
    """
    with _KLINE_BARS_CACHE_LOCK:
        if instrument_id is None:
            _KLINE_BARS_CACHE.clear()
            return
        # 第一字段就是 instrument_id.
        keys = [k for k in _KLINE_BARS_CACHE if k and k[0] == instrument_id]
        for k in keys:
            _KLINE_BARS_CACHE.pop(k, None)


def _resolve_root() -> Path:
    explicit = env_str("MT_HIST_DIR")
    if explicit:
        return Path(explicit).expanduser()
    return Path(__file__).resolve().parent.parent.parent / "data" / "quotes"


def list_kline_symbols() -> list[str]:
    root = _resolve_root()
    if not root.exists():
        return []
    out: list[str] = []
    for child in root.iterdir():
        if child.is_dir() and child.name.startswith("symbol="):
            out.append(child.name[len("symbol=") :])
    return sorted(out)


def get_kline_bars(
    instrument_id: str,
    period: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 480,
    fq: str = "none",
) -> list[dict[str, Any]]:
    """获取指定标的和周期的 OHLCV 柱线.

    Args:
        instrument_id: 标的代码，如 ``600000.SH``
        period: 周期，``1m`` / ``5m`` / ``15m`` / ``30m`` / ``60m`` / ``1d`` /
            ``1w`` / ``1M`` / ``1y``
        start_date: 起始日期 ``YYYY-MM-DD``（含）
        end_date: 截止日期 ``YYYY-MM-DD``（含）
        limit: 最大返回条数，默认 480
        fq: 复权类型 ``none`` / ``front`` / ``back``, 默认 ``none``.
            非 ``none`` 时绕过本地 Parquet 与 synthetic 兜底 (二者均为原始价,
            不带除权调整) 直接走 xtdata 旁路, 由 xtdata 端做除权.

    Returns:
        [{"t": timestamp_ms, "o": open, "h": high, "l": low, "c": close, "v": volume}, ...]
        按时间升序.数据不足时返回实际数量.
        注 (MKT-005, 2026-10-01): ``period="1d"`` 的 t 口径 = **当日 UTC 零点**
        （=CST 08:00，REST 本地 parquet 路径）；实时 WS 1d 桶为 CST 零点 ——
        前端 KLineChart 已按 K2-001 双向归一补偿，新消费方（AI 工具/研究脚本）
        直接用 1d t 分桶或与 WS 柱合并前**必须自行归一 CST 日**。
        注 (2026-09-28 裁决变更, fail-closed): 本地 Parquet 与 xtdata 均无数据时
        **返回空列表** —— 调用方须渲染「暂无数据」, 不得当作有行情.
        合成柱仅在显式设 ``MT_MARKET_DATA_KLINE_DEMO_FALLBACK=1`` (开发/演示机专用) 时才生成,
        每根额外带 ``"synthetic": true`` 键; **发行版不设该变量 ⇒ 恒不生成**。
        (原 2026-08-19 裁决为「默认 True + 主图横幅示真」, 已被 2026-09-28
        「不得以假数据兜底」裁决取代 —— 见下方 synthetic 段注释。)
    """
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise ValueError(f"Invalid instrument_id: {instrument_id!r}")
    if not _PERIOD_RE.match(period):
        raise ValueError(f"Invalid period: {period!r}, expected 1m/5m/15m/30m/60m/1d/1w/1M/1y")
    if start_date and not _DATE_RE.match(start_date):
        raise ValueError(f"Invalid start_date: {start_date!r}")
    if end_date and not _DATE_RE.match(end_date):
        raise ValueError(f"Invalid end_date: {end_date!r}")
    if start_date and end_date and start_date > end_date:
        raise ValueError("start_date > end_date")
    if fq not in _FQ_ALLOWED:
        raise ValueError(f"Invalid fq: {fq!r}, expected one of {sorted(_FQ_ALLOWED)}")
    limit = max(1, min(limit, 5000))

    # TTL cache 短路: 同 key 在 ``MT_MARKET_DATA_KLINE_CACHE_TTL_SEC`` 内重复请求直接命中.
    # ``before_ts`` 不进 key (由调用方后过滤). ``fq`` 必须进 key — 否则
    # 不复权 / 前复权 / 后复权三套结果会缓存串台 (同一标的同一窗口三组价格).
    _cache_key = (instrument_id, period, start_date, end_date, limit, fq)
    _cached = _kline_cache_get(_cache_key)
    if _cached is not None:
        return _cached

    # 复权选择: 本地 Parquet 与 synthetic 都是原始价, 没有除权调整逻辑.
    # 用户切到前/后复权时必须走 xtdata (它有本地除权除息表 + 自动复权).
    # ``fq == 'none'`` 时维持原 fallback 链 (本地 → xtdata → 显式开启才有的 synthetic),
    # 最常用路径不受影响.
    use_local = fq == "none"

    if use_local:
        root = _resolve_root() / f"symbol={instrument_id}"

        if root.exists():
            try:
                duck = _get_duckdb()
            except Exception:
                duck = None

            if duck is not None:
                bars = _aggregate_duckdb(instrument_id, period, root, start_date, end_date, limit)
            else:
                bars = _aggregate_pyarrow(instrument_id, period, root, start_date, end_date, limit)
            if bars:
                _warn_missing_days(instrument_id, start_date, end_date)
                _kline_cache_put(_cache_key, bars)
                return bars
            logger.info(f"[kline] {instrument_id!r} 本地 Parquet 聚合后为空，尝试 xtdata fallback")
        else:
            logger.info(f"[kline] {instrument_id!r} 无本地 Parquet 目录，尝试 xtdata fallback")

    if env_bool("MT_MARKET_DATA_KLINE_XTDATA_FALLBACK", default=True):
        xt_bars = _aggregate_xtdata_fallback(
            instrument_id, period, start_date, end_date, limit, fq=fq
        )
        if xt_bars:
            _kline_cache_put(_cache_key, xt_bars)
            return xt_bars
        logger.info(f"[kline] {instrument_id!r} xtdata fallback 也为空")

    # synthetic 兜底默认**关闭**（2026-09-28 裁决变更；原 2026-08-19 裁决为
    # 「MT_MARKET_DATA_KLINE_DEMO_FALLBACK 维持默认 True + 主图横幅示真」）。
    # 事故形态（20260928 客户实证）：发行版安装包内既无 .env 也无任何配置入口，
    # 客户机上 MiniQMT 未运行/未登录时 xtdata 链**静默返空** ⇒ 默认 True 让终端
    # 凭空画出满屏假 K 线（600000.SH 合成柱 OHLCV 与客户截图逐值吻合）。
    # 真实资金系统不得以假数据兜底：取不到就报空，由调用方渲染「暂无数据」。
    # 仍保留 fq=none 限制: 前/后复权拿不到真实复权数据就该报空, 而不是给一份
    # 既没复权也不真实的假柱。开发/演示机需合成柱时显式设 MT_MARKET_DATA_KLINE_DEMO_FALLBACK=1。
    if use_local and env_bool("MT_MARKET_DATA_KLINE_DEMO_FALLBACK", default=False):
        bars = _generate_synthetic_bars(instrument_id, period, limit)
        if bars:
            # synthetic 不缓存 — 否则刷掉真实数据回填.
            return bars

    # fail-closed: 无真实数据源可用即返空（绝不编造）。日志留在 INFO 便于客户机
    # 排障时定位「为什么没有 K 线」（多为 MiniQMT 客户端未启动/未登录，
    # 或本地 Parquet 池为空）。
    logger.info(f"[kline] {instrument_id!r} {period} 无真实数据源可用（合成兜底默认关闭）→ 返回空")
    return []


def _warn_missing_days(instrument_id: str, start_date: str | None, end_date: str | None) -> None:
    """BUG-E2-401 (E 组二轮审计 2026-08-17): parquet 池主消费路径的缺口提示.

    E-B6 的缺日提示原装在 ``historical.load_quotes`` 上 —— 该函数生产零调用方,
    实效为零（该死层已于 SED-BT-301 删除, 2026-08-19）。本模块是 hive 池的
    真实消费路径（回测/前端 K 线），缺日在此提示
    才对停录/录制缺口可见。仅显式区间查询提示（limit-only 无期望区间不检测）;
    失败静默（纯提示性, 不改变返回语义）。

    AUD-E2-503 (PR #3543 独立复审 2026-08-17): 补上本 docstring 原声称的「TTL
    缓存短路」—— 原实现并无任何去重（声明不实），同 (标的, 区间) 提示按
    ``_MISSING_DAYS_WARN_WINDOW_SEC``（默认 300s）节流, 防前端轮询下重扫目录
    + warning 刷屏。
    """
    if not start_date or not end_date:
        return
    key = (instrument_id, start_date, end_date)
    now = time.monotonic()
    with _MISSING_DAYS_WARN_LOCK:
        last = _MISSING_DAYS_WARN_AT.get(key)
        if last is not None and now - last < _MISSING_DAYS_WARN_WINDOW_SEC:
            return
        _MISSING_DAYS_WARN_AT[key] = now
        if len(_MISSING_DAYS_WARN_AT) > 512:
            # 有界: 只保留最近写入的一半, 防长会话标的×区间组合无界增长
            cutoff = now - _MISSING_DAYS_WARN_WINDOW_SEC
            stale = [k for k, ts in _MISSING_DAYS_WARN_AT.items() if ts < cutoff]
            for k in stale:
                del _MISSING_DAYS_WARN_AT[k]
    try:
        from my_trader_pkg.market.historical import list_missing_dates

        missing = list_missing_dates(instrument_id, start_date=start_date, end_date=end_date)
    except Exception:
        return
    if missing:
        logger.warning(
            "[kline] %s 本地 parquet 池 [%s, %s] 缺 %d 个日历日分片（停录/录制缺口, "
            "E-B6 同源提示）: %s...",
            instrument_id,
            start_date,
            end_date,
            len(missing),
            missing[:5],
        )


def _aggregate_pyarrow(
    instrument_id: str,
    period: str,
    root: Path,
    start_date: str | None,
    end_date: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    try:
        import pandas as pd
        import pyarrow.parquet as pq
    except ImportError:
        logger.warning("pyarrow/pandas 未安装，无法查询 K线数据")
        return []

    frames = []
    for date_dir in sorted(root.glob("date=*")):
        d = date_dir.name[len("date=") :]
        if not _DATE_RE.match(d):
            continue
        if start_date and d < start_date:
            continue
        if end_date and d > end_date:
            continue
        for f in sorted(date_dir.glob("*.parquet")):
            try:
                tbl = pq.read_table(str(f), columns=["timestamp_ns", "last_price", "volume"])
                frames.append(tbl.to_pandas())
            except Exception as e:
                logger.warning(f"读取 {f} 失败: {e}")

    if not frames:
        return []

    df = pd.concat(frames, ignore_index=False)
    df = df[df["last_price"].notna() & (df["last_price"] > 0)]
    if df.empty:
        return []

    df = df.sort_values("timestamp_ns")

    if period == "1d":
        bucket_col = pd.to_datetime(df["timestamp_ns"], unit="ns").dt.strftime("%Y-%m-%d")
        df = df.assign(_bucket=bucket_col)
    elif period in ("1w", "1M", "1y"):
        ts = pd.to_datetime(df["timestamp_ns"], unit="ns")
        if period == "1w":
            # ISO 周, 周一对齐 — 减去 weekday() 天数到本周一.
            week_start = ts - pd.to_timedelta(ts.dt.weekday, unit="D")
            bucket_col = week_start.dt.strftime("%Y-%m-%d")
        elif period == "1M":
            bucket_col = ts.dt.strftime("%Y-%m-01")
        else:  # 1y
            bucket_col = ts.dt.strftime("%Y-01-01")
        df = df.assign(_bucket=bucket_col)
    else:
        minutes = int(period.replace("m", ""))
        ms_bucket = minutes * 60_000
        df = df.assign(_bucket=df["timestamp_ns"] // 10**6 // ms_bucket)

    result = (
        df.groupby("_bucket", sort=True)
        .agg(
            o=("last_price", "first"),
            h=("last_price", "max"),
            l=("last_price", "min"),
            c=("last_price", "last"),
            v=("volume", lambda x: x.max() - x.min()),
        )
        .reset_index()
    )

    if period in ("1d", "1w", "1M", "1y"):
        result["t"] = pd.to_datetime(result["_bucket"]).astype("int64") // 10**6
    else:
        result["t"] = result["_bucket"].astype("int64") * ms_bucket

    result = result.sort_values("t").tail(limit)
    return [
        {
            "t": int(row.t),
            "o": float(row.o),
            "h": float(row.h),
            "l": float(row.l),
            "c": float(row.c),
            "v": float(row.v) if not math.isnan(row.v) else 0.0,
        }
        for row in result.itertuples()
    ]


def _df_to_bars(df: Any) -> list[dict[str, Any]]:
    bars: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        bars.append(
            {
                "t": int(row.t),
                "o": float(row.o),
                "h": float(row.h),
                "l": float(row.l),
                "c": float(row.c),
                "v": float(row.v) if not math.isnan(row.v) else 0.0,
            }
        )
    return bars


def _aggregate_xtdata_fallback(
    instrument_id: str,
    period: str,
    start_date: str | None,
    end_date: str | None,
    limit: int,
    *,
    fq: str = "none",
) -> list[dict[str, Any]]:
    """xtdata 历史 K 线兜底：本地 Parquet 不可用时调 xtdata 拉柱级历史.

    直接复用 ``adapters.xtquant.xtdata_history.get_kline_bars_via_xtdata`` —— 那边
    实现了完整链路: lazy ``xtdata.connect()`` + 首次访问触发
    ``xtdata.download_history_data`` 增量下载 + ``get_market_data_ex`` 拉柱.

    历史教训: 这里原本是另一份独立实现, 只调 ``get_market_data_ex`` 而**不**
    触发 download_history_data, 导致任何 xtdata 端没预下载过的标的永远返空,
    然后掉到 synthetic 兜底, 浏览器看到假 K 线 (2026-05-16 排查).
    """
    try:
        from my_trader_pkg.adapters.xtquant.xtdata_history import get_kline_bars_via_xtdata
    except ImportError:
        logger.warning("[kline-fallback] xtquant 适配器未安装,无法 fallback")
        return []
    bars = get_kline_bars_via_xtdata(
        instrument_id,
        period,
        start_date=start_date,
        end_date=end_date,
        limit=limit,  # R8-G5-KSLIM-02: 入口已 clamp limit>=1, 原 else 500 不可达
        fq=fq,
        # 2026-09-29（发行版「不得编造行情」裁决的延续，同 PR #6614）：
        # **面向用户**的 K 线路径（REST /api/kline/bars + AI 工具 _get_kline）必须
        # fill_data=False —— 否则停牌/缺口被 xtdata 向后填充成 0 量平价**假柱**，
        # 而填充柱**不带任何 synthetic 标识** ⇒ 主图红色横幅
        # （KLineChart.aggregate.ts::anySynthetic）永不置位，比合成兜底更隐蔽。
        # 公开函数默认值保持 True（不静默改变 factor_data 等未声明口径的消费方）。
        fill_data=False,
    )
    if bars:
        logger.info(f"[kline-fallback] xtdata 返回 {instrument_id} {period} 共 {len(bars)} 条柱")
    else:
        logger.info(f"[kline-fallback] xtdata 无 {instrument_id} {period} 历史数据")
    return bars


_duckdb_cache: Any = None


def _get_duckdb() -> Any:
    """尝试获取 DuckDB 模块（仅 import，不建连接）."""
    global _duckdb_cache
    if _duckdb_cache is None:
        try:
            import duckdb

            _duckdb_cache = duckdb
        except ImportError:
            _duckdb_cache = False
    if _duckdb_cache is False:
        raise ImportError("duckdb not available")
    return _duckdb_cache


# ── 日内分时聚合 ────────────────────────────────────────────

# A 股交易时段 (小时, 分钟)
_TRADING_SESSIONS = [
    (9, 30, 11, 30),
    (13, 0, 15, 0),
]


def _clock_to_offset(h: int, m: int) -> int:
    return (h - 9) * 60 + m - 30


def _is_trading_time(h: int, m: int) -> bool:
    offset = _clock_to_offset(h, m)
    for sh, sm, eh, em in _TRADING_SESSIONS:
        if _clock_to_offset(sh, sm) <= offset <= _clock_to_offset(eh, em):
            return True
    return False


def get_intraday_bars(
    instrument_id: str,
    *,
    date: str | None = None,
) -> list[dict[str, Any]]:
    """获取指定标的的日内分时数据（1 分钟粒度）.

    数据源优先级：本地 ``MT_HIST_DIR``/``data/quotes`` 分时 Parquet → 1m K 线
    （``get_kline_bars``，含 xtdata 兜底）→ 空列表（fail-closed，绝不编造）。

    Args:
        instrument_id: 标的代码
        date: 日期 ``YYYY-MM-DD``，默认今天

    Returns:
        [{"t": offset_min, "price": float, "avgPrice": float, "volume": float, "isUp": bool}, ...]
        t 为自 09:30 起的分钟偏移量；``avgPrice`` 为当日累计成交量加权均价
        （Σ(价×量)/Σ量，与成交量单位无关）。
    """
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise ValueError(f"Invalid instrument_id: {instrument_id!r}")
    if date is None:
        date = cn_trading_day().isoformat()
    elif not _DATE_RE.match(date):
        raise ValueError(f"Invalid date: {date!r}")

    root = _resolve_root() / f"symbol={instrument_id}" / f"date={date}"
    bars: list[dict[str, Any]] = []
    if root.exists():
        try:
            duck = _get_duckdb()
        except Exception:
            duck = None
        try:
            bars = (
                _intraday_duckdb(instrument_id, root, date)
                if duck is not None
                else _intraday_pyarrow(instrument_id, root, date)
            )
        except Exception as e:
            logger.warning(f"[intraday] {instrument_id!r} @ {date} 本地分片读取失败: {e}")
            bars = []
    else:
        logger.info(f"[intraday] {instrument_id!r} @ {date} 无历史数据")

    if bars:
        return bars

    # 2026-12-09：本地 Parquet 只覆盖开启 MT_RECORD_QUOTES 的机器；未录制时原实现直接返回空，
    # 分时图只剩打开后的一个点。复用 1m K 线链路（本地→xtdata 已有兜底）还原整条曲线。
    fallback = _intraday_from_kline(instrument_id, date)
    if fallback:
        logger.info(f"[intraday] {instrument_id!r} @ {date} 1m K 线兜底 {len(fallback)} 条")
    return fallback


def _intraday_from_kline(instrument_id: str, date: str) -> list[dict[str, Any]]:
    """本地 Parquet 缺分时数据时，用 1m K 线（含 xtdata 兜底）还原日内分时.

    均价取 ``Σ(分钟收盘价×分钟量)/Σ分钟量``：quote 的 volume 是手、turnover 是元，
    直接相除会把均价放大 100 倍（2026-12-09 实证 93.37 → 9337.50，Y 轴 2000–10000）；
    价×量口径与成交量单位无关，且与 Parquet 两条路径、前端实时线一致。
    """
    bars = get_kline_bars(instrument_id, "1m", start_date=date, end_date=date, limit=480)
    if not bars:
        return []

    day_start_ms = _cst_day_start_ms(date)
    out: list[dict[str, Any]] = []
    cum_vol = 0.0
    cum_amount = 0.0
    first_price: float | None = None
    for bar in bars:
        try:
            t_ms = int(bar.get("t") or 0)
            price = float(bar.get("c") or 0.0)
            vol = float(bar.get("v") or 0.0)
        except (TypeError, ValueError) as exc:
            logger.debug("分时 bar 字段非法, 跳过: %r (%s)", bar, exc)
            continue
        if t_ms <= 0 or not math.isfinite(price) or price <= 0:
            continue
        minute_offset = (t_ms - day_start_ms) // 60_000 - 570
        # 只保留当日 09:15（集合竞价）..15:00；跨日或异常偏移（历史缺日回填）丢弃。
        if minute_offset < -15 or minute_offset > 330:
            continue
        vol = vol if math.isfinite(vol) and vol > 0 else 0.0
        cum_vol += vol
        cum_amount += price * vol
        if first_price is None:
            first_price = price
        out.append(
            {
                "t": int(minute_offset),
                "price": price,
                "avgPrice": (cum_amount / cum_vol) if cum_vol > 0 else price,
                "volume": vol,
                "isUp": price >= first_price,
            }
        )
    return out


def _intraday_duckdb(
    instrument_id: str,
    root: Path,
    date: str,
) -> list[dict[str, Any]]:
    import duckdb

    pattern = str(root / "*.parquet")
    # MKT-001 (anchor-wave3): 旧式 (timestamp_ns/1e6 - 5_400_000)//60_000 中
    # 5_400_000 是「日内时刻 ms」常量却作用在 **epoch ms** 上 ⇒ 生产 t≈2.98e7
    # （epoch 分钟−90），与 docstring/前端契约（自 09:30 起的 0..330 分钟偏移）
    # 不符 —— 前端 `今日09:30 + t*60000` 把历史回填柱映射到约 2083 年（静默坏）。
    # 修正：以该分区 date 的 CST 0 点为基准, t = (ts_ms - day_start_ms)//60000
    # - 570 (09:30 = 570 分钟)；集合竞价 09:20 得 -10, 与前端契约一致。
    day_start_ms = _cst_day_start_ms(date)
    sql = """
        WITH raw AS (
            SELECT timestamp_ns, last_price, volume,
                   CAST(FLOOR((timestamp_ns / 1e6 - ?) / 60000) AS BIGINT) - 570 AS minute_offset
            FROM read_parquet(?)
            WHERE last_price > 0 AND last_price IS NOT NULL
        ),
        minute_data AS (
            SELECT minute_offset,
                   LAST_VALUE(last_price) OVER w AS last_px,
                   LAST_VALUE(volume) OVER w AS cumul_vol,
                   ROW_NUMBER() OVER (PARTITION BY minute_offset ORDER BY timestamp_ns DESC) AS rn
            FROM raw
            WINDOW w AS (PARTITION BY minute_offset ORDER BY timestamp_ns ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
        ),
        minute_bars AS (
            SELECT minute_offset AS t,
                   last_px AS price,
                   -- P2-20260520-03 FIX: LAG 默认值原为 cumul_vol(自身)致首分钟 vol=0,
                   -- 丢掉开盘首分钟(含集合竞价)全部成交量, 与姊妹 _intraday_pyarrow
                   -- 用 .diff().fillna(cumul_vol) 的首分钟=累计量语义不一致.
                   -- 改默认值为 0 后, 首分钟 vol = cumul_vol - 0 = cumul_vol, 对齐 A 股
                   -- 累计量从 0 起算的语义.
                   GREATEST(cumul_vol - LAG(cumul_vol, 1, 0) OVER (ORDER BY minute_offset), 0) AS vol
            FROM minute_data
            WHERE rn = 1
        )
        SELECT t, price,
               -- 均价 = Σ(收盘价×分钟量)/Σ分钟量；不可用 turnover/volume（手/元 会放大 100 倍）。
               CASE WHEN SUM(vol) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > 0
                    THEN SUM(vol * price) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                         / SUM(vol) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                    ELSE price END AS avg_price,
               vol
        FROM minute_bars
        ORDER BY t
    """
    try:
        conn = duckdb.connect(database=":memory:", read_only=False)
        try:
            df = conn.execute(sql, [day_start_ms, pattern]).fetch_df()
        finally:
            conn.close()
    except Exception as e:
        logger.warning(f"DuckDB 日内分时查询失败，退回 pyarrow: {e}")
        return _intraday_pyarrow(instrument_id, root, date)

    if df.empty:
        return []

    # compute isUp from pre_close (use None sentinel instead of float comparison)
    pre_close: float | None = None
    bars: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        p = float(row.price)
        if pre_close is None and p > 0:
            pre_close = p
        bars.append(
            {
                "t": int(row.t),
                "price": p,
                "avgPrice": float(row.avg_price) if not math.isnan(row.avg_price) else p,
                "volume": float(row.vol) if not math.isnan(row.vol) else 0.0,
                "isUp": p >= pre_close if pre_close is not None else False,
            }
        )
    return bars


def _intraday_pyarrow(
    instrument_id: str,
    root: Path,
    date: str,
) -> list[dict[str, Any]]:
    try:
        import pandas as pd
        import pyarrow.parquet as pq
    except ImportError:
        logger.warning("pyarrow/pandas 未安装")
        return []

    frames = []
    for f in sorted(root.glob("*.parquet")):
        try:
            tbl = pq.read_table(str(f), columns=["timestamp_ns", "last_price", "volume"])
            frames.append(tbl.to_pandas())
        except Exception as e:
            logger.warning(f"读取 {f} 失败: {e}")

    if not frames:
        return []

    df = pd.concat(frames, ignore_index=False)
    df = df[df["last_price"].notna() & (df["last_price"] > 0)]
    if df.empty:
        return []

    df = df.sort_values("timestamp_ns")

    # MKT-001 (anchor-wave3): 与 _intraday_duckdb 同修 —— 以分区 date 的 CST 0 点
    # 为基准的日内分钟偏移（09:30=0.., 集合竞价 09:20=-10）；旧式 5_400_000 常量
    # 作用在 epoch ms 上产出 epoch 级 t（≈2.98e7），前端按「今日 09:30 + t 分钟」
    # 解释会把历史回填柱映射到 2083 年。
    day_start_ms = _cst_day_start_ms(date)
    df["minute_offset"] = (df["timestamp_ns"] // 1_000_000 - day_start_ms) // 60_000 - 570
    df["minute_offset"] = df["minute_offset"].astype(int)

    grouped = df.groupby("minute_offset")
    result = grouped.agg(
        price=("last_price", "last"),
        cumul_vol=("volume", "last"),
    ).reset_index()

    # 分钟量 = 累计量差分；首分钟没有前值，按累计量本身回填（与 duckdb 路径一致）。
    result["volume"] = result["cumul_vol"].diff().fillna(result["cumul_vol"])
    result["volume"] = result["volume"].clip(lower=0)
    # 均价口径与 _intraday_from_kline / 前端实时线统一：Σ(价×量)/Σ量。
    # 不能 turnover/volume —— volume 是手、turnover 是元，会把均价放大 100 倍。
    cum_vol = result["volume"].cumsum()
    cum_amount = (result["price"] * result["volume"]).cumsum()
    result["avgPrice"] = (cum_amount / cum_vol).where(cum_vol > 0, result["price"])

    pre_close: float | None = None
    bars: list[dict[str, Any]] = []
    for _, row in result.iterrows():
        p = float(row.price)
        if pre_close is None and p > 0:
            pre_close = p
        bars.append(
            {
                "t": int(row.minute_offset),
                "price": p,
                "avgPrice": float(row.avgPrice) if not math.isnan(row.avgPrice) else p,
                "volume": float(row.volume) if not math.isnan(row.volume) else 0.0,
                "isUp": p >= pre_close if pre_close is not None else False,
            }
        )
    return bars


_SYNTHETIC_SEED_PRICES: dict[str, float] = {
    "SH": 12.50,
    "SZ": 15.00,
    "BJ": 8.00,
    "SSE": 12.50,
    "SZSE": 15.00,
    "BJE": 8.00,
}


def _generate_synthetic_bars(
    instrument_id: str,
    period: str,
    limit: int,
) -> list[dict[str, Any]]:
    """生成确定性合成 K 线，用于开发/演示环境无任何真实数据源时的兜底。

    ⚠ 生产/发行默认**不启用**（唯一入口 ``get_kline_bars`` 的
    ``MT_MARKET_DATA_KLINE_DEMO_FALLBACK`` 默认 False，2026-09-28 裁决）。本函数产物是随机游走，
    **绝不能**用于交易决策、对客展示或以任何形式冒充真实行情；启用前请确认
    是演示场景。

    设计要点：
    - 基于 instrument_id 哈希生成确定性的随机种子，保证同一标的重启后数据一致
    - 周期适配：分钟线按 trading session 生成密集柱；日线按交易日历稀疏生成
    - 产出 480 根柱（或 limit 指定），覆盖过去 N 个 unit
    - 每根柱标记 ``synthetic: true`` 供前端区分
    """
    import hashlib
    import random
    from datetime import datetime, timedelta

    from my_trader_pkg.common.tz_utils import CN_TZ

    suffix = instrument_id.split(".")[-1].upper()
    base_price = _SYNTHETIC_SEED_PRICES.get(suffix, 10.0)

    digest = hashlib.sha256(instrument_id.encode()).digest()
    seed = int.from_bytes(digest[:8], "big")
    rng = random.Random(seed)

    trend = rng.uniform(-0.3, 0.3)
    volatility = rng.uniform(0.008, 0.025)

    now = datetime.now(CN_TZ)

    if period in ("1d", "1w", "1M", "1y"):
        # 1d 跳周末; 1w/1M/1y 按近似日数跨度生成. base_volume 随周期放大.
        step_days = {"1d": 1, "1w": 7, "1M": 30, "1y": 365}[period]
        step = timedelta(days=step_days)
        vol_scale = {"1d": 1.0, "1w": 5.0, "1M": 20.0, "1y": 240.0}[period]
        n = min(limit, 480)
        bars: list[dict[str, Any]] = []
        price = base_price * (1.0 + trend)
        for i in range(n, 0, -1):
            d = now - step * i
            if period == "1d":
                while d.weekday() >= 5:
                    d -= step
            t_ms = int(d.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)
            o = price
            # 周期越长,单根柱波动越大
            bar_vol = volatility * (step_days**0.5)
            c = o * (1.0 + rng.uniform(-bar_vol, bar_vol))
            if c <= 0:
                c = o
            h = max(o, c) * (1.0 + rng.uniform(0, bar_vol * 0.6))
            l = min(o, c) * (1.0 - rng.uniform(0, bar_vol * 0.6))
            if l <= 0:
                l = min(o, c) * 0.998
            v = max(0, rng.gauss(5000000 * vol_scale, 2000000 * vol_scale))
            bars.append(
                {
                    "t": t_ms,
                    "o": round(o, 2),
                    "h": round(h, 2),
                    "l": round(l, 2),
                    "c": round(c, 2),
                    "v": round(v, 0),
                    "synthetic": True,
                }
            )
            price = c * (1.0 + rng.uniform(-bar_vol * 0.3, bar_vol * 0.3))
        logger.info(f"[kline-synthetic] 生成 {instrument_id} {period} 共 {len(bars)} 条合成柱")
        return bars

    minutes = int(period.replace("m", ""))
    step_ms = minutes * 60_000
    total_ms = limit * step_ms
    start_ts = int(now.timestamp() * 1000) - total_ms

    bars = []
    price = base_price * (1.0 + trend)
    sess_cycle = 0
    for i in range(limit):
        bucket_ts = start_ts + i * step_ms
        d = datetime.fromtimestamp(bucket_ts / 1000, tz=CN_TZ)
        wd = d.weekday()
        hh = d.hour
        mm = d.minute
        in_session = wd < 5 and (
            (hh == 9 and mm >= 30)
            or (hh == 10)
            or (hh == 11 and mm <= 30)
            or (hh == 13)
            or (hh == 14)
            or (hh == 15 and mm == 0)
        )
        if not in_session:
            o = c = price
            h_bar = price * (1.0 + volatility * 0.15)
            l_bar = price * (1.0 - volatility * 0.15)
            v = 0.0
        else:
            o = price
            gap = rng.uniform(-volatility, volatility)
            c = o * (1.0 + gap)
            if c <= 0:
                c = o
            h_bar = max(o, c) * (1.0 + rng.uniform(0, volatility * 0.5))
            l_bar = min(o, c) * (1.0 - rng.uniform(0, volatility * 0.5))
            if l_bar <= 0:
                l_bar = min(o, c) * 0.998
            v = max(0, rng.gauss(800000, 350000))
            sess_cycle += 1
            if sess_cycle % 15 == 0:
                price = c * (rng.choice([1.0 + volatility * 0.2, 1.0 - volatility * 0.15]))
            else:
                price = c

        bars.append(
            {
                "t": bucket_ts,
                "o": round(o, 2),
                "h": round(h_bar, 2),
                "l": round(l_bar, 2),
                "c": round(c, 2),
                "v": round(v, 0),
                "synthetic": True,
            }
        )

    logger.info(
        f"[kline-synthetic] 生成 {instrument_id} {period} 共 {len(bars)} 条合成柱（seed={seed}）"
    )
    return bars


__all__ = [
    "get_intraday_bars",
    "get_kline_bars",
    "list_kline_symbols",
]
