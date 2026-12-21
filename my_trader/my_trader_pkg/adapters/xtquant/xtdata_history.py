"""xtdata 历史 K 线 / tick fallback —— 给 ``kline_aggregator`` 与 ``backtest_runner`` 用的旁路.

设计动机
--------
``kline_aggregator`` 默认从本地 Parquet 读历史柱线，写入由 ``market_recorder``
订阅 ``HuaxinLevel2Data`` 完成. 但 miniqmt 通道下没有华鑫 L2，本地 Parquet
为空，前端 ``/api/kline/bars`` 拿到空数组、只能积累 tick 拼实时 K.

xtdata 本身提供 ``get_market_data_ex``，可以直接从 MiniQMT 拉历史 1m/5m/...
分钟线和日线. 本模块封装这条旁路：

- 只读路径（不写本地 parquet，避免污染录制契约）；
- 进程级 lazy connect：经 ``connection_hub.ensure_connected("history")``，
  Web 进程独立 acquire，不依赖 Engine 进程的 xtdata client；
- 失败一律静默返回 ``[]``，调用方维持现有 fallback 友好语义；
- 周期串与输出格式严格对齐 ``kline_aggregator._aggregate_pyarrow``
  （``t`` 毫秒、``v`` 桶内总量、按 t 升序）.

datadir 本地优先（2026-08-04，回测真实数据改造）
------------------------------------------------
QMT 终端安装目录下可能同时存在多个 xtdata 数据目录：

- ``userdata_mini/datadir``：xtdata 连接后的默认目录（download_history_data 落地处）；
- 终端根目录下的 ``datadir``：终端长期录制的海量历史（分钟级 + 按日 tick 分片，
  布局 ``<market>/<period_sec>/<code>.DAT``，period_sec: 0=tick / 60=1m / 300=5m /
  86400=1d）.

``resolve_datadir_candidates()`` 给出候选目录列表（``XTQUANT_DATA_DIR`` 环境变量
优先）；``get_kline_bars_via_xtdata`` / ``get_tick_data_via_xtdata`` 先逐目录用
``xtdata.get_local_data(..., data_dir=dir)`` 读本地缓存，全部落空才走连接 +
``download_history_data`` 实时回补（回补落地默认目录后二次查询）。

风险点
------
- mini_xt.exe 未启动 / 未登录时 connect 会抛 → 我们吞掉返回 ``[]``；
- xtdata 的 ``time`` 字段是 UTC 毫秒（与 Parquet ``timestamp_ns // 1e6``
  同基准），直接当 ``t`` 用，无需再加 8 小时；
- ``volume`` 字段在 xtdata 分钟线里是该桶**总成交量**（非累计差分），与
  Parquet 路径 ``MAX(volume)-MIN(volume)`` 的语义一致.
"""

from __future__ import annotations

import logging
import math
import os
import threading
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from . import xtdata_available

logger = logging.getLogger(__name__)

_PERIOD_MAP: dict[str, str] = {
    "1m": "1m",
    "5m": "5m",
    "15m": "15m",
    "30m": "30m",
    "60m": "60m",
    "1d": "1d",
    # xtdata 周期串约定: 月线是 '1mon' (不是 '1M').
    "1w": "1w",
    "1M": "1mon",
    "1y": "1y",
}

# 复权类型白名单. 字符串值与 xtquant.xtdata.get_market_data_ex(dividend_type=...) 对齐:
# - 'none' : 不复权 (原始价格)
# - 'front': 前复权 (以最新价为基准, 历史向前调整 — A 股看盘软件默认)
# - 'back' : 后复权 (以最早上市价为基准, 向后累乘除权因子)
# xtquant 还支持 front_ratio/back_ratio (比例复权), 暂不暴露给前端.
_FQ_ALLOWED: frozenset[str] = frozenset({"none", "front", "back"})

_connect_lock = threading.Lock()
# 锁纪律 P3（锁分析报告 2026-08-15）：连接状态二字段合并为单 tuple ——
# 快路径锁外双字段读存在跨字段窗口（attempted=True/ok=False 的中间态），
# 单 tuple 整体替换使读取原子，消除 DCL 窗口。
_conn_state = (False, False)  # (attempted, ok)  # pragma: no mutate
_listener_registered = False  # pragma: no mutate

# xtdata count 语义单次请求上限 —— 分钟级长区间必须分段分页拉取,
# 不得靠单次大 count 硬拉 (旧实现 min(limit, 5000) 把 1m 长区间静默截断
# 到最近 ~21 天, P0 缺陷修复 2026-08-04).
_XTDATA_PER_CALL_MAX = 5000

# 周期 → 每交易日 bar 数 (分段天数估算用).
# BUG-BT-301 (BT-BE-3 round1 审计 2026-08-19): 日线加入分段表 —— 旧注释
# 「5000 柱足够覆盖 ~20 年日线」与 1990 全历史下载地板自相矛盾: 老票
# (如 1999 上市的 600000.SH) 27 年日 K ≈ 6500 根, 单次路径
# count=min(limit, 5000) 静默截尾到最近 5000 根, 且上游截断标志
# (effective_cap=limit) 判不到, 分级覆盖校验把头部缺口误判为「前段无行情
# (可能停牌/未上市)」保留 —— 回测区间静默缩水。日线 5000 天/段 (≈13.7 年)
# 分页拉取。周线及以上 (5000 柱 ≈ 96 年) 仍单次。
_XT_BARS_PER_DAY: dict[str, int] = {
    "1m": 240,
    "5m": 48,
    "15m": 16,
    "30m": 8,
    "60m": 4,
    "1d": 1,
}


def _env_int_fallback(name: str, default: int) -> int:
    """优先走 env_utils.env_int (含 ConfigManager 回退), 不可用时直读 os.environ."""
    try:
        from my_trader_pkg.env_utils import env_int

        return env_int(name, default)
    except ImportError:  # pragma: no mutate — 独立上下文无 env_utils 时兜底
        try:
            return int(os.environ.get(name, "") or default)
        except (TypeError, ValueError):
            return default


def _max_backtest_bars() -> int:
    """回测 K 线总量上限 (MT_BACKTEST_MAX_BARS, 默认 200000) —— 内存防护."""
    return max(1, _env_int_fallback("MT_BACKTEST_MAX_BARS", 200_000))


def _plan_segments(xt_period: str, start_time: str, end_time: str) -> list[tuple[str, str]]:
    """把请求区间按 period 估算的每段天数切分为 ``[(seg_start, seg_end), ...]``.

    每段保证请求柱数 ≤ ``_XTDATA_PER_CALL_MAX`` (5000). 分钟级与日线周期且给了
    start_time 才分段 (日线 5000 柱仅覆盖 ~20 年, 见 _XT_BARS_PER_DAY 注释);
    周线及以上 / 无 start_time (count 语义) 返回 ``[]``, 调用方走单次查询路径.
    """
    bars_per_day = _XT_BARS_PER_DAY.get(xt_period, 0)
    if bars_per_day <= 0 or not start_time:
        return []
    from datetime import datetime, timedelta

    # CN_TZ 惰性导入（勿升模块级）: `_today_key()`/本函数的回退路径依赖
    # `importlib.reload` 模拟 tz_utils 不可用（tests/audit_regression/
    # test_audit_xtquant_ts_20260812.py 曾因 #4946 升到模块级而 reload 中断）。
    from my_trader_pkg.common.tz_utils import CN_TZ

    try:
        d0 = datetime.strptime(start_time, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        # P2 (时序审计 2026-08-12): 默认 end 取 CN 日期 —— datetime.now().date()
        # 走 OS 本地时区, UTC 容器上会偏一天; 与 _today_key 同款修复.
        if end_time:
            d1 = datetime.strptime(end_time, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        else:
            try:
                from my_trader_pkg.common.tz_utils import now_cn

                d1 = now_cn().date()
            except (ImportError, AttributeError, ValueError):
                # 兜底: 仍走 tz_utils 权威常量, 禁止自建 +8 固定偏移.
                from my_trader_pkg.common.tz_utils import _CN_TZ

                d1 = datetime.now(_CN_TZ).date()
    except ValueError:
        return []
    if d1 < d0:
        return []
    days_per_seg = max(1, _XTDATA_PER_CALL_MAX // bars_per_day)
    segments: list[tuple[str, str]] = []
    cur = d0
    while cur <= d1:
        seg_end = min(cur + timedelta(days=days_per_seg - 1), d1)
        segments.append((cur.strftime("%Y%m%d"), seg_end.strftime("%Y%m%d")))
        cur = seg_end + timedelta(days=1)
    return segments


# (instrument_id, xt_period, trade_date) → 是否已触发过 download_history_data.
# xtdata 的 ``download_history_data(..., '', '')`` 第二次会增量更新（很快），
# 但首次拉一只新标的的全部历史会比较慢（几秒~几十秒）.缓存避免短时间内
# 同一标的反复触发整段下载.
# 行情侧审计 P1-2 修复 (2026-07-26): 键加交易日维度——旧实现 (code,period)
# 进程级永久缓存, 长驻进程的历史柱冻结在首次访问日, 次日不再增量下载,
# 前端 K 线当日段整体断档。同日命中仍走快路径, 跨日自动触发增量。
# 观察项登记 (2026-08-04 回测运行时审计): 去重锁仅进程级, 多回测子进程并发回补
# 同一标的同区间时会重复下载 (QMT 通道负载倍增); 并发全量重写同一日分片的原子性
# 依赖 xtquant 落盘行为、未确证, 需实测后决定是否引入跨进程文件锁。
_download_lock = threading.Lock()
# 键形态 (盲审 F-003 注解订正 2026-08-15): 全区间键 (inst, period, today),
# 精确区间键 (inst, period, "range", start, end, today)。含交易日维度 → 长驻
# 进程次日自动失效重下; 区间键每交易日新增若干、体量低速, 可接受无界增长。
_downloaded_keys: set[tuple] = set()


def _today_key() -> str:
    """当前交易日 (CN 时区; 支持 MT_TEST_NOW_CN 测试锚)。

    P2 (时序审计 2026-08-12): 回退路径改用 UTC+8 硬偏移替代 ``time.strftime``
    (OS 本地时区) —— 与 ``_stale_monitor_loop`` 同款时区一致性修复, 杜绝 UTC
    容器/云主机上 CN 交易日偏移一天的隐患。
    """
    try:
        from my_trader_pkg.common.tz_utils import now_cn

        return now_cn().strftime("%Y%m%d")
    except (ImportError, AttributeError, ValueError):
        import time as _t
        from datetime import timedelta as _td

        return _t.strftime("%Y%m%d", _t.gmtime(_t.time() + _td(hours=8).total_seconds()))


def _cn_day_key_from_ms(t_ms: int) -> str:
    """bar/tick 的 UTC 毫秒 → CN 日历日 YYYYMMDD（走 ``CN_TZ``，禁自建 +8）。"""
    from datetime import datetime

    from my_trader_pkg.common.tz_utils import CN_TZ

    return datetime.fromtimestamp(t_ms / 1000.0, tz=CN_TZ).strftime("%Y%m%d")


def _history_local_covers_end(rows: list[dict[str, Any]], end_time: str) -> bool:
    """本地末根 CN 日是否覆盖显式历史 ``end``；无法判定时视为未覆盖（继续回补）。"""
    if not rows or not end_time:
        return False
    last_t = 0
    for row in rows:
        raw = row.get("t")
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            continue
        t = int(raw)
        if t > last_t:
            last_t = t
    if last_t <= 0:
        return False
    return _cn_day_key_from_ms(last_t) >= end_time


def _on_hub_disconnect() -> None:
    """Hub 断连广播：清本地「已连」缓存，避免假阳性快路径."""
    global _conn_state
    with _connect_lock:
        _conn_state = (False, False)  # pragma: no mutate


def resolve_datadir_candidates() -> list[str]:
    """xtdata 本地数据目录候选列表（本地优先读盘的权威入口）.

    优先级（去重、仅保留真实存在的目录）:

    1. ``XTQUANT_DATA_DIR`` 环境变量（显式指定, 支持多路径用 ``;`` 分隔）;
    2. ``xtdata.get_data_dir()``（连接后默认目录, 即 userdata_mini/datadir,
       也是 download_history_data 的落地处）;
    3. 默认目录的「终端根目录/datadir」兄弟目录 —— 终端长期录制的海量历史
       （默认目录形如 ``<root>/userdata_mini/datadir`` 时取 ``<root>/datadir``）.

    全部失败（无 xtquant / 目录不存在）返回 ``[]``, 调用方退回服务器查询路径.
    """
    if not xtdata_available():
        return []
    out: list[str] = []

    from my_trader_pkg.env_utils import env_str

    def _push(p: str | None) -> None:
        if not p:
            return
        s = str(Path(p).expanduser()).rstrip("/\\")
        if s and s not in out:
            try:
                if Path(s).is_dir():
                    out.append(s)
            except OSError:  # pragma: no mutate — 非法路径字符不阻断候选解析
                logger.debug("候选数据目录判定失败按跳过: %r", s, exc_info=True)
                pass

    explicit = env_str("XTQUANT_DATA_DIR", "").strip()
    if explicit:
        for seg in explicit.split(";"):
            _push(seg.strip())

    default_dir = ""
    try:
        from xtquant import xtdata

        default_dir = str(xtdata.get_data_dir() or "")
    except Exception as e:
        logger.debug(f"[kline-xt] get_data_dir 失败: {e}")
    _push(default_dir)

    if default_dir:
        try:
            root = Path(default_dir).parent.parent
            _push(str(root / "datadir"))
        except Exception:  # pragma: no mutate
            logger.debug("终端根目录推导失败按仅保留默认目录: %r", default_dir, exc_info=True)
            pass
    return out


def _ensure_connected() -> bool:
    """经 connection_hub 幂等连接. 连接成功后缓存，失败时允许下次重试."""
    global _conn_state, _listener_registered
    # BUG-D7 修复: 仅在连接成功时才跳过，失败时允许重试
    if _conn_state[0] and _conn_state[1]:
        return True
    with _connect_lock:
        if _conn_state[0] and _conn_state[1]:
            return True
        _conn_state = (True, _conn_state[1])
        try:
            from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

            hub = get_hub()
            # 注册一次 disconnect listener（hub 内部去重）
            if not _listener_registered:
                hub.add_disconnect_listener(_on_hub_disconnect)
                _listener_registered = True
            connected = bool(hub.ensure_connected("history"))
        except Exception as e:
            logger.warning(f"[kline-xt] hub.ensure_connected(history) 失败: {e}")
            _conn_state = (False, _conn_state[1])  # 失败时允许下次重试
            return False
        _conn_state = (_conn_state[0], connected)
        if connected:
            logger.info("[kline-xt] xtdata 已连接（历史 K 线 fallback 可用）")
        else:
            logger.warning("[kline-xt] hub.ensure_connected(history) 返回未就绪")
            _conn_state = (False, _conn_state[1])  # 连接未就绪时允许下次重试
        return connected


def _to_xt_date(d: str | None) -> str:
    """YYYY-MM-DD → YYYYMMDD; 空串透传."""
    if not d:
        return ""
    return d.replace("-", "")


_HISTORY_DOWNLOAD_FLOOR = "19900101"  # 上交所 1990-12-19 开市, 用 1990-01-01 兜底覆盖所有 A 股 IPO


def _download_floor_for_period(xt_period: str) -> str:
    """下载地板按周期分档（行情侧审计 P2-5，2026-07-26）：

    - 分钟级（1m/5m/15m/30m/60m）：默认近 3 年（``MT_MARKET_DATA_KLINE_XTDATA_MINUTE_FLOOR``
      可覆盖）——25 年 1m 全量（百万级柱）首次下载会把 Web 共享线程池堵死。
    - 日/周/月/年级：保留 1990 全历史兜底（老票 IPO 首日可达）。
    """
    if xt_period in ("1m", "5m", "15m", "30m", "60m"):
        from my_trader_pkg.env_utils import env_str

        return env_str("MT_MARKET_DATA_KLINE_XTDATA_MINUTE_FLOOR", "20230101")
    if xt_period == "tick":
        # BUG-XTD-307（XTD 一轮 / DQ-E2-7 半项）: tick 无显式 start 时此前落
        # 1990 全历史地板 + incrementally=False —— count-only 探测请求也会触发
        # 海量全历史下载。对齐分钟地板策略（近 3 年，独立 env 可调）。
        from my_trader_pkg.env_utils import env_str

        return env_str("MT_MARKET_DATA_KLINE_XTDATA_TICK_FLOOR", "20230101")
    if xt_period in ("l2transaction", "l2order"):
        # XTAUD-A-01（上线前终审 2026-08-21）: L2 逐笔历史回补同族漏档 ——
        # 此前无显式区间时落 1990 全历史地板（缺陷），现对齐 tick/分钟级
        # 近 3 年地板策略（XP-015 规则防回归）。
        from my_trader_pkg.env_utils import env_str

        return env_str("MT_MARKET_DATA_KLINE_XTDATA_L2_FLOOR", "20230101")
    return _HISTORY_DOWNLOAD_FLOOR


def _max_span_days() -> int:
    """单次「默认地板」回补的最大跨度天数（env ``XTQUANT_DATA_MAX_SPAN_DAYS``）。

    ``<= 0``（默认）= 不限制 —— 与 ``XTQUANT_DATA_CACHE_MAX_GB`` 同款口径：能力先
    就位，阈值属客户环境决策，平台不预设。

    直读进程环境（``env_str_raw``）而非 ``env_str``：后者经 ConfigManager 第二
    优先级会把首启冻结快照里的旧值回声回来（``env_utils`` 登记的 2026-08-26
    实证），改了 env 不生效。
    """
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw("XTQUANT_DATA_MAX_SPAN_DAYS", "").strip()
    if not raw:
        return 0
    try:
        return int(float(raw))
    except ValueError:
        logger.warning("XTQUANT_DATA_MAX_SPAN_DAYS=%r 非法，按不限制处理", raw)
        return 0


def download_span_policy() -> dict[str, object]:
    """当前生效的「默认回补跨度上限」策略（只读；供运维 / 「关于」页查看）。

    ``max_span_days <= 0`` 表示**未启用**（平台默认）—— R10-B-2 只要求「约定上限」，
    具体阈值属客户环境决策。

    公开此查询面的理由：客户要能自己回答「我这台机器当前会把 1m 回补多长」，
    否则「上限」是个只能靠读代码才知道的隐藏行为。
    """
    cap = _max_span_days()
    return {"env": "XTQUANT_DATA_MAX_SPAN_DAYS", "max_span_days": cap, "enabled": cap > 0}


def _parse_ymd(value: str) -> date | None:
    """把 ``YYYYMMDD`` 解析成 ``date``；非法（长度/非数字/不存在的那一天）返回 ``None``。

    刻意**不用** ``datetime.strptime``：naive datetime 会触发 ruff ``DTZ007``，
    而本处只做「日历天差」运算，``date`` 已足够，没有时区语义可争议。
    解析失败由调用方按「无法判定」处理（原区间继续），不猜。
    """
    text = (value or "").strip()
    if len(text) != 8 or not text.isdigit():
        return None
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
    except ValueError:
        return None


def apply_span_cap(floor: str, end: str, *, xt_period: str, instrument_id: str) -> str:
    """给「默认地板」再套一层单次回补跨度上限（R10-B-2 缓存治理）。

    **只作用于默认地板，绝不作用于显式 ``start``**：显式区间是调用方（回测/Web）
    明确要求的范围，静默截短会改变回测结果 —— 那比「多占磁盘」严重得多。默认地板
    则是平台自己选的「近 3 年」兜底，把它截到客户能接受的长度正是 R10-B-2
    「约定下载跨度上限」的落点（客户跑一年回测可累积数十~数百 GB，根因就是每次
    默认回补都按整段地板下载）。

    截短时**必须留 WARNING**（含 env 名与前后区间）：静默截短会让「为什么数据少了」
    无从追溯，与「未知不当结论」同族纪律。
    """
    cap_days = _max_span_days()
    if cap_days <= 0 or not floor:
        return floor
    end_key = _to_xt_date(end) or _today_key()
    floor_d = _parse_ymd(floor)
    end_d = _parse_ymd(end_key)
    if floor_d is None or end_d is None:
        logger.warning(
            "[kline-xt] 回补跨度上限无法判定（floor=%r end=%r），按原区间继续",
            floor,
            end_key,
        )
        return floor
    if (end_d - floor_d).days <= cap_days:
        return floor
    capped = (end_d - timedelta(days=cap_days)).strftime("%Y%m%d")
    logger.warning(
        "[kline-xt] %s/%s 默认回补区间被 XTQUANT_DATA_MAX_SPAN_DAYS=%d 截短：%s → %s"
        "（行情缓存只增不减，见 R10-B-2）",
        instrument_id,
        xt_period,
        cap_days,
        floor,
        capped,
    )
    return capped


def _ensure_history_downloaded(
    instrument_id: str,
    xt_period: str,
    *,
    start: str = "",
    end: str = "",
) -> bool:
    """触发 ``xtdata.download_history_data`` 回补历史; 后续命中缓存跳过.

    旧实现传 ``start=''``: xtdata 按 ``incrementally=True`` 处理, 只补 "本地已有数据"
    之后的部分. 用户本地缓存通常只有近 10 年, 1999 上市的浦发银行 (600000.SH) 等老
    票拉不回 IPO 首日 → 6422 根日 K 砍成 2836 根. 改成显式传 ``19900101`` 让 xtdata
    回补整段历史 (首次单标的 ~0.1-2s, 已缓存的命中后续走得更快).

    ``start``/``end`` 非空（YYYYMMDD）时按**精确区间**回补（回测路径专用,
    避免分钟级全历史首次下载的百万级数据量）; tick 周期强制
    ``incrementally=False``（tick 按日分片, 增量语义不可靠）.

    E-B4 修复 (audit 2026-08-15, E 组预审): 精确区间回补原不做进程级缓存标记,
    分钟级分段回测每段 (3 年 1m ≈ 55 段) 各发一次同步回补 RPC, QMT 通道负载
    成倍放大. 现按 (标的, 周期, 区间) 建键: 同区间同进程只回补一次, 成功
    才标记 (保留 BUG-D8 失败重试语义).

    返回 ``True`` = 回补成功或已缓存; ``False`` = 失败/xtdata 不可用
    (调用方据此决定段内是否再尝试回补).
    """
    today = _today_key()
    # 无 start 时也必须带上 end：同日先历史 end 再空 end（覆盖今日）
    # 若共用 (inst, period, today) 会误判已回补，当日增量静默丢失。
    key = (
        (instrument_id, xt_period, "range", start, end, today)
        if start
        else (
            instrument_id,
            xt_period,
            end or "",
            today,
        )
    )
    with _download_lock:
        if key in _downloaded_keys:
            return True
    # BUG-D8 修复: 不在下载前标记缓存，下载失败时允许下次重试
    try:
        from xtquant import xtdata
    except ImportError:
        return False
    floor = start if start else _download_floor_for_period(xt_period)
    if not start:
        floor = apply_span_cap(floor, end, xt_period=xt_period, instrument_id=instrument_id)
    try:
        if xt_period == "tick":
            xtdata.download_history_data(instrument_id, xt_period, floor, end, incrementally=False)
        else:
            xtdata.download_history_data(instrument_id, xt_period, floor, end)
    except Exception as e:
        logger.warning(
            f"[kline-xt] download_history_data({instrument_id}, {xt_period}, "
            f"{floor}-{end}) 失败: {e}"
        )
        return False  # 下载失败，不标记缓存
    with _download_lock:  # 成功后才标记（含精确区间, E-B4）
        _downloaded_keys.add(key)
    return True


def _query_local_datadir(
    instrument_id: str,
    xt_period: str,
    *,
    start_time: str,
    end_time: str,
    count: int,
    fq: str = "none",
    prefer_download_dir: bool = False,
    fill_data: bool = True,
) -> Any:
    """逐候选 datadir 用 ``get_local_data`` 读本地缓存, 返回首个非空 DataFrame.

    无需终端在线（直读本地文件）; 全部落空/异常返回 ``None``.
    ``prefer_download_dir=True`` 时把 ``get_data_dir()``（回补落地处）提前，
    避免前置陈旧 ``XTQUANT_DATA_DIR`` 遮蔽当日增量（R3Z4-01）。

    ``fill_data``（20260929 24h 审计）: ``get_local_data`` 与服务器分支的
    ``get_market_data_ex`` 同有 ``fill_data`` 参数且**默认 True**（xtquant
    250807 ``xtdata.py``）—— 本地读不透传会把停牌/缺口照样向后填充成 0 量
    平价假柱，调用方 ``fill_data=False`` 口径被本地优先路径整面旁路。
    """
    dirs = resolve_datadir_candidates()
    if prefer_download_dir:
        landing = ""
        try:
            from xtquant import xtdata

            raw = xtdata.get_data_dir() or ""
            landing = str(Path(raw).expanduser()).rstrip("/\\") if raw else ""
        except Exception:
            landing = ""
        if landing:
            dirs = [landing] + [d for d in dirs if d != landing]
    if not dirs:
        return None
    try:
        from xtquant import xtdata
    except ImportError:
        return None
    for d in dirs:
        try:
            res = xtdata.get_local_data(
                field_list=[],
                stock_list=[instrument_id],
                period=xt_period,
                start_time=start_time,
                end_time=end_time,
                count=count,
                dividend_type=fq,
                fill_data=fill_data,
                data_dir=d,
            )
        except Exception as e:
            logger.debug(f"[kline-xt] get_local_data({instrument_id}, {xt_period}, {d}) 失败: {e}")
            continue
        df = res.get(instrument_id) if isinstance(res, dict) else None
        if df is not None:
            try:
                if len(df) > 0:
                    return df
            except TypeError:  # pragma: no mutate
                logger.debug("本地数据长度判定失败按跳过该目录: dir=%r", d, exc_info=True)
                pass
    return None


# P1 (pre-release audit 2026-08-08): OHLC 倒挂 (high < low) 丢弃计数 ——
# 桶聚合损坏信号, fail-close 丢该 bar; 计数 + 节流 warning 防静默吞错 (G3).
_ohlc_inverted_count = 0
_OHLC_INVERTED_LOG_INTERVAL = 100


def _record_ohlc_inverted(instrument_id: str, t_ms: int, h: float, low: float) -> None:
    global _ohlc_inverted_count
    _ohlc_inverted_count += 1
    if _ohlc_inverted_count % _OHLC_INVERTED_LOG_INTERVAL == 1:
        logger.warning(
            "[kline-xt] OHLC 倒挂丢弃 #%d: %s t=%d high=%r low=%r (桶聚合损坏信号)",
            _ohlc_inverted_count,
            instrument_id,
            t_ms,
            h,
            low,
        )


def _parse_bars_df(df: Any, instrument_id: str, period: str) -> list[dict[str, Any]]:
    """把 xtdata 返回的 OHLCV DataFrame 解析为 ``[{t,o,h,l,c,v}]`` 行列表（未排序）.

    NaN/Inf 兑底: pandas / xtdata 在停牌 / 集合竞价 / 数据缺口下可能下发 NaN 行,
    ``float(NaN or 0.0) == NaN`` (NaN truthy), 后续 ``c <= 0`` 守卫也漏
    (NaN<=0 是 False), 必须 ``math.isfinite`` 检查. volume 非有限或负值退回 0
    不丢图（画图侧 volume=0 不致命, 价格才关键）.

    P1 (pre-release audit 2026-08-08): OHLC 倒挂 (``high < low``) fail-close 丢弃.
    高低价倒挂是桶聚合/数据源损坏的确定性信号, 流入回测会污染高低点统计与
    前端 K 线渲染. 不做 h/l 互换修复 —— 无法判断哪一侧正确, 互换可能把
    开/收挤出新区间. 刻意**不**加 ``h >= max(o,c)`` / ``low <= min(o,c)``
    严格校验: 复权调整可能让开收微幅越界, 过严会误丢合法 bar.
    """
    bars: list[dict[str, Any]] = []
    try:
        cols = set(df.columns)
        needed = {"time", "open", "high", "low", "close", "volume"}
        if not needed.issubset(cols):
            logger.warning(f"[kline-xt] {instrument_id} 缺字段: 期望 {needed}, 实际 {cols}")
            return []
        for row in df.itertuples(index=False):
            t_raw = getattr(row, "time", None)  # pragma: no mutate
            if t_raw is None:
                continue
            try:
                t_ms = int(t_raw)
            except (TypeError, ValueError, OverflowError):
                logger.debug("K线行时间戳转换失败按跳过该行: %r", t_raw, exc_info=True)
                # P2 (pre-release audit 2026-08-08): int(float("inf")) 抛
                # OverflowError 而非 ValueError; 漏捕会被外层 except 吞掉整批
                # 返回 [] —— 单行坏数据放大成全量数据缺口.
                continue
            if t_ms <= 0:
                continue
            o = float(getattr(row, "open", 0.0) or 0.0)
            h = float(getattr(row, "high", 0.0) or 0.0)
            low = float(getattr(row, "low", 0.0) or 0.0)
            c = float(getattr(row, "close", 0.0) or 0.0)
            v_raw = float(getattr(row, "volume", 0.0) or 0.0)
            if not (
                math.isfinite(o) and math.isfinite(h) and math.isfinite(low) and math.isfinite(c)
            ):
                continue
            if c <= 0 or o <= 0 or h <= 0 or low <= 0:
                continue
            # P1 (pre-release audit 2026-08-08): 高低价倒挂 fail-close, 见 docstring.
            if h < low:
                _record_ohlc_inverted(instrument_id, t_ms, h, low)
                continue
            v = v_raw if (math.isfinite(v_raw) and v_raw >= 0) else 0.0
            bars.append({"t": t_ms, "o": o, "h": h, "l": low, "c": c, "v": v})
    except Exception as e:
        logger.warning(f"[kline-xt] 解析 DataFrame 失败 ({instrument_id}, {period}): {e}")
        return []
    return bars


def _finalize_bars(bars: list[dict[str, Any]], count: int) -> list[dict[str, Any]]:
    """按 t 升序排序并裁剪到 count 条（与前端聚合输出契约一致）."""
    bars.sort(key=lambda b: b["t"])
    if len(bars) > count:
        bars = bars[-count:]
    return bars


def _fetch_bars_once(
    instrument_id: str,
    xt_period: str,
    period: str,
    start_time: str,
    end_time: str,
    count: int,
    fq: str,
    *,
    download: bool = True,
    fill_data: bool = True,
    strict: bool = False,
) -> list[dict[str, Any]]:
    """单次区间查询: 本地 datadir 直读优先, 落空走连接+回补+服务器查询.

    任何失败路径返回 ``[]`` (既有契约); AUD-E2-504 例外: 本地已有 bars 且仅因
    服务器路径失败时, 回退返回本地 bars (宁旧勿空)。返回未排序未裁剪的行列表.

    ``download=False``: 跳过回补 (E-B4 全区间已回补时, 段循环不再逐段回补).

    ``fill_data=False`` (XA-G5-04, 2026-09-22): 停牌/缺口不向后填充假 bar。
    默认 True 保现状（K 线画图侧口径）；回测消费方必须传 False，
    停牌假 bar 喂回测引擎会污染成交与指标（台账 G5-04 / ED-D03）。
    """
    local_df = _query_local_datadir(
        instrument_id,
        xt_period,
        start_time=start_time,
        end_time=end_time,
        count=count,
        fq=fq,
        fill_data=fill_data,  # 20260929 24h 审计: 本地读与服务器分支同口径
    )
    # AUD-E2-504 (PR #3543 独立复审 2026-08-17): 保留本地命中结果供服务器路径
    # 失败时回退 —— E2-403 改动后 end 覆盖今日时不再短路, 若 hub 断连
    # (_ensure_connected 失败) 或服务器查询失败仍返回 [], 本地已有的历史
    # bars 被整体丢弃, 上游 kline_aggregator 会掉 synthetic 假柱兜底 ——
    # 盘中断连时前端从「真实但缺今日」劣化为「全空或合成假柱」。宁旧勿假。
    local_bars: list[dict[str, Any]] = []
    if local_df is not None:
        bars = _parse_bars_df(local_df, instrument_id, period)
        # 只在「显式历史区间且 end < 今日」时短路。end_time 空串 / None
        # （前端默认、end_date=None）表示区间覆盖到今日，不得当历史短路，
        # 否则盘中刷新本地停在昨日时当日 K 线静默缺失（R3Z-01）。
        if (
            bars
            and end_time
            and end_time < _today_key()
            and _history_local_covers_end(bars, end_time)
        ):
            # BUG-E2-403: 仅显式历史区间可短路。末根未覆盖 end 时继续回补，
            # 避免本地任意非空（哪怕 1 根）把缺口钉死。完整缓存仍短路。
            return bars
        local_bars = bars

    downloaded = False

    def _fallback_local(reason: str) -> list[dict[str, Any]]:
        # R3Z5-01：回补成功后优先读落地目录，避免前置陈旧 XTQUANT_DATA_DIR 遮蔽当日 bar。
        if downloaded:
            fresh_df = _query_local_datadir(
                instrument_id,
                xt_period,
                start_time=start_time,
                end_time=end_time,
                count=count,
                fq=fq,
                prefer_download_dir=True,
                fill_data=fill_data,  # 20260929 24h 审计: 回退本地读同口径
            )
            if fresh_df is not None:
                fresh_bars = _parse_bars_df(fresh_df, instrument_id, period)
                if fresh_bars:
                    # 服务器失败被静默吞掉违反可观测性(P45): 回退路径必须留痕。
                    logger.warning(
                        f"[kline-xt] {instrument_id} {period} 服务器路径失败({reason}), "
                        f"回退改读落地目录 {len(fresh_bars)} 条 bars（回补后最新, R3Z5-01）"
                    )
                    return fresh_bars
        if local_bars:
            logger.warning(
                f"[kline-xt] {instrument_id} {period} 服务器路径失败({reason}), "
                f"回退返回本地 {len(local_bars)} 条 bars（可能缺当日新数据, 宁旧勿空）"
            )
            return local_bars
        return []

    if not _ensure_connected():
        if strict:
            raise ConnectionError("xtdata 历史数据连接失败")
        return _fallback_local("hub 未连接")

    try:
        from xtquant import xtdata
    except ImportError as exc:
        if strict:
            raise RuntimeError("xtquant SDK 不可用") from exc
        return _fallback_local("xtquant 不可用")

    if download:
        downloaded = bool(
            _ensure_history_downloaded(instrument_id, xt_period, start=start_time, end=end_time)
        )
        if strict and not downloaded:
            raise RuntimeError("xtdata 历史数据下载失败")
    else:
        # E-B4 全区间已回补：失败回退仍读落地目录，避免陈旧 XTQUANT_DATA_DIR 遮蔽。
        downloaded = True

    try:
        result = xtdata.get_market_data_ex(
            ["time", "open", "high", "low", "close", "volume"],
            [instrument_id],
            period=xt_period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=fq,
            fill_data=fill_data,  # pragma: no mutate  # XA-G5-04: 由调用方口径决定（回测 False）
        )
    except Exception as e:
        logger.warning(f"[kline-xt] get_market_data_ex({instrument_id}, {period}) 失败: {e}")
        if strict:
            raise RuntimeError(f"xtdata 历史数据查询失败: {instrument_id} {period}") from e
        return _fallback_local("get_market_data_ex 异常")

    if not isinstance(result, dict):
        if strict:
            raise ValueError("xtdata 历史数据查询返回非 dict")
        return _fallback_local("结果非 dict")
    df = result.get(instrument_id)
    if df is None:
        if strict:
            raise ValueError(f"xtdata 历史数据查询缺少标的条目: {instrument_id}")
        return _fallback_local("无该标的条目")
    try:
        if len(df) == 0:
            if strict:
                return []
            return _fallback_local("服务器返回空")
    except TypeError as exc:
        if strict:
            raise ValueError("xtdata 历史数据查询结果不可测长") from exc
        return _fallback_local("返回不可测长")

    parsed = _parse_bars_df(df, instrument_id, period)
    if parsed:
        return parsed
    if strict:
        raise ValueError(f"xtdata 历史柱解析失败: {instrument_id} {period}")
    return _fallback_local("服务器返回不可解析")


def get_kline_bars_via_xtdata(
    instrument_id: str,
    period: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 480,  # pragma: no mutate
    fq: str = "none",
    fill_data: bool = True,
    strict: bool = False,
) -> list[dict[str, Any]]:
    """从 xtdata 拉历史 OHLCV 柱线.

    默认所有失败路径都返回 ``[]``（不抛异常），调用方在 fallback 链里串接。
    ``strict=True`` 时连接、SDK、查询和解析失败直接抛出异常；合法空结果仍返回
    ``[]``，便于上层发送带身份信息的空响应。

    Args:
        instrument_id: 标的代码，如 ``600000.SH``（xtdata 用同样的格式）
        period: ``1m`` / ``5m`` / ``15m`` / ``30m`` / ``60m`` / ``1d`` /
            ``1w`` / ``1M`` (xtdata: ``1mon``) / ``1y``
        start_date / end_date: ``YYYY-MM-DD``，空表示由 ``count`` 控制
        limit: 最大返回条数（透传给 xtdata 的 ``count``）
        fq: 复权类型 ``none`` / ``front`` / ``back``, 默认 ``none``. 未知值
            退回 ``none`` (而非抛异常 — fallback 链不应因 fq 拼写挂掉整张图).
        fill_data: 停牌/缺口是否向后填充假 bar。默认 ``True``（K 线画图口径，
            保现状）；**回测消费方必须传 ``False``** —— 假 bar 喂回测引擎会
            污染成交与指标（XA-G5-04 / ED-D03, 2026-09-22）.

    Returns:
        ``[{"t": ms, "o": open, "h": high, "l": low, "c": close, "v": volume}, ...]``
        按时间升序. 取不到数据返回空列表.

    数据路径（2026-08-04 改造）:
    1. 本地优先: 逐候选 datadir 用 ``get_local_data`` 直读本地缓存（无需终端在线）;
    2. 本地落空: 连接 + ``download_history_data`` 按精确区间实时回补 +
       ``get_market_data_ex`` 服务器查询.
    """
    if not xtdata_available():
        if strict:
            raise RuntimeError("xtdata SDK 不可用")
        return []
    xt_period = _PERIOD_MAP.get(period)
    if xt_period is None:
        if strict:
            raise ValueError(f"不支持的 xtdata 周期: {period}")
        return []
    if fq not in _FQ_ALLOWED:
        fq = "none"

    start_time = _to_xt_date(start_date)
    end_time = _to_xt_date(end_date)
    # P0 修复 (2026-08-04): 总量上限走 MT_BACKTEST_MAX_BARS (默认 200000),
    # 不再用 min(limit, 5000) 静默截断分钟级长区间; 分钟级/日线 + 显式区间时
    # 按时间段分页拉取并拼接去重 (_plan_segments).
    limit_total = max(1, min(int(limit), _max_backtest_bars()))

    segments = _plan_segments(xt_period, start_time, end_time)
    if not segments:
        # 单次查询路径: 无 start_time (count 语义) 或日线及以上周期
        # (5000 柱 ≈ 96 年周线, 无需分段; 日线已入分段表, 见 BUG-BT-301).
        bars = _fetch_bars_once(
            instrument_id,
            xt_period,
            period,
            start_time,
            end_time,
            max(1, min(limit_total, _XTDATA_PER_CALL_MAX)),
            fq,
            fill_data=fill_data,
            strict=strict,
        )
        if not bars:
            return []
        return _finalize_bars(bars, limit_total)

    # 分钟级/日线 + 显式区间: 按时间段分页拉取, 突破单次 5000 柱限制.
    # E-B4: 本地全空时先做一次**全区间**回补再逐段查询 —— 旧实现每段各发一次
    # 同步回补 RPC (3 年 1m ≈ 55 段 → 55 次下载), QMT 通道负载成倍放大。
    # 本地探针命中 (已有部分缓存) 则维持逐段回补, 只补缺失段。
    hoisted = False
    probe_df = _query_local_datadir(
        instrument_id,
        xt_period,
        start_time=start_time,
        end_time=end_time,
        count=1,
        fq=fq,
        fill_data=fill_data,  # 20260929 24h 审计: 探针与正式读同口径
    )
    if probe_df is None and _ensure_connected():
        hoisted = _ensure_history_downloaded(
            instrument_id, xt_period, start=start_time, end=end_time
        )
        if strict and not hoisted:
            raise RuntimeError("xtdata 历史数据下载失败")
    elif strict and probe_df is None:
        raise ConnectionError("xtdata 历史数据连接失败")

    merged: dict[int, dict[str, Any]] = {}
    for seg_start, seg_end in segments:
        seg_bars = _fetch_bars_once(
            instrument_id,
            xt_period,
            period,
            seg_start,
            seg_end,
            _XTDATA_PER_CALL_MAX,
            fq,
            download=not hoisted,
            fill_data=fill_data,
            strict=strict,
        )
        for b in seg_bars:
            merged[b["t"]] = b  # 按 t 去重 (相邻段边界可能重叠)
    if not merged:
        return []
    bars = list(merged.values())
    if len(bars) > limit_total:
        logger.warning(
            f"[kline-xt] {instrument_id} {period} 请求柱数 {len(bars)} 超过上限 "
            f"{limit_total} (MT_BACKTEST_MAX_BARS), 按区间截断并保留尾部最新数据"
        )
    return _finalize_bars(bars, limit_total)


def _parse_tick_df(df: Any, instrument_id: str) -> list[dict[str, Any]]:
    """把 xtdata tick DataFrame 解析为回测可用的行列表（未排序）.

    输出字段: ``t``(ms) / ``last`` / ``open`` / ``high`` / ``low`` / ``bid`` / ``ask`` /
    ``bid_vol`` / ``ask_vol`` / ``volume`` / ``amount``. 价格非有限或 last<=0 丢弃;
    bid/ask 非有限或 <=0 退回到 last（零价差报价, NT QuoteTick 可接受 bid==ask）.
    """
    ticks: list[dict[str, Any]] = []
    try:
        cols = set(df.columns)
        if "time" not in cols or "lastPrice" not in cols:
            logger.warning(f"[kline-xt] tick 缺字段 ({instrument_id}): {sorted(cols)[:12]}...")
            return []

        def _f(row: Any, name: str, default: float = 0.0) -> float:
            # P2 (pre-release audit 2026-08-08): 非有限值 (NaN/Inf) 归 default ——
            # ``NaN or default`` 因 NaN truthy 会原样透传; open/high/low 下游
            # 无 isfinite 守卫, 脏值会直接进回测 tick 行污染高低点统计。
            # G4 (2026-08-16): 负值同归 default —— 价格/量/额字段语义非负,
            # 对齐 _parse_bars_df 的 OHLC >0 口径。
            # 对已守卫字段 (last/bid/ask/vol/amount) 行为等价: 归 default 后
            # 仍走各自原有回退分支 (last<=0 丢行 / bid/ask 退回 last / 量额归 0)。
            try:
                f = float(getattr(row, name, default) or default)
            except (TypeError, ValueError):  # pragma: no mutate
                return default
            return f if (math.isfinite(f) and f >= 0.0) else default

        for row in df.itertuples(index=False):
            t_raw = getattr(row, "time", None)
            if t_raw is None:
                continue
            try:
                t_ms = int(t_raw)
            except (TypeError, ValueError, OverflowError):
                logger.debug("tick 行时间戳转换失败按跳过该行: %r", t_raw, exc_info=True)
                # P2 (pre-release audit 2026-08-08): int(float("inf")) 抛
                # OverflowError 而非 ValueError; 漏捕会被外层 except 吞掉整批
                # 返回 [] —— 单行坏数据放大成全量数据缺口.
                continue
            if t_ms <= 0:
                continue
            last = _f(row, "lastPrice")
            if not math.isfinite(last) or last <= 0:
                continue
            bid = _f(row, "bidPrice")
            ask = _f(row, "askPrice")
            bid = bid if (math.isfinite(bid) and bid > 0) else last
            ask = ask if (math.isfinite(ask) and ask > 0) else last
            if ask < bid:
                bid, ask = ask, bid  # 盘口倒挂时交换, 保证 bid<=ask
            bid_vol = _f(row, "bidVol")
            ask_vol = _f(row, "askVol")
            vol = _f(row, "volume")
            amt = _f(row, "amount")
            ticks.append(
                {
                    "t": t_ms,
                    "last": last,
                    "open": _f(row, "open"),
                    "high": _f(row, "high"),
                    "low": _f(row, "low"),
                    "bid": bid,
                    "ask": ask,
                    "bid_vol": bid_vol if (math.isfinite(bid_vol) and bid_vol >= 0) else 0.0,
                    "ask_vol": ask_vol if (math.isfinite(ask_vol) and ask_vol >= 0) else 0.0,
                    "volume": vol if (math.isfinite(vol) and vol >= 0) else 0.0,
                    "amount": amt if math.isfinite(amt) else 0.0,
                }
            )
    except Exception as e:
        logger.warning(f"[kline-xt] 解析 tick DataFrame 失败 ({instrument_id}): {e}")
        return []
    return ticks


def get_tick_data_via_xtdata(
    instrument_id: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 200_000,  # pragma: no mutate
) -> list[dict[str, Any]]:
    """从 xtdata 拉历史 tick（回测 tick 级真实数据通道）.

    数据路径与 ``get_kline_bars_via_xtdata`` 同构:
    1. 本地优先: 逐候选 datadir 直读（终端录制的按日 tick 分片）;
    2. 本地落空: 连接 + ``download_history_data(period='tick', incrementally=False)``
       实时回补（落地默认目录）后二次查询.

    所有失败路径都返回 ``[]``（不抛异常），调用方在 fallback 链里串接.

    Args:
        instrument_id: 标的代码, 如 ``600000.SH``
        start_date / end_date: ``YYYY-MM-DD``
        limit: 最大返回条数（防超长区间爆内存）

    Returns:
        按时间升序的 tick 行列表（字段见 ``_parse_tick_df``）.
    """
    if not xtdata_available():
        return []
    start_time = _to_xt_date(start_date)
    end_time = _to_xt_date(end_date)
    count = max(1, int(limit))

    # P0 修复 (2026-08-04): 旧实现 count=-1 全量读入后才裁剪, 超长区间爆内存.
    # 现在把实际 count 传给本地直读; get_local_data 的 count 语义不保证精确裁剪,
    # 解析后仍立即流式裁剪并记 warning.
    local_df = _query_local_datadir(
        instrument_id,
        "tick",
        start_time=start_time,
        end_time=end_time,
        count=count,
    )
    local_ticks: list[dict[str, Any]] = []
    if local_df is not None:
        ticks = _parse_tick_df(local_df, instrument_id)
        if ticks:
            ticks.sort(key=lambda r: r["t"])
            if len(ticks) > count:
                logger.warning(
                    f"[kline-xt] tick 本地直读返回 {len(ticks)} 行超过 limit={count} "
                    f"({instrument_id}), 解析后流式裁剪保留尾部最新"
                )
                ticks = ticks[-count:]
            # 与 _fetch_bars_once 同口径：仅显式历史区间（end 非空且 < 今日）短路。
            # 空 end / end 覆盖今日时继续回补，否则盘中当日 tick 静默缺失（R3Z2-02）。
            if end_time and end_time < _today_key() and _history_local_covers_end(ticks, end_time):
                return ticks
            local_ticks = ticks

    if not _ensure_connected():
        return local_ticks

    downloaded = _ensure_history_downloaded(instrument_id, "tick", start=start_time, end=end_time)

    local_df2 = _query_local_datadir(
        instrument_id,
        "tick",
        start_time=start_time,
        end_time=end_time,
        count=count,
        prefer_download_dir=downloaded,
    )
    if local_df2 is None:
        return local_ticks
    ticks = _parse_tick_df(local_df2, instrument_id)
    if not ticks:
        return local_ticks
    ticks.sort(key=lambda r: r["t"])
    if len(ticks) > count:
        logger.warning(
            f"[kline-xt] tick 回补查询返回 {len(ticks)} 行超过 limit={count} "
            f"({instrument_id}), 解析后流式裁剪保留尾部最新"
        )
        ticks = ticks[-count:]
    return ticks


def _reset_connection_state_for_tests() -> None:
    """仅供测试使用：清空连接缓存与下载记忆，让下一次调用重新尝试."""
    global _conn_state, _listener_registered
    with _connect_lock:
        _conn_state = (False, False)  # pragma: no mutate
        _listener_registered = False  # pragma: no mutate
    with _download_lock:
        _downloaded_keys.clear()


# ─────────────────────────────────────────────────────────────────────────────
# Level2 逐笔历史查询（2026-08-10 移植）—— get_l2_transaction / get_l2_order
# ─────────────────────────────────────────────────────────────────────────────

_L2_GETTERS: dict[str, str] = {
    "l2transaction": "get_l2_transaction",
    "l2order": "get_l2_order",
}


def _ndarray_rows_to_dicts(arr: Any, instrument_id: str) -> list[dict[str, Any]]:
    """把 xtdata ``get_l2_*`` 返回的结构化 np.ndarray 转 ``list[dict]``.

    结构化数组的列名取 ``arr.dtype.names``；行内 ``None`` / ``NaN`` / ``Inf`` / 负值
    数值字段按 0 兜底（G5, 2026-08-16: L2 价格/量/额语义非负; 与 ``_parse_bars_df``
    的清洗口径一致, 不丢行）。
    非结构化 / 空数组 / 解析异常一律返回 ``[]``（既有 fallback 契约）。
    """
    if arr is None:
        return []
    try:
        names = getattr(getattr(arr, "dtype", None), "names", None)
    except Exception:  # pragma: no mutate
        return []
    if not names:
        return []
    out: list[dict[str, Any]] = []
    try:
        for row in arr:
            rec: dict[str, Any] = {"code": instrument_id}
            for n in names:
                v = row[n]
                # BUG-XTD-311（XTD 一轮）: numpy 标量先归一为 Python 原生类型，
                # 再统一做 isfinite/负值清洗 —— 此前 np.float32 等走 else 分支
                # 只 item() 透传，脏值（NaN/负）穿透到下游 dict。
                _item = getattr(v, "item", None)
                if callable(_item):
                    v = _item()
                if v is None:
                    v = 0
                elif isinstance(v, bool):
                    pass
                elif isinstance(v, (int, float)) and (not math.isfinite(float(v)) or v < 0):
                    v = 0 if isinstance(v, int) else 0.0
                rec[n] = v
            out.append(rec)
    except Exception as e:
        logger.warning(f"[kline-xt] L2 结构化数组解析失败 ({instrument_id}): {e}")
        return []
    return out


def _fetch_l2_period_once(
    instrument_id: str,
    period: str,
    *,
    start_time: str,
    end_time: str,
    count: int,
) -> list[dict[str, Any]]:
    """单次 Level2 逐笔历史查询：download 回补 + ``get_l2_*`` 查询.

    任何失败路径返回 ``[]``（与 ``get_kline_bars_via_xtdata`` 契约一致）。
    SDK 备注「需要缓存中有接收过的数据才能获取到」—— 先按周期触发
    ``download_history_data`` 回补，再查询；查询仍空则放行空列表。
    """
    if not _ensure_connected():
        return []
    try:
        from xtquant import xtdata
    except ImportError:
        return []
    getter = _L2_GETTERS.get(period)
    if getter is None:
        return []
    try:
        # XTAUD-A-01: 无显式 start 时走 _download_floor_for_period 分档地板
        # (l2transaction/l2order 近 3 年)，不再硬编码 1990 全历史。
        xtdata.download_history_data(
            instrument_id,
            period,
            start_time or _download_floor_for_period(period),
            end_time,
            incrementally=False,
        )
    except Exception as e:
        logger.warning(f"[kline-xt] download_history_data({instrument_id}, {period}) 失败: {e}")
    try:
        result = getattr(xtdata, getter)(
            field_list=[],
            stock_code=instrument_id,
            start_time=start_time,
            end_time=end_time,
            count=count,
        )
    except Exception as e:
        logger.warning(f"[kline-xt] {getter}({instrument_id}) 失败: {e}")
        return []
    return _ndarray_rows_to_dicts(result, instrument_id)


def _get_l2_period_via_xtdata(
    instrument_id: str,
    period: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 200_000,
) -> list[dict[str, Any]]:
    """从 xtdata 拉历史 Level2 逐笔数据（逐笔成交/逐笔委托通用入口）.

    数据路径: 连接 + ``download_history_data`` 回补 + ``get_l2_transaction`` /
    ``get_l2_order`` 查询。所有失败路径返回 ``[]``。

    Args:
        instrument_id: 标的代码，如 ``600000.SH``
        period: ``l2transaction`` 或 ``l2order``
        start_date / end_date: ``YYYY-MM-DD``
        limit: 最大返回条数（防超长区间爆内存）

    Returns:
        按时间升序的逐笔 dict 列表（原始字段名 + ``code`` 键）.
    """
    if not xtdata_available():
        return []
    if period not in _L2_GETTERS:
        return []
    start_time = _to_xt_date(start_date)
    end_time = _to_xt_date(end_date)
    count = max(1, int(limit))
    rows = _fetch_l2_period_once(
        instrument_id,
        period,
        start_time=start_time,
        end_time=end_time,
        count=count,
    )
    if not rows:
        return []
    rows.sort(key=lambda r: _row_time_ms(r))
    if len(rows) > count:
        rows = rows[-count:]
    return rows


def _row_time_ms(row: dict[str, Any]) -> int:
    """L2 逐笔行的时间字段（``time``，ms）安全取整；缺失/非法 → 0."""
    raw = row.get("time")
    if raw is None or isinstance(raw, bool):
        return 0
    try:
        t = int(raw)
    except (TypeError, ValueError, OverflowError):
        return 0
    return max(0, t)


def get_l2_transaction_data_via_xtdata(
    instrument_id: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 200_000,
) -> list[dict[str, Any]]:
    """从 xtdata 拉历史 Level2 逐笔成交（``get_l2_transaction``）.

    字段: ``time``(ms) / ``price`` / ``volume`` / ``amount`` / ``tradeIndex`` /
    ``buyNo`` / ``sellNo`` / ``tradeType`` / ``tradeFlag``（原始字段名，
    见 ``.trae/rules/xtquant_xtdata_api.md`` §1282-1294）。
    """
    return _get_l2_period_via_xtdata(
        instrument_id,
        "l2transaction",
        start_date=start_date,
        end_date=end_date,
        limit=limit,
    )


def get_l2_order_data_via_xtdata(
    instrument_id: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 200_000,
) -> list[dict[str, Any]]:
    """从 xtdata 拉历史 Level2 逐笔委托（``get_l2_order``）.

    字段: ``time``(ms) / ``price`` / ``volume`` / ``entrustNo`` / ``entrustType`` /
    ``entrustDirection``（原始字段名，见 ``.trae/rules/xtquant_xtdata_api.md``
    §1271-1280）。
    """
    return _get_l2_period_via_xtdata(
        instrument_id,
        "l2order",
        start_date=start_date,
        end_date=end_date,
        limit=limit,
    )


__all__ = [
    "_reset_connection_state_for_tests",
    "get_kline_bars_via_xtdata",
    "get_l2_order_data_via_xtdata",
    "get_l2_transaction_data_via_xtdata",
    "get_tick_data_via_xtdata",
    "resolve_datadir_candidates",
]
