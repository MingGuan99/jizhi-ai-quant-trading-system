"""盘后行情增量同步批（intel 数据面共享基础设施，C-B01-1，2026-09-11）。

本批负责 1d/1m 增量下载（统一近 N 日、一次全量列表；1m 禁分批串行）、下载后覆盖率校验
（<95% 响亮降级）、主批/16:05 重试共用单实例互斥，以及非交易日/未收盘/未来日日期闸。
CLI: ``python -m my_trader_pkg.intel.market_data_sync [--date YYYYMMDD] [--lookback N]``
"""

from __future__ import annotations

import datetime as _dt
import faulthandler
import logging
import math
import os
import tempfile
import time as _time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Callable

import psutil
import pandas as pd

from my_trader_pkg.common import singleflight
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.intel.market_data_sync_gate import (
    MARKET_CLOSE,
    coverage_bar_day,
    gate_date as _gate_date,
    gate_skip_code as _gate_skip_code,
    is_confirmed_suspension,
    skip_result as _skip_result,
)
from my_trader_pkg.intel.market_data_sync_probe import preflight as _xtdata_preflight
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.market_data_sync")

# 默认窗口（自然日）：1d 覆盖潜在多日滞后 + 周末；1m 日更近 1 日
_1D_LOOKBACK_DAYS = 10
# 1m 回看 3 个自然日: 周一窗口覆盖周五 (失败日/周末缺口自愈); 实测 2 日窗
# 全市场 ~26min, 3 日窗 ~39min < 1m 硬限 45min < watchdog 窗口 80min
_1M_LOOKBACK_DAYS = 3
_DEFAULT_MIN_COVERAGE = 0.95  # 有当日 1d bar 的码数占比下限（响亮降级阈值）
# 读取侧覆盖率下限（共享权威，供 ms_scan 等复用）：取 0.9 而非下载侧 0.95，
# 因读取样本含停牌/临停码；健康日实测 ≈1.000，陈旧面 8/5219 ≈0.002，量级裕度足够。
FEED_COVERAGE_MIN = 0.9
# 分段下载硬限（秒）—— SDK 无超时，必须有护栏。2026-09-11 生产实测：1d 全市场
# 5220 码 230s；1m 全市场 ≥26min（480s 统一硬限曾把 1m 段击杀且心跳未写）。
_TIMEOUT_BY_PERIOD = {"1d": 900, "1m": 2700}
_DEFAULT_TIMEOUT_S = 900  # 未知周期的兜底硬限
# 阶段间服务端收尾静默期: SDK 返回≠服务端收尾, 同毫秒撞收尾窗口的新请求被吞（dlseq:21818 形态）——证据与时长依据见 Bug 库同名模式卡。
_SETTLE_AFTER_DOWNLOAD_S = 60.0
# 硬限转储文件（进程级句柄，见 _faulthandler_dump_target）；无头批无 sys.stderr fd，
# 必须显式给一个真实 fd 的文件，否则 dump_traceback_later 武装失败 = 零硬限。
_DUMP_LOG_NAME = "faulthandler_hard_limit.log"
_DUMP_FILE: Any = None
_BATCH = 500  # 覆盖率校验单批码数（与 board_series 同量级）
_SECTOR_ALL_A = "沪深A股"
# 指数 1d 清单 (§6.4 第三条强制修正「指数红 + 主线集中度骤降」的数据面, 2026-09-12 裁决 A+C)。
# **必须显式后缀**: 裸码 `000001` 经 route_plain_to_xt_symbol 会路由成 000001.SZ
# (平安银行) —— 指数与个股同号异市场, 裸码会串标的 (实测)。
# **消费侧闭环 (2026-09-13)**: 清单外的指数不会被本批下载 → 本地只靠终端自录、**滞后**
# (实测: 000300.SH 滞后 12 个交易日、000905.SH 12 个、000688.SH 15 个; 清单内三只全部当日)。
# 大盘闸 (§9.3) 与 market_state 指数面读的 000300.SH 一度因此读到陈旧收盘 → FTD/派发日
# 与弱市档 (-5%/-8%) 档位失真。故纪律: **消费侧用到的指数必须在本清单内**, 由钉子
# ``test_all_consumed_index_symbols_are_downloaded`` 机械保证 (防新增消费方漏登记)。
INDEX_DAILY_NAMES = {
    "000001.SH": "上证综指",
    "399001.SZ": "深证成指",
    "399006.SZ": "创业板指",
    "000300.SH": "沪深300",
    "000905.SH": "中证500",
    "000688.SH": "科创50",
}
_INDEX_SYMBOLS = tuple(INDEX_DAILY_NAMES)
# 指数 1m 下载清单 (MSAS V 面 1m 日内波动注记腿数据面, §5.1/§5.4.7; 2026-09-13
# 探测实证: 终端自录指数 1m 断更 (09-09 10:46 止) 且 userdata_mini 无指数 1m →
# 消费侧必须由本批下载, 与「消费的指数必须进 1d 清单」同纪律; 清单 ⊆ 1d 清单
# (1d 数据面已由 _INDEX_SYMBOLS 覆盖)。消费方 = market_state/constants.V_INDEX_SYMS。
_INDEX_1M_SYMBOLS = ("000001.SH", "399006.SZ", "000688.SH")

# ── 单实例互斥（R3-13, 2026-09-13；RD-001/A-6 换芯 common.singleflight）──
# 15:40 主批与 16:05 重试批共用本模块：仅靠前置覆盖率闸无法互斥 —— 主批仍在
# 下载时覆盖率未达标, 重试批会再起一次全量下载, 两个 download_history_data2
# 并发 = XP-018 的 QMT 端排队阻塞挂死形态（首个暴露窗口 2026-09-14）。
# 互斥形态 = O_EXCL 原子预留 + 判活接管（共享单飞原语, 实现唯一权威家 =
# common/singleflight.py）。判活用 psutil.pid_exists + create_time 双证
# （禁裸 pid 比对, 防 pid 复用误判）。
_LOCK_FNAME = "market_data_sync.lock"
# 等待上限（秒）: 主批实测最坏 ≈ 1d 900s + 1m 2700s + 指数 900s ≈ 76min, 但
# 典型尾段 26~39min（1m 实测）—— 等 40min 覆盖「1d 未就绪需重下」的常见情形,
# 再长视为主批异常交 watchdog/哨兵处置; 重试批自身 16:05 + 40min + 下载 ~5min
# 仍落在 watchdog 80min 窗口内。
_BUSY_WAIT_MAX_S = 2400.0
_BUSY_POLL_INTERVAL_S = 5.0
# 空/半写 pid 文件视为「对手预留中」的新鲜度窗口（A-6 收敛: 唯一权威 =
# common.singleflight.EMPTY_RESERVE_GRACE_S, 原 30s 取严统一 60s）。
_RESERVE_GRACE_SEC = singleflight.EMPTY_RESERVE_GRACE_S
# pid 与进程 create_time 的容差（秒）—— A-6 收敛: 唯一权威 =
# common.singleflight.CREATE_TIME_TOL_S（原 2.0 取严统一 1.0: 同一进程记录
# 与读取时刻的微小误差远小于 1s, 更严窗口进一步压 pid 复用误判面）。
_CREATE_TIME_TOL_S = singleflight.CREATE_TIME_TOL_S


def _resolve_symbols(xtdata: Any) -> list[str]:
    """全市场 A 股带后缀码（SH/SZ/BJ）。空则抛 RuntimeError（批须可见失败）。"""
    syms = list(xtdata.get_stock_list_in_sector(_SECTOR_ALL_A) or [])
    if not syms:
        raise RuntimeError(f"全市场代码清单为空 (get_stock_list_in_sector({_SECTOR_ALL_A}))")
    return syms


def feed_day_stats(
    day_counts: Mapping[str, int], target: str, *, at_least: bool = False
) -> tuple[str, int, int]:
    """新鲜度判据（数据面唯一权威，禁极值代理 —— 规则 pool_write_retract_guard §2.6）。

    ``day_counts`` = {末根 bar 日期 (YYYYMMDD): 码数} → (有效数据日, 目标日覆盖数, 样本数)。

    - **有效数据日 = 众数**（数据源实际报告到哪一天，由在交易的多数码主导）；
    - ``at_least=False``（当日模式）：覆盖 = 末根 == target；
    - ``at_least=True``（回补模式）：覆盖 = 末根 >= target（数据覆盖该日即可）。

    **禁 ``max(...)``/``any(...)``/首个元素表征总体就绪**：2026-09-07/09-09~09-11
    温度计实证 —— 5219 码中仅个别码有当日 bar、多数止于旧日时 ``max`` 仍等于业务日
    → 闸放行 → 落盘读数出自异质陈旧混合面（C2 落盘 −204~−207 vs 真值 +253/+119/
    −771/−1583）。众数使「当日未批量交付」可见，覆盖率比例使「部分陈旧」也可见；
    平票（两个日期各半）由调用方的覆盖率阈值兜底。
    """
    total = sum(day_counts.values())
    if not total:
        return "", 0, 0
    feed_day = max(day_counts.items(), key=lambda kv: kv[1])[0]
    fresh = (
        sum(n for d, n in day_counts.items() if d >= target)
        if at_least
        else int(day_counts.get(target, 0))
    )
    return feed_day, fresh, total


def feed_freshness(
    day_counts: Mapping[str, int],
    target: str,
    *,
    at_least: bool = False,
    min_coverage: float = FEED_COVERAGE_MIN,
    expected_n: int | None = None,
) -> dict[str, Any]:
    """数据面新鲜度判据 (**唯一实现**): 众数有效数据日 + 覆盖率比例 → 放行/拒绝.

    ``day_counts`` = {末根 bar 日期 YYYYMMDD: 码数} (数据面事实, 由装载器供给);
    ``target`` = 业务日戳。返回 ``{ok, feed_day, fresh_n, sample_n, coverage, message}``。
    ``expected_n`` = 本轮请求的去重股票数；提供时缺失码也计入分母，禁止只对成功样本算覆盖。

    - **当日模式** (``at_least=False``): ``ok`` = 众数 ``feed_day == target`` **且**
      覆盖率 ≥ ``min_coverage`` (ms_scan / ms_trend 入口闸: 当日评分必须建立在当日面上);
    - **回补模式** (``at_least=True``): ``ok`` = 覆盖率 ≥ ``min_coverage`` (数据覆盖
      目标日即可, 末根 ≥ 目标日 —— 历史标定/回建段语义);
    - 样本为 0 (无任何码有 bar) → **不 ok**: 「无数据」不是「有效空结论」, 不得据此撤回
      (权威 ``pool_write_retract_guard.md`` §0).

    权威 §2.6: 就绪判据只有**众数**或**覆盖率比例**两种正确表征, 禁 ``max``/``any``/
    首个元素等极值代理 (2026-09-10 实证: 5219 码中 4633 止于 09-04、仅 8 码有当日 bar
    时 ``max`` 仍等于业务日 → 假放行); 判据值必须由调用方落 stats/message,
    「闸放行了」不可从结果反推。

    **单一实现纪律**: 消费侧一律调本函数, 禁再内联 ``feed_day != stamp or
    ratio < FEED_COVERAGE_MIN`` 同语义分支。存量同形内联尚存 3 处 (2026-09-13 盲审
    实测逐位等价性, 收敛另立项):

    - ``ms/market_loader._seg_boundary_day`` (回补腿) 与 ``thermometer`` (双模式) 与
      本函数**逐位等价** —— 属真「同语义双实现」, 应尽快收编 (行为等价, 改动极小);
    - ``st/market_loader`` 只取众数日、无覆盖率腿, 属**不同模式**, 维持排除。

    新增消费方一律走本函数。
    """
    feed_day, fresh_n, sample_n = feed_day_stats(day_counts, target, at_least=at_least)
    # 请求范围是覆盖率分母；完全未返回行情的码不能从分母消失。
    # 不提供范围的既有消费者仍按样本口径；阈值继续由本函数统一裁决。
    empty_requested = expected_n is not None and expected_n <= 0
    if expected_n is not None:
        if empty_requested:
            # 空请求集没有可验证的行情面；旧的 day_counts 不能把它伪装成新鲜。
            feed_day, fresh_n, sample_n = "", 0, 0
        else:
            sample_n = max(sample_n, expected_n)
    coverage = fresh_n / sample_n if sample_n else 0.0
    ok = sample_n > 0 and coverage >= min_coverage and (at_least or feed_day == target)
    if ok:
        message = ""
    elif empty_requested:
        # 2026-10-02 24h 审计 P3: 空请求集（universe 侧故障）与真空数据面此前共用
        # 同一文案 —— 值班无法从落盘 stats 归因。两种降级成因分开陈述。
        message = "请求集为空 (universe 侧未产出任何码, 无可验证的行情面)"
    elif not sample_n:
        message = "行情数据面为空 (无任何码有 1d bar)"
    elif coverage < min_coverage:
        message = (
            f"行情覆盖率 {coverage:.1%} < 下限 {min_coverage:.0%} "
            f"(有效数据日 {feed_day or '无'} 覆盖 {fresh_n}/{sample_n})"
        )
    else:
        message = f"行情未覆盖业务日 (有效数据日 {feed_day or '无'} 覆盖 {fresh_n}/{sample_n})"
    return {
        "ok": ok,
        "feed_day": feed_day,
        "fresh_n": fresh_n,
        "sample_n": sample_n,
        "coverage": round(coverage, 4),
        "message": message,
    }


def _local_read_dirs() -> list[str]:
    """本地直读目录候选（唯一权威链 ``resolve_datadir_candidates``）。

    显式化的原因（``xtquant_datadir.md`` §5 · 台账 ``P-20260925-10``）：``get_local_data``
    的 ``data_dir`` 默认值需**活的连接**才能解析，终端停时直接抛「无法连接xtquant服务」
    ⇒ 不得依赖隐式解析。解析失败返回 ``[]``，调用方须能把它与「确无数据」区分开。
    """
    try:
        from my_trader_pkg.adapters.xtquant.xtdata_history import resolve_datadir_candidates

        return list(resolve_datadir_candidates())
    except Exception as e:  # 候选解析失败 → 空列表；响亮留给调用方
        logger.warning("本地数据目录候选解析失败: %r", e)
        return []


def _merge_complementary_dates(prev: Any, fr: Any) -> Any:
    """跨目录**互补日期合并**（与 ``daily_market_data.read_daily_frames`` 同语义）。

    只消跨目录重叠日期、拼接新日期并按索引排序；同日数据保持候选链在先目录的
    整行（候选链按新鲜度排序，不混拼不同目录的 OHLC/成交额）。旧「先到先得
    整帧」在陈旧候选目录已含该码帧时会遮蔽新鲜候选的当日增量
    （``xtquant_datadir.md`` §3 已知形态）—— 2026-10-04 用户裁决「不要兼容层」
    一步统一（审计 B01-C04）。

    性能形态：仅当两帧均为 DataFrame 且后候选确有**新日期**时才发生
    ``pd.concat`` —— 单目录命中 / 全重叠 / 当日窗口读（空帧不占位）零额外开销。
    非 DataFrame 帧对（测试极简载体，无 ``loc`` 抽取面）保持先到帧；生产路径
    ``get_local_data`` 恒返回 DataFrame，不触本分支。
    """
    if isinstance(prev, pd.DataFrame) and isinstance(fr, pd.DataFrame):
        extra = fr.loc[~fr.index.isin(prev.index)]
        if not extra.empty:
            return pd.concat([prev, extra]).sort_index()
        return prev
    return prev


def _local_get_merged(
    xtdata: Any,
    field_list: Any,
    stock_list: list[str],
    *,
    period: str,
    start_time: str,
    end_time: str,
    dirs: list[str],
    on_read_error: Callable[[str | None, Exception], None] | None = None,
) -> dict[str, Any]:
    """按候选目录逐个本地取数并**互补日期合并**（后候选只补新日期，不覆盖既有日）。

    ``dirs`` 为空 ⇒ **直接返回空结果，零读取**：无候选意味着既无显式目录、也无
    可读的默认目录，此时**不回退** SDK 隐式默认目录（2026-10-04 用户裁决
    「不要兼容层，不要过渡期」，审计 B01-C05）—— 隐式 ``data_dir`` 依赖活连接
    解析，终端离线即抛「无法连接xtquant服务」，把「目录解析不出」混同
    「本批无数据」。可见性由调用侧承载：``read_local_frames`` / ``_coverage``
    在候选链全空时各自响亮告警（不静默）。

    前两位一律用**位置参数**：xtdata 与本仓既有测试替身对这两位形参命名不一致
    （替身名为 ``fields``），关键字传参会 TypeError，并被调用方的 ``except`` 吞成
    「本批无数据」（台账 ``P-20261001-stubsignature-swallow`` 同族）。

    ``on_read_error``：单目录读取失败时的回调 ``(dir, err)``。本 helper 吞异常续读
    下一候选，通用 warning 不含标的 —— 需要**标的级**失败留痕的调用方（如
    ``market_state.faces`` 逐指数注记面，#5292 bandit B112 守卫钉）用它补回自己的
    sym 级日志，避免吞异常收敛后「哪个标的失败」从日志面消失。
    """
    out: dict[str, Any] = {}
    if not dirs:
        return out
    for d in dirs:
        try:
            raw = xtdata.get_local_data(
                field_list,
                stock_list,
                period=period,
                start_time=start_time,
                end_time=end_time,
                fill_data=False,
                data_dir=d,
            )
        except Exception as e:  # 单目录失败 → 换下一候选；全失败即该批无数据
            logger.warning("本地读取失败 (period=%s, dir=%s): %r", period, d, e)
            if on_read_error is not None:
                on_read_error(d, e)
            continue
        for sym, fr in (raw or {}).items():
            if fr is None or not len(fr):
                continue
            prev = out.get(sym)
            if prev is None:
                out[sym] = fr
            else:
                out[sym] = _merge_complementary_dates(prev, fr)
    return out


def read_local_frames(
    xtdata: Any,
    syms: list[str],
    *,
    period: str,
    start_time: str,
    end_time: str,
    fields: list[str] | None = None,
    batch: int = 800,
    on_read_error: Callable[[str | None, Exception], None] | None = None,
) -> dict[str, Any]:
    """本地落盘直读**唯一入口**：显式 ``data_dir`` 逐候选 + ``fill_data=False``。

    为什么必须显式（``xtquant_datadir.md`` §5 · 台账 ``P-20260925-10``）：
    ``get_local_data`` 的 ``data_dir`` 默认值需**活的连接**才能解析，终端停时
    直接抛「无法连接xtquant服务」—— 依赖隐式解析会把「读不到」混同「没数据」。
    多候选目录按唯一权威链 ``resolve_datadir_candidates()`` 顺序读取并
    **互补日期合并**（候选链本身已按新鲜度排序，同日数据取在先目录整行，
    后候选只补新日期 —— 与 ``daily_market_data.read_daily_frames`` 语义统一，
    2026-10-04 用户裁决一步收敛，审计 B01-C04）。

    候选链全空 ⇒ 返回空并**响亮告警**（不回退 SDK 隐式目录、不静默 ——
    2026-10-04 裁决「不要兼容层」，审计 B01-C05）。

    ``fill_data`` 恒为 ``False``：填充柱日期 = 请求日，会让「该日无 bar ⇒ 缺失 /
    停牌剔除」类守卫整面失效（``xtquant_datadir.md`` §6）。

    ``on_read_error``：透传 ``_local_get_merged`` —— 失败留痕需要标的语义的
    调用方（faces 逐指数）用它补 sym 级日志，见其 docstring。
    """
    fl = fields if fields is not None else []
    dirs = _local_read_dirs()
    if not dirs:
        logger.warning(
            "本地直读目录候选为空（无 xtquant / 未设 XTQUANT_DATA_DIR / 未连接）"
            " ⇒ 本地直读返回空, 请核终端连接与数据目录配置"
        )
    out: dict[str, Any] = {}
    step = max(1, batch)
    for i in range(0, len(syms), step):
        chunk = syms[i : i + step]
        for sym, fr in _local_get_merged(
            xtdata,
            fl,
            chunk,
            period=period,
            start_time=start_time,
            end_time=end_time,
            dirs=dirs,
            on_read_error=on_read_error,
        ).items():
            prev = out.get(sym)
            if prev is None:
                out[sym] = fr
            else:
                # 分批边界通常码集不相交；同码重复入参（异常形态）也按互补日期合并
                out[sym] = _merge_complementary_dates(prev, fr)
    return out


def _coverage(
    xtdata: Any,
    syms: list[str],
    biz_date_str: str,
    *,
    period: str = "1d",
    suspended: set[str] | None = None,
) -> tuple[int, int, str]:
    """本地落盘覆盖率与有效数据日；分钟腿另可凭同日日线确认停牌。

    通过显式 datadir 候选直读下载落点，避免服务端查询假绿或离线隐式路径假红，
    见 xtquant_datadir.md 与台账 P-20260925-10。
    """
    minute = period == "1m"
    dirs = _local_read_dirs()
    if not dirs:
        logger.warning(
            "本地直读目录候选为空（无 xtquant / 未设 XTQUANT_DATA_DIR / 目录不存在）"
            " ⇒ 覆盖率按 0 计并触发下载, 请核终端连接与数据目录配置"
        )
    if suspended is not None and not minute:
        suspended.clear()
    fields = ["close", "time"] if minute or suspended is None else ["close", "time", "suspendFlag"]
    requested = [sym for sym in syms if not (minute and suspended is not None and sym in suspended)]
    feed_counter: dict[str, int] = {}
    for i in range(0, len(requested), _BATCH):
        merged = _local_get_merged(
            xtdata,
            fields,
            requested[i : i + _BATCH],
            period=period,
            start_time=biz_date_str,
            end_time=f"{biz_date_str}{MARKET_CLOSE:%H%M%S}" if minute else biz_date_str,
            dirs=dirs,
        )
        for symbol, frame in merged.items():
            day = coverage_bar_day(frame, minute=minute)
            if day:
                feed_counter[day] = feed_counter.get(day, 0) + 1
            if (
                not minute
                and suspended is not None
                and day == biz_date_str
                and is_confirmed_suspension(frame)
            ):
                suspended.add(symbol)
    feed_day, have, _ = feed_day_stats(feed_counter, biz_date_str)
    return have + len(syms) - len(requested), len(syms), feed_day


def _dump_log_dir() -> Path:
    """硬限转储文件的落点目录（独立函数便于测试重定向，不污染生产 logs/）。"""
    return runtime_log_dir(root=Path(__file__).resolve().parents[2])


def _open_owned_temp_dump() -> Any:
    """打开匿名临时转储文件，并把**所有权显式交给调用方**。

    独立成函数是为了让「所有权转移」在签名上可见：调用方必须让它活到进程退出 ——
    `with` 会在返回时即关闭，`faulthandler` 硬限目标随即失效（见
    :func:`_faulthandler_dump_target`，那里把它缓存进模块级 `_DUMP_FILE`）。
    """
    return tempfile.TemporaryFile(mode="w+", encoding="utf-8")


def _faulthandler_dump_target() -> Any:
    """硬限转储目标：一个有**真实 fd** 的可写文件（进程级缓存一次）.

    2026-09-18 修复（池序列重建超时定性 B1）：``faulthandler.dump_traceback_later``
    的 ``file`` 默认值走 ``sys.stderr``，而计划任务经 ``run_hidden.vbs`` 走 pythonw，
    ``intel.headless_stdio.ensure_headless_stdio`` 会把 ``sys.stdout/stderr`` 顶替为
    ``StringIO``（无 ``fileno``）——武装时抛 ``UnsupportedOperation('fileno')``，
    ``_arm_faulthandler`` 降级为 **零硬限**。而 ``xtdata`` 是 C++ socket，
    ``socket.setdefaulttimeout`` 对它完全无效 ⇒ SDK 等待循环可无限挂起（实证：
    超时夜进度条跑完后 1000+ 秒零输出，被外层 1800s 闸砍断）。

    优先落 ``logs/faulthandler_hard_limit.log``（事后可取证挂点栈）；目录不可写时
    退化为临时文件 —— 只要有 fd 就能保住「硬限」这一主语义（转储内容不持久）。
    """
    global _DUMP_FILE
    if _DUMP_FILE is not None and not _DUMP_FILE.closed:
        return _DUMP_FILE
    # 运行态状态配置错误必须直接暴露；只对实际文件系统不可写做临时文件降级。
    log_dir = _dump_log_dir()
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
        _DUMP_FILE = (log_dir / _DUMP_LOG_NAME).open("a", encoding="utf-8")
    except OSError as e:  # 目录不可写等：退化为临时文件，硬限语义不丢
        # 降级必须留痕（否则「挂点栈可取证」无声丢失，排查时以为硬限正常）
        logger.debug("faulthandler 转储落 logs/ 失败 (%r)，退化为临时文件", e)
        # 句柄必须活到进程退出（进程级缓存），with 会在返回时即关闭 → 硬限目标失效
        _DUMP_FILE = _open_owned_temp_dump()
    return _DUMP_FILE


def _arm_faulthandler(timeout_s: int) -> bool:
    """武装 faulthandler 硬限兜底；不可用时诚实降级返回 False（下载仍执行）。

    2026-09-11 首跑实证缺陷：pythonw 无头批的 ``ensure_headless_stdio`` 把
    stdout/stderr 顶替为 StringIO（无 ``fileno``）→ ``dump_traceback_later`` 抛
    ``UnsupportedOperation("fileno")`` → 被上层 except 吞成「下载失败」，**下载
    根本没跑**。兜底自身失败不得阻断主操作；硬限缺失由 watchdog/哨兵外层兜底。

    2026-09-18 修复：上条只保住了「不阻断」，却让无头批退化为**零硬限**（正是
    超时夜 1000+s 静默挂死的形态）。改为**显式传转储文件** —— 硬限可用性不再
    依赖 ``sys.stderr`` 是否带真实 fd（见 :func:`_faulthandler_dump_target`）。
    """
    ok = False
    try:
        faulthandler.dump_traceback_later(timeout_s, exit=True, file=_faulthandler_dump_target())
        ok = True
    except Exception as e:  # 兜底不可用降级，不阻断下载
        logger.warning("faulthandler 硬限不可用 (%r)，降级为无硬限下载", e)
    return ok


def _download(
    xtdata: Any,
    syms: list[str],
    *,
    period: str,
    start: str,
    end: str,
    timeout_s: int,
    on_progress: Callable[[dict], None] | None = None,
) -> None:
    """单段下载：一次全量列表 + 双兜底（faulthandler 硬限尽力武装 + 时长记录）。

    XP-018 纪律：禁止 for/while 分批串行调用（QMT 端任务互相排队阻塞 + SDK 等待
    循环无超时即无限挂起，实测挂点前移至第二批）。失败向上抛（批须可见失败）。
    """
    armed = _arm_faulthandler(_TIMEOUT_BY_PERIOD.get(period, timeout_s))
    t0 = clock.perf_sec()
    returned = False
    try:
        xtdata.download_history_data2(
            syms, period=period, start_time=start, end_time=end, callback=on_progress
        )
        returned = True
    finally:
        if armed:
            faulthandler.cancel_dump_traceback_later()
        elapsed = clock.perf_sec() - t0
        if returned:
            logger.info(
                "download %s 正常返回: %d 码 [%s~%s] %.0fs",
                period,
                len(syms),
                start,
                end,
                elapsed,
            )
            _time.sleep(_SETTLE_AFTER_DOWNLOAD_S)  # SDK 返回≠服务端收尾; 异常路径不静默
        else:
            logger.warning(
                "download %s 异常退出: %d 码 [%s~%s] %.0fs",
                period,
                len(syms),
                start,
                end,
                elapsed,
                exc_info=True,
            )


def download_symbols(
    xtdata: Any,
    syms: list[str],
    *,
    period: str,
    start: str,
    end: str,
    on_progress: Callable[[dict], None] | None = None,
) -> None:
    """公开单段下载入口：一次全量列表 + faulthandler 硬限（XP-018 的唯一实现）。

    其他 intel 模块的批量回补一律走本入口 —— 禁止各自拼 ``for`` 循环逐只调用
    ``download_history_data``（QMT 端任务互相排队阻塞 + SDK 等待循环无超时即
    无限挂起；``xtquant_datadir.md`` §2.3/§2.5 明文）。硬限秒数按 ``period``
    分档（``_TIMEOUT_BY_PERIOD``）；失败向上抛（批须可见失败）。
    """
    _download(
        xtdata,
        syms,
        period=period,
        start=start,
        end=end,
        timeout_s=_DEFAULT_TIMEOUT_S,
        on_progress=on_progress,
    )


def _lock_path(cfg: Any) -> Path:
    """互斥锁落点: 数据目录 locks/ 子目录（与心跳/产物同家, 不污染 git）。"""
    return Path(cfg.data_dir) / "locks" / _LOCK_FNAME


def _read_lock(path: Path) -> tuple[int | None, float | None]:
    """读锁内容 → (pid, started_epoch); 缺失/损坏/半写 → (None, None)。"""
    try:
        txt = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None, None
    pid: int | None = None
    started: float | None = None
    for part in txt.split():
        if part.startswith("pid="):
            try:
                pid = int(part[4:])
            except ValueError:
                pid = None
        elif part.startswith("started="):
            try:
                started = float(part[8:])
            except ValueError:
                started = None
    return pid, started


def _pid_alive_here(pid: int, started: float | None) -> bool:
    """锁持有者是否仍存活（薄转发 → 共享 ``singleflight.psutil_holder_alive``）。

    psutil 判活 + create_time 双证（防 pid 复用误判）。探测失败/权限不足 →
    保守按「活」返回（不抢占）—— 与 proc_util.pid_alive、ebb launcher B8-W4
    的 fail-closed 口径一致: 误抢活锁 = 双实例并发下载。
    """
    return singleflight.psutil_holder_alive(pid, started, tol_s=_CREATE_TIME_TOL_S)


def _lock_holder_ref(path: Path) -> tuple[int, float] | None:
    """锁身份 → (pid, started); 缺任一键 → None（共享原语宽限判据形态）。"""
    pid, started = _read_lock(path)
    if pid is None or started is None:
        return None
    return pid, started


def _write_lock_payload(fd: int) -> None:
    """锁身份写入（站内格式 ``pid= started=``; started 必须是进程 create_time）。

    started 若写取锁墙钟, 判活侧与 create_time 双证会自判陈旧 → 误接管 →
    双实例并发下载（生产入口 pythonw -m run_batch 从创建到取锁 >2s）。
    """
    created = psutil.Process(os.getpid()).create_time()
    os.write(fd, f"pid={os.getpid()} started={created:.3f}".encode("ascii"))


def _acquire_sync_lock(path: Path, *, wait_max_s: float) -> tuple[bool, float]:
    """O_EXCL 原子预留单实例锁; 对手存活时按 wait_max_s 有界等待（薄转发）。

    返回 (是否获得锁, 等待秒数)。等待期对手释放 → 重新尝试获取; 对手判死
    （pid 不存在 / create_time 不符 / 半写超宽限）→ 接管（unlink 后重建）。
    O_EXCL 保证并发接管只有一个赢家, 输家下一轮重读后按「活」继续等/放弃。

    循环语义（含「首次尝试不受 deadline 限制」「unlink 失败回圈有界」两条
    2026-09-16 增量审计修复, LV-B1-02/F7）由共享原语 ``acquire_single_flight``
    的忙等模式统一承载。
    """
    result = singleflight.acquire_single_flight(
        path,
        read_holder=_lock_holder_ref,
        holder_alive=_pid_alive_here,
        payload_writer=_write_lock_payload,
        grace_s=_RESERVE_GRACE_SEC,
        **(
            {"wait_max_s": wait_max_s, "poll_interval_s": _BUSY_POLL_INTERVAL_S}
            if wait_max_s > 0
            else {"attempts": 1}  # wait_max_s<=0 =「不等, 试一次就放弃」(F7 口径)
        ),
        log=logger,
        tag="market_data_sync",
    )
    return result.acquired, result.waited_s


def _release_sync_lock(path: Path) -> None:
    """仅释放自己持有的锁（pid + **创建时刻** 双证, 防误删接管者的新锁; 薄转发）。

    判读卡轴 5「释放自证」（G5 残留收口, 2026-09-28）: 只比 pid 不够 —— pid 复用
    后同号可能已属于别人, 删它 = 让第三实例并发入场。双证经共享原语的
    ``extra_matches`` 钩子承载, 与 ``paper_runner_guard.release_lane_lock`` /
    ``_terminal_bootstrap._release_single_instance_lock``（#6586）同款; 缺证
    （本进程创建时刻探不到; 锁内 started 缺失时 ``_lock_holder_ref`` 早退为
    None 本就不删）⇒ 不拦; 畸形记录 ⇒ 不删。
    """
    from my_trader_pkg.common.unknown import is_unknown

    mine = singleflight.proc_create_time(os.getpid())

    def _extra_matches(recorded: Any) -> bool:
        if mine is None or is_unknown(mine) or recorded is None or is_unknown(recorded):
            return True
        matched = False
        try:
            matched = abs(float(recorded) - float(mine)) < singleflight.CREATE_TIME_TOL_S
        except (TypeError, ValueError):
            logger.debug("锁记录畸形，按不匹配处理（防误删接管者的新锁）", exc_info=True)
        return matched

    singleflight.release_single_flight(
        path, read_holder=_lock_holder_ref, extra_matches=_extra_matches
    )


def run_market_financial_resume(
    cfg: Any,
    biz_date: _dt.date,
    *,
    permit: Mapping[str, Any],
    invocation_id: str,
    execution_deadline: _dt.datetime | None,
) -> dict[str, Any]:
    """财务专用路径占用原单飞锁，不启动私库、股指下载、分钟和板块工序。"""
    from my_trader_pkg.intel.market_data.phase_resume import resume_market_component

    result: dict[str, Any] = {
        "ok": False,
        "degraded": False,
        "message": "",
        "stats": {"business_day": biz_date.isoformat()},
    }
    report: dict[str, Any] = {"status": "BLOCKED"}
    result["stats"]["market_input_financial"] = report
    try:
        window = permit["window"]
        recorded_deadline = _dt.datetime.fromisoformat(window["execution_deadline"])
        permitted_until = _dt.datetime.fromisoformat(window["authorized_until"])
        if (
            execution_deadline is None
            or recorded_deadline != execution_deadline
            or permitted_until.tzinfo is None
        ):
            raise ValueError("财务续办许可与本调用的执行截止不一致")
        permit_id = permit["permit_id"]
        report["permit_id"] = permit_id
        deadline = min(execution_deadline, permitted_until)
        ok_gate, why = _gate_date(biz_date)
        if not ok_gate:
            raise ValueError(why)
        if now_cn() >= deadline:
            report.update(status="MISSED", error="财务续办窗口已关闭")
        else:
            path = _lock_path(cfg)
            path.parent.mkdir(parents=True, exist_ok=True)
            acquired, _ = _acquire_sync_lock(path, wait_max_s=0)
            if not acquired:
                raise ValueError("财务续办时市场单飞锁仍被占用")
            try:
                from my_trader_pkg.intel.sector_sync import sdk_quarantine_reason

                if held := sdk_quarantine_reason(path):  # 板块 SDK 未排空时不起财务 SDK
                    raise ValueError(held)
                resume_market_component(
                    result,
                    biz_date,
                    permit=permit,
                    invocation_id=invocation_id,
                    execution_deadline=deadline,
                )
            finally:
                _release_sync_lock(path)
            report = result["stats"]["market_input_financial"]
            report["permit_id"] = permit_id
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, AttributeError) as exc:
        report.update(status="BLOCKED", error=str(exc))
    result["ok"] = report["status"] == "PASS"
    done = report.get("summary", "财务续办已发布新版")
    result["message"] = done if result["ok"] else report.get("error", "财务续办未发布")
    return result


def run_market_data_sync(
    cfg: Any,
    biz_date: _dt.date | None = None,
    *,
    xtdata: Any = None,
    lookback_days: int = _1D_LOOKBACK_DAYS,
    min_coverage: float = _DEFAULT_MIN_COVERAGE,
    timeout_s: int = _DEFAULT_TIMEOUT_S,
    lock_wait_max_s: float = _BUSY_WAIT_MAX_S,
    lock_path: Path | None = None,
    sector_sync_enabled: bool | None = None,
    private_daily_enabled: bool | None = None,
    producer_identity: dict[str, str] | None = None,
    market_input_pack_config: Mapping[str, Any] | None = None,
    invocation_id: str | None = None,
    execution_deadline: _dt.datetime | None = None,
) -> dict[str, Any]:
    """盘后行情、私有日线及板块同步；真实 SDK 默认启用私库/板块，桩显式启用。
    日线发布先于首次分钟查询，共用 SDK/单飞锁，不重复下载个股 1d。
    主批与重试锁忙等有界；lookback_days 控制旧 1d，1m 仍按原三日窗。
    """
    if not math.isfinite(min_coverage) or not 0 < min_coverage <= 1:
        raise ValueError("min_coverage must be finite and in (0, 1]")
    started = clock.perf_sec()
    xt_injected = xtdata is not None
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    bd = business_day(biz_date)
    ok_gate, why = _gate_date(bd)
    if not ok_gate:
        return _skip_result(bd, why, skip_code=_gate_skip_code(bd))
    path = lock_path if lock_path is not None else _lock_path(cfg)
    path.parent.mkdir(parents=True, exist_ok=True)
    acquired, waited = _acquire_sync_lock(path, wait_max_s=lock_wait_max_s)
    if not acquired:
        return {
            "ok": True,
            "degraded": False,
            "skipped": f"另一实例运行中 (锁 {path.name})",
            "message": (f"行情同步跳过: 互斥锁被存活实例持有, 已等 {waited:.0f}s (R3-13 单实例闸)"),
            "stats": {
                "biz_date": bd.isoformat(),
                "business_day": bd.isoformat(),
                "skipped": "busy_lock",
                "busy_waited_s": round(waited, 1),
                "elapsed_s": round(clock.perf_sec() - started, 3),
            },
        }
    try:
        from my_trader_pkg.intel import sector_sync

        if (held := sector_sync.quarantine_hold(path, bd)) is not None:
            return held  # 上次板块 SDK 子树未证实退出：首个 SDK 调用前拒绝
        if (early := _xtdata_preflight(xtdata, bd, started))[0] is not None:
            return early[0]
        phase_timing: dict[str, Any] = {"started_at": now_cn().isoformat(), "probe_ms": early[1]}
        private_daily = None
        if private_daily_enabled if private_daily_enabled is not None else not xt_injected:
            try:
                from my_trader_pkg.intel.market_data.phase_proof import scheduled_stage_identity
                from my_trader_pkg.lakehouse.daily_history_sync import run_private_stage

                phase_timing["private_stage_started"] = now_cn().isoformat()
                identity = producer_identity or scheduled_stage_identity(invocation_id)
                private_daily = run_private_stage(xtdata, bd, producer_identity=identity)
            except Exception as exc:
                private_daily = {"status": "FAILED", "error": repr(exc)}
                logger.exception("私有日线阶段失败，保留其他独立行情阶段")

        def publish_daily(result: dict[str, Any]) -> None:
            if private_daily is not None:
                from my_trader_pkg.intel.market_data import supplemental_inputs as supp

                supp.attach(
                    result,
                    private_daily,
                    bd,
                    xtdata,
                    xt_injected,
                    market_input_pack_config,
                    datasets=("index_daily",),
                    invocation_id=invocation_id,
                    financial_after_minutes=bool(
                        invocation_id
                        and execution_deadline
                        and execution_deadline.utcoffset() is not None
                        and _dt.datetime.now(_dt.UTC) < execution_deadline
                    ),
                )

        r = _sync_body(
            xtdata,
            bd,
            lookback_days=lookback_days,
            min_coverage=min_coverage,
            timeout_s=timeout_s,
            started=started,
            daily_downloaded=private_daily is not None and private_daily.get("captured") is True,
            publish_daily=publish_daily,
            phase_timing=phase_timing,
        )
        # 板块不依赖 1d 覆盖、锁内每次执行、失败只降级；真实 SDK 不下传，子进程限时。
        sdk_clear = True
        if sector_sync_enabled if sector_sync_enabled is not None else not xt_injected:
            phase_timing["sector_started"] = now_cn().isoformat()
            sdk_clear = sector_sync.run_sector_leg(
                r,
                cfg,
                bd,
                xtdata=xtdata if xt_injected else None,
                lock_path=path,
                execution_deadline=execution_deadline,
                financial_tail=private_daily is not None,
            )
        if private_daily is not None and sdk_clear:
            from .market_data.financial_supplement import finish_financial_supplement

            phase_timing["financial_started"] = now_cn().isoformat()
            finish_financial_supplement(
                r,
                private_daily,
                bd,
                invocation_id=invocation_id,
                execution_deadline=execution_deadline,
            )
            market_input = r["stats"].get("market_input") or {}
            phase_timing["v2_published_at"] = market_input.get("timestamp")
        phase_timing["finished_at"] = now_cn().isoformat()
        r["stats"]["phase_timing"] = phase_timing
        return r
    finally:
        _release_sync_lock(path)


def _sync_body(
    xtdata: Any,
    bd: _dt.date,
    *,
    lookback_days: int,
    min_coverage: float,
    timeout_s: int,
    started: float,
    daily_downloaded: bool = False,
    publish_daily: Callable[[dict[str, Any]], None] | None = None,
    phase_timing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    syms = _resolve_symbols(xtdata)
    end = bd.strftime("%Y%m%d")
    suspended: set[str] = set()
    stats: dict[str, Any] = {"biz_date": bd.isoformat(), "business_day": bd.isoformat()}
    phase = phase_timing if phase_timing is not None else {}
    stats.update(phase_timing=phase, probe_ms=phase.get("probe_ms"))
    result: dict[str, Any] = {"ok": True, "degraded": False, "message": "", "stats": stats}

    def sync_leg(
        period: str,
        *,
        index: bool = False,
        already_downloaded: bool = False,
    ) -> tuple[bool, list[str]]:
        minute = period == "1m"
        codes = list(_INDEX_1M_SYMBOLS if minute else _INDEX_SYMBOLS) if index else syms
        days = _1M_LOOKBACK_DAYS if minute else lookback_days
        prefix = ("index_" if index else "") + ("minute_" if minute else "")
        label = f"指数 {period}" if index else period
        phase_prefix = "index_minute_" if index and minute else "minute_" if minute else "index_1d_" if index else "stock_1d_"  # fmt: skip
        phase[f"{phase_prefix}started"] = now_cn().isoformat()

        def on_progress(data: dict) -> None:
            fin, total = data.get("finished", 0), data.get("total", 0)
            if fin % 1000 == 0 or (total and fin == total):
                logger.info("  %s %s/%s", label, fin, total)

        notes = []
        leg_suspensions = None if index else suspended
        have, total, feed = _coverage(xtdata, codes, end, period=period, suspended=leg_suspensions)
        ready = bool(total) and have / total >= min_coverage
        if not ready and not already_downloaded:
            start = (bd - _dt.timedelta(days=days)).strftime("%Y%m%d")
            try:
                _download(
                    xtdata,
                    codes,
                    period=period,
                    start=start,
                    end=end,
                    timeout_s=timeout_s,
                    on_progress=on_progress,
                )
            except Exception as exc:
                notes.append(f"{label} 增量下载失败: {exc}")
            have, total, feed = _coverage(
                xtdata, codes, end, period=period, suspended=leg_suspensions
            )
        cov = have / total if total else 0.0
        if cov < min_coverage:
            notes.append(
                f"{label} 覆盖率不足: {have}/{total} ({cov:.1%}) < {min_coverage:.0%} "
                f"(feed_day={feed or '无'})"
            )
        stats.update(
            {
                f"{prefix}target_n": total,
                f"{prefix}coverage_n": have,
                f"{prefix}coverage_pct": round(cov, 4),
                f"{prefix}feed_day": feed,
            }
        )
        phase[f"{phase_prefix}finished"] = now_cn().isoformat()
        return ready, notes

    daily_ready, daily_notes = sync_leg("1d", already_downloaded=daily_downloaded)
    index_ready, index_notes = sync_leg("1d", index=True)
    result["degraded"] = bool(daily_notes or index_notes)
    # 私有日线、股指日线检查、封存和发布均在现有单飞锁下，第一处 1m 查询必须在这之后。
    if publish_daily is not None:
        try:
            publish_daily(result)
        except OSError as exc:
            logger.exception("日线行情包发布失败，继续独立分钟与板块阶段")
            stats["market_input_pack"] = {"status": "FAILED", "error": str(exc)}
            result["degraded"] = True
            result["message"] += f"; 日线行情包发布失败: {exc}"
        phase["v1_published_at"] = (stats.get("market_input_pack") or {}).get("timestamp")

    minute_ready, minute_notes = sync_leg("1m")
    index_minute_ready, index_minute_notes = sync_leg("1m", index=True)
    minute_notes.extend(index_minute_notes)
    stats["minute_sync"] = {
        "status": "DEGRADED" if minute_notes else "PASS",
        "notes": minute_notes,
    }
    stats["elapsed_s"] = round(clock.perf_sec() - started, 3)
    if daily_ready and index_ready and minute_ready and index_minute_ready:
        stats["skipped_download"] = True
        summary = "行情同步跳过下载（当日 1d/1m 已就绪）"
    else:
        summary = "行情同步完成"
    notes = daily_notes + index_notes + minute_notes
    details = (
        f"{summary}: 目标 {stats['target_n']} 码, 当日 1d 覆盖 "
        f"{stats['coverage_n']}/{stats['target_n']} ({stats['coverage_pct']:.1%}), "
        f"feed_day {stats['feed_day'] or '无'}; 指数 "
        f"{stats['index_coverage_n']}/{stats['index_target_n']} ({stats['index_coverage_pct']:.0%}); "
        f"1m {stats['minute_coverage_n']}/{stats['minute_target_n']}; "
        f"指数 1m {stats['index_minute_coverage_n']}/{stats['index_minute_target_n']}"
    )
    result["message"] = details + (f"; {'; '.join(notes)}" if notes else "") + result["message"]
    result["degraded"] = result["degraded"] or bool(minute_notes)
    return result


__all__ = ["INDEX_DAILY_NAMES", "run_market_data_sync", "run_market_financial_resume"]
