"""
全市场股票列表提供者（从 execution.py / kline_aggregator.py 抽出）

优先级：
1. xtdata.get_stock_list_in_sector("沪深A股") → 真实全 A 股（~5000+）
2. 内置 POPULAR_STOCKS fallback → 热门 ~200 只（xtquant 不可用时）
3. 极端情况返回 MINIMAL_LIST → 最小可用集（~10 只）

缓存策略：
- 内存缓存 + 可选 JSON 持久化（data/instruments_cache.json）
- TTL 由 MT_INSTRUMENT_CACHE_TTL 控制（默认 86400 秒 = 24h）
- 启动时自动加载缓存，过期后异步刷新

API 输出格式：
{
  "instruments": [
    {
      "id": "600000.SH", "name": "浦发银行", "market": "SH",
      "board": "MAIN",          # MAIN|STAR|CHINEXT|BJ
      "industry": "银行",        # 申万一级行业（可空）
      "total_share": 29352e6,   # 总股本（股）
      "float_share": 29352e6,   # 流通股本（股）
      "is_st": false            # 是否 ST/*ST
    },
    ...
  ],
  "total": 5000,
  "source": "xtdata" | "fallback" | "minimal",
  "cached_at": 1715600000,
  "expires_at": 1715686400
}
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# 配置
DEFAULT_CACHE_TTL = 86400  # 24 小时
# BUG-XTD-312（XTD 一轮 / DQ-E2-10 清偿）: CWD 相对路径在不同进程 CWD 下
# 缓存各写各的（E2-304 同族）。锚定模块位置（my_trader/data/）。
CACHE_FILE = Path(__file__).resolve().parent.parent.parent / "data" / "instruments_cache.json"

# 行业映射缓存 TTL: instruments 文件缓存可能 24h, 但 _enrich_basic 会在
# fallback 路径反复触发, 单次 31 次 xtdata RPC ~1-2s, 进程内 30min 已够稳.
# B4 收敛 (2026-07-14): MT_INSTRUMENT_INDUSTRY_MAP_TTL 直读迁 ConfigManager schema 单源
# (key=instrument.industry_map_ttl_sec). 模块级保留默认常量供测试与早期 fallback;
# 运行期走 _get_industry_map_ttl() 内调 ConfigManager.
_INDUSTRY_MAP_TTL_SEC = 1800

# E-A3 修复 (audit 2026-08-15, E 组预审): 进程级「代码 → 真实名称」缓存。
# xtdata 主路径 (_fetch_from_xtdata) 曾为冷启动性能把 name 退化为 code,
# 导致 _is_st(name) 恒 False —— ST 判定在主路径（数据源最好）恰好失效,
# fallback 路径反而正常。两阶段补全: 快速列表仍秒出, 后台守护线程逐标
# get_instrument_detail 回填真名; 本缓存让「已核实」名称跨刷新/跨 provider
# 实例复用, 补全只需跑一次。
_XT_NAME_CACHE: dict[str, str] = {}
_XT_NAME_CACHE_LOCK = threading.Lock()
# 盲审 F-004: instruments_cache.json 的写入串行锁（补全线程与刷新主线程共用）
_CACHE_FILE_LOCK = threading.Lock()
# 审计 F-003 (PR#3383 合并后独立审计): 名称补全在跑标志 + spawn 临界锁 ——
# 补全完成前（5000+ 逐标 RPC, 分钟级）并发 get_instruments（TTL 过期 /
# force_refresh, HTTP 端点直接透传）不得叠加第二个全量 RPC 线程。
# 第二轮 (盲审 B1-4/B2-3): 标志带置位时间戳 —— 单轮超过 _ENRICH_INFLIGHT_STALE_S
# （线程挂死而非异常退出）后允许重占; t.start() 失败回滚标志。
_ENRICH_INFLIGHT = threading.Event()
_ENRICH_INFLIGHT_SINCE = 0.0
_ENRICH_INFLIGHT_STALE_S = 1800.0
_ENRICH_SPAWN_LOCK = threading.Lock()
# 第二轮 (盲审 B1-3): 缓存命中路径的补 spawn 节流 —— 永不可核实残留（退市/
# 长期停牌, detail 恒 None）会让 any(unverified) 恒真, 无节流时每次 HTTP 请求
# 都起一轮残留 RPC + 全量缓存重写。
_ENRICH_CACHE_HIT_ATTEMPT_MONO = 0.0
_ENRICH_CACHE_HIT_THROTTLE_S = 300.0
# F4 (24h 审计 2026-08-15, PR#3391): get_instrument_detail 有界等待 —— SDK 同步
# RPC 无超时, 断连/半死连接下可无限期挂起补全线程. 次线程 join 有界等待, 超时
# 返回哨兵; SDK 挂死线程由其连接层自行恢复, 补全线程放弃本轮剩余条目.
# F1 收敛 (PR#3391 独立盲审 2026-08-16): 去重唯一权威是上方 _ENRICH_INFLIGHT
# (master #3398), 本 PR 侧 thread.is_alive() 实现已删 —— 有界超时是本 PR 叠加的
# 独有增量, 与 Event 去重正交 (超时后线程正常退出, finally 清标志自愈).
_DETAIL_RPC_TIMEOUT_S = 3.0
_DETAIL_RPC_TIMEOUT = object()  # 哨兵: 名称补全 RPC 超时（结果未知）

# XP-020 (24h 审计 2026-08-21): 有界 helper 全局并发闸门 + 超时冷却 ——
# 单次有界化只约束单调用时长, 调用频率无界: SDK 半死窗口内 NAV 逐持仓/
# 策略重试每次调用都叠一个挂死 daemon 线程 (50 持仓 NAV 周期 = 100 线程)
# 且事件循环反复停摆 timeout_s。并发上限 + 超时后冷却: 超限/冷却期内直接
# 返哨兵 (fail-close 快失败), 不再叠加 SDK RPC 线程。软上限即可 (迟到线程
# 的 finally 递减可能与跨测试重置交错, 少量偏差不影响安全性)。
_BOUNDED_MAX_CONCURRENT = 3
_BOUNDED_COOLDOWN_S = 3.0
_BOUNDED_LOCK = threading.Lock()
_BOUNDED_INFLIGHT = 0
_BOUNDED_COOLDOWN_UNTIL = 0.0


def _bounded_rpc(call: Any, timeout_s: float, thread_name: str) -> Any:
    """SDK 同步 RPC 有界调用 (daemon 线程 + join 有界等待 + 并发/冷却闸门).

    超时返回 ``_DETAIL_RPC_TIMEOUT`` 哨兵 (结果未知), 调用方按缺失处理
    (fail-close 拒单侧 / 降级侧各自安全)。BUG-XTD-304 族：SDK 同步 RPC
    无超时, 半死连接下裸调可无限期挂起调用线程。
    """
    global _BOUNDED_INFLIGHT
    global _BOUNDED_COOLDOWN_UNTIL
    with _BOUNDED_LOCK:
        _now = time.monotonic()
        if _now < _BOUNDED_COOLDOWN_UNTIL or _BOUNDED_INFLIGHT >= _BOUNDED_MAX_CONCURRENT:
            return _DETAIL_RPC_TIMEOUT
        _BOUNDED_INFLIGHT += 1

    box: dict[str, Any] = {}

    def _call() -> None:
        try:
            box["result"] = call()
        except Exception as e:  # pragma: no cover - 仅转传原异常
            box["error"] = e
        finally:
            global _BOUNDED_INFLIGHT
            with _BOUNDED_LOCK:
                _BOUNDED_INFLIGHT -= 1

    t = threading.Thread(target=_call, name=thread_name, daemon=True)
    try:
        t.start()
    except Exception:
        # t.start() 失败必须回滚计数 (防闸门因幽灵计数永久拒新线程)
        with _BOUNDED_LOCK:
            _BOUNDED_INFLIGHT -= 1
        raise
    t.join(timeout_s)
    if t.is_alive():
        with _BOUNDED_LOCK:
            _BOUNDED_COOLDOWN_UNTIL = max(
                _BOUNDED_COOLDOWN_UNTIL, time.monotonic() + _BOUNDED_COOLDOWN_S
            )
        return _DETAIL_RPC_TIMEOUT
    if "error" in box:
        raise box["error"]
    return box.get("result")


def _get_instrument_detail_bounded(
    xtdata: Any, code: str, timeout_s: float = _DETAIL_RPC_TIMEOUT_S
) -> Any:
    """有界调用 ``xtdata.get_instrument_detail``; 超时返回 ``_DETAIL_RPC_TIMEOUT``."""
    return _bounded_rpc(
        lambda: xtdata.get_instrument_detail(code),
        timeout_s,
        "xtdata-instrument-detail",
    )


def _get_full_tick_bounded(
    xtdata: Any, codes: list[str], timeout_s: float = _DETAIL_RPC_TIMEOUT_S
) -> Any:
    """XTAUD-D-03 (上线前终审 2026-08-21): 有界调用 ``xtdata.get_full_tick``.

    与 ``_get_instrument_detail_bounded`` 同形 (daemon 线程 + join 有界等待);
    超时返回哨兵 ``_DETAIL_RPC_TIMEOUT`` (结果未知), 调用方按缺失处理
    (fail-close 拒单侧 / 降级侧各自安全)。下单热路径的
    ``_provide_rich_quote`` 经本 helper 有界化。
    """
    return _bounded_rpc(lambda: xtdata.get_full_tick(codes), timeout_s, "xtdata-full-tick")


def _get_industry_map_ttl() -> int:
    """运行期读取行业映射 TTL (秒), 走 ConfigManager schema 单源.

    ConfigManager 不可用时回退到模块级默认 ``_INDUSTRY_MAP_TTL_SEC``.
    """
    try:
        from my_trader_pkg.configs import get_config

        return get_config().get_int("instrument.industry_map_ttl_sec", _INDUSTRY_MAP_TTL_SEC)
    except Exception:
        return _INDUSTRY_MAP_TTL_SEC


def _infer_board(instrument_id: str, name: str) -> str:
    """从代码 + 名称推断板块。仅用代码段，与 xtdata 是否可用无关。

    有意维持四档 MAIN/STAR/CHINEXT/BJ（ADR-20260823-infer-board 方案 B），
    不整段委托 ``classify_board``（那会把可转债/基金从 MAIN 改成 CB/FUND）。
    302 段已按权威补进创业板。

    BUG-E2-411 (E 组二轮审计 2026-08-17): ST 命中时不再把 board 覆盖为 "ST" ——
    ST 是名称属性 (``_is_st`` 正交表达), board 是板块层级; 覆盖后科创板/创业板
    ST 股从 STAR/CHINEXT 筛选结果消失, 且按 board 判涨跌幅档的下游会取错档
    (ST 不影响涨跌幅档位, 板块才决定 10%/20%)。
    """
    code = instrument_id.split(".")[0]
    if instrument_id.endswith(".SH"):
        if code.startswith(("688", "689")):
            return "STAR"  # 科创板
        return "MAIN"
    if instrument_id.endswith(".SZ"):
        if code.startswith(("300", "301", "302")):
            return "CHINEXT"  # 创业板（含 302 段，对齐 classify_board）
        return "MAIN"
    if instrument_id.endswith(".BJ"):
        return "BJ"
    return "MAIN"


def _is_st(name: str) -> bool:
    # BUG-XTD-309（XTD 一轮）: 股改残留风险警示族 S*ST / SST 前缀漏判
    # （startswith("ST") 不匹配 "S*ST…"/"SST…"）。裸 "S" 前缀=未股改非 ST，不误伤。
    # DQ-XTC-046 Phase1（2026-08-19）: 判定语义收敛至
    # adapters.common.a_share_market_rules.is_st_by_name 唯一权威实现
    # （limit_up_chaser 系数档 / rich quote 自算同源），本函数保留薄壳。
    from my_trader_pkg.adapters.common.a_share_market_rules import is_st_by_name

    return is_st_by_name(name)


# ============================================================
# 内置 fallback 列表（xtquant 不可用时的兜底）
# ============================================================

POPULAR_STOCKS: list[dict[str, str]] = [
    # 上海主板 - 银行
    {"id": "600000.SH", "name": "浦发银行", "market": "SH"},
    {"id": "600015.SH", "name": "华夏银行", "market": "SH"},
    {"id": "600016.SH", "name": "民生银行", "market": "SH"},
    {"id": "600019.SH", "name": "宝钢股份", "market": "SH"},
    {"id": "600028.SH", "name": "中国石化", "market": "SH"},
    {"id": "600029.SH", "name": "南方航空", "market": "SH"},
    {"id": "600030.SH", "name": "中信证券", "market": "SH"},
    {"id": "600031.SH", "name": "三一重工", "market": "SH"},
    {"id": "600036.SH", "name": "招商银行", "market": "SH"},
    {"id": "600048.SH", "name": "保利发展", "market": "SH"},
    {"id": "600050.SH", "name": "中国联通", "market": "SH"},
    {"id": "600061.SH", "name": "国投安信", "market": "SH"},
    {"id": "600085.SH", "name": "同仁堂", "market": "SH"},
    {"id": "600104.SH", "name": "上汽集团", "market": "SH"},
    {"id": "600111.SH", "name": "北方稀土", "market": "SH"},
    {"id": "600115.SH", "name": "中国东航", "market": "SH"},
    {"id": "600150.SH", "name": "中国船舶", "market": "SH"},
    {"id": "600196.SH", "name": "复星医药", "market": "SH"},
    {"id": "600276.SH", "name": "恒瑞医药", "market": "SH"},
    {"id": "600309.SH", "name": "万华化学", "market": "SH"},
    {"id": "600346.SH", "name": "恒力石化", "market": "SH"},
    {"id": "600406.SH", "name": "国电南瑞", "market": "SH"},
    {"id": "600436.SH", "name": "片仔癀", "market": "SH"},
    {"id": "600438.SH", "name": "通威股份", "market": "SH"},
    {"id": "600519.SH", "name": "贵州茅台", "market": "SH"},
    {"id": "600570.SH", "name": "恒生电子", "market": "SH"},
    {"id": "600585.SH", "name": "海螺水泥", "market": "SH"},
    {"id": "600588.SH", "name": "用友网络", "market": "SH"},
    {"id": "600600.SH", "name": "青岛啤酒", "market": "SH"},
    {"id": "600690.SH", "name": "海尔智家", "market": "SH"},
    {"id": "600745.SH", "name": "闻泰科技", "market": "SH"},
    {"id": "600809.SH", "name": "山西汾酒", "market": "SH"},
    {"id": "600837.SH", "name": "海通证券", "market": "SH"},
    {"id": "600859.SH", "name": "王府井", "market": "SH"},
    {"id": "600867.SH", "name": "通化东宝", "market": "SH"},
    {"id": "600887.SH", "name": "伊利股份", "market": "SH"},
    {"id": "600893.SH", "name": "航发动力", "market": "SH"},
    {"id": "600900.SH", "name": "长江电力", "market": "SH"},
    {"id": "600919.SH", "name": "江苏银行", "market": "SH"},
    {"id": "600941.SH", "name": "中国移动", "market": "SH"},
    {"id": "601012.SH", "name": "隆基绿能", "market": "SH"},
    {"id": "601066.SH", "name": "中信建投", "market": "SH"},
    {"id": "601088.SH", "name": "中国神华", "market": "SH"},
    {"id": "601111.SH", "name": "中国国航", "market": "SH"},
    {"id": "601127.SH", "name": "赛力斯", "market": "SH"},
    {"id": "601138.SH", "name": "工业富联", "market": "SH"},
    {"id": "601166.SH", "name": "兴业银行", "market": "SH"},
    {"id": "601168.SH", "name": "西部矿业", "market": "SH"},
    {"id": "601225.SH", "name": "陕西煤业", "market": "SH"},
    {"id": "601236.SH", "name": "红塔证券", "market": "SH"},
    {"id": "601318.SH", "name": "中国平安", "market": "SH"},
    {"id": "601390.SH", "name": "中国中铁", "market": "SH"},
    {"id": "601398.SH", "name": "工商银行", "market": "SH"},
    {"id": "601628.SH", "name": "中国人寿", "market": "SH"},
    {"id": "601633.SH", "name": "长城汽车", "market": "SH"},
    {"id": "601668.SH", "name": "中国建筑", "market": "SH"},
    {"id": "601669.SH", "name": "中国电建", "market": "SH"},
    {"id": "601688.SH", "name": "华泰证券", "market": "SH"},
    {"id": "601728.SH", "name": "中国电信", "market": "SH"},
    {"id": "601766.SH", "name": "中国中车", "market": "SH"},
    {"id": "601788.SH", "name": "光大证券", "market": "SH"},
    {"id": "601799.SH", "name": "星宇股份", "market": "SH"},
    {"id": "601838.SH", "name": "成都银行", "market": "SH"},
    {"id": "601857.SH", "name": "中国石油", "market": "SH"},
    {"id": "601881.SH", "name": "中国银河", "market": "SH"},
    {"id": "601888.SH", "name": "中国中免", "market": "SH"},
    {"id": "601899.SH", "name": "紫金矿业", "market": "SH"},
    {"id": "601919.SH", "name": "中远海控", "market": "SH"},
    {"id": "601985.SH", "name": "中国核电", "market": "SH"},
    {"id": "601989.SH", "name": "中国人民保险", "market": "SH"},
    {"id": "603019.SH", "name": "中科曙光", "market": "SH"},
    {"id": "603160.SH", "name": "汇顶科技", "market": "SH"},
    {"id": "603259.SH", "name": "药明康德", "market": "SH"},
    {"id": "603288.SH", "name": "海天味业", "market": "SH"},
    {"id": "603501.SH", "name": "韦尔股份", "market": "SH"},
    {"id": "603799.SH", "name": "华友钴业", "market": "SH"},
    {"id": "603833.SH", "name": "欧派家居", "market": "SH"},
    {"id": "603986.SH", "name": "兆易创新", "market": "SH"},
    {"id": "605117.SH", "name": "德业股份", "market": "SH"},
    # 深圳主板
    {"id": "000001.SZ", "name": "平安银行", "market": "SZ"},
    {"id": "000002.SZ", "name": "万科A", "market": "SZ"},
    {"id": "000063.SZ", "name": "中兴通讯", "market": "SZ"},
    {"id": "000100.SZ", "name": "TCL科技", "market": "SZ"},
    {"id": "000157.SZ", "name": "中联重科", "market": "SZ"},
    {"id": "000333.SZ", "name": "美的集团", "market": "SZ"},
    {"id": "000338.SZ", "name": "潍柴动力", "market": "SZ"},
    {"id": "000425.SZ", "name": "徐工机械", "market": "SZ"},
    {"id": "000538.SZ", "name": "云南白药", "market": "SZ"},
    {"id": "000568.SZ", "name": "泸州老窖", "market": "SZ"},
    {"id": "000596.SZ", "name": "古井贡酒", "market": "SZ"},
    {"id": "000625.SZ", "name": "长安汽车", "market": "SZ"},
    {"id": "000651.SZ", "name": "格力电器", "market": "SZ"},
    {"id": "000725.SZ", "name": "京东方A", "market": "SZ"},
    {"id": "000768.SZ", "name": "中航西飞", "market": "SZ"},
    {"id": "000776.SZ", "name": "广发证券", "market": "SZ"},
    {"id": "000778.SZ", "name": "新兴铸管", "market": "SZ"},
    {"id": "000783.SZ", "name": "长江证券", "market": "SZ"},
    {"id": "000786.SZ", "name": "北新建材", "market": "SZ"},
    {"id": "000792.SZ", "name": "盐湖股份", "market": "SZ"},
    {"id": "000800.SZ", "name": "一汽解放", "market": "SZ"},
    {"id": "000858.SZ", "name": "五粮液", "market": "SZ"},
    {"id": "000876.SZ", "name": "新希望", "market": "SZ"},
    {"id": "000895.SZ", "name": "双汇发展", "market": "SZ"},
    {"id": "000898.SZ", "name": "鞍钢股份", "market": "SZ"},
    {"id": "000938.SZ", "name": "紫光股份", "market": "SZ"},
    {"id": "000977.SZ", "name": "浪潮信息", "market": "SZ"},
    {"id": "001289.SZ", "name": "龙源电力", "market": "SZ"},
    {"id": "002007.SZ", "name": "华兰生物", "market": "SZ"},
    {"id": "002027.SZ", "name": "分众传媒", "market": "SZ"},
    {"id": "002049.SZ", "name": "紫光国微", "market": "SZ"},
    {"id": "002120.SZ", "name": "韵达股份", "market": "SZ"},
    {"id": "002142.SZ", "name": "宁波银行", "market": "SZ"},
    {"id": "002230.SZ", "name": "科大讯飞", "market": "SZ"},
    {"id": "002236.SZ", "name": "大华股份", "market": "SZ"},
    {"id": "002241.SZ", "name": "歌尔股份", "market": "SZ"},
    {"id": "002304.SZ", "name": "洋河股份", "market": "SZ"},
    {"id": "002352.SZ", "name": "顺丰控股", "market": "SZ"},
    {"id": "002371.SZ", "name": "北方华创", "market": "SZ"},
    {"id": "002415.SZ", "name": "海康威视", "market": "SZ"},
    {"id": "002459.SZ", "name": "晶澳科技", "market": "SZ"},
    {"id": "002463.SZ", "name": "沪电股份", "market": "SZ"},
    {"id": "002493.SZ", "name": "荣盛石化", "market": "SZ"},
    {"id": "002555.SZ", "name": "三七互娱", "market": "SZ"},
    {"id": "002594.SZ", "name": "比亚迪", "market": "SZ"},
    {"id": "002600.SZ", "name": "领益智造", "market": "SZ"},
    {"id": "002601.SZ", "name": "龙佰集团", "market": "SZ"},
    {"id": "002602.SZ", "name": "世纪华通", "market": "SZ"},
    {"id": "002709.SZ", "name": "天赐材料", "market": "SZ"},
    {"id": "002714.SZ", "name": "牧原股份", "market": "SZ"},
    {"id": "002812.SZ", "name": "恩捷股份", "market": "SZ"},
    {"id": "002916.SZ", "name": "深南电路", "market": "SZ"},
    {"id": "002938.SZ", "name": "鹏鼎控股", "market": "SZ"},
    {"id": "003816.SZ", "name": "宇通客车", "market": "SZ"},
    # 创业板
    {"id": "300001.SZ", "name": "特锐德", "market": "SZ"},
    {"id": "300003.SZ", "name": "乐普医疗", "market": "SZ"},
    {"id": "300014.SZ", "name": "亿纬锂能", "market": "SZ"},
    {"id": "300015.SZ", "name": "爱尔眼科", "market": "SZ"},
    {"id": "300033.SZ", "name": "同花顺", "market": "SZ"},
    {"id": "300059.SZ", "name": "东方财富", "market": "SZ"},
    {"id": "300073.SZ", "name": "当升科技", "market": "SZ"},
    {"id": "300122.SZ", "name": "智飞生物", "market": "SZ"},
    {"id": "300124.SZ", "name": "汇川技术", "market": "SZ"},
    {"id": "300142.SZ", "name": "沃森生物", "market": "SZ"},
    {"id": "300223.SZ", "name": "北京君正", "market": "SZ"},
    {"id": "300274.SZ", "name": "阳光电源", "market": "SZ"},
    {"id": "300308.SZ", "name": "中际旭创", "market": "SZ"},
    {"id": "300347.SZ", "name": "泰格医药", "market": "SZ"},
    {"id": "300394.SZ", "name": "天孚通信", "market": "SZ"},
    {"id": "300408.SZ", "name": "三环集团", "market": "SZ"},
    {"id": "300413.SZ", "name": "芒果超媒", "market": "SZ"},
    {"id": "300418.SZ", "name": "昆仑万维", "market": "SZ"},
    {"id": "300433.SZ", "name": "蓝思科技", "market": "SZ"},
    {"id": "300475.SZ", "name": "聚光科技", "market": "SZ"},
    {"id": "300476.SZ", "name": "胜宏科技", "market": "SZ"},
    {"id": "300496.SZ", "name": "中科创达", "market": "SZ"},
    {"id": "300502.SZ", "name": "新易盛", "market": "SZ"},
    {"id": "300550.SZ", "name": "和仁科技", "market": "SZ"},
    {"id": "300604.SZ", "name": "长川科技", "market": "SZ"},
    {"id": "300628.SZ", "name": "亿联网络", "market": "SZ"},
    {"id": "300661.SZ", "name": "圣邦股份", "market": "SZ"},
    {"id": "300750.SZ", "name": "宁德时代", "market": "SZ"},
    {"id": "300760.SZ", "name": "迈瑞医疗", "market": "SZ"},
    {"id": "300782.SZ", "name": "卓胜微", "market": "SZ"},
    {"id": "300832.SZ", "name": "新产业", "market": "SZ"},
    {"id": "300896.SZ", "name": "爱美客", "market": "SZ"},
    {"id": "300900.SZ", "name": "广联航空", "market": "SZ"},
    {"id": "301269.SZ", "name": "华大九天", "market": "SZ"},
]

# 极端最小集（连 fallback 都不可用时）
MINIMAL_LIST: list[dict[str, str]] = [
    {"id": "600000.SH", "name": "浦发银行", "market": "SH"},
    {"id": "600036.SH", "name": "招商银行", "market": "SH"},
    {"id": "600519.SH", "name": "贵州茅台", "market": "SH"},
    {"id": "601318.SH", "name": "中国平安", "market": "SH"},
    {"id": "601398.SH", "name": "工商银行", "market": "SH"},
    {"id": "000001.SZ", "name": "平安银行", "market": "SZ"},
    {"id": "000333.SZ", "name": "美的集团", "market": "SZ"},
    {"id": "000651.SZ", "name": "格力电器", "market": "SZ"},
    {"id": "000858.SZ", "name": "五粮液", "market": "SZ"},
    {"id": "300750.SZ", "name": "宁德时代", "market": "SZ"},
]


@dataclass
class InstrumentCache:
    """股票列表缓存结构."""

    instruments: list[dict[str, Any]]
    source: str  # "xtdata" | "fallback" | "minimal"
    cached_at: float
    expires_at: float

    @property
    def total(self) -> int:
        return len(self.instruments)

    @property
    def is_expired(self) -> bool:
        return time.time() > self.expires_at

    def to_dict(self) -> dict[str, Any]:
        return {
            "instruments": self.instruments,
            "total": self.total,
            "source": self.source,
            "cached_at": self.cached_at,
            "expires_at": self.expires_at,
        }


class InstrumentProvider:
    """
    全市场股票列表提供者.

    用法:
        provider = InstrumentProvider()
        result = provider.get_instruments()  # 自动缓存
        print(result["total"])  # 5000+
    """

    def __init__(self, cache_ttl: int | None = None):
        # B4 收敛 (2026-07-14): MT_INSTRUMENT_CACHE_TTL 直读迁 ConfigManager schema
        # 单源 (key=instrument.cache_ttl). __init__ 是运行期, ConfigManager 已可用.
        if cache_ttl is not None:
            self.cache_ttl = cache_ttl
        else:
            try:
                from my_trader_pkg.configs import get_config

                self.cache_ttl = get_config().get_int("instrument.cache_ttl", DEFAULT_CACHE_TTL)
            except Exception:
                self.cache_ttl = DEFAULT_CACHE_TTL
        self._cache: InstrumentCache | None = None

        # 行业映射进程内 TTL 缓存 (与 instruments 文件缓存生命周期解耦, 不落盘)
        # None 表示从未拉取过; 空 dict 也算"有效空结果", 用 cached_at 区分
        self._industry_map_cache: dict[str, str] | None = None
        self._industry_map_cached_at: float = 0.0
        self._industry_map_lock = threading.Lock()

        # 启动时尝试从文件加载缓存
        self._load_cache_from_file()

    def _load_cache_from_file(self) -> None:
        """从持久化文件加载缓存."""
        try:
            if not CACHE_FILE.exists():
                return
            with open(CACHE_FILE, encoding="utf-8") as f:
                data = json.load(f)

            cache = InstrumentCache(
                instruments=data["instruments"],
                source=data["source"],
                cached_at=data["cached_at"],
                expires_at=data["expires_at"],
            )

            if not cache.is_expired:
                self._cache = cache
                logger.info(f"✅ 从文件加载 {cache.total} 只股票缓存 (source={cache.source})")
            else:
                logger.info("⏳ 文件缓存已过期，将在首次请求时刷新")

        except (OSError, json.JSONDecodeError, KeyError, TypeError) as e:
            logger.warning(f"⚠️ 缓存文件损坏，忽略: {e}")

    def _save_cache_to_file(self, cache: InstrumentCache) -> None:
        """持久化缓存到文件.

        盲审 F-004 (2026-08-15): 名称补全守护线程与 get_instruments 主线程可能
        并发写同一 JSON（截断-写入交错出坏文件, 加载端可自愈但丢缓存）——
        加模块级写锁串行化。
        """
        with _CACHE_FILE_LOCK:
            try:
                CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
                with open(CACHE_FILE, "w", encoding="utf-8") as f:
                    json.dump(cache.to_dict(), f, ensure_ascii=False, indent=2, allow_nan=False)
                logger.debug(f"💾 已保存 {cache.total} 只股票到缓存文件")
            except OSError as e:
                logger.warning(f"⚠️ 无法写入缓存文件: {e}")

    def _fetch_industry_map(self) -> dict[str, str]:
        """反向建立 stock_id → 申万一级行业 映射。

        约 31 个 sector × 5000+ 标的：单次启动 ~1-2 秒。
        - 进程内 TTL (``_INDUSTRY_MAP_TTL_SEC``) 缓存避免 _enrich_basic / fallback 路径
          反复触发. 不落盘 (industry_map 跟 instruments 缓存生命周期不同).
        - xtdata 不可用或全部失败时返回空 dict, **不缓存** (cached_at 不更新),
          让下次有机会重试; xtdata 可用但行业拿不到 (返回空 dict) 视作有效结果缓存.
        """
        now = time.monotonic()
        with self._industry_map_lock:
            # B4 收敛 (2026-07-14): TTL 走 _get_industry_map_ttl() 内调 ConfigManager
            # (原模块级 _INDUSTRY_MAP_TTL_SEC 常量保留为默认/fallback).
            _ttl = _get_industry_map_ttl()
            if self._industry_map_cache is not None and (now - self._industry_map_cached_at) < _ttl:
                return self._industry_map_cache

        # MKT-007/python_large_files: 走查核心拆至 instrument_industry_map
        # （懒导入防环）；None = 不可缓存（xtquant 不可用/走查异常），空 dict 也可缓存。
        from my_trader_pkg.market.instrument_industry_map import fetch_industry_map_bounded

        walked = fetch_industry_map_bounded()
        if walked is None:
            return {}
        with self._industry_map_lock:
            self._industry_map_cache = walked
            self._industry_map_cached_at = time.monotonic()
        return walked

    def _fetch_from_xtdata(self, stop_event: Any = None) -> list[dict[str, Any]] | None:
        """从 xtdata 获取沪深 A 股全列表，附带板块/行业字段。

        性能约束：5000+ 标的逐个调 ``get_instrument_detail`` 会阻塞事件循环数十秒
        让前端永远停在"加载中…"。所以这里只做：
          - 1 次 ``get_stock_list_in_sector("沪深A股")`` 拿代码全集（毫秒级）
          - 31 次 ``get_stock_list_in_sector("申万一级行业-*")`` 反查行业（约 1-2 秒）
          - 0 次 ``get_instrument_detail``：name/股本留 lazy（按需在前端单标的视图再补）

        权衡：name 退化为 code、股本/流通市值 列显 "—"，但能在 1-2 秒内
        把 5000+ 全集送到前端，立即可用。
        """
        try:
            from xtquant import xtdata

            # MKT-007: 主路径同样有界化（旧仅风控路径有界, SDK 半死挂起, XP-020 不对称）
            stock_list = _bounded_rpc(
                lambda: xtdata.get_stock_list_in_sector("沪深A股"),
                _DETAIL_RPC_TIMEOUT_S,
                "instrument-universe",
            )
            if stock_list is _DETAIL_RPC_TIMEOUT or (
                stop_event is not None and stop_event.is_set()
            ):
                return None

            if not stock_list or len(stock_list) < 100:
                logger.warning(
                    f"⚠️ xtdata 返回的股票列表过少 ({len(stock_list) if stock_list else 0})"
                )
                return None

            if stop_event is None:
                industry_map = self._fetch_industry_map()
            else:
                # 风控名称刷新优先恢复已订阅证券，不等待无关的全市场行业 RPC。
                with self._industry_map_lock:
                    industry_map = dict(self._industry_map_cache or {})
            instruments: list[dict[str, Any]] = []
            for code in stock_list:
                try:
                    instrument_id = str(code).upper()
                    if instrument_id.endswith(".SH"):
                        market = "SH"
                    elif instrument_id.endswith(".SZ"):
                        market = "SZ"
                    elif instrument_id.endswith(".BJ"):
                        market = "BJ"
                    else:
                        continue

                    # 不查 detail——name 先用进程级名称缓存（E-A3 两阶段补全）:
                    # 已核实 → 真名; 未核实 → 退化 code 并标记 name_verified=False,
                    # 后台守护线程随后补全。冷启动 5000+ × 单条 IPC 会卡 FastAPI
                    # 主线程数十秒, 前端永远停在"加载中…"——快速列表不能等补全。
                    with _XT_NAME_CACHE_LOCK:
                        cached_name = _XT_NAME_CACHE.get(instrument_id)
                    if cached_name is not None:
                        name = cached_name
                        name_verified = True
                    else:
                        name = instrument_id
                        name_verified = False

                    instruments.append(
                        {
                            "id": instrument_id,
                            "name": name,
                            "market": market,
                            "board": _infer_board(instrument_id, name),
                            "industry": industry_map.get(instrument_id, ""),
                            "total_share": 0.0,
                            "float_share": 0.0,
                            "is_st": _is_st(name),
                            "name_verified": name_verified,
                        }
                    )
                except Exception as e:
                    logger.debug(f"解析股票代码失败 {code}: {e}")
                    continue

            if len(instruments) >= 100:
                logger.info(
                    f"📊 从 xtdata 获取 {len(instruments)} 只股票（含行业 {len(industry_map)} 条映射）"
                )
                if stop_event is None:
                    self._spawn_name_enrichment(instruments)
                return instruments

        except ImportError:
            logger.info("ℹ️ xtdata 模块不可用")
        except Exception as e:
            logger.warning(f"❌ xtdata 获取股票列表失败: {e}")

        return None

    def enrich_names(self, instruments: list[dict[str, Any]], stop_event: Any = None) -> None:
        """E-A3 两阶段补全第二阶段: 逐标 ``get_instrument_detail`` 回填真实名称。

        生产路径由 ``_spawn_name_enrichment`` 在后台守护线程执行; 测试可直接同步调。

        - 只处理 ``name_verified`` 为 False 的条目;
        - 成功: 回填 name/board/is_st/name_verified 并写入 ``_XT_NAME_CACHE``;
        - detail 为 None / 非 dict / 无 InstrumentName: 不标记核实（下次仍可重试）;
        - RPC 异常: 中断补全但不抛出（守护线程体不得炸进程, 已补全部分保留）;
        - RPC 超时 (F4, PR#3391): 有界等待超时即放弃本轮剩余条目 —— 已补全部分
          保留, 下次刷新重试; 挂死的 SDK 工作线程由其连接层自行恢复;
        - 结束或中断后都把（可能已富化的）当前缓存落盘 —— 审计 F-002
          (PR#3383 合并后独立审计): 中断若跳过落盘, 进程在补全窗口内重启
          会加载到未补全版文件, is_st 失真最长整个 TTL 窗口。
        """
        try:
            from xtquant import xtdata
        except ImportError:
            return
        try:
            pending = [x for x in instruments if not x.get("name_verified")]
            for i, inst in enumerate(pending):
                if stop_event is not None and stop_event.is_set():
                    return
                code = str(inst.get("id", "") or "")
                if not code:
                    continue
                try:
                    detail = _get_instrument_detail_bounded(xtdata, code)
                except Exception as e:
                    logger.debug(f"名称补全中断 @{code}: {e}")
                    return
                if detail is _DETAIL_RPC_TIMEOUT:
                    # F4 (24h 审计 2026-08-15, PR#3391): SDK 同步 RPC 无超时,
                    # 挂死时放弃本轮剩余条目 —— 走 finally 落盘保住已补全部分
                    # (F-002 语义), 下次刷新重试.
                    logger.warning(
                        f"名称补全 RPC 超时 @{code}（>{_DETAIL_RPC_TIMEOUT_S}s 无响应），"
                        "放弃本轮剩余条目，下次刷新重试"
                    )
                    return
                if not isinstance(detail, dict):
                    continue
                name = detail.get("InstrumentName")
                if not isinstance(name, str) or not name.strip():
                    continue
                name = name.strip()
                with _XT_NAME_CACHE_LOCK:
                    _XT_NAME_CACHE[code] = name
                inst["name"] = name
                inst["board"] = _infer_board(code, name)
                inst["is_st"] = _is_st(name)
                inst["name_verified"] = True
                if i % 100 == 99:
                    time.sleep(0.001)  # 周期让出 GIL, 避免长循环饿死同进程其他线程
        finally:
            if self._cache is not None:
                self._save_cache_to_file(self._cache)

    def _spawn_name_enrichment(self, instruments: list[dict[str, Any]]) -> None:
        """启动后台守护线程做名称补全（不阻塞首屏快速列表）。

        审计 F-003: 在跑期间（标志已置且未陈旧）再次 spawn 直接跳过 —— 并发
        请求叠加多个全量 5000+ detail RPC 线程只会放大 QMT 通道负载, 已补全
        前缀由 ``_XT_NAME_CACHE`` 渐进共享。
        第二轮 (盲审 B1-4/B2-3): 在跑超过 ``_ENRICH_INFLIGHT_STALE_S`` 视为
        线程挂死, 允许重占（旧线程即使仍在跑, 并发 enrich 对 _XT_NAME_CACHE
        加锁幂等, 代价至多一轮重复 RPC）; ``t.start()`` 失败回滚标志, 防
        补全停摆至进程重启。
        """
        if not any(not x.get("name_verified") for x in instruments):
            return
        global _ENRICH_INFLIGHT_SINCE
        now = time.monotonic()
        with _ENRICH_SPAWN_LOCK:
            if _ENRICH_INFLIGHT.is_set() and (
                now - _ENRICH_INFLIGHT_SINCE < _ENRICH_INFLIGHT_STALE_S
            ):
                return
            _ENRICH_INFLIGHT.set()
            _ENRICH_INFLIGHT_SINCE = now
        try:
            t = threading.Thread(
                target=self._enrich_names_guarded,
                args=(instruments,),
                name="instrument-name-enrich",
                daemon=True,
            )
            t.start()
        except Exception as e:
            with _ENRICH_SPAWN_LOCK:
                _ENRICH_INFLIGHT.clear()
            logger.warning(f"名称补全线程启动失败 (已回滚在跑标志): {e}")

    def _enrich_names_guarded(self, instruments: list[dict[str, Any]]) -> None:
        """后台线程体包装 —— 结束/异常后清在跑标志, 允许下一轮补全。"""
        try:
            self.enrich_names(instruments)
        finally:
            _ENRICH_INFLIGHT.clear()

    def _enrich_basic(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """给 fallback / minimal 列表补 board/industry/share 默认字段。

        即便 xtdata 拉不回全市场列表 (5000+), 行业映射仍可能可用 (基于
        ``get_sector_list``+``get_stock_list_in_sector("申万一级行业-*")``),
        所以这里也调一次 _fetch_industry_map; xtdata 完全不可用时映射为
        空 dict, 不影响其它字段.
        """
        industry_map = self._fetch_industry_map()
        out: list[dict[str, Any]] = []
        for it in items:
            iid = str(it.get("id", "")).upper()
            name = str(it.get("name", iid))
            out.append(
                {
                    "id": iid,
                    "name": name,
                    "market": str(it.get("market", "")),
                    "board": _infer_board(iid, name),
                    "industry": industry_map.get(iid, ""),
                    "total_share": 0.0,
                    "float_share": 0.0,
                    "is_st": _is_st(name),
                    # fallback/minimal 列表名称来自内置真名表, 天然已核实
                    "name_verified": True,
                }
            )
        return out

    def get_instruments(self, force_refresh: bool = False) -> dict[str, Any]:
        """
        获取全市场股票列表.

        Args:
            force_refresh: 是否强制刷新缓存

        Returns:
            包含 instruments、total、source 等字段的字典
        """
        now = time.time()

        # 检查缓存是否有效
        if not force_refresh and self._cache and not self._cache.is_expired:
            # 审计 F-002 (PR#3383 合并后独立审计): 命中路径此前直接返回 —— 上次
            # 进程若在补全中途退出/中断, name=code / is_st 失真条目在整个 TTL
            # 窗口内无人补全。命中也检查未核实条目并补 spawn（经
            # _maybe_enrich_cached_entries 节流, 见 B1-3）。
            self._maybe_enrich_cached_entries()
            return self._cache.to_dict()

        # 尝试从 xtdata 获取
        # BUG-E2-404 (E 组二轮审计 2026-08-17): 全量刷新（force_refresh 或缓存
        # 过期）时清进程级名称缓存 —— 否则 ST 摘帽/戴帽在进程生命周期内冻结
        # (24h TTL 刷新命中 _XT_NAME_CACHE 旧名, name_verified=True 不再重查,
        # 落盘文件也是旧名, 只有删缓存文件才自愈)。清空后按两阶段补全重拉真名。
        with _XT_NAME_CACHE_LOCK:
            _XT_NAME_CACHE.clear()
        instruments = self._fetch_from_xtdata()
        source = "xtdata"

        # fallback 到内置列表
        if not instruments:
            instruments = self._enrich_basic([dict(item) for item in POPULAR_STOCKS])
            source = "fallback"
            logger.warning(f"⚠️ 使用内置 fallback 列表 ({len(instruments)} 只)")

        # 极端情况使用最小集
        if not instruments:
            instruments = self._enrich_basic([dict(item) for item in MINIMAL_LIST])
            source = "minimal"
            logger.error(f"🚨 使用最小集合 ({len(instruments)} 只)")

        # 创建缓存
        cache = InstrumentCache(
            instruments=instruments,
            source=source,
            cached_at=now,
            expires_at=now + self.cache_ttl,
        )

        self._cache = cache
        self._save_cache_to_file(cache)

        logger.info(f"✅ 返回 {len(instruments)} 只股票 (source={source})")
        return cache.to_dict()

    def _maybe_enrich_cached_entries(self) -> None:
        """缓存命中路径的节流补 spawn（F-002 第二轮, 盲审 B1-3）。

        永不可核实残留（退市/长期停牌, detail 恒 None）会让
        ``any(not name_verified)`` 恒真 —— 无节流时每次 HTTP 请求都起一轮
        残留 RPC + 全量缓存重写。``_ENRICH_CACHE_HIT_THROTTLE_S`` 窗口内
        只尝试一次（无论 spawn 是否因在跑被跳过都记尝试, 防残留轮次在
        在跑标志清零瞬间逐请求连发）。
        """
        global _ENRICH_CACHE_HIT_ATTEMPT_MONO
        cache = self._cache
        if cache is None:
            return
        if time.monotonic() - _ENRICH_CACHE_HIT_ATTEMPT_MONO < _ENRICH_CACHE_HIT_THROTTLE_S:
            return
        if not any(not x.get("name_verified") for x in cache.instruments):
            return
        _ENRICH_CACHE_HIT_ATTEMPT_MONO = time.monotonic()
        self._spawn_name_enrichment(cache.instruments)

    def get_instrument_name(self, instrument_id: str) -> str:
        """根据 ID 获取股票名称."""
        if not self._cache:
            self.get_instruments()

        if self._cache:
            for inst in self._cache.instruments:
                if inst["id"] == instrument_id:
                    return inst["name"]

        # 找不到时返回 ID 本身
        return instrument_id

    def get_cached_verified_name(self, instrument_id: str) -> str | None:
        """风控只读名称；不触发文件读取、SDK 或线程启动。

        fallback/minimal 的内置真名不代表当前风险警示状态，不能作准入证据。
        """
        from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

        code = route_plain_to_xt_symbol(instrument_id)
        cache = self._cache
        if code is None or cache is None or cache.is_expired or cache.source != "xtdata":
            return None
        if type(cache.instruments) is not list:
            return None
        for item in cache.instruments:
            if type(item) is not dict:
                continue
            if item.get("id") == code and item.get("name_verified") is True:
                name = item.get("name")
                if isinstance(name, str) and name.strip() and name.strip() != code:
                    return name.strip()
        return None

    def refresh_verified_names(self, stop_event: Any, priority_instruments: list[str]) -> None:
        """由引擎有界执行器驱动；复用同一缓存，逐标成功立即对读者可见。

        受管路径不另起名称后台线程；当前 SDK 等待最多3秒，停止后不再发下一次 RPC。
        底层已挂起的 SDK daemon 仍由既有有界 RPC 并发闸约束，并非被强制取消。
        """
        from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

        if stop_event.is_set():
            return
        cache = self._cache
        if (
            cache is None
            or cache.is_expired
            or cache.source != "xtdata"
            or not isinstance(cache.instruments, list)
            or any(not isinstance(item, dict) for item in cache.instruments)
        ):
            with _XT_NAME_CACHE_LOCK:
                _XT_NAME_CACHE.clear()
            instruments = self._fetch_from_xtdata(stop_event)
            if not instruments or stop_event.is_set():
                return
            now = time.time()
            cache = InstrumentCache(instruments, "xtdata", now, now + self.cache_ttl)
            self._cache = cache
        priorities = {route_plain_to_xt_symbol(iid) for iid in priority_instruments}
        ordered = sorted(cache.instruments, key=lambda item: item.get("id") not in priorities)
        self.enrich_names(ordered, stop_event)

    def search(self, query: str, limit: int = 20) -> list[dict[str, str]]:
        """
        搜索股票（支持代码和名称模糊匹配）.

        Args:
            query: 搜索关键词
            limit: 最大返回数量

        Returns:
            匹配的股票列表
        """
        if not self._cache:
            self.get_instruments()

        if not self._cache:
            return []

        query_upper = query.upper()
        results = []

        for inst in self._cache.instruments:
            # 代码精确匹配或前缀匹配
            if query_upper in inst["id"]:
                results.append(inst)
                continue

            # 名称模糊匹配
            if query in inst["name"]:
                results.append(inst)
                continue

            if len(results) >= limit:
                break

        return results[:limit]


# 全局单例
_provider_instance: InstrumentProvider | None = None
_provider_instance_lock = threading.Lock()


def get_instrument_provider() -> InstrumentProvider:
    """获取全局 InstrumentProvider 单例."""
    global _provider_instance
    if _provider_instance is not None:
        return _provider_instance
    with _provider_instance_lock:
        if _provider_instance is None:
            _provider_instance = InstrumentProvider()
        return _provider_instance


def reset_instrument_provider() -> None:
    """重置单例（主要用于测试）."""
    global _provider_instance
    _provider_instance = None
