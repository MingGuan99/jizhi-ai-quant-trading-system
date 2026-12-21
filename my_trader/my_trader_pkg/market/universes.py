"""V2.12 标的池 (Universe) 选型模块.

设计目标
--------
对齐 QuantConnect (LEAN) / 聚宽 / 米筐 / Bloomberg PRT 的 Universe 抽象,
让前端能选 "整个 HS300" / "银行板块" / "新能源车概念" / "全部可转债" 等高级
标的池, 不再只能填单个 symbol.

四类 Universe
-------------
1. **predefined** (预定义指数/池): HS300 / ZZ500 / CYB50 / KCB50 / CB_ALL /
   ETF_ALL / A_STOCK_ALL
2. **industry** (申万/中信行业): 银行 / 半导体 / 医药 / 房地产 ...
3. **concept** (概念股): 新能源车 / AI / 医美 ...
4. **custom** (手工列表 + 动态 filter): 用户上传 + market_cap / pe / liquidity 筛

数据源
------
**当前为 stub 数据 (is_mock=True 标识)**, 真实指数成分/行业/概念股有四层回退:
1. xtquant (MiniQMT) — 申万行业 + 概念股 + 自定义板块
2. 东方财富 (eastmoney) — 概念板块实时查询, 免费公开 JSON 接口
3. 同花顺 (通过 akshare) — 概念板块离线补充 (粒度最细, 400+ 概念)
4. stub 占位 — 以上全部不可用时的随机假码兜底

工作流
------
- `list_predefined_universes()` → 前端类型 Tab 列表
- `resolve_universe(spec, max_size)` → 返回 instrument_id list
- backtest_runner 在 job["universe"] 给定时调用 resolve_universe, 展开为
  N 个 (strategy, instrument) pair 并行回测.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

# ════════════════════════════════════════════════════════════════════════
# Stub 数据 — 真实数据源接入后替换 (保持函数签名不变)
# ════════════════════════════════════════════════════════════════════════


def _stub_a_stock_symbols(n: int = 200, prefix: str = "60") -> list[str]:
    """生成 n 个合法格式的 A 股 symbol (沪市 6XXXXX 或深市 00XXXX/30XXXX)."""
    out: list[str] = []
    seen: set[str] = set()
    rng = random.Random(42)  # 固定种子让结果可复现
    while len(out) < n:
        if prefix == "60":  # 沪市
            code = f"60{rng.randint(0, 9999):04d}"
            sym = f"{code}.SH"
        elif prefix == "00":  # 深市主板
            code = f"00{rng.randint(0, 9999):04d}"
            sym = f"{code}.SZ"
        elif prefix == "30":  # 创业板
            code = f"30{rng.randint(0, 9999):04d}"
            sym = f"{code}.SZ"
        elif prefix == "68":  # 科创板
            code = f"68{rng.randint(0, 9999):04d}"
            sym = f"{code}.SH"
        elif prefix == "11" or prefix == "12":  # 可转债 (11=沪/12=深)
            sub = prefix
            code = f"{sub}{rng.randint(0, 9999):04d}"
            sym = f"{code}.{'SH' if prefix == '11' else 'SZ'}"
        else:
            code = f"{prefix}{rng.randint(0, 9999):04d}"
            sym = f"{code}.SH"
        if sym not in seen:
            seen.add(sym)
            out.append(sym)
    return out


# 预定义 universe — 真实成分股待外部数据源接入
_PREDEFINED: dict[str, dict[str, Any]] = {
    "HS300": {
        "name": "沪深 300",
        "description": "中证 300 指数成分股 (大盘蓝筹)",
        "count": 300,
        "exchange": ["SH", "SZ"],
    },
    "ZZ500": {
        "name": "中证 500",
        "description": "中证 500 指数成分股 (中盘)",
        "count": 500,
        "exchange": ["SH", "SZ"],
    },
    "ZZ1000": {
        "name": "中证 1000",
        "description": "中证 1000 指数成分股 (中小盘)",
        "count": 1000,
        "exchange": ["SH", "SZ"],
    },
    "CYB50": {
        "name": "创业板 50",
        "description": "创业板 50 指数成分股 (30 开头)",
        "count": 50,
        "exchange": ["SZ"],
    },
    "KCB50": {
        "name": "科创 50",
        "description": "科创板 50 指数成分股 (68 开头)",
        "count": 50,
        "exchange": ["SH"],
    },
    "CB_ALL": {
        "name": "全部可转债",
        "description": "沪深两市全部可转债 (11/12 开头)",
        "count": 500,
        "exchange": ["SH", "SZ"],
    },
    "ETF_ALL": {
        "name": "全部 ETF",
        "description": "沪深两市全部 ETF 基金",
        "count": 800,
        "exchange": ["SH", "SZ"],
    },
    "A_STOCK_ALL": {
        "name": "全 A 股",
        "description": "沪深两市全部 A 股 (含主板/中小板/创业板/科创板)",
        "count": 5000,
        "exchange": ["SH", "SZ"],
    },
}


# 行业 universe (申万一级行业精简 28 类)
_INDUSTRIES: dict[str, dict[str, Any]] = {
    "银行": {"code": "SW801780", "approx_count": 42},
    "证券": {"code": "SW801193", "approx_count": 50},
    "保险": {"code": "SW801191", "approx_count": 12},
    "房地产": {"code": "SW801180", "approx_count": 120},
    "半导体": {"code": "SW801081", "approx_count": 150},
    "计算机": {"code": "SW801750", "approx_count": 380},
    "医药生物": {"code": "SW801150", "approx_count": 500},
    "食品饮料": {"code": "SW801120", "approx_count": 130},
    "汽车": {"code": "SW801880", "approx_count": 250},
    "新能源": {"code": "SW801730", "approx_count": 200},
    "电力设备": {"code": "SW801730", "approx_count": 280},
    "钢铁": {"code": "SW801040", "approx_count": 50},
    "煤炭": {"code": "SW801950", "approx_count": 40},
    "有色金属": {"code": "SW801050", "approx_count": 140},
    "化工": {"code": "SW801030", "approx_count": 380},
    "机械设备": {"code": "SW801890", "approx_count": 420},
    "国防军工": {"code": "SW801740", "approx_count": 90},
    "电子": {"code": "SW801080", "approx_count": 350},
    "传媒": {"code": "SW801760", "approx_count": 140},
    "通信": {"code": "SW801770", "approx_count": 100},
    "纺织服装": {"code": "SW801130", "approx_count": 80},
    "轻工制造": {"code": "SW801140", "approx_count": 130},
    "家用电器": {"code": "SW801110", "approx_count": 80},
    "建筑材料": {"code": "SW801710", "approx_count": 80},
    "建筑装饰": {"code": "SW801720", "approx_count": 150},
    "交通运输": {"code": "SW801170", "approx_count": 130},
    "公用事业": {"code": "SW801160", "approx_count": 130},
    "农林牧渔": {"code": "SW801010", "approx_count": 100},
}


# 概念 universe (热门概念精简 30 类)
_CONCEPTS: dict[str, dict[str, Any]] = {
    "新能源汽车": {"approx_count": 180},
    "人工智能": {"approx_count": 250},
    "ChatGPT 概念": {"approx_count": 80},
    "光伏": {"approx_count": 150},
    "储能": {"approx_count": 120},
    "锂电池": {"approx_count": 130},
    "半导体设备": {"approx_count": 60},
    "国产芯片": {"approx_count": 80},
    "5G 通信": {"approx_count": 90},
    "云计算": {"approx_count": 140},
    "数据中心": {"approx_count": 70},
    "工业母机": {"approx_count": 50},
    "信创": {"approx_count": 100},
    "国企改革": {"approx_count": 200},
    "中字头": {"approx_count": 130},
    "央企": {"approx_count": 250},
    "一带一路": {"approx_count": 180},
    "白酒": {"approx_count": 25},
    "医美": {"approx_count": 40},
    "中药": {"approx_count": 60},
    "创新药": {"approx_count": 100},
    "免税": {"approx_count": 20},
    "光伏逆变器": {"approx_count": 30},
    "氢能源": {"approx_count": 60},
    "稀土永磁": {"approx_count": 40},
    "钙钛矿": {"approx_count": 25},
    "机器人": {"approx_count": 90},
    "脑机接口": {"approx_count": 20},
    "卫星互联网": {"approx_count": 40},
    "国资云": {"approx_count": 50},
}


@dataclass(frozen=True)
class UniverseSpec:
    """V2.12: 单次回测使用的 universe 规格.

    type: "predefined" | "industry" | "concept" | "custom"
    value:
      - predefined: universe_id (如 "HS300")
      - industry: 行业名 (如 "银行")
      - concept: 概念名 (如 "新能源汽车")
      - custom: {"symbols": [...]} 显式列表
    max_size: 回测时最多取多少个标的 (None 不限, 实际受 _MAX_INSTRUMENTS 限制)
    """

    type: str
    value: Any
    max_size: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)


_MAX_INSTRUMENTS = 200  # 单次回测硬上限 (防止资源爆炸)

# THS 有界调用哨兵与负结果退避状态 (soak 审计 2026-09-16, SOAK-1/SOAK-2)
_THS_TIMEOUT = object()  # 哨兵: THS 调用超时/失败/退避中
_THS_JOIN_TIMEOUT_S = 2.0
_THS_NEGATIVE_UNTIL = 0.0
_THS_NEGATIVE_MISSES = 0
_THS_LOCK = threading.Lock()


def _call_ths_bounded(fn: Any) -> Any:
    """有界调用同花顺/akshare 同步接口: daemon 线程 + join(2s) + 负结果指数退避.

    同花顺 provider 经 akshare 中转, 内部 requests 无超时, 半死连接下线程可
    永久挂起; 无退避时每次请求弃一个挂死线程, Web 常驻进程线程数无界增长
    (soak 审计 2026-09-16, SOAK-1)。线程选 daemon 而非 ThreadPoolExecutor:
    akshare 内部 requests 无超时, executor 线程非 daemon, 解释器退出时被
    atexit join 拖住 (24h 审计 #3930: pytest/门禁收尾可被拖数分钟);
    daemon 线程超时后直接放弃结果, 不阻塞进程退出。
    负结果退避只在「join 超时弃挂死线程」时设置 (60s→120s→240s→...→封顶 1h,
    成功清零); 快速失败/空结果线程已退出、无弃线程, 不设退避 (防把合法空
    结果误判成源挂死, 让后续请求还能立即重试)。
    注意: 退避是速率限制而非 single-flight —— 窗口首帧并发到达的请求各自
    预检通过后各弃一条挂死线程; 本调用方为低频 UI 端点, 并发度≈1, 近似
    「每窗口至多弃 1 条」。若未来接入高频调用方, 需改 single-flight 共享在飞结果。
    """
    global _THS_NEGATIVE_UNTIL, _THS_NEGATIVE_MISSES
    with _THS_LOCK:
        if time.monotonic() < _THS_NEGATIVE_UNTIL:
            return _THS_TIMEOUT

    box: dict[str, Any] = {}

    def _fetch() -> None:
        try:
            box["result"] = fn()
        except Exception as e:  # 失败即负结果, 不向调用方冒泡 (BLE001 全局 ignore, 无需 noqa)
            box["error"] = e

    worker = threading.Thread(target=_fetch, daemon=True)
    worker.start()
    worker.join(timeout=_THS_JOIN_TIMEOUT_S)
    if worker.is_alive():
        # 唯一会弃挂死线程的分支: join 超时且线程仍存活 → 负结果退避,
        # 把弃线程速率压到 1/窗口 (防每请求弃一个永久挂起线程)。
        with _THS_LOCK:
            _THS_NEGATIVE_MISSES += 1
            backoff = min(3600.0, 60.0 * (2 ** min(_THS_NEGATIVE_MISSES - 1, 6)))
            _THS_NEGATIVE_UNTIL = time.monotonic() + backoff
        return _THS_TIMEOUT
    if "error" in box:
        # 快速失败: 线程已退出, 无弃线程, 不设退避 (下次请求允许重试)
        logger.debug("[universes] ths 有界调用失败: %s", box["error"])
        return _THS_TIMEOUT
    result = box.get("result")
    if result:
        with _THS_LOCK:
            _THS_NEGATIVE_MISSES = 0
            _THS_NEGATIVE_UNTIL = 0.0
        return result
    # 完成但空结果: 同样无弃线程, 不设退避
    return _THS_TIMEOUT


def list_predefined_universes() -> list[dict[str, Any]]:
    """V2.12: 列出所有预定义 universe 给前端展示."""
    return [{"id": uid, "is_mock": True, **info} for uid, info in _PREDEFINED.items()]


def list_industries() -> list[dict[str, Any]]:
    """V2.12: 列出申万一级行业 (实际成分股需外部数据)."""
    return [{"name": name, "is_mock": True, **info} for name, info in _INDUSTRIES.items()]


def list_concepts() -> list[dict[str, Any]]:
    """V2.12+V2.14: 列出概念板块列表 (优先真实数据源).

    数据源优先级:
    1. 东方财富 (实时、免费) — 300+ 主流概念
    2. 同花顺 (通过 akshare) — 400+ 概念, 粒度最细
    3. stub 占位 — 硬编码 30 个热门概念
    """
    # 尝试东方财富
    try:
        from my_trader_pkg.market.concept_provider_em import get_provider as get_em

        em = get_em()
        concept_map = em.list_concepts()
        if concept_map:
            return [{"name": name, "is_mock": False, "source": "eastmoney"} for name in concept_map]
    except Exception:
        logger.info("list_concepts: 东方财富不可用，回退同花顺/stub", exc_info=True)
    # 尝试同花顺（离线补充源；有界 + 负结果退避, 见 _call_ths_bounded ——
    # akshare 无超时, 半死连接下每请求弃一个挂死线程会让 Web 常驻进程
    # 线程数无界增长, soak 审计 2026-09-16 SOAK-1）
    try:
        from my_trader_pkg.market.concept_provider_ths import get_provider as get_ths

        concept_map = _call_ths_bounded(get_ths().list_concepts)
        if concept_map is not _THS_TIMEOUT and concept_map:
            return [
                {"name": name, "is_mock": False, "source": "tonghuashun"} for name in concept_map
            ]
    except Exception:
        logger.info("list_concepts: 同花顺超时或失败，回退 stub", exc_info=True)
    # stub 兜底
    return [{"name": name, "is_mock": True, **info} for name, info in _CONCEPTS.items()]


def _try_resolve_xtquant(spec: UniverseSpec, cap: int) -> list[str] | None:
    """V2.13: 优先用 xtquant (miniqmt) 拿真实数据.

    成功返回 list[symbol]; 失败/未连接返回 None 让 stub 兜底.

    L-12 (audit_miniqmt_findings.md): 不再用 ``prov.is_available`` 做提前守卫
    (其语义已改成非阻塞、首次访问恒 False, 否则 Web Monitor polling 会卡).
    直接调 ``resolve_predefined`` / ``get_sector_constituents`` — 它们内部
    走 ``_try_connect``, 失败返 None 由我们转 None 让 stub 兜底.
    """
    try:
        from my_trader_pkg.market.universes_xt import get_provider

        prov = get_provider()
        if prov._disabled:
            # 已经显式禁用过(import / connect 失败), 不再尝试.
            return None
        if spec.type == "predefined":
            syms = prov.resolve_predefined(str(spec.value))
            return syms[:cap] if syms else None
        if spec.type in ("industry", "concept"):
            # xtquant 的 sector 涵盖申万行业 + 概念股 + 自定义板块, 统一调
            syms = prov.get_sector_constituents(str(spec.value))
            return syms[:cap] if syms else None
        # custom 类型不走 xtquant, 由 stub 直接消费 spec.value.symbols
        return None
    except Exception as e:
        logger.debug(f"[universes] xtquant fallback miss: {e}")
        return None


def _try_resolve_concept_em(spec: UniverseSpec, cap: int) -> list[str] | None:
    """V2.14: 尝试东方财富概念板块 (实时、免费)."""
    try:
        from my_trader_pkg.market.concept_provider_em import get_provider

        prov = get_provider()
        syms = prov.get_concept_constituents(str(spec.value))
        return syms[:cap] if syms else None
    except Exception as e:
        logger.debug(f"[universes] eastmoney concept miss: {e}")
        return None


def _try_resolve_concept_ths(spec: UniverseSpec, cap: int) -> list[str] | None:
    """V2.14: 尝试同花顺概念板块 (通过 akshare, 离线补充).

    有界调用 (daemon 线程 + join(2s) + 负结果退避, 见 _call_ths_bounded) ——
    旧实现直调 ``prov.get_concept_constituents`` 无任何墙钟上限, akshare
    半死连接下 preview 端点可无限期冻结事件循环 (soak 审计 2026-09-16 SOAK-2)。
    """
    try:
        from my_trader_pkg.market.concept_provider_ths import get_provider

        prov = get_provider()
    except Exception:
        return None
    syms = _call_ths_bounded(lambda: prov.get_concept_constituents(str(spec.value)))
    if syms is _THS_TIMEOUT or not syms:
        return None
    return syms[:cap]


def resolve_universe_detailed(spec: UniverseSpec) -> tuple[list[str], str, bool]:
    """V2.14: 把 UniverseSpec 解析为 (instrument_id 列表, source, is_mock).

    数据源优先级:
    1. xtquant (miniqmt 真实成分) — predefined HS300/ZZ500/CYB50/KCB50 +
       行业 + 概念股 (若客户端有该板块)
    2. 东方财富概念板块 (实时、免费) — 概念类型专属
    3. 同花顺概念板块 (akshare 离线补充) — 概念类型专属
    4. stub 占位 — 以上全部不可用时的随机假码兜底 (is_mock=True)

    source 受控枚举: xtquant/eastmoney/tonghuashun/stub/custom。
    消费方 (回测 runner) 必须据 is_mock 机械标注结论可信度 ——
    假码回测结果不得静默流出 (2026-08-28 审计裁决)。
    """
    cap = min(spec.max_size or _MAX_INSTRUMENTS, _MAX_INSTRUMENTS)

    # 第一层: 尝试 xtquant (所有类型)
    xt_syms = _try_resolve_xtquant(spec, cap)
    if xt_syms:
        return xt_syms, "xtquant", False

    # 概念板块专属: 东财 → 同花顺 → stub
    if spec.type == "concept":
        em_syms = _try_resolve_concept_em(spec, cap)
        if em_syms:
            return em_syms, "eastmoney", False
        ths_syms = _try_resolve_concept_ths(spec, cap)
        if ths_syms:
            return ths_syms, "tonghuashun", False

    if spec.type == "custom":
        # 用户自传列表非假码: 诚实标 custom (修复: 旧路径误标 stub/is_mock=True)
        if not isinstance(spec.value, dict):
            raise ValueError("custom universe value must be a dict")
        syms = spec.value.get("symbols", [])
        if not isinstance(syms, list):
            raise ValueError("custom.symbols must be a list")
        if len(syms) > cap:
            # 静默截断会让 custom 回测覆盖范围与用户预期不符且不可见
            logger.warning(
                "[universes] custom universe 截断: %d -> %d (cap), 超出部分不参与回测",
                len(syms),
                cap,
            )
        return [str(s) for s in syms[:cap]], "custom", False

    # stub 兜底 — 所有真实数据源不可用
    logger.warning(
        "[universes] resolve_universe(%s=%s) 落入 STUB 假数据兜底"
        "(xtquant 未连接 / 无该池 / warmup 未做)—— 返回随机占位码, "
        "回测结果不可信、不可用于实盘下单. 请确认 miniqmt 已连接并 warmup 对应成分.",
        spec.type,
        spec.value,
    )

    if spec.type == "predefined":
        uid = str(spec.value).upper()
        if uid not in _PREDEFINED:
            raise ValueError(f"unknown predefined universe: {uid!r}")
        info = _PREDEFINED[uid]
        # 根据 universe 类型决定 stub symbol 前缀
        if uid == "HS300":
            syms = _stub_a_stock_symbols(min(cap, 300), "60")
        elif uid == "ZZ500":
            syms = _stub_a_stock_symbols(min(cap, 500), "00")
        elif uid == "ZZ1000":
            syms = _stub_a_stock_symbols(min(cap, 1000), "60")
        elif uid == "CYB50":
            syms = _stub_a_stock_symbols(min(cap, 50), "30")
        elif uid == "KCB50":
            syms = _stub_a_stock_symbols(min(cap, 50), "68")
        elif uid == "CB_ALL":
            syms = _stub_a_stock_symbols(min(cap, info["count"]), "11")
        elif uid == "ETF_ALL":
            syms = _stub_a_stock_symbols(min(cap, info["count"]), "51")
        else:  # A_STOCK_ALL
            syms = _stub_a_stock_symbols(min(cap, info["count"]), "60")
        return syms, "stub", True

    if spec.type == "industry":
        if spec.value not in _INDUSTRIES:
            raise ValueError(f"unknown industry: {spec.value!r}")
        approx = _INDUSTRIES[spec.value]["approx_count"]
        return _stub_a_stock_symbols(min(cap, approx), "60"), "stub", True

    if spec.type == "concept":
        concept_name = str(spec.value)
        if concept_name not in _CONCEPTS:
            raise ValueError(f"unknown concept: {concept_name!r}")
        approx = _CONCEPTS[concept_name]["approx_count"]
        return _stub_a_stock_symbols(min(cap, approx), "30"), "stub", True

    raise ValueError(f"unknown universe type: {spec.type!r}")


def resolve_universe(spec: UniverseSpec) -> list[str]:
    """V2.14 薄壳: 返回 symbol 列表 (向后兼容).

    消费方需要 source/is_mock 标注 (回测 runner / 报告) 一律用
    ``resolve_universe_detailed``; 本函数仅供旧调用方与测试兼容.
    """
    return resolve_universe_detailed(spec)[0]


def preview_universe(spec: UniverseSpec, n: int = 20) -> dict[str, Any]:
    """V2.12+V2.14: 前端预览 — 返回前 n 个 symbol + 总数 + 数据源标识.

    数据源优先级:
    - xtquant (miniqmt) 真实成分: ``is_mock=False`` + ``source="xtquant"``
    - 东方财富概念板块: ``is_mock=False`` + ``source="eastmoney"``
    - 同花顺概念板块: ``is_mock=False`` + ``source="tonghuashun"``
    - stub 占位数据: ``is_mock=True`` + ``source="stub"`` + ``note`` 提示
    """
    try:
        # 单轮四层解析 (修复: 旧实现三轮失败后又调 resolve_universe 把
        # xtquant/东财/同花顺完整重跑一遍, 六次数据源尝试/逐标 RPC 翻倍)
        all_syms, source, is_mock = resolve_universe_detailed(spec)
    except ValueError as e:
        return {"symbols": [], "total": 0, "error": str(e), "is_mock": True, "source": "stub"}
    out: dict[str, Any] = {
        "symbols": all_syms[:n],
        "total": len(all_syms),
        "is_mock": is_mock,
        "source": source,
    }
    if is_mock:
        out["note"] = "当前为 stub 占位数据; xtquant/东财/同花顺 均不可用"
    return out


__all__ = [
    "UniverseSpec",
    "list_concepts",
    "list_industries",
    "list_predefined_universes",
    "preview_universe",
    "resolve_universe",
]
