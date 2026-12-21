"""题材成分弹性 β 回填 (SPEC §9.5, G2 指标层补全).

## 口径 (SPEC §9.5 原文)

```
r_θ(t) = Σ_i w(i,t−1) × r_i(t)            -- 题材因子收益 (权重加权)
β_i     = Cov60d(r_i, r_θ) / Var60d(r_θ)   -- 滚动 60 交易日
```

回填 ``theme_members.elasticity``; β 用途 (SPEC §9.5): ① G4 后由 IC 决定是否入
受益权重公式; ② D1/D1.5 候选排序 (高 β 核心成分优先)。

## 与 SPEC 的三处口径差异 (显式登记)

1. **权重的时序维**: SPEC 写 ``w(i,t−1)``, 但 ``theme_members.weight`` **无时序仓**
   (只有当前值)。本实现用当前权重作**常数**, 与 SPEC 在「窗口内权重未变」时等价;
   权重实际季度调样 (SPEC §8.5), 故对 60 日窗口是良好近似。留痕于输出 meta。
2. **收益率**: 用日频简单收益率 ``close_t/close_{t-1} − 1`` (非对数), 与 §9.3 的
   ``z20d(等权成分近 5 日收益)`` 同族口径一致。
3. **样本不足**: 有效 bar 数 < ``window`` → 该成分**不写** (保持 NULL, 诚实缺席),
   不写 0 —— 0 会被下游当「无弹性」而非「未测」。

## PIT 纪律

``as_of`` 必填语义 (对齐 ``lt.factors.load_price_series``): 不传时会用「今天」,
而回填历史日会把今日行情写进历史截面。取数走该单一权威 (禁自建 xtquant 调用)。

## 单一取数权威

收盘序列一律 ``my_trader_pkg.intel.lt.factors.load_price_series`` (ms/lt/mt/st 共用) ——
本模块只做「序列 → β」的纯计算与编排, 不新增第二条取数路径。
"""

from __future__ import annotations

import logging
import math
from typing import Any, Callable

logger = logging.getLogger("intel.theme_elasticity")

ELASTICITY_WINDOW = 60  # SPEC §9.5: 滚动 60 交易日


def daily_returns(closes: list[float]) -> list[float]:
    """收盘序列 → 日频简单收益率序列 (长度 = len(closes) - 1).

    非有限值/非正前收 → 该点记 ``nan`` (由调用方在定窗时整段判废, 不静默填 0)。
    """
    out: list[float] = []
    for prev, cur in zip(closes, closes[1:], strict=False):
        if not (math.isfinite(prev) and math.isfinite(cur)) or prev <= 0:
            out.append(math.nan)
        else:
            out.append(cur / prev - 1.0)
    return out


def factor_returns(
    member_returns: dict[str, list[float]], weights: dict[str, float]
) -> list[float]:
    """题材因子收益 r_θ = Σ w_i · r_i (按**尾部对齐**, 缺失成分不参与当日).

    对齐规则: 各成分序列长度可能不同 (上市/停牌差异), 一律按**尾部**对齐 ——
    最后一个元素是同一天 (as_of 当日), 这是 ``load_price_series`` 的序列语义。
    当日无任何有效成分 → 该日记 ``nan``。
    权重为 0/缺失的成分不参与 (与 SPEC §7.2「weight=0 不进加权口径」一致)。
    """
    usable = [(c, weights[c], member_returns[c]) for c in member_returns if weights.get(c)]
    if not usable:
        return []
    maxlen = max(len(series) for _, _, series in usable)
    total_w = sum(w for _, w, _ in usable)
    out: list[float] = []
    for k in range(1, maxlen + 1):
        acc = 0.0
        w_acc = 0.0
        for _code, w, series in usable:
            if len(series) < k:
                continue
            v = series[-k]
            if not math.isfinite(v):
                continue
            acc += w * v
            w_acc += w
        out.append(acc / w_acc if w_acc > 0 else math.nan)
    out.reverse()  # 由尾到头收集 → 翻正为时间升序
    if total_w <= 0:
        return []
    return out


def rolling_beta(member: list[float], factor: list[float], window: int) -> float | None:
    """β = Cov(r_i, r_θ) / Var(r_θ) 于最后 ``window`` 个对齐样本; 不足/退化 → None.

    退化情形 (诚实缺席, 不编造):
    - 对齐样本 < ``window`` (含任一侧过短);
    - 窗口内存在非有限值;
    - ``Var(r_θ) == 0`` (题材因子恒定 ⇒ 除零无意义)。
    用**样本**协方差 (n−1 分母), 与 OLS 斜率同解。
    """
    n = min(len(member), len(factor))
    if n < window:
        return None
    xs = factor[-window:]
    ys = member[-window:]
    if not all(math.isfinite(v) for v in xs) or not all(math.isfinite(v) for v in ys):
        return None
    mx = sum(xs) / window
    my = sum(ys) / window
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / (window - 1)
    var = sum((x - mx) ** 2 for x in xs) / (window - 1)
    if var <= 0:
        return None
    return round(cov / var, 4)


def compute_theme_betas(
    theme_members: dict[str, list[tuple[str, float]]],
    closes: dict[str, list[float]],
    *,
    window: int = ELASTICITY_WINDOW,
) -> dict[str, dict[str, float]]:
    """{theme_id: [(code, weight)]} + {code: closes} → {theme_id: {code: β}}.

    纯函数 (无 IO, 便于钉): 逐题材算因子收益 → 逐成分算 β; 任何成分缺序列 /
    样本不足 / 退化 → 该成分**不出现在结果里** (调用方保持 NULL)。
    """
    out: dict[str, dict[str, float]] = {}
    for tid, members in theme_members.items():
        series: dict[str, list[float]] = {}
        weights: dict[str, float] = {}
        for code, weight in members:
            c = closes.get(code)
            if not c or len(c) < 2 or weight <= 0:
                continue
            rets = daily_returns(c)
            if all(not math.isfinite(v) for v in rets):
                continue
            series[code] = rets
            weights[code] = weight
        if not series:
            continue
        fr = factor_returns(series, weights)
        if not fr:
            continue
        betas: dict[str, float] = {}
        for code, rets in series.items():
            beta = rolling_beta(rets, fr, window)
            if beta is not None:
                betas[code] = beta
        if betas:
            out[tid] = betas
    return out


def load_member_closes(
    codes: list[str],
    as_of: Any,
    *,
    lookback_days: int = 130,
    loader: Callable[..., dict[str, list[float]]] | None = None,
) -> dict[str, list[float]]:
    """成分收盘序列装载 (单一权威 ``lt.factors.load_price_series``).

    ``lookback_days`` 缺省 130 自然日 ≈ 90 交易日 (60 日窗口 + 停牌/上市缓冲);
    ``loader`` 为测试注入点 (生产不传 = 走权威实现; 禁自建第二条取数路径)。
    """
    if not codes:
        return {}
    # 权威取数要求**带交易所后缀**符号 (裸码批量 invalid stockCode 实证); 题材成员
    # 是双形态 (652 带后缀 / 12957 裸码) ⇒ 一律经路由权威归一后再取。
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    syms: list[str] = []
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            syms.append(sym)
    if not syms:
        return {}

    # 生产路径走 meta 装载 + 尾日新鲜闸 (2026-09-15 增量审计 ID-1):
    # factor_returns 尾部对齐的前提是「各成分序列末元素 == as_of 当日」,
    # 而权威装载的 finite_span 会截掉尾部非有限段 —— 停牌/本地数据末端
    # 缺失的成分其末元素是最后一个有效交易日而非 as_of, 尾对齐把陈旧
    # 收益错位映射到 as_of 及其后每一天, 污染全题材因子序列 (E3 探针:
    # factor_returns({'A':[0.1],'B':[0.5,-0.5]},…) → [0.5, -0.2])。
    # 尾日 != as_of 的成分不参与本批 (诚实缺席, β 保持 NULL), 与 V 面
    # 陈旧指数剔除 (IC-2) 同纪律。注入 loader 的测试契约不变 (绕过闸)。
    from my_trader_pkg.intel.lt.factors import load_price_series_meta

    # 两装载路径共一个「取数失败诚实降级」出口 (不炸批; 棘轮 fail_open_returns
    # 只允许本文件 1 处 —— 拆两个 try 会推高债务面)。
    try:
        if loader is not None:
            return loader(syms, lookback_days=lookback_days, as_of=as_of) or {}
        meta = load_price_series_meta(syms, lookback_days=lookback_days, as_of=as_of) or {}
    except Exception as e:
        logger.warning("弹性 β 取数失败, 本批缺席: %s", e)
        return {}
    iso = as_of.strftime("%Y%m%d") if hasattr(as_of, "strftime") else str(as_of)
    out_closes: dict[str, list[float]] = {}
    stale_n = 0
    for bare, m in meta.items():
        closes_i = (m or {}).get("closes") or []
        last_date = str((m or {}).get("last_date") or "")
        if not closes_i:
            continue
        if last_date and iso and last_date != iso:
            stale_n += 1
            continue
        out_closes[str(bare)] = list(closes_i)
    if stale_n:
        logger.warning(
            "弹性 β 剔除末端陈旧成分 %d/%d 只 (last_date != %s, 尾对齐前提不成立)",
            stale_n,
            len(meta),
            iso,
        )
    return out_closes


__all__ = [
    "ELASTICITY_WINDOW",
    "compute_theme_betas",
    "daily_returns",
    "factor_returns",
    "load_member_closes",
    "rolling_beta",
]
