"""数值工具单一权威家：``to_finite_float``（数值归一, 收敛 2026-09-14）+
``percentile_linear``（线性插值百分位, 收敛 2026-09-22, 详见各函数收敛史）+
``coerce_int_quantity``（数量输入收严, 新增 2026-09-29）。

把「来自外部（JSON / SQLite / 上游 payload）的任意值」归一为**有限 float**:
非 ``int`` / ``float``、非有限（NaN / ±inf）、超出 float 表示范围的超大整数
→ ``None``（不编造）。契约由 4 处历史调用点的 docstring 一致声明
（「非法/非有限 → None」）。

**收敛史**：本函数体此前在 4 处**逐字重复** —— ``intel/ms/catalyst._num`` /
``intel/ms/cli._finite`` / ``intel/ms/validate_metrics._number`` /
``intel/market_state/stock._num``（违反「同语义禁止双实现」）。4 份副本对超大整数
都会抛 ``OverflowError``：``math.isfinite`` 内部要把 ``int`` 转 ``float``，
量级超过 ``1.7977e308`` 即先行抛出，而各处 docstring 又都声明「非法/非有限 →
None」—— 崩溃路径与自述契约相反。收敛为一处并补 ``OverflowError`` 守卫：
对原有可达输入（JSON/SQLite 里的正常数值）**行为逐字节等价**，只把崩溃路径改为
诚实降级。
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any


def to_finite_float(value: Any) -> float | None:
    """任意值 → 有限 ``float``；非法 / 非有限 / 超出 float 范围 → ``None``（不编造）。

    ``bool`` 判非法（``type`` 精确判型而非 ``isinstance``：``True`` 是 ``int`` 子类，
    但作为数值无意义）—— 与原 4 处实现同口径，勿改成 ``isinstance``。
    """
    if type(value) not in (int, float):
        return None
    try:
        if not math.isfinite(value):
            return None
        return float(value)
    except (OverflowError, TypeError, ValueError):
        # 超大整数（量级 > max float）: math.isfinite / float() 均抛 OverflowError
        return None


def coerce_int_quantity(value: Any, *, name: str = "quantity") -> tuple[int | None, str | None]:
    """任意入参 → **正整数股数**；失败返回 ``(None, 原因)``（不编造、不截断）。

    数量契约的输入收严口径（申报数量契约差集审计第四批, 2026-09-29）：
    拒绝 ``bool``（``int(True)=1`` 会把布尔开关变成 1 股委托）、``NaN``/``±inf``、
    带小数 float（``int(200.5)=200`` 静默截断是资金路径活雷）、不可解析值、非正数；
    接受整数、整值 float（``200.0``）与数字字符串（``"200"``）。

    **收敛史 / 权威边界**：同口径实现现有 4 处 —— 本函数（新增唯一权威）、
    ``adapters/xtquant/xttrader_convenience._coerce_int_quantity``（D6）、
    ``ai_tools/_validation.int_shares``（A-014/J57-10）、
    ``web_monitor/routers/extras.parse_body_positive_int_quantity``（D6/D9）。
    存量诸处文案被多处既有钉子逐字断言（如 ``"非法 quantity"``），本批**保持文案
    与行为不变**；消费点接线分两档：新增消费点（``execution/xtquant_algo_bridge``、
    ``ipc/strategy_protocol``、``strategy_support/strategy_runtime``）直接接本权威，
    存量 ``conditional/nt_conditional_factory._parse_quantity`` 改为委托本权威并
    保留其既有文案（该路径本就属 D6 收严面，不在「零行为变化」承诺内）。
    剩余三处的整体收敛登记台账 O16。

    接受形态与既有实现一致：整数、整值 float（``200.0``）、数字字符串（``"200"``、
    含 ``"2e2"`` 这类 float 可解析形态）；``bool`` 一律拒。
    """
    if isinstance(value, bool):
        return None, f"{name} 必须为整数股数, got {value!r} (bool 不是数量)"
    if isinstance(value, int):
        # 精确整数路径（第四批盲审 P3 修正）：不先过 float —— `float()` 会把
        # >2**53 的整数静默舍入（7205759403792793601 → ...600，%100 由 1 变 0），
        # 与本函数「不编造、不截断」契约矛盾。仅保留「能否表示为有限 float」的
        # 可表达性检查（10**400 这类巨整仍 fail-closed，避免下游 Quantity() 溢出）。
        try:
            float(value)
        except OverflowError:
            return None, f"{name} 超出可表达范围, got {value!r}"
        qty = value
    else:
        try:
            qty_f = float(value)
        except (TypeError, ValueError, OverflowError):
            return None, f"{name} 必须为整数股数, got {value!r}"
        if not math.isfinite(qty_f):
            return None, f"{name} 必须为有限数值, got {value!r}"
        if qty_f != int(qty_f):
            return None, f"{name} 必须为整数股数, got {value!r}"
        qty = int(qty_f)
    if qty <= 0:
        return None, f"{name} 必须为正数, got {value!r}"
    return qty, None


def percentile_linear(values: Sequence[int | float], q: float) -> float:
    """线性插值百分位（与 numpy ``np.percentile`` 同级口径），``0 <= q <= 100``。

    空序列 → ``0.0``；单元素 → 该元素；其余按 ``k = (n-1)*q/100`` 线性插值。

    **收敛史（R8 B 线残留清偿, 2026-09-22）**：本函数体此前在 3 处**逐字重复** ——
    ``ab_live/report._percentile`` / ``counterfactual/report._percentile`` /
    ``shadow/report._percentile``（违反「同语义禁止双实现」）。收敛为单源，三处以
    ``import ... as _percentile`` 接线；函数体取自原三拷贝共同原文，对可达输入
    **行为逐字节等价**。

    第 4 处 ``ai_tools/tools/risk_query._percentile`` 是**分数制（q∈0..1）**副本：
    其插值权重 ``1-frac`` 与本处 ``hi-k`` 代数等价，但浮点舍入路径不同、不可证
    逐字节相等；现实现对空序列返回 ``0.0``、单元素返回该元素，与本函数口径一致
    （此前 docstring 记「空序列 IndexError」已过期，2026-10-20 勘误）。用户裁决
    「登记豁免 + 对拍钉」：保留该分数制副本，不接本函数；等价性由
    ``tests/test_ed_c14_mechanical_20261020.py`` 的整数网格对拍（差 ≤ 1e-12）钉住，
    未经裁决勿改接。另 ``ml/inference_gateway._percentile`` 是最近邻序统计
    （int 截断，非线性插值），语义不同名，不在收敛范围。
    """
    if not values:
        return 0.0
    if len(values) == 1:
        return float(values[0])
    sorted_vals = sorted(values)
    k = (len(sorted_vals) - 1) * q / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    if lo == hi:
        return float(sorted_vals[int(k)])
    return float(sorted_vals[lo]) * (hi - k) + float(sorted_vals[hi]) * (k - lo)


__all__ = ["coerce_int_quantity", "percentile_linear", "to_finite_float"]
