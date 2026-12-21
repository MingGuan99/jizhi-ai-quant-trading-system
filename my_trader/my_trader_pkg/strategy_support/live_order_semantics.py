"""实盘可执行订单语义 —— 声明、校验与豁免的唯一权威（实盘对齐 SPEC P1 机械闸）。

权威 SPEC：``docs/实盘对齐_装配订单层与策略层本地跟踪_SPEC_20260919.md``
（G3 / 闸 B / 闸 C / 裁决 K-1(a)+(b) 双层，P1 于 2026-09-28 落地）。

背景（A2 硬缺口形态）
--------------------
回测侧 ``strategies/_ema_cross_base`` 合法入口类型是
``{market, limit, stop, bracket, twap}``（``_VALID_ENTRY_TYPES``），而**实盘通道
xtquant 只能执行 MARKET/LIMIT**（来源 ``adapters/xtquant/xttrader_submit.py``
对不支持的订单类型走 ``generate_order_rejected``，且拒单仅审计面可见——P0-1
取证结论）。若把 ``entry_type=bracket`` 等不可执行语义写进实盘参数，策略会
带着「有仓位无保护」的形态上线，直到真实下单被通道拒绝才暴露。

本模块把「哪些订单语义可在实盘执行」变成**单一事实源**，供三处消费（同一
实现，禁止复制判定逻辑）：

1. ``strategy_params_manager`` —— 配置**加载期**校验（K-1(a)，fail-visible
   拒绝，防「有仓位无保护」）；
2. ``strategies/registry.build_live_strategy`` —— **装配期**二次校验
   （K-1(b)，防绕过参数文件直接 ``set_live_params``）；
3. ``scripts/check_live_order_semantics.py`` —— 门禁 ``live-order-semantics``
   （含 ``quality_ratchets/baselines/live_order_semantics.json`` 棘轮只减不增）。

边界（SPEC §6）：只拦「通道不可执行组合」，**不修改任何现有配置值**；
豁免须在 registry 显式声明并写明理由（≥10 字），豁免面只减不增。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeGuard

#: 实盘通道可执行的订单语义基线。xtquant 通道仅 MARKET/LIMIT；
#: CTP 期货通道进第二版发行包时按其能力另行扩展（届时改这里 + 棘轮基线，
#: 单一权威，禁止在消费方各自硬编码）。
LIVE_EXECUTABLE_ORDER_SEMANTICS: frozenset[str] = frozenset({"market", "limit"})

#: 实盘参数中承载订单语义的键（策略配置目前只有 ``entry_type`` 一个；
#: 未来新增同类键在此登记，三处消费自动生效）。
ORDER_SEMANTICS_PARAM_KEYS: tuple[str, ...] = ("entry_type",)

#: 豁免理由最小长度（防敷衍豁免；与 ``[assert-private-ok]`` 等 ≥10 字惯例同源）。
MIN_EXEMPTION_REASON_LEN = 10


def normalize_semantics(values: Any) -> frozenset[str]:
    """把声明的语义集合归一为小写 frozenset；空/非字符串元素即抛 ``ValueError``。"""
    if not values:
        raise ValueError("live_order_semantics 不能为空；默认不传即 {market, limit}")
    out: set[str] = set()
    for v in values:
        if not isinstance(v, str) or not v.strip():
            raise ValueError(f"live_order_semantics 元素必须是非空字符串，实得 {v!r}")
        out.add(v.strip().lower())
    return frozenset(out)


def semantics_violations(
    strategy_id: str,
    params: Mapping[str, Any],
    declared: frozenset[str],
) -> list[str]:
    """校验一份参数 dict 中的订单语义键是否都在声明集合内，返回违规描述列表。

    值不在 ``declared`` 内即违规（``declared`` 默认 = 通道可执行基线）。
    只读参数、不抛异常 —— 调用方（加载器/装配闸/门禁脚本）各自决定
    fail-visible 的形态（raise / exit 2）。
    """
    violations: list[str] = []
    for key in ORDER_SEMANTICS_PARAM_KEYS:
        raw = params.get(key)
        if raw is None:
            continue
        if not isinstance(raw, str):
            violations.append(
                f"策略 {strategy_id!r} 实盘参数 {key}={raw!r} 非字符串，无法判定订单语义"
            )
            continue
        val = raw.strip().lower()
        if val not in declared:
            violations.append(
                f"策略 {strategy_id!r} 实盘参数 {key}={raw!r} 不在其声明的实盘可执行"
                f"订单语义 {sorted(declared)} 内（通道默认仅支持 "
                f"{sorted(LIVE_EXECUTABLE_ORDER_SEMANTICS)}；豁免须在 registry 显式声明并写理由）"
            )
    return violations


def format_violations_as_error(violations: list[str]) -> ValueError:
    """把违规列表打包成 fail-visible 的 ``ValueError``（加载器/装配闸共用文案）。"""
    return ValueError(
        "实盘参数订单语义校验失败（实盘对齐 SPEC P1 闸 C，fail-visible 拒绝加载）：\n  - "
        + "\n  - ".join(violations)
    )


def exemption_is_valid(reason: Any) -> TypeGuard[str]:
    """豁免理由是否达标（非空字符串且 ≥ :data:`MIN_EXEMPTION_REASON_LEN` 字）。

    ``TypeGuard[str]``：调用方 ``if not exemption_is_valid(x): raise`` 后 mypy
    可把 ``x`` 收窄为 ``str``（registry.py 的 ``reason = x.strip()`` 依赖此收窄；
    旧 ``bool`` 返回型使 #6569 的该行报 union-attr）。
    """
    return isinstance(reason, str) and len(reason.strip()) >= MIN_EXEMPTION_REASON_LEN
