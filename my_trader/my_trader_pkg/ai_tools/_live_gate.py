"""AI 写工具实时交易门控(AI-P0-01)单一实现。

审计修复(2026-06-11):after_hours / cash_management / conditional 曾各持一份
``_gate_check`` 拷贝且只认 ``"1"``,与权威源
``adapters.huaxin.live_trading_guard._TRUE_TOKENS``({"1","true","yes","on"})
口径不一致 —— 生产 .env 写 ``MT_LIVE_TRADING_ALLOW=true`` 时适配器层放行真单、
AI 写功能却整体静默不可用(fail-closed 方向但功能缺席),且违反"权威源唯一"。

收敛为本模块单一实现。

2026-08-13 收紧(audit/#275 M-03/M-04 对齐):权威源
``live_trading_guard`` 已收紧为严格 ``"1"`` 语义(``env_truthy_strict_one``,
``true/yes/on`` 一律视为 False);本处同步收紧为严格 ``== "1"``
(不直接 import —— ``adapters.huaxin`` 包 ``__init__`` 重量级,
AI Service 进程不应拉入整个适配器;若权威源语义变更须同步本处)。

注:本门控只是 AI 工具层第一道闸;真实下单仍受下游执行层
``MT_LIVE_TRADING_ALLOW`` / ``live_trading_guard`` 独立拦截(纵深防御)。
"""

from __future__ import annotations

import os

# 与 adapters.huaxin.live_trading_guard / xttrader_submit Gate 0 同口径:
# 严格 "1" 语义(env_truthy_strict_one)—— true/yes/on 一律视为 False, 防字符串误读
_STRICT_ONE: str = "1"


def gate_check() -> tuple[bool, str]:
    """AI 写工具统一门控:任一实盘开关严格 == "1" 即放行;否则阻断(dry-run 安全)。

    XTQUANT 首发单通道:xtquant 通道的真实下单由 ``XTQUANT_ALLOW_LIVE_TRADING``
    独立门控(``xttrader_submit`` Gate 0),不设华鑫专属 ``MT_LIVE_TRADING_ALLOW``。
    若本门控只认 HX 开关,XTQUANT-only 实盘下 AI 写工具会静默不可用(fail-closed
    但**功能缺席**)。故两个开关只要开其一即放行;下游每个通道仍在执行层各自
    独立拦截(Gate 0 / ``live_trading_guard``),不会因本层放行而越权下单。
    """
    for _env in ("MT_LIVE_TRADING_ALLOW", "XTQUANT_ALLOW_LIVE_TRADING"):
        raw = os.environ.get(_env, "").strip()
        if raw == _STRICT_ONE:
            return True, ""
    return (
        False,
        (
            "实盘开关(MT_LIVE_TRADING_ALLOW / XTQUANT_ALLOW_LIVE_TRADING)未严格置 1, "
            "AI 实时交易被阻断(dry-run 安全)"
        ),
    )
