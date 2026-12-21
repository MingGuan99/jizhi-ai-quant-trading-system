"""IPC 命令处理器基类 (C-06 收敛拆分).

从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

logger = logging.getLogger(__name__)


def _to_jsonable(v: Any) -> Any:
    """把执行回调的返回值转成 JSON 可序列化形式（已是基础类型则原样返回）."""
    if v is None or isinstance(v, (bool, int, float, str, list, dict)):
        return v
    if hasattr(v, "to_dict") and callable(v.to_dict):
        try:
            return v.to_dict()
        except Exception as e:
            logger.debug(f"to_dict failed: {e}")
    return str(v)


def _wrap_callback_result(result: Any) -> dict[str, Any]:
    """把执行回调的返回值归一成 ack dict.

    关键规则：如果回调显式返回了一个 dict 并且带有 ``success`` 键，以该
    dict 为准（回调已自己表达了成败）；否则默认视为成功，把返回值塞到
    ``result`` 字段.
    """
    if isinstance(result, dict) and "success" in result:
        ack: dict[str, Any] = {}
        for k, v in result.items():
            ack[k] = _to_jsonable(v)
        return ack
    return {"success": True, "result": _to_jsonable(result)}


def _not_wired_reason(feature: str, scenario: str) -> str:
    """生成清晰的 not-wired 失败 error 字段.

    Args:
        feature: 功能名（如 "条件单 OCO" / "改单" / "算法单"）
        scenario: ``"trader"`` / ``"web_submit"`` / ``"structural"``
    """
    _REASON_NEEDS_TRADER = (
        "需要 trader 已登录.请确认：(1) MT_LIVE_TRADING_ALLOW=1；"
        "(2) HUAXIN_TRADER_FRONT / HUAXIN_ACCOUNT / HUAXIN_PASSWORD 完整；"
        "(3) 不在 --fake-quotes 模式.登录链见 trader_login.py"
        "（attempt_connect_login；主链已收敛至 adapters/huaxin/client_lifecycle.py）."
    )
    _REASON_WEB_SUBMIT_NOT_ENABLED = (
        "Web UI 手动下单未启用.手动下单请通过策略提交（HuaxinExecutionClient."
        "submit_market_order / submit_limit_order）；本通道仅用于 close/reverse/"
        "cancel/modify 等管控类操作."
    )
    _REASON_STRUCTURAL_FALLBACK = (
        "理论上 dispatcher 启动时已注入此回调；若看到此消息说明 set_execution_callbacks 被"
        "覆写空 dict 或 dispatcher 实例化路径偏离 run_hft_engine 装配"
        "（engine_assembly.wire_execution_callbacks）.请检查 Engine 启动日志."
    )
    table = {
        "trader": _REASON_NEEDS_TRADER,
        "web_submit": _REASON_WEB_SUBMIT_NOT_ENABLED,
        "structural": _REASON_STRUCTURAL_FALLBACK,
    }
    return f"{feature} 暂不可用：{table.get(scenario, scenario)}"


class CommandHandler:
    """命令处理器基类.

    每个 handler 通过 ``self._d`` 引用父 CommandDispatcher 实例，
    通过 property 访问共享状态.
    """

    def __init__(self, dispatcher: Any) -> None:
        self._d = dispatcher

    # ---- 便捷访问器 ----

    @property
    def ipc(self) -> Any:
        return self._d._ipc

    @property
    def strategies(self) -> Any:
        return self._d._strategies

    @property
    def execs(self) -> Any:
        return self._d._execs

    @property
    def account_execs(self) -> Any:
        return self._d._account_execs

    @property
    def event_bridge(self) -> Any:
        """共享 EventBridge 访问器 (P2-20260527-01 第2部分).

        由 ``CommandDispatcher.set_event_bridge`` 注入到 ``self._d._event_bridge``，
        dry-run / 单测下为 ``None``. StrategyHandler 在策略 start/stop/pause/resume
        成功后经此 best-effort 推 EVT_STRATEGY_STATUS. 缺此访问器时
        ``StrategyHandler._publish_status`` 会裸抛 AttributeError，被外层
        try/except 吞成 success=False（策略实际已执行但回报失败）.
        """
        return self._d._event_bridge

    # ---- 审计日志代理 ----

    def audit(self, cmd: str, args: dict[str, Any], success: bool, error: str | None) -> None:
        """代理到 CommandDispatcher._audit."""
        self._d._audit(cmd, args, success, error)

    # ---- 执行回调代理 ----

    def get_exec_callback(self, cmd_name: str, account_id: str | None = None) -> Any:
        """代理到 CommandDispatcher._get_exec_callback."""
        return self._d._get_exec_callback(cmd_name, account_id)

    # ---- 异步结果辅助 ----

    @staticmethod
    async def _await_result(result: Any) -> Any:
        """统一处理可能为协程的回调结果."""
        if asyncio.iscoroutine(result):
            return await result
        return result
