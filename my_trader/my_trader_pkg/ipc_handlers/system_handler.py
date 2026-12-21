"""快照/账户/策略市场处理器 (C-06 收敛拆分).

从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）.

包含：
  - _on_req_snapshot: 快照拉取
  - _on_account_list: 多账户列表
  - _on_account_switch: 账户切换
  - _on_marketplace_*: 策略市场管理
"""

from __future__ import annotations

import asyncio
from copy import deepcopy
import logging
from typing import Any

from my_trader_pkg.ipc_handlers.base import CommandHandler, _not_wired_reason

logger = logging.getLogger(__name__)


def _channel_id_list(value: Any) -> list[str]:
    """把 router 的 known/switchable 通道收成 ``list[str]``.

    MagicMock 在单测里常只设 ``known_channels``；``switchable_channels``
    会变成可迭代的假对象。只认 list/tuple，避免 ``list(MagicMock)`` 失控。
    """
    if callable(value) and not isinstance(value, (list, tuple)):
        try:
            value = value()
        except Exception:
            return []
    if isinstance(value, (list, tuple)):
        return [str(x) for x in value if x]
    return []


def _read_channel_ids(owner: Any, attr: str) -> list[str] | None:
    """读 ``owner.attr`` 为通道 id 列表。

    返回 ``None`` 表示属性缺失或是 MagicMock 自动属性（调用方应回退 known）。
    返回 list（可空）表示真实值——空元组必须原样透出，不得当成「没传」。
    """
    if not hasattr(owner, attr):
        return None
    value = getattr(owner, attr)
    # MagicMock 未显式赋值时会吐出 Mock 自动属性；空元组必须与「没传」分开。
    if type(value).__module__ == "unittest.mock":
        return None
    return _channel_id_list(value)


def _routing_capability_payload(router: Any) -> dict[str, Any] | None:
    """读取 VenueRouter 能力快照；测试替身的自动 MagicMock 属性不透传。

    capability 是 IPC 契约的一部分，但旧引擎/旧替身可能没有该字段。只有
    调用方明确返回 mapping 才附加，保持旧 ACK 结构向后兼容。
    """
    for attr in ("routing_capability", "get_routing_capability"):
        value: Any = None
        try:
            value = getattr(router, attr)
            if callable(value):
                value = value()
        except Exception:
            logger.debug("读取 venue routing capability 失败: %s", attr, exc_info=True)
        if isinstance(value, dict):
            return dict(value)
    return None


class SystemHandler(CommandHandler):
    """快照/账户/策略市场处理器."""

    async def on_req_snapshot(self, payload: dict[str, Any]) -> dict[str, Any]:
        """响应 Web 启动后的首次拉取快照.支持按 ``activeAccountId`` 过滤."""
        try:
            active_account_id = payload.get("activeAccountId")
            if self._d._snapshot_provider is not None:
                snap = self._d._snapshot_provider()
                if asyncio.iscoroutine(snap):
                    snap = await snap
                if not isinstance(snap, dict):
                    raise TypeError("业务快照必须是对象")
                snap = deepcopy(snap)
            else:
                raise RuntimeError("业务快照尚未接线")

            for name in ("strategies", "positions", "orders"):
                rows = snap.get(name)
                if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                    raise TypeError(f"业务快照缺少完整的 {name} 列表")

            if active_account_id and str(active_account_id) != "default":
                positions = snap.get("positions", [])
                orders = snap.get("orders", [])
                snap["positions"] = [
                    p
                    for p in positions
                    if str(p.get("account_id", "default")) == str(active_account_id)
                ]
                snap["orders"] = [
                    o
                    for o in orders
                    if str(o.get("account_id", "default")) == str(active_account_id)
                ]

            self.audit("req_snapshot", payload, True, None)
            return {**snap, "success": True}
        except Exception as e:
            self.audit("req_snapshot", payload, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 多账户管理 ----

    async def on_account_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            from my_trader_pkg.execution.accounts import client_id_for, parse_accounts

            parsed = parse_accounts()
            accounts = []
            for a in parsed:
                accounts.append(
                    {
                        "id": a["id"],
                        "name": a["name"],
                        "client_id": client_id_for(a["id"]),
                        "env": a.get("env", ""),
                    }
                )
            return {"success": True, "accounts": accounts}
        except ImportError:
            return {
                "success": True,
                "accounts": [{"id": "default", "name": "default", "client_id": "HUAXIN"}],
            }
        except Exception as e:
            logger.exception("_on_account_list 失败")
            return {"success": False, "error": str(e)}

    async def on_account_switch(self, payload: dict[str, Any]) -> dict[str, Any]:
        account_id = str(payload.get("account_id", "default"))
        try:
            from my_trader_pkg.execution.accounts import parse_accounts, set_active_account

            parsed = parse_accounts()
            valid_ids = {a["id"] for a in parsed}
            if account_id not in valid_ids:
                return {
                    "success": False,
                    "error": f"Unknown account_id: {account_id!r}",
                }

            ok = set_active_account(account_id)
            if not ok:
                return {"success": False, "error": "Account switch rejected"}

            self.audit("account_switch", {"account_id": account_id}, True, None)

            # multi_account_router 状态面随 R8 G4/G5 裁决退役 (2026-09-08,
            # 零装配零消费); 响应不再含 router_stats 键。
            return {
                "success": True,
                "active_account_id": account_id,
            }
        except ImportError:
            return {"success": False, "error": "Account module unavailable"}
        except Exception as e:
            logger.exception("_on_account_switch 失败")
            self.audit("account_switch", {"account_id": account_id}, False, str(e))
            return {"success": False, "error": str(e)}

    # ---- 交易通道运行时切换（venue alias 重路由 + 重订阅） ----

    async def on_trade_channel_switch(self, payload: dict[str, Any]) -> dict[str, Any]:
        """运行时切换交易通道：在 NT data/exec engine 上重新注册 SH/SZ/BJ
        venue 路由到新通道 client，并把已订阅 instrument 在新 client 上重订阅.

        本 handler 由 Web POST /api/trade-channel 在更新本地持久化后通过 IPC
        触发；Engine 单进程模式下无 NT 装配时 venue_router 单例为 None，
        会返回 ``not_wired`` 让 Web 端按"engine 未起 / 未装配"处理.
        """
        target = str(payload.get("channel", "")).strip()
        if not target:
            return {"success": False, "error": "channel is required"}
        # operator 由 web_monitor.routers.trade_channel POST handler 注入 IPC payload,
        # 缺省 "" → router 侧记为 anonymous; 用于 VENUE_ROUTE_SWITCH 审计.
        operator = str(payload.get("operator", "")).strip()
        try:
            from my_trader_pkg.execution.venue_router import get_router
        except ImportError as e:
            return {"success": False, "error": f"venue_router unavailable: {e}"}

        router = get_router()
        if router is None:
            return {
                "success": False,
                "error": "venue_router not wired (TradingNode 未装配 / Engine 未起)",
            }
        try:
            report = router.switch_to(target, operator=operator)
        except ValueError as e:
            self.audit(
                "trade_channel_switch", {"channel": target, "operator": operator}, False, str(e)
            )
            response = {"success": False, "error": str(e)}
            capability = _routing_capability_payload(router)
            if capability is not None:
                response["routing_capability"] = capability
            return response
        except Exception as e:
            logger.exception("trade_channel_switch 失败")
            self.audit(
                "trade_channel_switch", {"channel": target, "operator": operator}, False, str(e)
            )
            response = {"success": False, "error": str(e)}
            capability = _routing_capability_payload(router)
            if capability is not None:
                response["routing_capability"] = capability
            return response
        self.audit("trade_channel_switch", {"channel": target, "operator": operator}, True, None)
        # K-002 (2026-08-16) 的 explain TraceStore 写入点已随 DSH 迁移 (#3571 删除
        # python/ai/ 全包) 于 2026-08-18 移除: ai.explain.bindings 不存在后每次
        # 通道切换都 ModuleNotFoundError 被吞成异常日志, 溯源实际早已失效, 只剩
        # 噪音(24h 审计发现④; 清偿口径同 #3577 对 rlhf 死 import 的整段移除)。
        response = {"success": True, **report}
        capability = _routing_capability_payload(router)
        if capability is not None:
            response["routing_capability"] = capability
        return response

    async def on_trade_channel_status(self, payload: dict[str, Any]) -> dict[str, Any]:
        """只读查询 Engine 侧 venue_router 实际激活通道 (2026-08-08 通道切换审计 F3).

        供 Web ``GET /api/trade-channel`` 对账: engine 重启时若持久化通道在本进程
        未注册会 fallback 到第一可用通道 (仅 engine 侧 WARNING 日志), Web 端此前
        无感知入口. 本命令把 engine 真实 ``active_channel`` 透出, 让 Web 快照能
        标记 ``channel_diverged``.

        只读、不下单、不改状态, 不写 audit (commands.log 不被页面轮询刷爆).
        router 未装配 (Engine 未起 / 单进程 Web 模式) 返回 ``success=False``,
        由 Web 侧按"无法对账"降级处理 (不附加字段, GET 不报错).
        """
        try:
            from my_trader_pkg.execution.venue_router import get_router
        except ImportError as e:
            return {"success": False, "error": f"venue_router unavailable: {e}"}

        router = get_router()
        if router is None:
            return {
                "success": False,
                "error": "venue_router not wired (TradingNode 未装配 / Engine 未起)",
            }
        known = _read_channel_ids(router, "known_channels") or []
        switchable = _read_channel_ids(router, "switchable_channels")
        response: dict[str, Any] = {
            "success": True,
            "active_channel": router.active_channel,
            "known_channels": known,
            # P1-4：仅行情、无 exec 的通道仍会出现在 known 里（--paper-real
            # 的 xtquant_miniqmt）。Web overlay 按 switchable 标可用，避免
            # UI 显示能切、POST 被原子拒切。旧引擎 / MagicMock 未设该属性时
            # 回退 known；真实空列表（全员不可切）必须原样透出。
            "switchable_channels": known if switchable is None else switchable,
        }
        capability = _routing_capability_payload(router)
        if capability is not None:
            response["routing_capability"] = capability
        return response

    # ---- 策略市场 ----

    async def on_marketplace_list_templates(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        try:
            category = payload.get("category")
            search = str(payload.get("search", ""))
            tags = payload.get("tags")
            templates = mp.list_templates(category=category, search=search, tags=tags)
            return {"success": True, "templates": templates}
        except Exception as e:
            logger.exception("_on_marketplace_list_templates 失败")
            return {"success": False, "error": str(e)}

    async def on_marketplace_get_template(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        template_id = str(payload.get("template_id", ""))
        if not template_id:
            return {"success": False, "error": "template_id required"}
        try:
            detail = mp.get_template_detail(template_id)
            if detail is None:
                return {"success": False, "error": f"模板 {template_id!r} 不存在"}
            # I1-022R (2026-08-17 二轮盲核): 模板详情不含 draft —— 市场模板
            # to_dict 是参数 schema（params 列表），向导「应用」需要注册策略 id
            # 才能构造草稿。附上 _STRATEGY_TO_TEMPLATE 反向映射的注册策略 id
            # （多对一取首个，共享同一参数化语义）；用户注册模板无映射时为
            # None，前端据此提示不可一键应用。RD-007 (2026-09-22): 该修复
            # 此前落在零调用的 ipc/marketplace_handlers.py 死副本上，本轮随
            # 死副本退役移植到本活路径（前端 backtestMarketplaceApi.ts 实消费）。
            from strategies.templates import get_strategy_ids_for_template

            strategy_ids = get_strategy_ids_for_template(template_id)
            return {
                "success": True,
                "template": detail,
                "strategy_id": strategy_ids[0] if strategy_ids else None,
            }
        except Exception as e:
            logger.exception("_on_marketplace_get_template 失败")
            return {"success": False, "error": str(e)}

    async def on_marketplace_deploy(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        template_id = str(payload.get("template_id", ""))
        if not template_id:
            return {"success": False, "error": "template_id required"}
        try:
            result = mp.deploy(
                template_id=template_id,
                params=payload.get("params"),
                symbols=payload.get("symbols"),
                name=payload.get("name"),
            )
            self.audit(
                "marketplace_deploy", payload, result.get("success", False), result.get("error")
            )
            return result
        except Exception as e:
            logger.exception("_on_marketplace_deploy 失败")
            self.audit("marketplace_deploy", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_marketplace_list_instances(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        try:
            instances = mp.list_instances()
            return {"success": True, "instances": instances}
        except Exception as e:
            logger.exception("_on_marketplace_list_instances 失败")
            return {"success": False, "error": str(e)}

    async def on_marketplace_control(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        instance_id = str(payload.get("instance_id", ""))
        action = str(payload.get("action", ""))
        if not instance_id or not action:
            return {"success": False, "error": "instance_id and action required"}
        try:
            result = mp.control(instance_id, action)
            self.audit(
                "marketplace_control",
                payload,
                result.get("success", False),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("_on_marketplace_control 失败")
            self.audit("marketplace_control", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_marketplace_get_categories(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        try:
            categories = mp.get_categories()
            return {"success": True, "categories": categories}
        except Exception as e:
            logger.exception("_on_marketplace_get_categories 失败")
            return {"success": False, "error": str(e)}

    async def on_marketplace_get_tags(self, payload: dict[str, Any]) -> dict[str, Any]:
        mp = self._d._marketplace_manager
        if mp is None:
            return {"success": False, "error": _not_wired_reason("策略市场", "structural")}
        try:
            tags = mp.get_tags()
            return {"success": True, "tags": tags}
        except Exception as e:
            logger.exception("_on_marketplace_get_tags 失败")
            return {"success": False, "error": str(e)}
