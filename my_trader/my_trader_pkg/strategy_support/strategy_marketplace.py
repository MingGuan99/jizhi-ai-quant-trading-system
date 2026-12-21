"""策略市场管理平台.

提供：
  - 策略模板浏览与搜索
  - 从模板一键部署策略到运行中 Engine
  - 策略参数调整（热更新）
  - 策略实例生命周期管理（启动/暂停/停止）
  - 策略绩效追踪汇总

通过 IPC 命令与 Engine 通信：
  - ``cmd_strategy_deploy``     — 部署新策略
  - ``cmd_strategy_config``     — 更新策略参数
  - ``cmd_strategy_control``    — start/pause/stop

与前端 ``StrategyMarketplaceView`` 协作.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.tz_utils import CN_TZ

from strategies.templates import get_all_templates, get_template, get_templates_by_category
from strategies.templates.base_template import (
    TemplateCategory,
)

logger = logging.getLogger(__name__)


@dataclass
class StrategyInstance:
    """部署后的策略实例."""

    instance_id: str
    template_id: str
    name: str
    params: dict[str, Any]
    status: str  # "running", "paused", "stopped", "error"
    deployed_at: str
    symbols: list[str] = field(default_factory=list)
    daily_pnl: float = 0.0
    total_pnl: float = 0.0
    error_message: str = ""


class StrategyMarketplace:
    """策略市场管理器（Engine 端单例）."""

    def __init__(
        self,
        *,
        deploy_cb: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
        control_cb: Callable[[str, str], dict[str, Any]] | None = None,
        publish_cb: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self._deploy_cb = deploy_cb
        self._control_cb = control_cb
        self._publish = publish_cb
        self._instances: dict[str, StrategyInstance] = {}
        self._deploy_history: list[dict[str, Any]] = []

    def set_deploy_cb(
        self,
        cb: Callable[[str, dict[str, Any]], dict[str, Any]],
    ) -> None:
        self._deploy_cb = cb

    def set_control_cb(
        self,
        cb: Callable[[str, str], dict[str, Any]],
    ) -> None:
        self._control_cb = cb

    def list_templates(
        self,
        category: str | None = None,
        search: str = "",
        tags: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        templates = get_all_templates()
        if category:
            try:
                cat = TemplateCategory(category)
                templates = [t for t in templates if t.category == cat]
            except ValueError:
                return []

        if search:
            q = search.lower()
            templates = [
                t
                for t in templates
                if q in t.name.lower()
                or q in t.description.lower()
                or any(q in tag.lower() for tag in t.tags)
            ]

        if tags:
            templates = [t for t in templates if all(tag in t.tags for tag in tags)]

        return [t.to_dict() for t in templates]

    def get_template_detail(self, template_id: str) -> dict[str, Any] | None:
        t = get_template(template_id)
        return t.to_dict() if t else None

    def deploy(
        self,
        template_id: str,
        params: dict[str, Any] | None = None,
        symbols: list[str] | None = None,
        name: str | None = None,
    ) -> dict[str, Any]:
        template = get_template(template_id)
        if template is None:
            return {"success": False, "error": f"模板 {template_id!r} 不存在"}

        merged_params = template.default_params()
        if params:
            merged_params.update(params)

        errors = template.validate_params(merged_params)
        if errors:
            return {"success": False, "error": "参数校验失败", "details": errors}

        # R5-P1-MP-01 修复: 旧实现用 `int(clock.wall_sec()*1000) % 100000`
        # 生成 5 位十进制 id, 同一毫秒内多次 deploy 必撞, 造成后续
        # instances[xxx] 被静默覆盖. 改为 uuid4 hex 后缀, 全局唯一.
        import uuid

        instance_id = f"{template_id}-{int(clock.wall_sec() * 1000):010d}-{uuid.uuid4().hex[:8]}"
        instance_name = name or f"{template.name}#{instance_id[-4:]}"

        now = datetime.now(CN_TZ).isoformat()

        deploy_payload = {
            "template_id": template_id,
            "instance_id": instance_id,
            "name": instance_name,
            "params": merged_params,
            "symbols": symbols or [],
            "source_module": template.source_module,
        }

        if self._deploy_cb:
            result = self._deploy_cb(instance_id, deploy_payload)
            if not result.get("success", False):
                return result

        instance = StrategyInstance(
            instance_id=instance_id,
            template_id=template_id,
            name=instance_name,
            params=merged_params,
            status="running",
            deployed_at=now,
            symbols=symbols or [],
        )

        with self._lock:
            self._instances[instance_id] = instance
            self._deploy_history.append(
                {
                    "action": "deploy",
                    "template_id": template_id,
                    "instance_id": instance_id,
                    "name": instance_name,
                    "at": now,
                }
            )

        self._emit("strategy_deployed", instance.__dict__)
        logger.info(
            "部署策略: template=%s instance=%s symbols=%s",
            template_id,
            instance_id,
            symbols,
        )

        return {"success": True, "instance_id": instance_id, "name": instance_name}

    def control(self, instance_id: str, action: str) -> dict[str, Any]:
        if action not in ("start", "pause", "resume", "stop"):
            return {"success": False, "error": f"无效操作: {action}"}

        status_map = {
            "start": "running",
            "pause": "paused",
            "resume": "running",
            "stop": "stopped",
        }
        new_status = status_map[action]

        # R5-P1-MP-02 修复: 旧实现在锁内先改 status, 再调 callback.
        # 若 callback 失败, 状态已变更但对外返回错误 → 内外状态
        # 不一致, 前端看到 "失败" 但实例实际已 stopped/running.
        # 修复顺序: 1) 验证实例存在 2) 调 callback 3) callback 成功
        # 后才改 status 4) emit 事件.
        with self._lock:
            inst = self._instances.get(instance_id)
            if inst is None:
                return {"success": False, "error": f"策略实例 {instance_id!r} 不存在"}

        if self._control_cb:
            result = self._control_cb(instance_id, action)
            if not result.get("success", False):
                return result

        with self._lock:
            inst = self._instances.get(instance_id)
            if inst is not None:
                inst.status = new_status

        self._emit(
            "strategy_controlled",
            {
                "instance_id": instance_id,
                "action": action,
                "status": new_status,
            },
        )
        return {"success": True, "instance_id": instance_id, "status": status_map[action]}

    def list_instances(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "instance_id": i.instance_id,
                    "template_id": i.template_id,
                    "name": i.name,
                    "status": i.status,
                    "symbols": i.symbols,
                    "daily_pnl": i.daily_pnl,
                    "total_pnl": i.total_pnl,
                    "deployed_at": i.deployed_at,
                    "error_message": i.error_message,
                }
                for i in self._instances.values()
            ]

    def get_instance(self, instance_id: str) -> dict[str, Any] | None:
        with self._lock:
            inst = self._instances.get(instance_id)
            return inst.__dict__ if inst else None

    def update_pnl(self, instance_id: str, daily_pnl: float, total_pnl: float) -> None:
        with self._lock:
            inst = self._instances.get(instance_id)
            if inst:
                inst.daily_pnl = daily_pnl
                inst.total_pnl = total_pnl

    def get_categories(self) -> list[dict[str, Any]]:
        return [
            {
                "value": c.value,
                "label": _category_label(c),
                "count": len(get_templates_by_category(c)),
            }
            for c in TemplateCategory
        ]

    def get_tags(self) -> list[str]:
        tags: set[str] = set()
        for t in get_all_templates():
            tags.update(t.tags)
        return sorted(tags)

    def get_strategy_stats(self) -> dict[str, Any]:
        with self._lock:
            total = len(self._instances)
            running = sum(1 for i in self._instances.values() if i.status == "running")
            stopped = sum(1 for i in self._instances.values() if i.status == "stopped")
            return {
                "total_instances": total,
                "running": running,
                "paused": sum(1 for i in self._instances.values() if i.status == "paused"),
                "stopped": stopped,
                "error": sum(1 for i in self._instances.values() if i.status == "error"),
                "total_daily_pnl": sum(i.daily_pnl for i in self._instances.values()),
                "total_pnl": sum(i.total_pnl for i in self._instances.values()),
            }

    def _emit(self, event_type: str, payload: dict[str, Any]) -> None:
        if self._publish is None:
            return
        try:
            self._publish(
                {
                    "event": event_type,
                    "payload": payload,
                    "ts_ms": int(clock.wall_sec() * 1000),
                }
            )
        except Exception as e:
            logger.warning(f"marketplace 事件发送失败: {e}")


def _category_label(c: TemplateCategory) -> str:
    labels = {
        TemplateCategory.TREND: "趋势跟踪",
        TemplateCategory.MEAN_REVERSION: "均值回归",
        TemplateCategory.MOMENTUM: "动量",
        TemplateCategory.GRID: "网格",
        TemplateCategory.ARBITRAGE: "套利",
        TemplateCategory.MARKET_MAKING: "做市",
        TemplateCategory.CUSTOM: "自定义",
    }
    return labels.get(c, c.value)


marketplace = StrategyMarketplace()

__all__ = [
    "StrategyInstance",
    "StrategyMarketplace",
    "marketplace",
]
