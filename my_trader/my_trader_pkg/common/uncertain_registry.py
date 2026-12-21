"""通用 uncertain 订单登记簿（venue-agnostic，P0-A A4，2026-08-09）.

背景
----
华鑫侧 ``adapters/huaxin/uncertain_orders.py`` 的 TTL 门控逻辑与
``HuaxinExecutionClient`` 高度耦合（``_uncertain_orders`` dict +
``with_data_lock`` + ``remove_report_listener`` 等）。按「华鑫保持权威、
框架仅服务新 venue」的治理决策，华鑫实现**不改**（零 diff 红线）；
本模块提供一个 venue-agnostic 的 ``UncertainRegistry`` 数据结构，供
XTQUANT / CTP 等新 venue 复用同款「同标的 uncertain 拒新单 + TTL 逐出」
语义，而不必绑定 HuaxinExecutionClient。

用途（P0-B）
------------
- XtTraderClient 用 :attr:`UncertainRegistry.cache` 持有 ``coid -> entry``；
- 下单 RPC 超时（状态未知）时 :meth:`UncertainRegistry.register` 登记；
- 收到权威回报（终态）时 :meth:`UncertainRegistry.unregister` 解除；
- 新单提交前 :meth:`UncertainRegistry.has_for_instrument` 做同标的门控；
- 定期对账 :meth:`UncertainRegistry.evict_expired` 按 TTL 逐出占位。

纯数据结构，不依赖任何 venue 实现；线程安全由调用方外层锁保证
（本模块不持锁，与华鑫"锁封闭在模块函数内"不同——新 venue 可自行决定
锁粒度，避免跨模块持锁）。
"""

from __future__ import annotations

import logging
from typing import Any, Iterator

logger = logging.getLogger("hx.common.uncertain_registry")


class UncertainRegistry:
    """通用 uncertain 订单登记簿.

    内部结构：``dict[Any, dict]``，key 为 client_order_id（可 hash 即可，
    通常为 str 或 nautilus ``ClientOrderId``），value 为 entry dict
    （必须含 ``ts_ns``，可选 ``instrument_id`` / ``kind`` / 任意 venue
    定制元数据）。

    Parameters
    ----------
    ttl_ns : int, optional
        默认 TTL（纳秒）。调用方可按配置注入；``<=0`` 表示不对合法条目
        做时间逐出（无效占位仍清理，避免幽灵 instrument_id 误拒新单）。
    """

    __slots__ = ("_ttl_ns", "cache")

    def __init__(self, ttl_ns: int = 0) -> None:
        self.cache: dict[Any, dict[str, Any]] = {}
        self._ttl_ns = ttl_ns

    @property
    def ttl_ns(self) -> int:
        return self._ttl_ns

    @ttl_ns.setter
    def ttl_ns(self, value: int) -> None:
        self._ttl_ns = value

    # ---- 基础读写 ----

    def register(
        self,
        coid: Any,
        *,
        ts_ns: int,
        instrument_id: str = "",
        kind: str = "unknown",
        **meta: Any,
    ) -> None:
        """登记一笔 uncertain 订单（覆盖同 coid 旧条目）."""
        instrument_id = str(instrument_id or "").strip()
        entry: dict[str, Any] = {"ts_ns": ts_ns, "instrument_id": instrument_id, "kind": kind}
        entry.update(meta)
        self.cache[coid] = entry
        logger.warning(
            "[uncertain_registry] 登记 uncertain: coid=%s inst=%s kind=%s",
            coid,
            instrument_id,
            kind,
        )

    def unregister(self, coid: Any) -> dict[str, Any] | None:
        """解除登记（收到权威回报 / 终态时调用）.

        Returns
        -------
        被移除的 entry；不存在返回 ``None``.
        """
        return self.cache.pop(coid, None)

    def get(self, coid: Any) -> dict[str, Any] | None:
        return self.cache.get(coid)

    def __contains__(self, coid: Any) -> bool:
        return coid in self.cache

    def __len__(self) -> int:
        return len(self.cache)

    def __iter__(self) -> Iterator[tuple[Any, dict[str, Any]]]:
        return iter(self.cache.items())

    def items(self) -> list[tuple[Any, dict[str, Any]]]:
        return list(self.cache.items())

    # ---- 门控 / 清理 ----

    def has_for_instrument(self, instrument_id: str) -> tuple[bool, Any | None, str]:
        """查找同标的是否存在 uncertain 订单（reject 门控用）.

        Returns
        -------
        ``(found, coid, kind)``；无匹配时 ``(False, None, "")``.
        """
        want = str(instrument_id or "").strip()
        for coid, entry in self.cache.items():
            if str(entry.get("instrument_id", "")).strip() == want:
                return (True, coid, str(entry.get("kind", "unknown")))
        return (False, None, "")

    def evict_expired(self, now_ns: int) -> list[tuple[Any, dict[str, Any]]]:
        """按 TTL 逐出过期 entry（不写 audit / 不注销 listener）.

        无效 entry（非 dict / 无 int ts_ns）一律视作过期清理，避免 ghost
        占位导致门控失真。返回被逐出的 ``(coid, entry)`` 列表，供调用方
        锁外做 listener 注销等副作用。
        """
        ttl_ns = self._ttl_ns
        evicted: list[tuple[Any, dict[str, Any]]] = []
        for coid, entry in list(self.cache.items()):
            raw_entry: object = entry
            if not isinstance(raw_entry, dict):
                evicted.append((coid, {}))
                self.cache.pop(coid, None)
                continue
            entry = raw_entry
            ts = entry.get("ts_ns")
            if not isinstance(ts, int):
                evicted.append((coid, entry))
                self.cache.pop(coid, None)
                continue
            # ttl<=0 表示不按时间逐出合法条目，但仍须清掉上面的无效占位
            # （R3-T5-K-RELIAB-02：幽灵 instrument_id 会让 has_for_instrument 永久误拒）。
            if ttl_ns <= 0:
                continue
            if now_ns - ts > ttl_ns:
                evicted.append((coid, entry))
                self.cache.pop(coid, None)
        if evicted:
            if ttl_ns <= 0:
                logger.warning(
                    "[uncertain_registry] 清理 %d 笔无效 uncertain 占位（ttl<=0，不做时间逐出）",
                    len(evicted),
                )
            else:
                logger.warning(
                    "[uncertain_registry] TTL 逐出 %d 笔 expired/invalid uncertain（TTL=%.1fs）",
                    len(evicted),
                    ttl_ns / 1e9,
                )
        return evicted

    def clear(self, *, force: bool = False) -> int:
        """清空登记簿（默认仅清过期；force=True 全清，紧急运维用）.

        Returns
        -------
        被清除的条目数.
        """
        if force:
            n = len(self.cache)
            self.cache.clear()
            return n
        now_ns = _wall_ns()
        return len(self.evict_expired(now_ns))

    def snapshot(self) -> list[dict[str, Any]]:
        """返回登记簿快照（coid 转 str，便于日志 / 审计 / metric）."""
        return [
            {"coid": str(coid), **{k: v for k, v in entry.items()}}
            for coid, entry in self.cache.items()
        ]


def _wall_ns() -> int:
    try:
        from my_trader_pkg.common.clock import clock

        return clock.wall_ns()
    except Exception:
        import time

        return int(time.time_ns())
