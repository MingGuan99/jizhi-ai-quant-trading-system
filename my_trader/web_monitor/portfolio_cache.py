"""持仓/权益 last-known-good 缓存 —— Web Monitor 进程内 + 原子落盘。

事故背景（2026-12-03 用户现场）：终端重启后 engine 可能以 data-only 启动
（交易执行客户端未挂上），或引擎资产回调出现空窗 —— 此时
``_collect_pa_dashboard_fund`` 返回空 dict，``DataStore._last_engine_metrics``
随即缺少 ``total_equity`` / ``cash`` 等资金字段，``/api/dashboard`` 的总权益、
可用资金、持仓、浮动盈亏全部退化成「—」；Web 进程被监督器重启后内存 DataStore
归零，历史数据彻底消失。修法是 last-known-good：只接收含有效账户数据的快照
（非 None 的总权益或非空持仓），内存 + 原子落盘 ``<data>/portfolio/last_good.json``；
读取侧（dashboard / snapshot 端点）在 live 数据缺失时回填本缓存并显式标
``stale=true`` + ``as_of``，绝不再返回空值/None 冒充「无数据」。

数据落点权威：``my_trader_pkg.common.runtime_paths.runtime_data_dirs()["data"]``
（与 launcher / 计划任务注入的 STATE 根同源，禁止第二份解析）。测试通过
``PortfolioCache(data_dir=tmp_path)`` 注入，不硬编码路径、不写真实 state。

契约：

- :meth:`PortfolioCache.update` 只在新快照含有效账户数据时覆盖；无效应答返回
  ``False`` 且不触碰既有好数据（避免空 tick 冲掉 last-known-good）。
- :meth:`PortfolioCache.get` 返回 ``{"snapshot", "as_of", "stale"}``；文件缺失 /
  损坏 / 非法快照一律返回 ``None``，不抛异常（Web 读取路径必须永远可降级）。
- 落盘失败只留 WARNING 并保留内存值，不阻断行情/事件主链路。
"""

from __future__ import annotations

import copy
import json
import logging
import math
import threading
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: 落盘 schema 版本（后续字段语义变更时递增）。
SCHEMA_VERSION = 1

#: 缓存子目录 / 文件名（相对 ``<data>``）。
PORTFOLIO_SUBDIR = "portfolio"
FILE_NAME = "last_good.json"

#: 可从 Engine dashboard metrics 提取并缓存的账户字段（唯一白名单）。
SNAPSHOT_KEYS: tuple[str, ...] = (
    "total_equity",
    "equity",
    "cash",
    "available_cash",
    "balance",
    "fund_as_of",
    "position_count",
    "unrealized_pnl",
    "positions",
)


def _finite_float(value: Any) -> float | None:
    """有限 float（bool 显式排除，避免 True/False 被当 1/0）；非法值返回 None。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _coerce_epoch(value: Any) -> float | None:
    """时间戳归一：正有限数值才有效，其余返回 None（不伪造 0 时点）。"""
    number = _finite_float(value)
    return number if number is not None and number > 0 else None


def _json_safe(value: Any) -> Any:
    """递归收敛为 JSON 可序列化值（NaN/Inf → None，未知类型 → None）。"""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    return None


def _clean_snapshot(snapshot: Any) -> dict[str, Any]:
    """只保留白名单字段并做数值/JSON 安全归一；非法条目丢弃。"""
    if not isinstance(snapshot, dict):
        return {}
    clean: dict[str, Any] = {}
    for key in SNAPSHOT_KEYS:
        if key not in snapshot:
            continue
        value = snapshot[key]
        if key == "positions":
            if not isinstance(value, list):
                continue
            rows = [
                row
                for row in (_json_safe(item) for item in value if isinstance(item, dict))
                if isinstance(row, dict)
            ]
            if rows:
                clean[key] = rows
            continue
        if key == "position_count":
            number = _finite_float(value)
            if number is not None and number >= 0:
                clean[key] = int(number)
            continue
        number = _finite_float(value)
        if number is not None:
            clean[key] = number
    return clean


def _has_valid_clean_data(clean: dict[str, Any]) -> bool:
    """有效账户数据判据：非 None 的总权益 或 非空持仓。"""
    if clean.get("total_equity") is not None:
        return True
    return bool(clean.get("positions"))


def has_valid_account_data(snapshot: Any) -> bool:
    """外部可用的纯判据（不落盘）：快照是否含有效账户数据。"""
    return _has_valid_clean_data(_clean_snapshot(snapshot))


class PortfolioCache:
    """last-known-good 账户快照缓存（线程安全；磁盘故障降级不抛出）。"""

    def __init__(self, data_dir: Path | None = None) -> None:
        #: 显式注入的 ``<data>`` 目录；``None`` = 调用期经 runtime_paths 权威解析。
        self._explicit_data_dir = Path(data_dir) if data_dir is not None else None
        self._lock = threading.RLock()
        self._snapshot: dict[str, Any] | None = None
        self._as_of: float | None = None
        self._loaded = False
        self._persist_failed = False

    # ---------- 落点 -------------------------------------------------
    def _data_dir(self) -> Path:
        if self._explicit_data_dir is not None:
            return self._explicit_data_dir
        from my_trader_pkg.common.runtime_paths import runtime_data_dirs

        return runtime_data_dirs()["data"]

    @property
    def path(self) -> Path:
        """缓存文件绝对路径（``<data>/portfolio/last_good.json``）。"""
        return self._data_dir() / PORTFOLIO_SUBDIR / FILE_NAME

    # ---------- 写 ---------------------------------------------------
    def update(self, snapshot: Any, as_of: float | int | None = None) -> bool:
        """写入一份 dashboard 快照；返回是否被接受（无有效账户数据 → False）。

        接受时与既有缓存做**字段级合并**（新快照里缺失的字段保留旧值），避免
        「本轮有持仓无总权益」之类的部分快照把上一份好数据冲掉；``positions``
        只在非空时覆盖（引擎不发空列表 = 未知，而非确定空仓）。
        """
        clean = _clean_snapshot(snapshot)
        if not _has_valid_clean_data(clean):
            return False
        with self._lock:
            merged: dict[str, Any] = dict(self._snapshot) if self._snapshot is not None else {}
            for key, value in clean.items():
                if key == "positions" and not value:
                    continue
                merged[key] = value
            if merged.get("positions") and merged.get("position_count") is None:
                merged["position_count"] = len(merged["positions"])
            data_changed = merged != self._snapshot
            timestamp = _coerce_epoch(as_of)
            if timestamp is None:
                timestamp = _coerce_epoch(clean.get("fund_as_of"))
            if timestamp is None:
                # 快照不带时间戳：数据没变就沿用上次时点；变了才记当前墙钟。
                timestamp = self._as_of if (not data_changed and self._as_of) else time.time()
            timestamp_changed = self._as_of is None or abs(timestamp - self._as_of) > 1e-6
            self._snapshot = merged
            self._as_of = timestamp
            if data_changed or timestamp_changed or not self._loaded:
                self._persist_locked()
            self._loaded = True
        return True

    def _persist_locked(self) -> None:
        """原子写盘（调用方持锁）；失败只 WARNING，内存值保留。"""
        if self._snapshot is None or self._as_of is None:
            return
        payload = {
            "schema_version": SCHEMA_VERSION,
            "as_of": self._as_of,
            "snapshot": self._snapshot,
        }
        try:
            from my_trader_pkg.common.atomic_io import atomic_write_json

            atomic_write_json(self.path, payload)
        except Exception as exc:  # 缓存是旁路能力，绝不阻断行情/事件主链路
            if not self._persist_failed:
                self._persist_failed = True
                logger.warning(
                    "portfolio last-known-good 落盘失败（内存值保留，后续重试）: %s", exc
                )
            return
        self._persist_failed = False

    # ---------- 读 ---------------------------------------------------
    def get(self) -> dict[str, Any] | None:
        """读缓存：``{"snapshot", "as_of", "stale"}``；缺失/损坏返回 ``None``。

        ``stale`` 恒为 True —— 缓存值天然不是本 tick 的 live 数据，调用方据此在
        响应里显式标注；live 数据恢复时调用方不再走本函数（自然 stale=false）。
        """
        with self._lock:
            if not self._loaded:
                self._restore_locked()
            if self._snapshot is None or self._as_of is None:
                return None
            return {
                "snapshot": copy.deepcopy(self._snapshot),
                "as_of": float(self._as_of),
                "stale": True,
            }

    def _restore_locked(self) -> None:
        """首次 ``get`` 时从磁盘恢复；所有异常按「无缓存」处理（不抛）。"""
        self._loaded = True
        path = self.path
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return
        except OSError as exc:
            logger.warning("portfolio last-known-good 读取失败（按无缓存处理）: %s: %s", path, exc)
            return
        try:
            payload = json.loads(raw)
        except (TypeError, ValueError) as exc:
            logger.warning(
                "portfolio last-known-good JSON 损坏（忽略，等下一次有效快照覆盖）: %s: %s",
                path,
                exc,
            )
            return
        if not isinstance(payload, dict):
            logger.warning("portfolio last-known-good 结构非法（忽略）: %s", path)
            return
        snapshot = _clean_snapshot(payload.get("snapshot"))
        as_of = _coerce_epoch(payload.get("as_of"))
        if not _has_valid_clean_data(snapshot) or as_of is None:
            logger.warning("portfolio last-known-good 内容无效（忽略）: %s", path)
            return
        self._snapshot = snapshot
        self._as_of = as_of

    def clear(self) -> None:
        """清空内存与磁盘缓存（测试 / 账号切换复位用）。"""
        with self._lock:
            self._snapshot = None
            self._as_of = None
            self._loaded = True
            try:
                self.path.unlink(missing_ok=True)
            except OSError as exc:
                logger.warning("清理 portfolio last-known-good 失败: %s", exc)


#: 进程级单例（Web 事件循环 / REST 端点共用同一份内存 + 同一落点）。
_singleton: PortfolioCache | None = None
_singleton_lock = threading.Lock()


def get_portfolio_cache() -> PortfolioCache:
    """取进程级缓存单例（惰性构造；首次 ``get`` 才解析 STATE 落点）。"""
    global _singleton
    with _singleton_lock:
        if _singleton is None:
            _singleton = PortfolioCache()
        return _singleton


def reset_portfolio_cache() -> None:
    """重置进程级单例（测试隔离用）。"""
    global _singleton
    with _singleton_lock:
        _singleton = None
