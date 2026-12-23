"""持仓提示：引擎把见到的持仓标的落盘，下次启动并入可交易范围（2026-12-19）。

为什么需要：NT 启动对账遇到未登记的合约会静默跳过，NT 标准下单面也只认启动时登记的
合约。持仓标的若不在下次启动的可交易范围里，隔日就无法经标准下单面卖出。可交易范围
由启动器在引擎启动**之前**生成，那时拿不到券商持仓，只能读上一轮引擎留下的提示。

口径：
- 这只是「范围提示」，**不是持仓权威**（权威恒为券商系统）。多了只是多登记一个可
  交易合约；漏了该标的当日不走标准下单面（平仓便捷通道不依赖范围，仍可离场）。
- 提示 = 引擎侧在仓标的 ∪ 柜台持仓标的。柜台持仓本会话尚未成功查到时，沿用上一份
  提示里的标的，不因为「没查到」把持仓标的从提示里删掉。
- 写入失败只告警，不影响调用方（盘中对账循环）。
- **只有桌面终端引擎写**：启动器经 ``MT_HOLDINGS_HINT_FILE`` 下发路径，未下发即不写。
  动能确认等仿真引擎同样跑盘中对账循环、共用 STATE 根，若按缺省路径写会用纸面持仓
  覆盖桌面真实持仓（独立审计 I-1）。
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from pathlib import Path

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger(__name__)

HOLDINGS_HINT_FILE = "holdings_hint.json"
#: 启动器下发给桌面引擎的持仓提示路径；未设置 = 本进程不写提示。
HOLDINGS_HINT_ENV = "MT_HOLDINGS_HINT_FILE"


def holdings_hint_path() -> Path | None:
    """本进程的持仓提示落点；启动器未下发路径时返回 None（不写）。"""
    from my_trader_pkg.env_utils import env_str

    raw = env_str(HOLDINGS_HINT_ENV, "").strip()
    return Path(raw) if raw else None


def read_holdings_hint(path: Path) -> list[str] | Unknown:
    """读持仓提示里的标的。未落盘过返回空列表；读不到或格式非法返回 ``Unknown``。"""
    text: str | None = None
    try:
        text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        logger.debug("尚无持仓提示: %s", path)
    except (OSError, ValueError) as exc:
        return Unknown(f"持仓提示读取失败 {path}: {exc!r}")
    if text is None:
        return []
    try:
        data = json.loads(text)
    except ValueError as exc:
        return Unknown(f"持仓提示不是合法 JSON {path}: {exc!r}")
    raw = data.get("symbols") if isinstance(data, dict) else None
    if not isinstance(raw, list):
        return Unknown(f"持仓提示格式非法 {path}")
    return [item for item in raw if isinstance(item, str) and item]


def _held(positions: Mapping[str, float]) -> frozenset[str]:
    held: set[str] = set()
    for iid, qty in positions.items():
        try:
            if qty and float(qty) > 0:
                held.add(str(iid))
        except (TypeError, ValueError):
            logger.warning("持仓提示：%s 数量不可解析（%r），按在仓保留", iid, qty)
            held.add(str(iid))
    return frozenset(held)


class HoldingsHintWriter:
    """按「引擎侧在仓 ∪ 柜台持仓」维护持仓提示文件；内容不变不重写。"""

    def __init__(self, path: Path | None = None, *, resolve_path: bool = True) -> None:
        """``path`` 显式给定时用它；否则 ``resolve_path`` 为真才按环境变量解析。"""
        self._path = path
        self._resolve_path = resolve_path and path is None
        self._engine: frozenset[str] = frozenset()
        self._counterparty: frozenset[str] | None = None
        self._baseline: frozenset[str] | None = None
        self._written: frozenset[str] | None = None

    def note_engine(self, positions: Mapping[str, float]) -> None:
        """登记引擎侧持仓（``{标的: 数量}``，数量 ≤ 0 的不算在仓）。"""
        try:
            self._engine = _held(positions)
        except Exception as exc:  # 旁路：任何异常都不得打断盘中对账循环
            logger.warning("持仓提示登记引擎持仓失败（不影响交易与对账）: %r", exc)
            return
        self._flush()

    def note_counterparty(self, positions: Mapping[str, float]) -> None:
        """登记一次**成功**查到的柜台持仓（查询失败不要调用，避免把持仓标的删掉）。"""
        try:
            self._counterparty = _held(positions)
        except Exception as exc:  # 旁路：任何异常都不得打断盘中对账循环
            logger.warning("持仓提示登记柜台持仓失败（不影响交易与对账）: %r", exc)
            return
        self._flush()

    def _target(self) -> Path | None:
        if self._path is None and self._resolve_path:
            self._path = holdings_hint_path()
            self._resolve_path = False
        return self._path

    def _load_baseline(self, path: Path) -> frozenset[str]:
        previous = read_holdings_hint(path)
        if is_unknown(previous):
            logger.warning("持仓提示读不到，按空基线重建（%s）", previous.reason)
            return frozenset()
        self._written = frozenset(previous)
        return self._written

    def _flush(self) -> None:
        try:
            path = self._target()
            if path is None:
                return
            if self._baseline is None:
                self._baseline = self._load_baseline(path)
            broker_side = self._baseline if self._counterparty is None else self._counterparty
            symbols = self._engine | broker_side
            if symbols == self._written:
                return
            atomic_write_json(path, {"symbols": sorted(symbols)})
            self._written = symbols
        except Exception as exc:  # 提示写入是旁路，任何异常都不得打断盘中对账循环
            logger.warning("持仓提示写入失败（不影响交易与对账）: %r", exc)


_WRITER = HoldingsHintWriter()


def note_engine_positions(positions: Mapping[str, float]) -> None:
    """引擎进程内唯一写入口：登记引擎侧持仓。"""
    _WRITER.note_engine(positions)


def note_counterparty_positions(positions: Mapping[str, float]) -> None:
    """引擎进程内唯一写入口：登记一次成功查到的柜台持仓。"""
    _WRITER.note_counterparty(positions)
