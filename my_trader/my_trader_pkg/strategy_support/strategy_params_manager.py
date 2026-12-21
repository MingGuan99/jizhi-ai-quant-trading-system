"""实盘策略参数管理器.

集中管理所有策略的实盘参数，与回测默认参数完全分离.

核心职责
--------
- 从 ``configs/live_strategy_params.json`` 加载实盘参数集
- 将实盘参数同步到注册表的 ``live_params`` 字段
- 提供 API：按策略ID / 标的ID 获取实盘参数
- 参数校验：确保实盘参数与对应 Config dataclass 字段一致
- 参数对比：回测默认值 vs 实盘值的差异报告

用法
----
::

    from strategy_params_manager import get_param_manager

    mgr = get_param_manager()
    mgr.load()

    params = mgr.get_params("my_ema_cross", instrument_id="600000.SH")
    # 文件键 600000.XSHG 经 venue 别名命中
    # {'fast_ema_period': 7, 'slow_ema_period': 19, 'trade_size': 100}

    diff = mgr.get_params_diff("my_ema_cross")
    # {'fast_ema_period': (10, 7), 'slow_ema_period': (20, 19)}

设计约束
--------
- 配置文件是实盘参数的 Single Source of Truth
- 运行时不直接修改配置文件，通过 ``scripts/tune_live_params.py`` 校准后更新
- Per-instrument 参数覆盖默认值；未覆盖时使用策略级参数
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_CONFIG_DIR = Path(__file__).resolve().parent.parent.parent / "configs"
_DEFAULT_PARAMS_FILE = _CONFIG_DIR / "live_strategy_params.json"

# 实盘 InstrumentId 用 .SH/.SZ；校准文件 / tune 脚本写 .XSHG/.XSHE。
# get_params 必须双边查找，否则标的级校准永远命中 _default。
# 北交所 NT venue 是 XBJE（见 constants / _NT_VENUE_TO_XT），不是 XBSE。
_VENUE_PAIRS = ((".SH", ".XSHG"), (".SZ", ".XSHE"), (".BJ", ".XBJE"))


def _instrument_lookup_keys(instrument_id: str) -> tuple[str, ...]:
    keys: list[str] = [instrument_id]
    for short, iso in _VENUE_PAIRS:
        if instrument_id.endswith(short):
            keys.append(instrument_id[: -len(short)] + iso)
        elif instrument_id.endswith(iso):
            keys.append(instrument_id[: -len(iso)] + short)
    return tuple(keys)


@dataclass
class StrategyLiveParams:
    strategy_id: str
    enabled: bool = True
    calibration_status: str = "uncalibrated"
    calibration_score: float = 0.0
    parameters: dict[str, Any] = field(default_factory=dict)
    per_instrument: dict[str, dict[str, Any]] = field(default_factory=dict)
    note: str = ""


class StrategyParamsManager:
    def __init__(self, params_path: Path | str | None = None) -> None:
        self._params_path = Path(params_path) if params_path else _DEFAULT_PARAMS_FILE
        self._strategies: dict[str, StrategyLiveParams] = {}
        self._meta: dict[str, Any] = {}
        self._loaded = False
        # SB8-b-2: 引擎启动线程 load 与 IPC 线程 get_params 并发时 dict
        # changed size during iteration → RuntimeError。读写共用一把锁。
        self._lock = threading.RLock()

    @property
    def params_path(self) -> Path:
        return self._params_path

    @property
    def loaded(self) -> bool:
        return self._loaded

    @property
    def meta(self) -> dict[str, Any]:
        return dict(self._meta)

    def load(self, sync_registry: bool = True) -> None:
        with self._lock:
            self._load_locked(sync_registry=sync_registry)

    def _load_locked(self, sync_registry: bool = True) -> None:
        if not self._params_path.exists():
            logger.warning("实盘参数文件不存在: %s，将使用回测默认参数", self._params_path)
            self._loaded = True
            return

        try:
            with open(self._params_path, encoding="utf-8") as f:
                data = json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            logger.error("加载实盘参数文件失败: %s (%s)", self._params_path, e)
            self._loaded = True
            return

        # SB8-b-1: 语法合法但根非对象的 JSON([]/"x"/null) → data.get
        # AttributeError 直接穿出(引擎启动即崩)。诚实告警降级为空配置。
        if not isinstance(data, dict):
            logger.error(
                "实盘参数文件根非对象(JSON 内容损坏或半写): %s, 降级为空配置",
                self._params_path,
            )
            self._meta = {}
            self._strategies = {}
            self._loaded = True
            return
        self._meta = data.get("_meta", {})
        strategies_raw = data.get("strategies", {})

        for sid, sdata in strategies_raw.items():
            self._strategies[sid] = StrategyLiveParams(
                strategy_id=sid,
                enabled=sdata.get("enabled", True),
                calibration_status=sdata.get("calibration_status", "uncalibrated"),
                calibration_score=sdata.get("calibration_score", 0.0),
                parameters=sdata.get("parameters", {}),
                per_instrument=sdata.get("per_instrument", {}),
                note=sdata.get("note", ""),
            )

        # 实盘对齐 SPEC P1 闸 C / K-1(a)（2026-09-28）：配置加载期 fail-visible
        # 校验订单语义 —— entry_type 等语义键超出策略声明（默认通道基线
        # {market, limit}）即拒绝加载，防「有仓位无保护」形态静默上线。
        # 校验实现单一权威：live_order_semantics.semantics_violations
        # （装配期 K-1(b) 与门禁脚本同源）。既有合法配置零行为变化。
        self._validate_order_semantics_locked()

        if sync_registry:
            self._sync_to_registry()

        self._loaded = True
        logger.info(
            "实盘参数已加载: %s (已校准: %d/%d)",
            self._params_path.name,
            sum(1 for s in self._strategies.values() if s.calibration_status == "calibrated"),
            len(self._strategies),
        )

    def _validate_order_semantics_locked(self) -> None:
        """K-1(a)：逐策略校验 parameters 与 per_instrument 覆盖面的订单语义键。

        违规即抛 ``ValueError``（加载失败 = fail-visible，与文件损坏的降级路径
        不同：这是**内容非法**，按 SPEC 不做静默降级）。策略未在 registry
        注册时按通道基线口径校验（未注册策略本身另有装配闸拦截）。
        """
        from strategies.registry import declared_live_order_semantics

        from my_trader_pkg.strategy_support.live_order_semantics import (
            LIVE_EXECUTABLE_ORDER_SEMANTICS,
            format_violations_as_error,
            semantics_violations,
        )

        all_violations: list[str] = []
        for sid, sdata in self._strategies.items():
            declared = declared_live_order_semantics(sid) or LIVE_EXECUTABLE_ORDER_SEMANTICS
            all_violations.extend(semantics_violations(sid, sdata.parameters, declared))
            for inst_key, override in sdata.per_instrument.items():
                all_violations.extend(
                    semantics_violations(f"{sid}[{inst_key}]", override, declared)
                )
        if all_violations:
            raise format_violations_as_error(all_violations)

    def _sync_to_registry(self) -> None:

        with self._lock:
            self._sync_to_registry_locked()

    def _sync_to_registry_locked(self) -> None:
        from strategies.registry import set_live_params

        for sid, sdata in list(self._strategies.items()):
            if sdata.enabled and sdata.calibration_status == "calibrated":
                try:
                    set_live_params(sid, dict(sdata.parameters))
                except ValueError:
                    logger.debug("策略 %s 未在注册表中找到，跳过同步", sid)

    def get_params(self, strategy_id: str, instrument_id: str | None = None) -> dict[str, Any]:
        """返回策略实盘参数；``instrument_id`` 同时认 ``.SH``/``.XSHG`` 等 venue 别名。"""
        with self._lock:
            if not self._loaded:
                self._load_locked()
            sdata = self._strategies.get(strategy_id)
            if sdata is None or not sdata.enabled:
                return self._fallback_params(strategy_id)
            return self._resolve_params_locked(sdata, instrument_id)

    def _resolve_params_locked(
        self, sdata: StrategyLiveParams, instrument_id: str | None
    ) -> dict[str, Any]:
        base = dict(sdata.parameters)
        if instrument_id is not None:
            instrument_id = str(instrument_id)

        if instrument_id and sdata.per_instrument:
            override = None
            for key in _instrument_lookup_keys(instrument_id):
                if key in sdata.per_instrument:
                    override = sdata.per_instrument[key]
                    break
            if override is None:
                override = sdata.per_instrument.get("_default")
            if override:
                base.update(override)

        return base

    def _fallback_params(self, strategy_id: str) -> dict[str, Any]:
        from strategies.registry import get_live_params

        return get_live_params(strategy_id)

    def get_backtest_params(self, strategy_id: str) -> dict[str, Any]:
        from strategies.registry import get_backtest_params

        return get_backtest_params(strategy_id)

    def get_params_diff(self, strategy_id: str) -> dict[str, tuple[Any, Any]]:
        from strategies.registry import get_params_diff

        return get_params_diff(strategy_id)

    def is_calibrated(self, strategy_id: str) -> bool:
        sdata = self._strategies.get(strategy_id)
        if sdata is None:
            return False
        return sdata.enabled and sdata.calibration_status == "calibrated"

    def get_all_calibrated(self) -> list[str]:
        return [
            sid
            for sid, sdata in self._strategies.items()
            if sdata.enabled and sdata.calibration_status == "calibrated"
        ]

    def get_all_uncalibrated(self) -> list[str]:
        return [
            sid
            for sid, sdata in self._strategies.items()
            if sdata.enabled and sdata.calibration_status == "uncalibrated"
        ]

    def validate_params(self, strategy_id: str, params: dict[str, Any]) -> tuple[bool, str]:
        from strategies.registry import get_entry

        entry = get_entry(strategy_id)
        if entry is None:
            return False, f"未知策略: {strategy_id}"

        config_annotations = entry.config_cls.__annotations__
        extra = [k for k in params if k not in config_annotations]
        if extra:
            return False, f"未定义的参数: {extra}"

        # R5-P1-PM-01 修复: 旧实现只检查参数名在 annotations, 不检查
        # 值的类型/范围. 这里加一层最小类型守卫: 对 int/float/bool
        # 参数做简单的 isinstance 校验, 其他复杂类型 (str/list/dict)
        # 放行给 runtime 处理. 失败时给调用方明确反馈.
        type_errors: list[str] = []
        for key, value in params.items():
            ann = config_annotations.get(key)
            if ann is None:
                continue
            ann_name = str(ann)
            if "int" in ann_name and "float" not in ann_name and "bool" not in ann_name:
                if isinstance(value, bool):
                    type_errors.append(f"{key}: 期望 int, 得到 bool")
                elif not isinstance(value, int):
                    type_errors.append(f"{key}: 期望 int, 得到 {type(value).__name__}")
            elif "float" in ann_name:
                if not isinstance(value, (int, float)) or isinstance(value, bool):
                    type_errors.append(f"{key}: 期望 float, 得到 {type(value).__name__}")
            elif "bool" in ann_name and not isinstance(value, bool):
                type_errors.append(f"{key}: 期望 bool, 得到 {type(value).__name__}")

            # 范围守卫: 数值参数不应该是 NaN/无穷, 正数参数 (lookback/min_observations
            # 等常见命名) 不应为负.
            if isinstance(value, float):
                import math

                if math.isnan(value) or math.isinf(value):
                    type_errors.append(f"{key}: 数值非法 ({value})")
            if (
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and (
                    key in ("lookback", "min_observations", "position_size", "max_position")
                    and value < 0
                )
            ):
                type_errors.append(f"{key}: 数值必须 >= 0 ({value})")

        if type_errors:
            return False, f"参数类型/范围错误: {type_errors}"

        return True, "OK"

    def report(self, strategy_id: str | None = None) -> str:
        if not self._loaded:
            self.load()

        lines: list[str] = []
        lines.append(f"实盘参数状态报告 (文件: {self._params_path.name})")
        lines.append(f"元数据: {self._meta}")
        lines.append("=" * 70)

        ids = [strategy_id] if strategy_id else sorted(self._strategies.keys())

        for sid in ids:
            sdata = self._strategies.get(sid)
            if sdata is None:
                lines.append(f"\n  {sid}: 未在实盘参数文件中配置")
                continue

            status_icon = "[OK]" if sdata.calibration_status == "calibrated" else "[--]"
            lines.append(
                f"\n  {status_icon} {sid} (状态={sdata.calibration_status}, "
                f"score={sdata.calibration_score:.3f})"
            )

            diff = self.get_params_diff(sid)
            if diff:
                lines.append("    实盘 vs 回测参数差异:")
                for key, (bt_val, live_val) in diff.items():
                    lines.append(f"      {key}: {bt_val} -> {live_val}")
            else:
                lines.append("    (与回测默认值相同)")

            if sdata.per_instrument:
                lines.append("    标的特定参数:")
                for iid, ip in sdata.per_instrument.items():
                    lines.append(f"      {iid}: {ip}")

        return "\n".join(lines)


from my_trader_pkg.common.singleton import threadsafe_lazy

_get_default_params_manager = threadsafe_lazy(lambda: StrategyParamsManager())


def get_param_manager(params_path: Path | str | None = None) -> StrategyParamsManager:
    if params_path is not None:
        return StrategyParamsManager(params_path=params_path)
    return _get_default_params_manager()


def reset_param_manager() -> None:
    global _get_default_params_manager
    _get_default_params_manager = threadsafe_lazy(lambda: StrategyParamsManager())
