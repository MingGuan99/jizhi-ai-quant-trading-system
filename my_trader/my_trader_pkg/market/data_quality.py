"""数据质量监控模块

对行情数据、交易数据、基本面数据进行质量校验，确保数据可靠.

核心功能：
  - 行情数据校验：价格范围/成交量/时间连续性/缺失检测
  - 交易数据校验：订单字段完整性/金额合理性
  - 基本面数据校验：财报字段/估值范围
  - 自定义规则：支持 pandera Schema 和自定义校验函数
  - 质量报告：生成数据质量评分和告警

依赖：
  - pandera >= 0.31.1（项目已依赖）
  - pandas（项目已依赖）

使用方式
--------
::

    from data_quality import DataQualityMonitor

    monitor = DataQualityMonitor()

    # 校验行情数据
    result = monitor.validate_quotes(df)

    # 校验交易数据
    result = monitor.validate_trades(df)

    # 获取质量报告
    report = monitor.get_report()
"""

from __future__ import annotations

import logging
import math
import threading
import time
import types
from collections.abc import Mapping
from dataclasses import dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from typing import Any

import pandas as pd

logger = logging.getLogger("hx.data_quality")

_PANDERA_AVAILABLE = False
pa: types.ModuleType | None = None
try:
    import pandera.pandas as _pa_pd
    from pandera.pandas import Check, Column, DataFrameSchema

    pa = _pa_pd
    _PANDERA_AVAILABLE = True
except ImportError:
    try:
        import pandera as _pa_mod
        from pandera import Check, Column, DataFrameSchema

        pa = _pa_mod
        _PANDERA_AVAILABLE = True
    except ImportError:
        logger.debug("pandera 不可用按无 pandera 降级: %r", _PANDERA_AVAILABLE, exc_info=True)
        pass

_NP_AVAILABLE = False
try:
    import numpy as np

    _NP_AVAILABLE = True
except ImportError:
    np = None  # type: ignore[assignment]


@dataclass
class ValidationResult:
    """校验结果."""

    passed: bool = True
    total_checks: int = 0
    passed_checks: int = 0
    failed_checks: int = 0
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    quality_score: float = 100.0


@dataclass
class DataQualityReport:
    """数据质量报告."""

    report_at: str = ""
    total_validations: int = 0
    total_passed: int = 0
    total_failed: int = 0
    average_score: float = 100.0
    details: list[dict[str, Any]] = field(default_factory=list)
    alerts: list[str] = field(default_factory=list)
    total_warned: int = 0


def _safe_float(val: Any) -> float | None:
    try:
        v = float(val)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _is_missing_or_non_positive(val: Any) -> bool:
    """``_safe_float`` 判空或非正。

    单次调用取值后再判断, 替代原 lambda 内两次独立调用
    (两次调用无法对 mypy 收窄 ``float | None``, 是原 operator 行内豁免的成因);
    ``_safe_float`` 为纯函数, 语义与原式完全一致。
    """
    v = _safe_float(val)
    return v is None or v <= 0


_PRICE_JUMP_THRESHOLD = 0.10


class DataQualityMonitor:
    """数据质量监控器.

    提供行情、交易、基本面数据的校验功能，
    支持内置规则和 pandera Schema 扩展.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._history: list[dict[str, Any]] = []
        self._alert_callbacks: list[Any] = []
        self._last_clean_price: dict[str, float] = {}
        # E2-309R (PR #3543 追审 2026-08-17): warning-only tick 的按标的节流表
        self._warn_throttle: dict[str, float] = {}

        if not _PANDERA_AVAILABLE:
            logger.warning("pandera 未安装，Schema 校验不可用.请运行: pip install pandera")

    def add_alert_callback(self, cb: Any) -> None:
        """添加质量告警回调."""
        self._alert_callbacks.append(cb)

    def validate_quotes(self, df: pd.DataFrame) -> ValidationResult:
        """校验行情数据.

        检查项：
          - 必需字段存在
          - 价格为正数
          - 买价 <= 卖价（正常情况）
          - 成交量非负
          - 无全行重复
          - 无大量 NaN
        """
        result = ValidationResult()
        result.total_checks = 6

        if df is None or df.empty:
            result.passed = False
            result.errors.append("行情数据为空")
            result.failed_checks = 1
            result.quality_score = 0.0
            self._record("quotes", result)
            return result

        required_cols = {"instrument_id", "last_price"}
        missing = required_cols - set(df.columns)
        if missing:
            result.errors.append(f"缺少必需字段: {missing}")
            result.failed_checks += 1
        else:
            result.passed_checks += 1

        if "last_price" in df.columns:
            invalid_prices = df["last_price"].apply(lambda x: _is_missing_or_non_positive(x))
            invalid_count = int(invalid_prices.sum())
            if invalid_count > 0:
                pct = invalid_count / len(df) * 100
                result.warnings.append(f"last_price 无效值: {invalid_count} 条 ({pct:.1f}%)")
                result.passed_checks += 1  # R8-G5-KBUG-05: warning 计 passed（E2-309 口径）
            else:
                result.passed_checks += 1
        else:
            result.failed_checks += 1

        if "bid_price" in df.columns and "ask_price" in df.columns:
            crossed = 0
            for _, row in df.iterrows():
                bid = _safe_float(row.get("bid_price"))
                ask = _safe_float(row.get("ask_price"))
                if bid is not None and ask is not None and bid > ask:
                    crossed += 1
            if crossed > 0:
                result.warnings.append(f"买价>卖价异常: {crossed} 条")
                result.passed_checks += 1  # R8-G5-KBUG-05: warning 计 passed（E2-309 口径）
            else:
                result.passed_checks += 1
        else:
            # 债-29: 缺 bid/ask 列是数据面缺口, 不得当通过(与缺 last_price 判 failed 同向)
            result.errors.append("缺少 bid_price/ask_price 列")
            result.failed_checks += 1

        if "volume" in df.columns:
            neg_vol = (df["volume"] < 0).sum()
            if neg_vol > 0:
                result.errors.append(f"成交量为负: {neg_vol} 条")
                result.failed_checks += 1
            else:
                result.passed_checks += 1
        else:
            # 债-29: 缺 volume 列同上, 不得当通过
            result.errors.append("缺少 volume 列")
            result.failed_checks += 1

        nan_ratio = df.isnull().sum().sum() / (len(df) * len(df.columns)) if len(df) > 0 else 0
        if nan_ratio > 0.1:
            result.warnings.append(f"NaN 比例过高: {nan_ratio:.1%}")
            result.passed_checks += 1  # R8-G5-KBUG-05: warning 计 passed（E2-309 口径）
        else:
            result.passed_checks += 1

        dup_count = df.duplicated().sum()
        if dup_count > len(df) * 0.05:
            result.warnings.append(f"重复行比例过高: {dup_count} 条 ({dup_count / len(df):.1%})")
            result.passed_checks += 1  # R8-G5-KBUG-05: warning 计 passed（E2-309 口径）
        else:
            result.passed_checks += 1

        result.failed_checks = result.total_checks - result.passed_checks
        result.passed = result.failed_checks == 0
        result.quality_score = max(0.0, 100.0 * result.passed_checks / result.total_checks)

        self._record("quotes", result)
        return result

    def validate_trades(self, df: pd.DataFrame) -> ValidationResult:
        """校验交易数据.

        检查项：
          - 必需字段存在（order_id, instrument_id, side, quantity, price）
          - quantity 为正整数
          - price 为正数
          - side 为 BUY/SELL
          - 无重复 order_id
        """
        result = ValidationResult()
        result.total_checks = 5

        if df is None or df.empty:
            result.passed = False
            result.errors.append("交易数据为空")
            result.failed_checks = 1
            result.quality_score = 0.0
            self._record("trades", result)
            return result

        required_cols = {"order_id", "instrument_id", "side", "quantity", "price"}
        missing = required_cols - set(df.columns)
        if missing:
            result.errors.append(f"缺少必需字段: {missing}")
            result.failed_checks += 1
        else:
            result.passed_checks += 1

        if "quantity" in df.columns:
            invalid_qty = (df["quantity"] <= 0).sum()
            if invalid_qty > 0:
                result.errors.append(f"数量非正: {invalid_qty} 条")
                result.failed_checks += 1
            else:
                result.passed_checks += 1
        else:
            result.failed_checks += 1

        if "price" in df.columns:
            invalid_price = (df["price"].apply(lambda x: _is_missing_or_non_positive(x))).sum()
            if invalid_price > 0:
                result.errors.append(f"价格无效: {invalid_price} 条")
                result.failed_checks += 1
            else:
                result.passed_checks += 1
        else:
            result.failed_checks += 1

        if "side" in df.columns:
            valid_sides = {"BUY", "SELL", "buy", "sell"}
            invalid_side = ~df["side"].isin(valid_sides)
            if invalid_side.sum() > 0:
                result.errors.append(f"方向无效: {invalid_side.sum()} 条")
                result.failed_checks += 1
            else:
                result.passed_checks += 1
        else:
            result.failed_checks += 1

        if "order_id" in df.columns:
            dup_orders = df["order_id"].duplicated().sum()
            if dup_orders > 0:
                result.warnings.append(f"重复 order_id: {dup_orders} 条")
            result.passed_checks += 1
        else:
            result.failed_checks += 1

        result.failed_checks = result.total_checks - result.passed_checks
        result.passed = result.failed_checks == 0
        result.quality_score = max(0.0, 100.0 * result.passed_checks / result.total_checks)

        self._record("trades", result)
        return result

    def validate_fundamental(self, df: pd.DataFrame) -> ValidationResult:
        """校验基本面数据.

        检查项：
          - 数据非空
          - 无全列 NaN
          - 数值列无 Inf
          - 关键指标在合理范围内
        """
        result = ValidationResult()
        result.total_checks = 3  # 债-29: 删幽灵 pass 后与真实检查项数一致

        if df is None or df.empty:
            result.passed = False
            result.errors.append("基本面数据为空")
            result.failed_checks = 1
            result.quality_score = 0.0
            self._record("fundamental", result)
            return result

        all_nan_cols = df.columns[df.isnull().all()].tolist()
        if all_nan_cols:
            result.warnings.append(f"全 NaN 列: {all_nan_cols}")
        result.passed_checks += 1

        numeric_cols = df.select_dtypes(include=["number"]).columns
        has_inf = False
        for col in numeric_cols:
            if _NP_AVAILABLE:
                if np.isinf(df[col]).any():
                    has_inf = True
                    result.warnings.append(f"列 {col} 包含 Inf 值")
            else:
                if df[col].apply(lambda x: math.isinf(x) if isinstance(x, float) else False).any():
                    has_inf = True
                    result.warnings.append(f"列 {col} 包含 Inf 值")
        if not has_inf:
            result.passed_checks += 1
        else:
            result.failed_checks += 1

        nan_ratio = df.isnull().sum().sum() / (len(df) * len(df.columns)) if len(df) > 0 else 0
        if nan_ratio > 0.3:
            result.warnings.append(f"NaN 比例过高: {nan_ratio:.1%}")
        result.passed_checks += 1

        # 债-29 (2026-09-14): 旧实现末尾无条件 passed_checks += 1(幽灵 pass,
        # 对应 docstring 声称但未实现的「关键指标在合理范围内」) → 白送 25%
        # 质量分。删幽灵 pass, total_checks 同步 4→3。

        result.failed_checks = result.total_checks - result.passed_checks
        result.passed = result.failed_checks == 0
        result.quality_score = max(0.0, 100.0 * result.passed_checks / result.total_checks)

        self._record("fundamental", result)
        return result

    def validate_with_schema(
        self,
        df: pd.DataFrame,
        schema: Any,
    ) -> ValidationResult:
        """使用 pandera Schema 校验数据.

        Parameters
        ----------
        df : pd.DataFrame
            待校验数据.
        schema : pandera.DataFrameSchema
            pandera Schema 对象.

        Returns
        -------
        ValidationResult
        """
        result = ValidationResult()
        result.total_checks = 1

        if not _PANDERA_AVAILABLE:
            result.passed = False
            result.errors.append("pandera 未安装，无法使用 Schema 校验")
            result.failed_checks = 1
            result.quality_score = 0.0
            self._record("schema", result)
            return result
        assert pa is not None  # _PANDERA_AVAILABLE=True ⇒ pa 已绑定模块

        if schema is None:
            result.passed = False
            result.errors.append("未提供 Schema")
            result.failed_checks = 1
            result.quality_score = 0.0
            self._record("schema", result)
            return result

        try:
            schema.validate(df, lazy=True)
            result.passed_checks = 1
            result.quality_score = 100.0
        except pa.errors.SchemaErrors as e:
            result.passed = False
            result.failed_checks = 1
            result.quality_score = 0.0
            for err in e.schema_errors:
                result.errors.append(str(err))
            for err in getattr(e, "data_errors", []):
                result.errors.append(str(err))

        self._record("schema", result)
        return result

    def validate_single_quote(
        self,
        instrument_id: str,
        last_price: float,
        bid_price: float | None = None,
        ask_price: float | None = None,
        volume: float | None = None,
        upper_limit: float | None = None,
        lower_limit: float | None = None,
    ) -> ValidationResult:
        result = ValidationResult()
        result.total_checks = 5
        result.passed_checks = 0

        inst_id = str(instrument_id)

        if last_price is None or not math.isfinite(last_price) or last_price <= 0:
            result.errors.append(f"[{inst_id}] 行情价格无效: {last_price}")
        else:
            result.passed_checks += 1
            if (
                upper_limit is not None
                and math.isfinite(upper_limit)
                and last_price > upper_limit * 1.005
            ):
                result.errors.append(
                    f"[{inst_id}] 价格超出涨停上限: last={last_price}, upper={upper_limit}"
                )
            elif (
                lower_limit is not None
                and math.isfinite(lower_limit)
                and last_price < lower_limit * 0.995
            ):
                result.errors.append(
                    f"[{inst_id}] 价格超出跌停下限: last={last_price}, lower={lower_limit}"
                )
            else:
                result.passed_checks += 1

        if bid_price is not None and ask_price is not None:
            if (
                math.isfinite(bid_price)
                and math.isfinite(ask_price)
                and bid_price > 0
                and ask_price > 0
            ):
                if bid_price > ask_price:
                    # BUG-E2-309 (E 组二轮审计 2026-08-17): warning 级发现 (交叉/
                    # 跳变) 不再吞掉 passed_checks —— 原「warning 分支不加计数 →
                    # failed = total - passed ≥ 1 → passed=False」把 20cm 板合法
                    # 大波动与瞬时交叉都记成坏 tick (华鑫 quote_cache 每根 tick
                    # 消费, _invalid_ticks_count 系统性虚高)。warning = 检查已执行
                    # 且数据可接受带备注, 计入 passed。
                    result.warnings.append(
                        f"[{inst_id}] 买价>卖价交叉: bid={bid_price}, ask={ask_price}"
                    )
                    result.passed_checks += 1
                else:
                    result.passed_checks += 1
            else:
                result.passed_checks += 1
        else:
            result.passed_checks += 1

        if volume is not None:
            if math.isfinite(volume) and volume < 0:
                result.errors.append(f"[{inst_id}] 成交量为负: {volume}")
            else:
                result.passed_checks += 1
        else:
            result.passed_checks += 1

        prev = self._last_clean_price.get(inst_id)
        # R8-G5-KBUG-04: last_price 可能合法为 None（首分支已降级 error）——
        # 后续基线/跳变判定须显式挡 None，math.isfinite(None) 会 TypeError 逃逸。
        price_usable = last_price is not None and math.isfinite(last_price) and last_price > 0
        if prev is not None and price_usable and prev > 0:
            jump_ratio = abs(last_price - prev) / prev
            if jump_ratio > _PRICE_JUMP_THRESHOLD:
                # BUG-E2-309: 同上 —— 跳变是 warning 不是失败 (阈值 10% 覆盖不了
                # 创业板/科创板 ±20% 与新股无涨跌幅的合法波动)。
                result.warnings.append(
                    f"[{inst_id}] 价格跳变: {prev} → {last_price} ({jump_ratio:.2%})"
                )
                result.passed_checks += 1
            else:
                result.passed_checks += 1
        else:
            result.passed_checks += 1

        # BUG-E2-309: 基线只在「无 error」时写入 —— 坏价 (超涨跌停/无效) 不得
        # 污染 _last_clean_price (否则坏价抬高基线, 次日开盘 gap 误报被放大)。
        # 跳变 warning 允许推进基线 (新常态, 防同一旧基线反复告警)。
        if price_usable and not result.errors:
            self._last_clean_price[inst_id] = last_price

        result.failed_checks = result.total_checks - result.passed_checks
        result.passed = result.failed_checks == 0
        result.quality_score = max(0.0, 100.0 * result.passed_checks / result.total_checks)

        if result.errors:
            self._record("single_quote", result)
        elif result.warnings:
            # E2-309R (PR #3543 追审 2026-08-17): 修复后 warning-only tick
            # passed=True, quote_cache 的 error 分支不再进 —— 买/卖交叉与 >10%
            # 跳变 (常暗示解析错位/乱序/异常源) 在生产日志彻底不可见。按标的
            # 60s 节流打 warning (quote_cache 每根 tick 调用, 持续交叉的异常源
            # 不刷屏)。
            now_mono = time.monotonic()
            last_warn = self._warn_throttle.get(inst_id)
            if last_warn is None or now_mono - last_warn >= 60.0:
                self._warn_throttle[inst_id] = now_mono
                logger.warning("行情质量 warning: %s", "; ".join(result.warnings))
        return result

    @staticmethod
    def create_quote_schema() -> Any:
        """创建行情数据的 pandera Schema."""
        if not _PANDERA_AVAILABLE:
            return None

        return DataFrameSchema(
            {
                "instrument_id": Column(str, nullable=False),
                "last_price": Column(float, Check.gt(0), nullable=False),
                "volume": Column(float, Check.ge(0), nullable=True),
            },
            coerce=True,
        )

    @staticmethod
    def create_trade_schema() -> Any:
        """创建交易数据的 pandera Schema."""
        if not _PANDERA_AVAILABLE:
            return None

        return DataFrameSchema(
            {
                "order_id": Column(str, nullable=False),
                "instrument_id": Column(str, nullable=False),
                "side": Column(str, Check.isin(["BUY", "SELL"]), nullable=False),
                "quantity": Column(float, Check.gt(0), nullable=False),
                "price": Column(float, Check.gt(0), nullable=False),
            },
            coerce=True,
        )

    def _record(self, data_type: str, result: ValidationResult) -> None:
        """记录校验结果."""
        entry = {
            "timestamp": now_cn().isoformat(),
            "data_type": data_type,
            "passed": result.passed,
            "quality_score": result.quality_score,
            "errors": result.errors,
            "warnings": result.warnings,
        }
        with self._lock:
            self._history.append(entry)
            if len(self._history) > 10000:
                self._history = self._history[-5000:]

        if not result.passed:
            for cb in self._alert_callbacks:
                try:
                    cb(entry)
                except Exception as e:
                    logger.debug("告警回调异常: %s", e)

    def get_report(self) -> DataQualityReport:
        """生成数据质量报告."""
        with self._lock:
            report = DataQualityReport(
                report_at=now_cn().isoformat(),
                total_validations=len(self._history),
            )

            if not self._history:
                return report

            scores = []
            alerts: list[str] = []

            for entry in self._history:
                if entry.get("warnings"):
                    report.total_warned += 1
                if entry["passed"]:
                    report.total_passed += 1
                else:
                    report.total_failed += 1
                    alerts.extend(entry.get("errors", []))
                scores.append(entry.get("quality_score", 0))

            report.average_score = sum(scores) / len(scores) if scores else 0.0
            report.details = self._history[-50:]
            report.alerts = alerts[-20:]

            return report


_monitor: DataQualityMonitor | None = None
_monitor_lock = threading.Lock()


def quality_consumption_gate(
    report: object,
    *,
    min_score: float = 95.0,
    allow_warnings: object = False,
) -> tuple[bool, str]:
    """校验报告自身与消费策略；未知、矛盾或非有限数据均拒绝消费。"""
    if not isinstance(allow_warnings, bool):
        return False, "QUALITY_INVALID_POLICY"
    threshold = _safe_float(min_score)
    if isinstance(min_score, bool) or threshold is None or not 0 <= threshold <= 100:
        return False, "QUALITY_INVALID_THRESHOLD"
    if isinstance(report, DataQualityReport):
        if not isinstance(report.details, list) or any(
            not isinstance(d, dict) for d in report.details
        ):
            return False, "QUALITY_INVALID_REPORT"
        score_value = report.average_score
        total, passed, failed = report.total_validations, report.total_passed, report.total_failed
        warned = report.total_warned
        has_errors = bool(report.alerts)
        has_warnings = bool(warned) or any(d.get("warnings") for d in report.details)
    elif isinstance(report, ValidationResult):
        score_value = report.quality_score
        total, passed, failed = report.total_checks, report.passed_checks, report.failed_checks
        warned = int(bool(report.warnings))
        has_errors = bool(report.errors) or report.passed is not True
        has_warnings = bool(report.warnings)
    else:
        return False, "QUALITY_INVALID_REPORT"
    if any(type(n) is not int or n < 0 for n in (total, passed, failed, warned)):
        return False, "QUALITY_INVALID_COUNTS"
    if total <= 0:
        return False, "QUALITY_NO_CHECKS"
    if passed + failed != total or warned > total:
        return False, "QUALITY_INCONSISTENT_COUNTS"
    score = _safe_float(score_value)
    if isinstance(score_value, bool) or score is None or not 0 <= score <= 100:
        return False, "QUALITY_INVALID_SCORE"
    if score < threshold:
        return False, f"QUALITY_SCORE_BELOW_THRESHOLD:{score:.2f}<{threshold:.2f}"
    if failed or has_errors:
        return False, "QUALITY_FAILED_CHECKS"
    if has_warnings and not allow_warnings:
        return False, "QUALITY_WARNINGS"
    return True, "QUALITY_OK"


def require_quality(
    report: DataQualityReport | ValidationResult,
    *,
    min_score: float = 95.0,
    allow_warnings: bool = False,
) -> None:
    """消费前硬闸；拒绝结果必须由调用方显式处理，禁止静默降级。"""
    ok, reason = quality_consumption_gate(
        report, min_score=min_score, allow_warnings=allow_warnings
    )
    if not ok:
        raise RuntimeError(reason)


def get_data_quality_monitor() -> DataQualityMonitor:
    """获取全局数据质量监控器单例（双重检查锁）."""
    global _monitor
    if _monitor is None:
        with _monitor_lock:
            if _monitor is None:
                _monitor = DataQualityMonitor()
    return _monitor


class QualityRunStore:
    """按数据摘要隔离的质量产物；跨进程读取时重新执行同一个消费判定。

    文件哈希用于发现损坏，不是数字签名；目录写权限由部署控制。
    不提供全局 latest，防止一批数据的通过结果被另一批数据复用。
    """

    def __init__(self, root: Any = None) -> None:
        from pathlib import Path
        from my_trader_pkg.common.journal_support import resolve_log_dir

        self.root = (
            Path(root)
            if root is not None
            else Path(resolve_log_dir("MT_WEB_LOG_DIR")) / "data_quality_runs"
        )

    @staticmethod
    def data_hash(data: Any) -> str:
        import hashlib
        import json

        return hashlib.sha256(
            json.dumps(data, sort_keys=True, ensure_ascii=False, allow_nan=False).encode("utf-8")
        ).hexdigest()

    def publish(self, report: ValidationResult, *, dataset_hash: str) -> dict[str, Any]:
        """保存本次校验原始结果与判定；落盘失败不可对外宣称已生成产物。"""
        import re
        import uuid
        from dataclasses import asdict
        from my_trader_pkg.common.atomic_io import atomic_write_json

        if not isinstance(dataset_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", dataset_hash):
            raise ValueError("QUALITY_DATASET_HASH_INVALID")
        if not isinstance(report, ValidationResult):
            raise ValueError("QUALITY_INVALID_REPORT")
        allowed, reason = quality_consumption_gate(report)
        status = "PASS" if allowed else "BLOCKED"
        if reason == "QUALITY_WARNINGS":
            status = "WARN"
        elif reason.startswith(("QUALITY_INVALID", "QUALITY_INCONSISTENT", "QUALITY_NO_CHECKS")):
            status = "UNKNOWN"
        payload: dict[str, Any] = {
            "schema_version": "data-quality-run.v1",
            "run_id": uuid.uuid4().hex,
            "dataset_hash": dataset_hash,
            "created_at": now_cn().timestamp(),
            "report": asdict(report),
            "status": status,
            "consumption_gate": {"allowed": allowed, "reason": reason},
        }
        if _safe_float(payload["report"]["quality_score"]) is None:
            payload["report"]["quality_score"] = None
        envelope = {"payload": payload, "sha256": self.data_hash(payload)}
        atomic_write_json(self.root / f"{payload['run_id']}.json", envelope)
        return payload

    def read(
        self, run_id: str, *, dataset_hash: str, max_age_seconds: float = 300.0
    ) -> dict[str, Any]:
        """校验版本、摘要、数据身份及年龄；缺失/损坏/过期均拒绝。"""
        import json
        import re

        if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
            raise RuntimeError("QUALITY_RUN_ID_INVALID")
        age_limit = _safe_float(max_age_seconds)
        if isinstance(max_age_seconds, bool) or age_limit is None or age_limit <= 0:
            raise RuntimeError("QUALITY_RUN_AGE_INVALID")
        try:
            envelope = json.loads((self.root / f"{run_id}.json").read_text(encoding="utf-8"))
            payload = envelope["payload"]
            if self.data_hash(payload) != envelope["sha256"]:
                raise ValueError("checksum")
            if payload["schema_version"] != "data-quality-run.v1" or payload["run_id"] != run_id:
                raise ValueError("schema")
            if payload["dataset_hash"] != dataset_hash:
                raise RuntimeError("QUALITY_RUN_DATASET_MISMATCH")
            created = _safe_float(payload["created_at"])
            if created is None or isinstance(payload["created_at"], bool):
                raise ValueError("timestamp")
            age = now_cn().timestamp() - created
            if age < 0 or age > age_limit:
                raise RuntimeError("QUALITY_RUN_EXPIRED_OR_FUTURE")
            report = ValidationResult(**payload["report"])
            allowed, reason = quality_consumption_gate(report)
            expected_status = "PASS" if allowed else "BLOCKED"
            if reason == "QUALITY_WARNINGS":
                expected_status = "WARN"
            elif reason.startswith(
                ("QUALITY_INVALID", "QUALITY_INCONSISTENT", "QUALITY_NO_CHECKS")
            ):
                expected_status = "UNKNOWN"
            if payload.get("status") != expected_status:
                raise ValueError("status")
            if payload["consumption_gate"] != {"allowed": allowed, "reason": reason}:
                raise ValueError("decision")
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            raise RuntimeError("QUALITY_RUN_MISSING_OR_INVALID") from exc
        return payload

    def require(
        self,
        run_id: str,
        *,
        dataset_hash: str,
        max_age_seconds: float = 300.0,
        min_score: float = 95.0,
        allow_warnings: bool = False,
    ) -> dict[str, Any]:
        """消费方只能用相同数据的有效产物，且采用自己的显式消费策略。"""
        payload = self.read(run_id, dataset_hash=dataset_hash, max_age_seconds=max_age_seconds)
        require_quality(
            ValidationResult(**payload["report"]),
            min_score=min_score,
            allow_warnings=allow_warnings,
        )
        return payload


def quality_evidence_ref(payload: Mapping[str, Any]) -> dict[str, str]:
    """把质量记录投影为 evidence 身份；不生成平台运行或 receipt。"""

    if not isinstance(payload, Mapping):
        raise ValueError("QUALITY_EVIDENCE_INVALID")
    evidence_id = (
        payload.get("quality_evidence_id")
        or payload.get("evidence_run_id")
        or payload.get("run_id")
    )
    if not isinstance(evidence_id, str) or not evidence_id.strip():
        raise ValueError("QUALITY_EVIDENCE_ID_MISSING")
    for key in ("quality_evidence_id", "evidence_run_id", "run_id"):
        value = payload.get(key)
        if value not in (None, "") and value != evidence_id:
            raise ValueError("QUALITY_EVIDENCE_ID_MISMATCH")
    if payload.get("platform_run_id") not in (None, ""):
        raise ValueError("QUALITY_EVIDENCE_PLATFORM_RUN_FORBIDDEN")
    if payload.get("authority", "source/import evidence") != "source/import evidence":
        raise ValueError("QUALITY_EVIDENCE_AUTHORITY_INVALID")
    return {
        "quality_evidence_id": evidence_id,
        "evidence_run_id": evidence_id,
        "authority": "source/import evidence",
        "mode": "evidence_only",
        "bridge": "record_quality_manifest_pair",
    }


def build_quality_manifest_bridge(
    evidence: Mapping[str, Any], *, platform_run_id: str, quality_receipt_id: str
) -> dict[str, str]:
    """构造 evidence → CoreLedger receipt bridge，不直接写账本。"""

    ref = quality_evidence_ref(evidence)
    if not isinstance(platform_run_id, str) or not platform_run_id.strip():
        raise ValueError("PLATFORM_RUN_ID_REQUIRED")
    if not isinstance(quality_receipt_id, str) or not quality_receipt_id.strip():
        raise ValueError("QUALITY_RECEIPT_ID_REQUIRED")
    if platform_run_id == ref["quality_evidence_id"]:
        raise ValueError("QUALITY_EVIDENCE_RUN_ID_MIXED_WITH_PLATFORM_RUN_ID")
    if quality_receipt_id in {platform_run_id, ref["quality_evidence_id"]}:
        raise ValueError("QUALITY_RECEIPT_ID_REUSED")
    return {
        "quality_evidence_id": ref["quality_evidence_id"],
        "platform_run_id": platform_run_id,
        "quality_receipt_id": quality_receipt_id,
        "bridge": "record_quality_manifest_pair",
    }


__all__ = [
    "DataQualityMonitor",
    "DataQualityReport",
    "ValidationResult",
    "quality_evidence_ref",
    "build_quality_manifest_bridge",
    "get_data_quality_monitor",
    "require_quality",
]
