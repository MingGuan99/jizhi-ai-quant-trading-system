"""行业/板块暴露限制模块

跟踪投资组合在各行业/板块的权重暴露，在开仓前检查集中度是否超限，
防止行业过度集中带来的系统性风险.

核心功能：
  - 基于 akshare 行业分类自动映射标的 → 行业
  - 可配置各行业最大权重限制（默认 30%）
  - 开仓前事前拦截：超限则拒绝下单
  - 实时暴露快照：供前端/监控展示
  - 支持自定义行业映射（覆盖 akshare 默认分类）

与现有风控体系的关系：
  - Layer 1 — 价格保护    : execution.py _validate_order_price()
  - Layer 2 — 仓位/亏损    : DailyLossGuard + EnginePositionGuard（账户级）
  - Layer 2.5 — 行业暴露   : 本模块（SectorExposureGuard）
  - Layer 3 — 熔断器       : circuit_breaker.py

P2 FATAL-03 Phase2 (2026-05-07):
  消除 guard 内部 ``_positions`` / ``_total_market_value`` 缓存,
  所有仓位查询统一委托 ``PositionStore`` + ``MarketDataView``.

P-04 收敛 (2026-05-08): 继承 ``common.abstract_guard.AbstractGuard``,
  统一风控守卫基类体系，消除与 ``PreTradeGuard`` 的双基类问题.

使用方式
--------
::

    from sector_exposure_guard import SectorExposureGuard

    guard = SectorExposureGuard(
        max_sector_weight={"银行": 0.25, "电子": 0.20},
        default_max_weight=0.30,
    )

    # 开仓前检查
    if not guard.check_can_open("600000.SH", market_value=50000, total_value=500000):
        print("行业集中度超限，拒绝开仓")

    # 获取暴露快照
    snap = guard.snapshot()
"""

from __future__ import annotations

import json
import logging
import math
import os
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import Any

from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.position.position_source_of_truth import get_position_store
from my_trader_pkg.market.sector_map import infer_board as _infer_sector_simple

logger = logging.getLogger("hx.sector_exposure")

_DEFAULT_MAX_WEIGHT = 0.30
_UNKNOWN_SECTOR_MAX_WEIGHT = 0.10
_FALLBACK_SECTOR_NAME = "其他"

# audit 2026-08-15（C 组预审 C-M2）：akshare 改懒加载 —— 旧模块级 import 使
# risk_pipeline 构建期（_safe_import_guard 加载本模块）连带 akshare 冷导入，
# 高负载机器上拖慢整条风控链 import 60s+（api-contract 门禁 600s 超时误杀的
# 根因链）。akshare 仅 get_sector 四级链第三级使用（check_can_open 热路径走
# _resolve_sector_unlocked，不依赖），移入函数级懒加载。
_ak = None
_ak_load_attempted = False


def _get_akshare() -> Any | None:
    """懒加载 akshare（一次尝试，失败缓存 None 避免反复冷导入）。"""
    global _ak, _ak_load_attempted
    if _ak_load_attempted:
        return _ak
    _ak_load_attempted = True
    try:
        import akshare as _akshare_mod

        _ak = _akshare_mod
    except ImportError:
        _ak = None
    return _ak


def _parse_finite_positive_weight(value: Any, *, field_name: str) -> float | None:
    """把外部配置值解析为「有限且为正」的行业权重上限.

    防御要点:裸 ``float()`` 只在解析失败时抛 ``ValueError``,但
    ``float("inf")`` / ``float("1e999")`` / ``float("nan")`` 都能正常返回
    ``inf`` / ``nan`` —— 一旦写入 ``max_sector_weight`` / ``default_max_weight``,
    ``check_can_open`` 里的 ``new_sector_weight > max_weight`` 会恒为 ``False``
    (任何数 ``> inf`` / 与 ``nan`` 比较均为 ``False``),行业集中度守卫被静默
    禁用 —— 对要上真实资金的风控守卫是不可接受的失效模式.

    Parameters
    ----------
    value : Any
        待解析的原始配置值(env 字符串 / JSON 数值均可).
    field_name : str
        出错时打 warning 用的字段名.

    Returns
    -------
    float | None
        合法(有限且 ``(0, 1]``)→ 返回该浮点;非数值 / 非有限(inf/nan)/
        ``<= 0`` / ``> 1`` → 返回 ``None``,由调用方据此跳过该项或回退默认值.
        ``> 1`` 通常是把 ``30%`` 写成 ``30``,与 ``inf`` 一样会让比较恒 False.
    """
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        logger.warning("行业限制配置 %s 非数值, 已忽略: %r", field_name, value)
        return None
    if not math.isfinite(parsed):
        logger.warning("行业限制配置 %s 非有限值(inf/nan), 已忽略: %r", field_name, value)
        return None
    if parsed <= 0:
        logger.warning("行业限制配置 %s 非正值(<=0), 已忽略: %r", field_name, value)
        return None
    if parsed > 1.0:
        logger.warning(
            "行业限制配置 %s 超出 (0,1]（常见把 30%% 写成 30），已忽略: %r",
            field_name,
            value,
        )
        return None
    return parsed


@dataclass
class SectorLimit:
    """单个行业的暴露限制配置."""

    sector_name: str
    max_weight: float
    current_weight: float = 0.0
    current_market_value: float = 0.0
    position_count: int = 0


@dataclass
class SectorExposureSnapshot:
    """行业暴露快照."""

    snapshot_at: str = ""
    total_market_value: float = 0.0
    sector_count: int = 0
    sectors: dict[str, dict[str, Any]] = field(default_factory=dict)
    violations: list[str] = field(default_factory=list)


class SectorExposureGuard(AbstractGuard):
    """行业/板块暴露限制守卫.

    P2 FATAL-03 Phase2 (2026-05-07): 不再维护 ``_positions`` /
    ``_total_market_value`` 本地缓存, 所有仓位市值从
    ``PositionStore`` + ``MarketDataView`` 动态计算.

    P-04 收敛 (2026-05-08): 继承 ``AbstractGuard``，统一风控守卫基类.

    Parameters
    ----------
    max_sector_weight : dict[str, float] | None
        各行业最大权重限制，键为行业名称，值为权重上限（0~1）.
        例如 {"银行": 0.25, "电子": 0.20} 表示银行最多 25%、电子最多 20%.
    default_max_weight : float
        未显式配置的行业的默认最大权重.默认 0.30（30%）.
    industry_map : dict[str, str] | None
        自定义标的→行业映射，覆盖 akshare 自动查询.
        键为 instrument_id，值为行业名称.
    config_path : str | Path | None
        行业限制配置文件路径（JSON 格式）.若提供，会从文件加载配置.
    """

    _guard_name: str = "SectorExposure"

    # P3-12（J3-14 展示面可见性）：缺价持仓告警节流间隔（秒），对齐 NEG 同名常量。
    _MISSING_PRICE_LOG_INTERVAL_SEC: float = 60.0

    def __init__(
        self,
        *,
        max_sector_weight: dict[str, float] | None = None,
        default_max_weight: float = _DEFAULT_MAX_WEIGHT,
        industry_map: dict[str, str] | None = None,
        config_path: str | Path | None = None,
    ) -> None:
        super().__init__()
        _parsed_default = _parse_finite_positive_weight(
            default_max_weight, field_name="default_max_weight"
        )
        self._default_max_weight = (
            _parsed_default if _parsed_default is not None else _DEFAULT_MAX_WEIGHT
        )
        self._max_sector_weight: dict[str, float] = {
            k: parsed
            for k, raw in (max_sector_weight or {}).items()
            if (parsed := _parse_finite_positive_weight(raw, field_name=f"max_sector_weight[{k}]"))
            is not None
        }
        self._custom_industry_map: dict[str, str] = dict(industry_map or {})
        self._akshare_cache: dict[str, str] = {}
        self._akshare_cache_date: date | None = None
        self._deprecated_update_warned = False
        self._last_deny_reason = ""
        self._last_deny_sector = ""
        # P3-12（J3-14 展示面可见性）：缺价持仓告警节流状态
        # （instrument_id → 上次告警 wall_sec），对齐 NEG BUG-DG-402 范式。
        self._missing_price_log_ts: dict[str, float] = {}

        self._store = get_position_store()

        if config_path is not None:
            self._load_config(config_path)

        self._logger.info(
            "SectorExposureGuard 已就绪 (P2 FATAL-03: guard cache 已消除, "
            "仓位委托 PositionStore) | default_max_weight=%.1f%% "
            "custom_sectors=%d custom_mappings=%d",
            self._default_max_weight * 100,
            len(self._max_sector_weight),
            len(self._custom_industry_map),
        )

    def _load_config(self, path: str | Path) -> None:
        """从 JSON 文件加载行业限制配置."""
        try:
            p = Path(path)
            if not p.exists():
                logger.warning("行业限制配置文件不存在: %s", p)
                return
            with open(p, encoding="utf-8") as f:
                cfg = json.load(f)

            if "max_sector_weight" in cfg:
                for k, v in cfg["max_sector_weight"].items():
                    parsed = _parse_finite_positive_weight(v, field_name=f"max_sector_weight[{k}]")
                    if parsed is not None:
                        self._max_sector_weight[k] = parsed

            if "default_max_weight" in cfg:
                parsed = _parse_finite_positive_weight(
                    cfg["default_max_weight"], field_name="default_max_weight"
                )
                if parsed is not None:
                    self._default_max_weight = parsed

            if "industry_map" in cfg:
                for k, v in cfg["industry_map"].items():
                    self._custom_industry_map[k] = str(v)

            logger.info("从 %s 加载行业限制配置完成", p)
        except Exception as e:
            logger.error("加载行业限制配置失败: %s", e)

    def get_sector(self, instrument_id: str) -> str:
        """获取标的所属行业.

        优先级：
          1. 自定义映射 (industry_map)
          2. akshare 缓存
          3. akshare 实时查询
          4. 简化推断（回退方案）
        """
        # J3-B4 SE-03（2026-09-28）：自定义映射的空串值回落推断链 —— 拦截路径
        # _resolve_sector_unlocked 用 ``or`` 已对 falsy 兜底，展示路径用 ``in``
        # 判定会把 ``MT_RISK_SECTOR_MAP_X=`` 空值原样外发空行业；两路径统一。
        if instrument_id in self._custom_industry_map:
            mapped = self._custom_industry_map[instrument_id]
            if mapped:
                return mapped

        if instrument_id in self._akshare_cache:
            return self._akshare_cache[instrument_id]

        sector = self._query_akshare_sector(instrument_id)
        if sector:
            return sector

        return _infer_sector_simple(instrument_id)

    def _query_akshare_sector(self, instrument_id: str) -> str | None:
        """通过 akshare 查询标的行业分类."""
        ak = _get_akshare()
        if ak is None:
            return None

        today = cn_trading_day()
        if self._akshare_cache_date != today:
            self._akshare_cache.clear()
            self._akshare_cache_date = today

        try:
            code = instrument_id.split(".")[0] if "." in instrument_id else instrument_id
            df = ak.stock_individual_info_em(symbol=code)
            if df is not None and not df.empty:
                for _, row in df.iterrows():
                    item = str(row.iloc[0]).strip()
                    value = str(row.iloc[1]).strip()
                    if item in ("行业", "所属行业"):
                        self._akshare_cache[instrument_id] = value
                        return value
        except Exception as e:
            logger.debug("akshare 查询行业分类失败 %s: %s", instrument_id, e)

        return None

    def _resolve_sector_unlocked(self, instrument_id: str) -> str:
        """下单热路径专用的本地行业解析（ESCALATION-20260522-01 修复）.

        解析口径仅两级, 均为**确定性、零网络**:
          1. 自定义映射 ``_custom_industry_map``（industry_map 构造参数 /
             ``MT_RISK_SECTOR_MAP_*`` 环境变量 / ``set_industry_mapping()``）.
          2. ``_infer_sector_simple``（= ``sector_map.infer_board``）按代码段
             回退到板块名（"沪主板"/"科创板"/"创业板"/"北交所"/"其他"）.

        为什么 check_can_open 不用 get_sector
        -------------------------------------
        ``get_sector`` 是四级全链（custom → akshare 缓存 → **akshare 实时
        HTTP 查询** → infer_board）, 有两个问题使其不能用于下单判定:

        * **热路径阻塞**：对未缓存标的发起 ``akshare`` 同步 HTTP 查询.
          持仓循环逐个调它, 开盘后首单会对每个未缓存的隔夜持仓串行发起
          网络查询, 在下单同步热路径上引入秒级阻塞 —— 对极速柜台不可接受.
        * **命名空间漂移（ESCALATION-20260522-01 根因）**：``_akshare_cache``
          存**行业名**（"银行"）、``infer_board`` 返**板块名**（"沪主板"）.
          缓存按交易日清空且只被零散写入, 长期处于"部分填充"态; 命中缓存的
          标的解析为行业名、未命中的解析为板块名, 同一次 check 内两个命名
          空间混用 —— 实际同行业的标的因解析出不同字符串而在
          ``sector == target_sector`` 比较中漏计, 行业暴露被低估,
          超集中度订单 fail-open 被放行.
          关键: 该漂移**与 target/持仓是否用同一函数无关** —— 即便两侧都走
          "custom→cache→infer_board", 缓存部分填充时（报告 §10 场景 A:
          缓存仅含 target）两侧仍落在不同命名空间.故本方法**整条剔除
          _akshare_cache**, 使解析只依赖 [用户配置 + 纯函数], 对任意缓存
          状态都确定、自洽、可复现.

        行业粒度风控的正确配置方式
        ------------------------
        本方法默认按**板块**（infer_board）归类.若需按**真实行业**（银行 /
        医药 …）做集中度风控, 应通过 ``_custom_industry_map`` 显式注入
        标的→行业映射.对实盘拦截判定而言, 显式配置比"开盘后异步抓取的
        缓存"更可控、可审计.``get_sector`` / akshare 仍服务 ``snapshot`` /
        ``get_sector_exposure`` 等**展示**路径（非拦截判定）.
        """
        return self._custom_industry_map.get(instrument_id) or _infer_sector_simple(instrument_id)

    # ─── 仓位/市值动态计算（E-01 收敛 2026-05-07 v3） ──────────────
    # __init__ 已删除 self._positions / self._total_market_value 缓存,
    # 所有市值/敞口数据从 PositionStore + MarketDataView 实时计算.

    def _get_price(self, instrument_id: str) -> float | None:
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

            return _get_mdv().get_price_or_none(instrument_id)  # type: ignore[return-value]
        except Exception:
            return None

    def _iter_positions_with_value_unlocked(self) -> Iterator[tuple[str, float]]:
        """生成 (instrument_id, market_value) — 只读, 调用方已持锁."""
        for iid, qty in self._store.get_net_positions().items():
            price = self._get_price(iid)
            if price is None or qty == 0:
                if price is None and qty != 0:
                    # P3-12（J3-14 展示面可见性，2026-10-24）：本生成器同时供行业
                    # 权重分子(get_sector_exposure/snapshot)与 NAV 分母
                    # (_compute_total_market_value_unlocked)使用，缺价持仓既不进
                    # 分子也不进分母 → 展示读数系统性低估且零留痕。只补节流告警，
                    # 不改数值语义；拦截面 check_can_open 对同行业缺价持仓已
                    # fail-closed（缺价 → warning + 拒单），展示读数不回流决策。
                    _now_log = clock.wall_sec()
                    if _now_log - self._missing_price_log_ts.get(iid, 0.0) >= (
                        self._MISSING_PRICE_LOG_INTERVAL_SEC
                    ):
                        self._missing_price_log_ts[iid] = _now_log
                        logger.warning(
                            "行业暴露(展示): 持仓 %s 无行情价, 未计入行业权重分子"
                            "与总市值分母(展示读数低估留痕, 不影响拦截判定), "
                            "请核实订阅/停牌状态",
                            iid,
                        )
                continue
            yield iid, abs(float(qty)) * float(price)

    def _compute_total_market_value_unlocked(self) -> float:
        """tv 分母 = 持仓市值 + 账户现金 (调用方已持锁).

        audit/#275 H-03 (D6=A, 2026-05-28): 旧实现只看 PositionStore 持仓,
        全现金账户(无持仓)tv=0 → ``check_can_open`` fail-closed 拒所有开仓
        首单. 修法: 在持仓市值之外加上 ``PortfolioAccess.get_cash_balance``,
        让全现金账户 tv=cash > 0 首单可过.

        降级语义
        --------
        - PA.is_fund_ready=False / 取值异常 → 不加 cash, 仅用持仓市值
          (持仓=0 时仍 tv=0 走 fail-closed, 保留旧的安全行为)
        """
        positions_mv = sum(mv for _, mv in self._iter_positions_with_value_unlocked())
        # 第三批(2026-09-18): 本处原为**两重静默** —— ① `is_fund_ready` 为 False 时
        # 静默跳过; ② 任何异常 `logger.debug`(生产不可见)。⇒ 生产上无从知道
        # 敞口比的**分母 tv 是否缺现金**, 与该缺口族(G5b)同构。
        # 修法**不改降级语义**(仍为「不加 cash」, 偏严方向), 只把两种静默都显式留痕。
        # 详见 PortfolioAccess.note_nav_cash_degraded 的完整说明。
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            pa = PortfolioAccess.get_instance()
            if pa.is_fund_ready:
                positions_mv += float(pa.get_cash_balance())
            else:
                pa.note_nav_cash_degraded("sector_exposure_guard")
        except Exception as _e:
            # PA 整体不可用(含 get_instance 失败)—— 无法调用其计数方法, 就地留痕
            logger.warning(
                "sector_exposure_guard positions_mv 资金取值失败 (non-fatal, NAV 口径不含现金): %s",
                _e,
                exc_info=True,
            )
        return positions_mv

    def refresh_akshare_industry(self, instrument_ids: list[str] | None = None) -> int:
        """批量刷新行业分类缓存.

        Parameters
        ----------
        instrument_ids : list[str] | None
            需要刷新的标的列表.为 None 时刷新所有当前持仓标的.

        Returns
        -------
        int
            成功刷新的标的数量.
        """
        targets = instrument_ids or list(self._store.get_net_positions().keys())
        count = 0
        for iid in targets:
            sector = self._query_akshare_sector(iid)
            if sector:
                count += 1
        logger.info("行业分类缓存刷新完成: %d/%d 成功", count, len(targets))
        return count

    def update_position(self, instrument_id: str, market_value: float) -> None:
        """更新持仓市值（已废弃, E-01 / P2 FATAL-03）.

        仓位状态由 ``PositionStore`` 统一管理, 不再需要手动同步.
        保留方法签名仅为向后兼容老调用方.
        """
        if not self._deprecated_update_warned:
            self._deprecated_update_warned = True
            logger.info(
                "SectorExposureGuard.update_position 已废弃 (E-01): "
                "仓位状态由 PositionStore 统一管理, 不再需要手动同步"
            )

    def remove_position(self, instrument_id: str) -> None:
        """移除持仓（已废弃, E-01）.保留仅为向后兼容."""
        if not self._deprecated_update_warned:
            self._deprecated_update_warned = True
            logger.info(
                "SectorExposureGuard.remove_position 已废弃 (E-01): "
                "仓位状态由 PositionStore 统一管理"
            )

    # ─── 统一检查接口（P-04 收敛：_do_check 实现 AbstractGuard 接口）───

    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        # 使用 key in kwargs 而非 or 回退，避免 falsy 值（0, 0.0, ""）被错误覆盖
        # see: test_sector_exposure_guard_extras.py::TestDoCheckOrFallback
        inst_id = (
            kwargs["inst_id"]
            if "inst_id" in kwargs
            else kwargs["instrument_id"]
            if "instrument_id" in kwargs
            else (args[0] if args else "")
        )
        mv = (
            kwargs["mv"]
            if "mv" in kwargs
            else kwargs["market_value"]
            if "market_value" in kwargs
            else (args[1] if len(args) > 1 else 0.0)
        )
        total_value = (
            kwargs["total_value"]
            if "total_value" in kwargs
            else (args[2] if len(args) > 2 else None)
        )
        allowed = self.check_can_open(
            instrument_id=inst_id, market_value=mv, total_value=total_value
        )
        if allowed:
            return GuardResult.allow(guard_name="SectorExposure")
        # 拒单文案必须与判定口径同一命名空间（_resolve_sector_unlocked），
        # 禁止再用 sector_map.get_sector 的 18 只静态表（会张冠李戴）。
        sector = self._last_deny_sector or self._resolve_sector_unlocked(inst_id)
        reason = self._last_deny_reason or f"行业集中度超限: {sector} (下单后超过上限)"
        return GuardResult.deny(
            reason,
            guard_name="SectorExposure",
            details={"sector": sector, "market_value": mv},
        )

    def check_sector(
        self,
        inst_id: str,
        mv: float,
        total_value: float | None = None,
    ) -> GuardResult:
        return self.check(inst_id=inst_id, mv=mv, total_value=total_value)

    # ─── 向后兼容接口 ─────────────────────────────────────────

    def check_can_open(
        self,
        instrument_id: str,
        market_value: float,
        total_value: float | None = None,
    ) -> bool:
        """检查是否允许开仓（事前拦截）.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        market_value : float
            本次开仓的市值（CNY）.
        total_value : float | None
            组合总市值.为 None 时使用内部跟踪的总市值.

        Returns
        -------
        bool
            True=允许开仓，False=行业集中度超限.
        """
        with self._lock:
            self._last_deny_reason = ""
            self._last_deny_sector = ""
            # E-01: total_value 缺失时改为从 PositionStore + MDV 动态计算
            tv = (
                total_value
                if total_value is not None
                else self._compute_total_market_value_unlocked()
            )
            if not math.isfinite(tv) or tv <= 0:
                logger.warning(
                    "SectorExposure: 组合总市值不可用(tv=%s)，安全拒单 (fail-closed)",
                    tv,
                )
                self._last_deny_sector = self._resolve_sector_unlocked(instrument_id)
                self._last_deny_reason = f"组合总市值不可用(tv={tv})，安全拒单"
                return False

            # ESCALATION-20260522-01 修复：target 与存量持仓统一走
            # _resolve_sector_unlocked（本地确定性口径），消除旧实现
            # "target 全链解析为行业名 / 持仓残缺链回落板块名" 的命名空间
            # 不一致 —— 该不一致会让同行业隔夜持仓在下方 == 比较中漏计、
            # current_sector_mv 被低估、超集中度单 fail-open 放行.
            target_sector = self._resolve_sector_unlocked(instrument_id)
            self._last_deny_sector = target_sector
            current_sector_mv = 0.0
            for iid, qty in self._store.get_net_positions().items():
                if qty == 0:
                    continue
                if self._resolve_sector_unlocked(iid) != target_sector:
                    continue
                price = self._get_price(iid)
                if price is None:
                    logger.warning(
                        "SectorExposure: 同板块持仓 %s 价格不可用，无法评估集中度，安全拒单",
                        iid,
                    )
                    self._last_deny_reason = f"同板块持仓价格不可用，无法评估集中度: {iid}"
                    return False
                current_sector_mv += abs(float(qty)) * float(price)

            if not math.isfinite(market_value):
                logger.warning(
                    "SectorExposure: market_value=%s 非有限值，安全拒单 (fail-closed)", market_value
                )
                self._last_deny_reason = f"开仓市值非有限值(market_value={market_value})，安全拒单"
                return False

            new_sector_mv = current_sector_mv + market_value
            # BUG-002 修复 (audit/GLM-5.2-20260620): audit/#275 H-03 把
            # _compute_total_market_value_unlocked 从「仅持仓市值」升级为 NAV(含 cash)后,
            # tv 已是全账户净值。A 股现货 BUY 现金→标的 NAV 守恒(总值不变),正确分母 = tv
            # (与 _get_sector_exposure_locked L549 ``mv / total_mv`` 监控口径一致)。
            # 旧 ``tv + market_value`` 是 tv=仅持仓市值时代的表达式,H-03 升级后漏改 →
            # 双重计数(即将花掉的现金既在 NAV 里、又作为新增市值再加一次)→ 分母高估 →
            # 行业 weight 低估 → 超集中度 BUY fail-open(实际放行上限 = max/(1−max))。
            # tv>0 已由 L475 fail-closed 守卫,此处无 ZeroDivisionError 风险。
            new_sector_weight = new_sector_mv / tv

            max_weight = self._max_sector_weight.get(target_sector)
            if max_weight is None:
                if target_sector == _FALLBACK_SECTOR_NAME:
                    max_weight = _UNKNOWN_SECTOR_MAX_WEIGHT
                    logger.info(
                        "SectorExposure: %s 行业分类为 '%s'（fallback），使用保守上限 %.1f%%",
                        instrument_id,
                        _FALLBACK_SECTOR_NAME,
                        max_weight * 100,
                    )
                else:
                    max_weight = self._default_max_weight

            if new_sector_weight > max_weight:
                logger.warning(
                    "行业暴露超限: sector=%s 当前权重=%.1f%% "
                    "开仓后权重=%.1f%% 上限=%.1f%% instrument=%s",
                    target_sector,
                    current_sector_mv / tv * 100 if tv > 0 else 0,
                    new_sector_weight * 100,
                    max_weight * 100,
                    instrument_id,
                )
                self._last_deny_reason = f"行业集中度超限: {target_sector} (下单后超过上限)"
                return False

            return True

    def get_sector_exposure(self) -> dict[str, SectorLimit]:
        """获取各行业暴露情况."""
        with self._lock:
            return self._get_sector_exposure_locked()

    def _get_sector_exposure_locked(self) -> dict[str, SectorLimit]:
        """获取各行业暴露情况（调用方已持锁, E-01: 从 PositionStore 实时计算）.

        audit/#275 H-03 (2026-05-28): 分母改用 ``_compute_total_market_value_unlocked``
        (含 cash), 与 ``check_can_open`` 的 tv 口径 + ``snapshot.total_market_value``
        统一. 旧实现自累加 positions-only total_mv → snapshot 内
        ``total_market_value`` 含 cash、各行业 ``current_weight`` 用 positions-only
        分母两个口径混存, 下游消费方做 ``tv × weight`` 反推会得到错误数.
        """
        result: dict[str, SectorLimit] = {}
        sector_mv: dict[str, float] = {}
        sector_count: dict[str, int] = {}

        for iid, mv in self._iter_positions_with_value_unlocked():
            # 持锁路径禁止走 get_sector（含 akshare HTTP），否则 snapshot 会堵住下单。
            sector = self._resolve_sector_unlocked(iid)
            sector_mv[sector] = sector_mv.get(sector, 0.0) + mv
            sector_count[sector] = sector_count.get(sector, 0) + 1

        total_mv = self._compute_total_market_value_unlocked()

        for sector, mv in sector_mv.items():
            weight = mv / total_mv if total_mv > 0 else 0.0
            # J3-B4 SE-01（2026-09-28）：fallback「其他」桶的展示上限与拦截上限
            # 同源 —— 此前展示路径走 default(0.30) 而拦截路径用保守的
            # _UNKNOWN_SECTOR_MAX_WEIGHT(0.10)，导致「其他」桶超 10% 时新单被拒
            # 而 snapshot 不记 violation、utilization 失真（监控面看不出拒单原因）。
            # 未显式配置该桶时展示口径与 check_can_open 完全一致；显式配置时
            # 两路径都取显式值。
            if sector == _FALLBACK_SECTOR_NAME and sector not in self._max_sector_weight:
                max_w = _UNKNOWN_SECTOR_MAX_WEIGHT
            else:
                max_w = self._max_sector_weight.get(sector, self._default_max_weight)
            result[sector] = SectorLimit(
                sector_name=sector,
                max_weight=max_w,
                current_weight=weight,
                current_market_value=mv,
                position_count=sector_count.get(sector, 0),
            )

        return result

    def snapshot(self) -> SectorExposureSnapshot:
        """生成行业暴露快照."""
        with self._lock:
            snap = SectorExposureSnapshot(
                snapshot_at=now_cn().isoformat(),
                total_market_value=self._compute_total_market_value_unlocked(),
            )

            exposures = self._get_sector_exposure_locked()
            snap.sector_count = len(exposures)
            violations: list[str] = []

            for sector, limit in exposures.items():
                snap.sectors[sector] = {
                    "max_weight": limit.max_weight,
                    "current_weight": round(limit.current_weight, 4),
                    "current_market_value": round(limit.current_market_value, 2),
                    "position_count": limit.position_count,
                    "utilization": round(
                        limit.current_weight / limit.max_weight if limit.max_weight > 0 else 0,
                        4,
                    ),
                }
                if limit.current_weight > limit.max_weight:
                    violations.append(
                        f"{sector}: {limit.current_weight:.1%} > {limit.max_weight:.1%}"
                    )

            snap.violations = violations
            return snap

    def set_sector_limit(self, sector: str, max_weight: float) -> None:
        """动态设置行业权重上限."""
        if not (0 < max_weight <= 1.0):
            logger.warning("行业权重上限 %.2f 不在 (0,1] 范围", max_weight)
            return
        with self._lock:
            self._max_sector_weight[sector] = max_weight
        logger.info("更新行业限制: %s → %.1f%%", sector, max_weight * 100)

    def set_industry_mapping(self, instrument_id: str, sector: str) -> None:
        """动态设置标的→行业映射."""
        with self._lock:
            self._custom_industry_map[instrument_id] = sector
        logger.info("更新行业映射: %s → %s", instrument_id, sector)


def load_sector_config_from_env() -> dict[str, Any]:
    """从环境变量加载行业限制配置.

    环境变量格式：
      MT_RISK_SECTOR_DEFAULT_MAX=0.30
      MT_RISK_SECTOR_LIMIT_银行=0.25
      MT_RISK_SECTOR_LIMIT_电子=0.20
      MT_RISK_SECTOR_MAP_600000.SH=银行
    """
    result: dict[str, Any] = {
        "max_sector_weight": {},
        "industry_map": {},
    }

    # 2026-05-07 (F-07 第二阶段评估结论 — 不迁移):
    # 本函数是 env-scanning 模式 — 通过 MT_RISK_SECTOR_LIMIT_* / MT_RISK_SECTOR_MAP_* 前缀
    # 通配符扫描所有 env key,ConfigManager 不能扫描通配符,只能查注册的具体 key.
    # MT_RISK_SECTOR_DEFAULT_MAX 虽已在 ConfigSchema 注册(risk.sector.default_max_pct),
    # 但其语义是"未设时不约束"而非"未设时取默认 0.30",ConfigManager.get_float
    # 总是返回 schema default 0.30,会破坏"未设 = 不约束"的契约.
    # 结论: 整个 load_sector_config_from_env 保留 env 直读模式;hot reload 通过
    # ConfigManager 注册仍可见(HotConfigWatcher 触发 yaml 重载),但本函数读 env
    # 时机由调用方控制.
    default_max = os.environ.get("MT_RISK_SECTOR_DEFAULT_MAX", "").strip()
    if default_max:
        # 经 _parse_finite_positive_weight 而非裸 float(): 运维误写
        # MT_RISK_SECTOR_DEFAULT_MAX=1e999 / inf / nan / 负值 时不静默禁用守卫,
        # 跳过该项 → 调用方回退构造期有限默认值.
        parsed = _parse_finite_positive_weight(default_max, field_name="MT_RISK_SECTOR_DEFAULT_MAX")
        if parsed is not None:
            result["default_max_weight"] = parsed

    for key, value in os.environ.items():
        if key.startswith("MT_RISK_SECTOR_LIMIT_"):
            sector = key[len("MT_RISK_SECTOR_LIMIT_") :]
            parsed = _parse_finite_positive_weight(value, field_name=key)
            if parsed is not None:
                result["max_sector_weight"][sector] = parsed
        elif key.startswith("MT_RISK_SECTOR_MAP_"):
            instrument_id = key[len("MT_RISK_SECTOR_MAP_") :]
            result["industry_map"][instrument_id] = value

    return result


from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown
from my_trader_pkg.common.tz_utils import cn_trading_day


def _make_sector_guard() -> SectorExposureGuard:
    cfg = load_sector_config_from_env()
    return SectorExposureGuard(
        max_sector_weight=cfg.get("max_sector_weight") or None,
        default_max_weight=cfg.get("default_max_weight", _DEFAULT_MAX_WEIGHT),
        industry_map=cfg.get("industry_map") or None,
    )


_raw_get_sector_exposure_guard, _shutdown_sector_exposure_guard = threadsafe_lazy_with_shutdown(
    _make_sector_guard
)


def get_sector_exposure_guard() -> SectorExposureGuard:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    guard = getattr(ctx, "sector_exposure_guard", None) if ctx is not None else None
    if guard is not None:
        return guard
    return _raw_get_sector_exposure_guard()


def reset_sector_exposure_guard_for_test() -> None:
    """测试辅助: shutdown 模块级懒加载单例并清 ``engine_context`` 上的 SEG 泄漏态.

    danger-zone 复核 (#2703): 仅测试 teardown 复位 API, 不改行业集中度拒单与 fail-closed 路径.

    根因 (POLL-01): ``get_sector_exposure_guard()`` 进程级共享;
    部分测试 ``set_industry_mapping`` / ``set_sector_limit`` / akshare 缓存
    写入后无 teardown → 行业映射与权重上限残留泄漏到后续风控 / 下单路径.
    不调用 ``get_sector_exposure_guard()`` 以免意外构造尚未存在的单例;
    ``engine_context`` 上的 guard 若存在则就地清空可变映射/缓存.
    """
    try:
        from my_trader_pkg.engine.engine_context import get_engine_context

        ctx = get_engine_context()
        g = getattr(ctx, "sector_exposure_guard", None) if ctx is not None else None
        if g is not None:
            with g._lock:
                g._custom_industry_map.clear()
                g._max_sector_weight.clear()
                g._akshare_cache.clear()
                g._akshare_cache_date = None
    except Exception as _e:
        # audit 2026-08-15（SAST B110 收口）：pass 换 debug 日志保留可观测性
        logger.debug("sector_exposure_guard shutdown 清理失败 (non-fatal): %s", _e)
    _shutdown_sector_exposure_guard()


__all__ = [
    "SectorExposureGuard",
    "SectorExposureSnapshot",
    "SectorLimit",
    "get_sector_exposure_guard",
    "load_sector_config_from_env",
    "reset_sector_exposure_guard_for_test",
]
