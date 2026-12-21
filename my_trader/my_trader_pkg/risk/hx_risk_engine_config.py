"""统一风控配置模块（HX RiskEngine Config）

收敛后架构（2026-05-07 P02）：
``HxRiskEngineConfig`` 是纯聚合类型，所有默认值从 ``ConfigManager``
（权威配置源 ``config_manager.py``）读取，不在此处独立维护重复默认值。

调用 ``build_risk_engine_config()`` 构建实例，它通过 ``ConfigManager``
统一解析 环境变量 > YAML > Schema 默认值 的优先级链.

配置来源优先级：环境变量 > 构造参数 > ConfigManager 默认值

与三层防线的关系
----------------
本聚合类型**只承载真正有读取方的字段**（RD-410 清偿，2026-09-23 裁决 A-5）。
各守卫的取值一律由守卫自己经 ``ConfigManager`` 直读配置键，不再经本聚合层
转发 —— 历史上本层为「守卫参数的第二个拷贝」，与 schema / 各守卫内联
default 构成同值三处声明，已出过 100× 漂移（``max_notional_per_order``
2026-09-15 清偿）。此处保留的字段分四簇：

  - NT``LiveRiskEngineConfig`` 参数簇：经 ``to_nt_live_risk_config()``
    流入 NT RiskEngine（唯一消费点 ``engine_assembly`` 装配）。
  - Engine 级仓位硬限制簇：``engine_max_position`` / ``engine_position_guard_enabled``
    （EPG 自身直读 ``risk.engine_position.max_position`` 与 ``MT_RISK_ENGINE_MAX_POSITION_*``）。
  - 日内亏损簇：``max_daily_loss`` / ``max_daily_loss_by_account`` / ``daily_loss_auto_stop``
    （``engine.wire_multi_account_guards`` 注入各账户 ``DailyLossGuard``）。
  - 订单速率簇：``order_rate_limits_enabled`` / ``max_orders_per_second`` /
    ``max_cancels_per_second``（R6-O2：开启时覆盖 NT 速率字符串）。

守卫对应的配置键（守卫直读，非本层字段）：``risk.price_protection.*`` /
``risk.position_limits.*`` / ``risk.daily_loss.*`` / ``risk.circuit_breaker.*`` /
``risk.fat_finger.*`` / ``risk.rule_engine.*`` / ``degradation.*`` /
``market_data.l2_aggregation_group_size`` / ``nautilus_bridge.instances``.

使用方式
--------

::

    from hx_risk_engine_config import HxRiskEngineConfig, build_risk_engine_config
    from nautilus_trader.live.config import LiveRiskEngineConfig

    hx_risk_cfg = build_risk_engine_config(instruments=["600000.SH"])
    nt_risk = LiveRiskEngineConfig(
        bypass=hx_risk_cfg.bypass,
        max_order_submit_rate=hx_risk_cfg.max_order_submit_rate,
        max_order_modify_rate=hx_risk_cfg.max_order_modify_rate,
        max_notional_per_order={inst: hx_risk_cfg.max_notional_per_order for inst in instruments},
    )
"""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from my_trader_pkg.common.config_constants import RISK_DEFAULTS  # A-5 第二步：默认值单源
from my_trader_pkg.configs import get_config  # C-19 修复：使用 configs 权威源
from my_trader_pkg.env_utils import env_bool

logger = logging.getLogger(__name__)

# R9-C-2（2026-09-22）：此处原有指向 ``configs/risk_controls.json`` 的默认路径常量，
# 但该文件**全仓不存在**（只有 `configs/risk_controls.example.json`），且原实现把该 JSON 的
# 加载结果直接丢弃 ⇒ 属「有指针无执行点」的**虚假保障**：谁按文档去创建并编辑
# `risk_controls.json`，改动零效果。已删除该死指针与那次丢弃式加载；
# 真实取值一律走 ``ConfigManager``（risk.yaml → schema 默认 → env）。
# 若日后要接 JSON 覆盖层，见 `docs/死配置清理_SPEC_20260919.md` 与 R9-A-2 的双层解析方案。

# 真单双闸（严格 == "1"）。任一开启即不得旁路 NT RiskEngine。
_LIVE_TRADING_GATES: tuple[str, ...] = (
    "MT_LIVE_TRADING_ALLOW",
    "XTQUANT_ALLOW_LIVE_TRADING",
    "CTP_ALLOW_LIVE_TRADING",
)


def live_trading_gate_open() -> bool:
    """任一仓库/通道真单闸已开（``env_truthy_strict_one``，仅认数字 1）。"""
    from my_trader_pkg.env_utils import env_truthy_strict_one

    return any(env_truthy_strict_one(name) for name in _LIVE_TRADING_GATES)


def _load_json_config(path: Path) -> dict[str, Any]:
    try:
        if path.exists():
            with open(path, encoding="utf-8") as f:
                return json.load(f)
    except Exception as e:
        logger.warning(f"风控配置文件加载失败 {path}: {e}")
    return {}


def _parse_max_daily_loss_by_account(raw: Any) -> dict[str, float]:
    """解析「账户 → 日内最大亏损」覆盖表（JSON 字符串 ``{"a247": 3000.0}``）.

    失败语义 = **本文件既有的配置解析失败语义**（见 ``_load_json_config`` 上方）：
    告警 + 回落，**不阻断启动**（本仓同族先例 ``configs/commission.py`` 的
    ``ctp.commission.*`` JSON 字段亦为「坏 JSON → WARNING + 退默认」）。
    非映射 JSON、单条非法值（非数 / bool / ≤0 / NaN / Inf）一律剔除；被剔除的账户
    **回落全局** ``max_daily_loss`` —— 那是真硬限制，故回落不会把上限退化成「不限」。

    与 `MT_RISK_ENGINE_MAX_POSITION_<CODE>` 覆盖扫描（``scan_env_prefix``）同风格：
    逐条校验、非法条目不生效；差别只在非法时的可观测性（本表逐条告警，不静默吞）。
    """
    text = "" if raw is None else str(raw)
    if not text.strip():
        return {}
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError) as e:
        logger.warning(
            "max_daily_loss_by_account 解析失败（非法 JSON），已回落全局 max_daily_loss: %s", e
        )
        return {}
    if not isinstance(parsed, dict):
        logger.warning(
            "max_daily_loss_by_account 非映射（JSON 顶层类型 %s），已回落全局 max_daily_loss",
            type(parsed).__name__,
        )
        return {}
    out: dict[str, float] = {}
    for account_id, value in parsed.items():
        account = str(account_id).strip()
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            logger.warning(
                "max_daily_loss_by_account 账户 %r 的值类型非法（%s），该账户回落全局 max_daily_loss",
                account_id,
                type(value).__name__,
            )
            continue
        try:
            limit = float(value)
        except (TypeError, ValueError):
            logger.warning(
                "max_daily_loss_by_account 账户 %r 的值 %r 无法转成数值，该账户回落全局 max_daily_loss",
                account_id,
                value,
            )
            continue
        if not account or not math.isfinite(limit) or limit <= 0:
            logger.warning(
                "max_daily_loss_by_account 账户 %r 的值 %r 非正/非有限（或账户名为空），"
                "该账户回落全局 max_daily_loss",
                account_id,
                value,
            )
            continue
        out[account] = limit
    return out


@dataclass
class HxRiskEngineConfig:
    """统一风控配置，整合所有风控参数.

    所有字段可通过构造参数显式传入；未传入时按环境变量 → JSON 文件 → 硬编码默认值的
    优先级自动解析.详见各字段的注释中标注的对应环境变量名.

    RD-410 清偿（2026-09-23，裁决 A-5）：原 53 字段中 35 个**零读取**字段（熔断/降级/
    价格保护/仓位限制/规则引擎/通用开关/L2/桥接实例等）已删除 —— 它们各自的守卫早已
    直读 ``ConfigManager``，本层拷贝无人读取，只构成「同值多声明」的漂移温床。
    保留字段的判据 = 存在真实读取方（见模块 docstring 四簇）。

    A-5 第二步（2026-09-23）：字段默认不再内联字面量，统一取
    ``common/config_constants.py::RISK_DEFAULTS``（与 ``build_risk_engine_config``
    的 ``_override`` default 同源），消除「同值两处声明」。
    """

    # ═══════════════════════════════════════════════════════════════════
    # Nautilus RiskEngine 参数（生成 LiveRiskEngineConfig 用）
    # ═══════════════════════════════════════════════════════════════════
    bypass: bool = RISK_DEFAULTS["bypass"]
    """NT RiskEngine 旁路开关.生产环境或任一真单门控开启时强制 bypass=False."""

    max_order_submit_rate: str = RISK_DEFAULTS["max_order_submit_rate"]
    """最大下单速率.环境变量: ``MT_RISK_MAX_ORDER_SUBMIT_RATE``，默认 10/s."""

    max_order_modify_rate: str = RISK_DEFAULTS["max_order_modify_rate"]
    """最大改单速率.环境变量: ``MT_RISK_MAX_ORDER_MODIFY_RATE``，默认 5/s."""

    max_notional_per_order: float = RISK_DEFAULTS["max_notional_per_order"]
    """单笔最大名义金额（CNY）.环境变量: ``MT_RISK_MAX_NOTIONAL_PER_ORDER``，默认 ¥10,000,000.

    与 ``configs/schema.py::risk.max_notional_per_order``（A-10 单源权威）对齐；
    生产路径从 ConfigManager 注入，此默认仅在直接构造（如测试）时生效.
    （2026-09-15 清偿：旧默认 100000.0 是 A-10 收敛前残留，与 schema 差 100×，
    直接构造路径下单超 ¥100k 即被误拒.）
    """

    debug: bool = RISK_DEFAULTS["debug"]
    """NT RiskEngine debug 模式.环境变量: ``MT_RISK_ENGINE_DEBUG``."""

    graceful_shutdown_on_exception: bool = RISK_DEFAULTS["graceful_shutdown_on_exception"]
    """NT RiskEngine 异常时优雅关机.环境变量: ``MT_RISK_ENGINE_GRACEFUL_SHUTDOWN``."""

    qsize: int = RISK_DEFAULTS["qsize"]
    """NT RiskEngine 事件队列容量.环境变量: ``MT_RISK_ENGINE_QSIZE``，默认 1024."""

    # ═══════════════════════════════════════════════════════════════════
    # 熔断器参数（仅启动日志可见性 —— 熔断器本身由 adapters/common 直读配置键）
    # ═══════════════════════════════════════════════════════════════════
    circuit_breaker_enabled: bool = RISK_DEFAULTS["circuit_breaker_enabled"]
    """熔断器开关（**仅供启动日志回显**；真正执行点在 ``adapters/common/circuit_breaker.py``）.

    环境变量: ``MT_RISK_CIRCUIT_BREAKER_ENABLED``.

    .. note::
        2026-09-23（A-5）：本字段无执行方读取，唯一消费是 ``build_risk_engine_config``
        的启动日志（``cb_enabled=%s``）。删除会改变启动日志回显 ⇒ 按「有读取即保留」
        处置，留待人工复核是否随日志一起退役。
    """

    # ═══════════════════════════════════════════════════════════════════
    # Fat Finger 参数（仅启动日志可见性 —— FFG 直读 ``risk.fat_finger.*`` 与 RiskConfigSnapshot）
    # ═══════════════════════════════════════════════════════════════════
    fat_finger_enabled: bool = RISK_DEFAULTS["fat_finger_enabled"]
    """Fat Finger 防护开关（**仅供启动日志回显**；真正执行点在 ``risk/fat_finger_guard.py``）.

    环境变量: ``MT_RISK_FAT_FINGER_ENABLED``.

    .. note::
        2026-09-23（A-5）：同 ``circuit_breaker_enabled``，唯一消费是启动日志
        （``ff_enabled=%s``），按「有读取即保留」处置并留待人工复核。
    """

    # ═══════════════════════════════════════════════════════════════════
    # 日内亏损限制参数
    # ═══════════════════════════════════════════════════════════════════
    max_daily_loss: Decimal = RISK_DEFAULTS["max_daily_loss"]
    """日内最大亏损（CNY）.环境变量: ``MT_RISK_MAX_DAILY_LOSS``，默认 ¥50,000.

    A-5 第二步：默认值类型由 builder 内联的 str ``"50000"`` 统一为本表的
    ``Decimal(50000)``；builder 侧原有的 ``Decimal(str(x))`` 归一逻辑对两者
    结果一致（``Decimal("50000")``），故为零语义变化（钉子断言见
    ``tests/test_risk_config_defaults_single_source_s1.py``）。
    """

    max_daily_loss_by_account: dict[str, float] = field(default_factory=dict)
    """按账户覆盖的日内最大亏损（CNY），键 = ``account_id``.

    环境变量: ``MT_RISK_MAX_DAILY_LOSS_BY_ACCOUNT``（JSON 字符串，形如 ``{"a247": 3000.0}``）.
    **未列出的账户回落全局** ``max_daily_loss``；空表（默认）= 全部账户用全局值。
    解析失败语义同 ``_load_json_config``：WARNING + 回落，不阻断启动。

    消费方：``engine.wire_multi_account_guards`` 为每账户各构造一份 ``DailyLossGuard``，
    在此按 ``account_id`` 取值（各账户资金体量/风险预算不同时用本表区分硬止损）。
    """

    daily_loss_auto_stop: bool = RISK_DEFAULTS["daily_loss_auto_stop"]
    """触发亏损上限后是否自动紧急停止.环境变量: ``MT_RISK_DAILY_LOSS_AUTO_STOP``."""

    # ═══════════════════════════════════════════════════════════════════
    # Engine 级仓位硬限制参数（EPG 直读 ``risk.engine_position.max_position``）
    # ═══════════════════════════════════════════════════════════════════
    engine_position_guard_enabled: bool = RISK_DEFAULTS["engine_position_guard_enabled"]
    """Engine 级仓位硬限制开关.当 default_max=0 时自动禁用.

    由 ``build_risk_engine_config`` 依据 ``risk.engine_position.max_position`` 与
    ``MT_RISK_ENGINE_MAX_POSITION_*`` 覆盖表推导；消费方 = 启动日志回显。
    """

    engine_max_position: int = RISK_DEFAULTS["engine_max_position"]
    """Engine 级默认最大仓位.环境变量: ``MT_RISK_ENGINE_MAX_POSITION``，0=不限制."""

    # ═══════════════════════════════════════════════════════════════════
    # 订单速率限制（非 NT RiskEngine 管理，自定义逻辑用）
    # ═══════════════════════════════════════════════════════════════════
    order_rate_limits_enabled: bool = RISK_DEFAULTS["order_rate_limits_enabled"]
    """订单速率限制开关.环境变量: ``MT_RISK_ORDER_RATE_LIMITS_ENABLED``."""

    max_orders_per_second: int = RISK_DEFAULTS["max_orders_per_second"]
    """每秒最大下单数."""

    max_cancels_per_second: int = RISK_DEFAULTS["max_cancels_per_second"]
    """每秒最大撤单数."""

    burst_size: int = RISK_DEFAULTS["burst_size"]
    """突发容许数.

    .. note::
        2026-09-23（A-5）：全仓零读取（``configs/dead_config_registry.toml`` 已登记为
        死配置，处置为「登记不等于删除」的产品决策）⇒ 本字段**保留**，未随本轮
        35 个零读取字段一并删除；schema 键 ``risk.order_rate.burst_size`` 同此保留。
    """

    def to_nt_live_risk_config(self, instruments: list[str] | None = None) -> dict[str, Any]:
        """转成 Nautilus ``LiveRiskEngineConfig`` 的完整构造参数.

        2026-05-07: 扩展映射全部 NT 字段 (bypass / submit_rate / modify_rate /
        notional_per_order / debug / graceful_shutdown / qsize).

        R6-O2（2026-09-21）: ``risk.order_rate.*`` 是本配置的实际生产开关，
        开启时必须覆盖旧的字符串默认值，否则配置看似生效、NT live risk engine
        仍按 ``max_order_submit_rate`` / ``max_order_modify_rate`` 的旧值限流。
        ``burst_size`` 属于自定义令牌桶语义，不是 NT ``LiveRiskEngineConfig``
        的字段，不能伪造为 NT 参数（**目前全仓无消费者**，见字段注记）。
        """
        inst_list = instruments or []
        submit_rate = self.max_order_submit_rate
        modify_rate = self.max_order_modify_rate
        if self.order_rate_limits_enabled:
            submit_rate = f"{max(1, int(self.max_orders_per_second))}/00:00:01"
            # NT 的 modify rate 是取消/改单共用的唯一频率字段；撤单专用 burst
            # 仍保留在 HxRiskEngineConfig，供自定义取消守卫使用。
            modify_rate = f"{max(1, int(self.max_cancels_per_second))}/00:00:01"
        return {
            "bypass": self.bypass,
            "max_order_submit_rate": submit_rate,
            "max_order_modify_rate": modify_rate,
            "max_notional_per_order": {inst: self.max_notional_per_order for inst in inst_list}
            if inst_list
            else {},
            "debug": self.debug,
            "graceful_shutdown_on_exception": self.graceful_shutdown_on_exception,
            "qsize": self.qsize,
        }

    def to_dict(self) -> dict[str, Any]:
        """导出为可序列化字典（供 Web/持久化）."""
        result: dict[str, Any] = {}
        for field_name in self.__dataclass_fields__:
            value = getattr(self, field_name)
            if isinstance(value, Decimal):
                result[field_name] = str(value)
            elif isinstance(value, dict):
                result[field_name] = dict(value)
            else:
                result[field_name] = value
        return result


def engine_cap_visibility(cfg: Any) -> tuple[str, str] | None:
    """逐单硬限仓配置可见性 (MM-01, lhb/EPG 执行方案 SPEC 2026-09-14 §2.2 修点A).

    **执行点权威表**: 逐单硬限仓执行点唯一权威 = ``risk.engine_position.max_position``
    (env ``MT_RISK_ENGINE_MAX_POSITION`` + 按标的覆盖 ``MT_RISK_ENGINE_MAX_POSITION_<CODE>``);
    risk.yaml ``per_instrument.max_position_quantity/value`` 仅聚合展示、**无下单
    路径执行点** (schema.py 契约注记), 改它不会约束下单。

    返回 (级别, 消息): 默认 0 + 有覆盖 → WARNING (半配置错配形态); 默认 0 + 无
    覆盖 → INFO (未配置, 0=不限(A股)/拒增仓(期货) 语义易混); 已配置 >0 → None
    (不打扰)。入参 = ConfigManager (AbstractGuard._get_config) 或 get_int 兼容
    替身; 取数失败 → None (可见性 best-effort, 永不阻塞守卫构造)。
    """
    try:
        default = int(cfg.get_int("risk.engine_position.max_position", 0) or 0)
    except Exception:
        return None
    if default > 0:
        return None
    try:
        from my_trader_pkg.configs import scan_env_prefix

        overrides = scan_env_prefix("MT_RISK_ENGINE_MAX_POSITION_")
    except Exception:
        overrides = {}
    if overrides:
        return (
            "WARNING",
            f"EPG 逐单硬限仓半配置: 按标的覆盖 {len(overrides)} 条已生效, 但全局默认 "
            "MT_RISK_ENGINE_MAX_POSITION=0 (未覆盖标的=不限); 注意 risk.per_instrument.* "
            "仅聚合展示无执行点, 限仓配置请走 engine_position",
        )
    return (
        "INFO",
        "EPG 逐单硬限仓未配置: MT_RISK_ENGINE_MAX_POSITION=0 "
        "(0=不限(A股)/拒增仓(期货)); 按标的覆盖用 MT_RISK_ENGINE_MAX_POSITION_<CODE>; "
        "risk.per_instrument.* 仅聚合展示无执行点",
    )


def build_risk_engine_config(
    *,
    instruments: list[str] | None = None,
    config_path: str | Path | None = None,
    **overrides: Any,
) -> HxRiskEngineConfig:
    """从环境变量 + ``ConfigManager`` 默认值构建统一风控配置.

    优先级：**overrides > 环境变量 > risk.yaml > schema 默认值**（全部经 ``ConfigManager``
    解析，权威链见模块 docstring）。

    Parameters
    ----------
    instruments : list[str] | None
        交易标的列表，用于 max_notional_per_order 按标的分配默认值.
    config_path : str | Path | None
        **已废弃且未接线**（R9-C-2，2026-09-22）。历史文档曾称默认读
        ``configs/risk_controls.json``，但该文件全仓不存在，且原实现的加载结果被直接丢弃
        ⇒ 传入路径**不会**改变任何取值。为保证「配了不生效」不再静默，本参数传入时
        记 WARNING 并说明真实来源；真正要覆盖取值请用 ``**overrides`` 或
        ``configs/risk.yaml`` / ``HX_*`` 环境变量。
    **overrides
        键值对覆盖，键名对应 ``HxRiskEngineConfig`` 字段名.

    Returns
    -------
    HxRiskEngineConfig
    """
    _ = instruments
    if config_path is not None:
        # fail-loud：不再静默丢弃。故意仍调用 _load_json_config —— 让操作者立刻看到
        # 「你给的那份文件里有多少个键不会被采纳」，而不是以为它生效了。
        resolved_path = Path(config_path)
        _ignored_keys = len(_load_json_config(resolved_path))
        logger.warning(
            "config_path=%s 未接线（该文件内 %d 个顶层键不会被采纳）：本函数只从 "
            "ConfigManager（risk.yaml → schema 默认 → env）取值，覆盖请走 **overrides（R9-C-2）",
            resolved_path,
            _ignored_keys,
        )
    cfg = get_config()

    bypass = overrides.get("bypass", cfg.get_bool("risk.bypass", False))
    _hx_env = cfg.get_str("env.name", "").lower()
    _live_open = live_trading_gate_open()
    if (_hx_env in ("prod", "production") or _live_open) and bypass:
        if _live_open and _hx_env not in ("prod", "production"):
            logger.critical("真单门控已开，禁止 bypass RiskEngine，已强制 bypass=False")
        else:
            logger.critical("生产环境禁止 bypass RiskEngine，已强制 bypass=False")
        bypass = False
    elif bypass:
        logger.warning(
            "[AUDIT] RiskEngine bypass 已启用，所有风控规则将被跳过。"
            "实盘请确保 MT_RISK_BYPASS 未设置或为 0."
        )
        logger.warning(
            "RiskEngine bypass=True（仅测试/仿真环境允许）.实盘请确保 MT_RISK_BYPASS 未设置或为 0."
        )

    _UNSET = object()

    def _override(key: str, config_key: str, default: Any = _UNSET) -> Any:
        """取数：overrides > ConfigManager > ``RISK_DEFAULTS``（A-5 第二步单源）.

        2026-09-23：第三参 default 曾在此处**第二次**内联字面量，与 dataclass 字段
        默认值构成同值双声明（``max_notional_per_order`` 100× 漂移的结构根因）；
        现统一回落到 ``RISK_DEFAULTS[key]``。

        **例外**：``max_daily_loss_by_account`` 的回落值是「待解析的 JSON 文本」
        （随后经 ``_parse_max_daily_loss_by_account`` 转 dict），dataclass 侧对应
        的是 ``default_factory=dict`` 而非字面量 ⇒ 无单源可指，仍显式传参。
        """
        if key in overrides:
            return overrides[key]
        if default is _UNSET:
            default = RISK_DEFAULTS[key]
        return cfg.get(config_key, default)

    max_order_submit_rate = _override("max_order_submit_rate", "risk.max_order_submit_rate")
    max_order_modify_rate = _override("max_order_modify_rate", "risk.max_order_modify_rate")
    # F-14 一致性: 回落 default 须等于 schema 权威 default (risk.max_notional_per_order=10_000_000.0);
    # 运行期由 ConfigManager.get 走 schema/yaml/env, 此 default 为死代码, 仅消除文档漂移。
    max_notional = _override("max_notional_per_order", "risk.max_notional_per_order")

    daily_loss_auto_stop = _override("daily_loss_auto_stop", "risk.daily_loss.auto_stop")
    max_daily_loss = _override("max_daily_loss", "risk.daily_loss.max_daily_loss")
    # BUG-005 修复:确保 max_daily_loss 为 Decimal 类型,防止 str 传入 dataclass Decimal 字段
    # 导致下游 TypeError: unsupported operand type(s) for *: 'str' and 'Decimal'
    if not isinstance(max_daily_loss, Decimal):
        max_daily_loss = Decimal(str(max_daily_loss))
    max_daily_loss_by_account = _parse_max_daily_loss_by_account(
        _override("max_daily_loss_by_account", "risk.daily_loss.max_daily_loss_by_account", "")
    )

    # 熔断/胖手指开关仅用于启动日志回显（执行点在各自守卫内，直读同一批配置键）。
    circuit_breaker_enabled = _override("circuit_breaker_enabled", "risk.circuit_breaker.enabled")
    fat_finger_enabled = _override("fat_finger_enabled", "risk.fat_finger.enabled")

    engine_max_position = _override("engine_max_position", "risk.engine_position.max_position")
    engine_overrides: dict[str, int] = {}
    from my_trader_pkg.configs import scan_env_prefix  # C-19 修复：使用 configs 权威源

    # UR7 修复（merged_bug_002, 2026-05）：rewrite 下沉到 scan_env_prefix，
    # 与 engine_position_guard.py 行为统一（pre-PR legacy 全替换语义）.
    # 消费方 = engine_position_guard_enabled（下）与启动日志；EPG 自身另做同款扫描。
    # J3-B4 CFG-01（2026-09-28）：非法值/非正限留痕对齐 EPG 侧 2026-09-18 第三批
    # 口径（WARNING 而非静默 pass）—— 聚合层注释自称「与 engine_position_guard
    # 行为统一」，此前静默形态已与其漂移：运维以为已限仓实则回退 default。
    for inst, v in scan_env_prefix("MT_RISK_ENGINE_MAX_POSITION_").items():
        try:
            limit = int(v)
        except ValueError:
            logger.warning(
                "MT_RISK_ENGINE_MAX_POSITION_%s=%r 非整数，忽略该按标的限仓（EPG 将回退 default）",
                inst,
                v,
            )
            continue
        if limit <= 0:
            logger.warning(
                "MT_RISK_ENGINE_MAX_POSITION_%s=%d 非正，忽略该按标的限仓（EPG 将回退 default）",
                inst,
                limit,
            )
            continue
        engine_overrides[inst] = limit
    engine_position_guard_enabled = engine_max_position > 0 or len(engine_overrides) > 0
    if not engine_position_guard_enabled:
        # ED-B15 清偿（2026-09-22）：配置退回 0 = A 股语义 unlimited = 单标的
        # 无限仓。修前仅 :755 一行 INFO（epg_enabled=False）静默。现按 profile
        # 分级：strict（实盘/交付语义，与 engine_position_guard B-05 同款 env_bool
        # 口径）拒启；research/paper 语义 WARNING 放行留痕。
        _epg_zero_msg = (
            "engine_position_guard 未配置（engine_max_position=0 且无 "
            "MT_RISK_ENGINE_MAX_POSITION_* overrides）：A 股语义 0=unlimited，"
            "单标的持仓无上限（无限仓）"
        )
        if env_bool("MT_RISK_STRICT_RISK_MODE"):
            raise RuntimeError(
                _epg_zero_msg + "；MT_RISK_STRICT_RISK_MODE 开启（实盘/交付语义）拒启——"
                "请配置 MT_RISK_ENGINE_MAX_POSITION，或确认属研究场景后关闭该开关"
            )
        logger.warning("%s；非 strict（research/paper）语义放行（本 WARNING 留痕）", _epg_zero_msg)

    order_rate_enabled = _override("order_rate_limits_enabled", "risk.order_rate.enabled")
    max_orders_per_sec = _override("max_orders_per_second", "risk.order_rate.max_orders_per_second")
    max_cancels_per_sec = _override(
        "max_cancels_per_second", "risk.order_rate.max_cancels_per_second"
    )
    burst = _override("burst_size", "risk.order_rate.burst_size")

    # risk.engine.debug / graceful_shutdown / qsize 三键**不在 ConfigSchema**
    # （见 PR「需人工复核」清单）⇒ 此处回落值是它们唯一的声明处 = RISK_DEFAULTS。
    risk_engine_debug = _override("debug", "risk.engine.debug")
    risk_engine_graceful = _override(
        "graceful_shutdown_on_exception", "risk.engine.graceful_shutdown"
    )
    risk_engine_qsize = _override("qsize", "risk.engine.qsize")

    cfg_result = HxRiskEngineConfig(
        bypass=bypass,
        max_order_submit_rate=max_order_submit_rate,
        max_order_modify_rate=max_order_modify_rate,
        max_notional_per_order=float(max_notional),
        max_daily_loss=max_daily_loss,
        max_daily_loss_by_account=max_daily_loss_by_account,
        daily_loss_auto_stop=daily_loss_auto_stop,
        circuit_breaker_enabled=circuit_breaker_enabled,
        fat_finger_enabled=fat_finger_enabled,
        engine_position_guard_enabled=engine_position_guard_enabled,
        engine_max_position=engine_max_position,
        order_rate_limits_enabled=order_rate_enabled,
        max_orders_per_second=max_orders_per_sec,
        max_cancels_per_second=max_cancels_per_sec,
        burst_size=burst,
        debug=risk_engine_debug,
        graceful_shutdown_on_exception=risk_engine_graceful,
        qsize=risk_engine_qsize,
    )

    overrides_str = []
    if engine_overrides:
        overrides_str = [f"{k}={v}" for k, v in engine_overrides.items()]
    dlg_overrides_str = [f"{k}={v}" for k, v in max_daily_loss_by_account.items()]
    logger.info(
        "HxRiskEngineConfig 已构建 | bypass=%s submit_rate=%s modify_rate=%s "
        "max_notional=¥%.0f max_daily_loss=%s cb_enabled=%s ff_enabled=%s "
        "epg_enabled=%s epg_max=%d epg_overrides={%s} dlg_overrides={%s}",
        cfg_result.bypass,
        cfg_result.max_order_submit_rate,
        cfg_result.max_order_modify_rate,
        cfg_result.max_notional_per_order,
        cfg_result.max_daily_loss,
        cfg_result.circuit_breaker_enabled,
        cfg_result.fat_finger_enabled,
        cfg_result.engine_position_guard_enabled,
        cfg_result.engine_max_position,
        ", ".join(overrides_str) if overrides_str else "无",
        ", ".join(dlg_overrides_str) if dlg_overrides_str else "无",
    )

    return cfg_result


__all__ = [
    "HxRiskEngineConfig",
    "build_risk_engine_config",
]
