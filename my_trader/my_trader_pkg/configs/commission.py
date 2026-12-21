"""中央佣金/税费配置.

委托 ConfigManager 读取配置, 避免直接读 os.environ 的旁路.

使用方式::

    from configs.commission import get_commission_manager
    mgr = get_commission_manager()
    rate, minimum = mgr.get_rate("SSE_STOCK")
    total = mgr.estimate_total(10000.0, "SELL", "SSE_STOCK", "1")
"""

from __future__ import annotations

import json
import logging

from my_trader_pkg.common.singleton import threadsafe_lazy

logger = logging.getLogger(__name__)


def _safe_float(val: object) -> float | None:
    """安全转 float,None/NaN/Inf/≤0 → None。用于解析 JSON 费率字段。"""
    if val is None:
        return None
    try:
        f = float(str(val))
    except (TypeError, ValueError):
        return None
    if f > 0 and f == f and f != float("inf"):
        return f
    return None


DEFAULT_COMMISSION_RATE = 0.00025
DEFAULT_MIN_COMMISSION = 5.0
# §11 审计 P2-4:期货手续费"按交易所最低费用"(元/手)默认值 —— 某交易所未在
# ctp.commission.min_by_exchange 配置时的兜底 per-lot 最低费(保守非 0,避免日亏漏算)。
DEFAULT_FUTURES_MIN_PER_LOT = 5.0
DEFAULT_STAMP_TAX_RATE = 0.0005
DEFAULT_TRANSFER_FEE_RATE = 0.00001
DEFAULT_BSE_RATE = 0.00030
DEFAULT_SSE_CB_RATE = 0.00002
DEFAULT_SZSE_CB_RATE = 0.00006
DEFAULT_SSE_BOND_RATE = 0.00002
DEFAULT_SZSE_BOND_RATE = 0.00002

_DEFAULT_RATE = DEFAULT_COMMISSION_RATE
_DEFAULT_MIN = DEFAULT_MIN_COMMISSION
_STAMP_TAX_RATE = DEFAULT_STAMP_TAX_RATE
_TRANSFER_FEE_RATE = DEFAULT_TRANSFER_FEE_RATE
_BSE_DEFAULT_RATE = DEFAULT_BSE_RATE
_SSE_CB_DEFAULT_RATE = DEFAULT_SSE_CB_RATE
_SZSE_CB_DEFAULT_RATE = DEFAULT_SZSE_CB_RATE
_SSE_BOND_DEFAULT_RATE = DEFAULT_SSE_BOND_RATE
_SZSE_BOND_DEFAULT_RATE = DEFAULT_SZSE_BOND_RATE

# ──────────────────────────────────────────────────────────────────────────
# 税费豁免券种 —— **权威集合, 全仓唯一实现**
# (费率/税费口径全域专项 2026-09-17; authority_sources.md「费用率」行)
#
# 印花税豁免:
#   《中华人民共和国印花税法》第三条 —— 本法所称证券交易, 是指转让在依法
#   设立的证券交易所、国务院批准的其他全国性证券交易场所交易的**股票和以
#   股票为基础的存托凭证**。基金 (含 ETF/LOF)、债券、可转债均不在征税范围,
#   **卖出亦不征收** (深交所投教《投资 ETF 的交易成本怎么计算》: "投资者在
#   二级市场买卖 ETF 不用支付印花税和过户费")。
#   ⇒ 本集合只做「减法」(豁免), 未命中者按股票口径收费:
#     未知品种 (如 "NOPE") 保守收费, 既有语义不变。
#
# 过户费豁免:
#   中国结算现行规则下过户费主要针对**股票**双向收取; 场内基金 (ETF/LOF)、
#   债券、可转债免收 —— 与券商收费标准表一致 (沪市A股 基金/债券/可转债
#   的过户费栏均为 "-")。
#   ⇒ 本集合同样只做减法: 未知/缺省券种保守收费。
#
# ⚠️ 消费方一律 `from ... import STAMP_TAX_EXEMPT_CLASSES`, **禁止再复制一份**
#    (2026-09-17 修复前 backtest_cb_rules 曾自建同语义 frozenset, 与权威源
#     因漏收 ETF 而口径倒挂 —— 兜底集正确、权威源错误)。
# ──────────────────────────────────────────────────────────────────────────
STAMP_TAX_EXEMPT_CLASSES: frozenset[str] = frozenset(
    {
        "SSE_CB",
        "SZSE_CB",
        "SSE_BOND",
        "SZSE_BOND",
        "SSE_ETF",
        "SZSE_ETF",
    }
)

TRANSFER_FEE_EXEMPT_CLASSES: frozenset[str] = frozenset(
    {
        "SSE_CB",
        "SZSE_CB",
        "SSE_BOND",
        "SZSE_BOND",
        "SSE_ETF",
        "SZSE_ETF",
    }
)


class CommissionManager:
    """中央佣金管理器 — 委托 ConfigManager 读取配置."""

    def __init__(self) -> None:
        self._rate_table: dict[str, dict[str, float]] = {}
        self._futures_min_by_exchange: dict[str, float] = {}
        # §11 P2-4 真机校准:品种级精确费率 {品种代码(大写): {rate, close_today_rate|null, multiplier}}
        self._product_rules: dict[str, dict] = {}
        self._reload()

    @property
    def is_ready(self) -> bool:
        """费率表是否已装载（公共就绪探针，替代消费方裸读 `_rate_table`）。

        `__init__` 内 `_reload()` 正常返回后费率表必非空，故「空表」即
        「未完成初始化」。消费方（如回测费用估算）需要此判据来决定
        「按 0 费用兜底并告警」还是「正常估算」。
        以公共属性暴露，避免消费方用 `getattr(mgr, "_rate_table", None)` 跨对象
        裸读私有属性 —— 那会在本属性改名时静默拿到默认值、把「已初始化」
        误判成「未初始化」（code_debt_private_getattr 棘轮所钉的正是此型）。
        """
        return bool(self._rate_table)

    def _reload(self) -> None:
        from my_trader_pkg.configs import get_config

        cfg = get_config()

        base_rate = max(0.0, min(cfg.get_float("execution.commission.rate", _DEFAULT_RATE), 0.1))
        base_min = max(0.0, cfg.get_float("execution.commission.min", _DEFAULT_MIN))

        self._rate_table = {
            "SSE_STOCK": {"rate": base_rate, "min": base_min},
            "SZSE_STOCK": {"rate": base_rate, "min": base_min},
            "SSE_ETF": {"rate": base_rate, "min": base_min},
            "SZSE_ETF": {"rate": base_rate, "min": base_min},
            "BSE_STOCK": {"rate": _BSE_DEFAULT_RATE, "min": base_min},
            "SSE_CB": {"rate": _SSE_CB_DEFAULT_RATE, "min": 1.0},
            "SZSE_CB": {"rate": _SZSE_CB_DEFAULT_RATE, "min": 1.0},
            "SSE_BOND": {"rate": _SSE_BOND_DEFAULT_RATE, "min": 1.0},
            "SZSE_BOND": {"rate": _SZSE_BOND_DEFAULT_RATE, "min": 1.0},
            "DEFAULT": {"rate": base_rate, "min": base_min},
        }

        # §11 审计 P2-4:期货手续费"按交易所最低费用"(元/手)。CTP OnRtnTrade 不带手续费,
        # 据此估算填进 NT fill commission + DailyLoss 日内亏损(否则 commission 恒 0、日亏熔断
        # 系统性偏松)。JSON 字符串 {交易所: 元每手};坏 JSON / 非法值跳过退 DEFAULT(不阻断)。
        self._futures_min_by_exchange = self._parse_futures_min(
            cfg.get_str("ctp.commission.min_by_exchange", "")
        )
        # §11 P2-4 真机校准:品种级精确费率(比例费率,替代交易所级固定值)
        self._product_rules = self._parse_product_rules(
            cfg.get_str("ctp.commission.product_rules", "")
        )

    @staticmethod
    def _parse_futures_min(raw: str) -> dict[str, float]:
        """解析 ``ctp.commission.min_by_exchange`` JSON → {交易所(大写): 元每手}。

        坏 JSON / 非 dict / 负值 / NaN / 非数 一律跳过(降级到 DEFAULT,不抛)。交易所键
        ``strip().upper()`` 归一(与 ``futures_helpers.is_futures``/``order_mapping`` 同口径)。
        """
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
        except (ValueError, TypeError):
            logger.warning(
                "ctp.commission.min_by_exchange 解析失败(非法 JSON),期货手续费退 DEFAULT"
            )
            return {}
        if not isinstance(parsed, dict):
            logger.warning("ctp.commission.min_by_exchange 非 dict,期货手续费退 DEFAULT")
            return {}
        out: dict[str, float] = {}
        for k, v in parsed.items():
            try:
                fv = float(v)
            except (TypeError, ValueError):
                logger.debug("期货最小手续费解析失败，跳过该交易所键: %r", k, exc_info=True)
                continue
            if fv >= 0.0 and fv == fv and fv != float("inf"):  # 非负 + 非 NaN + 非 Inf
                out[str(k).strip().upper()] = fv
        return out

    def get_rate(self, instrument_class: str) -> tuple[float, float]:
        entry = self._rate_table.get(
            instrument_class,
            self._rate_table.get("DEFAULT", {"rate": _DEFAULT_RATE, "min": _DEFAULT_MIN}),
        )
        return entry["rate"], entry["min"]

    @staticmethod
    def _extract_product_code(instrument_id: str) -> str:
        """从合约代码提取品种代码(大写),如 rb2510→"RB", IF2506→"IF"。

        L12 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 委托
        ``common.constants.extract_product_code`` 权威源, 调用点 ``.upper()``
        (因 ``_product_rules`` 键已 upper; 与 ctp 版保留原大小写的行为差异在此显式化)。
        """
        from my_trader_pkg.common.constants import extract_product_code

        return extract_product_code(instrument_id).upper()

    @staticmethod
    def _parse_product_rules(raw: str) -> dict[str, dict]:
        """解析 ``ctp.commission.product_rules`` JSON → {品种代码(大写): rule}。

        每 rule 支持两种计费模式(至少提供一个):
        - 比例费率: ``rate``(开仓/平昨) + 可选 ``close_today_rate``(平今)|null + ``multiplier``
        - 固定费率: ``fixed_per_lot``(开仓/平昨,元/手) + 可选 ``close_today_fixed``(平今)|null

        ``multiplier`` 在固定费率下仅作文档标注(不参与计算),但缺了也跳过。
        坏 JSON / 非 dict / 缺失必需字段 / 非法值 → 跳过该品种。
        """
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
        except (ValueError, TypeError):
            logger.warning("ctp.commission.product_rules 解析失败(非法 JSON),退交易所级固定值")
            return {}
        if not isinstance(parsed, dict):
            logger.warning("ctp.commission.product_rules 非 dict,退交易所级固定值")
            return {}
        out: dict[str, dict] = {}
        for k, v in parsed.items():
            if not isinstance(v, dict):
                continue
            try:
                mult = float(v.get("multiplier", float("nan")))
            except (TypeError, ValueError):
                logger.debug("品种乘数解析失败，跳过该品种: %r", k, exc_info=True)
                continue
            if not (mult > 0 and mult == mult):
                continue

            # 尝试解析比例费率
            rate_val = _safe_float(v.get("rate"))
            fixed_val = _safe_float(v.get("fixed_per_lot"))

            if rate_val is not None:
                # 比例费率模式
                ctr = _safe_float(v.get("close_today_rate"))
                out[str(k).strip().upper()] = {
                    "rate": rate_val,
                    "close_today_rate": ctr,
                    "multiplier": mult,
                }
            elif fixed_val is not None:
                # 固定费率模式(元/手)
                ctf = _safe_float(v.get("close_today_fixed"))
                out[str(k).strip().upper()] = {
                    "fixed_per_lot": fixed_val,
                    "close_today_fixed": ctf,
                    "multiplier": mult,
                }
            # else: 既无 rate 也无 fixed_per_lot → 跳过
        return out

    def estimate_commission(self, turnover: float, instrument_class: str = "SSE_STOCK") -> float:
        rate, minimum = self.get_rate(instrument_class)
        commission = round(turnover * rate, 2)
        return max(commission, minimum)

    def estimate_stamp_tax(
        self, turnover: float, side: str, instrument_class: str = "SSE_STOCK"
    ) -> float:
        """证券交易印花税 (CNY) —— 卖出单边, 现行 0.0005 (2023-08-28 减半)。

        **仅对股票/存托凭证征收**: 基金 (含 ETF/LOF)、债券、可转债免征,
        见 ``STAMP_TAX_EXEMPT_CLASSES`` 的法规依据。
        """
        sell_side = side.upper() in ("SELL", "2")
        if sell_side and instrument_class not in STAMP_TAX_EXEMPT_CLASSES:
            return round(turnover * _STAMP_TAX_RATE, 2)
        return 0.0

    def estimate_transfer_fee(
        self, turnover: float, market_id: str = "", instrument_class: str = ""
    ) -> float:
        """过户费 (CNY)。

        两个维度都是**成文口径**, 不是近似:

        - **市场维度**: 仅沪市 (``market_id="1"``) 另收。深市/北交所的过户费
          已包含在券商佣金内 (券商收费标准表: "深市A股/北交所A股 佣金中
          包含经手费、证管费和过户费"), 另收即**重复收费** ——
          见 ``docs/audit-archive/huaxin/ROUND1_AUDIT.md`` §243 与
          ``FINAL_ASSESSMENT.md`` F-15。**此条为设计决定, 不得改回全市场收取。**
        - **券种维度**: 仅股票收取; 场内基金 (ETF/LOF)、债券、可转债免收,
          见 ``TRANSFER_FEE_EXEMPT_CLASSES``。

        ``instrument_class`` 缺省 (空串) 时保持历史行为 —— 只按市场维度判定,
        让存量两参调用方不被破坏; 未知券种一律保守收费。
        """
        if market_id == "1" and instrument_class not in TRANSFER_FEE_EXEMPT_CLASSES:
            return round(turnover * _TRANSFER_FEE_RATE, 2)
        return 0.0

    def estimate_total(
        self,
        turnover: float,
        side: str,
        instrument_class: str = "SSE_STOCK",
        market_id: str = "",
    ) -> float:
        return round(
            self.estimate_commission(turnover, instrument_class)
            + self.estimate_stamp_tax(turnover, side, instrument_class)
            # 费率/税费口径全域专项 (2026-09-17): 过户费必须带券种 —— 旧实现只传
            # market_id, 使沪市 ETF/CB/BOND 被错收过户费。
            + self.estimate_transfer_fee(turnover, market_id, instrument_class),
            2,
        )

    def get_futures_min_per_lot(self, exchange_id: str = "") -> float:
        """返回某交易所的期货"最低费用"(元/手);未配置退 DEFAULT。§11 审计 P2-4。

        注意:优先使用 ``estimate_futures_commission`` 的品种级精确费率;本方法是交易所级兜底。
        """
        ex = (exchange_id or "").strip().upper()
        return self._futures_min_by_exchange.get(
            ex, self._futures_min_by_exchange.get("DEFAULT", DEFAULT_FUTURES_MIN_PER_LOT)
        )

    def estimate_futures_commission(
        self,
        qty: float,
        exchange_id: str = "",
        *,
        instrument_id: str = "",
        price: float = 0.0,
        offset_flag: str = "",
    ) -> float:
        """期货手续费(优先品种级精确费率→退交易所级固定值,CNY)。§11 P2-4 真机校准。

        费率来源优先级:
        1. ``ctp.commission.product_rules`` 品种级精确费率:
           - 比例费率(``rate``/``close_today_rate``):``qty × price × multiplier × rate``
           - 固定费率(``fixed_per_lot``/``close_today_fixed``):``qty × 元/手``
        2. ``ctp.commission.min_by_exchange`` 交易所级固定值(元/手,旧行为)。

        - 平今仓(``offset_flag="3"``):优先 ``close_today_*``,为 null 则沿用开仓费率;
        - 固定费率模式不依赖 ``price``(可为 0),直接 ``qty × fixed_per_lot``;
        - 品种未配置或数据非法 → 退交易所级固定值。
        - ``qty``≤0 / 非正数 → 0。

        CTP 侧禁止另算(authority_sources),失败不阻断成交(退 0.0)。
        """
        # ── 1. 品种级精确费率 ──
        product = self._extract_product_code(instrument_id) if instrument_id else ""
        rule = self._product_rules.get(product) if product else None
        if rule is not None:
            try:
                n = float(qty)
            except (TypeError, ValueError):
                return 0.0
            if not (n > 0.0):
                return 0.0
            is_ct = offset_flag == "3"  # 平今仓

            if "rate" in rule:
                # 比例费率模式(需要 price>0)
                if not (price > 0.0):
                    pass  # price 缺 → 退交易所级
                else:
                    r = (
                        rule["close_today_rate"]
                        if is_ct and rule["close_today_rate"] is not None
                        else rule["rate"]
                    )
                    turnover = n * price * rule["multiplier"]
                    return round(turnover * r, 2)
            elif "fixed_per_lot" in rule:
                # 固定费率模式(不依赖 price)
                f = (
                    rule.get("close_today_fixed")
                    if is_ct and rule.get("close_today_fixed") is not None
                    else rule["fixed_per_lot"]
                )
                return round(n * float(f), 2)  # type: ignore[arg-type]

        # ── 2. 退交易所级固定值(旧行为) ──
        try:
            n = float(qty)
        except (TypeError, ValueError):
            return 0.0
        if not (n > 0.0):
            return 0.0
        return round(n * self.get_futures_min_per_lot(exchange_id), 2)


get_commission_manager = threadsafe_lazy(lambda: CommissionManager())

__all__ = [
    "DEFAULT_BSE_RATE",
    "DEFAULT_COMMISSION_RATE",
    "DEFAULT_FUTURES_MIN_PER_LOT",
    "DEFAULT_MIN_COMMISSION",
    "DEFAULT_SSE_BOND_RATE",
    "DEFAULT_SSE_CB_RATE",
    "DEFAULT_STAMP_TAX_RATE",
    "DEFAULT_SZSE_BOND_RATE",
    "DEFAULT_SZSE_CB_RATE",
    "DEFAULT_TRANSFER_FEE_RATE",
    "STAMP_TAX_EXEMPT_CLASSES",
    "TRANSFER_FEE_EXEMPT_CLASSES",
    "CommissionManager",
    "get_commission_manager",
]
