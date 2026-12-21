"""国债逆回购自动化模块

支持沪深两市所有期限的逆回购品种：
  - 沪市：204001(GC001) ~ 204182(GC182)
  - 深市：131810(R-001) ~ 131811(R-002) ~ 131800(R-003) ~ 131801(R-004)
        ~ 131802(R-007) ~ 131803(R-014) ~ 131805(R-028) ~ 131806(R-091)
        ~ 131809(R-182)

核心功能：
  - 自动选择年化收益率最高的品种（同期限选高息）
  - 自动计算可借出金额（可用资金 - 保留金额）
  - 盘尾自动下单（14:50 触发，避免资金闲置）
  - 收益计算（年化收益率 × 金额 × 天数 / 365）

使用方式：
  from my_trader_pkg.execution.reverse_repo import ReverseRepoManager
  manager = ReverseRepoManager(execution_client=client)
  await manager.auto_invest(reserve_amount=10000)
"""

from __future__ import annotations

import asyncio
import logging
import math
from datetime import datetime
from datetime import time as dt_time
from decimal import ROUND_DOWN, Decimal
from typing import Any

from my_trader_pkg.common.tz_utils import _CN_TZ
from my_trader_pkg.market.trading_session import is_trading_day_strict

logger = logging.getLogger("hx.reverse_repo")

# ---------------------------------------------------------------------------
# 逆回购品种映射
# ---------------------------------------------------------------------------
# key = 期限天数, value = {"SH": 沪市代码, "SZ": 深市代码}
# 沪市代码规则：204 + 三位天数（001/002/003/004/007/014/028/091/182）
# 深市代码规则：1318 + 两位尾号（10/11/00/01/02/03/05/06/09）
REPO_INSTRUMENTS: dict[int, dict[str, str]] = {
    1: {"SH": "204001", "SZ": "131810"},  # GC001 / R-001
    2: {"SH": "204002", "SZ": "131811"},  # GC002 / R-002
    3: {"SH": "204003", "SZ": "131800"},  # GC003 / R-003
    4: {"SH": "204004", "SZ": "131801"},  # GC004 / R-004
    7: {"SH": "204007", "SZ": "131802"},  # GC007 / R-007
    14: {"SH": "204014", "SZ": "131803"},  # GC014 / R-014
    28: {"SH": "204028", "SZ": "131805"},  # GC028 / R-028
    91: {"SH": "204091", "SZ": "131806"},  # GC091 / R-091
    182: {"SH": "204182", "SZ": "131809"},  # GC182 / R-182
}

# BUG-04 (R8 G4 裁决修复 2026-09-08): 委托单位口径修正为「张」(1 张 = 100 元面值)。
# 旧注释/常量为 2022-05-16 新规前的沪 1000"手"(10 万)/深 100"手"(1 万) 双档, 已过时。
# 现行规则(债券通用质押式回购, 沪深统一): 最小申报 10 张(1000 元)起, 以 10 张整数倍
# 递增; 每笔申报不超过 1 万手 = 100000 张; 申报价格最小变动单位 0.005。
_MIN_UNIT: int = 10  # 最小申报/递增单位(张)
_MAX_PER_ORDER: int = 100_000  # 每笔上限(张) = 1 万手
_PRICE_TICK: float = 0.005  # 申报价格(年化利率)最小变动单位

# 交易时间窗口（C23, 2026-09-15: A 股午休 11:30-13:00 不接受申报,
# 单窗口 [09:30, 14:50] 会放行午休时段 —— 拆为上午/下午两窗）
_TRADING_START: dt_time = dt_time(9, 30)
_MORNING_END: dt_time = dt_time(11, 30)
_AFTERNOON_START: dt_time = dt_time(13, 0)
_TRADING_END: dt_time = dt_time(14, 50)

# 逆回购方向：融出资金 = 卖出逆回购（把钱借出去）
_REPO_SIDE: str = "SELL"


from my_trader_pkg.errors import ReverseRepoError as _ProjectReverseRepoError
from my_trader_pkg.errors import create_adapter_error_bridge

ReverseRepoError = create_adapter_error_bridge(
    "ReverseRepoError",
    _ProjectReverseRepoError,
)


class ReverseRepoManager:
    """国债逆回购自动化管理器.

    自动扫描沪深两市所有期限的逆回购品种，选择年化收益率最高的
    品种下单，实现盘尾闲置资金自动理财.

    Parameters
    ----------
    execution_client : object
        交易执行客户端，需提供 ``submit_limit_order`` 方法：
        ``async def submit_limit_order(symbol, side, quantity, price) -> dict``
    reserve_amount : float
        保留金额（CNY），下单前从可用资金中扣除.默认 10000 元.
    get_quote_cb : callable, optional
        行情查询回调，签名：
        ``def get_quote_cb(instrument_id: str) -> dict | None``
        返回字典需包含 ``"bid_price_1"`` 或 ``"last_price"`` 字段.
        若不提供，则使用 execution_client 上的 ``get_quote`` 方法（如有）.
    get_available_fund_cb : callable, optional
        可用资金查询回调，签名：
        ``async def get_available_fund_cb() -> float``
        返回可用资金（CNY）.若不提供，则使用 execution_client 上的
        ``query_available_fund`` 方法（如有）.
    """

    def __init__(
        self,
        execution_client: Any,
        reserve_amount: float = 10000.0,
        get_quote_cb: Any | None = None,
        get_available_fund_cb: Any | None = None,
    ) -> None:
        if execution_client is None:
            raise ReverseRepoError("execution_client 不能为 None")
        self._client = execution_client
        self._reserve_amount = float(reserve_amount)
        self._get_quote_cb = get_quote_cb
        self._get_available_fund_cb = get_available_fund_cb

        logger.info(
            "ReverseRepoManager 已就绪 | reserve_amount=%.2f",
            self._reserve_amount,
        )

    # ------------------------------------------------------------------
    # 公共接口
    # ------------------------------------------------------------------

    async def auto_invest(self, reserve_amount: float | None = None) -> dict[str, Any]:
        """自动逆回购：扫描全品种 → 选最优 → 下单.

        流程：
          1. 检查是否在交易时间内
          2. 查询可用资金并扣除保留金额
          3. 扫描所有期限品种的年化收益率
          4. 选择收益率最高的品种
          5. 按最小委托单位取整后下单

        Parameters
        ----------
        reserve_amount : float, optional
            本次覆盖保留金额.为 None 时使用构造时的默认值.

        Returns
        -------
        dict
            结果字典，包含 success / instrument_id / rate / amount /
            expected_yield / error 等字段.
        """
        reserve = reserve_amount if reserve_amount is not None else self._reserve_amount

        # 1. 交易时间检查
        if not self._is_trading_hours():
            msg = "当前不在逆回购交易时间（09:30-14:50），跳过下单"
            logger.warning(msg)
            return {"success": False, "error": msg}

        # 2. 查询可用资金
        try:
            available = await self._get_available_fund()
        except Exception as e:
            msg = f"查询可用资金失败: {e}"
            logger.exception(msg)
            return {"success": False, "error": msg}

        # G4-6 (执行域审计 2026-09-15): 可用资金非有限值(NaN/Inf)显式拒绝 ——
        # NaN 与任何比较恒 False, 旧实现会静默穿过金额检查并在 _round_amount
        # 的 int(NaN) 处裸崩(异常形态掩盖真因, 且已白耗 18 次行情扫描 RPC)。
        if not math.isfinite(available):
            msg = f"可用资金非有限数值({available}), 拒绝逆回购自动下单"
            logger.error(msg)
            return {"success": False, "error": msg, "available": available, "reserve": reserve}

        invest_amount = available - reserve
        if invest_amount <= 0:
            msg = f"可用资金 {available:.2f} 扣除保留金额 {reserve:.2f} 后无余额可借出，跳过下单"
            logger.info(msg)
            return {"success": False, "error": msg, "available": available, "reserve": reserve}

        # 3. 扫描最优品种
        try:
            best_instrument, best_rate, best_term = await self.get_best_rate()
        except Exception as e:
            msg = f"扫描逆回购利率失败: {e}"
            logger.exception(msg)
            return {"success": False, "error": msg}

        if best_instrument is None or best_rate <= 0:
            msg = "所有逆回购品种利率均 <= 0，跳过下单"
            logger.warning(msg)
            return {"success": False, "error": msg}

        # 4. 金额取整
        rounded_amount = self._round_amount(invest_amount, best_instrument)
        if rounded_amount <= 0:
            msg = (
                f"可借出金额 {invest_amount:.2f} 取整后为 0"
                f"（{best_instrument} 最小委托单位不足），跳过下单"
            )
            logger.warning(msg)
            return {
                "success": False,
                "error": msg,
                "available": available,
                "reserve": reserve,
                "best_instrument": best_instrument,
                "best_rate": best_rate,
            }

        # 5. 下单
        try:
            result = await self.submit_repo_order(
                instrument_id=best_instrument,
                amount=rounded_amount,
                price=best_rate,
            )
        except Exception as e:
            msg = f"逆回购下单失败: {e}"
            logger.exception(msg)
            return {"success": False, "error": msg}

        # B11/B12 (2026-09-15): 统一下单结果判定 ——
        # - B11: submit_repo_order 可能返回非 dict(None/字符串等契约外形态), 旧实现
        #   ``result.get(...)`` 直接 AttributeError 崩掉整个 auto_invest;
        # - B12: dict 缺 success 键旧默认判成功(fail-open), 收紧为缺键/falsy 判失败
        #   (algo_executor B-16 先例同口径; 生产便捷面 submit_limit_order success
        #   恒带键, 无兼容风险)。资金路径宁可判失败人工复核, 不做假绿。
        submit_ok = bool(result.get("success", False)) if isinstance(result, dict) else False

        # 6. 计算预期收益
        expected_yield = self.calc_yield(best_rate, rounded_amount, best_term)

        logger.info(
            "逆回购下单完成 | instrument=%s rate=%.3f amount=%d expected_yield=%.2f term=%d天 success=%s",
            best_instrument,
            best_rate,
            rounded_amount,
            expected_yield,
            best_term,
            submit_ok,
        )

        return {
            # 执行域审计 G4-7 与本项同型, 按撞车判定取 master 版(B11/B12 覆盖 G4-7)。
            "success": submit_ok,
            "instrument_id": best_instrument,
            "rate": best_rate,
            "amount": rounded_amount,
            "term_days": best_term,
            "expected_yield": expected_yield,
            "order_result": result,
        }

    async def get_best_rate(
        self,
        term: int | None = None,
    ) -> tuple[str | None, float, int]:
        """扫描所有期限品种，返回年化收益率最高的品种.

        对每个期限，同时查询沪市和深市品种的利率，取较高者.
        若指定 term，则仅扫描该期限.

        Parameters
        ----------
        term : int, optional
            指定期限天数.为 None 时扫描所有期限.

        Returns
        -------
        (instrument_id, rate, term_days)
            instrument_id: 最优品种代码（如 "204001.SH"），无可用品种时为 None
            rate: 年化收益率（%），无可用品种时为 0.0
            term_days: 期限天数
        """
        terms_to_scan = [term] if term is not None else list(REPO_INSTRUMENTS.keys())
        best_instrument: str | None = None
        best_rate: float = 0.0
        best_term: int = 0

        for t in terms_to_scan:
            instruments = REPO_INSTRUMENTS.get(t)
            if instruments is None:
                logger.debug("期限 %d 天无对应品种，跳过", t)
                continue

            for market, code in instruments.items():
                suffix = "SH" if market == "SH" else "SZ"
                instrument_id = f"{code}.{suffix}"
                try:
                    rate = await self._get_repo_rate(instrument_id)
                except Exception as e:
                    logger.debug("查询 %s 利率失败: %s", instrument_id, e)
                    continue

                if rate is not None and rate > best_rate:
                    best_rate = rate
                    best_instrument = instrument_id
                    best_term = t
                    logger.debug(
                        "更新最优品种: %s rate=%.3f term=%d天",
                        instrument_id,
                        rate,
                        t,
                    )

        if best_instrument is None:
            logger.warning("未找到任何有有效利率的逆回购品种")

        return (best_instrument, best_rate, best_term)

    async def submit_repo_order(
        self,
        instrument_id: str,
        amount: int,
        price: float,
    ) -> dict[str, Any]:
        """提交逆回购订单.

        逆回购操作 = 融出资金 = 以利率价格卖出逆回购品种.

        Parameters
        ----------
        instrument_id : str
            品种代码，格式 "204001.SH" 或 "131810.SZ".
        amount : int
            委托数量（张, 1 张 = 100 元面值），已按 10 张整数倍取整(BUG-04).
        price : float
            委托价格（年化收益率 %），已按 0.005 最小变动单位取整.

        Returns
        -------
        dict
            下单结果，来自 execution_client.submit_limit_order.
        """
        if amount <= 0:
            raise ReverseRepoError(f"委托数量必须 > 0，收到 {amount}")
        if amount % _MIN_UNIT != 0 or amount > _MAX_PER_ORDER:
            raise ReverseRepoError(
                f"委托数量须为 {_MIN_UNIT} 张整数倍且不超过 {_MAX_PER_ORDER} 张(1 万手), 收到 {amount}"
            )
        if price <= 0:
            raise ReverseRepoError(f"委托价格（利率）必须 > 0，收到 {price}")
        # BUG-04: 申报价格按 0.005 最小变动单位向下取整(防柜台拒单)。
        # 24h 审计 20260908 午间轮: float 除-乘-取整在二进制下越界 —— 实测
        # 2.505/0.005 = 500.999..., floor 得 2.500 (合法档位被多压一档,
        # 1.005 同理压到 1.0); 改 Decimal 精确整除向下取整。注意 quantize(0.005)
        # 只是 3 位小数对齐并非 0.005 倍数取整, 不可用。
        price = float(
            (Decimal(str(price)) / Decimal("0.005")).to_integral_value(rounding=ROUND_DOWN)
            * Decimal("0.005")
        )
        if price <= 0:
            raise ReverseRepoError(f"委托价格低于最小变动单位 {_PRICE_TICK}, 收到 {price}")

        logger.info(
            "提交逆回购订单 | instrument=%s side=%s amount=%d price=%.3f",
            instrument_id,
            _REPO_SIDE,
            amount,
            price,
        )

        try:
            result = self._client.submit_limit_order(
                symbol=instrument_id,
                side=_REPO_SIDE,
                quantity=amount,
                price=price,
            )
            if asyncio.iscoroutine(result):
                result = await result
        except Exception as e:
            raise ReverseRepoError(
                f"逆回购下单异常: instrument={instrument_id} amount={amount} price={price}: {e}"
            ) from e

        # B12 (2026-09-15): 缺 success 键的 dict 不得默认判成功 —— 记 error 级日志
        # 留痕(调用方 auto_invest 已按同口径统一判失败)。
        if isinstance(result, dict) and not result.get("success", False):
            error_msg = result.get("error", "未知错误")
            logger.error(
                "逆回购下单被拒 | instrument=%s error=%s",
                instrument_id,
                error_msg,
            )

        return result

    @staticmethod
    def calc_yield(rate: float, amount: int, days: int) -> float:
        """计算逆回购预期收益.

        公式：收益 = 年化收益率 / 100 × 金额 × 天数 / 365

        其中金额 = amount × 100（每张 = 100 元面值, BUG-04 张口径）.

        Parameters
        ----------
        rate : float
            年化收益率（%），如 2.5 表示 2.5%.
        amount : int
            委托数量（张, 1 张 = 100 元面值）.
        days : int
            期限天数.

        Returns
        -------
        float
            预期收益（CNY）.
        """
        if rate <= 0 or amount <= 0 or days <= 0:
            return 0.0
        principal = float(amount) * 100.0  # 每张 100 元面值
        return rate / 100.0 * principal * float(days) / 365.0

    # ------------------------------------------------------------------
    # 内部方法
    # ------------------------------------------------------------------

    def _is_trading_hours(self) -> bool:
        """检查当前是否在 A 股逆回购交易时间内.

        使用 Asia/Shanghai 时区，避免服务器时区漂移.

        - OLD (2026-09-15): 旧实现只查时段不查交易日, 周末/节假日窗口内照样放行
          下单; 现接入仓内交易日权威 ``trading_session.is_trading_day_strict``
          (XSHG 日历, 与 after_hours_trading 同款先例; strict 版日历不可用时
          fail-closed 返回 False, 逆回购为实盘资金路径宁可错杀)。
        - C23 (2026-09-15): 午休 11:30-13:00 不接受申报, 窗口拆两段判定。
        """
        now = datetime.now(_CN_TZ)
        current_time = now.time()
        in_morning = _TRADING_START <= current_time <= _MORNING_END
        in_afternoon = _AFTERNOON_START <= current_time <= _TRADING_END
        if not (in_morning or in_afternoon):
            return False
        return is_trading_day_strict(now)

    def _round_amount(self, amount: float, instrument_id: str) -> int:
        """将金额按最小委托单位取整为张数（BUG-04 张口径）.

        沪深统一：10 张（1000 元）起，10 张整数倍，每笔上限 1 万手（100000 张）.
        向下取整，确保不超过可用资金.

        Parameters
        ----------
        amount : float
            可投资金额（CNY）.
        instrument_id : str
            品种代码，格式 "204001.SH" 或 "131810.SZ".

        Returns
        -------
        int
            取整后的委托数量（张, 1 张 = 100 元面值）.
        """
        if amount <= 0:
            return 0

        # BUG-04: 金额 → 张数(每张 100 元面值), 沪深统一 10 张起/10 张整数倍, 上限 1 万手。
        lots = int(amount / 100.0)
        lots = (lots // _MIN_UNIT) * _MIN_UNIT
        return min(lots, _MAX_PER_ORDER)

    async def _get_repo_rate(self, instrument_id: str) -> float | None:
        """查询指定品种的当前年化收益率.

        优先使用 bid_price_1（买一价 = 借入方报价 = 我们能拿到的利率），
        回退到 last_price.

        Parameters
        ----------
        instrument_id : str
            品种代码，格式 "204001.SH".

        Returns
        -------
        float | None
            年化收益率（%）.查询失败或无效值返回 None.
        """
        quote = await self._get_quote(instrument_id)
        if quote is None:
            return None

        # 逆回购行情：bid_price = 借入方愿意支付的利率
        rate = quote.get("bid_price_1")
        if rate is None:
            rate = quote.get("last_price")
        if rate is None:
            return None

        try:
            rate_float = float(rate)
        except (TypeError, ValueError):
            return None

        if not math.isfinite(rate_float) or rate_float <= 0:
            return None

        return rate_float

    async def _get_quote(self, instrument_id: str) -> dict[str, Any] | None:
        """获取行情数据.

        优先使用注入的 get_quote_cb，回退到 execution_client.get_quote.
        """
        if self._get_quote_cb is not None:
            try:
                result = self._get_quote_cb(instrument_id)
                if asyncio.iscoroutine(result):
                    result = await result
                return result
            except Exception as e:
                logger.debug("get_quote_cb(%s) 失败: %s", instrument_id, e)
                return None

        # 回退到 execution_client 上的方法
        get_quote = getattr(self._client, "get_quote", None)
        if get_quote is not None:
            try:
                result = get_quote(instrument_id)
                if asyncio.iscoroutine(result):
                    result = await result
                return result
            except Exception as e:
                logger.debug("execution_client.get_quote(%s) 失败: %s", instrument_id, e)
                return None

        return None

    async def _get_available_fund(self) -> float:
        """查询可用资金.

        优先使用注入的 get_available_fund_cb，其次
        execution_client.query_available_fund，最后回退到
        FundQueryProvider（adapters.common.fund_query）.
        """
        if self._get_available_fund_cb is not None:
            result = self._get_available_fund_cb()
            if asyncio.iscoroutine(result):
                result = await result
            return float(result)

        query_fn = getattr(self._client, "query_available_fund", None)
        if query_fn is not None:
            result = query_fn()
            if asyncio.iscoroutine(result):
                result = await result
            return float(result)

        try:
            from my_trader_pkg.adapters.common.fund_query import get_fund_query_provider

            provider = get_fund_query_provider()
            if provider.is_available:
                return provider.query_available_fund()
        except ImportError:
            logger.debug("FundQueryProvider 导入失败，退回异常: %r", self._client, exc_info=True)
            pass
        except Exception as e:
            logger.warning("FundQueryProvider.query_available_fund 失败: %s", e)

        raise ReverseRepoError(
            "无法查询可用资金：未提供 get_available_fund_cb，"
            "且 execution_client 没有 query_available_fund 方法"
        )
