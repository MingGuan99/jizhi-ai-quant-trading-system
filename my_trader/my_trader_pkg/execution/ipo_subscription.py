"""新股申购自动化模块

支持 A 股新股/新债申购：
  - 自动检测可申购的新股（通过行情接口或公告）
  - 自动计算申购额度（基于持仓市值）
  - 一键顶格申购
  - 申购结果查询

申购规则：
  - 沪市：每1万元市值=1个申购单位，每单位1000股
  - 深市：每5000元市值=1个申购单位，每单位500股
  - 科创板：每5000元市值=1个申购单位，每单位500股
  - 顶格申购=申购数量=额度上限

使用方式：
  from my_trader_pkg.execution.ipo_subscription import IPOSubscriptionManager
  manager = IPOSubscriptionManager(execution_client=client)
  await manager.subscribe_all()
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from my_trader_pkg.common.tz_utils import now_cn


logger = logging.getLogger("hx.ipo_subscription")

# ---------------------------------------------------------------------------
# 申购额度常量
# ---------------------------------------------------------------------------
# 沪市主板：每 1 万元市值 = 1 个申购单位，每单位 1000 股
_SH_VALUE_PER_UNIT: float = 10_000.0
_SH_SHARES_PER_UNIT: int = 1000

# 深市：每 5000 元市值 = 1 个申购单位，每单位 500 股
_SZ_VALUE_PER_UNIT: float = 5_000.0
_SZ_SHARES_PER_UNIT: int = 500

# 科创板（688xxx.SH）：每 5000 元市值 = 1 个申购单位，每单位 500 股
_KCB_VALUE_PER_UNIT: float = 5_000.0
_KCB_SHARES_PER_UNIT: int = 500

# 科创板代码前缀
_KCB_PREFIX: str = "688"

# 新债申购单位兜底（张）—— 仅在官方 minPurchaseNum 缺失时使用
# （官方样例 {'754810.SH': {..., 'minPurchaseNum': 10}}；见 docs/xttrader.md）
_BOND_DEFAULT_UNIT: int = 10

# 申购方向
_SUBSCRIBE_SIDE: str = "BUY"
# 官方备注(xttrader.md query_new_purchase_limit): 债券申购额度**固定 10000 张**,
# 不走股票市值额度 —— 股票额度接口对债券无意义(盲审 B3)。
_BOND_FIXED_QUOTA: int = 10_000

# 申购价格类型：新股申购使用限价单，价格 = 发行价
_SUBSCRIBE_PRICE_TYPE: str = "LIMIT"


from my_trader_pkg.errors import IPOSubscriptionError as _ProjectIPOSubscriptionError
from my_trader_pkg.errors import create_adapter_error_bridge

IPOSubscriptionError = create_adapter_error_bridge(
    "IPOSubscriptionError",
    _ProjectIPOSubscriptionError,
)


class IPOInfo:
    """新股基本信息.

    Parameters
    ----------
    instrument_id : str
        证券代码，格式 "600000.SH" 或 "301001.SZ".
    name : str
        证券名称.
    issue_price : float
        发行价（CNY）.
    market : str
        市场："SH" 或 "SZ".
    is_kcb : bool
        是否科创板.
    max_subscribe_qty : int
        申购上限（股）.
    subscribe_date : str
        申购日期，格式 "YYYY-MM-DD".
    """

    def __init__(
        self,
        instrument_id: str,
        name: str,
        issue_price: float,
        market: str,
        is_kcb: bool,
        max_subscribe_qty: int,
        subscribe_date: str,
        is_bond: bool = False,
        min_subscribe_qty: int = 0,
    ) -> None:
        self.instrument_id = instrument_id
        self.name = name
        self.issue_price = issue_price
        self.market = market
        self.is_kcb = is_kcb
        self.max_subscribe_qty = max_subscribe_qty
        self.subscribe_date = subscribe_date
        # BUG-05: 官方 query_ipo_data 兼容 —— 债券(新债)申购单位为「张」,
        # 与股票 500/1000 股单位不同; min_subscribe_qty 即官方 minPurchaseNum。
        self.is_bond = is_bond
        self.min_subscribe_qty = min_subscribe_qty

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument_id": self.instrument_id,
            "name": self.name,
            "issue_price": self.issue_price,
            "market": self.market,
            "is_kcb": self.is_kcb,
            "max_subscribe_qty": self.max_subscribe_qty,
            "subscribe_date": self.subscribe_date,
            "is_bond": self.is_bond,
            "min_subscribe_qty": self.min_subscribe_qty,
        }


class IPOSubscriptionManager:
    """新股申购自动化管理器.

    自动检测可申购的新股，计算持仓市值对应的申购额度，
    并一键顶格申购所有可申购品种.

    Parameters
    ----------
    execution_client : object
        交易执行客户端，需提供 ``submit_limit_order`` 方法：
        ``async def submit_limit_order(symbol, side, quantity, price) -> dict``
    data_client : object, optional
        行情数据客户端，用于获取可申购新股列表.
        需提供 ``query_ipo_list`` 或类似方法.
        若不提供，则需通过 ``set_ipo_list`` 手动注入.
    get_position_value_cb : callable, optional
        持仓市值查询回调，签名：
        ``async def get_position_value_cb(market: str) -> float``
        返回指定市场的持仓市值（CNY）.
        若不提供，则使用 execution_client 上的 ``query_position_value`` 方法.
    """

    def __init__(
        self,
        execution_client: Any,
        data_client: Any | None = None,
        get_position_value_cb: Any | None = None,
        quota_query_cb: Any | None = None,
    ) -> None:
        if execution_client is None:
            raise IPOSubscriptionError("execution_client 不能为 None")
        self._client = execution_client
        self._data_client = data_client
        self._get_position_value_cb = get_position_value_cb
        # BUG-05 (R8 G4 裁决修复 2026-09-08): 柜台额度查询回调。
        # 约定返回 {SH/SZ/KCB: 可申购股数}(xtquant query_new_purchase_limit 形态),
        # 柜台值含 T-2 日前 20 交易日日均市值与多账户合并认定, 为唯一权威;
        # 未注入时回退本地自算(**估算**, 口径=当前持仓市值, 与 T-2 均值规则有偏差)。
        self._quota_query_cb = quota_query_cb
        self._ipo_list: list[IPOInfo] = []
        # C25 (2026-09-15): 当日已成功申购品种集合(实例内去重) —— subscribe_all 同日
        # 重复调用对同一品种不再重复发单; 跨日自动清空。实例级去重(重启不跨),
        # 柜台/交易所仍有最终重复申购校验兜底。
        self._subscribed_instruments: set[str] = set()
        self._subscribed_on_date: str = ""

        logger.info("IPOSubscriptionManager 已就绪")

    # ------------------------------------------------------------------
    # 公共接口
    # ------------------------------------------------------------------

    async def get_available_ipos(self) -> list[IPOInfo]:
        """获取当前可申购的新股列表.

        优先使用 data_client 的 ``query_ipo_list`` 方法获取；
        若无 data_client，则返回上次通过 ``set_ipo_list`` 注入的列表.

        注意：此方法为占位实现，实际生产环境需对接交易所公告
        或券商 IPO 数据接口，以获取实时的可申购新股信息.

        Returns
        -------
        list[IPOInfo]
            当前可申购的新股列表.
        """
        if self._data_client is not None:
            query_fn = getattr(self._data_client, "query_ipo_list", None)
            if query_fn is not None:
                try:
                    result = query_fn()
                    if asyncio.iscoroutine(result):
                        result = await result
                    if isinstance(result, list):
                        # B3 (2026-09-15): 逐条解析, 单条失败(缺字段/类型错)只跳过该条
                        # 并告警 —— 旧实现列表推导任一条抛 ValueError 即整批丢弃,
                        # get_available_ipos 静默返回陈旧 _ipo_list 遮蔽最新列表。
                        parsed: list[IPOInfo] = []
                        for item in result:
                            if isinstance(item, IPOInfo):
                                parsed.append(item)
                                continue
                            try:
                                parsed.append(self._parse_ipo_dict(item))
                            except Exception as e:
                                logger.warning(
                                    "IPO 列表条目解析失败(跳过该条, 保留其余): %r: %s",
                                    item,
                                    e,
                                )
                        self._ipo_list = parsed
                except Exception as e:
                    logger.warning("从 data_client 获取 IPO 列表失败: %s", e)

        return list(self._ipo_list)

    def set_ipo_list(self, ipos: list[IPOInfo | dict[str, Any]]) -> None:
        """手动设置可申购新股列表.

        当 data_client 不可用或需要手动控制申购范围时使用.

        Parameters
        ----------
        ipos : list[IPOInfo | dict]
            新股列表，支持 IPOInfo 对象或字典（需包含
            instrument_id / name / issue_price / market / is_kcb /
            max_subscribe_qty / subscribe_date 字段）.
        """
        self._ipo_list = [
            item if isinstance(item, IPOInfo) else self._parse_ipo_dict(item) for item in ipos
        ]
        logger.info("手动设置 IPO 列表，共 %d 只", len(self._ipo_list))

    async def get_subscription_quota(self, market: str = "SH") -> dict[str, Any]:
        """计算指定市场的申购额度.

        根据持仓市值和申购规则计算可申购单位数和对应股数.

        Parameters
        ----------
        market : str
            市场："SH"（沪市）、"SZ"（深市）或 "KCB"（科创板）.
            注意：科创板市值计算仍使用沪市市值.

        Returns
        -------
        dict
            包含 market / position_value / units / shares / error 字段.
        """
        market_upper = market.upper()
        if market_upper not in ("SH", "SZ", "KCB"):
            return {
                "market": market_upper,
                "position_value": 0.0,
                "units": 0,
                "shares": 0,
                "error": f"不支持的市场: {market_upper}",
            }

        # BUG-05: 柜台额度优先(唯一权威) —— xtquant query_new_purchase_limit 形态。
        if self._quota_query_cb is not None:
            try:
                raw = self._quota_query_cb()
                if asyncio.iscoroutine(raw):
                    raw = await raw
                if isinstance(raw, dict) and market_upper in raw:
                    shares = int(raw[market_upper] or 0)
                    logger.info("%s 申购额度(柜台权威) | shares=%d", market_upper, shares)
                    return {
                        "market": market_upper,
                        "position_value": 0.0,
                        "units": 0,
                        "shares": shares,
                        "error": None,
                        "source": "counter",
                    }
                logger.warning("柜台额度查询返回缺 %s 键: %r, 回退本地估算", market_upper, raw)
            except Exception as e:
                logger.warning("柜台额度查询失败(%s), 回退本地估算", e)

        try:
            # 科创板使用沪市市值
            query_market = "SH" if market_upper == "KCB" else market_upper
            position_value = await self._get_position_value(query_market)
        except Exception as e:
            msg = f"查询 {market_upper} 持仓市值失败: {e}"
            logger.exception(msg)
            return {
                "market": market_upper,
                "position_value": 0.0,
                "units": 0,
                "shares": 0,
                "error": msg,
            }

        if market_upper == "SH":
            units, shares = self._calc_sh_quota(position_value)
        elif market_upper == "SZ":
            units, shares = self._calc_sz_quota(position_value)
        else:  # KCB
            units, shares = self._calc_kcb_quota(position_value)

        logger.info(
            "%s 申购额度 | 市值=%.2f 单位数=%d 股数=%d",
            market_upper,
            position_value,
            units,
            shares,
        )

        # BUG-05: 本地自算仅为估算 —— 未反映 T-2 日前 20 交易日日均市值与
        # 多账户合并认定, 实际额度以柜台每日公布为准。
        return {
            "market": market_upper,
            "position_value": position_value,
            "units": units,
            "shares": shares,
            "error": None,
            "source": "estimated",
            "warning": "估算口径=当前持仓市值, 与 T-2 前 20 交易日日均规则有偏差, 以柜台公布为准",
        }

    async def subscribe(
        self,
        instrument_id: str,
        quantity: int | None = None,
    ) -> dict[str, Any]:
        """申购指定新股.

        Parameters
        ----------
        instrument_id : str
            证券代码，格式 "600000.SH" 或 "301001.SZ".
        quantity : int, optional
            申购数量（股）.为 None 时自动计算顶格申购数量.

        Returns
        -------
        dict
            申购结果，包含 success / instrument_id / quantity /
            issue_price / order_result / error 等字段.
        """
        # 查找 IPO 信息
        ipo = self._find_ipo(instrument_id)
        if ipo is None:
            msg = f"未找到 {instrument_id} 的申购信息，请先更新 IPO 列表"
            logger.warning(msg)
            return {"success": False, "instrument_id": instrument_id, "error": msg}

        today = now_cn().date().isoformat()
        self._roll_subscription_dedup(today)

        # C24 (2026-09-15): 校验申购日期 —— 非当日(过期或未开始)拒单, 防陈旧列表
        # 触发无效申购。subscribe_date 缺失(空串)时数据不完整仅放行(历史注入数据
        # 兼容), 柜台仍有最终校验兜底。
        if ipo.subscribe_date and ipo.subscribe_date != today:
            msg = (
                f"{instrument_id} 申购日 {ipo.subscribe_date} 非当日({today}), "
                f"已过期或未开始, 拒绝申购"
            )
            logger.warning(msg)
            return {"success": False, "instrument_id": instrument_id, "error": msg}

        # C25 (2026-09-15): 当日已成功申购的品种直接拒, 防同日重复调用(subscribe_all
        # 双击/定时任务叠加)对同一品种重复发单。
        if instrument_id in self._subscribed_instruments:
            msg = f"{instrument_id} 今日已发起过申购, 拒绝重复发单"
            logger.warning(msg)
            return {"success": False, "instrument_id": instrument_id, "error": msg}

        # 计算申购数量
        quota_source = "manual"
        if quantity is None and ipo.is_bond:
            # 盲审 B3: 债券(新债)额度固定 10000 张(官方), 不查股票市值额度 ——
            # 零市值用户打新债是常见形态, 不得因股票额度 0 拒单。
            quantity = min(ipo.max_subscribe_qty, _BOND_FIXED_QUOTA)
            quota_source = "bond_fixed"
        elif quantity is None:
            quota = await self.get_subscription_quota(
                market="KCB" if ipo.is_kcb else ipo.market,
            )
            if quota.get("error"):
                return {
                    "success": False,
                    "instrument_id": instrument_id,
                    "error": f"额度计算失败: {quota['error']}",
                }
            quantity = min(quota["shares"], ipo.max_subscribe_qty)
            if quantity <= 0:
                return {
                    "success": False,
                    "instrument_id": instrument_id,
                    "error": "申购额度为 0，无法申购",
                }
            quota_source = str(quota.get("source", "estimated"))

        # 确保不超过申购上限
        quantity = min(quantity, ipo.max_subscribe_qty)

        # 申购数量必须为申购单位的整数倍
        # BUG-05: 债券(新债)申购单位为「张」(官方 minPurchaseNum, 通常 10 张),
        # 与股票 500/1000 股单位不同, 分流取整。
        # M1 (单位契约审计 2026-09-17): 单位一律**优先取官方 minPurchaseNum**
        # （query_ipo_data 字段），仅在缺字段时回落本地常量 —— 常量+is_kcb(只认
        # 688) 会按代码前缀猜错：科创板申购码为 787xxx/788xxx，官方
        # minPurchaseNum=500 却被判成沪主板 1000，`quantity=500` 取整成 0 直接
        # 拒单（与本轮 M1 同型同症状）。官方样例 {'301208.SZ': {...,
        # 'minPurchaseNum': 500}} 亦印证该字段即申购单位。
        if ipo.min_subscribe_qty > 0:
            unit = ipo.min_subscribe_qty
        elif ipo.is_bond:
            unit = _BOND_DEFAULT_UNIT  # 10 张（官方缺字段时的兜底）
        elif ipo.is_kcb or ipo.market == "SZ":  # 双分支含单位注释(500/1000),保留显式分支
            unit = _SZ_SHARES_PER_UNIT  # 500
        else:
            unit = _SH_SHARES_PER_UNIT  # 1000
        quantity = (quantity // unit) * unit
        if quantity <= 0:
            unit_desc = f"{unit}张" if ipo.is_bond else f"{unit}股"
            return {
                "success": False,
                "instrument_id": instrument_id,
                "error": f"申购数量取整后为 0（单位={unit_desc}）",
            }

        # 提交申购订单
        logger.info(
            "申购新股 | instrument=%s name=%s quantity=%d issue_price=%.2f",
            instrument_id,
            ipo.name,
            quantity,
            ipo.issue_price,
        )

        try:
            result = self._client.submit_limit_order(
                symbol=instrument_id,
                side=_SUBSCRIBE_SIDE,
                quantity=quantity,
                price=ipo.issue_price,
                # G4-2 (执行域审计 2026-09-15): 申购标的未上市、无买一卖一行情,
                # 显式豁免 Gate2 缺行情 fail-close（申购价=发行价不可议价）。
                allow_no_quote=True,
                # M1 (单位契约审计 2026-09-16): 把上面按官方 minPurchaseNum
                # 算出的申购单位交给整手守卫 —— 申购码族不在交易代码段内
                # （官方样例 754810.SH 沪发债=10 张、301208.SZ 深新股与股票同码
                # =500），守卫按前缀猜必然误拒 10/330 张等合法申购量。
                lot_unit=unit,
            )
            if asyncio.iscoroutine(result):
                result = await result
        except Exception as e:
            msg = f"申购下单异常: {e}"
            logger.exception(msg)
            return {
                "success": False,
                "instrument_id": instrument_id,
                "quantity": quantity,
                "error": msg,
            }

        # B2 (2026-09-15): dict 缺 success 键旧默认判成功(fail-open) —— 收紧为
        # 缺键/falsy 判失败(algo_executor B-16 先例同口径; 生产便捷面
        # submit_limit_order success 恒带键, 无兼容风险); 非 dict 返回同判失败。
        # 注: 执行域审计 G4-7 与本项同型, 按撞车判定取 master 版(避免双实现)。
        success = isinstance(result, dict) and bool(result.get("success", False))
        if not success:
            error_msg = result.get("error", "未知错误") if isinstance(result, dict) else "下单失败"
            logger.error("申购被拒 | instrument=%s error=%s", instrument_id, error_msg)
        else:
            # C25: 仅在柜台确认成功后登记当日已申购, 失败可重试
            self._subscribed_instruments.add(instrument_id)

        out = {
            "success": success,
            "instrument_id": instrument_id,
            "name": ipo.name,
            "quantity": quantity,
            "issue_price": ipo.issue_price,
            "order_result": result,
            "quota_source": quota_source,
        }
        if quota_source == "estimated":
            out["warning"] = "额度为本地估算(当前市值口径), 以柜台公布为准"
        return out

    async def subscribe_all(self) -> list[dict[str, Any]]:
        """一键顶格申购所有可申购新股.

        流程：
          1. 获取可申购新股列表
          2. 对每只新股计算顶格申购数量
          3. 逐一提交申购订单

        Returns
        -------
        list[dict]
            每只新股的申购结果列表.
        """
        ipos = await self.get_available_ipos()
        if not ipos:
            logger.info("当前无可申购新股")
            return []

        logger.info("开始批量申购，共 %d 只新股", len(ipos))
        results: list[dict[str, Any]] = []

        for ipo in ipos:
            try:
                result = await self.subscribe(ipo.instrument_id, quantity=None)
                results.append(result)
            except Exception as e:
                logger.exception(
                    "申购 %s 异常: %s",
                    ipo.instrument_id,
                    e,
                )
                results.append(
                    {
                        "success": False,
                        "instrument_id": ipo.instrument_id,
                        "error": str(e),
                    }
                )

        success_count = sum(1 for r in results if r.get("success"))
        logger.info(
            "批量申购完成 | 总计=%d 成功=%d 失败=%d",
            len(results),
            success_count,
            len(results) - success_count,
        )

        return results

    async def query_results(self) -> list[dict[str, Any]]:
        """查询申购结果.

        通过 execution_client 的 ``query_ipo_result`` 方法查询，
        或回退到 ``query_orders`` 过滤申购订单.

        注意：此方法为占位实现，实际需对接券商中签查询接口.

        Returns
        -------
        list[dict]
            申购结果列表.
        """
        # 优先使用专用查询方法
        query_fn = getattr(self._client, "query_ipo_result", None)
        if query_fn is not None:
            try:
                result = query_fn()
                if asyncio.iscoroutine(result):
                    result = await result
                if isinstance(result, list):
                    return result
            except Exception as e:
                logger.warning("查询申购结果失败: %s", e)

        # 回退到通用订单查询
        query_orders_fn = getattr(self._client, "query_orders", None)
        if query_orders_fn is not None:
            try:
                result = query_orders_fn()
                if asyncio.iscoroutine(result):
                    result = await result
                if isinstance(result, list):
                    # 过滤出申购订单（BUY + IPO 品种）
                    ipo_ids = {ipo.instrument_id for ipo in self._ipo_list}
                    return [
                        order
                        for order in result
                        if isinstance(order, dict)
                        and order.get("symbol") in ipo_ids
                        and order.get("side", "").upper() == "BUY"
                    ]
            except Exception as e:
                logger.warning("回退查询订单失败: %s", e)

        logger.warning("无法查询申购结果：execution_client 无可用查询方法")
        return []

    # ------------------------------------------------------------------
    # 额度计算
    # ------------------------------------------------------------------

    @staticmethod
    def _calc_sh_quota(position_value: float) -> tuple[int, int]:
        """沪市额度计算.

        规则：每 1 万元市值 = 1 个申购单位，每单位 1000 股.
        不足 1 万元的部分不计.

        Parameters
        ----------
        position_value : float
            沪市持仓市值（CNY）.

        Returns
        -------
        (units, shares)
            units: 申购单位数
            shares: 对应股数
        """
        if position_value < _SH_VALUE_PER_UNIT:
            return (0, 0)
        units = int(position_value / _SH_VALUE_PER_UNIT)
        shares = units * _SH_SHARES_PER_UNIT
        return (units, shares)

    @staticmethod
    def _calc_sz_quota(position_value: float) -> tuple[int, int]:
        """深市额度计算.

        规则：每 5000 元市值 = 1 个申购单位，每单位 500 股.
        不足 5000 元的部分不计.

        Parameters
        ----------
        position_value : float
            深市持仓市值（CNY）.

        Returns
        -------
        (units, shares)
            units: 申购单位数
            shares: 对应股数
        """
        if position_value < _SZ_VALUE_PER_UNIT:
            return (0, 0)
        units = int(position_value / _SZ_VALUE_PER_UNIT)
        shares = units * _SZ_SHARES_PER_UNIT
        return (units, shares)

    @staticmethod
    def _calc_kcb_quota(position_value: float) -> tuple[int, int]:
        """科创板额度计算.

        规则：每 5000 元沪市市值 = 1 个申购单位，每单位 500 股.
        不足 5000 元的部分不计.

        注意：科创板使用沪市市值计算额度.

        Parameters
        ----------
        position_value : float
            沪市持仓市值（CNY）.

        Returns
        -------
        (units, shares)
            units: 申购单位数
            shares: 对应股数
        """
        if position_value < _KCB_VALUE_PER_UNIT:
            return (0, 0)
        units = int(position_value / _KCB_VALUE_PER_UNIT)
        shares = units * _KCB_SHARES_PER_UNIT
        return (units, shares)

    # ------------------------------------------------------------------
    # 内部方法
    # ------------------------------------------------------------------

    def _roll_subscription_dedup(self, today: str) -> None:
        """C25 (2026-09-15): 跨日清空当日已申购集合(实例内去重的日期滚动)."""
        if self._subscribed_on_date != today:
            self._subscribed_instruments.clear()
            self._subscribed_on_date = today

    def _find_ipo(self, instrument_id: str) -> IPOInfo | None:
        """在 IPO 列表中查找指定品种.

        Parameters
        ----------
        instrument_id : str
            证券代码，格式 "600000.SH".

        Returns
        -------
        IPOInfo | None
            找到返回 IPOInfo，否则返回 None.
        """
        for ipo in self._ipo_list:
            if ipo.instrument_id == instrument_id:
                return ipo
        return None

    @staticmethod
    def _parse_ipo_dict(data: dict[str, Any]) -> IPOInfo:
        """将字典解析为 IPOInfo 对象.

        Parameters
        ----------
        data : dict
            包含新股信息的字典.

        Returns
        -------
        IPOInfo

        Raises
        ------
        ValueError
            缺少必需字段时抛出.
        """
        instrument_id = data.get("instrument_id") or data.get("symbol", "")
        if not instrument_id:
            raise ValueError("IPO 字典缺少 instrument_id / symbol 字段")

        # 自动推断市场和科创板标识
        code = instrument_id.split(".")[0] if "." in instrument_id else instrument_id
        suffix = instrument_id.split(".")[-1] if "." in instrument_id else ""
        market = suffix if suffix in ("SH", "SZ") else data.get("market", "SH")
        is_kcb = data.get("is_kcb", code.startswith(_KCB_PREFIX))

        # BUG-05: 官方 query_ipo_data 字段兼容(xttrader.md: {code: {name, type,
        # minPurchaseNum, maxPurchaseNum, purchaseDate('20220627'), issuePrice}})。
        is_bond = bool(data.get("is_bond", str(data.get("type", "")).upper() == "BOND"))
        min_qty = int(data.get("min_subscribe_qty", data.get("minPurchaseNum", 0)) or 0)
        max_qty = int(data.get("max_subscribe_qty", data.get("maxPurchaseNum", 0)) or 0)
        issue_price = float(data.get("issue_price", data.get("issuePrice", 0)) or 0)
        subscribe_date = str(data.get("subscribe_date", ""))
        if not subscribe_date:
            raw_date = str(data.get("purchaseDate", ""))
            if len(raw_date) == 8 and raw_date.isdigit():  # '20220627' → '2026-06-27'
                subscribe_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:]}"

        return IPOInfo(
            instrument_id=instrument_id,
            name=str(data.get("name", "")),
            issue_price=issue_price,
            market=market,
            is_kcb=is_kcb,
            max_subscribe_qty=max_qty,
            subscribe_date=subscribe_date,
            is_bond=is_bond,
            min_subscribe_qty=min_qty,
        )

    async def _get_position_value(self, market: str) -> float:
        """查询指定市场的持仓市值.

        Parameters
        ----------
        market : str
            市场："SH" 或 "SZ".

        Returns
        -------
        float
            持仓市值（CNY）.
        """
        if self._get_position_value_cb is not None:
            result = self._get_position_value_cb(market)
            if asyncio.iscoroutine(result):
                result = await result
            return float(result)

        query_fn = getattr(self._client, "query_position_value", None)
        if query_fn is not None:
            result = query_fn(market)
            if asyncio.iscoroutine(result):
                result = await result
            return float(result)

        raise IPOSubscriptionError(
            "无法查询持仓市值：未提供 get_position_value_cb，"
            "且 execution_client 没有 query_position_value 方法"
        )
