"""P3-B4 (2026-08-11): xtquant 资金/持仓查询 Provider.

对齐华鑫 ``adapters/common/fund_query.py`` 的权威接口：
``FundQueryProvider`` ABC + ``HuaxinFundBalance/HuaxinFundPosition/
HuaxinAccountAsset`` 数据模型 + ``set_fund_query_provider`` 全局单源。
上层模块（NAV / EOD / reverse_repo / portfolio_access）无需感知通道，
统一经 ``get_fund_query_provider()`` 查询；xtquant 通道连接成功后构造本
provider 即自动注入（与华鑫 ``HuaxinFundQueryProvider.activate`` 同语义）。
"""

from __future__ import annotations

import logging
import math
import threading
import time
from typing import Any, Callable

from my_trader_pkg.adapters.common.fund_query import (
    FundQueryProvider,
    HuaxinAccountAsset,
    HuaxinFundBalance,
    HuaxinFundPosition,
    set_fund_query_provider,
)
from my_trader_pkg.adapters.common.funds_caliber import FundsSnapshot, balance_to_snapshot
from my_trader_pkg.adapters.common.safe_parse import safe_float as _sp_float, safe_int as _sp_int
from my_trader_pkg.adapters.xtquant import xt_stock_code_to_nt_exchange_iid

# C-07 (2026-09-06): 内联式桩收敛到 xttrader_types 单源。
from .xttrader_types import StockAccount

logger = logging.getLogger(__name__)


def _safe_float(v: Any, default: float = 0.0) -> float:
    """数值兜底：委托 ``adapters.common.safe_parse.safe_float``（唯一权威）。

    口径：不拒 bool、透传负数与 NaN/Inf、None/非数值回退 default（与历史实现
    逐字节等价）。NaN/Inf **必须透传**（``reject_nonfinite=False``）—— 下游
    query_fund_balance / query_position_list 的记录级脏值检查（XT-06 / DQ-4）
    据此把整条脏记录拒收为全 0 默认快照。
    """
    return _sp_float(v, default, reject_bool=False, reject_nonfinite=False)


def _safe_int(v: Any, default: int = 0) -> int:
    """数值兜底：委托 ``adapters.common.safe_parse.safe_int``（唯一权威）。

    口径：不拒 bool（``int(True)==1``）、透传负数、None/非数值回退 default
    （与历史实现逐字节等价）。
    """
    return _sp_int(v, default, reject_bool=False)


class XtQuantFundQueryProvider(FundQueryProvider):
    """MiniQMT+xtquant 真实柜台资金/持仓查询实现.

    底层走 ``query_stock_asset`` / ``query_stock_positions``（同步 SDK RPC，
    与华鑫 provider 的同步契约一致）；底层不可用时返回字段全 0 默认对象
    （``timestamp=0``，调用方按华鑫约定检查）。
    """

    def __init__(
        self,
        client: Any | None = None,
        account_id: str = "",
        rpc_timeout_sec: float = 3.0,
    ) -> None:
        self._client = client
        self._account_id = account_id
        # audit 2026-08-14（B 组预审 B-1 + 盲审二轮）：SDK 同步 RPC 裸调用无 timeout，
        # 半死连接时永久挂起 —— 而本 provider 经 PortfolioAccess 1s TTL 惰性穿透，
        # 调用方含下单热路径（FFG → PA.get_total_equity，跑在引擎事件循环协程内）。
        # 挂起会冻住整个事件循环（心跳也冻在同一 loop 上无法触发重连，通道静默全瘫）。
        #
        # 线程方案（盲审二轮定稿）：daemon 工作线程 + join(timeout) 有界等待 +
        # 在飞上限熔断 —— 不用 ThreadPoolExecutor：其 worker 非 daemon，挂死后
        # 既无法回收也阻塞进程退出（盲审实测 atexit join 挂死）；daemon 线程
        # 挂死不阻退出，在飞上限（_MAX_INFLIGHT）防半死期间 1s TTL 穿透无限积累线程。
        # 超时返回 None → query_fund_balance 返回 timestamp=0 默认对象（华鑫 provider
        # 契约），PA.get_fund_balance 对 timestamp==0 不写槽、回退 cached（同批修复）。
        self._rpc_timeout_sec = float(rpc_timeout_sec)
        self._inflight = 0
        self._inflight_lock = threading.Lock()
        self._closed = False
        # BUG-XTA-103: total_asset 推导告警节流（monotonic 秒）.
        self._derived_total_warn_ts: float = 0.0
        if client is not None:
            self.activate()
            # private_getattr 清偿 (2026-11-14): 日志读口改公有只读属性
            # broker_account_id（柜台账号文本；实现仍读同一私有槽并兜底空串）。
            logger.info(
                "XtQuantFundQueryProvider 已激活（account_id=%s, rpc_timeout=%.1fs）",
                account_id or getattr(client, "broker_account_id", "") or "(default)",
                self._rpc_timeout_sec,
            )

    def shutdown(self) -> None:
        """软关闭：后续查询快速返回 None；在飞 daemon 线程不阻塞进程退出。

        由 lifecycle._disconnect 调用（挂死 worker 无需也无法回收 —— daemon 属性
        保证解释器退出不被 atexit join 卡住）。
        """
        with self._inflight_lock:
            self._closed = True

    _MAX_INFLIGHT = 4

    def _bounded_call(self, fn: Callable[..., Any], *args: Any) -> Any | None:
        """SDK 同步调用走 daemon 线程 + join(timeout)；超时/异常/熔断返回 None。"""
        with self._inflight_lock:
            if self._closed:
                return None
            if self._inflight >= self._MAX_INFLIGHT:
                inflight_now = self._inflight
            else:
                inflight_now = None
                # 持锁增计数：与 worker finally 的减计数互斥，防 GIL 切换窗口下
                # += / -= 交错导致计数漂移（盲审二轮存疑项，锁化消除）
                self._inflight += 1
        if inflight_now is not None:
            # 半死期间 TTL 穿透会持续产生超时 —— 在飞上限防线程无限积累。
            logger.warning(
                "xtquant fund 查询熔断（%d 个在飞挂起，快速返回 None 回退缓存）",
                inflight_now,
            )
            return None
        box: dict[str, Any] = {}
        provider = self

        def _worker() -> None:
            try:
                box["value"] = fn(*args)
            except BaseException as e:  # worker 隔离层：任何异常（含 BaseException）装箱不外溢
                box["error"] = e
            finally:
                with provider._inflight_lock:
                    provider._inflight -= 1

        t = threading.Thread(target=_worker, daemon=True, name="xttrader-fund")
        try:
            t.start()
        except BaseException:
            # 线程创建失败（OS 资源耗尽）回滚计数，不泄漏配额
            with self._inflight_lock:
                self._inflight -= 1
            raise
        t.join(self._rpc_timeout_sec)
        if t.is_alive():
            logger.warning(
                "xtquant fund 查询超时（%.1fs，SDK 挂起？回退缓存；daemon 线程不阻退出）",
                self._rpc_timeout_sec,
            )
            return None
        if "error" in box:
            logger.warning("xtquant fund 查询失败: %s", box["error"])
            return None
        return box.get("value")

    @property
    def is_available(self) -> bool:
        client = self._client
        return bool(
            client is not None
            and getattr(client, "_xt_trader", None) is not None
            and getattr(client, "_trader_reconnect_state", "") == "CONNECTED"
        )

    def activate(self) -> None:
        """注册为全局 FundQueryProvider 单例（与华鑫 activate 同语义）."""
        set_fund_query_provider(self)

    def _asset(self) -> Any | None:
        client = self._client
        if client is None or not self.is_available:
            return None
        try:
            acc = StockAccount(client._account_id, "STOCK")
            return self._bounded_call(client._xt_trader.query_stock_asset, acc)
        except Exception as e:
            logger.warning("xtquant query_stock_asset 失败: %s", e)
            return None

    def _positions(self) -> list[Any]:
        client = self._client
        if client is None or not self.is_available:
            return []
        try:
            acc = StockAccount(client._account_id, "STOCK")
            result = self._bounded_call(client._xt_trader.query_stock_positions, acc)
            return list(result or [])
        except Exception as e:
            logger.warning("xtquant query_stock_positions 失败: %s", e)
            return []

    def query_fund_balance(self, account_id: str = "") -> HuaxinFundBalance:
        asset = self._asset()
        if asset is None:
            return HuaxinFundBalance(account_id=account_id or self._account_id)
        try:
            # P1-21（2026-10-18）：假值默认收敛为「默认 None + _safe_float 显式兜底」。
            # ``_safe_float(None)`` 显式回退 0.0（唯一权威 safe_parse 口径），语义与旧默认等价。
            cash = _safe_float(getattr(asset, "cash", 0.0))
            frozen = _safe_float(getattr(asset, "frozen_cash", None))
            market_value = _safe_float(getattr(asset, "market_value", None))
            total_asset = _safe_float(getattr(asset, "total_asset", None))
            raw_total_asset = total_asset
            if total_asset <= 0:
                total_asset = cash + frozen + market_value
                # BUG-XTA-103 (XTA round1 审计 2026-08-19): 推导值与柜台真值打点
                # 区分（60s 节流）—— total_asset<=0 属柜台字段异常，静默拼装会让
                # 下游把 cash+frozen+mv 当柜台直报真值。
                _now = time.monotonic()
                if _now - self._derived_total_warn_ts >= 60.0:
                    self._derived_total_warn_ts = _now
                    logger.warning(
                        "xtquant total_asset 非正（%.2f），以 cash+frozen+mv=%.2f 推导总资产",
                        raw_total_asset,
                        total_asset,
                    )
            total_pnl = _safe_float(getattr(asset, "profit", 0.0))
        except Exception as e:
            logger.warning("xtquant 资金余额解析失败: %s", e)
            return HuaxinFundBalance(account_id=account_id or self._account_id)
        # XT-06 (2026-08-16): 资金字段 finite/非负守卫 —— 对齐回调路径
        # _on_asset_safe P2-7 口径。NaN 经 ``float(v or 0)`` 穿透（NaN truthy）、
        # ``total_asset <= 0`` 对 NaN 恒 False，可直达 NAV/FFG 的亏损熔断链
        # （NaN 比较恒 False → 熔断静默失效）。脏值拒收 → 全 0 默认快照
        # （timestamp=0，上层 staleness 检查视为无数据）。
        import math as _math

        _dirty = (cash, frozen, market_value, total_asset)
        if any(not _math.isfinite(v) or v < 0 for v in _dirty):
            logger.warning(
                "xtquant 资金字段脏值(非有限/负) 拒收: cash=%r frozen=%r mv=%r total=%r",
                cash,
                frozen,
                market_value,
                total_asset,
            )
            return HuaxinFundBalance(account_id=account_id or self._account_id)
        return HuaxinFundBalance(
            available_fund=cash,
            total_asset=total_asset,
            frozen_fund=frozen,
            # 第八轮 C1 修复: 可取资金直读柜台 fetch_balance（官方 XtAsset 字段）,
            # 缺失时保守 0.0 —— 禁 cash 冒充可取（cash 含冻结部分, 出金上限高估,
            # DQ-XTA-5 / BUG-XTA-205 同口径）。hasattr 前置 + 直接属性访问 =
            # fund_getattr_default 池合规形态（三参默认值兜底是「None 穿透冒充
            # 真值」机械形态, 语义等价: 缺失→保守 0.0）。
            fetch_balance=_safe_float(asset.fetch_balance)
            if hasattr(asset, "fetch_balance")
            else 0.0,
            market_value=market_value,
            total_pnl=total_pnl,
            timestamp=time.time_ns(),
            account_id=account_id
            or self._account_id
            or str(getattr(asset, "account_id", "") or ""),
        )

    def query_position_list(self, account_id: str = "") -> list[HuaxinFundPosition]:
        out: list[HuaxinFundPosition] = []
        for p in self._positions():
            try:
                stock_code = str(getattr(p, "stock_code", "") or "")
                iid_str = xt_stock_code_to_nt_exchange_iid(stock_code)
                if not iid_str:
                    continue
                volume = _safe_int(getattr(p, "volume", 0))
                can_use = _safe_int(getattr(p, "can_use_volume", None))
                avg_cost = _safe_float(getattr(p, "avg_price", 0.0))
                market_value = _safe_float(getattr(p, "market_value", None))
                # DQ-4 (SED 移交缺陷 2026-08-17): 持仓脏值守卫 —— 对齐 XT-06 资金路径
                # 口径。NaN/Inf 经 _safe_float 穿透（NaN truthy），再经 last_price/
                # unrealized_pnl 直达 NAV/熔断链（NaN 比较恒 False → 熔断静默失效）。
                # 脏条目拒收跳过（持仓视图宁缺毋脏），干净条目不受影响。
                _dirty_pos = (volume, can_use, avg_cost, market_value)
                if any(not math.isfinite(v) or v < 0 for v in _dirty_pos):
                    logger.warning(
                        "xtquant 持仓字段脏值(非有限/负) 拒收: code=%s volume=%r "
                        "can_use=%r avg_cost=%r market_value=%r",
                        stock_code,
                        volume,
                        can_use,
                        avg_cost,
                        market_value,
                    )
                    continue
                last_price = market_value / volume if volume > 0 else 0.0
                out.append(
                    HuaxinFundPosition(
                        instrument_id=iid_str,
                        instrument_name="",
                        direction="LONG",
                        quantity=volume,
                        available_quantity=can_use,
                        avg_cost=avg_cost,
                        last_price=last_price,
                        market_value=market_value,
                        unrealized_pnl=(last_price - avg_cost) * volume,
                        realized_pnl=0.0,
                        timestamp=time.time_ns(),
                    )
                )
            except Exception as e:
                logger.warning("xtquant 持仓条目解析失败: %s", e)
        return out

    def query_canonical(self, account_id: str = "") -> FundsSnapshot:
        """xtquant 通道 canonical 快照（funds_caliber 语义权威）.

        total_asset 为柜台直报（>0 时非派生；<=0 推导时标 derived）；
        withdrawable 柜台未提供口径 → None（禁止用 cash 冒充可取，
        DQ-XTA-5 / BUG-XTA-205 出金上限高估）；pnl_daily 取 XtAsset.profit
        （若柜台版本提供，pending-empirical 对照口径）；pnl_float 从柜台
        持仓 float_profit 汇总。
        """
        balance = self.query_fund_balance(account_id)
        if getattr(balance, "timestamp", 0) <= 0:
            return FundsSnapshot(account_id=account_id or self._account_id)
        asset = self._asset()
        # XA-G4-01 (适配层审计 20260915): pnl 汇总必须过有限性守卫 —— _safe_float
        # 按设计透传 NaN/Inf(下游 query_fund_balance/query_position_list 有记录级
        # 脏值检查拒收), 但 query_canonical 这两条直通参数恰无检查: 单条脏
        # float_profit 经 sum() 污染整批 → FundsSnapshot.pnl_float=NaN → EOD dump
        # 落盘 NaN 字面量(非法 JSON, 严格解析器拒读)。脏值按 0 计入并留痕
        # (对齐 XT-06/DQ-4 防御纵深口径)。
        import math

        _pnl_daily_raw = _safe_float(getattr(asset, "profit", 0.0)) if asset is not None else 0.0
        if not math.isfinite(_pnl_daily_raw):
            logger.warning(
                f"query_canonical: 柜台 asset.profit 非有限值({_pnl_daily_raw}), pnl_daily 按 0 计入"
            )
            _pnl_daily_raw = 0.0
        pnl_daily = _pnl_daily_raw
        pnl_float = 0.0
        for _pos in self._positions():
            _fp = _safe_float(getattr(_pos, "float_profit", 0.0))
            if math.isfinite(_fp):
                pnl_float += _fp
            else:
                logger.warning(
                    f"query_canonical: 持仓 float_profit 非有限值({_fp}), 该条按 0 计入: "
                    f"stock_code={getattr(_pos, 'stock_code', '?')}"
                )
        total_direct = bool(
            asset is not None and _safe_float(getattr(asset, "total_asset", None)) > 0
        )
        return balance_to_snapshot(
            balance,
            derived=frozenset() if total_direct else frozenset({"equity_total"}),
            withdrawable=None,
            pnl_daily=pnl_daily,
            pnl_float=pnl_float,
        )

    def query_account_asset(self, account_id: str = "") -> HuaxinAccountAsset:
        balance = self.query_fund_balance(account_id=account_id)
        return HuaxinAccountAsset(
            total_asset=balance.total_asset,
            net_asset=balance.total_asset,
            available_fund=balance.available_fund,
            frozen_fund=balance.frozen_fund,
            market_value=balance.market_value,
            total_debt=0.0,
            risk_ratio=0.0,
            maintenance_ratio=None,  # B-D3: 现货无负债统一 None（原 0.0-不适用分裂表示）
            total_pnl=balance.total_pnl,
            daily_pnl=0.0,
            timestamp=balance.timestamp,
            account_id=balance.account_id,
        )


__all__ = ["XtQuantFundQueryProvider"]
