"""日结收益序列写入器（R2-01 生产写入方）。

背景（R2-01 缺口，实测确认）
----------------------------
``position/position_source_of_truth.py::PositionStore.record_daily_return`` 与
``get_returns_series`` 有完整实现，但**零生产写入方**（此前仅测试调用）——导致：

  - ``ai_tools/tools/risk_query.py`` 的 ``query_correlation`` 恒降级
    ``insufficient_returns_history``；
  - ``ipc_handlers/risk_handler.py`` 回包恒无 ``returns_history``；
  - ``web_monitor/routers/extras.py`` 的 ``/api/risk/report`` 的 ``returns`` 恒空。

本模块是这条链的**真实生产写入方**。

唯一职责
--------
在账户日结链内，按标的把「当日权益 / 上一交易日权益 − 1」写入
``PositionStore.record_daily_return``。**不新建收益存储、不做估值**
（估值走 ``market/market_data_view.py::MarketDataView``）。薄编排层。

口径边界（设计 §3.1/§3.2 U2 裁决，写死）
----------------------------------------
  - 逐标的键 = 真实 6 位 code（供 ``query_correlation`` 做标的匹配）；
  - 组合键 = ``__portfolio__.{account_id}`` —— **内部组合聚合口径，仅供
    IPC / 风控报告的组合级展示**。**禁止**把它作为 ``query_correlation``
    的标的匹配来源（相关性查询必须按真实持仓 code 逐标的取序列）。

幂等与基线均保存在 PositionStore 的收益历史簇。DailyReturnRecovery 使用
EngineSnapshot 独立账户 key 保存该权威的完整快照与绑定输入待办。
盘中 DailyPnlRepo 行不代表日结完成，禁止从该表推断收益水位。
首个可信日结只建带账户/日期的基线；缺上个交易日基线时不生成收益。
"""

from __future__ import annotations

import logging
import math
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.risk.daily_return_keys import (
    DEFAULT_MAX_LEN,
    PORTFOLIO_INSTRUMENT_PREFIX,
    UNAVAILABLE_NAV_BINDING_MISSING,
    UNAVAILABLE_NAV_LOST,
    UNAVAILABLE_RECORD_SKIPPED,
    portfolio_instrument_id,
)

if TYPE_CHECKING:  # 仅供类型检查，避免运行期循环导入（coverage 默认 exclude_lines 已排除本行）
    pass

logger = logging.getLogger(__name__)

__all__ = [
    "PORTFOLIO_INSTRUMENT_PREFIX",
    "DailyReturnResult",
    "DailyReturnWriter",
    "portfolio_instrument_id",
]


def snapshot_cost_equity(snapshot: Any) -> float | None | Unknown:
    """``PositionSnapshot`` → 按**成本价**计价的持仓权益（CNY）；不可用返回 ``None``。

    口径 = ``avg_price × net_quantity``。

    角色现状（#6412 架构收敛后，2026-09-27）：日收益两侧取数**已迁移**——
    当日权益由 ``daily_loss_guard._record_daily_returns`` 从 NAV 日快照取
    ``fair_value`` / ``nav_per_unit``，上一交易日基线由
    ``DailyReturnWriter._previous_equity`` 读 PositionStore 收益历史簇的带日期
    基线（``daily_return_baseline``），**两侧均不再调用本函数**。本函数现为
    保留的成本口径参考算式与审计钉对象（
    ``tests/audit_regression/test_audit_20260918_daily_return_equity_source.py``），
    生产零消费方——排障日收益取数链路时勿循本函数追（会追空）。

    为什么不读 ``snapshot.cost``（R2 修复，2026-09-18）
    ---------------------------------------------------
    ``PositionSnapshot.cost`` 字段虽然存在，但本仓**两条生产写入方都不赋值**:
    ``position_source_of_truth.PositionStore.update_batch_from_nt``（NT_PORTFOLIO）
    与 ``position_feed``（FEED）构造快照时均不传 ``cost``，故恒为 dataclass 默认
    ``0.0``（全仓唯一赋值点在 ``position_converter.py`` 的华鑫基金持仓转换路径，
    不在本链路）。旧实现直读 ``cost`` ⇒ 权益恒 0 ⇒ 全数 ``no_watermark``
    诚实跳过 ⇒ 日收益**永不落盘**，「收益序列供给」整条功能落空。

    三态返回（``common/unknown.py`` 权威）
    -------------------------------------
      - ``float``   = 确定权益（``> 0``）；
      - ``None``    = 确定不可用（``avg_price <= 0`` / 任一字段缺失 / 非有限 /
        净持仓为 0）—— **诚实跳过，绝不以 0 冒充市值**（否则会把「无数据」
        算成 −100% 日收益）；
      - ``Unknown`` = 字段**存在但不可解释为数值**（``_finite`` 抛错路径）——
        「权益不可知」与「确定无权益」必须分开，前者由消费方 fail-closed 处理。
    """
    if snapshot is None:
        return None
    quantity = DailyReturnWriter._finite(getattr(snapshot, "net_quantity", None))
    price = DailyReturnWriter._finite(getattr(snapshot, "avg_price", None))
    if is_unknown(quantity) or is_unknown(price):
        return Unknown(f"快照字段不可解释为数值: net_quantity={quantity!r} avg_price={price!r}")
    if quantity is None or price is None or price <= 0.0:
        return None
    equity = price * quantity
    return equity if equity > 0.0 else None


class DailyReturnResult:
    """单个标的（含组合口径键）的日结收益结果。

    Attributes
    ----------
    biz_date : str
        ISO 交易日（``YYYY-MM-DD``）。
    account_id : str
        账户标识。
    instrument_id : str
        写入 ``PositionStore`` 的键：真实 6 位 code，或组合口径
        ``__portfolio__.{account_id}``。
    ret : float
        日收益（小数，如 0.0123 = +1.23%）。跳过时为 0.0，须结合 ``written`` 判读。
    prev_equity : float
        上一交易日权益（水位缺失时为 0.0）。
    equity : float
        当日权益。
    written : bool
        ``False`` = 被跳过（缺权益 / 水位不足 / 已写过 / 非有限值），**不是**「写入 0」。
    reason : str
        跳过原因（``""`` 表示成功写入）。取值见 ``DailyReturnWriter`` 文档。
    """

    __slots__ = (
        "account_id",
        "biz_date",
        "equity",
        "instrument_id",
        "prev_equity",
        "reason",
        "ret",
        "written",
    )

    def __init__(
        self,
        *,
        biz_date: str,
        account_id: str,
        instrument_id: str,
        ret: float,
        prev_equity: float,
        equity: float,
        written: bool,
        reason: str = "",
    ) -> None:
        self.biz_date = str(biz_date)
        self.account_id = str(account_id)
        self.instrument_id = str(instrument_id)
        self.ret = float(ret)
        self.prev_equity = float(prev_equity)
        self.equity = float(equity)
        self.written = bool(written)
        self.reason = str(reason)

    def as_dict(self) -> dict[str, Any]:
        """结构化导出（日志 / 测试断言 / 上层落盘均消费本形态）。"""
        return {
            "biz_date": self.biz_date,
            "account_id": self.account_id,
            "instrument_id": self.instrument_id,
            "ret": self.ret,
            "prev_equity": self.prev_equity,
            "equity": self.equity,
            "written": self.written,
            "reason": self.reason,
        }

    def __repr__(self) -> str:  # pragma: no cover - 仅调试可读性
        return (
            f"DailyReturnResult(instrument_id={self.instrument_id!r}, biz_date={self.biz_date!r}, "
            f"ret={self.ret!r}, written={self.written!r}, reason={self.reason!r})"
        )


class DailyReturnWriter:
    """账户日结收益写入器（真实生产写入方）。

    Parameters
    ----------
    store : Any | None
        ``PositionStore`` 实例。``None`` 时经 ``get_position_store()`` 取全局
        唯一权威单例（生产路径）；测试可注入隔离实例。
    max_len : int
        每账户每标的收益样本保留上限，交由 PositionStore 原子批量提交。

    跳过原因（``DailyReturnResult.reason``）
    ---------------------------------------
    ``no_watermark``        无上一交易日基线 → 无法算收益，诚实跳过（不写 0）
    ``prev_equity_unknown`` 基线**不可知**（权威源不可用 / 快照读取异常 /
                            快照字段不可解释）→ fail-closed 拒写（三态收敛新增，
                            与「确定无基线」的 ``no_watermark`` 分开上报）
    ``no_equity``           当日权益缺失 / 非有限 / ≤0 → 诚实跳过（不写 0）
    ``equity_unknown``      当日权益**不可解释为有限数**（脏输入）→ fail-closed
                            拒写（三态收敛新增）
    ``return_uncomputable`` 日收益入参不可解释为有限数 → fail-closed 拒写
                            （三态收敛新增）
    ``store_write_failed``  原子批量提交失败，未推进日期与样本
    ``batch_incomplete``    同批其他必需项不可用，本项也不提交
    ``already_written``     同一 ``(account_id, biz_date)`` 已日结 → 幂等跳过
    """

    def __init__(
        self,
        *,
        store: Any | None = None,
        max_len: int = DEFAULT_MAX_LEN,
    ) -> None:
        self._store = store
        self._max_len = max(1, int(max_len))
        # 已日结水位：{account_id: 已结上界 ISO 交易日}。
        # 可查询的进程内投影；每次提交前从 PositionStore 同源恢复。
        self._written_through: dict[str, str] = {}
        # no_watermark 只告警一次，避免日结窗内刷屏。
        self._missing_watermark_warned: set[str] = set()

    # ── 公开接口 ────────────────────────────────────────────────

    def record_eod(
        self,
        *,
        account_id: str,
        biz_date: str,
        equity_by_instrument: dict[str, float] | None,
        equity_total: float | None,
        run_trace_id: str = "",
    ) -> list[DailyReturnResult]:
        """账户日结入口：逐标的 + 组合口径写日收益。

        Parameters
        ----------
        account_id : str
            账户标识。空账户不当组合聚合口径，直接返回空列表（诚实跳过）。
        biz_date : str
            ISO 交易日（``YYYY-MM-DD``）。
        equity_by_instrument : dict[str, float] | None
            逐标的固定单位头寸权益（真实 ``code -> fair_value``，元/股），
            与历史日结保持相同单位；不得传数量×价格，否则增减仓会伪装成收益。
            缺估值的标的不在字典中，不得填0或成本价冒充。
        equity_total : float | None
            既有 NAV 权威的单位净值 ``nav_per_unit``（保留旧参数名）；
            不得传未剔除入出金的总资产。``None`` → 组合口径跳过。
        run_trace_id : str
            运行链路 trace id，仅用于日志溯源，不做幂等键。

        Returns
        -------
        list[DailyReturnResult]
            逐标的 + 组合（组合键排最后）的结果列表；每个条目均显式带 ``written``。
        """
        resolved_account = str(account_id or "").strip()
        resolved_date = self._normalize_biz_date(biz_date)
        if not resolved_account or is_unknown(resolved_date) or not resolved_date:
            logger.warning(
                "[daily_return] 日结参数不完整，诚实跳过 (account_id=%r biz_date=%r trace=%s)",
                account_id,
                biz_date,
                run_trace_id,
            )
            return []

        from my_trader_pkg.market.trading_session import is_trading_day_strict

        if not is_trading_day_strict(date.fromisoformat(resolved_date)):
            return [
                DailyReturnResult(
                    biz_date=resolved_date,
                    account_id=resolved_account,
                    instrument_id=portfolio_instrument_id(resolved_account),
                    ret=0.0,
                    prev_equity=0.0,
                    equity=0.0,
                    written=False,
                    reason="calendar_unavailable",
                )
            ]

        store = self._resolve_store()
        if store is None or is_unknown(store):
            return []
        # 锁覆盖读基线、计算、一次性提交，多 writer 并发也不会写重。
        with store.daily_returns_lock():
            self._restore_watermark(resolved_account)
            if self._is_already_written(resolved_account, resolved_date):
                return [
                    DailyReturnResult(
                        biz_date=resolved_date,
                        account_id=resolved_account,
                        instrument_id=portfolio_instrument_id(resolved_account),
                        ret=0.0,
                        prev_equity=0.0,
                        equity=0.0,
                        written=False,
                        reason="already_written",
                    )
                ]
            inputs: dict[str, float | None] = {
                str(iid).strip(): value
                for iid, value in (equity_by_instrument or {}).items()
                if str(iid).strip()
            }
            portfolio_key = portfolio_instrument_id(resolved_account)
            inputs[portfolio_key] = equity_total
            results = [
                self._record_one(
                    account_id=resolved_account,
                    biz_date=resolved_date,
                    instrument_id=iid,
                    equity=value,
                    run_trace_id=run_trace_id,
                )
                for iid, value in inputs.items()
            ]
            # None 的组合权益是调用契约允许的缺省；显式脏数据则整批不提交。
            required = [
                row
                for row in results
                if row.instrument_id != portfolio_key or equity_total is not None
            ]
            if any(not row.written and row.reason != "no_watermark" for row in required):
                for row in results:
                    if row.written:
                        row.written, row.reason = False, "batch_incomplete"
                return results
            equities = {
                row.instrument_id: row.equity
                for row in results
                if row.written or row.reason == "no_watermark"
            }
            if not equities:
                return results
            returns = {row.instrument_id: row.ret for row in results if row.written}
            try:
                store.commit_daily_returns(
                    resolved_account, resolved_date, equities, returns, max_len=self._max_len
                )
            except Exception as exc:
                logger.warning("[daily_return] 原子提交失败，水位未推进: %s", exc)
                for row in results:
                    row.written, row.reason = False, "store_write_failed"
                return results
            self._advance_watermark(resolved_account, resolved_date)
            return results

    def written_through(self, account_id: str) -> str | None:
        """返回本账户已日结上界 ISO 交易日；未日结过返回 ``None``。"""
        return self._written_through.get(str(account_id or "").strip())

    # ── 交付要求的命名别名（保持与设计 §3.2 的签名一致）────────

    def _portfolio_daily_return(self, prev: float, cur: float) -> float | Unknown:
        """组合口径日收益：``(cur - prev) / prev``。

        ``prev <= 0`` 时返回 ``0.0`` 并 WARNING —— 这不是「伪造 0 收益」，
        而是**如实标注基线不可用**：调用方必须看 ``DailyReturnResult.written``
        与 ``reason``，禁止把本返回值单独当正常收益消费。

        三态补充: 入参**不可解释为有限数**（如脏字符串）→ ``Unknown``，
        由 ``_record_one`` 落 ``written=False`` 并标独立 reason；这两个
        入参来自 ``_finite``，故本分支只在脏输入时命中。
        """
        prev_f = self._finite(prev)
        cur_f = self._finite(cur)
        if is_unknown(prev_f) or is_unknown(cur_f):
            logger.warning(
                "[daily_return] 权益入参不可解释为有限数 (prev=%r cur=%r)，日收益不可计算",
                prev,
                cur,
            )
            return Unknown(f"权益入参不可解释为有限数: prev={prev!r} cur={cur!r}")
        if prev_f is None or cur_f is None:
            logger.warning("[daily_return] 权益非有限值 (prev=%r cur=%r)，按不可用处理", prev, cur)
            return 0.0
        if prev_f <= 0.0:
            logger.warning(
                "[daily_return] 上一交易日权益 <= 0 (prev=%s cur=%s)，日收益不可计算，"
                "返回 0.0 并标注不可用",
                prev_f,
                cur_f,
            )
            return 0.0
        result = (cur_f - prev_f) / prev_f
        return result if math.isfinite(result) else Unknown("日收益计算溢出")

    def _restore_watermark(self, account_id: str) -> None:
        """只恢复与收益同生命周期的已提交日期，盘中损益库不是收益凭证。"""
        store = self._resolve_store()
        if store is None or is_unknown(store):
            return
        baseline = store.daily_return_baseline(account_id)
        if baseline:
            self._written_through[account_id] = baseline[0]
        else:
            self._written_through.pop(account_id, None)

    # ── 内部实现 ────────────────────────────────────────────────

    def _record_one(
        self,
        *,
        account_id: str,
        biz_date: str,
        instrument_id: str,
        equity: Any,
        run_trace_id: str,
    ) -> DailyReturnResult:
        """写单个标的的日收益（逐标的与组合口径共用）。"""
        cur = self._finite(equity)
        if is_unknown(cur):
            logger.warning(
                "[daily_return] 标的 %s 当日权益不可解释为有限数 (equity=%r)，"
                "fail-closed 拒写 (account=%s biz_date=%s trace=%s)",
                instrument_id,
                equity,
                account_id,
                biz_date,
                run_trace_id,
            )
            return DailyReturnResult(
                biz_date=biz_date,
                account_id=account_id,
                instrument_id=instrument_id,
                ret=0.0,
                prev_equity=0.0,
                equity=0.0,
                written=False,
                reason="equity_unknown",
            )
        if cur is None or cur <= 0.0:
            logger.warning(
                "[daily_return] 标的 %s 当日权益缺失或非正 (equity=%r)，诚实跳过不写 0 "
                "(account=%s biz_date=%s trace=%s)",
                instrument_id,
                equity,
                account_id,
                biz_date,
                run_trace_id,
            )
            return DailyReturnResult(
                biz_date=biz_date,
                account_id=account_id,
                instrument_id=instrument_id,
                ret=0.0,
                prev_equity=0.0,
                equity=0.0,
                written=False,
                reason="no_equity",
            )

        prev = self._previous_equity(account_id, instrument_id, biz_date)
        if is_unknown(prev):
            logger.warning(
                "[daily_return] 标的 %s 上一交易日权益不可知 (%s)，fail-closed 拒写 "
                "(account=%s biz_date=%s trace=%s)",
                instrument_id,
                prev.reason,
                account_id,
                biz_date,
                run_trace_id,
            )
            return DailyReturnResult(
                biz_date=biz_date,
                account_id=account_id,
                instrument_id=instrument_id,
                ret=0.0,
                prev_equity=0.0,
                equity=cur,
                written=False,
                reason="prev_equity_unknown",
            )
        if prev is None:
            self._warn_missing_watermark(account_id, instrument_id, biz_date)
            return DailyReturnResult(
                biz_date=biz_date,
                account_id=account_id,
                instrument_id=instrument_id,
                ret=0.0,
                prev_equity=0.0,
                equity=cur,
                written=False,
                reason="no_watermark",
            )

        ret = self._portfolio_daily_return(prev, cur)
        # prev == cur 是真实的零收益，不是降级路径；仅保留旧的 prev<=0
        # 标记语义（该分支当前由 _previous_equity 的有效性守卫拦截）。
        if is_unknown(ret):
            logger.warning(
                "[daily_return] 标的 %s 日收益不可计算 (%s)，fail-closed 拒写 "
                "(account=%s biz_date=%s trace=%s)",
                instrument_id,
                ret.reason,
                account_id,
                biz_date,
                run_trace_id,
            )
            return DailyReturnResult(
                biz_date=biz_date,
                account_id=account_id,
                instrument_id=instrument_id,
                ret=0.0,
                prev_equity=prev,
                equity=cur,
                written=False,
                reason="return_uncomputable",
            )
        reason = "flat" if prev <= 0.0 else ""
        return DailyReturnResult(
            biz_date=biz_date,
            account_id=account_id,
            instrument_id=instrument_id,
            ret=ret,
            prev_equity=prev,
            equity=cur,
            written=True,
            reason=reason,
        )

    def _previous_equity(
        self,
        account_id: str,
        instrument_id: str,
        biz_date: str,
    ) -> float | None | Unknown:
        """只认同一账户的上一交易日基线，缺日不把多日变化当单日收益。"""
        store = self._resolve_store()
        if is_unknown(store):
            return store
        if store is None:
            return None
        try:
            from my_trader_pkg.market.trading_session import (
                previous_trading_day,
                is_trading_day_strict,
            )

            baseline = store.daily_return_baseline(account_id)
            previous_day = previous_trading_day(date.fromisoformat(biz_date))
            if not is_trading_day_strict(previous_day):
                return Unknown("上一交易日无法严格确认")
            previous_date = previous_day.isoformat()
            if baseline is None or baseline[0] != previous_date:
                return None
            return self._finite(baseline[1].get(instrument_id))
        except Exception as exc:
            return Unknown(f"读取带日期权益基线失败: {type(exc).__name__}: {exc}")

    def _resolve_store(self) -> Any | Unknown:
        """解析收益存储权威源（``PositionStore`` 全局单例或注入实例）。

        ``Unknown`` = 惰性导入 / 取值失败 ⇒ **存储权威源不可用**。返回 ``Unknown``
        而非 ``None``：``None`` 在消费方语义里是「确定没有存储」（合法状态），
        而这里是「解析失败」（异常状态），两者必须分开（``common/unknown.py`` 三态）。
        """
        if self._store is not None:
            return self._store
        try:
            from my_trader_pkg.position.position_source_of_truth import get_position_store

            return get_position_store()
        except Exception as exc:
            logger.warning("[daily_return] PositionStore 权威源不可用: %s", exc)
            return Unknown(f"PositionStore 权威源不可用: {type(exc).__name__}: {exc}")

    def _is_already_written(self, account_id: str, biz_date: str) -> bool:
        """幂等判定：本账户已日结上界 ≥ 本次 ``biz_date``。"""
        written = self._written_through.get(account_id)
        if not written:
            return False
        return str(written) >= str(biz_date)

    def _advance_watermark(self, account_id: str, biz_date: str) -> None:
        """推进已结上界（单调，不回退）。"""
        current = self._written_through.get(account_id)
        if current is None or str(biz_date) > str(current):
            self._written_through[account_id] = str(biz_date)

    def _warn_missing_watermark(self, account_id: str, instrument_id: str, biz_date: str) -> None:
        """无基线水位告警（每账户每进程只刷一次，避免日结窗刷屏）。"""
        key = f"{account_id}|{instrument_id}"
        if key in self._missing_watermark_warned:
            logger.debug(
                "[daily_return] 标的 %s 仍无上一交易日基线，跳过 (account=%s biz_date=%s)",
                instrument_id,
                account_id,
                biz_date,
            )
            return
        self._missing_watermark_warned.add(key)
        logger.warning(
            "[daily_return] 标的 %s 无上一交易日权益基线，诚实跳过（不写 0 冒充收益）"
            " (account=%s biz_date=%s)",
            instrument_id,
            account_id,
            biz_date,
        )

    @staticmethod
    def _normalize_biz_date(raw: Any) -> str | Unknown:
        """归一化为 ISO 交易日 ``YYYY-MM-DD``；不可解则三态返回。

        - ``""``      = **确定空**（``raw`` 为 ``None`` / 空串）—— 没给日期；
        - ``Unknown`` = 给了值但**不可解析为 ISO 日期** —— 与「没给」不同：
          消费方必须显式分派（``record_eod`` 按参数不完整诚实跳过并 WARNING，
          水位推断按「无水位」处理），不得把两者混成一个空串。
        """
        if raw is None:
            return ""
        if isinstance(raw, datetime):
            return raw.date().isoformat()
        if isinstance(raw, date):
            return raw.isoformat()
        text = str(raw).strip()
        if not text:
            return ""
        head = text[:10]
        try:
            return date.fromisoformat(head).isoformat()
        except ValueError as exc:
            logger.warning("[daily_return] biz_date 不可解析为 ISO 日期: %r", raw)
            return Unknown(f"biz_date 不可解析为 ISO 日期: {raw!r} ({exc})")

    @staticmethod
    def _finite(value: Any) -> float | None | Unknown:
        """安全转 float（三态）：确定值 / 确定不可用（``None``）/ 不可解释（``Unknown``）。

        分档依据（``common/unknown.py`` 权威）:

          - ``None`` 输入 → ``None``: **确定空**（字段缺失 / 未就绪）；
          - ``bool`` → ``None``: 布尔不是数值，且 ``True`` 会被 ``float()`` 悄悄
            算成 ``1.0``（把「标志位」当权益）—— 属确定不可用；
          - NaN / ±Inf → ``None``: 值存在但按「不可用」处理（既有口径，
            消费方一律诚实跳过）；
          - ``float()`` 抛 TypeError/ValueError/OverflowError → ``Unknown``:
            传入的确实是值，但**无法解释为有限数**（脏字符串等）。这不是
            「确定空」，不得折叠成 ``None`` —— 由消费方 ``is_unknown`` 分派。

        禁把坏值当 0 —— 坏值当 0 会把「不可用」算成真实收益或真实市值。
        """
        if value is None:
            return None
        if isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError) as exc:
            logger.warning(
                "[daily_return] 值不可解释为有限数 (type=%s): %r", type(value).__name__, value
            )
            return Unknown(f"值不可解释为有限数: {type(value).__name__}: {exc}")
        if not math.isfinite(number):
            return None
        return number


class DailyReturnRecovery:
    """账户收益权威的持久快照及绑定输入待办；不另算、不另存第二套收益账。

    锁序为本编排锁→PositionStore收益专锁→独立EngineSnapshot连接。
    不持DLG风控锁、仓位锁或成本锁。每次调用最多完成一个待办。
    """

    def __init__(self, account_id: str, writer: DailyReturnWriter) -> None:
        import threading

        from my_trader_pkg.common.clock import clock

        self._observed_since_ms = clock.wall_ns() // 1_000_000
        self.account_id = account_id
        self.writer = writer
        self._lock = threading.RLock()
        self._loaded = False
        self._state: dict[str, Any] = {}
        self._requests: dict[str, str] = {}
        self._dirty = False
        self._token: str | None = None
        self._alignment_required = False
        self._uncertain_write: tuple[str | None, dict[str, Any]] | None = None
        self.unavailable: str | None = "日结恢复状态尚未读取"

    @property
    def snapshot_key(self) -> str:
        return f"daily_return_recovery:{self.account_id}"

    @staticmethod
    def _day(value: Any) -> str:
        if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
            raise ValueError("日结恢复日期非法")
        return value

    @staticmethod
    def _digest(snapshot: dict[str, Any]) -> str:
        import hashlib
        import json

        encoded = json.dumps(snapshot, sort_keys=True, ensure_ascii=False, allow_nan=False)
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def _load(self, store: Any, repository: Any) -> None:
        state, token = repository.load_with_token(self.snapshot_key)
        if state is None:
            if self._alignment_required:
                raise ValueError("条件写冲突后权威快照缺失，不能认领本地未确认样本")
            self._state = {
                "version": 1,
                "account_id": self.account_id,
                "tasks": [],
                "completed_cutoff": None,
                "checkpoint": store.export_daily_returns_account(self.account_id),
            }
            self.unavailable = "尚无可信持久日结快照"
        else:
            if state.get("version") != 1 or state.get("account_id") != self.account_id:
                raise ValueError("日结恢复快照版本或账户不匹配")
            if not isinstance(state.get("tasks"), list) or not isinstance(
                state.get("checkpoint"), dict
            ):
                raise ValueError("日结恢复快照缺少待办或账户快照")
            if state.get("completed_cutoff") is not None:
                self._day(state["completed_cutoff"])
            previous = state.get("completed_cutoff") or ""
            for task in state["tasks"]:
                cutoff = self._day(task["cutoff"])
                if cutoff <= previous or task.get("account_proof") != [self.account_id]:
                    raise ValueError("日结待办顺序或账户证明非法")
                previous = cutoff
                start_date = self._day(task["start_date"])
                if start_date > cutoff:
                    raise ValueError("日结任务的账户观察区间非法")
                if type(task.get("observed_since_ms")) is not int or task["observed_since_ms"] <= 0:
                    raise ValueError("日结待办缺少账户观察起点")
                if not isinstance(task.get("inputs"), list) or not task["inputs"]:
                    raise ValueError("日结待办缺少绑定输入")
                for bound in task["inputs"]:
                    day = self._day(bound["date"])
                    if (
                        day < start_date
                        or day >= cutoff
                        or type(bound.get("snapshot_at_ms")) is not int
                        or bound["snapshot_at_ms"] <= task["observed_since_ms"]
                    ):
                        raise ValueError("日结绑定输入日期或ID非法")
                    if not isinstance(bound.get("sha256"), str) or len(bound["sha256"]) != 64:
                        raise ValueError("日结绑定输入缺少内容指纹")
            completed = state.get("completed_cutoff")
            if completed is not None:
                from my_trader_pkg.market.trading_session import (
                    previous_trading_day,
                    is_trading_day_strict,
                )

                expected = previous_trading_day(date.fromisoformat(completed))
                if not is_trading_day_strict(expected):
                    raise ValueError("已完成日结的日期无法严格确认")
                baseline = state["checkpoint"].get("baseline")
                if not isinstance(baseline, (list, tuple)) or len(baseline) != 2:
                    raise ValueError("已完成日结缺少账户基线")
                checkpoint_day = self._day(baseline[0])
                if checkpoint_day < expected.isoformat():
                    raise ValueError("已完成截止日与账户基线不一致")
                if checkpoint_day > expected.isoformat():
                    # 新待办接纳前，上一轮可能已提交内存但完成快照写入失败；
                    # 更晚基线必须对应一个已有绑定输入的待办目标，不能凭日期猜。
                    matches = []
                    for task in state["tasks"]:
                        target = previous_trading_day(date.fromisoformat(task["cutoff"]))
                        matches.append(
                            is_trading_day_strict(target)
                            and target.isoformat() == checkpoint_day
                            and any(row["date"] == checkpoint_day for row in task["inputs"])
                        )
                    if not any(matches):
                        raise ValueError("账户基线不属于已完成日或绑定待办")
            elif not state["tasks"]:
                raise ValueError("持久日结快照既无完成凭证也无待办")
            if self._alignment_required:
                local = store.export_daily_returns_account(self.account_id)
                incoming = state["checkpoint"]
                if local != incoming and local["baseline"] is not None:
                    incoming_baseline = incoming.get("baseline")
                    if (
                        not isinstance(incoming_baseline, (list, tuple))
                        or len(incoming_baseline) != 2
                        or local["baseline"][0] >= self._day(incoming_baseline[0])
                    ):
                        raise ValueError("条件写冲突后本地样本未被权威确认；等待更晚权威或冷重启")
            # Store仍先做完整账户快照校验再一次发布；兼容性检查绝不在发布之后。
            store.restore_daily_returns_account(self.account_id, state["checkpoint"])
            self._state = state
            self.unavailable = "已接受日结任务待补算" if state["tasks"] else None
        self._token = token
        self._alignment_required = False
        self._loaded = True

    def _bind(self, cutoff: str, start_date: str) -> dict[str, Any]:
        from datetime import timedelta
        from my_trader_pkg.engine.persistence import NavSnapshotRepo

        # 与既有导航max_days=15同界，只捕获本次cutoff的有限候选窗口。
        # 保存具体ID与内容指纹；恢复不会用当前账户认领或重新扫描历史NAV。
        inputs = []
        end = date.fromisoformat(cutoff)
        for offset in range(1, 16):
            day = (end - timedelta(days=offset)).isoformat()
            if day < start_date:
                break
            rows = NavSnapshotRepo.for_archive(day)
            if rows:
                snapshot = rows[-1]
                if snapshot["snapshot_at_ms"] <= self._observed_since_ms:
                    continue
                inputs.append(
                    {
                        "date": day,
                        "snapshot_at_ms": snapshot["snapshot_at_ms"],
                        "sha256": self._digest(snapshot),
                    }
                )
        if not inputs:
            raise ValueError("账户观察起点后没有可信NAV输入，未接受任务")
        return {
            "cutoff": cutoff,
            "observed_since_ms": self._observed_since_ms,
            "start_date": start_date,
            "account_proof": [self.account_id],
            "inputs": inputs,
        }

    def _conflict(self) -> None:
        self._loaded = False
        self._state = {}
        self._token = None
        self._dirty = False
        self._alignment_required = True
        self._uncertain_write = None
        self.unavailable = "日结条件写冲突，等待重读权威并安全对齐内存"

    def _resolve_uncertain_write(self, repository: Any) -> bool:
        pending = self._uncertain_write
        if pending is None:
            return True
        expected, proposed = pending
        try:
            current, token = repository.load_with_token(self.snapshot_key)
        except Exception as exc:
            self.unavailable = f"日结条件写结果未知，权威重读失败: {exc}"
            return False
        self._uncertain_write = None
        if current == proposed:
            # 真实提交后回执失败：以重读的完整payload确认，不靠cutoff猜成功。
            self._state = proposed
            self._token = token
            self._loaded = True
            self._dirty = False
            return True
        if token == expected:
            self.unavailable = "日结条件写失败，重读确认权威未推进，等待原条件重试"
            return False
        self._conflict()
        return False

    def _save_state(self, repository: Any, proposed: dict[str, Any]) -> bool:
        from copy import deepcopy

        try:
            token = repository.compare_and_save(
                self.snapshot_key, proposed, expected_token=self._token
            )
        except Exception:
            self._uncertain_write = (self._token, deepcopy(proposed))
            return self._resolve_uncertain_write(repository)
        if token is None:
            self._conflict()
            return False
        self._token = token
        return True

    def process(
        self, cutoff: str | None, *, start_date: str | None, account_proven: bool, record: Any
    ) -> str | None:
        """接受并尝试一个绑定待办，完成后返回已确认日；失败保持可见不可用。"""
        from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot
        from my_trader_pkg.engine.persistence import NavSnapshotRepo
        from my_trader_pkg.market.trading_session import previous_trading_day, is_trading_day_strict

        with self._lock:
            if not account_proven:
                self.unavailable = "日结账户归属不可证明，未接受新任务或重放历史输入"
                return None
            if cutoff is not None and cutoff not in self._requests:
                if start_date is None or start_date >= cutoff:
                    self.unavailable = "缺少可信账户观察区间，未接受日结任务"
                    return None
                self._requests[self._day(cutoff)] = self._day(start_date)
            store = self.writer._resolve_store()
            if store is None or is_unknown(store):
                self.unavailable = "收益权威不可用"
                return None
            # 持久快照与内存提交在同一收益锁下配对，其他账户/仓位锁不参与。
            with store.daily_returns_lock():
                try:
                    repository = get_engine_snapshot()
                    if not self._resolve_uncertain_write(repository):
                        return None
                    if not self._loaded:
                        self._load(store, repository)
                    completed = self._state["completed_cutoff"] or ""
                    for requested in list(self._requests):
                        if requested > completed and all(
                            t["cutoff"] != requested for t in self._state["tasks"]
                        ):
                            target = previous_trading_day(date.fromisoformat(requested))
                            if (
                                is_trading_day_strict(target)
                                and target.isoformat() < self._requests[requested]
                            ):
                                # 民用日跨日并不总有新交易日。严格确认观察区间内
                                # 没有待结算日后移除空请求，避免假期请求永久堵住节后日结。
                                del self._requests[requested]
                                continue
                            self._state["tasks"].append(
                                self._bind(requested, self._requests[requested])
                            )
                            self._state["tasks"].sort(key=lambda task: task["cutoff"])
                            self._dirty = True
                    if self._dirty:
                        self._state["checkpoint"] = store.export_daily_returns_account(
                            self.account_id
                        )
                        if not self._save_state(repository, self._state):
                            return None
                        self._dirty = False
                    # 只有条件写成功，或重读权威已覆盖的请求才可移除。
                    for requested in list(self._requests):
                        if requested <= (self._state["completed_cutoff"] or "") or any(
                            task["cutoff"] == requested for task in self._state["tasks"]
                        ):
                            del self._requests[requested]
                    tasks = self._state["tasks"]
                    if not tasks:
                        if self._state["completed_cutoff"] is not None:
                            self.unavailable = None
                        return None
                    self.unavailable = "已接受日结任务待补算"
                    task = tasks[0]
                    target = previous_trading_day(date.fromisoformat(task["cutoff"]))
                    if not is_trading_day_strict(target):
                        self.unavailable = "已接受日结任务的交易日无法严格确认"
                        return None
                    target_date = target.isoformat()
                    bound = next(
                        (row for row in task["inputs"] if row["date"] == target_date), None
                    )
                    if bound is None:
                        self.unavailable = UNAVAILABLE_NAV_BINDING_MISSING
                        return None
                    rows = NavSnapshotRepo.for_archive(target_date)
                    snapshot = next(
                        (row for row in rows if row["snapshot_at_ms"] == bound["snapshot_at_ms"]),
                        None,
                    )
                    if snapshot is None or self._digest(snapshot) != bound["sha256"]:
                        self.unavailable = UNAVAILABLE_NAV_LOST
                        return None
                    if not record(target_date, snapshot):
                        self.unavailable = UNAVAILABLE_RECORD_SKIPPED
                        return None
                    new_state = {
                        **self._state,
                        "tasks": tasks[1:],
                        "completed_cutoff": task["cutoff"],
                        "checkpoint": store.export_daily_returns_account(self.account_id),
                    }
                    # save失败保留旧持久pending；本进程由Store水位防重，重启先恢复旧快照再补算。
                    if not self._save_state(repository, new_state):
                        return None
                    self._state = new_state
                    self.unavailable = "已接受日结任务待补算" if new_state["tasks"] else None
                    return target_date
                except Exception as exc:
                    self.unavailable = f"日结恢复不可用: {type(exc).__name__}: {exc}"
                    logger.warning(
                        "[daily_return] %s (account=%s)", self.unavailable, self.account_id
                    )
                    return None
