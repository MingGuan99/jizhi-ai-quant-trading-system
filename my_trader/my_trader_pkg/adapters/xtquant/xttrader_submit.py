# mypy: ignore-errors
"""xttrader NT 标准下单主路径（从 xttrader_client.py 抽出，G-5 后续第 2 轮拆分）.

从 ``xttrader_client.py`` 抽出 ``XtQuantLiveExecClient._submit_order`` (~640 行),
保持与原实现 100% 语义等价；``xttrader_client.py`` 保留 1 行 delegate 壳。
裸函数 + client 透传约定，对齐华鑫 ``adapters/huaxin/submit_order_impl.py`` 先例：

- 共享状态字段（``_order_id_map`` / ``_oid_to_coid`` / ``_pending_submit_by_remark``
  / ``_inflight_submits`` / ``_submitted_coids`` / ``_rpc_generation`` /
  ``_xt_rpc_pool`` 等）仍集中定义于 ``XtQuantLiveExecClient.__init__``，本模块
  只经 ``client`` 形参读写 —— 不搬状态字段定义、不新增独立锁。
- 风控/价格校验/EPG 释放（``_validate_order_price`` / ``_pre_trade_risk_check``
  / ``_release_epg_on_local_reject``，XtQuantRiskMixin）与便捷接口入账确认
  （``confirm_booked_or_reject_nt``，xttrader_convenience）一律经 client 透传调用。

⚠️ monkeypatch 契约（对齐华鑫 G-5 第六刀 followup 同款）：
重构前下列符号是 ``xttrader_client.py`` 的模块全局，大量 killers 测试用
``patch("my_trader_pkg.adapters.xtquant.xttrader_client.<name>", ...)`` 拦截它们
（``xtquant_live_trading_verdict`` / ``_inc_metric`` / ``resolve_xt_code`` /
``MARKET_SH_CONVERT_5_CANCEL`` / ``MARKET_SZ_CONVERT_5_CANCEL`` / ``logger`` /
``StockAccount`` / ``_extract_order_type``）。代码移到本模块后，若在模块顶部
import 绑定到本模块命名空间，上述 patch 将失效 —— 真逻辑执行，拒单/市价单
分支测试集体失败（回归）。故本函数在入口处统一从 ``xttrader_client`` 模块
命名空间 *动态* 解析这些符号（call-time import，此时 xttrader_client 已完成
加载，无循环导入），完整复刻 pre-refactor 的 patch 语义。

audit I-1 (2026-08-15): Gate 0 原直接调 ``env_truthy_strict_one``；现改调
单源 ``xtquant_live_trading_verdict``（flag + 账号级模拟白名单，语义表见
其 docstring）。patch 语义不变 —— 测试可继续 patch
``xttrader_client.env_truthy_strict_one``（verdict 内部 call-time 查模块
全局）或直接 patch ``xttrader_client.xtquant_live_trading_verdict``。
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
from collections import OrderedDict
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from my_trader_pkg.adapters.xtquant.bigqmt_rpc.protocol import UnknownOutcome
from my_trader_pkg.adapters.xtquant.xttrader_submit_list_helpers import (
    _contingency_name,
    _parent_from_cache,
    _parent_from_siblings,
)

# STOCK_BUY / STOCK_SELL / FIX_PRICE 为纯常量，无测试 patch 本模块引用；
# 与 xttrader_client 顶部同源从 converter 导入（converter 无回指，无循环）。
from my_trader_pkg.adapters.xtquant.xttrader_converter import (
    DEFAULT_MARKET_KIND,
    FIX_PRICE,
    MARKET_KIND_CONFLICT,
    STOCK_BUY,
    STOCK_SELL,
    build_xt_strategy_name,
    extract_market_kind,
    market_of_xt_code,
    market_price_type_for_xt_code,
    validate_a_share_buy_lot,
    validate_a_share_submit_cap,
)

logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    from nautilus_trader.live import SubmitOrder

    from my_trader_pkg.adapters.xtquant.xttrader_client import XtQuantLiveExecClient


def _send_unknown_result_alert(client: Any, title: str, message: str) -> None:
    """XA-G1-03 (20260915): 结果未知级统一 critical 告警(R3-3 口径, 抽两分支样板)。"""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(title=title, message=message, level="critical", category="xtquant_trader")
    except Exception as _alert_e:
        client._log.error(f"xtquant 结果未知告警发送失败({title}): {_alert_e}")


def _audit_live_submit(
    instrument_id_str: str,
    side_str: str,
    qty_int: int,
    price: float,
    order_type_str: str,
) -> None:
    """R5-01 (2026-09-20): 真实资金提交留痕到 SecurityEventAuditor（fail-safe）。

    仅 live 闸开启的提交路径调用；审计异常绝不影响下单主链。
    """
    try:
        from my_trader_pkg.audit import get_security_event_auditor

        get_security_event_auditor().report_live_trade_submit(
            instrument=instrument_id_str,
            side=side_str,
            qty=qty_int,
            price=price,
            detail=f"order_type={order_type_str} channel=xtquant",
        )
    except Exception:  # pragma: no cover - 防御性留痕
        logger.debug("实盘提交审计失败按不阻断下单继续: inst=%r", instrument_id_str, exc_info=True)
        pass


def _try_update_persist_rejected(client, coid) -> None:
    """本地/柜台定性拒单 → 清崩溃恢复持久化记录（终态 REJECTED）.

    C-T-04 (prelive 2026-08-10): submit 同步拒单路径已发 REJECTED 终态但未清
    broker_orders 记录，崩溃恢复会把已拒订单当未决单重建。getattr 兜底兼容
    未跑完整 __init__ 的测试替身；异常不阻断热路径。
    """
    fn = getattr(client, "update_persisted_status", None)
    if callable(fn):
        with contextlib.suppress(Exception):
            fn(coid, status="REJECTED")


async def submit_order_impl(client: XtQuantLiveExecClient, command: SubmitOrder) -> bool:
    """NT 标准下单主流程实现。原 xttrader_client._submit_order 语义零变化移出。

    返回 bool: True=已确证送达柜台（入册成功）; False=本地拒单/结果未知/柜台拒单。
    （第八轮 C1 起供 submit_order_list_impl 汇总审计使用; 既有调用方可忽略返回值。）
    """
    # ── monkeypatch 契约：从 xttrader_client 命名空间解析可被测试拦截的符号 ──
    # 见模块 docstring。xttrader_client 在本函数被调用时早已加载完毕 (delegate 壳),
    # 此处 import 仅 sys.modules 查找, 无循环导入、热路径开销可忽略。
    from my_trader_pkg.adapters.xtquant import xttrader_client as _xc
    from my_trader_pkg.common.clock_skew import tracker as _clock_skew_tracker

    _extract_order_type = _xc._extract_order_type
    _inc_metric = _xc._inc_metric
    _observe_quote_to_order = _xc._observe_quote_to_order
    xtquant_live_trading_verdict = _xc.xtquant_live_trading_verdict
    resolve_xt_code = _xc.resolve_xt_code
    StockAccount = _xc.StockAccount
    MARKET_SH_CONVERT_5_CANCEL = _xc.MARKET_SH_CONVERT_5_CANCEL
    MARKET_SZ_CONVERT_5_CANCEL = _xc.MARKET_SZ_CONVERT_5_CANCEL
    # W11-B-6 (2026-09-24): 市价单类型扩展的五型常量 —— 同样在契约块内动态解析，
    # 保证 ``patch("...xttrader_client.MARKET_PEER_PRICE_FIRST", ...)`` 类拦截生效
    # （与上方两个 CONVERT_5_CANCEL 同款语义）。
    MARKET_SH_CONVERT_5_LIMIT = _xc.MARKET_SH_CONVERT_5_LIMIT
    MARKET_PEER_PRICE_FIRST = _xc.MARKET_PEER_PRICE_FIRST
    MARKET_MINE_PRICE_FIRST = _xc.MARKET_MINE_PRICE_FIRST
    MARKET_SZ_INSTBUSI_RESTCANCEL = _xc.MARKET_SZ_INSTBUSI_RESTCANCEL
    MARKET_SZ_FULL_OR_CANCEL = _xc.MARKET_SZ_FULL_OR_CANCEL
    logger = _xc.logger
    # J2 (2026-09-17): env 判定必须落在本契约块内 —— 上方 docstring 声明「从
    # xttrader_client 命名空间解析可被测试拦截的符号」，测试侧据此
    # ``patch("...xttrader_client.env_truthy_strict_one", ...)`` 控制实盘闸开合
    # （tests/ 内 86 处此类 patch，横跨 11 文件）。
    # 旧实现直连 ``from my_trader_pkg.env_utils import env_truthy_strict_one``，
    # 不经本契约 ⇒ 上述 patch 对**时钟闸**完全无效，闸的开合只由真实环境变量决定，
    # 测试行为随环境漂移（本机 conftest setdefault=1 / CI hft_perf_guard.yml=0）。
    # ``_xc.env_truthy_strict_one`` 与 ``env_utils`` 的是**同一函数对象**（xttrader_client
    # 即自 env_utils 导入），故生产行为逐字不变，仅恢复可拦截性。
    env_truthy_strict_one = _xc.env_truthy_strict_one

    # 实盘下单前接入统一时钟偏差闸；纸面/测试链路保持可运行。
    # R5-01 (2026-09-20): 闸状态存局部变量，供下方真实提交留痕复用同一判定。
    _live_gate_open = env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") or env_truthy_strict_one(
        "XTQUANT_ALLOW_LIVE_TRADING"
    )
    if _live_gate_open:
        _clock_skew_tracker.require_safe()

    from ._nt_compat import OrderSide

    from my_trader_pkg.adapters.xtquant.xttrader_convenience import confirm_booked_or_reject_nt

    order = command.order
    client_order_id = order.client_order_id
    instrument_id_str = str(order.instrument_id)  # pragma: no mutate
    ts_init = client._clock.timestamp_ns()  # pragma: no mutate

    # P1 移植 (2026-08-11): 提交→首回报 RTT 打点表（回调 accepted 时弹出）.
    # 表缺失（测试桩）→ 跳过; 超上限时按插入序弹出最旧一条（dict 保序）.
    _rtt_map = getattr(client, "_submit_ts_by_coid", None)
    _rtt_coid = str(client_order_id.value) if client_order_id is not None else ""
    if isinstance(_rtt_map, dict) and _rtt_coid:
        _rtt_map[_rtt_coid] = ts_init
        _rtt_max = int(getattr(client, "_SUBMIT_TS_MAX", 10_000) or 10_000)
        while len(_rtt_map) > _rtt_max:
            _oldest = next(iter(_rtt_map), None)
            if _oldest is None:
                break
            _rtt_map.pop(_oldest, None)

    def _evict_rtt() -> None:
        """XT-39 (2026-08-16): 本地拒单/结果未知路径弹出 RTT 打点条目.

        旧实现仅在 ORDER_REPORTED 回调弹出 —— 拒单/超时单永无回报，条目只能
        等待 10k LRU 驱逐（观测噪音 + 表污染）。
        """
        if isinstance(_rtt_map, dict) and _rtt_coid:
            _rtt_map.pop(_rtt_coid, None)

    side_str = "BUY" if order.side == OrderSide.BUY else "SELL"
    # T-6: 保留原始浮点以检测静默截断；非正数量本地 fail-close
    qty_raw = float(order.quantity.as_double())  # pragma: no mutate
    qty_int = int(qty_raw)  # pragma: no mutate

    price = 0.0  # pragma: no mutate
    if hasattr(order, "price") and order.price is not None:
        price = float(order.price.as_double())  # pragma: no mutate
    order_type_str = _extract_order_type(order, price)  # pragma: no mutate

    # R5-01 (2026-09-20): 真实资金提交留痕 —— 仅闸开（live）路径上报
    # SecurityEventAuditor（dry-run 为日常链路，不上报防噪声）。fail-safe：
    # 审计异常绝不影响下单主链。
    if _live_gate_open:
        _audit_live_submit(instrument_id_str, side_str, qty_int, price, order_type_str)

    # M-10: 入口审计 (下单尝试).
    client._write_audit(
        "xtquant_submit_order_attempt",
        {
            "coid": client_order_id.value if client_order_id else "",
            "inst": instrument_id_str,
            "side": side_str,
            "qty": qty_int,
            "price": price,
            "otype": order_type_str,
        },
        True,
    )

    # T-6 (audit 2026-07-24): 数量校验前移 —— 对齐便捷接口，避免无效单烧 Gate/EPG
    if qty_int <= 0:
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=f"非法 quantity: {qty_raw} (必须>0)",
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "qty_non_positive",
                "qty": qty_raw,
            },
            False,
            f"非法 quantity: {qty_raw}",
        )
        _inc_metric("xttrader_order_submit_total", "error")
        _evict_rtt()
        return False
    if abs(qty_raw - float(qty_int)) > 1e-9:
        logger.warning(
            "xtquant 下单数量小数静默截断: inst=%s raw=%s → qty_int=%s",
            instrument_id_str,
            qty_raw,
            qty_int,
        )
    # A 股买入整手：主板/创业板数量须为 100 的倍数；科创板 (688) ≥200 股可 1 股
    # 递增（P2-8 口径）。XT-09 (2026-08-16)：规则收敛为 converter.
    # validate_a_share_buy_lot 共享唯一实现（便捷链同口径接线），此处语义零变化。
    _lot_ok, _lot_reject_reason = (
        validate_a_share_buy_lot(instrument_id_str, qty_int) if side_str == "BUY" else (True, "")
    )
    if not _lot_ok:
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=_lot_reject_reason,
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "qty_lot_size",
                "qty": qty_int,
            },
            False,
            _lot_reject_reason,
        )
        _inc_metric("xttrader_order_submit_total", "error")
        _evict_rtt()
        return False
    # D4（申报数量契约差集审计 2026-09-28）：科创板单笔申报上限 fail-fast ——
    # 限价 ≤100,000 / 市价 ≤50,000（盘后定价另有 1,000,000 上限，由
    # after_hours 链路把关）。BUY/SELL 双向适用。此前 150,000 股科创限价单
    # 会一路走到 order_stock 才被柜台拒（烧 RPC + not_booked 假成功窗口）。
    _cap_kind = "market" if order_type_str == "MARKET" else "limit"
    _cap_ok, _cap_reason = validate_a_share_submit_cap(instrument_id_str, qty_int, _cap_kind)
    if not _cap_ok:
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=_cap_reason,
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "qty_max_submit",
                "qty": qty_int,
            },
            False,
            _cap_reason,
        )
        _inc_metric("xttrader_order_submit_total", "error")
        _evict_rtt()
        return False

    # ── BUG-001 对齐 CTP (GLM5.2 审计 P1-1): client_order_id 提交去重 ──
    # 防 ExecEngine 重投同一 SubmitOrder / 策略侧重发 → order_stock 双发 → 双倍开仓.
    # 置于所有 side-effect gate (尤其 Gate 3 EPG reserve) 之前: 重复单直接拒, 不预扣,
    # 不污染在途敞口. check+insert 之间无 await, 单事件循环内对并发派发原子.
    # getattr/isinstance 守卫与 _oid_to_coid 对称, 兼容未跑 __init__ 的测试替身.
    _coid_val = client_order_id.value if client_order_id is not None else ""
    _dedup = getattr(client, "_submitted_coids", None)
    if _coid_val and isinstance(_dedup, OrderedDict):
        if _coid_val in _dedup:
            from my_trader_pkg.common.uncertain_registry import UncertainRegistry

            uncertain = client._uncertain_orders if hasattr(client, "_uncertain_orders") else None
            if isinstance(uncertain, UncertainRegistry) and _coid_val in uncertain:
                # 重复请求不能把仍未知的原订单推进 REJECTED 终态。
                client._write_audit(
                    "xtquant_duplicate_unknown_coid",
                    {
                        "coid": _coid_val,
                        "inst": instrument_id_str,
                        "status": "UNKNOWN",
                        "retryable": False,
                    },
                    False,
                    "重复提交已阻止，原订单继续等待柜台对账",
                )
                return False
            client.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                reason=f"重复 client_order_id(去重拦截): {_coid_val}",
                ts_event=ts_init,
            )
            logger.warning("[BUG-001] xtquant 重复提交拦截: coid=%s", _coid_val)
            client._write_audit(
                "xtquant_duplicate_coid",
                {"coid": _coid_val, "inst": instrument_id_str},
                False,
                "duplicate client_order_id",
            )
            _inc_metric("xttrader_order_submit_total", "duplicate_coid")
            return False
        _dedup[_coid_val] = None
        _max = getattr(client, "_SUBMITTED_COIDS_MAX", 10_000)
        while len(_dedup) > _max:
            _dedup.popitem(last=False)

    # ── P0-B B5 ④ (2026-08-09): 同标的存在不确定单 → 拒新单 (fail-closed) ──
    # 崩溃恢复场景：若同标的前一笔订单处于「结果未知」不确定态（下单/撤单 RPC
    # 超时未确证 —— 可能已入册柜台），新单禁止下发，等待权威回报/对账确认接触，
    # 避免同标的重复下单 / 敞口失真。getattr 兜底兼容未跑 __init__ 的测试替身。
    _uncertain_gate = getattr(client, "_check_xtuncertain_gate", None)
    if callable(_uncertain_gate):
        # 防御：spec 型 MagicMock 替身的 gate 返回 Mock 不可解包 —— 视为未阻断
        # （真实实现恒返回 (bool, reason) 二元组；此处仅兜底兼容测试替身）。
        try:
            _u_blocked, _u_reason = _uncertain_gate(instrument_id_str, side_str, client_order_id)
        except (TypeError, ValueError):
            _u_blocked, _u_reason = False, ""
        if _u_blocked:
            client.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                reason=f"风控拦截: {_u_reason}",
                ts_event=ts_init,
            )
            client._write_audit(
                "xtquant_submit_order_rejected",
                {
                    "coid": client_order_id.value if client_order_id else "",
                    "inst": instrument_id_str,
                    "stage": "uncertain_gate",
                    "side": side_str,
                    "qty": qty_int,
                },
                False,
                _u_reason,
            )
            _inc_metric("xttrader_order_submit_total", "uncertain_blocked")
            # R3-T6 同口径：gate 拒绝 = 未送达柜台，回滚去重登记允许合法重派.
            if _coid_val and isinstance(_dedup, OrderedDict):
                _dedup.pop(_coid_val, None)
            _evict_rtt()
            return False

    # ── B-3 (2026-06-19): 急停常驻拦截 ──
    # emergency_stop / 日亏·回撤熔断触发后, 所有新单一律 fail-closed 拒绝
    # (在"撤单+停策略"之外的纵深防御; 与 huaxin execution._submit_order_impl 对齐).
    from my_trader_pkg.risk.trading_halt import is_trading_halted

    _halted, _halt_reason = is_trading_halted()
    if _halted:
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=f"交易已急停(emergency_stop): {_halt_reason}",
            ts_event=ts_init,
        )
        logger.warning(
            "[B-3] xtquant 下单被急停拦截: inst=%s side=%s qty=%s reason=%s",
            instrument_id_str,
            side_str,
            qty_int,
            _halt_reason,
        )
        # XA-G1-04 (20260915): 急停拒单补审计+metric —— 旧实现是唯一两者皆无的
        # gate 拒绝路径, 急停期间拒单不进 commands.log 审计流。
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "side": side_str,
                "qty": qty_int,
                "stage": "trading_halted",
            },
            False,
            f"交易已急停(emergency_stop): {_halt_reason}",
        )
        _inc_metric("xttrader_order_submit_total", "halted")
        # R3-T6 修复 (audit round3): gate 拒绝同属「未送达柜台」, 回滚去重登记
        # 允许合法重派 (与 order_stock 异常路径 :2125 对齐; oid<0 柜台定性拒单
        # 刻意不回滚, 保留登记防重发).
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        return False

    # ── Gate 0: XTQUANT_ALLOW_LIVE_TRADING + 账号级模拟白名单 (audit I-1) ──
    # audit/#275 M-03 (engine_assembly) + M-4 (configs): flag 严格 == "1"
    # 语义 (env_truthy_strict_one, 勿改宽松 env_bool —— "true"/"yes"/"on"
    # 误写不得放真单).
    # audit I-1 (2026-08-15 仿真链路预审, P1): 经单源
    # ``xtquant_live_trading_verdict`` 追加账号级区分 —— 配置
    # ``XTQUANT_SIM_ACCOUNT_IDS`` (CSV 模拟账号清单) 时仅放行清单内账号:
    # 仿真演练后忘关 flag + trader 误登实盘账号, 第一道防误下门仍拒
    # (仿真↔实盘边界不再依赖「登录哪个账号」的人工纪律).
    # private_getattr 清偿 (2026-11-14): 改读客户端公有只读属性 broker_account_id
    # （柜台账号文本；实现仍读同一私有槽并兜底空串，鸭子替身缺属性时与旧
    # 三参 getattr 的空串默认逐字一致）。
    _gate0_account = str(getattr(client, "broker_account_id", "") or "")
    _gate0_ok, _gate0_cause = xtquant_live_trading_verdict(_gate0_account)
    if not _gate0_ok:
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=f"{_gate0_cause}，真实下单已禁用（安全门控）",
            ts_event=ts_init,
        )
        logger.warning(
            "xtquant 下单被真单门控拦截: inst=%s side=%s qty=%s account=%s cause=%s",
            instrument_id_str,
            side_str,
            qty_int,
            _gate0_account,
            _gate0_cause,
        )
        # M-10: Gate 0 拦截审计 (合规留痕).
        client._write_audit(
            "xtquant_submit_order_gate0_blocked",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "side": side_str,
                "qty": qty_int,
                "account": _gate0_account,
            },
            False,
            _gate0_cause,
        )
        _inc_metric("xttrader_order_submit_total", "gate_rejected")
        # R3-T6 修复: gate 拒绝回滚去重登记 (同急停分支注释).
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        return False

    # ── Gate 1: 连接状态 ──
    # audit 2026-08-14（B 组预审 B-4）：补账号状态联动 —— on_account_status 收到
    # 异常状态时置 _account_status_ok=False 并告警「已联动 Gate1 拒单」，但旧实现
    # 该检查只在便捷路径的 _is_trader_ready 里，NT 主路径此 gate 只查连接状态，
    # 告警文案与实际行为不符。此处对齐（getattr 默认 True 兼容测试替身）。
    # 注：撤单路径刻意不联动（账号异常时仍允许撤单降风险），与告警「拒单」语义一致。
    _gate1_state_bad = client._trader_reconnect_state not in ("CONNECTED",)
    _gate1_account_bad = not getattr(client, "_account_status_ok", True)
    if _gate1_state_bad or _gate1_account_bad:
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason="xttrader 未连接或账号状态异常",
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "gate1_connected",
                "state": client._trader_reconnect_state,
                "account_status_ok": not _gate1_account_bad,
            },
            False,
            "xttrader 未连接或账号状态异常",
        )
        _inc_metric(
            "xttrader_order_submit_total",
            "not_connected" if _gate1_state_bad else "account_status",
        )
        # R3-T6 修复: gate 拒绝回滚去重登记 (同急停分支注释).
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        return False

    # ── Gate 1.5: 运行期补注册合约只供行情（2026-11-24 用户裁决「只给行情，不放开下单」）──
    # 只拦 NT 标准下单面（策略单 / 条件单 / 算法子单都经此）：这些单依赖 NT cache 里的
    # 合约，补注册前对该标的本就构不出单。便捷通道（平仓 / 一键全平 / 盘后等）不依赖
    # cache，补注册前后行为不变，故不在共用风控链里拦，离场通道不受影响。
    from my_trader_pkg.adapters.common.market_only_instruments import (
        is_market_only,
        market_only_reject_reason,
    )

    if is_market_only(instrument_id_str):
        _mo_reason = market_only_reject_reason(instrument_id_str)
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=_mo_reason,
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "gate1_5_market_only",
                "side": side_str,
                "qty": qty_int,
                "price": price,
            },
            False,
            _mo_reason,
        )
        _inc_metric("xttrader_order_submit_total", "market_only")
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        return False

    # ── Gate 2: 价格涨跌停校验 ──
    if not client._validate_order_price(order, side_str, order_type_str, ts_init, client_order_id):
        # M-10: Gate 2 价格校验拦截审计 (与 huaxin do_audit on every reject
        # 同口径; _validate_order_price 内部已 generate_order_rejected,
        # 这里只补 commands.log 留痕).
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "gate2_price_validation",
                "side": side_str,
                "qty": qty_int,
                "price": price,
            },
            False,
            "价格涨跌停校验失败",
        )
        _inc_metric("xttrader_order_submit_total", "price_rejected")
        # R3-T6 修复: gate 拒绝回滚去重登记 (同急停分支注释).
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        return False

    # ── Gate 3: 风控流水线（DailyLossGuard / EnginePositionGuard /
    #            NetExposureGuard / FatFingerGuard 等） ──
    passed, reason = client._pre_trade_risk_check(
        instrument_id_str=instrument_id_str,
        side=side_str,
        qty_int=qty_int,
        limit_price=price,
        order_type_str=order_type_str,
        # [P0] (PR #335 重审): NT 下单路径传入真实 client_order_id/strategy_id,
        # 让 ClientOrderId / SelfTrade guard 正确生效(对齐华鑫).
        client_order_id=client_order_id.value if client_order_id is not None else "",
        strategy_id=order.strategy_id.value if order.strategy_id is not None else "",
    )
    if not passed:
        # audit 2026-08-15（D 组预审 D-9）：pipeline 拒单 = 未送达柜台，释放 EPG 预扣
        # （对齐华鑫 P0-12 补偿）—— EPG 在 pipeline 顺序靠前（reserve 后 DLG/NEG 拒），
        # 不释放则预扣残留至 60s TTL，窗口内同标的合法单（含止损 SELL）被保守误拒。
        client._release_epg_on_local_reject(instrument_id_str, client_order_id)
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=f"风控拦截: {reason}",
            ts_event=ts_init,
        )
        logger.warning(
            "xtquant 下单被风控拦截: inst=%s side=%s qty=%s reason=%s",
            instrument_id_str,
            side_str,
            qty_int,
            reason,
        )
        # M-10: Gate 3 风控 pipeline 拦截审计.
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "gate3_risk_pipeline",
                "side": side_str,
                "qty": qty_int,
                "price": price,
            },
            False,
            f"风控拦截: {reason}",
        )
        _inc_metric("xttrader_order_submit_total", "risk_rejected")
        # R3-T6 修复: gate 拒绝回滚去重登记 (同急停分支注释).
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        return False

    # B12 动态审计：订单提交事件
    # XT-41 (2026-08-16): emit 点从函数入口下移到全部 gate 通过之后 —— 入口版
    # 会把 dry-run/急停/风控拦截的提交也记为 ORDER_SUBMITTED（与静态审计
    # attempt 事件语义重叠失真，审计流水把「尝试」冒充「提交」）。
    try:
        from my_trader_pkg.common.dyn_audit import CAT_ORDER, SEV_INFO, get_dyn_audit_emitter

        get_dyn_audit_emitter().emit(
            category=CAT_ORDER,
            event="ORDER_SUBMITTED",
            severity=SEV_INFO,
            payload={
                "coid": str(client_order_id),
                "inst": instrument_id_str,
                "side": side_str,
                "qty": qty_int,
                "price": price,
                "otype": order_type_str,
                "venue": "xtquant",
            },
        )
    except Exception:
        logger.debug("动态审计投递失败按不阻断下单继续: coid=%r", client_order_id, exc_info=True)
        pass

    # ── 发送订单 ──
    side = STOCK_BUY if order.side == OrderSide.BUY else STOCK_SELL
    _xt_code = resolve_xt_code(order.instrument_id)
    # R3-2 修复 (audit round3 2026-05-29): NT 层市价单不能硬编码 FIX_PRICE(限价)+
    # price=0.0 —— 那是零价限价单, 柜台必拒/畸形 → 市价单静默失败(止损/强平单不触发
    # = 资金风险). 按场地映射 A 股"五档即时成交剩余撤销"市价类型, 对齐便捷接口
    # submit_market_order; 限价单仍 FIX_PRICE + 真实 price.
    if order_type_str == "MARKET":
        # W11-B-6 (2026-09-24): 市价类型透传 —— NT Order 的 ``tags`` 携带
        # ``market_kind:<KIND>`` 时按该类型下单（对手方最优 / 本方最优 / 最优五档
        # 即成剩转限价 / 即时成交剩余撤销 / 全额成交或撤销），**无标记则仍是
        # 「五档即时成交剩余撤销」**（扩展前行为逐字不变）。fail-close 口径：
        #   ① .BJ / 未知场地（T-5）；② 多个 market_kind tag = 意图冲突；
        #   ③ 该市场无此类型 or SDK 缺该常量（BUG-T1 同口径）。
        _market_kind = extract_market_kind(getattr(order, "tags", None))
        _market = market_of_xt_code(_xt_code)
        if _market is None or _market_kind == MARKET_KIND_CONFLICT:
            # T-5 (audit 2026-07-24): 仅 SH/SZ 有明确市价类型；.BJ 等不得
            # 落入 else→SZ（柜台行为未定义）。Gate 3 已 reserve 时同步释放。
            # W11-B-6 复审修订 (2026-09-24): 两种拒因分开留痕 —— 「场地不支持」
            # 与「标记冲突」是不同故障面（前者是业务边界，后者是调用方传参
            # 错误），共用一个 stage 会让审计/告警无法区分。
            # 判定次序：**场地优先**。「非 SH/SZ 场地」是更根本的拒因
            # （即便 tag 不冲突也一样拒），故 stage 取场地类；但「标签也冲突」
            # 这一事实仍以 kind_conflict 字段落进审计，避免它被完全掩盖
            # （BJ 单被误加两个 market_kind tag 属调用方 bug，需可查）。
            _kind_conflict = _market_kind == MARKET_KIND_CONFLICT
            if _market is None:
                _reject_stage = "bj_market_unsupported"
                _reject_reason = f"北交所/未知交易所市价单不支持 (code={_xt_code})，请改限价单"
                if _kind_conflict:
                    _reject_reason += "；且市价类型标记冲突"
            else:
                _reject_stage = "market_kind_conflict"
                _reject_reason = (
                    "市价类型标记冲突 (同一订单多个 market_kind tag)，"
                    "无法判定撮合方式，请只保留一条"
                )
            client._release_epg_on_local_reject(instrument_id_str, client_order_id)
            # P2-3 修复 (audit 2026-07-26): 本地拒单=未送达柜台, 回滚去重登记
            # 允许改限价单合法重派 (与 R3-T6 gate 拒绝回滚同一不变式).
            if _coid_val and isinstance(_dedup, OrderedDict):
                _dedup.pop(_coid_val, None)
            client.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                reason=_reject_reason,
                ts_event=ts_init,
            )
            client._write_audit(
                "xtquant_submit_order_rejected",
                {
                    "coid": client_order_id.value if client_order_id else "",
                    "inst": instrument_id_str,
                    "stage": _reject_stage,
                    # W11-B-6: 冲突事实独立成字段 —— stage 取场地类时它不会被掩盖。
                    "kind_conflict": _kind_conflict,
                },
                False,
                _reject_reason,
            )
            _inc_metric("xttrader_order_submit_total", "error")
            _evict_rtt()
            return False
        price_type = market_price_type_for_xt_code(
            _xt_code,
            sh=MARKET_SH_CONVERT_5_CANCEL,
            sz=MARKET_SZ_CONVERT_5_CANCEL,
            kind=_market_kind or DEFAULT_MARKET_KIND,
            # 无 tag（_market_kind is None）时不构造扩展表 ⇒ 走上方 sh/sz 旧路径，
            # 与扩展前实现逐字等价（零行为变化）。
            extended=(
                {
                    "MARKET_SH_CONVERT_5_LIMIT": MARKET_SH_CONVERT_5_LIMIT,
                    "MARKET_PEER_PRICE_FIRST": MARKET_PEER_PRICE_FIRST,
                    "MARKET_MINE_PRICE_FIRST": MARKET_MINE_PRICE_FIRST,
                    "MARKET_SZ_INSTBUSI_RESTCANCEL": MARKET_SZ_INSTBUSI_RESTCANCEL,
                    "MARKET_SZ_FULL_OR_CANCEL": MARKET_SZ_FULL_OR_CANCEL,
                }
                if _market_kind
                else None
            ),
        )
        if price_type is None:
            # W11-B-6 新增拒单分支：市场支持市价但**不支持该类型**
            # （如沪市无「全额成交或撤销」）—— 静默降级成默认类型会让客户拿到
            # 与意图不同的撮合方式，必须本地 fail-close（未送达柜台，同 BJ 口径）。
            _kind_reason = (
                f"市价类型 {_market_kind} 在当前市场不支持 (code={_xt_code})，"
                f"请改限价单或改用默认市价类型"
            )
            client._release_epg_on_local_reject(instrument_id_str, client_order_id)
            if _coid_val and isinstance(_dedup, OrderedDict):
                _dedup.pop(_coid_val, None)
            client.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                reason=_kind_reason,
                ts_event=ts_init,
            )
            client._write_audit(
                "xtquant_submit_order_rejected",
                {
                    "coid": client_order_id.value if client_order_id else "",
                    "inst": instrument_id_str,
                    "stage": "market_kind_unsupported",
                    "market_kind": _market_kind,
                },
                False,
                _kind_reason,
            )
            _inc_metric("xttrader_order_submit_total", "error")
            _evict_rtt()
            return False
        # BUG-T1 修复: price_type <= 0 说明 SDK 缺少市价类型常量(fallback=-1)，
        # 直接发给柜台行为未定义，必须 fail-close 拒单
        if price_type <= 0:
            _pt_reason = f"市价单价格类型常量缺失 (price_type={price_type})，拒绝下单"
            client._release_epg_on_local_reject(instrument_id_str, client_order_id)
            # P2-3 修复: 同 BJ 分支 —— 本地 fail-close 拒单回滚去重登记.
            if _coid_val and isinstance(_dedup, OrderedDict):
                _dedup.pop(_coid_val, None)
            client.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                reason=_pt_reason,
                ts_event=ts_init,
            )
            # W11-B-6 复审修订 (2026-09-24): 本分支原先**既不写审计也不计指标**
            # （BUG-T1 时代只有默认路径可达，噪音低）。市价类型扩展后它成为
            # 「客户显式指定了 market_kind 却被拒」的**用户可见路径**，
            # 无留痕会让这类拒单在排障时不可见。补齐审计与指标，口径与
            # 上方两条拒单分支对齐。
            client._write_audit(
                "xtquant_submit_order_rejected",
                {
                    "coid": client_order_id.value if client_order_id else "",
                    "inst": instrument_id_str,
                    "stage": "market_price_type_const_missing",
                    "market_kind": _market_kind,
                },
                False,
                _pt_reason,
            )
            _inc_metric("xttrader_order_submit_total", "error")
            _evict_rtt()
            return False
        if _market_kind:
            # W11-B-6 可观测性：显式指定了类型才留痕（默认路径不新增 I/O，
            # 保持扩展前调用序列逐字一致）。
            client._write_audit(
                "xtquant_market_kind_resolved",
                {
                    "coid": client_order_id.value if client_order_id else "",
                    "inst": instrument_id_str,
                    "market_kind": _market_kind,
                    "price_type": price_type,
                },
                True,
            )
        price = 0.0  # 市价单 price 不参与撮合, 由价格类型决定
    elif order_type_str == "LIMIT":
        price_type = FIX_PRICE
    else:
        # P2-7 修复 (audit 2026-07-26): 非 LIMIT/MARKET 白名单类型 (STOP_LIMIT /
        # TRAILING_STOP / ICEBERG 等 NT 高级单) 此前落入 else → 按 FIX_PRICE +
        # price=0 发**零价限价单** (柜台必拒/畸形, 且止损语义完全丢失)。改为本地
        # fail-close 拒单写明原因; 同步释放 EPG 预扣 + 回滚去重登记 (未送达柜台,
        # 与上方 BJ 市价分支同口径).
        _otype_reason = (
            f"不支持的订单类型: {order_type_str} (xtquant 通道仅支持 LIMIT/MARKET, "
            f"高级单请由策略层拆为限价/市价)"
        )
        client._release_epg_on_local_reject(instrument_id_str, client_order_id)
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=_otype_reason,
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "order_type_not_supported",
                "otype": order_type_str,
            },
            False,
            _otype_reason,
        )
        _inc_metric("xttrader_order_submit_total", "error")
        return False

    acc = StockAccount(client._account_id, "STOCK")
    # T-2 Phase 0: order_stock 返回前预登记 remark→coid，覆盖竞态回调窗口
    _pending = getattr(client, "_pending_submit_by_remark", None)
    if not isinstance(_pending, dict):
        _pending = {}
        with contextlib.suppress(Exception):
            client._pending_submit_by_remark = _pending
    if client_order_id is not None:
        _pending[client_order_id.value] = client_order_id
    _rpc_pool = getattr(client, "_xt_rpc_pool", None)
    # R3-T3 修复 (audit round3): RPC 提交前登记在途占位 —— _cancel_order 映射
    # miss 且命中本表时有界等待本事件; 各出口 (_finish_inflight) 负责 pop+set.
    _inflight = getattr(client, "_inflight_submits", None)
    _inflight_evt: asyncio.Event | None = None
    # mypy 闭包窄化: isinstance 判定结果绑定独立变量供 _finish_inflight 使用.
    _inflight_dict: dict[str, asyncio.Event] | None = (
        _inflight if isinstance(_inflight, dict) else None
    )
    if client_order_id is not None and _inflight_dict is not None:
        _inflight_evt = asyncio.Event()
        _inflight_dict[client_order_id.value] = _inflight_evt

    def _finish_inflight() -> None:
        if client_order_id is not None and _inflight_evt is not None and _inflight_dict is not None:
            _inflight_dict.pop(client_order_id.value, None)
            _inflight_evt.set()

    # R3-T5 修复: 代际快照 —— RPC 在途期间断连/重连升代后, 丢弃陈旧登记.
    _gen = getattr(client, "_rpc_generation", 0)
    # P1-2 修复 (静态审查 2026-07-26): 下单 RPC wait_for 上限 (秒); getattr
    # 兜底对未跑 __init__ 的既有测试替身透明, 默认值对齐 schema
    # xtquant.order_rpc_timeout_sec. isinstance 数值兜底: 裸 MagicMock 鸭子
    # 客户端属性访问返回 Mock, 直接进 wait_for 会 TypeError (已实测).
    # private_getattr 清偿 (2026-11-14): 改读客户端公有只读属性
    # order_rpc_timeout_sec（实现仍读同一私有槽并兜底 10.0）。
    _order_rpc_timeout = getattr(client, "order_rpc_timeout_sec", 10.0)
    if not isinstance(_order_rpc_timeout, (int, float)):
        _order_rpc_timeout = 10.0

    # P0-B B3 (2026-08-09): 发送前持久化订单快照（venue=XTQUANT）—— 引擎崩溃重启后
    # 本地有未决记录，崩溃恢复据此向柜台对账重建终态。置于 order_stock 发送前、
    # 所有 gate 均已通过之后。持久化失败不阻断热路径（persist_xt_order_snapshot
    # 内部审计留痕）。getattr 兜底兼容未跑 __init__ 的测试替身。
    _build_rec = getattr(client, "_build_xt_order_record", None)
    if callable(_build_rec):
        _sym = instrument_id_str.split(".")[0] if "." in instrument_id_str else instrument_id_str
        _exch = instrument_id_str.split(".")[-1] if "." in instrument_id_str else ""
        client.persist_xt_order_snapshot(
            _build_rec(
                client_order_id=client_order_id,
                instrument_id=order.instrument_id,
                symbol=_sym,
                exchange=_exch,
                market_id="",
                side=side_str,
                qty=qty_int,
                price=price,
                order_type=order_type_str,
                strategy_id=order.strategy_id,
                status="SUBMITTING",
            )
        )

    # 行情→指令 e2e 打点 (2026-09-08, hx_quote_to_order_latency_ms):
    # 全部闸门 (Gate 0–3 / 去重 / 不确定单 / 数量 / 整手) 已通过、即将
    # order_stock RPC —— 该标的最近一条成功转换 tick 的交易所时间 → 本单
    # 发送时刻。列表通道逐腿复用 submit_order_impl, 自动覆盖; 本地拒单
    # 路径在 return False 前不采样。观测失败静默 (不拖垮交易热路径)。
    _observe_quote_to_order(instrument_id_str, client._clock.timestamp_ns())

    def _record_unknown(kind: str, detail: str) -> None:
        # 持久化 SUBMITTING 记录与去重均保留，回调/柜台对账负责结束未知状态。
        client._register_xtquant_uncertain(client_order_id, instrument_id_str, kind=kind)
        logger.critical(
            "xtquant 下单结果未知: coid=%s inst=%s %s", client_order_id, instrument_id_str, detail
        )
        _send_unknown_result_alert(client, "xtquant 下单结果未知", detail)

    _rpc_dispatched = False
    try:
        # 提交结果未知前就固定预占；后续明确拒绝仍走既有本地回滚。
        from my_trader_pkg.adapters.xtquant.xttrader_risk import XtQuantRiskMixin

        XtQuantRiskMixin._mark_risk_reserves_submitted(client, instrument_id_str, client_order_id)
        # T-2 Phase 1+2: 同步 order_stock 丢专用 RPC 池，避免阻塞事件循环
        # P1-2: wait_for 有界等待 —— SDK 同步 RPC 无超时 (xttrader.py
        # common_op_sync_with_seq 裸 future.result()), 断连时挂起的 cbs
        # 无人 resolve, 裸 run_in_executor 会永久占死 1-worker RPC 池
        # (后续下单/撤单全排队) 并永久泄漏本 asyncio task。
        rpc_future = client._loop.run_in_executor(
            _rpc_pool,
            functools.partial(
                client._xt_trader.order_stock,
                acc,
                _xt_code,
                side,
                qty_int,
                price_type,
                price,
                build_xt_strategy_name(order.strategy_id.value),
                client_order_id.value if client_order_id else "",
            ),
        )
        _rpc_dispatched = True
        oid = await asyncio.wait_for(rpc_future, timeout=_order_rpc_timeout)
    except asyncio.CancelledError:
        _finish_inflight()  # ND-2: cancel_futures → CancelledError 绕过下方 except
        if _rpc_dispatched:
            _record_unknown("submit_cancelled", "等待 RPC 的任务被取消，柜台送达状态未知")
        raise
    except TimeoutError:
        # P1-2 修复: 下单 RPC 超时 = 「结果未知」—— SDK 工作线程可能仍将订单
        # 送达柜台 (超时只是本地不再等待), 也可能根本没发出。语义边界:
        #   结果未知 ≠ 失败 —— **不得**走下方通用异常的「未送达柜台」善后:
        #   generate_order_rejected 会让策略误以为单已死, 实际可能已入册
        #   → 策略重发造成重复下单 / 敞口失真 (资金风险); EPG 预扣同理保留
        #   (敞口可能真实存在，仅权威终态及成交入账确认后释放)。
        #   结果未知 ≠ 成功 —— **不得**登记 _order_id_map/_oid_to_coid: 未证实
        #   的 oid 映射是假成功, 会让撤单/对账拿到幻觉句柄。
        # 处置: 保留 _submitted_coids dedup 登记 (策略重投同 coid 被 duplicate
        # 拦截, 防可能已入册的单被重复下发, 对齐 oid<0「保留登记防重发」);
        # critical 日志 + 失败审计 + 运维告警; 订单终态由柜台 on_stock_order
        # 回调 / 心跳重连后的 _recover_order_state_after_reconnect 对账重建
        # (柜台是权威源)。在途线程无法抢占取消, 其迟到的返回由 _rpc_generation
        # 代际守卫与无映射状态自然丢弃。
        _finish_inflight()
        _evict_rtt()
        logger.critical(
            "xtquant 下单 RPC 超时 (结果未知, 订单可能已入册): coid=%s inst=%s "
            "qty=%s — 不登记映射/不拒单/不释放预扣, 待柜台回调或重连对账兜底",
            client_order_id,
            instrument_id_str,
            qty_int,
        )
        client._write_audit(
            "xtquant_submit_order_timeout",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "side": side_str,
                "qty": qty_int,
                "price": price,
                "stage": "order_stock_rpc_timeout",
            },
            False,
            "order_stock RPC 超时: 结果未知 (可能已入册), 禁止拒单/映射登记",
        )
        # P0-B B3 (2026-08-09): 下单 RPC 超时 =「结果未知」→ 登记不确定单。
        # 同标的后继新单会被 _check_xtuncertain_gate 拒（fail-closed），等待柜台
        # 权威回报（on_stock_order/on_stock_trade）或崩溃恢复对账解除登记。
        with contextlib.suppress(Exception):
            client._register_xtquant_uncertain(
                client_order_id, instrument_id_str, kind="submit_timeout"
            )
        _inc_metric("xttrader_order_submit_total", "timeout")
        # R3-3 同口径: 资金安全级事件必须主动运维告警 (不只被动留痕).
        _send_unknown_result_alert(
            client,
            "xtquant 下单 RPC 超时 (结果未知)",
            f"账户 {client._account_id} order_stock 超过 "
            f"{_order_rpc_timeout}s 未返回: coid={client_order_id} "
            f"inst={instrument_id_str} qty={qty_int}. 订单可能已入册柜台, "
            f"本地未登记映射/未拒单; 请人工核对柜台委托状态, 终态由柜台 "
            f"回调/重连对账兜底.",
        )
        return False
    except Exception as e:
        # P2-4 修复 (audit 2026-07-26): 补 _finish_inflight —— 此前仅
        # CancelledError 分支释放, 通用异常路径 _inflight_submits 占位残留
        # → 同 coid 后续 _cancel_order 有界等待空转 (对齐上方 CancelledError 分支).
        _finish_inflight()
        if _rpc_dispatched:
            _evict_rtt()
            if isinstance(e, UnknownOutcome):
                _record_unknown("submit_unknown", str(e))
                client._write_audit(
                    "xtquant_submit_order_unknown",
                    {
                        "coid": client_order_id.value if client_order_id else "",
                        "inst": instrument_id_str,
                        "status": "UNKNOWN",
                        "retryable": False,
                        "stage": "order_stock_reconciliation",
                        "details": e.details,
                    },
                    False,
                    str(e),
                )
            else:
                _record_unknown("submit_exception", str(e))
            _inc_metric(
                "xttrader_order_submit_total",
                "unknown" if isinstance(e, UnknownOutcome) else "error",
            )
            return False
        # 派发前本地异常有未送达证据，可以清持久化与预占。
        _try_update_persist_rejected(client, client_order_id)
        # BUG-001 对齐 CTP: order_stock 抛异常 = 未送达柜台, 回滚去重登记允许合法重试
        # (对齐 CTP execution.py 组单失败 _submitted_coids.pop). oid<0 是柜台定性拒单,
        # 不回滚(保留登记防重发).
        if _coid_val and isinstance(_dedup, OrderedDict):
            _dedup.pop(_coid_val, None)
        _evict_rtt()
        # T-3: 本地拒单无柜台终态回调 → 立即释放 Gate 3 EPG 预扣
        client._release_epg_on_local_reject(instrument_id_str, client_order_id)
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason=f"xttrader order_stock 异常: {e}",
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "order_stock_exception",
            },
            False,
            f"{e}",
        )
        _inc_metric("xttrader_order_submit_total", "error")
        return False
    finally:  # T-2 Phase 0: 无论成败都清预登记（成功路径 _oid_to_coid 已/将承接）
        if client_order_id is not None and isinstance(_pending, dict):
            _pending.pop(client_order_id.value, None)

    if not isinstance(oid, int) or isinstance(oid, bool) or oid == 0 or oid < -1:
        _finish_inflight()
        _evict_rtt()
        _record_unknown("submit_invalid_result", f"SDK 返回未定义订单编号: {oid!r}")
        return False

    if oid == -1:
        _finish_inflight()
        _evict_rtt()
        # C-T-04: order_stock 返回负 oid = 柜台定性拒单，清持久化记录。
        _try_update_persist_rejected(client, client_order_id)
        # T-3: oid<0 本地定性拒单，同样无回调 → 释放 EPG
        client._release_epg_on_local_reject(instrument_id_str, client_order_id)
        client.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=client_order_id,
            reason="xttrader order_stock 返回 -1",
            ts_event=ts_init,
        )
        client._write_audit(
            "xtquant_submit_order_rejected",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "stage": "order_stock_neg_oid",
                "oid": oid,
            },
            False,
            "xttrader order_stock 返回 < 0",
        )
        _inc_metric("xttrader_order_submit_total", "error")
        return False

    if getattr(client, "_rpc_generation", 0) != _gen:
        # R3-T5 修复: RPC 在途期间断连/重连已升代清表 —— 丢弃陈旧 session 的
        # oid 登记; 订单是否真到柜台不可知, 由重连恢复的柜台查询重建权威映射.
        _finish_inflight()
        _evict_rtt()
        # XT-38 (2026-08-16): stale generation = 结果未知（订单是否真到柜台不可知）
        # —— 与超时分支同口径登记 uncertain 单，防同标的重复下单（对齐 submit_timeout）。
        with contextlib.suppress(Exception):
            client._register_xtquant_uncertain(
                client_order_id, instrument_id_str, kind="submit_stale_generation"
            )
        logger.warning(
            "xtquant 下单 RPC 返回时代际已变更 (断连/重连), 丢弃陈旧登记: coid=%s oid=%s",
            client_order_id,
            oid,
        )
        client._write_audit(
            "xtquant_submit_order_stale_generation",
            {
                "coid": client_order_id.value if client_order_id else "",
                "inst": instrument_id_str,
                "oid": oid,
            },
            False,
            "stale generation, registration dropped",
        )
        _inc_metric("xttrader_order_submit_total", "stale_generation")
        # XA-G1-03 (20260915): 结果未知级事件必须主动告警(R3-3, 旧实现无告警)。
        _send_unknown_result_alert(
            client,
            "xtquant 下单 RPC 陈旧代际 (结果未知)",
            f"账户 {client._account_id} order_stock 返回时连接已升代: "
            f"coid={client_order_id} oid={oid} inst={instrument_id_str} qty={qty_int}. "
            f"订单是否真到柜台不可知, 已登记 uncertain 单; "
            f"终态由重连恢复对账兜底, 请人工核对.",
        )
        return False

    # LIVE-B2: oid>0 ≠ 已入册（闭市假成功）—— 未入册按「未送达柜台」拒单善后
    if not await confirm_booked_or_reject_nt(client, acc, oid, order, client_order_id):
        _evict_rtt()
        return False

    client._order_id_map[client_order_id] = oid
    # R3-9 修复: 同步登记反查表 (柜台委托编号 → NT client_order_id) 供回调还原
    # 真实 coid; getattr/isinstance 守卫与 _recover_client_order_id 对称兼容替身.
    _omap = getattr(client, "_oid_to_coid", None)
    if isinstance(_omap, dict) and client_order_id is not None:
        _omap[str(oid)] = client_order_id
    # R3-T3: 映射登记完成后才释放在途等待者 (同事件循环无线程交错,
    # cancel 醒来必能查到映射).
    _finish_inflight()
    # M-10: 下单成功留痕.
    client._write_audit(
        "xtquant_submit_order_success",
        {
            "coid": client_order_id.value if client_order_id else "",
            "inst": instrument_id_str,
            "side": side_str,
            "qty": qty_int,
            "price": price,
            "oid": oid,
        },
        True,
    )
    _inc_metric("xttrader_order_submit_total", "ok")
    return True


def should_skip_oto_child(
    order: object,
    siblings: object = (),
    cache: object | None = None,
) -> bool:
    """镜像 emulator 列表路径：父单为 OTO 的子腿不得立刻 ``order_stock``.

    规则（与 ``execution/emulator.pyx`` ``_handle_submit_order_list`` 对齐）：
    - 无 ``parent_order_id`` → 不跳过；
    - 父单在本列表或 Cache 中且 ``contingency_type == OTO`` → 跳过；
    - 父单找不到且本腿是 OUO → **fail-closed 跳过**（禁止入场前裸挂 TP/SL）。
    """
    parent_id = getattr(order, "parent_order_id", None)
    if parent_id is None:
        return False
    parent = _parent_from_siblings(parent_id, siblings)
    if parent is None:
        parent = _parent_from_cache(parent_id, cache)
    if parent is not None:
        return _contingency_name(parent) == "OTO"
    return _contingency_name(order) == "OUO"


def _as_submit_order(order: object) -> object:
    """submit_order_impl 只读 ``command.order``；列表通道复用同一鸭子面."""
    return SimpleNamespace(order=order)


async def submit_order_list_impl(client: XtQuantLiveExecClient, command: object) -> None:
    """NT ``SubmitOrderList``：逐腿复用 ``submit_order_impl``，OTO 子腿跳过.

    不是柜台原生条件单，也不是批量原子单。每条仍走 Gate 0–3 + ``order_stock``。
    调用方（``XtQuantLiveExecClient._submit_order_list``）已持整表信号量，
    本函数**直接**调 ``submit_order_impl``，禁止再进 ``_submit_order``
    （默认 ``max_concurrent_orders=1``，套信号量会自锁）。
    """
    from my_trader_pkg.adapters.xtquant import xttrader_client as _xc

    logger = _xc.logger
    order_list = getattr(command, "order_list", None)
    orders = list(getattr(order_list, "orders", None) or ())
    # hasattr + 直读：避开三参私有 getattr（棘轮只减不增）。
    cache = client._cache if hasattr(client, "_cache") else None
    skipped: list[str] = []
    submitted: list[str] = []
    rejected: list[str] = []
    for order in orders:
        coid = getattr(getattr(order, "client_order_id", None), "value", "") or str(
            getattr(order, "client_order_id", "") or ""
        )
        if should_skip_oto_child(order, orders, cache):
            skipped.append(coid)
            logger.info(
                "xtquant 列表通道跳过 OTO 子腿 coid=%s（入场成交后再提交，禁止裸挂）",
                coid,
            )
            continue
        leg_ok = await submit_order_impl(client, _as_submit_order(order))
        if leg_ok:
            submitted.append(coid)
        else:
            rejected.append(coid)
    payload: dict[str, Any] = {
        "submitted": submitted,
        "skipped_oto_children": skipped,
        "total": len(orders),
    }
    if rejected:
        payload["rejected"] = rejected
    client._write_audit(
        "xtquant_submit_order_list",
        payload,
        not rejected,
    )
