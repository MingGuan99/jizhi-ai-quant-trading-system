"""日内亏损硬限制守卫.

在 HuaxinExecutionClient 层强制执行 max_daily_loss，不依赖策略层手动接入.
与项目规则 10.3 对齐：

  Layer 1 — 价格保护      : execution.py _validate_order_price()
  Layer 2 — 日内亏损硬限制  : 本模块（ExecutionClient 下单前校验）
  Layer 3 — 仓位限制       : EnginePositionGuard（Engine 级强制）
  Layer 4 — 熔断器         : circuit_breaker.py（订单失败率）

当日亏损达到上限后：
  - 所有新开仓/加仓被拒绝
  - 触发紧急停止（撤销所有未决订单 + 停止策略）
  - 通过 IPC 发布告警事件

环境变量
--------
- ``MT_RISK_MAX_DAILY_LOSS``      : 日内最大亏损（CNY 元，默认 50000.0）
- ``MT_RISK_DAILY_LOSS_AUTO_STOP``: 触发亏损上限后是否自动紧急停止（默认 "1"）
"""

from __future__ import annotations

import logging
import os
import threading
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any

import my_trader_pkg.position.position_tracker as position_tracker
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.position.position_tracker import PositionCostLedger
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.common.unknown import Unknown, is_unknown

# persistence 是 my_trader_pkg.engine 下的模块 (单包根 SPEC)。
# 这里把 ImportError 翻译成可执行的运维提示——交易守卫的 SQLite 持久化是
# 跨日盈亏接续的关键，缺它会让 Engine 重启后 DailyLossGuard 把上一日的累计
# 亏损当成 0 重新计算，硬限制被绕过.
try:
    from my_trader_pkg.engine.persistence import DailyPnlRepo
except ImportError as _imp_err:
    raise ImportError(
        "daily_loss_guard.py 依赖 ``my_trader_pkg.engine.persistence``，但导入失败："
        f"{_imp_err}.请确认运行环境的 sys.path 包含仓库根 my_trader/"
        "（通过入口脚本或 PYTHONPATH 注入）."
    ) from _imp_err

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger("hx.daily_loss")


def _data_gap_reasons() -> frozenset[str]:
    """「确定性数据缺口」类日结不可用原因（唯一源在 daily_return_writer；惰性导入防环）。"""
    from my_trader_pkg.risk.daily_return_keys import DATA_GAP_UNAVAILABLE_REASONS

    return DATA_GAP_UNAVAILABLE_REASONS


def _env_bool_reset_gate(name: str, default: bool = False) -> bool:
    """reset 门控读取环境变量；测试可故意让 env_utils 不可导入.

    ``monkeypatch.setitem(sys.modules, "env_utils", None)`` 会抛
    ``ModuleNotFoundError``（ImportError 子类），须在此兜底以免 autouse teardown 红。
    """
    try:
        from my_trader_pkg.env_utils import env_bool, scoped_env

        return env_bool(name, default)
    except ImportError:  # ModuleNotFoundError: import of env_utils halted; None in sys.modules
        value = os.environ.get(name)
        if value is None:
            return default
        return value.strip().lower() not in ("0", "false", "no", "off", "")


# C-19 修复：使用 configs 权威源
# §11 D：涨跌停取值唯一入口 + 期货乘数唯一入口 + 账本裸码↔全NTid 归一化(G0 横切 helper)。
# worst_loss 前向预判不再自读 rich_quote.lower_limit + 自做 `>0` 校验——那会被 CTP DBL_MAX
# 哨兵骗成 0;§11 D2 期货未实现盈亏经 get_multiplier 显式注入 NT cache 取乘数(禁硬编码乘数
# 表);期货标的经 resolve_full_instrument_id(#443)把账本裸码补 venue 后缀再查行情/乘数。
from my_trader_pkg.adapters.common.futures_helpers import (
    get_multiplier,
    get_price_limits,
    is_futures,
    resolve_full_instrument_id,
)
from my_trader_pkg.market.market_data_view import get_market_data_view as _get_market_data_view
from my_trader_pkg.env_utils import scoped_env


class DailyLossGuard(AbstractGuard):
    """日内亏损硬限制守卫.

    线程安全，在 ExecutionClient 的 _submit_order 热路径上使用.

    浮动盈亏追踪（mark-to-market）：
      ``check_unrealized_breach()`` 由行情回调周期触发，内部通过
      ``MarketDataView`` 查询最新价格，将 realized + unrealized 合并计算，
      确保深度浮亏也能触发止损.

    P03 收敛 (2026-05-07): 继承 AbstractGuard，复用 _lock / _cfg / _logger / _audit.
    """

    _guard_name: str = "daily_loss"
    _BREACH_CHECK_INTERVAL_NS: int = 1_000_000_000
    _CROSS_CHECK_INTERVAL_NS: int = 5_000_000_000
    #: 无跨日事件时「日结待办补算」的最小重试间隔（2026-12-07 现场：热路径每秒重试，
    #: 事件循环滞后 8~9s、命令通道超时）。真正跨日的 ``archive_date`` 不受此限。
    _RECOVERY_RETRY_INTERVAL_NS: int = 30_000_000_000

    def __init__(
        self,
        *,
        max_daily_loss: Decimal | None = None,
        auto_stop: bool | None = None,
        emergency_stop_cb: Callable[[], object] | None = None,
        alert_cb: Callable[[dict], None] | None = None,
        account_id: str = "default",
        is_global_fallback: bool = False,
    ) -> None:
        super().__init__()
        self._account_id = account_id
        # R2-01（2026-09-17）:日结收益写入器（真实生产写入方）挂载点。
        # 由 engine_assembly 装配期注入(**仅 is_global_fallback=False 的真
        # per-account guard**，兜底单例保持 None)；跨日归档钩子
        # ``_do_archive`` 在锁外调用它的 ``record_eod``。
        #
        # 为什么用「注入 + 弱引用语义」而非在本模块 import:
        #   - ``risk/daily_return_writer`` 要 import ``engine.persistence``,
        #     而本模块已在顶层 import 它 —— 顶层再 import writer 会把
        #     ``risk`` 包拉进 ``adapters`` 的导入环（D-8/E-1 已实证的
        #     冷启动代价），故只做类型注解 + 运行期注入。
        # 为什么默认 None 而非「永远自动建一个」:
        #   写入方必须能被显式关闭并**可断言**（测试 ⑤ 要求兜底 guard 不挂）；
        #   缺省自动建会让多账户场景下每个 guard 各持一个 writer 实例，
        #   水位无法共享。
        self._daily_return_writer: Any = None
        self._daily_return_recovery: Any = None
        self._daily_return_cutoff_starts: dict[str, str] = {}
        # 无跨日事件侧的日结补算节流时间戳（单调钟 ns；0 = 从未尝试）。
        self._last_recovery_attempt_ns: int = 0
        # 虚假 breach 加固(2026-06-25):标记本实例是否为「全局兜底单例」。
        # 全局单例由模块级 ``get_daily_loss_guard()`` 工厂构造(account_id 默认
        # "default"),仅供 RiskPipeline.strict 启动期注册占位用;它**从不被
        # PositionFeed.subscribe_trade 喂成交**(per-account 真 guard 才订阅,见
        # engine_assembly.py:484/491),故其私有账本 ``_ledger.long`` 设计上恒空。
        # 若 _restore_from_db 从持久化恢复出**非空**合成持仓(历史上由未隔离的
        # 边界测试写脏生产 daily_pnl 的 'default' 行所致),会让全局兜底单例被
        # 虚假 MTM 浮亏 breach 复活。本标记仅用于在恢复阶段忽略这类幽灵持仓与
        # breach,**对 per-account 真 guard(is_global_fallback=False)零影响**。
        # 消费方读法: 公共属性 ``is_global_fallback``（见其 docstring），
        # **禁止**再以 ``getattr(obj, "_is_global_fallback", False)`` 裸读私有名 + 默认值兜底。
        self._is_global_fallback = is_global_fallback
        self._realized_pnl: Decimal = Decimal(0)
        self._trade_date: date = cn_trading_day()
        self._breached: bool = False
        self._breach_time: float = 0.0
        # §11 D2 R1 修复(2026-06-07): DailyLossGuard 持有**私有** PositionCostLedger,
        # 不再与 NetExposureGuard 共用 ``get_position_cost_ledger()`` 全局单例.
        #
        # 修复前:DailyLoss.on_trade 与 NEG.on_trade 都订阅同一 PositionFeed、又都
        # 写同一全局账本 → 一笔成交被 record_buy/record_sell 两遍(BUY 1000 → long
        # 队列 2000),MTM 浮盈浮亏翻倍(放大浮盈掩盖真实亏损=安全洞)、多价位 FIFO
        # 被各消费一遍致已实现盈亏失真、reconcile 每 5s critical 刷屏.
        #
        # 为何不走"单一写入方+两守卫只读"(§11 D2 提的另一方案):两守卫账本模型
        # 不同(DailyLoss 仅多头、NEG 多空状态机 #439),已实现盈亏必须各自消费 FIFO
        # 才能算出(record_sell 出队即算 realized),且生产装配 NEG 先订阅、先 mutate,
        # DailyLoss 无法"成交前 peek"出自己的 realized.各持私有账本是唯一既能消除
        # 双写、又不改两守卫各自盈亏语义、且不动 NEG 代码的方案.全局账本由此回归
        # "NEG 单一写入方",DailyLoss 私有账本由 DailyLoss 单一写入 —— 各账本单写.
        self._ledger = PositionCostLedger()
        # §11 D2:期货成本基差权威 = CtpPositionLedger(决策 A,不混入 A 股账本)。
        # R1 修复后 A 股账本虽已改私有不再双写,但期货成本仍走 CtpPositionLedger
        # (它已是期货多空真值权威),与 A 股私有账本各司其职。装配期对 CTP 期货账户
        # 经 set_futures_ledger 注入;A 股账户不注入 → 期货分支全程 no-op。
        self._futures_ledger: Any = None
        self._futures_instrument_cache: Any = None  # get_multiplier 乘数权威源(NT cache)
        self._last_breach_check_ns: int = 0
        self._last_cross_check_ns: int = 0
        # 持久化乱序防护（2026-05）：
        #   旧实现 `release lock → flush_persist` 之间存在窗口期, 多线程并发时
        #   旧 snapshot 可能在新 snapshot 之后写入 DB, 用旧状态覆盖新状态;
        #   Engine 在乱序窗口期崩溃恢复时会丢成交.
        #   修复: _capture_snapshot 在持锁时分配单调 seq, _flush_persist 持 _persist_lock
        #   串行化写入, 写入前若 seq <= 已写入最大 seq 则丢弃过时 snapshot.
        self._persist_lock = threading.Lock()
        self._snapshot_seq: int = 0
        self._last_flushed_seq: int = 0
        # 行情缺失节流日志（2026-05）: _compute_unrealized_pnl_unlocked 在 inst_id
        # 没行情时静默跳过(unrealized 贡献=0); 实际场景多为 NT Cache 保留最后一笔,
        # 但订阅丢失/退市可能让持仓 unrealized 不可见. 这里每标的最多每 60s 告警一次.
        self._missing_price_log_ts: dict[str, float] = {}
        self._MISSING_PRICE_LOG_INTERVAL_SEC: float = 60.0
        # E-P0-3: 持久化失败重试 —— 保存失败 snapshot 引用，
        # 下次 _flush_persist 开头优先重试写入。
        self._persist_failed: bool = False
        self._persist_failed_snapshot: dict | None = None

        raw_loss: Decimal = (
            Decimal(str(max_daily_loss))
            if max_daily_loss is not None
            else Decimal(str(self._cfg.get_decimal("risk.daily_loss.max_daily_loss", "50000")))
        )
        # is_finite() 先判 → NaN/Inf 短路,既挡住 Decimal('Infinity')<=0==False 的静默放行,
        # 又避免对 Decimal('NaN') 求 <=0 触发 InvalidOperation(纵深防御,权威闸口在
        # ConfigSchema.validate 已先 fail-fast,这里守构造参数直传路径)。
        if not raw_loss.is_finite() or raw_loss <= 0:
            raise ValueError(
                f"DailyLossGuard 亏损上限必须为正数且为有限值，当前 max_daily_loss={raw_loss}."
                "误设为 0/负值/NaN/Inf 会让日内亏损硬限制被静默跳过；请通过构造参数或 "
                "MT_RISK_MAX_DAILY_LOSS 显式提供正数（单位：元）."
            )
        self.__max_daily_loss = raw_loss
        # 保存初始值，用于热更新上界校验（K-P0-1 对齐修复）
        self._initial_max_daily_loss = raw_loss
        self._auto_stop = (
            auto_stop
            if auto_stop is not None
            else self._cfg.get_bool("risk.daily_loss.auto_stop", True)
        )
        self._emergency_stop_cb = emergency_stop_cb
        self._alert_cb = alert_cb

        # S-13 最坏损失 fallback 跌幅（lower_limit 不可用时使用）.
        # RISK-DLG-01 修复：按 instrument 分类提供不同 fallback ——
        # ST 股 5% / 北交所(8/4开头) 30% / 其余 10%。
        # 配置项 risk.daily_loss.max_drop_pct_fallback 仍可覆盖，但默认值
        # 不再是统一 0.20（偏宽松），而是由 _classify_fallback_pct 按标的动态决定。
        raw_fb: str | Decimal = self._cfg.get_decimal("risk.daily_loss.max_drop_pct_fallback", "")
        if (
            raw_fb != "" and raw_fb != Decimal(0) and not (Decimal(0) < raw_fb <= Decimal(1))  # type: ignore[operator]
        ):
            logger.warning(
                "DailyLossGuard: max_drop_pct_fallback %s 不在 (0,1] 范围, 退回分类默认",
                raw_fb,
            )
            raw_fb = Decimal(0)  # 触发下方分类默认逻辑
        self._max_drop_pct_fallback: Decimal = (
            raw_fb if raw_fb != "" and raw_fb != Decimal(0) else Decimal(0)  # type: ignore[assignment]
        )

        # 启动时尝试从 SQLite 恢复当日状态（Engine 重启接续盈亏，避免硬限制被绕过）
        self._restore_from_db()

        with self._ledger.lock:
            cost_count = len(self._ledger.long)
        self._logger.info(
            "DailyLossGuard 已就绪 | account_id=%s max_daily_loss=%s auto_stop=%s "
            "restored_pnl=%s breached=%s positions=%d",
            self._account_id,
            self.__max_daily_loss,
            self._auto_stop,
            self._realized_pnl,
            self._breached,
            cost_count,
        )

        self._cfg.subscribe("risk.daily_loss.max_daily_loss", self._on_max_daily_loss_changed)
        self._cfg.subscribe("risk.daily_loss.auto_stop", self._on_auto_stop_changed)
        self._cfg.subscribe(
            "risk.daily_loss.max_drop_pct_fallback",
            self._on_max_drop_pct_fallback_changed,
        )

    def _restore_from_db(self) -> None:
        """从 daily_pnl 表恢复当日状态.新交易日则保持初始零值."""
        import json as _json_json

        today_iso = self._trade_date.isoformat()
        # account 维度 (§11 D2 R1): 只恢复本账户那条, 不再读到别账户的状态.
        snap = DailyPnlRepo.load(today_iso, self._account_id)
        if snap is None:
            return
        # G-13 修复（2026-05）：跨日还原失败 fail-fast 不再悄悄 clear.
        # 旧实现 except: clear()，等于把昨日已实现亏损洗白 → 硬限制被绕过.
        # 新策略：核心字段还原失败 → 抛 RuntimeError 让启动 fail-fast，
        #         强制人工介入修复持久化数据.
        try:
            self._realized_pnl = Decimal(str(snap["realized_pnl"]))
            self._breached = bool(snap["breached"])
            self._breach_time = float(snap["breach_time"])
        except Exception as e:
            logger.critical(
                "DailyLossGuard 核心状态恢复失败 — 拒绝继续启动以避免昨日亏损被洗白: %s",
                e,
            )
            raise RuntimeError(
                f"DailyLossGuard 跨日状态恢复失败，禁止启动；snap={snap!r}, error={e}"
            ) from e
        # 审计修复(GLM-5.1 #770 C07, P2): position_costs is None 表示持久化层
        # JSON 解析失败(数据损坏),区别于「无持仓」({})。损坏时浮亏基准缺失会让
        # 日内亏损被低估、breach 可能漏报,故告警让运维介入(行为仍回退空 costs、
        # 由后续实盘成交重建,不阻断启动)。
        costs = snap.get("position_costs")
        if costs is None:
            logger.critical(
                "DailyLossGuard 跨日恢复: position_costs 数据损坏(JSON 解析失败)—— "
                "浮动亏损基准缺失、unrealized 计算将不准、日内亏损可能被低估, "
                "请人工核查 daily_pnl 表"
            )
            costs = {}
        try:
            with self._ledger.lock:
                position_tracker.restore_costs_into(self._ledger.long, costs)
        except Exception as e:
            # 持仓成本恢复失败：保留 PnL/breach（硬限制仍生效），但 position_costs
            # 无法重建会让浮动亏损估算偏差.记 critical 让运维干预，不直接 raise
            # 避免阻断启动（PnL 真值已在锁定）.
            logger.critical(
                "DailyLossGuard 持仓成本恢复失败（PnL/breach 保留，但 unrealized 计算将不准）: %s",
                e,
            )
            # 持仓成本备份（2026-05）: clear ledger 后下一次 _flush_persist 会用空
            # dict 覆盖 SQLite 的 position_costs 字段, 原始数据会被永久丢失. 这里
            # 在 clear 之前把原始 raw costs 完整 dump 到 critical log, 让运维从
            # ELK/Loki 等日志归集系统抓回原始数据用于事后人工对账.
            try:
                backup_payload = _json_json.dumps(
                    {
                        "trade_date": today_iso,
                        "error": str(e),
                        "raw_costs": costs,
                    },
                    default=str,
                    allow_nan=False,
                )
                # 单行最长截到 8000 字符防爆栈; 大账本超长时只截前 8K (头部 inst
                # 通常按 dict 插入顺序保留, 足够确认数据形状用于人工排查).
                logger.critical(
                    "[RECOVERY-BACKUP] DailyLossGuard position_costs 原始数据 dump (clear 前): %s",
                    backup_payload[:8000],
                )
            except Exception as backup_err:
                logger.error(
                    "DailyLossGuard position_costs backup dump 失败: %s — 原始数据将随 ledger.clear 丢失",
                    backup_err,
                )
            with self._ledger.lock:
                self._ledger.long.clear()

            # P0-C (2026-05-20): 可选严格恢复模式. P2-6 修复 (2026-06-17): 默认值
            # 从 False 改为 True — 持仓成本恢复失败时默认 fail-fast 拒绝启动, 避免带着
            # 不可信的 unrealized 浮动亏损估算上实盘 (硬限制可能漏报浮亏). 测试环境可
            # 显式 export MT_DAILY_LOSS_STRICT_RESTORE=0 关闭.
            if _env_bool_reset_gate("MT_DAILY_LOSS_STRICT_RESTORE", True):
                raise RuntimeError(
                    "DailyLossGuard 持仓成本恢复失败且 MT_DAILY_LOSS_STRICT_RESTORE=1, "
                    "拒绝启动以避免 unrealized 估算失真(原始数据已 dump 到 "
                    f"[RECOVERY-BACKUP] critical 日志); error={e}"
                ) from e
        # §11 D2 R1 解耦收尾:原 #456 在此有一个 else 分支,把恢复出的多头成本
        # **回灌全局账本**供 NEG 重启复用(因当时 NEG 不自持久化成本基准)。现 NEG
        # 已自持久化 long+short 并在启动恢复(net_exposure_guard.enable_self_managed_ledger,
        # 由 PositionCostLedgerRepo 落 position_cost_ledger 表),故撤掉此处的"代管回灌"
        # —— DailyLoss 私有账本只服务自身日内亏损硬限制,不再触碰全局账本(NEG 的)。

        # 虚假 breach 加固(2026-06-25):全局兜底单例(is_global_fallback=True)的
        # 私有账本设计上应**恒空**——它从不被 PositionFeed.subscribe_trade 喂成交
        # (per-account 真 guard 才订阅)。若此处从持久化恢复出**非空**持仓,几乎可
        # 断定是历史脏数据(如未隔离的边界测试把合成持仓写进生产 daily_pnl 的
        # 'default' 行),会让全局兜底单例被虚假 MTM 浮亏 breach 复活。故仅对全局
        # 兜底单例:发现幽灵持仓 → 记 critical 告警 + 清空恢复出的 ledger + 不回放
        # breached(置回 False、清 breach_time)。
        #
        # 不削弱风控的论证:① 仅作用于 is_global_fallback=True 的占位单例,该单例
        # 运行时不承载真实下单决策(运行时风控以 client 注入的 per-account 实例为准,
        # 见 risk_pipeline._resolve_guard 优先用 client._daily_loss_guard);
        # ② engine_assembly.py:484 构造的 per-account 真 guard 不传此标记
        # (is_global_fallback=False),其真实持仓 / 真实浮亏 breach **完全不受影响**;
        # ③ 仅清「恢复出的合成持仓」,不触碰 breach 判定逻辑本身(_evaluate_breach_unlocked)。
        if self._is_global_fallback:
            with self._ledger.lock:
                ghost = bool(self._ledger.long)
            if ghost or self._breached:
                logger.critical(
                    "DailyLossGuard 全局兜底单例(account_id=%s)从持久化恢复出非空持仓/"
                    "breach(breached=%s)——该单例从不被喂成交,其账本应恒空。判定为脏数据"
                    "(疑似未隔离测试污染生产 daily_pnl),已忽略恢复的合成持仓与 breach 以避免"
                    "虚假日内硬止损。请人工核查 daily_pnl 表的 '%s' 行。运行时风控仍以 client "
                    "注入的 per-account 实例为准,本忽略不影响真实账户的真实浮亏 breach。",
                    self._account_id,
                    self._breached,
                    self._account_id,
                )
                with self._ledger.lock:
                    self._ledger.long.clear()
                self._breached = False
                self._breach_time = 0.0

    def _capture_snapshot(self) -> dict:
        """快照当前状态用于延迟持久化.调用前必须持锁（或处于单线程初始化阶段）.

        ``_seq`` 在持锁时单调递增, 供 ``_flush_persist`` 在 _persist_lock 下
        按序号丢弃过时 snapshot, 防止多线程并发写入时旧状态覆盖新状态.
        """
        self._snapshot_seq += 1
        return {
            "_seq": self._snapshot_seq,
            "trade_date": self._trade_date.isoformat(),
            "account_id": self._account_id,
            "realized_pnl": str(self._realized_pnl),
            "breached": self._breached,
            "breach_time": self._breach_time,
            "costs_serialized": self._serialize_costs_unlocked(),
        }

    def _serialize_costs_unlocked(self) -> dict:
        with self._ledger.lock:
            return position_tracker.serialize_costs(self._ledger.long)

    def _flush_persist(self, snapshot: dict, *, strict: bool = False) -> None:
        """将快照写入 SQLite.调用前必须释放 self._lock，避免持锁 I/O 阻塞下单.

        持久化乱序防护（2026-05）:
          多线程在 ``release self._lock → flush_persist`` 的窗口期可能让 capture
          的旧 snapshot 后于新 snapshot 到达, 用旧状态覆盖新状态.本方法通过
          ``_persist_lock`` 串行化写入, 并按 ``_seq`` 单调序号丢弃比已写入更小的
          snapshot.

        E-P0-3: 持久化失败重试。上次全部重试失败后标记 _persist_failed，
        下次 _flush_persist 开头优先重试之前失败的 snapshot。
        """
        from my_trader_pkg.common.retry import RetryPolicy, retry_call

        seq = int(snapshot.get("_seq", 0))
        _retry = RetryPolicy(max_attempts=3, base_delay=0.1, max_delay=1.0, backoff_factor=2.0)

        with self._persist_lock:
            # E-P0-3: 优先重试之前失败的持久化 snapshot
            if self._persist_failed and self._persist_failed_snapshot is not None:
                prev_snap = self._persist_failed_snapshot
                prev_seq = int(prev_snap.get("_seq", 0))
                if prev_seq != 0 and prev_seq <= self._last_flushed_seq:
                    # 失败 snapshot 已被更新数据覆盖,过时:清除标记防止其永久驻留
                    # (否则每次 flush 都进此分支做无效判断,且旧 snapshot 字典不释放)
                    self._persist_failed = False
                    self._persist_failed_snapshot = None
                # 仅当失败 snapshot 的 seq 仍比已写入的大时才重试
                elif prev_seq == 0 or prev_seq > self._last_flushed_seq:
                    try:
                        retry_call(
                            lambda: DailyPnlRepo.upsert(
                                prev_snap["trade_date"],
                                prev_snap["account_id"],
                                prev_snap["realized_pnl"],
                                prev_snap["breached"],
                                prev_snap["breach_time"],
                                prev_snap["costs_serialized"],
                            ),
                            _retry,
                        )
                        if prev_seq != 0:
                            self._last_flushed_seq = prev_seq
                        logger.info(
                            "DailyLossGuard: 之前失败的持久化已重试成功 (trade_date=%s)",
                            prev_snap.get("trade_date"),
                        )
                    except Exception as e2:
                        logger.warning("DailyLossGuard: 之前失败的持久化重试仍失败: %s", e2)
                        # 重试仍失败，保留标记和snapshot
                        self._persist_failed = True
                        self._persist_failed_snapshot = prev_snap
                        # 新 snapshot seq 更大，跳过旧数据写入
                        if seq != 0 and seq <= self._last_flushed_seq:
                            return
                        # 继续写入新 snapshot（会覆盖旧数据）
                    else:
                        self._persist_failed = False
                        self._persist_failed_snapshot = None

            if seq != 0 and seq <= self._last_flushed_seq:
                # 过时 snapshot 直接丢弃, 已被更新 snapshot 覆盖.
                return

            _retry = RetryPolicy(max_attempts=3, base_delay=0.1, max_delay=1.0, backoff_factor=2.0)

            def _do_upsert() -> None:
                DailyPnlRepo.upsert(
                    snapshot["trade_date"],
                    snapshot["account_id"],
                    snapshot["realized_pnl"],
                    snapshot["breached"],
                    snapshot["breach_time"],
                    snapshot["costs_serialized"],
                )

            try:
                # RetryPolicy 是纯配置对象, 重试编排走模块级 retry_call(func, policy).
                retry_call(_do_upsert, _retry)
                if seq != 0:
                    self._last_flushed_seq = seq
            except Exception as e:
                logger.error(
                    "DailyLossGuard 持久化连续 3 次失败（最后错误: %s），"
                    "状态可能不同步，请检查 SQLite 连接",
                    e,
                )
                # E-P0-3: 保存失败 snapshot 引用，下次 _flush_persist 开头优先重试
                self._persist_failed = True
                self._persist_failed_snapshot = snapshot
                if strict:
                    raise

    @contextmanager
    def prepare_corporate_action(self, event: Any) -> Iterator[Callable[[], None]]:
        """同账户 FIFO 副本参加 journal 原子事务，成功后才发布内存。"""
        if event.account_id != self._account_id:
            raise ValueError("公司行为账户与日损益账本不匹配")
        with self._lock, self._ledger.lock, self._persist_lock:
            prepared = {iid: deque(lots) for iid, lots in self._ledger.long.items()}
            position_tracker.adjust_for_corporate_action(
                prepared,
                event.instrument_id,
                event.action_type,
                ratio=event.ratio,
                dividend_per_share=event.dividend_per_share,
                new_shares=event.new_shares,
                issue_price=event.issue_price,
            )
            seq = self._snapshot_seq + 1
            costs = position_tracker.serialize_costs(prepared)

            def write() -> None:
                DailyPnlRepo.upsert(
                    self._trade_date.isoformat(),
                    self._account_id,
                    str(self._realized_pnl),
                    self._breached,
                    self._breach_time,
                    costs,
                )

            yield write
            self._ledger.long.clear()
            self._ledger.long.update(prepared)
            self._snapshot_seq = seq
            self._last_flushed_seq = seq
            self._persist_failed = False
            self._persist_failed_snapshot = None

    def _do_archive(self, archive_date: str | None, *, force: bool = False) -> None:
        """跨日归档.调用前必须释放 self._lock.

        ``force=True``（公开 API 按需刷新，如 ``get_returns_history``）跳过
        「无跨日事件补算」的 30s 重试下限，保证连续调用每次都重跑
        ``recovery.process``（公开契约：读历史即尝试补算，不得返回陈旧结果）。

        debug → warning 升级（2026-05）: 跨日归档失败虽然不阻断交易, 但会让
        daily_pnl 表无限膨胀, 长期影响 Engine 恢复性能.原 debug 级别在生产
        (INFO+) 完全不可见, 改 warning + exc_info 让运维能定位.

        R2-01（2026-09-17）:本方法同时是**日结收益写入**的跨日触发点（U1 裁决）。
        先消费旧交易日NAV快照再归档。归档参数仍是新交易日截止日，
        不得把截止日直接当作收益所属日。
        """
        recovery = self._daily_return_recovery
        if recovery is not None:
            # 2026-12-07 现场（1.0.9x 真机）：无跨日事件时本方法以 ``archive_date=None``
            # 挂在 guard 热路径上（check / check_can_trade / mark_to_market /
            # positions_snapshot 等，每秒 1~2 次），每次都会重跑绑定待办的整条恢复链
            # （SQLite NAV 查询 + 摘要校验 + 快照写）。绑定 NAV 不可用时恢复必然失败且
            # 不推进 ⇒ **每秒重试**：``hx_engine_loop_lag_ms`` 8~9s、进程吃满 1 核、
            # 命令通道 5s 超时，前端显示「Engine 在线但命令通道异常」。
            # 只给「无跨日事件」的补算加重试下限：待办仍会被补算（首次及每 30s 一次），
            # 真正跨日（archive_date 非 None）不受限、行为不变。
            now_ns = clock.monotonic_ns()
            last_ns = self._last_recovery_attempt_ns
            if (
                archive_date is None
                and not force
                and last_ns
                and (now_ns - last_ns) < self._RECOVERY_RETRY_INTERVAL_NS
            ):
                return
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            access = PortfolioAccess.get_instance()
            target_date = recovery.process(
                archive_date,
                start_date=self._daily_return_cutoff_starts.get(archive_date or ""),
                account_proven=access._engine_account_keys == frozenset({self._account_id}),
                record=self._record_daily_returns,
            )
            # 只在「确定性数据缺口」失败或本轮完成时才记节流时间戳：
            # 数据缺口时补算必然失败且不推进，热路径每秒重跑才是真风暴；日历不可确认 /
            # 权威源抖动 / 快照写失败等**可恢复**失败保持「下一拍重试」语义（不记时间戳），
            # 否则公开 API 之外的属性访问路径（realized_pnl 等）会看到陈旧结果。
            if (
                target_date is not None
                or getattr(recovery, "unavailable", None) in _data_gap_reasons()
            ):
                self._last_recovery_attempt_ns = now_ns
            if target_date is not None:
                try:
                    from my_trader_pkg.engine.persistence_bridge import archive_day

                    archive_day(target_date)
                except Exception:
                    logger.warning("[archive] 已确认日结的归档失败", exc_info=True)
            return
        if archive_date is None:
            return
        from my_trader_pkg.market.trading_session import previous_trading_day, is_trading_day_strict

        target = previous_trading_day(date.fromisoformat(archive_date))
        if not is_trading_day_strict(target):
            logger.warning("[daily_return] 无法确认结算日期，未执行日结或归档")
            return
        self._record_daily_returns(target.isoformat())
        try:
            from my_trader_pkg.engine.persistence_bridge import archive_yesterday

            archive_yesterday(archive_date)
        except Exception:
            logger.warning("[archive] 跨日归档失败 trade_date=%s", archive_date, exc_info=True)

    def set_daily_return_writer(self, writer: Any | None) -> None:
        """注入日结收益写入器（R2-01）.

        装配期由 ``engine_assembly`` 调用，**仅对真 per-account guard**
        (``is_global_fallback=False``) 注入 ``DailyReturnWriter`` 实例；
        兜底单例传 ``None``。未注入时日结钩子全程 no-op（不报错、不造数）。
        """
        self._daily_return_writer = writer
        if writer is not None and not self.is_global_fallback:
            from my_trader_pkg.risk.daily_return_writer import DailyReturnRecovery

            self._daily_return_recovery = DailyReturnRecovery(self._account_id, writer)
        else:
            self._daily_return_recovery = None

    def _record_daily_returns(
        self, biz_date: str, bound_snapshot: dict[str, Any] | None = None
    ) -> bool:
        """从既有 NAV 日快照取可证明属于本账户的收盘单位权益。

        NAV 表无账户列，只有引擎登记唯一账户且等于本 guard 时可以归属。
        逐标的使用单位头寸估值 fair_value，避免增减仓被误作价格收益；组合使用
        既有 nav_per_unit。无收盘快照、成本降级或多账户歧义时明确不可用。
        """
        writer = self._daily_return_writer
        if writer is None:
            return False
        if self.is_global_fallback:
            logger.debug("[daily_return] 全局兜底 guard 不执行日结写入 (biz_date=%s)", biz_date)
            return False
        try:
            from datetime import datetime

            from my_trader_pkg.common.tz_utils import CN_TZ
            from my_trader_pkg.engine.persistence import NavSnapshotRepo
            from my_trader_pkg.position.portfolio_access import PortfolioAccess
            from my_trader_pkg.risk.daily_return_writer import DailyReturnWriter

            access = PortfolioAccess.get_instance()
            if access._engine_account_keys != frozenset({self._account_id}):
                logger.warning(
                    "[daily_return] NAV账户归属不可证明，日结不可用 (account=%s)", self._account_id
                )
                return False
            snapshots = (
                [bound_snapshot]
                if bound_snapshot is not None
                else NavSnapshotRepo.for_archive(biz_date)
            )
            if not snapshots:
                logger.warning(
                    "[daily_return] 缺少结算日NAV快照，日结不可用 (biz_date=%s)", biz_date
                )
                return False
            snapshot = snapshots[-1]
            captured_at = datetime.fromtimestamp(float(snapshot["snapshot_at_ms"]) / 1000, CN_TZ)
            if (
                snapshot.get("trade_date") != biz_date
                or captured_at.date().isoformat() != biz_date
                or captured_at.hour < 15
            ):
                logger.warning(
                    "[daily_return] NAV不是结算日收盘后快照，日结不可用 (biz_date=%s)", biz_date
                )
                return False
            equity_by_instrument: dict[str, float] = {}
            for position in snapshot.get("position_details", []):
                iid = str(position.get("symbol") or "").strip()
                equity = DailyReturnWriter._finite(position.get("fair_value"))
                if (
                    not iid
                    or position.get("method") == "fallback_avg_cost"
                    or equity is None
                    or is_unknown(equity)
                    or equity <= 0
                ):
                    logger.warning("[daily_return] NAV标的估值不可用，整轮跳过 (iid=%s)", iid)
                    return False
                equity_by_instrument[iid] = equity
            equity_total = DailyReturnWriter._finite(snapshot.get("nav_per_unit"))
            if equity_total is None or is_unknown(equity_total) or equity_total <= 0:
                logger.warning("[daily_return] NAV单位净值不可用，整轮跳过 (biz_date=%s)", biz_date)
                return False
            from my_trader_pkg.common.tracing import get_trace_id

            run_trace_id = str(get_trace_id() or "")
        except Exception as exc:
            logger.warning(
                "[daily_return] 日结取数失败，跳过本次写入 (account=%s biz_date=%s): %s",
                self._account_id,
                biz_date,
                exc,
            )
            return False
        try:
            results = writer.record_eod(
                account_id=self._account_id,
                biz_date=biz_date,
                equity_by_instrument=equity_by_instrument,
                equity_total=equity_total,
                run_trace_id=run_trace_id,
            )
        except Exception as exc:
            logger.warning(
                "[daily_return] 日结写入失败（不阻断归档/交易）(account=%s biz_date=%s): %s",
                self._account_id,
                biz_date,
                exc,
            )
            return False
        written = sum(1 for item in results if getattr(item, "written", False))
        skipped = [item for item in results if not getattr(item, "written", False)]
        logger.info(
            "[daily_return] 日结完成 account=%s biz_date=%s written=%d skipped=%d trace=%s",
            self._account_id,
            biz_date,
            written,
            len(skipped),
            run_trace_id,
        )
        if skipped:
            # 结构化降级留痕：跳过原因逐条可见，禁止静默。
            logger.warning(
                "[daily_return] 日结跳过明细 account=%s biz_date=%s: %s",
                self._account_id,
                biz_date,
                [
                    {
                        "instrument_id": getattr(item, "instrument_id", ""),
                        "reason": getattr(item, "reason", ""),
                    }
                    for item in skipped
                ],
            )

        return writer.written_through(self._account_id) == biz_date

    def get_returns_history(self, *, lookback: int = 60) -> list[float] | Unknown:
        """返回本账户标尺的近期日收益序列（供 IPC / 相关性工具消费）。

        权威源唯一:``PositionStore.get_returns_series``。本方法**不持有**任何
        收益缓冲（禁第二份收益存储，``authority_sources.md`` 硬约束 #1 —— PR 中
        新增同语义不同实现直接打回）；本类里**不存在** ``self._returns_history``，
        该符号在仓库内只属 ``PositionStore``。

        口径边界（设计 §3.1 U2 裁决）：返回的是**组合聚合口径**序列，键为
        ``__portfolio__.{account_id}`` —— **仅供 IPC / 风控报告的组合级展示**。
        **禁止**把它作为 ``query_correlation`` 的标的匹配来源；相关性查询必须按
        真实持仓 code 逐标的调用 ``PositionStore.get_returns_series``
        （``PositionStore`` 已按 ``instrument_id`` 隔离）。

        三态（``common/unknown.py`` 权威）
        ---------------------------------
          - ``[]``      = **确定无收益历史**（权威源可读且确实为空）→ 消费方按
            ``INSUFFICIENT_HISTORY`` 降级；
          - ``Unknown`` = **权威源不可用**（惰性导入 ``PositionStore`` 失败）→
            与「还没攒够历史」不是一回事，消费方必须按 **``UNAVAILABLE``**
            fail-closed 处理（旧实现折叠成 ``[]``，把「读不到」上报成
            ``INSUFFICIENT_HISTORY``，让 Web 端误以为「再等等就有」）。

        **禁止用 0 冒充**真实收益。
        """
        recovery = self._daily_return_recovery
        if recovery is not None:
            # 公开 API 的按需刷新语义：读历史即**强制**尝试一次补算，不受热路径
            # 30s 节流影响（否则连续调用第二次会直接返回上次结果）。
            self._do_archive(None, force=True)
        if recovery is not None and recovery.unavailable is not None:
            return Unknown(recovery.unavailable)
        try:
            from my_trader_pkg.position.position_source_of_truth import get_position_store
        except Exception as exc:
            logger.warning("[daily_return] PositionStore 权威源不可用: %s", exc)
            return Unknown(f"PositionStore 权威源不可用: {type(exc).__name__}: {exc}")
        from my_trader_pkg.risk.daily_return_writer import portfolio_instrument_id

        store = get_position_store()
        series = store.get_returns_series(
            portfolio_instrument_id(self._account_id), lookback=lookback
        )
        return [float(x) for x in (series or [])]

    @property
    def account_id(self) -> str:
        return self._account_id

    @property
    def is_global_fallback(self) -> bool:
        """**公共就绪探针**：「本实例是否为全局兜底/占位单例」。

        契约（先例：``configs/commission.py`` 的 ``CommissionManager.is_ready``）:
        跨对象消费方读本属性，**禁止** ``getattr(obj, "_is_global_fallback", False)``
        裸读私有名 + 默认值兜底 —— 那种写法在上位改名/尚未初始化时**静默拿到
        ``False``**，把「兜底单例」误判成「真 per-account guard」，日结写入会
        挂在从不被喂成交的兜底单例上（``_record_daily_returns`` 的守卫失效）。

        取 ``__dict__`` 而非直接属性访问：本类存在 ``__new__`` 直造路径的
        兼容性诉求（既有实现用 ``getattr(..., False)`` 兜底），未初始化实例
        按「非兜底」返回，与旧行为逐字一致。
        """
        return bool(self.__dict__.get("_is_global_fallback", False))

    @property
    def max_daily_loss(self) -> Decimal:
        return self.__max_daily_loss

    @max_daily_loss.setter
    def max_daily_loss(self, value: Decimal) -> None:
        if not value.is_finite() or value <= 0:
            raise ValueError(
                f"DailyLossGuard.max_daily_loss 拒绝非正值或非有限值(NaN/Inf) {value}，"
                "此操作会静默禁用日内亏损硬限制"
            )
        with self._lock:
            self.__max_daily_loss = value

    @property
    def realized_pnl(self) -> Decimal:
        """已实现盈亏（含跨日刷新的副作用前置检查）."""
        self._maybe_refresh()
        with self._lock:
            return self._realized_pnl

    @property
    def breached(self) -> bool:
        """日内亏损限制是否已触发（含跨日刷新的副作用前置检查）."""
        self._maybe_refresh()
        with self._lock:
            return self._breached

    @property
    def breach_time(self) -> float:
        with self._lock:
            return self._breach_time

    def _maybe_refresh(self) -> None:
        """检查跨日重置并执行持久化副作用链. 调用前无需持锁.

        若检测到跨日, 在锁内完成状态重置 + 快照, 锁外完成 SQLite 持久化与归档.
        此方法将 realized_pnl / breached / unrealized_pnl / total_pnl 四个
        property 中重复的 date-roll + persist 图案收敛到一处, 避免 SQLite I/O
        被 property 访问逐次触发（只在真正发生跨日时执行 I/O, 同日访问仅做一次
        廉价日期比较）.
        """
        archive_date = None
        snapshot = None
        with self._lock:
            archive_date = self._check_date_roll_locked()
            if archive_date is not None:
                snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)

    def _check_date_roll_locked(self) -> str | None:
        """检查跨日重置.调用前必须持锁.

        Returns
        -------
        str | None
            若跨日则返回新交易日 ISO 日期（供调用方在锁外执行归档），否则 None.
            调用方负责在锁外执行 _flush_persist 和 _do_archive.
        """
        today = cn_trading_day()
        if today != self._trade_date:
            if self._breached:
                logger.warning(
                    "跨日重置：日内亏损限制状态已清除 (PnL=%s → 0)",
                    self._realized_pnl,
                )
            self._realized_pnl = Decimal(0)
            self._breached = False
            self._breach_time = 0.0
            if self._daily_return_writer is not None:
                self._daily_return_cutoff_starts[today.isoformat()] = self._trade_date.isoformat()
            self._trade_date = today
            return today.isoformat()
        return None

    def _cross_check_store(self) -> None:
        """节流式 PositionStore 交叉验证 (D-08 P3 / D-01 Phase 3 收敛).

        每 ``_CROSS_CHECK_INTERVAL_NS`` (默认 5s) 对比一次本地 FIFO 账本
        与 PositionStore 权威源. **D-01 P3 (2026-05-09) 起仅告警,
        不再自动修改 FIFO 队列** — 自动修改会破坏"成本基准 + 数量"配对
        的成本语义, 让 ``get_avg_cost`` 失真.

        差异由 ``force_sync_from_store()``（现已退化为 reconcile + 告警别名）
        返回; 调用方仅记录运维告警, 实际修复需人工介入对账.

        §11 D2 R1 解耦收尾(2026-06-07): 只对账 ``self._ledger`` —— DailyLoss 的
        **私有账本**(驱动其自身日内亏损硬限制决策)。原 #456 在此还"代管"对账了一次
        全局账本(``position_tracker.force_sync_from_store()``,NEG 单一写入),那是
        当时 NEG 尚无周期对账的临时兜底;现 NEG 已在下单热路径自跑全局账本
        ledger↔store 对账(net_exposure_guard._cross_check_store_unlocked),故撤掉本
        守卫对全局账本的"代管"对账 —— 各守卫只对账自己的账本。

        只 reconcile + 告警, 不改 FIFO(D-01 P3).

        调用前必须持有 ``self._lock``.
        """
        # J3-B1 F3（2026-09-28）：TTL 节流改 monotonic —— wall_ns 受 NTP 回拨
        # 影响时 now-last 恒负 ⇒ 交叉验证永久停摆（fail-open）；与本文件
        # check_unrealized_breach 的 M2-C04（2026-09-14）同口径收口。
        now: object = clock.monotonic_ns()
        if not isinstance(now, int):
            return  # clock 被 mock (测试环境), 跳过交叉验证
        if now - self._last_cross_check_ns < self._CROSS_CHECK_INTERVAL_NS:
            return
        self._last_cross_check_ns = now
        try:
            mismatches = self._ledger.force_sync_from_store()
            if mismatches:
                logger.warning(
                    "[D-01 P3] DailyLossGuard 交叉验证(私有账本): 检出 %d 个标的 "
                    "ledger↔store 不一致 (仅告警, 不再自动修正 FIFO).",
                    len(mismatches),
                )
        except Exception as e:
            logger.exception("DailyLossGuard _cross_check_store 异常: %s", e)

    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """AbstractGuard 契约实现 — 核心检查逻辑（调用时已持有 self._lock）.

        A-04 修复：不再循环委托回 check()，而是将 check_can_trade 的
        核心逻辑提取到 _check_can_trade_locked，让 AbstractGuard.check() →
        _do_check() 的调用链保持单向.

        参数签名与 check() 一致：(instrument_id, side, quantity, *, price)
        """
        # K-P2-2: 统一用kwargs解析，args仅作位置fallback
        instrument_id = kwargs.get("instrument_id", args[0] if len(args) > 0 else "")
        side = kwargs.get("side", args[1] if len(args) > 1 else "")
        quantity = int(kwargs.get("quantity", kwargs.get("qty", args[2] if len(args) > 2 else 0)))
        price = kwargs.get("price")

        # K-P2-2: 参数校验，防止args错位导致静默错误
        if not instrument_id and len(args) > 0:
            self._logger.warning(
                "_do_check: instrument_id为空但收到%d个位置参数，可能参数错位", len(args)
            )

        allowed, reason = self._check_can_trade_locked(
            quantity,
            instrument_id=instrument_id,
            side=side,
            price=price,
        )
        if allowed:
            return GuardResult.allow(guard_name=self._guard_name)
        return GuardResult.deny(reason=reason, guard_name=self._guard_name)

    def check(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        price: Decimal | float | None = None,
    ) -> GuardResult:
        """统一检查接口 — 返回 GuardResult (E-02).

        与 ``EnginePositionGuard.check`` / ``NetExposureGuard.check`` 同形态,
        让 ``RiskPipeline`` 工厂未来可以统一为 ``guard.check(ctx)``.

        实现说明（2026-05 防参数错位）: 不再委托 ``AbstractGuard.check`` 的
        ``*args/**kwargs`` 透传链 — 那条路径里 ``_do_check`` 必须用 ``args[0]/[1]/[2]``
        和 ``kwargs.get("price")`` 解包, 一旦上游用不同顺序调用就静默错位.本
        路径用显式 keyword 调用核心 ``_check_can_trade_locked``, mypy 也能参与
        签名校验.``_do_check`` 仍保留作为 ``AbstractGuard.check`` 兼容入口.

        审计修复(GLM-5.1): 补齐与 check_can_trade 一致的副作用(日期滚动/
        breach 评估/告警/紧急停止/持久化),此前 check() 仅调 _check_can_trade_locked
        缺失全部副作用,跨日场景下行为异常。
        """
        alert_payload = None
        should_trigger_stop = False
        snapshot = None
        archive_date = None
        result: tuple[bool, str] = (True, "")
        with self._lock:
            archive_date = self._check_date_roll_locked()
            result = self._check_can_trade_locked(
                quantity,
                instrument_id=instrument_id,
                side=side,
                price=price,
            )
            if not result[0]:
                _, alert_payload, should_trigger_stop = self._evaluate_breach_unlocked("check")
            if archive_date is not None:
                snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        if alert_payload is not None and self._alert_cb is not None:
            try:
                self._alert_cb(alert_payload)
            except Exception as _alert_err:
                logger.exception("发布亏损告警失败: %s", _alert_err)
        if should_trigger_stop:
            self._trigger_emergency_stop()
        if result[0]:
            return GuardResult.allow(guard_name=self._guard_name)
        return GuardResult.deny(reason=result[1], guard_name=self._guard_name)

    def _check_can_trade_locked(
        self,
        new_qty: int = 0,
        *,
        instrument_id: str = "",
        side: str = "",
        price: Decimal | float | None = None,
    ) -> tuple[bool, str]:
        """日内亏损前向校验核心逻辑（调用前必须持有 self._lock）.

        A-04 提取：从 check_can_trade 中提取纯检查逻辑，
        供 _do_check（已持锁）和 check_can_trade 共用.

        注意：本方法不调用 _evaluate_breach_unlocked，不修改 _breached 状态，
        不触发 alert callback。这些副作用由 check_can_trade 负责.
        """
        from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

        self._cross_check_store()
        if self._breached:
            elapsed = clock.wall_sec() - self._breach_time
            return (
                False,
                f"日内亏损硬限制已触发 (PnL={self._realized_pnl}, 上限={self.__max_daily_loss}, 已持续{elapsed:.0f}s)",
            )
        if self.__max_daily_loss <= 0:
            return (
                False,
                f"日内亏损限制配置无效(max_daily_loss={self.__max_daily_loss}<=0),拒绝所有交易",
            )

        # L419-423 看似与 L410 _breached 检查冗余, 但当 max_daily_loss 通过
        # _on_max_daily_loss_changed 运行时下调时, 旧的 _breached=False 可能与
        # 新阈值矛盾 (realized 已超新上限但 _evaluate_breach 还没来得及重算),
        # 此时这一行是硬限制下调场景下的唯一防线, 请勿合并.
        # audit 2026-08-15（D 组预审 D-11）：相等即 breach —— 与 MTM 评估口径
        # （_evaluate_breach_unlocked: total_loss >= max 即 breach）统一，消除
        # "同一数值订单级放行、评估级触发"的边界分叉。
        if self._realized_pnl <= -self.__max_daily_loss:
            return (
                False,
                f"日内亏损硬限制已触发 (PnL={self._realized_pnl}, 上限={self.__max_daily_loss})",
            )

        # P0-001 修复（2026-05-22）：S-13 worst_loss 前向预判只对"开/加仓"方向
        # 有意义。SELL 是减仓离场（含 TrailingStop/StopLoss 触发后的限价止损
        # 单），不增加下行敞口、反而锁定结果——若对 SELL 也按"买入后跌到跌停"
        # 估算最坏损失，会在账户逼近日内亏损上限时把救命的止损 SELL 单误拒
        # （见 P0-001）。故 SELL 跳过本前向预判块；side 未知时保守起见仍执行
        # （不弱化对开仓的保护）。已 breach / 已实现亏损越过上限的拒单由上方
        # _breached / realized_pnl 检查对所有方向一视同仁负责（属 S-002 范畴），
        # 本次不改动。
        is_sell = str(side).upper() in ("SELL", "2")
        if new_qty > 0 and not is_sell:
            budget_remaining = self.__max_daily_loss + self._realized_pnl
            if budget_remaining <= Decimal(0):
                return (
                    False,
                    (
                        f"日内亏损预判拒绝: 已实现亏损={self._realized_pnl}, "
                        f"上限={self.__max_daily_loss}, 无剩余预算"
                    ),
                )
            # audit 2026-08-15（D 组预审 D-10）：price<=0 按未知价处理（与 None 同径
            # 跳过 worst_loss 预判块）。旧实现 price=0.0（华鑫市价单）进入块内并按
            # 零价算术退化为零预判，且块内异常走 fail-closed 拒单——与 xtquant 的
            # None 路径行为不对称。
            _px_known = False
            if price is not None:
                try:
                    _px_known = float(price) > 0
                except (TypeError, ValueError):
                    _px_known = False
            if instrument_id and _px_known:
                try:
                    px_dec = Decimal(str(price)) if not isinstance(price, Decimal) else price
                    qty_dec = Decimal(str(new_qty))
                    # RISK-DLG-01 修复：fallback 跌幅按标的分类（ST 5% / 北交所 30% / 其余 10%），
                    # 配置项 max_drop_pct_fallback 非 0 时覆盖分类默认值。
                    max_drop_pct = self._get_fallback_pct(instrument_id)
                    mdv = _get_mdv()
                    # 涨跌停取值统一走 G0 唯一入口 get_price_limits(§11 D):内部完成
                    # NaN / 非有限 / <=0 / 华鑫默认 0.0 / CTP DBL_MAX 哨兵(abs>=1e300)
                    # 兜底,任一侧无效 → 该侧 None。杜绝旧 `lower_limit > 0` 自校验被
                    # CTP DBL_MAX 哨兵(>0 恒真)骗成 worst_unit_loss=0 的危险 fail-open。
                    # 复用本方法已构造的 mdv 实例同源取价(view=mdv)。
                    try:
                        _upper, lower = get_price_limits(instrument_id, view=mdv)
                    except Exception:
                        # G0 取价异常(行情服务故障等)→ lower=None → 退 fallback 估算,
                        # 而非由外层 except 降级 budget-only(后者会在行情故障时放过
                        # 风险开仓单,即另一种 fail-open)。保持「取不到价就保守估」语义。
                        lower = None
                    if lower is not None and px_dec > 0:
                        worst_unit_loss = max(px_dec - Decimal(str(lower)), Decimal(0))
                    else:
                        # lower 取 None(A 股缺涨跌停 / 期货无 limit / 停牌 / 取价异常)→
                        # 退回 max_drop_pct 估算(A 股回归 + 期货无 limit 兜底)。此
                        # fallback 绝不可删——直接删 = lower 缺失即 worst_loss=0 危险 fail-open。
                        worst_unit_loss = px_dec * max_drop_pct
                    worst_loss = qty_dec * worst_unit_loss
                    # §11 审计 P2:期货最坏损失须乘合约乘数(A股 mult=1 无变化;IF/IC 乘数
                    # 200~300,不乘则最坏损失低估数百倍 → S-13 放过会击穿日亏上限的开仓单)。
                    # 乘数缺失(期货无 NT cache 注入)→ fail-closed 拒该开仓单,绝不按 1 低估。
                    wl_mult = self._worst_loss_multiplier(instrument_id)
                    if wl_mult is None:
                        return (
                            False,
                            (
                                f"日内亏损前向预判拒绝(S-13): 期货乘数缺失(NT cache 未注入?)"
                                f"无法估最坏损失,fail-closed 拒开仓单 instrument={instrument_id}"
                            ),
                        )
                    worst_loss = worst_loss * wl_mult
                    projected_pnl = self._realized_pnl - worst_loss
                    # D-11: 相等即拒（与 MTM 评估口径统一）
                    if projected_pnl <= -self.__max_daily_loss:
                        return (
                            False,
                            (
                                f"日内亏损前向预判拒绝(S-13): 最坏单笔损失={worst_loss}, "
                                f"已实现={self._realized_pnl}, "
                                f"投影 PnL={projected_pnl} < 上限-{self.__max_daily_loss}, "
                                f"instrument={instrument_id} side={side} qty={new_qty}"
                            ),
                        )
                except Exception as _e:
                    # 审计修复(GLM-5.1 #779 C11, P2): S-13 worst_loss 估算异常改为
                    # fail-closed 拒单。旧实现(R-01)记 error 后落到下方 return(True,"")
                    # = budget-only 检查(部分 fail-open),估算失败时大额开仓单仍可能放行
                    # 而实际最坏损失远超剩余预算。与紧邻上方「乘数缺失 fail-closed」
                    # (本方法内 wl_mult is None 分支)一致,估算异常一律拒单更安全。
                    logger.error(
                        "S-13 worst_loss 估算异常（fail-closed 拒单）: %s",
                        _e,
                        exc_info=True,
                    )
                    self._audit(
                        "S-13_ESTIMATION_EXCEPTION",
                        {
                            "error": str(_e),
                            "instrument_id": instrument_id,
                            "side": side,
                            "fallback": "fail_closed",
                        },
                    )
                    return (
                        False,
                        (
                            f"日内亏损前向预判拒绝(S-13 估算异常 fail-closed): "
                            f"instrument={instrument_id} side={side} qty={new_qty}, error={_e}"
                        ),
                    )
        return (True, "")

    def check_can_trade(
        self,
        new_qty: int = 0,
        *,
        instrument_id: str = "",
        side: str = "",
        price: Decimal | float | None = None,
    ) -> tuple[bool, str]:
        """日内亏损前向校验（向后兼容接口）.

        A-04 重构：核心逻辑委托 _check_can_trade_locked，
        本方法负责锁管理 + 快照持久化 + 告警回调.

        推荐新代码使用 ``check()`` + GuardResult 代替.
        """
        alert_payload = None
        should_trigger_stop = False
        snapshot = None
        archive_date = None
        result: tuple[bool, str] = (True, "")
        with self._lock:
            archive_date = self._check_date_roll_locked()
            result = self._check_can_trade_locked(
                new_qty,
                instrument_id=instrument_id,
                side=side,
                price=price,
            )
            if not result[0]:
                _, alert_payload, should_trigger_stop = self._evaluate_breach_unlocked(
                    "check_can_trade"
                )
            if archive_date is not None:
                snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        if alert_payload is not None and self._alert_cb is not None:
            try:
                self._alert_cb(alert_payload)
            except Exception as _alert_err:
                logger.exception("发布亏损告警失败: %s", _alert_err)
        if should_trigger_stop:
            self._trigger_emergency_stop()
        return result

    def on_trade(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        price: Decimal,
        commission: Decimal = Decimal(0),
        trade_id: str = "",
        order_id: str = "",
        strategy_id: str = "",
    ) -> None:
        """PositionFeed 订阅回调，委托到 record_fill."""
        if trade_id or order_id or strategy_id:
            logger.debug(
                "on_fill: trade_id=%s order_id=%s strategy_id=%s",
                trade_id,
                order_id,
                strategy_id,
            )
        from my_trader_pkg.position.position_feed import current_trade_delivery

        delivery = current_trade_delivery(self)
        if delivery is None:
            self.record_fill(instrument_id, side, quantity, price, commission)
        else:
            self.record_fill(instrument_id, side, quantity, price, commission, _delivery=delivery)

    # ── §11 D2:期货成本/盈亏接入 ────────────────────────────────────
    def set_futures_ledger(self, ledger: Any, *, instrument_cache: Any = None) -> None:
        """注入期货成本账本(``CtpPositionLedger``)+ NT 合约 cache(乘数源),§11 D2。

        决策 A:期货成本/未实现/已实现盈亏走 ``CtpPositionLedger``(它已是期货多空真值
        权威,#439 NEG 也读它),**不**混入 A 股共享 ``PositionCostLedger`` —— 避开其被
        DailyLoss + NEG 双写的预存坑 R1。A 股账户不注入 → 期货分支全程 no-op,A 股口径
        完全不变。

        **激活路径与当前状态(§11 审计 P3-2 更新,旧"整条 no-op"表述已过时)**:本方法调用方是
        ``CtpExecutionClient._inject_futures_ledger_into_daily_loss``(连接期 ``conn.ledger`` 就绪后)。
        CtpExecutionClient 拿到 DailyLossGuard 引用经 **#454
        ``run_hft_engine._inject_ctp_daily_loss_guard`` 独立构造专属实例注入**(account_id=CTP-<user_id>;
        P1H-017 后不再用会与单账户 HX "default" 碰撞的全局单例;CTP exec client 不进
        ``exec_clients_by_account``、不走 ``wire_multi_account_guards`` 的 per-account 注入,故走该旁路)
        → 故本期货分支**在生产已生效**(已实现 + 未实现盈亏均计入日内硬限制);勿据旧注释臆断缺席。

        Parameters
        ----------
        ledger
            ``CtpPositionLedger`` 实例(``CtpExecState.ledger``);需提供
            ``cost_instrument_ids()`` / ``unrealized(iid, price, multiplier)``。
            传 ``None`` 解除注入。**审计 INT-12**:本 guard 是 **per-account 实例**
            (``run_hft_engine._inject_ctp_daily_loss_guard`` 每个 CTP 账户构造独立
            ``DailyLossGuard(account_id=CTP-<user_id>)``),故 ``_futures_ledger`` **单槽**
            正确(一实例服务一账户);与 NEG/EPG 进程级单例用 ``_futures_ledgers[account_id]``
            多账户注册表聚合是**有意不同**。未来支持多 CTP 账户须保持「每账户独立
            DailyLossGuard 实例」约定,勿把单槽改成后写覆盖前写。
        instrument_cache
            NT ``cache``,``get_multiplier`` 读 ``FuturesContract.multiplier`` 的权威源。
            缺它期货乘数 fail-closed(不按 1.0 低估)→ 期货持仓浮亏本轮不计入硬限制,
            故装配应**同时**注入。
        """
        with self._lock:
            self._futures_ledger = ledger
            if instrument_cache is not None:
                self._futures_instrument_cache = instrument_cache
        logger.info(
            "DailyLossGuard 期货账本已注入 account_id=%s ledger=%s cache=%s",
            self._account_id,
            type(ledger).__name__ if ledger is not None else None,
            "on" if instrument_cache is not None else "off",
        )

    def add_futures_realized(self, delta_cny: Decimal | float) -> None:
        """把期货平仓**已实现盈亏增量**(CNY,**已乘乘数**)计入日内已实现盈亏(决策 4)。

        由 CTP 成交回报链(``execution.on_ctp_trade_report``)对平仓笔调用:
        ``CtpPositionLedger.apply_trade`` 返回的原始价差 realized × G0 ``get_multiplier``
        注入的乘数。与 A 股 ``record_fill`` 的 ``_realized_pnl`` **同一字段**累加(日内
        硬限制据 realized + unrealized 合计判)。breach **即时评估**(与 ``record_fill``
        一致):注入超限亏损立即触发告警 + 紧急停止,不再等到下次 ``check_can_trade``。
        """
        delta = delta_cny if isinstance(delta_cny, Decimal) else Decimal(str(delta_cny))
        if delta.is_nan() or delta.is_infinite():
            logger.warning("add_futures_realized: delta=%r 非法(NaN/Inf),忽略", delta_cny)
            return
        if delta == 0:
            return
        alert_payload = None
        should_trigger_stop = False
        archive_date = None
        with self._lock:
            archive_date = self._check_date_roll_locked()
            self._realized_pnl += delta
            # dlg-1 修复 (audit/opus48-20260615): 与 ``record_fill`` / ``record_pnl`` 一致,
            # 期货已实现盈亏增量也必须落盘 —— 否则纯期货 CTP 账户一笔平仓后,若在下次
            # record_fill / check_unrealized_breach 落盘前崩溃重启,``_restore_from_db``
            # 读到旧值,当日期货已实现亏损被低估,日内硬限制被静默放宽。
            # BUG-002 修复: 与 ``record_fill`` 一致即时评估 breach —— 否则纯期货 CTP 账户
            # 一笔超限平仓亏损后, breach/告警/急停要等到下次 check_can_trade 才触发,
            # 窗口期内日内硬限制被延迟放宽。
            _, alert_payload, should_trigger_stop = self._evaluate_breach_unlocked(
                "add_futures_realized"
            )
            snapshot = self._capture_snapshot()
        self._flush_persist(snapshot)
        self._do_archive(archive_date)
        if alert_payload is not None and self._alert_cb is not None:
            try:
                self._alert_cb(alert_payload)
            except Exception:
                logger.exception("发布亏损告警失败")
        if should_trigger_stop:
            self._trigger_emergency_stop()

    def record_fill(
        self,
        instrument_id: str,
        side: str,
        filled_qty: int,
        price: Decimal,
        commission: Decimal | float = 0,
        *,
        _delivery: dict[str, Any] | None = None,
    ) -> None:
        """记录一笔成交，更新已实现盈亏.

        使用 FIFO 持仓成本跟踪：
        - BUY: 记录开仓成本 (price, qty) 到持仓队列;
          BUY 手续费直接扣到 realized_pnl（见下方"语义说明"）.
        - SELL: 按 FIFO 从持仓队列中取出成本，计算已实现盈亏
          realized_pnl += (sell_price - buy_price) * min(sell_qty, buy_qty)
                         - commission * (matched_qty / filled_qty)

        语义说明（BUY commission, 2026-05 修复）
        ----------------------------------------
        严格意义上"已实现 PnL"应该只在平仓后产生, BUY 手续费在传统会计里
        计入持仓成本基准（即 cost += commission/qty）.但 ``DailyLossGuard``
        的目标是测量"日内现金亏损硬限制", BUY 手续费是真金白银的当日现金
        支出, 必须计入日内亏损测量, 否则:
          - 高频策略每天产生上千笔 BUY, 累计 BUY commission 数千元被静默丢失
          - 守卫低估亏损, 硬限制可能被绕过
        故 ``self._realized_pnl -= _commission`` 在 BUY 时立即生效;
        如果未来需要严格"已实现 PnL" 语义, 应另开 ``cash_pnl`` 字段, 而非
        让 BUY commission 漏记账.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        side : str
            买卖方向，"BUY" 或 "SELL".
        filled_qty : int
            成交数量（正数）.
        price : Decimal
            成交价格.
        commission : Decimal | float, optional
            手续费（按比例分摊到每笔 FIFO 匹配），默认 0.
        """
        managed = _delivery is not None
        stages: dict[str, Any] = _delivery if _delivery is not None else {}
        snapshot = None
        archive_date = None
        alert_payload = None
        should_trigger_stop = False
        with self._lock:
            if not stages.get("accounting_done"):
                if "archive_date" not in stages:
                    stages["archive_date"] = self._check_date_roll_locked()
                archive_date = stages["archive_date"]
                before_pnl = self._realized_pnl
                before_breach = (self._breached, self._breach_time)
                with self._ledger.lock:
                    previous = self._ledger.long.get(instrument_id)
                    before_costs = deque(previous) if previous is not None else None
                side_recognized = False
                try:
                    if filled_qty <= 0:
                        logger.warning(f"record_fill: filled_qty={filled_qty} <= 0, 忽略")
                    else:
                        _price_decimal = (
                            price if isinstance(price, Decimal) else Decimal(str(price))
                        )
                        if (
                            _price_decimal.is_nan()
                            or _price_decimal.is_infinite()
                            or _price_decimal <= 0
                        ):
                            logger.warning(f"record_fill: price={price} 非法(<=0/NaN/Inf)，忽略")
                        else:
                            _commission = (
                                Decimal(str(commission))
                                if not isinstance(commission, Decimal)
                                else commission
                            )
                            if _commission.is_nan() or _commission.is_infinite():
                                logger.warning(
                                    "record_fill: commission=%s 非法(NaN/Inf)，按 0 处理",
                                    commission,
                                )
                                _commission = Decimal(0)
                            side_upper = side.upper()
                            side_recognized = True
                            if side_upper == "BUY":
                                with self._ledger.lock:
                                    # 必须传 _price_decimal 而非原始 price: float 直传会被
                                    # position_tracker._require_finite_positive_price 拒
                                    # (float 无 is_finite, AttributeError) —— 转换契约由
                                    # test_daily_loss_guard_killers_s5 钉死.
                                    position_tracker.record_buy(
                                        self._ledger.long, instrument_id, _price_decimal, filled_qty
                                    )
                                # BUY commission 修复（2026-05）: 见 docstring 语义说明.
                                # 旧实现完全丢弃 _commission 参数, 导致每天上千笔 BUY 的手续费
                                # 在 daily_loss 测量中消失, 硬限制可能被绕过.
                                if _commission != Decimal(0):
                                    self._realized_pnl -= _commission
                            elif side_upper == "SELL":
                                with self._ledger.lock:
                                    pnl_delta, remaining_qty = position_tracker.record_sell(
                                        self._ledger.long,
                                        instrument_id,
                                        _price_decimal,
                                        filled_qty,
                                        commission=_commission,
                                    )
                                self._realized_pnl += pnl_delta
                                if remaining_qty > 0:
                                    if filled_qty > 0 and _commission != Decimal(0):
                                        unmatched_commission = (
                                            _commission
                                            * Decimal(str(remaining_qty))
                                            / Decimal(str(filled_qty))
                                        )
                                    else:
                                        unmatched_commission = Decimal(0)
                                    self._realized_pnl -= unmatched_commission
                                    logger.critical(
                                        "record_fill: SELL %s 剩余 %d 股无对应 BUY 成本记录，"
                                        "使用卖出价 %.4f 作为fallback成本，PnL增量=%s（含手续费分摊 %s）",
                                        instrument_id,
                                        remaining_qty,
                                        _price_decimal,
                                        -unmatched_commission,
                                        unmatched_commission,
                                    )
                            else:
                                # 未知 side（既非 BUY 也非 SELL）—— 旧实现静默跳过, 让上游
                                # PositionFeed/HuaxinExecutionClient 的数据完整性 bug
                                # 直接造成成交记账丢失, 进而 daily_loss 测量失真.
                                # 改 error 级别（不是 warning）让监控告警立即触发.
                                side_recognized = False
                                logger.error(
                                    "record_fill: 未知 side=%r (期望 BUY/SELL), instrument=%s "
                                    "qty=%d price=%s — 成交完全跳过记账, 必须排查上游数据源",
                                    side,
                                    instrument_id,
                                    filled_qty,
                                    _price_decimal,
                                )
                            if side_recognized:
                                # 未识别的 side 不改变 state, 跳过 evaluate/capture 避免无谓 CPU.
                                # 跨日 archive 仍由外层条件兜底.
                                _, alert_payload, should_trigger_stop = (
                                    self._evaluate_breach_unlocked("record_fill")
                                )
                except Exception:
                    # 尚未写出 SQLite；回滚本次计算使失败重试不再扣费或消耗 FIFO。
                    if managed:
                        with self._ledger.lock:
                            if before_costs is None:
                                self._ledger.long.pop(instrument_id, None)
                            else:
                                self._ledger.long[instrument_id] = before_costs
                            self._realized_pnl = before_pnl
                            self._breached, self._breach_time = before_breach
                    raise
                stages.update(
                    accounting_done=True,
                    capture_needed=side_recognized or archive_date is not None,
                    alert_payload=alert_payload,
                    should_trigger_stop=should_trigger_stop,
                )
            archive_date = stages["archive_date"]
            alert_payload = stages["alert_payload"]
            should_trigger_stop = stages["should_trigger_stop"]
        # 熔断/告警不能等待 SQLite 或归档恢复；记账阶段已确认，不重复费用。
        if (
            alert_payload is not None
            and self._alert_cb is not None
            and not stages.get("alert_done")
        ):
            try:
                self._alert_cb(alert_payload)
            except Exception:
                logger.exception("发布亏损告警失败")
            stages["alert_done"] = True
        if should_trigger_stop and not stages.get("stop_done"):
            self._trigger_emergency_stop()
            stages["stop_done"] = True
        if stages["capture_needed"] and "snapshot" not in stages:
            with self._lock:
                stages["snapshot"] = self._capture_snapshot()
        snapshot = stages.get("snapshot")
        if snapshot is not None and not stages.get("persist_done"):
            if managed:
                self._flush_persist(snapshot, strict=True)
            else:
                self._flush_persist(snapshot)
            stages["persist_done"] = True
        if not stages.get("archive_done"):
            self._do_archive(archive_date)
            stages["archive_done"] = True

    def record_pnl(self, pnl: Decimal) -> None:
        """直接记录一笔已实现盈亏（用于外部已计算好的 PnL）.

        BUG-003 修复: 与 ``record_fill`` / ``add_futures_realized`` 一致即时评估 breach,
        注入超限亏损立即触发告警 + 紧急停止,不再等到下次 ``check_can_trade``。
        """
        if pnl.is_nan() or pnl.is_infinite():
            logger.warning("record_pnl: pnl=%r 非法(NaN/Inf),忽略", pnl)
            return
        snapshot = None
        archive_date = None
        alert_payload = None
        should_trigger_stop = False
        with self._lock:
            archive_date = self._check_date_roll_locked()
            self._realized_pnl += pnl
            _, alert_payload, should_trigger_stop = self._evaluate_breach_unlocked("record_pnl")
            snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        if alert_payload is not None and self._alert_cb is not None:
            try:
                self._alert_cb(alert_payload)
            except Exception:
                logger.exception("发布亏损告警失败")
        if should_trigger_stop:
            self._trigger_emergency_stop()

    def mark_to_market(
        self,
        instrument_id: str,
        current_price: Decimal,
    ) -> Decimal:
        """按市价计算指定标的的未实现盈亏.

        基于 FIFO 持仓成本队列计算：
        - LONG: unrealized = (current_price - avg_cost) * total_qty
        - SHORT: unrealized = (avg_cost - current_price) * total_qty

        Returns
        -------
        Decimal
            未实现盈亏（CNY）.若无持仓记录则返回 Decimal("0").
        """
        snapshot = None
        archive_date = None
        with self._lock:
            archive_date = self._check_date_roll_locked()
            result = self._mtm_single(instrument_id, current_price)
            if archive_date is not None:
                snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        return result

    def mark_all_to_market(
        self,
        prices: dict[str, Decimal],
    ) -> tuple[Decimal, Decimal]:
        """按市价计算所有持仓的总未实现盈亏和总敞口.

        Parameters
        ----------
        prices : dict[str, Decimal]
            标的价格映射，键为 instrument_id，值为当前价格.

        Returns
        -------
        (total_unrealized_pnl: Decimal, total_exposure: Decimal)
            total_unrealized_pnl: 所有标的未实现盈亏之和
            total_exposure: realized + unrealized 合计（含未实现亏损时的总风险敞口）
        """
        snapshot = None
        archive_date = None
        with self._lock:
            archive_date = self._check_date_roll_locked()
            total_unrealized = self._compute_unrealized_pnl_unlocked(prices)
            total_exposure = self._realized_pnl + total_unrealized
            if archive_date is not None:
                snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        return (total_unrealized, total_exposure)

    def check_unrealized_breach(self) -> None:
        """检查未实现亏损是否触发硬限制（含节流）.

        最快每秒检查一次.当 realized + unrealized 合计亏损超过
        max_daily_loss 时触发 breach（与 check_can_trade / record_fill
        共享同一 breached 状态）.

        由 ``EventBridge.publish_quote`` 在每笔行情通过差分/节流后调用
        （见 ``tick_diff_suppressor.py:333``）.内部从 ``MarketDataView``
        取最新价计算未实现盈亏.
        """
        alert_payload = None
        should_trigger_stop = False
        snapshot = None
        archive_date = None
        with self._lock:
            archive_date = self._check_date_roll_locked()
            self._cross_check_store()
            # 审计 2026-09-14（钱侧批 5 M2-C04）：节流窗口属 TTL 语义，必须用单调钟
            # （common/clock.py 自定「monotonic_ns 用于排序/TTL、wall_ns 用于审计/日志」）。
            # 旧实现用 wall_ns：NTP 回拨使 now − last 恒负 → 恒节流 → 未实现盈亏 breach
            # 检查永久停摆（fail-open）。monotonic_ns 不受回拨影响，语义与其余
            # 使用 monotonic 的 TTL 守卫一致。
            now = clock.monotonic_ns()
            if now - self._last_breach_check_ns < self._BREACH_CHECK_INTERVAL_NS:
                pass
            else:
                self._last_breach_check_ns = now
                has_costs = self._has_costs_unlocked()
                if not self._breached and self.__max_daily_loss > 0 and has_costs:
                    newly_breached, alert_payload, should_trigger_stop = (
                        self._evaluate_breach_unlocked("mark_to_market")
                    )
                    if newly_breached:
                        snapshot = self._capture_snapshot()
            if archive_date is not None and snapshot is None:
                snapshot = self._capture_snapshot()
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        if alert_payload is not None and self._alert_cb is not None:
            try:
                self._alert_cb(alert_payload)
            except Exception:
                logger.exception("发布亏损告警失败")
        if should_trigger_stop:
            self._trigger_emergency_stop()

    @property
    def unrealized_pnl(self) -> Decimal:
        """当前所有持仓的未实现盈亏合计（基于最新价格缓存）."""
        self._maybe_refresh()
        with self._lock:
            return self._compute_unrealized_pnl_unlocked()

    @property
    def total_pnl(self) -> Decimal:
        """已实现 + 未实现盈亏合计."""
        self._maybe_refresh()
        with self._lock:
            return self._realized_pnl + self._compute_unrealized_pnl_unlocked()

    def _mtm_single(self, instrument_id: str, current_price: Decimal) -> Decimal:
        """单标的未实现盈亏（调用前必须持锁）."""
        with self._ledger.lock:
            return position_tracker.mtm_single(self._ledger.long, instrument_id, current_price)

    def _has_costs_unlocked(self) -> bool:
        with self._ledger.lock:
            if self._ledger.long:
                return True
        # §11 D2:期货账本有持仓也算"有成本"——否则期货-only 的 CTP DailyLoss
        # (A 股 PositionCostLedger 全程空)会让 check_unrealized_breach 的 has_costs
        # 门控恒 False → 期货浮亏永不评估 breach。
        fl = self._futures_ledger
        if fl is not None:
            try:
                return bool(fl.cost_instrument_ids())
            except Exception as exc:
                # 审计 2026-09-13 (MS-A-06): 旧实现静默 return False —— 读期货账本
                # 异常时 has_costs 门控判否 → 未实现盈亏 breach 评估整轮跳过且零告警,
                # 恰好重开 §11 D2 堵过的洞(期货-only 账户浮亏永不评估)。读失败时无法
                # 判定是否有成本: 语义保持跳过（与 _futures_unrealized_unlocked 的
                # 「读账本异常本轮跳过」同款 —— 该路径同样取不到浮亏数据）,
                # 但必须告警让运维可见（对齐同文件 _futures_unrealized_unlocked 口径）。
                logger.warning(
                    "DailyLoss 读期货账本合约集异常(has_costs 门控),"
                    "本轮跳过未实现盈亏 breach 评估: %s",
                    exc,
                )
                return False
        return False

    def _compute_unrealized_pnl_unlocked(
        self,
        prices: dict[str, Decimal] | None = None,
    ) -> Decimal:
        """基于给定价格计算所有持仓的未实现盈亏（调用前必须持锁）.

        Parameters
        ----------
        prices : dict[str, Decimal] | None
            标的价格映射.为 None 时从 MarketDataView 查询所有持仓标的.

        缺失行情处理（2026-05 改进可观察性）
        ------------------------------------
        缺失行情的持仓**当前行为是 unrealized 贡献=0**（mtm_all 跳过该 inst）.
        实际场景多数情况下 NT Cache 仍保留停牌前最后一笔行情, 所以"突然 None"
        罕见; 真正会触发 None 的场景是: 订阅未注册 / 退市 / Cache 未就绪.
        引入 lower_limit fallback 会造成大量虚假 breach (停牌只是没新报价,
        不代表跌停), 故**不改变 fallback 行为**, 只增加节流告警让运维可见.
        """
        if prices is None:
            with self._ledger.lock:
                inst_ids = list(self._ledger.long.keys())
            mdv = _get_market_data_view()
            resolved: dict[str, Decimal] = {}
            missing: list[str] = []
            for inst_id in inst_ids:
                p = mdv.get_price_or_none(inst_id)
                if p is not None:
                    resolved[inst_id] = p
                else:
                    missing.append(inst_id)
            if missing:
                self._log_missing_prices(missing)
            prices = resolved
        with self._ledger.lock:
            ashare = position_tracker.mtm_all(self._ledger.long, prices)
        # §11 D2:叠加期货未实现盈亏(读 CtpPositionLedger 成本 × 乘数,多空符号正确,
        # 缺价/缺乘数贡献 0)。在 self._ledger.lock(PositionCostLedger)**块外**计算——期货
        # 走 CtpPositionLedger(#443 起自带独立 RLock),与 PositionCostLedger 锁不嵌套;
        # 锁序 self._lock(guard)→ CtpPositionLedger._lock 单向无环(账本不回调 guard)。
        # A 股分支(上方)零改动。
        return ashare + self._futures_unrealized_unlocked()

    def _futures_unrealized_unlocked(self) -> Decimal:
        """期货持仓未实现盈亏合计(§11 D2,调用前必须持 ``self._lock``)。

        读注入的 ``CtpPositionLedger`` 成本队列(键 = 柜台**裸合约码** ``rb2410``),逐合约:
        ① 经 ``resolve_full_instrument_id``(#443,探 cache 拼 venue)把裸码归一为**全 NT id**
        ``rb2410.SHFE``;② 用全 id 取 ``MarketDataView`` 价(缺价贡献 0,遵 R3 停牌铁律,不引
        fallback)+ G0 ``get_multiplier`` 乘数(fail-closed,取不到跳过不按 1.0 低估);③ 账本
        ``unrealized(裸码, price, mult)`` 用**裸码**(账本键)算。未注入期货账本 → 0(A 股 no-op)。
        **始终自取 MDV 实时价**,不接受外部 ``prices``(那只作用于 A 股桶;期货异 key 空间)。

        **键归一化(#443 起已解决,与 NEG 同源同款)**:账本裸码 ↔ 行情/cache 全 NT id 经
        ``resolve_full_instrument_id`` 桥接 —— cache 已加载该期货合约即解析成功、浮亏正确计入;
        cache 查不到(合约未加载 / 非期货)→ 解析 None → fail-closed 跳过该标的(不臆造 venue、
        不按 1.0 低估)。坐实于 ``test_futures_raw_ledger_resolved_*`` /
        ``test_futures_unresolvable_contributes_zero``。

        ``CtpPositionLedger`` 自带 RLock,``cost_instrument_ids`` / ``unrealized`` 锁内只读;
        per-instrument try/except 兜底任何单合约异常,绝不崩整条 compute(与 NEG 同款保护)。
        锁序:外层 ``self._lock`` → 账本 ``_lock``(账本方法不回调本守卫,无环、无死锁)。
        """
        fl = self._futures_ledger
        if fl is None:
            return Decimal(0)
        cache = self._futures_instrument_cache
        try:
            raw_ids = fl.cost_instrument_ids()
        except Exception as exc:
            logger.warning("DailyLoss 读期货账本合约集异常,本轮跳过期货未实现盈亏: %s", exc)
            return Decimal(0)
        if not raw_ids:
            return Decimal(0)
        mdv = _get_market_data_view()
        total = Decimal(0)
        missing: list[str] = []
        for raw in raw_ids:
            full_id = resolve_full_instrument_id(raw, cache=cache)
            if full_id is None:
                # 裸码无法归一(cache 未加载该合约 / 无 cache)→ fail-closed 跳过(已在
                # _futures_multiplier_unlocked 之外单独告警一次,避免每轮刷屏用节流)。
                # 审计 INT-8(口径说明):此处用 resolve_full_instrument_id 探 NT cache 取
                # venue,而 web 发布(_publish_ledger_position)用账本 exchange_of。看似不同源,
                # 但**有意**:浮亏完整计算还需乘数(_futures_multiplier_unlocked →
                # get_multiplier),乘数**同样**只能从 NT cache 取;venue 与乘数统一依赖 cache
                # 是一致的保守约束 —— cache 缺该合约时即便用账本 venue 拼出 full_id,乘数仍
                # None → 跳过,净结果不变,故不为此 nit 改风控热路径。
                self._log_missing_prices([raw])
                continue
            price = mdv.get_price_or_none(full_id)
            if price is None:
                missing.append(full_id)
                continue  # 缺行情贡献 0(R3:停牌只是没新报价,不代表跌停,不假 breach)
            mult = self._futures_multiplier_unlocked(full_id)
            if mult is None:
                continue  # 乘数 fail-closed 跳过(已告警),绝不按 1.0 低估期货亏损
            try:
                # 账本 unrealized 用**裸码**(账本键);价/乘数用归一后全 id 取。
                total += fl.unrealized(raw, price, mult)
            except Exception as exc:
                logger.warning("DailyLoss 期货未实现盈亏计算异常 raw=%s: %s", raw, exc)
        if missing:
            self._log_missing_prices(missing)
        return total

    def _futures_multiplier_unlocked(self, full_instrument_id: str) -> float | None:
        """取期货合约乘数(委托 G0 ``get_multiplier``,显式注入 NT cache),取不到 → None。

        入参应为已经 ``resolve_full_instrument_id`` 归一化的**全 NT id**(``rb2410.SHFE``);
        ``is_futures`` 据 venue 判真 → ``get_multiplier`` 对 cache 未命中**fail-closed raise**
        (G0 #436),本函数 except 转 None。与 ``net_exposure_guard._futures_multiplier_unlocked``
        同款:期货乘数缺失**绝不**按 1.0 兜底(IF/IC 等乘数 200~300,按 1 算数百倍**低估**亏损
        → 日内硬限制对期货失效)。
        """
        cache = self._futures_instrument_cache
        if cache is None:
            logger.warning(
                "DailyLoss 期货乘数无 NT cache 注入(装配应同时注入 instrument_cache),"
                "fail-closed 不按 1.0 估算 iid=%s",
                full_instrument_id,
            )
            return None
        try:
            return get_multiplier(full_instrument_id, cache=cache)
        except Exception as exc:
            logger.warning(
                "DailyLoss 期货乘数取不到(get_multiplier fail-closed)iid=%s: %s",
                full_instrument_id,
                exc,
            )
            return None

    def _get_fallback_pct(self, instrument_id: str) -> Decimal:
        """RISK-DLG-01：按 instrument 分类提供不同 fallback 跌幅(S-13 最坏损失估算)。

        创业板(30xxxx)/科创板(688/689xxx) → 20% (0.20)
        北交所(8/4 开头及 920xxx 新代码段) → 30% (0.30)
        主板/中小板(60/00 开头等 6 位数字) → 10% (0.10)
        无法识别(非 6 位数字代码,如期货) → 20% (0.20, 保守值)

        注:不做 ST 判定 —— 本系统 instrument_id 是纯数字代码+venue(如 600000.SH),
        ST 标记只在证券简称里,代码层不可知;按所属板块跌幅估算偏保守方向,可接受。

        若配置项 ``max_drop_pct_fallback`` 非 0，则配置值覆盖分类默认值。
        """
        if self._max_drop_pct_fallback > Decimal(0):
            return self._max_drop_pct_fallback
        # 从 instrument_id 提取纯数字代码（去除 venue 后缀如 .SH/.SZ/.BJ）
        code = instrument_id.split(".")[0] if "." in instrument_id else instrument_id
        if len(code) == 6 and code.isdigit():
            # 北交所:8/4 开头 + 920 新代码段(2024 起);900xxx 为沪 B 走主板档
            if code[0] in ("8", "4") or code.startswith("920"):
                return Decimal("0.30")
            # 创业板 30xxxx / 科创板 688xxx、689xxx:±20%
            if code.startswith(("30", "688", "689")):
                return Decimal("0.20")
            # 主板/中小板:±10%
            return Decimal("0.10")
        # 无法识别的代码形态(期货/异常输入):取保守值 20%,宁可高估最坏损失
        return Decimal("0.20")

    def _worst_loss_multiplier(self, instrument_id: str) -> Decimal | None:
        """S-13 最坏损失的合约乘数:A股(非期货)→ ``Decimal(1)``;期货 → G0 ``get_multiplier``
        (显式注入 NT cache);期货乘数取不到(无 cache / 合约未加载)→ ``None``(fail-closed 信号,
        调用方据此拒该开仓单,绝不按 1 低估)。``instrument_id`` 为订单的**全 NT id**(含 venue,
        与 S-13 已有 get_price_limits 同口径)。
        """
        if not is_futures(instrument_id):
            return Decimal(1)  # A股无乘数,worst_loss 口径不变(零回归)
        try:
            return Decimal(str(get_multiplier(instrument_id, cache=self._futures_instrument_cache)))
        except Exception as exc:
            logger.warning(
                "DailyLoss S-13 期货乘数取不到(fail-closed,拒开仓单不按 1 低估)iid=%s: %s",
                instrument_id,
                exc,
            )
            return None

    def _log_missing_prices(self, missing: list[str]) -> None:
        """按 inst_id 节流告警: 每标的每 _MISSING_PRICE_LOG_INTERVAL_SEC 最多一次.

        持有 self._lock 调用. _missing_price_log_ts 仅在持锁路径读写, 不需额外锁.
        """
        now = clock.wall_sec()
        to_log: list[str] = []
        for inst_id in missing:
            last = self._missing_price_log_ts.get(inst_id, 0.0)
            if now - last >= self._MISSING_PRICE_LOG_INTERVAL_SEC:
                self._missing_price_log_ts[inst_id] = now
                to_log.append(inst_id)
        if to_log:
            logger.warning(
                "DailyLossGuard: %d 个持仓行情缺失 (unrealized 贡献按 0 计, 可能让深度浮亏不可见, "
                "排查行情订阅/退市/Cache 就绪状态): %s",
                len(to_log),
                to_log[:10],
            )

    def _evaluate_breach_unlocked(
        self,
        source: str,
    ) -> tuple[bool, dict[str, Any] | None, bool]:
        """评估是否触发日内亏损硬限制.

        将 realized + unrealized 合并计算，当总亏损超过
        ``__max_daily_loss`` 时标记 breach 并构造告警.

        锁约束（两把锁需要分清）:
          - 调用前必须持有 ``self._lock`` (Guard 锁) — ``_unlocked`` 后缀指
            "本方法不重复获取 Guard 锁", 不代表全程无锁.
          - 内部经由 ``_compute_unrealized_pnl_unlocked`` 会获取
            ``self._ledger.lock`` (持仓成本账本锁) 来计算未实现盈亏;
            ledger 锁与 guard 锁是两把独立的 mutex, 锁顺序固定为
            ``self._lock → self._ledger.lock``, 不可反序.

        Parameters
        ----------
        source : str
            触发来源标识，用于日志和告警（如 "check_can_trade"）.

        Returns
        -------
        (newly_breached, alert_payload, should_trigger_stop)
            newly_breached: 本次调用是否新触发了 breach
            alert_payload: 告警字典（仅 newly_breached 时非 None）
            should_trigger_stop: 是否应触发紧急停止
        """
        if self._breached or self.__max_daily_loss <= 0:
            return (False, None, False)
        unrealized = self._compute_unrealized_pnl_unlocked()
        total_pnl = self._realized_pnl + unrealized
        total_loss = -total_pnl
        if total_loss < self.__max_daily_loss:
            return (False, None, False)
        self._breached = True
        self._breach_time = clock.wall_sec()
        logger.critical(
            "日内亏损硬限制触发(%s)！realized=%s unrealized=%s total=%s 上限=%s",
            source,
            self._realized_pnl,
            unrealized,
            total_pnl,
            self.__max_daily_loss,
        )
        alert_payload = {
            "level": "critical",
            "category": "risk",
            "title": "日内亏损硬限制触发",
            "message": (
                f"[{self._account_id}] 日内亏损已达 {total_pnl} CNY，"
                f"超过上限 {self.__max_daily_loss} CNY."
                f"所有新开仓已被拒绝.(已实现={self._realized_pnl}, 未实现={unrealized})"
            ),
            "pnl": str(total_pnl),
            "realized_pnl": str(self._realized_pnl),
            "unrealized_pnl": str(unrealized),
            "max_daily_loss": str(self.__max_daily_loss),
            "account_id": self._account_id,
            "timestamp": clock.wall_sec(),
        }
        should_trigger_stop = self._auto_stop and self._emergency_stop_cb is not None
        # audit 2026-08-15（D 组预审 D-14）：cb 未注入时补 [P1-03] 告警 —— 旧实现
        # 该告警位于 _trigger_emergency_stop 内，而后者被 should_trigger_stop 门控，
        # cb=None 时永不进入（死分支）。生产装配 fail-fast 注入 cb，此处仅兜底
        # 可观测性：告警"无法自动平仓、请人工介入"。
        if not should_trigger_stop and self._emergency_stop_cb is None:
            self._logger.error(
                "[P1-03] 日内亏损已触发但 _emergency_stop_cb 未注入 —— 无法自动平仓，"
                "请人工介入处理（account_id=%s, max_daily_loss=%s）",
                self._account_id,
                self.__max_daily_loss,
            )
        return (True, alert_payload, should_trigger_stop)

    def get_open_positions(self) -> dict[str, dict[str, object]]:
        """获取当前持仓摘要（用于外部监控/日志）.

        Returns
        -------
        dict
            {instrument_id: {"qty": int, "avg_cost": Decimal, "count": int}}
        """
        snapshot = None
        archive_date = None
        with self._lock:
            archive_date = self._check_date_roll_locked()
            if archive_date is not None:
                snapshot = self._capture_snapshot()
            result: dict[str, dict[str, object]] = {}
            with self._ledger.lock:
                cost_items = list(self._ledger.long.items())
            for inst_id, cost_queue in cost_items:
                total_qty = sum(qty for _, qty in cost_queue)
                if total_qty == 0:
                    continue
                total_cost = sum(price * Decimal(str(qty)) for price, qty in cost_queue)
                avg_cost = total_cost / Decimal(str(total_qty))
                result[inst_id] = {
                    "qty": total_qty,
                    "avg_cost": avg_cost,
                    "count": len(cost_queue),
                }
        if snapshot is not None:
            self._flush_persist(snapshot)
        self._do_archive(archive_date)
        return result

    def reset(self) -> None:
        """手动重置当日亏损（仅用于测试或人工干预）.

        R-02 修复 (2026-06-11): 生产环境门控。
        当 MT_LIVE_TRADING_ALLOW=1 时，reset() 需要额外设置
        MT_GUARD_RESET_ALLOWED=1 才能执行，防止误操作绕过已触发的风控拦截。
        """
        if _env_bool_reset_gate("MT_LIVE_TRADING_ALLOW", False) and not _env_bool_reset_gate(
            "MT_GUARD_RESET_ALLOWED", False
        ):
            logger.error(
                "DailyLossGuard.reset() 在生产环境被拒绝: "
                "需设置 MT_GUARD_RESET_ALLOWED=1 才能重置风控守卫"
            )
            self._audit("RESET_BLOCKED", {"reason": "production_guard_gate"})
            return
        snapshot = None
        with self._lock:
            self._realized_pnl = Decimal(0)
            self._breached = False
            self._breach_time = 0.0
            self._trade_date = cn_trading_day()
            with self._ledger.lock:
                self._ledger.long.clear()
            self._last_breach_check_ns = 0
            # P3（2026-12-07 审计）：重置实例时清掉日结补算节流时间戳，避免
            # 复位后 30s 内被旧时间戳压掉（测试/人工干预期望立即重算）。
            self._last_recovery_attempt_ns = 0
            snapshot = self._capture_snapshot()
            logger.info("DailyLossGuard 已手动重置")
        if snapshot is not None:
            self._flush_persist(snapshot)

    # ── 快照接口（R8 工程债三项设计稿 §1，wiring 的 get_state/set_state 对） ──

    def get_state(self) -> dict[str, Any]:
        """捕获日界锚、触发标志与 runtime 收紧限额（JSON-able）.

        状态面（设计稿 §1.2 + §1.5a 决策·推荐口径）：快照只存日界锚与触发
        标志 + runtime 收紧的限额；内存累计与亏损明细**不入**——重启由
        ``_restore_from_db`` 从 PositionCostLedger 持久家重算（避免内存累计
        与账本双源漂移）。命名避开既有持久化快照键 ``_seq``（防语义冲突）。
        """
        with self._lock:
            return {
                "schema": "daily_loss_guard.v1",
                "trade_date": self._trade_date.isoformat(),
                "breached": self._breached,
                "breach_time": self._breach_time,
                "max_daily_loss": str(self.__max_daily_loss),
                "persist_failed": self._persist_failed,
            }

    def set_state(self, data: dict[str, Any]) -> None:
        """恢复快照。日界锚校验（非当日拒绝）+ 限额热更新同口径校验.

        快照损坏 / 跨日 → ValueError（wiring 按「其余守卫恢复失败=告警降级」
        分级，设计稿 §1.5c）；限额越界走 warning + 保留现值（与
        ``_on_max_daily_loss_changed`` 同语义）。已实现盈亏/账本**不从快照
        恢复**（构造期 ``_restore_from_db`` 已按持久家重建，设计稿 §1.5a）。
        """
        if not isinstance(data, dict):
            raise ValueError(f"DailyLossGuard.set_state 快照非 dict: {data!r}")
        try:
            snap_date = date.fromisoformat(str(data["trade_date"]))
        except (KeyError, ValueError) as e:
            raise ValueError(f"DailyLossGuard.set_state trade_date 非法: {e}") from e
        if snap_date != cn_trading_day():
            raise ValueError(
                f"DailyLossGuard.set_state 快照 trade_date={snap_date} 非当日"
                f"（{cn_trading_day()}），拒绝跨日恢复（日界锚守卫，防昨日熔断跨日复活）"
            )
        try:
            candidate = Decimal(str(data["max_daily_loss"]))
        except (KeyError, InvalidOperation, ValueError) as e:
            raise ValueError(f"DailyLossGuard.set_state 限额反序列化失败: {e}") from e
        if not candidate.is_finite() or candidate <= 0:
            raise ValueError(f"DailyLossGuard.set_state 拒绝非正/非有限 max_daily_loss={candidate}")
        # K-P0-1 同口径上界（防静默禁用守卫棘轮）
        if candidate > self._initial_max_daily_loss * Decimal(10):
            self._logger.warning(
                "DailyLossGuard.set_state: %s 超过初始值 %s 的 10 倍，拒绝恢复该限额（保留现值）",
                candidate,
                self._initial_max_daily_loss,
            )
            return
        with self._lock:
            self.__max_daily_loss = candidate
            self._breached = bool(data.get("breached", False))
            self._breach_time = float(data.get("breach_time", 0.0) or 0.0)
            self._persist_failed = bool(data.get("persist_failed", False))
        self._logger.info(
            "DailyLossGuard.set_state: max_daily_loss=%s breached=%s",
            candidate,
            self._breached,
        )

    def _trigger_emergency_stop(self) -> None:
        if self._emergency_stop_cb is None:
            logger.critical(
                "[P1-03] 亏损硬限制触发但 _emergency_stop_cb 未注入，"
                "无法自动平仓！新订单已通过 _breached=True 阻断，"
                "请立即人工介入平仓。"
            )
            return
        try:
            result = self._emergency_stop_cb()
            logger.critical("亏损硬限制触发 → 自动紧急停止已执行: %s", result)
        except Exception:
            logger.exception("自动紧急停止回调异常")
            with self._lock:
                self._breached = True
                self._breach_time = clock.wall_sec()
            logger.critical("紧急停止回调失败，已确保 breached=True 阻止后续下单，请人工介入！")

    def _on_max_daily_loss_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            candidate = Decimal(str(new_value))
        except Exception:
            logger.warning("DailyLossGuard: runtime 配置 max_daily_loss 无效: %s", new_value)
            return
        # is_finite() 先判:NaN/Inf 短路 —— 既挡 Infinity 静默禁用守卫,又避免
        # Decimal('NaN') 求 <=0 抛 InvalidOperation 逃逸出配置变更回调。
        if not candidate.is_finite() or candidate <= 0:
            logger.warning(
                "DailyLossGuard: 拒绝将 max_daily_loss 设为非正/非有限值 %s (当前值=%s)，"
                "此操作会静默禁用日内亏损硬限制",
                candidate,
                self.__max_daily_loss,
            )
            return
        # K-P0-1 对齐修复: 极大值等效于禁用守卫，增加上界校验（与 NetExposureGuard 同口径）
        _MAX_LOSS_MULTIPLIER = Decimal(10)
        if candidate > self._initial_max_daily_loss * _MAX_LOSS_MULTIPLIER:
            logger.warning(
                "DailyLossGuard: 热更新值 %s 超过初始值 %s 的 %s 倍，拒绝更新（防止静默禁用守卫）",
                candidate,
                self._initial_max_daily_loss,
                _MAX_LOSS_MULTIPLIER,
            )
            return
        with self._lock:
            self.__max_daily_loss = candidate
        logger.info("DailyLossGuard: max_daily_loss 运行时更新为 %s", candidate)

    def _on_auto_stop_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        if isinstance(new_value, bool):
            val = new_value
        elif isinstance(new_value, str):
            val = new_value.strip().lower() in ("1", "true", "yes", "on")
        else:
            val = bool(new_value)
        with self._lock:
            self._auto_stop = val
        logger.info("DailyLossGuard: auto_stop 运行时更新为 %s", val)

    def _on_max_drop_pct_fallback_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        """S-13 兜底跌幅运行时变更回调."""
        try:
            candidate = Decimal(str(new_value))
        except Exception:
            logger.warning(
                "DailyLossGuard: max_drop_pct_fallback 无效 %s (保持 %s)",
                new_value,
                self._max_drop_pct_fallback,
            )
            return
        if not candidate.is_finite() or not (Decimal(0) < candidate <= Decimal(1)):
            logger.warning(
                "DailyLossGuard: max_drop_pct_fallback 必须在 (0,1] 范围, 拒绝 %s (保持 %s)",
                candidate,
                self._max_drop_pct_fallback,
            )
            return
        with self._lock:
            self._max_drop_pct_fallback = candidate
        logger.info("DailyLossGuard: max_drop_pct_fallback 运行时更新为 %s", candidate)


# ─────────────────────────────────────────────────────────────────────────────
# N-02 配套（2026-05-07）：global lazy singleton getter.
#
# RiskPipeline.strict 模式要求关键 guard 通过 ``get_xxx_guard()`` 模块级 getter
# 注册（与 engine_position_guard / net_exposure_guard 对齐）.
#
# 注意：engine_assembly 走 per-account 路径会通过
# ``ExecutionClient.set_daily_loss_guard()`` 显式注入对应账户的实例 ——
# 此处的全局单例仅作为 RiskPipeline 启动期的"占位 + 默认配置"，让 strict 模式
# 能够注册成功；运行时风控仍以 client 注入的实例为准.
# ─────────────────────────────────────────────────────────────────────────────
_daily_loss_guard_singleton: DailyLossGuard | None = None
_daily_loss_guard_singleton_lock = threading.Lock()


def get_daily_loss_guard() -> DailyLossGuard:
    """获取全局兜底 ``DailyLossGuard`` lazy 单例."""
    global _daily_loss_guard_singleton

    if _daily_loss_guard_singleton is None:
        with _daily_loss_guard_singleton_lock:
            if _daily_loss_guard_singleton is None:
                # is_global_fallback=True:标记此单例为「全局兜底/占位」单例(从不被喂成交,
                # 账本应恒空)。_restore_from_db 据此忽略从脏持久化恢复出的幽灵合成持仓/breach,
                # 杜绝虚假日内硬止损。per-account 真 guard(engine_assembly.py:484)不传此标记。
                _daily_loss_guard_singleton = DailyLossGuard(is_global_fallback=True)
    return _daily_loss_guard_singleton


def reset_daily_loss_guard_for_test() -> None:
    """测试辅助: reset 已构造的全局单例,再把 lazy 槽置空.

    danger-zone 复核 (#2702): 仅测试 teardown 复位 API, 不改日亏阈值与 fail-closed 路径.

    不调用 ``get_daily_loss_guard()``，避免在没有单例时为清理而构造新 guard。
    ``DailyLossGuard.reset()`` 在 ``MT_LIVE_TRADING_ALLOW=1`` 时要求
    ``MT_GUARD_RESET_ALLOWED=1``；本测试辅助会在调用期间临时补齐并恢复原环境，
    避免测试门控用例删除该变量后让 autouse teardown 静默清理失败。
    """
    global _daily_loss_guard_singleton

    with _daily_loss_guard_singleton_lock:
        guard = _daily_loss_guard_singleton
        if guard is None:
            return
        needs_temp_allow = _env_bool_reset_gate(
            "MT_LIVE_TRADING_ALLOW", False
        ) and not _env_bool_reset_gate("MT_GUARD_RESET_ALLOWED", False)
        # I-P2-06 收敛: 进程级临时覆盖唯一授权形态 = scoped_env (退出自动还原原值/缺失 pop)
        if needs_temp_allow:
            with scoped_env("MT_GUARD_RESET_ALLOWED", "1"):
                guard.reset()
        else:
            guard.reset()
        _daily_loss_guard_singleton = None
