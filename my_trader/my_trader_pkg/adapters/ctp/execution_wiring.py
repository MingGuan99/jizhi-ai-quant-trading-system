# mypy: ignore-errors
"""CtpExecutionWiringMixin — CTP 执行客户端的连接装配 / wiring 方法族。

从 ``execution.py`` 提取,使用 Mixin 模式:``CtpExecutionClient`` 经多继承混入本类,
patch 路径 ``CtpExecutionClient._wire_*`` 通过 MRO 仍可达,无需改测试。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from decimal import Decimal
from typing import Any

from my_trader_pkg.common.retry import RetryPolicy

logger = logging.getLogger(__name__)


class CtpExecutionWiringMixin:
    """连接装配 / wiring 方法族(Mixin,不单独实例化)。"""

    # ── 连接(NT 协议:async) ──────────────────────────────────────
    async def _connect(self) -> None:
        from my_trader_pkg.adapters.ctp import nt_events
        from my_trader_pkg.adapters.ctp.live_trading_guard import is_placeholder_front

        # rc7 binds the owner loop lazily through ClientRuntime; keep the
        # compatibility alias in sync before CTP executor work starts.
        # ``_loop`` 由构造函数两分支对称显式落位，可安全直接判空；兜底取
        # NT 公共 ``loop`` property，缺省回落当前协程宿主 loop（``_connect``
        # 总在其上调度），``or`` 链保证不把 None 写回类型域。
        if self._loop is None:
            self._loop = getattr(self, "loop", None) or asyncio.get_running_loop()

        # §11 审计 P2-7:dry-run(占位 / 空前置地址)直接跳过真连(对齐 huaxin._connect)。
        # 不建连接、不查持仓/资金、不 wire 风控(均依赖真连);self._conn 保持 None →
        # 下单热路径 _submit_order 命中「连接未就绪」安全拒单,与下单门控 Rule 2 同口径
        # (is_placeholder_front 唯一权威判定),占位地址下完全不碰柜台。含 CTP 通道的节点
        # dry-run 由此不再真连柜台(此前真连 = 本审计项缺口)。_disconnect 对 conn=None 幂等。
        if is_placeholder_front(self._front_address):
            logger.warning(
                "CTP _connect:占位 / 空前置地址 (%s),跳过真连(dry-run 模式);"
                "设 CTP_ALLOW_LIVE_TRADING=1 且提供真实 CTP_TRADER_FRONT 以启用实盘。",
                self._front_address or "(missing)",
            )
            return

        # 复核 NEW-11:connection(模块级 import _api → openctp 原生扩展)的 import 放在占位
        # 短路**之后** —— dry-run 节点完全不加载 CTP SDK(openctp-ctp 的 Linux wheel 有
        # import 即 core dump 前科,core dump 不可被 try/except 兜住、会带走同进程 A 股通道;
        # live_trading_guard 是纯 Python,留在函数头无害)。
        from my_trader_pkg.adapters.ctp.connection import CtpTraderConnection

        conn = CtpTraderConnection(
            broker_id=self._broker_id,
            user_id=self._user_id,
            password=self._password,
            trader_front=self._front_address,
            app_id=self._app_id,
            auth_code=self._auth_code,
            subscribe_resume_mode=self._subscribe_resume_mode,
            order_throttle_per_sec=self._order_throttle_per_sec,
            order_throttle_burst=self._order_throttle_burst,
            degraded_after_sec=self._degraded_after_sec,
            flow_path=self._flow_path or None,  # 审计 INT-6:空串退 None → connection 默认目录
        )
        # ★审计 P2-1:把 conn 的 SPI 派发目标设为本 client 的 NT 事件 loop,
        # 回报 hook(含 CID 反查)即在 loop 线程执行,移出 C++ 回调线程。
        conn._loop = self._loop
        # M1b:注册本 client 为回报 observer → 柜台回报转 NT generate_* 事件(loop 线程内)
        conn.set_report_observer(self)
        self._conn = conn
        # §11 D2:连接就绪(conn.ledger 已建)后,把本账户的 CtpPositionLedger + NT cache
        # 注入已设的 DailyLossGuard,让其期货未实现盈亏分支读到账本。装配期 _conn=None
        # 取不到 conn.ledger,故注入落在此处(幂等,见 _inject_futures_ledger_into_daily_loss)。
        self._inject_futures_ledger_into_daily_loss()

        # connect() 阻塞等 threading.Event,放线程池跑,避免阻塞事件 loop。
        ok = await self._loop.run_in_executor(None, conn.connect, 25.0)
        if not ok:
            # DeepSeek-v2 审计 P2-B 修复: 连接失败/超时后 release 半初始化
            # SDK 资源(C++ 线程/流文件句柄),防止泄漏。
            try:
                conn.release()
            except Exception:
                logger.exception("CTP 连接失败后 release 异常(非致命)")
            raise ConnectionError(f"CTP 交易连接失败(front={self._front_address})")
        logger.info(
            "CtpExecutionClient 已连接 CTP: front_id=%d session_id=%d trading_day=%s",
            conn.front_id,
            conn.session_id,
            conn.trading_day,
        )
        # 审计 20260915 独立复核 must-fix(布防点回归):节流时钟必须在**开缓冲前**拨到
        # "现在" —— 缓冲结束补放的成交经 observer 触发 _refresh_trading_account_bg,若此刻
        # 时钟仍是 __init__ 初值 0.0,后台刷新会与紧随其后的同步 query_trading_account
        # 同型并发(共享 _acct_event/柜台 ~1 次/秒限频,rc=-3 现 fail-visible 会炸首连)。
        # 末位布防无法追溯抑制已在缓冲窗口内触发的刷新,故必须前置。
        self._acct_refresh_last = time.monotonic()
        # 初始化持仓账本(供开平推导)。审计 20260915 P2(RESUME 重放 vs 快照竞态):查询
        # 窗口内到达的成交回报(SDK 续传重放/新成交)先缓冲,快照落地后按水位丢弃已在
        # 快照内的重放、补放快照后的新成交 —— 否则重放成交在 load_snapshot 之后 apply_trade
        # 会双记账本。getattr 守卫兼容旧 stub/测试假 conn(无该方法时行为不变)。
        _begin_buf = getattr(conn, "begin_trade_buffering", None)
        _end_buf = getattr(conn, "end_trade_buffering", None)
        if _begin_buf is not None and _end_buf is not None:
            _begin_buf()
            try:
                await self._loop.run_in_executor(None, conn.query_positions, 5.0)
            finally:
                _end_buf()
        else:
            await self._loop.run_in_executor(None, conn.query_positions, 5.0)
        # 上报账户资金(NT account state)
        await self._loop.run_in_executor(None, conn.query_trading_account, 5.0)
        self._emit_account_state()

        # §10/§11 收尾:把全市场期货合约建成 NT FuturesContract 推进**共享 NT cache** ——
        # 期货风控数据地基。乘数(NEG/margin 经 get_multiplier)/ 精度 / 涨跌停下游全从
        # cache.instrument() 取;不灌则期货单 fail-closed 全被拒(详见 reload_... 注释)。
        # 每交易日重连重确认结算时 _connect 再调本方法即刷新(设计 §10:期货合约每日新增/退市)。
        await self.reload_instruments_into_cache()

        # 注册本账户到「账本就绪注册表」(position_today_yd):标记此 CTP 账户的 web 持仓由
        # **账本驱动**路径发布(_publish_ledger_position),从而让 nt_position_event_to_wire
        # 对其抑制 NT 原生 PositionEvent(经 is_ledger_account 判定),杜绝两源竞写(NT net
        # 折叠对冲 + 漏 Web 带外单 → 与账本背离)。account_id 与 _set_account_id 一致 =
        # CTP-<user_id>(发布 / 抑制 / 注册三处同键)。须在 _publish_ledger_snapshot 之前。
        try:
            from my_trader_pkg.position.position_today_yd import register_ledger

            register_ledger(f"CTP-{self._user_id}", conn.ledger)
        except Exception:  # pragma: no cover - 展示增强,注册失败不影响交易
            logger.exception("注册 CTP 持仓账本就绪注册表失败(非致命)")

        # §11 B 块接线:把本连接的实时持仓账本注入组合级 NetExposureGuard(见方法注释).
        self._wire_futures_exposure_to_neg()
        # §11 A 残留修复:把同一实时账本注入 EnginePositionGuard,使期货单标的上限按账本
        # gross(|long|+|short|)而非 NT net 校验(锁仓 net 折叠会误拒降险平腿)。guard 由
        # run_hft_engine 启动期独立注入,此处补账本(幂等,见 _wire_engine_position_guard_ledger)。
        self._wire_engine_position_guard_ledger()
        # §11 收尾:把柜台动态权益注入同一 NEG 作**回撤维度**基准(_initial_equity),
        # 否则纯 CTP 节点回撤硬限制静默缺席(见方法注释)。须在 query_trading_account /
        # _wire_futures_exposure_to_neg 之后(依赖 trading_account 与 _net_exposure_guard)。
        self._wire_futures_initial_equity_to_neg()
        # §11 D #5「另一半」:把全局 FatFingerGuard 单例引用存进 self._fat_finger_guard,
        # 供 _submit_order 逐单穿涨跌停(乌龙指)校验。期货涨跌停逻辑 #438/D-fix 已就位但
        # 此前不可达(只在 _do_check 内、仅经 huaxin risk_pipeline 触达,CTP 不经 pipeline)。
        self._wire_fat_finger_guard()
        # §11 期货价格线风控共享 blocker 修复:把 CTP 富行情(含涨跌停)按期货 venue 路由
        # 注册进全局 MarketDataView,让 FatFinger 穿涨跌停 / DailyLoss worst_loss 等走
        # get_price_limits 的期货价格线风控在纯 CTP / 混合节点都取得到价(见方法注释)。
        # 不依赖 trading_account / 账本,放在 wiring 末尾即可。本方法修复后上面 FatFinger
        # 接线即从「逻辑就位但取价 no-op」转为真正生效。
        self._wire_ctp_rich_quote_provider()
        # web 持仓展示(账本驱动):连接就绪、账本已由 query_positions 灌满后,全量发一次
        # 当前持仓(含隔夜仓 —— NT portfolio 对 CTP 从不被柜台播种,唯账本是完整真值),
        # 让 web 起始即显示完整期货持仓。publisher 由 _inject_ctp_position_publisher 在
        # _connect 前注入;未注入(纯 stub / 测试)→ no-op。须在 _wire_ctp_rich_quote_provider
        # 之后(unrealized best-effort 取 mark 价依赖富行情已注册)。
        self._publish_ledger_snapshot()

        # 启动 DLQ 重试 worker(失败的 NT 事件异步重放;DLQ 不可用则跳过)
        if self._event_dlq is not None and not self._dlq_retry_running:
            self._dlq_retry_running = True
            self._dlq_task = self._loop.create_task(nt_events.run_ctp_event_dlq_retry_loop(self))

    async def reload_instruments_into_cache(self) -> int:
        """(每交易日)拉全市场期货合约 → 建 NT ``FuturesContract`` → 推进**共享 NT cache**;返回成功注册数。

        §10/§11 收尾:``CtpInstrumentProvider`` 此前从不接线,合约从不入 cache → 期货风控
        取不到合约元数据全 fail-closed:``_submit_order`` 的 margin 校验 ``cache.instrument()``
        恒 ``None`` → deny;NEG 校验里 ``get_multiplier(cache=...)`` 查无 → ``raise ValueError``
        → deny。本方法把合约灌进 ``self.cache``(data / exec 共享同一对象),让乘数 / tick /
        涨跌停下游真正取得到,期货风控数据地基通电。

        **数据源 = 交易 API**:``ReqQryInstrument`` 在交易通道,只有本 client 持有的
        ``CtpTraderConnection`` 能查;故加载落在 exec ``_connect``,而非 data client
        (其 ``CtpMdConnection`` 无合约查询能力)。cache 共享 → data client 的
        ``_convert_and_handle`` 与各风控 guard 经 ``node.cache`` 同样读得到本方法灌入的合约。

        **每交易日重载**(设计 §10:期货合约每日新增 / 退市):CTP 每交易日重连 + 重确认结算,
        ``_connect`` 再调本方法即刷新;长连跨交易日由外部日切调度直接调本(公开)方法。**幂等**:
        每次新建 provider 拉当日全量、``cache.add_instrument`` 按 id 覆盖。已退市合约不主动从
        cache 删(NT cache 无公开删除入口且无害 —— 对其下单交易所自会拒)。

        **fail-soft**:加载失败只 ``log.critical`` + 返回 0,**绝不阻断连接** —— 连接此刻已完成
        登录 / 查资金 / 查持仓,不能因合约查询超时整体回滚;且下游 ``get_multiplier`` 仍
        fail-closed(期货单全拒),降级后果安全(绝不会按乘数 1 裸跑放过超限单)。这与
        ``_wire_futures_exposure_to_neg`` 的 fail-fast 取向不同:那里注入失败会让敞口按乘数 1
        **裸跑**(P0,必须 fail-fast 拦);这里加载失败下游已自带 fail-closed,故 fail-soft 即可。
        """
        conn = self._conn
        if conn is None or self.cache is None:
            logger.warning(
                "CTP 合约加载跳过(conn 就绪=%s / cache 就绪=%s)",
                conn is not None,
                self.cache is not None,
            )
            return 0
        # 查询 + 建合约(load_all_async 走 run_in_executor 拉柜台、loop 线程内建 FuturesContract)。
        # 这一步失败(连接抖动 / ReqQryInstrument 超时)→ fail-soft 返回 0(realistic case)。
        try:
            from my_trader_pkg.adapters.ctp.instrument_provider import CtpInstrumentProvider

            provider = CtpInstrumentProvider(conn, clock=self.clock)
            await provider.load_all_async()
            contracts = list(provider.get_all().values())
        except Exception:
            logger.critical(
                "CTP 合约查询/构建失败(account=CTP-%s);期货风控将因取不到合约元数据对所有"
                "期货单 fail-closed 拒单,请排查 ReqQryInstrument / 交易连接",
                self._user_id,
                exc_info=True,
            )
            return 0
        # 逐合约入共享 cache:单合约 add 失败只跳过该合约、不连累其它(返回**真实**成功数,
        # 与 cache 状态一致 —— 避免"中途异常→返回 0 但 cache 已部分注册"的语义不一致)。
        added = 0
        provider = self.instrument_provider
        for inst in contracts:
            # rc7 Cache 只读：合约经 InstrumentProvider 登记 + 适配器 _handle_instrument
            # 发 Instrument 事件，由 DataEngine 写入共享 cache。fail-soft：单合约失败只跳过
            # 该合约（返回真实成功数），连接已登录不可因合约注册失败整体回滚。
            try:
                provider.add(inst)
                self._handle_instrument(inst)
                added += 1
            except Exception:
                logger.exception("CTP 合约 %s 注册失败(跳过该合约)", getattr(inst, "id", "?"))
        logger.info(
            "CTP 已把 %d/%d 个期货合约注册进 NT cache(account=CTP-%s;乘数/精度/涨跌停下游可取)",
            added,
            len(contracts),
            self._user_id,
        )
        return added

    # ── 重连后轻量重同步(P1-1,observer 回调,在 loop 线程执行) ──────
    def on_ctp_trader_reconnected(self) -> None:
        """CTP 交易通道自动重连 + 重确认结算后的轻量重同步入口(由 conn 在 loop 线程回调)。

        CTP SDK 内部自动重连只触发 ``OnFrontConnected``→重登录→重确认结算(见
        ``connection.on_rsp_settlement_confirm`` 的重连分支),**不**重查持仓/资金/合约、
        也不通知本 client;而首连的全量初始化(``_connect``)此刻早已返回、不再跑。若不
        重同步,client 的持仓账本 / 资金 / 合约 cache 停留在断线前快照(跨交易日尤其致命:
        今昨仓翻转、资金变化、合约新增/退市)。

        本方法在 loop 线程内调度一个异步任务做轻量重同步(阻塞查询走 ``run_in_executor``
        不占 loop 线程)。**防重入**:多次快速重连只跑一次(``_resync_in_progress`` 守卫,
        避免并发 query 撞 conn 的 threading.Event)。``_loop`` 为 None(smoke/无 loop)→
        理论不可达(observer 仅生产注册、彼时 ``_loop`` 已设),防御性跳过。
        """
        loop = self._loop
        if loop is None:  # pragma: no cover - observer 仅生产注册,_loop 必已设
            return
        if self._resync_in_progress:
            logger.warning(
                "CTP 重连轻量重同步已在进行中,跳过本次重复调度 (account=CTP-%s)", self._user_id
            )
            return
        self._resync_in_progress = True
        # 必须持强引用:event loop 仅弱引用 Task,丢弃返回值则可能在运行前被 GC 回收,
        # 致 _resync_after_reconnect 的 finally 永不执行、_resync_in_progress 永久卡 True
        # → 此后所有重连重同步被防重入守卫静默跳过(对齐 _dlq_task 强引用范式)。
        self._resync_task = loop.create_task(self._resync_after_reconnect())

    async def _resync_after_reconnect(self) -> None:
        """重连后轻量重同步:重查持仓/资金 + 上报 AccountState + 重载合约 + 重设回撤基准。

        与 ``_connect`` 的全量初始化复用同一组方法(单一权威,不另写一套):
          1. ``query_positions`` —— 把柜台最新持仓刷进 ``conn.ledger``(NEG/EPG/今昨仓展示
             读的是同一活账本,自动跟随;跨交易日今昨仓翻转在此落地);
          2. ``query_trading_account`` + ``_emit_account_state`` —— 刷新资金并上报 NT;
          3. ``reload_instruments_into_cache`` —— 刷新合约 cache(跨交易日新增/退市);
          4. ``_wire_futures_initial_equity_to_neg`` —— **重新尝试**注入 NEG 回撤基准。

        ★回撤基准为何不强制 reset:``NetExposureGuard._initial_equity`` 是**进程级全局单槽**
        (与华鑫 A 股账户共享,first-wins;见 ``_wire_futures_initial_equity_to_neg`` 注释)。
        盲目 reset 会连带清掉 A 股基准(P0 回归),且会抹掉日内已累计的回撤峰值。故此处只
        **幂等重试**(基准从未成功注入时补上,如首连 Balance 暂不可用),已有非零基准则跳过。
        跨交易日的基准刷新由「每日重启引擎(CTP 每日须重登录 + 重确认结算)」自然完成 ——
        真正的 SDK 长连跨日续跑是少见路径,精确的 per-account 日切 NAV 基准属独立工作。

        **不**重做 ``_wire_futures_exposure_to_neg`` / ``_wire_*_guard`` / 富行情注册:这些
        绑的是**对象引用**(conn.ledger / 全局单例 / MDV venue 槽),SDK 自动重连未换 conn
        对象、未调 ``_disconnect`` 注销,故引用仍有效,重做反而多余。

        失败隔离:任一步异常只 ``log``、不冒泡(重同步是状态刷新,不是下单主链;失败留
        下次重连 / 对账兜底)。``finally`` 清防重入标志。
        """
        # audit/GLM-5.1-20260614 P2 #12 + AUTH-RETRY 收敛: 重同步有界重试
        # (最多 3 次,退避 1s/2s) 委托 RetryPolicy，禁止手写 2**attempt。
        # 柜台查询瞬时失败不再直接放弃;仍非致命 —— 最终失败留下次重连 / 对账兜底。
        _resync_policy = RetryPolicy(
            max_attempts=3,
            base_delay=1.0,
            backoff_factor=2.0,
            max_delay=60.0,
            jitter=False,
        )
        try:
            for _attempt in range(_resync_policy.max_attempts):
                try:
                    conn = self._conn
                    if conn is None:  # pragma: no cover - 断开竞态防御
                        return
                    # 审计 20260915 P2(RESUME 重放 vs 快照竞态):重同步查持仓同样开缓冲
                    # (长断线恢复时重放 backlog 最大,竞态窗口最宽)。getattr 守卫兼容 stub。
                    # 独立复核 must-fix:每轮重试前同样前置布防节流时钟(与 _connect 同口径)。
                    self._acct_refresh_last = time.monotonic()
                    _begin_buf = getattr(conn, "begin_trade_buffering", None)
                    _end_buf = getattr(conn, "end_trade_buffering", None)
                    if _begin_buf is not None and _end_buf is not None:
                        _begin_buf()
                        try:
                            await self._loop.run_in_executor(None, conn.query_positions, 5.0)
                        finally:
                            _end_buf()
                    else:
                        await self._loop.run_in_executor(None, conn.query_positions, 5.0)
                    await self._loop.run_in_executor(None, conn.query_trading_account, 5.0)
                    self._emit_account_state()
                    await self.reload_instruments_into_cache()
                    # 清逐合约保证金率缓存:跨交易日重连后费率可能调整,允许下一单退静态默认率 +
                    # 惰性重查最新率(否则去重集让老合约永不重查,沿用旧率)。conn 无该方法(旧 stub)→
                    # getattr 守卫跳过(行为不变)。
                    reset_mr = getattr(conn, "reset_margin_rate_cache", None)
                    if reset_mr is not None:
                        reset_mr()
                    self._wire_futures_initial_equity_to_neg()
                    # web 持仓展示(账本驱动):重连重查后账本已刷新(跨交易日今昨翻转 / 隔夜仓变化
                    # 在此落地),全量重发让 web 跟随真实持仓(NT portfolio 对 CTP 不对账,只账本完整)。
                    self._publish_ledger_snapshot()
                    logger.critical(
                        "CTP 交易重连后轻量重同步完成(持仓/资金/合约已刷新)(account=CTP-%s)",
                        self._user_id,
                    )
                    break
                except Exception:
                    if _attempt < _resync_policy.max_attempts - 1:
                        # delay_for_attempt 为 1-based；与旧手写指数退避(0→1s,1→2s) 等价
                        _wait = _resync_policy.delay_for_attempt(_attempt + 1)
                        logger.warning(
                            "CTP 重连后轻量重同步失败(第%d次,%.0fs 后重试)(account=CTP-%s)",
                            _attempt + 1,
                            _wait,
                            self._user_id,
                            exc_info=True,
                        )
                        await asyncio.sleep(_wait)
                    else:
                        logger.exception(
                            "CTP 重连后轻量重同步最终失败(非致命,留下次重连/对账兜底)(account=CTP-%s)",
                            self._user_id,
                        )
        finally:
            self._resync_in_progress = False

    def _wire_futures_exposure_to_neg(self) -> None:
        """把**本连接的实时持仓账本**注入组合级 ``NetExposureGuard`` 作期货敞口真值源.

        §11 B 块接线(决策 X:期货多空真值唯一权威 = ``CtpPositionLedger``).让 NEG 算
        期货净 / 总敞口时读真账本(对冲场景 long=short → NT net_qty≈0 会被 PositionStore
        过滤掉,只有账本有多空真值).

        ★关键:注入的是 ``self._conn.ledger`` —— 即 ``OnRtnTrade``(``apply_trade``)/
        ``OnRspQryInvestorPosition``(``load_snapshot``)实时维护的那一份(下单组单 /
        ``register_ledger`` 今昨仓展示也全用它).**不是** ``self.ledger``:``CtpExecState``
        与 ``CtpTraderConnection`` 各自 ``__init__`` 一份 ``CtpPositionLedger``,client 经
        ``CtpExecState.__init__`` 自带的 ``self.ledger`` 在生产**从不被更新 = dead**,注它
        NEG 会永远读到空账本 → 期货敞口恒 0.

        ``cache``(乘数源)用 ``self.cache``(= ``node.cache``,与 B 块装配侧
        ``wire_multi_account_guards`` 的 ``set_instrument_cache`` 同一对象;此处一并注入
        保证本路径自足,即便装配侧未对 CTP 账户跑过该装配).

        **fail-fast(与 ``engine_assembly`` S-010 同构)**:注入失败必须中止连接 ——
        若静默吞掉,``_futures_ledger`` 停留 ``None``,后续期货订单 ``is_fut=False`` 走
        A 股分支(净/总增量**无乘数**),IF/IC 等敞口低估数百倍、放过真实超限单,期货
        敞口硬限制整场静默缺席(P0).``set_*`` 仅加锁置属性、实践中不会失败,fail-fast
        是 P0 防御,真触发即说明 NEG / 配置 / position_store 病了,拒绝裸跑.
        """
        try:
            from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

            neg = get_net_exposure_guard()
            # §11 多账户聚合:按 account_id(CTP-<user_id>)注册本账户账本,**不再覆盖**
            # 其它 CTP 账户的账本(组合级 NEG 单例,多账户须跨账户聚合期货敞口)。
            neg.set_futures_position_ledger(
                self._conn.ledger,
                account_id=f"CTP-{self._user_id}",
                instrument_cache=self.cache,
            )
            # 存引用供 _submit_order 逐单 pre-trade 净/总敞口校验(与 _margin_guard 同构)。
            self._net_exposure_guard = neg
        except Exception as neg_err:
            logger.critical(
                "注入 CtpPositionLedger 到 NetExposureGuard 失败 (account_id=CTP-%s),"
                "拒绝继续以避免期货敞口风控按乘数 1 裸跑: %s",
                self._user_id,
                neg_err,
            )
            raise RuntimeError(
                f"NetExposureGuard 期货持仓账本注入失败 (account_id=CTP-{self._user_id});"
                f"CTP 连接拒绝建立以避免期货敞口风控缺席。原始错误: {neg_err}"
            ) from neg_err
        logger.info(
            "NetExposureGuard 已注入 CTP 实时持仓账本作期货敞口真值源 (account_id=CTP-%s)",
            self._user_id,
        )

    def _wire_futures_initial_equity_to_neg(self) -> None:
        """把 CTP 账户**动态权益**(``trading_account["Balance"]``)注入组合级 NEG 作回撤基准.

        §11 期货风控收尾(**回撤维度** NAV 基准缺口):``NetExposureGuard`` 的
        ``max_drawdown_pct`` / ``max_drawdown_abs`` 依赖 ``_initial_equity > 0`` ——
        见 ``net_exposure_guard.py`` 回撤分支 ``if effective_peak > 0`` 跳过:基准 0 时
        ``peak_equity`` 恒 0(从建仓起一路亏损时 equity≤0 → peak 永不转正),回撤硬限制
        **永不触发**(净/总敞口、保证金维度不受影响,仍逐单生效)。

        该基准对 huaxin / xtquant 账户由 ``PortfolioAccess``(NAVActor / xtquant 推送资金)
        + NEG ``_lazy_init_equity_if_needed`` 自愈注入。但**纯 CTP 期货节点**两条路都断:
        CTP exec client 不进 ``exec_clients_by_account``、不走
        ``engine_assembly.wire_multi_account_guards`` / ``_wire_neg_initial_equity``,也无
        任何路径把 CTP 资金推给 ``PortfolioAccess.set_fund_balance``(``get_fund_balance``
        的 provider fallback 是华鑫专属 ``adapters.common.fund_query``)→ ``is_fund_ready``
        恒 False → ``get_total_equity()`` 恒 None → NEG lazy-init 永不注入 →
        ``_initial_equity`` 长期 0 → CTP 下单链路回撤维度静默缺席(P1)。

        本独立路径(与 ``_wire_futures_exposure_to_neg`` 同时机,均在 ``_connect`` 查完
        ``query_trading_account`` 之后)直接用柜台**动态权益** ``Balance`` 经幂等
        ``try_set_initial_equity_if_needed`` 注入。

        为何**不**走 ``PortfolioAccess.get_total_equity()``(权威源唯一的考量)::

            get_total_equity = cash(available + frozen) + Σ|net_qty| × price

        对**期货**会把名义价值(还漏乘数)叠加到动态权益上 —— 期货动态权益(Balance)
        本已含持仓浮盈亏 MTM,再加 Σ|qty|×price 是重复计数、数量级失真。期货账户 NAV 的
        权威值就是柜台**动态权益**,此处只是把 ``_emit_account_state`` 已取的**同一字段**
        复用作回撤基准,**不**重新实现 NAV。

        与 ``_wire_futures_exposure_to_neg`` 的 fail-fast **不同**,本方法非 fail-fast
        (与 ``engine_assembly._wire_neg_initial_equity`` 同):回撤基准缺失只让**回撤维度**
        降级,不是反向放过超限单;``Balance`` 缺失 / 非正 / 解析失败 → 仅 warning 跳过
        (留待重连补),不阻塞 CTP 连接建立。幂等(first-wins):多账户 / 混合节点下由首个
        注入者定基准(全局单槽 NAV 的既有限制,见 ``PortfolioAccess`` R3-4)。
        """
        neg = self._net_exposure_guard
        if neg is None:  # _wire_futures_exposure_to_neg 失败会 fail-fast,正常不可达;防御性跳过
            return
        acct = getattr(self._conn, "trading_account", None)
        balance = acct.get("Balance") if acct else None
        if balance is None:
            logger.warning(
                "NEG: CTP 动态权益不可用(trading_account 无 Balance),回撤基准未注入 —"
                "回撤硬限制在补注入前对 CTP 失效 (account_id=CTP-%s)",
                self._user_id,
            )
            return
        try:
            nav = Decimal(str(balance))
        except (ArithmeticError, ValueError, TypeError):
            logger.warning(
                "NEG: CTP 动态权益解析失败 (Balance=%r),回撤基准未注入 (account_id=CTP-%s)",
                balance,
                self._user_id,
            )
            return
        if not nav.is_finite() or nav <= 0:
            logger.warning(
                "NEG: CTP 动态权益非法 (Balance=%s,非有限正数),回撤基准未注入 (account_id=CTP-%s)",
                nav,
                self._user_id,
            )
            return
        if neg.try_set_initial_equity_if_needed(nav):
            logger.info(
                "NEG: 已用 CTP 动态权益注入 initial_equity (account_id=CTP-%s nav=%s) —"
                "回撤计算基准就绪",
                self._user_id,
                nav,
            )
        else:
            logger.info(
                "NEG: initial_equity 已有非零基准,跳过 CTP 注入 (account_id=CTP-%s nav=%s)",
                self._user_id,
                nav,
            )

    def _wire_fat_finger_guard(self) -> None:
        """把全局 ``FatFingerGuard`` 单例引用存进 ``self._fat_finger_guard``,供
        ``_submit_order`` 逐单 pre-trade 穿涨跌停(乌龙指)校验(§11 D #5「另一半」)。

        FatFinger 的期货涨跌停逻辑(``is_futures`` + G0 ``get_price_limits``)在 #438/
        D-fix 已就位,但只在 ``FatFingerGuard._do_check`` 内被调,而 ``_do_check`` 仅经
        huaxin risk_pipeline(Layer 4)触达 —— 期货走独立 CTP 执行链、不经该 pipeline,
        故期货穿涨跌停硬拒此前**不可达**。本方法补上接线:让 CTP 执行链拿到 FatFinger
        引用,在 ``_submit_order`` 调 ``check_price_limit`` 逐单校验。

        取的是模块级单例 ``get_fat_finger_guard()``(与 NEG ``get_net_exposure_guard``
        同范式;FatFinger 涨跌停校验**无需 per-connection 状态** —— 不依赖 ``conn.ledger``
        / cache,只需任一 guard 实例,故直接自连全局单例,不走装配期 set_*)。

        **best-effort(与 ``_wire_futures_exposure_to_neg`` / margin 的 fail-fast 刻意
        不同)**:注入失败仅 WARNING、不中止连接。理由:穿涨跌停由**交易所本身硬拒**
        (期交所拒收越过当日涨跌停的报单)兜底,客户端 FatFinger 只是「少跑一次往返 +
        给清晰乌龙指原因」的前置 sanity check、**非唯一防线**;为它 halt 整条 CTP 通道
        不成比例(对照 NEG/margin 那种**无交易所兜底**的组合级敞口/保证金风控才必须
        fail-fast)。``get_fat_finger_guard()`` 是惰性单例 getter、实践中不会失败,本兜底
        近乎理论防御。
        """
        try:
            from my_trader_pkg.risk.fat_finger_guard import get_fat_finger_guard

            self._fat_finger_guard = get_fat_finger_guard()
            logger.info(
                "FatFingerGuard 已注入 CTP 下单热路径作穿涨跌停校验 (account_id=CTP-%s)",
                self._user_id,
            )
        except Exception as ffg_err:
            logger.warning(
                "FatFingerGuard 注入失败 (account_id=CTP-%s,降级:穿涨跌停由交易所兜底,"
                "不阻断连接): %s",
                self._user_id,
                ffg_err,
            )

    def _wire_ctp_rich_quote_provider(self) -> None:
        """把 CTP 富行情按**期货 venue 路由**注册进全局 ``MarketDataView``(本任务核心修复)。

        §11 期货价格线风控共享 blocker:CTP 富行情(含涨跌停 ``upper_limit`` /
        ``lower_limit``)只写进本 client 的 ``_latest_quotes``,**从未**注册进全局
        ``MarketDataView`` → 纯 CTP 节点 ``get_price_limits("rb2510.SHFE")`` 恒 ``(None,
        None)`` → 所有走 G0 ``get_price_limits`` 的期货价格线风控(``FatFingerGuard`` 穿
        涨跌停硬拒、``DailyLossGuard`` worst_loss …)静默 no-op(P1)。本方法补上注册。

        **按 venue 路由、不裸覆盖默认槽**:华鑫(A 股)在 ``__init__`` 已 ``set_rich_quote_provider``
        占默认槽,CTP 若也裸 set 会「最后 set 者赢」覆盖华鑫 → 混合节点(华鑫 A 股 + CTP
        期货)A 股取价全失效(P0 回归)。故注册到 :data:`SUPPORTED_FUTURES_EXCHANGES`
        venue 专属槽(``set_rich_quote_provider(..., venues=...)``),期货 venue 走 CTP、
        A 股 venue 仍走默认槽,互不覆盖。修复后 ``FatFingerGuard`` 期货穿涨跌停、
        ``DailyLossGuard`` worst_loss **自动生效,无需改 guard 侧**。

        **provider 用 ``get_rich_quote_by_full_id``(非 ``get_rich_quote``)**:``_latest_quotes``
        以柜台裸合约码为键,MDV 按全 NT id 查 → 须经全 id→裸码归一(见该方法注释)。
        bound 方法引用存 ``self._mdv_rich_quote_fn``,供 ``_disconnect`` 按身份守卫注销
        (多 CTP 账户 last-wins 注册同 venue 时不误删他人)。

        **fail-fast(与 ``_wire_futures_exposure_to_neg`` S-010 同构)**:注册仅加锁置 dict、
        实践不会失败;真触发即说明 MDV 单例病了,拒绝裸跑(期货价格线风控整场静默缺席是
        本就要修的隐形缺口,宁停勿带病启动)。

        **已知残留(P2,多 CTP 账户,当前生产单账户不触发)**:富行情是 venue-global,但
        venue 专属槽是**单 provider**(``_rich_quote_providers_by_venue[SHFE]``)。同进程装配
        多个 CTP 账户时各自只把行情写回**自己**的 ``_latest_quotes``(``live_data_client``
        per-client),而 venue 槽 last-wins 只指向最后注册的那个账户 → 非最后账户订阅的合约
        ``get_price_limits`` 取价 miss、其期货价格线风控**弱化**(非完全 fail-open:DailyLoss
        退 max_drop_pct 兜底、FatFinger limit=None 时跳过)。NEG 期货账本已按 account_id 多账户
        注册表聚合(决策对照),但富行情天然 venue-global 不分账户,正解须把 venue 槽扩成 provider
        链(首个非 None 命中)。多 CTP 账户是 M1-M3 之后 scope,留 chip 另案。
        """
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view

            from my_trader_pkg.adapters.ctp.constants import SUPPORTED_FUTURES_EXCHANGES

            fn = self.get_rich_quote_by_full_id
            self._mdv_rich_quote_fn = fn
            get_market_data_view().set_rich_quote_provider(fn, venues=SUPPORTED_FUTURES_EXCHANGES)
        except Exception as exc:
            logger.critical(
                "注册 CTP 富行情到 MarketDataView(期货 venue 路由)失败,拒绝继续以避免"
                "期货涨跌停/价格线风控静默缺席 (account_id=CTP-%s): %s",
                self._user_id,
                exc,
            )
            raise RuntimeError(
                f"CTP 富行情 MarketDataView 注册失败 (account_id=CTP-{self._user_id});"
                f"CTP 连接拒绝建立以避免期货价格线风控缺席。原始错误: {exc}"
            ) from exc
        logger.info(
            "CTP 富行情已按期货 venue 路由注册进 MarketDataView (account_id=CTP-%s, "
            "venues=%s) — 期货涨跌停/价格线风控取价就绪",
            self._user_id,
            ",".join(sorted(SUPPORTED_FUTURES_EXCHANGES)),
        )

    def _unwire_ctp_rich_quote_provider(self) -> None:
        """从全局 ``MarketDataView`` 注销本 client 的期货 venue 富行情 provider(幂等、非致命)。

        **身份守卫**:多 CTP 账户 last-wins 注册同一 venue 时,只清掉确属本 client 的那份
        (按 ``is`` 比对,见 ``MarketDataView.unregister_rich_quote_provider``),不误删他人
        仍 live 的注册。注销后清 ``_mdv_rich_quote_fn``,重复调用安全。
        """
        fn = getattr(self, "_mdv_rich_quote_fn", None)
        if fn is None:
            return
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view

            from my_trader_pkg.adapters.ctp.constants import SUPPORTED_FUTURES_EXCHANGES

            get_market_data_view().unregister_rich_quote_provider(
                fn, venues=SUPPORTED_FUTURES_EXCHANGES
            )
        except Exception:  # pragma: no cover - 非致命
            logger.exception("注销 CTP 富行情 MarketDataView provider 失败(非致命)")
        self._mdv_rich_quote_fn = None

    async def _disconnect(self) -> None:
        # 注销 CTP 富行情 venue 专属 provider(身份守卫,见方法注释)。
        self._unwire_ctp_rich_quote_provider()
        # 注销今/昨仓展示 provider(幂等)
        try:
            from my_trader_pkg.position.position_today_yd import unregister_ledger

            unregister_ledger(f"CTP-{self._user_id}")
        except Exception:  # pragma: no cover - 非致命
            logger.debug(
                "注销今/昨仓展示 provider 失败(非致命)，继续断开: %r", self._user_id, exc_info=True
            )
            pass
        # §11 多账户聚合:从组合级 NEG 注销本账户期货账本(对齐 register/unregister 生命周期),
        # 避免 NEG 断开后仍按已死连接的陈旧账本聚合敞口。幂等、非致命(注销失败不阻断断开)。
        try:
            from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

            get_net_exposure_guard().unregister_futures_position_ledger(f"CTP-{self._user_id}")
        except Exception:  # pragma: no cover - 非致命
            logger.debug(
                "从 NEG 注销期货账本失败(非致命)，继续断开: %r", self._user_id, exc_info=True
            )
            pass
        # §11 A 残留修复:从 EnginePositionGuard 注销本账户期货账本(对齐 NEG 生命周期),
        # 避免断开后仍按陈旧账本算 gross。幂等、非致命。
        epg = getattr(self, "_engine_position_guard", None)
        if epg is not None and hasattr(epg, "unregister_futures_position_ledger"):
            with contextlib.suppress(Exception):
                epg.unregister_futures_position_ledger(f"CTP-{self._user_id}")
        # 先停 DLQ 重试 worker
        self._dlq_retry_running = False
        if self._dlq_task is not None:
            self._dlq_task.cancel()
            self._dlq_task = None
        if self._conn is not None:
            await self._loop.run_in_executor(None, self._conn.release)
            self._conn = None

    def _emit_account_state(self) -> None:
        """把 conn 查到的资金转成 NT AccountState(M1b 第一增量:仅余额,保证金细化留后)。"""
        from my_trader_pkg.adapters.ctp.execution_utils import cny as _cny

        acct = getattr(self._conn, "trading_account", None)
        if not acct:
            return
        try:
            from nautilus_trader.model import AccountBalance, MarginBalance, Money

            currency = self.base_currency or _cny()
            bal_v = float(acct.get("Balance", 0.0) or 0.0)
            avail_v = float(acct.get("Available", 0.0) or 0.0)
            # §11 审计 P3-4:保 AccountBalance 不变式 total==locked+free。罕见口径 Available>Balance
            # 时把 free 夹到 Balance(locked=0),避免 NT 构造校验抛异常致 AccountState 上报被静默吞。
            free_v = min(avail_v, bal_v) if bal_v >= 0.0 else avail_v
            total = Money(bal_v, currency)
            free = Money(free_v, currency)
            locked = Money(max(0.0, bal_v - free_v), currency)
            balance = AccountBalance(total=total, locked=locked, free=free)
            # M-06 修复:上报 CTP 柜台返回的保证金信息(CurrMargin/FrozenMargin)。
            curr_margin_v = max(0.0, float(acct.get("CurrMargin", 0.0) or 0.0))
            frozen_margin_v = max(0.0, float(acct.get("FrozenMargin", 0.0) or 0.0))
            margins: list[MarginBalance] = []
            if curr_margin_v > 0 or frozen_margin_v > 0:
                margins.append(
                    MarginBalance(
                        initial=Money(curr_margin_v + frozen_margin_v, currency),
                        maintenance=Money(curr_margin_v, currency),
                    )
                )
            self.generate_account_state(
                [balance],
                margins,
                True,
                self.clock.timestamp_ns(),
            )
        except Exception:  # pragma: no cover - 账户上报失败不致命
            logger.exception("CtpExecutionClient 上报 AccountState 失败(非致命)")

    # ── web 持仓展示(账本驱动,§web 持仓)──────────────────────────
    def set_position_publisher(self, cb: Any) -> None:
        """注入 web 持仓发布回调(``bridge.publish_position_update``;幂等)。

        由 ``run_hft_engine._inject_ctp_position_publisher`` 在 ``_connect`` 前注入。注入后
        若连接已就绪(``conn.ledger`` 存在),立即发一次全量快照(覆盖装配/连接就绪时机不定
        —— 若 publisher 在 ``_connect`` 发完初始快照之后才注入,这里补发,保证 web 起始即有仓)。
        """
        self._position_publish_cb = cb
        if cb is not None and self._conn is not None:
            self._publish_ledger_snapshot()

    def _publish_ledger_snapshot(self) -> None:
        """全量发布当前账本所有合约的多 / 空两侧持仓(连接 / 重连就绪后调,best-effort)。

        让 web 在引擎起始 / 重连后即显示**完整**期货持仓(含隔夜仓 —— NT portfolio 对 CTP
        从不被柜台播种,只有账本是完整真值)。逐合约委托 :meth:`_publish_ledger_position`,
        venue 由账本自身记录补(见其 ``exchange_of``,与成交路径同源、不依赖 NT cache)。
        """
        cb = self._position_publish_cb
        conn = self._conn
        if cb is None or conn is None:
            return
        ledger = getattr(conn, "ledger", None)
        if ledger is None:
            return
        try:
            bares = list(ledger.instrument_ids())
        except Exception:
            logger.exception("CTP 账本驱动持仓快照枚举失败(非致命)")
            return
        for bare in bares:
            # exchange hint 留空 → _publish_ledger_position 内统一经 ledger.exchange_of 取 venue
            self._publish_ledger_position(bare, "")

    # ── guard 注入 setter ─────────────────────────────────────────
    def set_margin_guard(self, guard: Any) -> None:
        """注入 CtpMarginGuard(§11 期货风控 C 收尾)。

        审计 INT-7(修过时注释):由 ``run_hft_engine._inject_ctp_margin_guard`` 在启动期
        独立注入(CTP exec client **不进** ``exec_clients_by_account``、不走
        ``wire_multi_account_guards`` 的 per-account 注入,与 ``set_daily_loss_guard`` /
        ``set_engine_position_guard`` 同款旁路)。注入后 ``_submit_order`` 在三道门控通过后
        追加一道开仓保证金硬门槛校验。huaxin/XTQUANT 的 exec_client 不混入本方法,故装配处
        以 ``hasattr`` 分流跳过。
        """
        self._margin_guard = guard

    def set_engine_position_guard(self, guard: Any) -> None:
        """注入 EnginePositionGuard(§11 A 接线:单标的持仓硬上限)。

        由 ``run_hft_engine._inject_ctp_engine_position_guard`` 在启动期独立注入(CTP exec
        client 不进 ``exec_clients_by_account``,故不走 ``wire_multi_account_guards`` 的
        per-account 注入,而由 run_hft_engine 独立注入 —— 与 ``set_margin_guard`` 经
        ``_inject_ctp_margin_guard`` 同构)。注入后 ``_submit_order`` 在 margin / NEG 校验后
        追加一道单标的绝对持仓上限校验(期货 T+0 双向,经 guard 内 ``is_futures`` 跳过 A 股
        「禁止裸卖空 / 可卖量 / T+1」语义)。huaxin/XTQUANT 的 exec_client 不混入本方法。

        §11 A 残留修复:注入 guard 后立即(若 ``conn.ledger`` 已就绪)把本账户 ``CtpPositionLedger``
        注入 guard,使期货单标的上限按账本 gross 而非 NT net 校验(详见
        :meth:`_wire_engine_position_guard_ledger`)。装配/连接就绪时机不定,故此处与 ``_connect``
        两处幂等注入。
        """
        self._engine_position_guard = guard
        self._wire_engine_position_guard_ledger()

    def _wire_engine_position_guard_ledger(self) -> None:
        """把本账户 ``CtpPositionLedger``(``conn.ledger``)注入 ``EnginePositionGuard``。

        §11 A 残留修复(决策 X:期货多空真值唯一权威 = ``CtpPositionLedger``)。EPG 接进 CTP
        热路径后 ``get_position`` 读 NT ``net_position``,而 NT 把同标的多 + 空折叠成 net
        (``long − short``),对冲 / 锁仓(``OmsType.HEDGING``)net≈0 → net 口径**误拒锁仓 /
        越限仓的降险平腿**。注入账本后期货单标的上限改按账本 gross(``|long|+|short|``)校验。

        与 :meth:`_inject_futures_ledger_into_daily_loss` 同构:``set_engine_position_guard``
        (启动期由 ``run_hft_engine._inject_ctp_engine_position_guard`` 独立注入)与 ``conn.ledger``
        (``_connect`` 期建)就绪时机不定,故两处都调本**幂等**方法;任一未就绪则跳过(下次另一处补)。

        ★关键:注入的是 ``self._conn.ledger``(``OnRtnTrade`` / ``OnRspQryInvestorPosition`` 实时
        维护的活账本,与 NEG ``_wire_futures_exposure_to_neg`` / ``register_ledger`` 同源),**不是**
        ``self.ledger``(``CtpExecState`` 自带、生产从不更新 = dead)。account_id 与 ``_submit_order``
        的 EPG 校验键、``register_ledger`` / NEG 注册键一致 = ``CTP-<user_id>``。

        **best-effort**:注入失败仅 WARNING、不中止连接 —— 期货单标的 gross 上限在未注入时
        降级为 NT net 口径(仍拦真增仓,只是锁仓平腿可能被误拒),非"敞口风控整场缺席",
        不构成 ``_wire_futures_exposure_to_neg`` 那种 fail-fast 级别的 P0(乘数 1 裸跑放过超限单)。
        """
        epg = self._engine_position_guard
        conn = self._conn
        if epg is None or conn is None:
            return
        ledger = getattr(conn, "ledger", None)
        if ledger is None or not hasattr(epg, "set_futures_position_ledger"):
            return
        try:
            epg.set_futures_position_ledger(ledger, account_id=f"CTP-{self._user_id}")
            logger.info(
                "EnginePositionGuard 期货账本已注入 (account_id=CTP-%s,单标的上限按账本 gross 校验)",
                self._user_id,
            )
        except Exception as exc:
            logger.warning(
                "CTP EnginePositionGuard 期货账本注入失败 user_id=%s(降级 NT net 口径): %s",
                self._user_id,
                exc,
            )

    def set_daily_loss_guard(self, guard: Any) -> None:
        """注入 DailyLossGuard(§11 D2)。

        CTP exec client **不进** ``exec_clients_by_account``(不走 ``wire_multi_account_guards``
        的 per-account 注入),故本方法由 ``run_hft_engine._inject_ctp_daily_loss_guard``(#454)
        在启动期独立注入全局 ``DailyLossGuard`` 单例(与 ``set_margin_guard`` /
        ``set_engine_position_guard`` 同款旁路)。注入后成交回报链 :meth:`on_ctp_trade_report` 把期货
        平仓已实现盈亏(× 乘数)经 ``add_futures_realized`` 喂给它;期货**未实现**盈亏分支的
        账本/cache 注入经 :meth:`_inject_futures_ledger_into_daily_loss`(连接期 ``conn.ledger``
        就绪后经 ``set_futures_ledger``)完成 —— 装配期 ``_conn=None`` 取不到账本,故落在 ``_connect``。

        **当前生产状态**:经 #454 独立注入路径,期货日内亏损硬止损对 CTP 账户**已生效**
        (已实现 + 未实现盈亏均计入日内硬限制)。注:本机制与 PR「CTP 接 exec_clients_by_account」
        无关 —— 后者只把 CTP 接进紧急停机 / Web 命令等横切消费方,不改本 guard 的注入路径。
        """
        self._daily_loss_guard = guard
        # 若连接已就绪(conn.ledger 存在),立即注入账本;否则 _connect 时再注入(幂等)。
        self._inject_futures_ledger_into_daily_loss()

    def _inject_futures_ledger_into_daily_loss(self) -> None:
        """把本账户 ``CtpPositionLedger``(``conn.ledger``)+ NT cache 注入 DailyLossGuard。

        ``set_daily_loss_guard``(装配期)与 ``conn.ledger``(``_connect`` 期)就绪时机不定,
        故两处都调本**幂等**方法;两者任一未就绪则跳过(下次另一处补)。失败不阻塞主链
        (期货未实现盈亏分支降级为 0,已告警)。
        """
        dlg = self._daily_loss_guard
        conn = self._conn
        if dlg is None or conn is None:
            return
        ledger = getattr(conn, "ledger", None)
        if ledger is None or not hasattr(dlg, "set_futures_ledger"):
            return
        try:
            dlg.set_futures_ledger(ledger, instrument_cache=getattr(self, "_cache", None))
            logger.info("CTP DailyLossGuard 期货账本已注入 (user_id=%s)", self._user_id)
        except Exception as exc:
            logger.warning("CTP DailyLoss 期货账本注入失败 user_id=%s: %s", self._user_id, exc)
