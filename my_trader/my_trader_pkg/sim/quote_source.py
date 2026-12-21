"""SimQuoteSource —— 周期合成 Level2 行情，喂给 EventBridge.publish_quote.

R2-5.2 决策（2026-04-26）：把原本散落在 web_monitor/app.py 里的 quote 模拟
逻辑**收敛到 Engine 进程**，与生产 Tora 回调走同一个 publish 出口.
这样无论 source="huaxin" 还是 "sim"，行情都经过：

    EventBridge.publish_quote (差分 + 10Hz/instrument 节流)
        → quote_emit_count / drop_count / last_emit_ns 计数累加
        → IPC EVT_QUOTE_UPDATE
        → Web ipc_bridge._ingest_quote → broadcast quotes topic
        → 前端 useAppStore.upsertQuote

任何监控指标（/api/health quote.last_emit_age_sec、Prometheus、
ConnectionBanner 三态）在两种模式下语义完全一致.

不在 Web 进程内绕开 IPC 直推，是 R2-5 敲定方案的核心兑现点.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
from collections.abc import Callable

from my_trader_pkg.adapters.common.a_share_market_rules import (
    compute_price_limits,
    limit_coefficient,
)
from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)

# 默认演示标的池：必须与前端默认自选股
# web_frontend/src/lib/watchlist.ts::DEFAULT_WATCHLIST 对齐（父集），
# 让 sim Engine + 前端开箱默认自选股全部有实时行情。
# （UX 巡检 2026-08-06：本注释原引用已不存在的 stores/demo.ts，池随之
# 与 watchlist 漂移缺 000333.SZ — 该行价格恒 0.000。）
DEFAULT_INSTRUMENTS: list[tuple[str, float]] = [
    ("600000.SH", 7.85),
    ("600036.SH", 32.40),
    ("600519.SH", 1680.0),
    ("000001.SZ", 11.20),
    ("000333.SZ", 72.0),
    ("000858.SZ", 128.50),
    ("300750.SZ", 215.30),
    ("601318.SH", 45.60),
    ("600887.SH", 28.90),
]


def _exchange_of(instrument_id: str) -> str:
    """A-07 收敛 (2026-05-09): 走 ExchangeResolver 替代手动 endswith."""
    from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver as _ER

    try:
        return _ER.from_instrument_id(instrument_id).full
    except Exception:
        return "SSE"


def _limit_pct(instrument_id: str) -> float:
    """涨跌幅系数 —— 薄转发唯一权威 :func:`limit_coefficient`（兼容入口）。

    独立审计 2026-09-30（#6799 复核）：C2-C05 原实现是本地**第二套档位常量表**
    （硬编 0.30/0.20/0.10 + 前缀分支），违反 ``authority_sources.md``「涨跌幅
    档位全仓唯一实现 = ``a_share_market_rules.limit_coefficient``，**禁止再新增
    档位常量表**」；且漏判 3 族 —— 创业板 302 段 / 科创 ETF 588-589 / 可转债
    11x-12x 一律错判 ±10%（权威 ±20%）。保留函数名仅作兼容入口（与 intel 侧
    四份薄转发同型）。
    """
    return float(limit_coefficient(instrument_id))


class SimQuoteSource:
    """周期性合成 Level2 行情 dict 并喂给指定 publisher.

    Parameters
    ----------
    publish : Callable[[dict], object]
        通常是 ``EventBridge.publish_quote``.返回值仅用于调试日志，本类
        不依赖它（即使全部被节流过滤掉也算正常运行）；故形参类型放宽到
        ``object`` 返回，兼容返回 None 的 sim 内部 publisher.
    instruments : list[tuple[str, float]] | None
        ``[(instrument_id, base_price), ...]``.None 时用 DEFAULT_INSTRUMENTS.
    interval_sec : float
        每轮全量循环的间隔，默认 0.2s（5Hz）.经过 EventBridge 10Hz/instrument
        节流后实际 IPC 出口 ≤ min(5, 10) Hz × 标的数.
    volatility : float
        每 tick 价格波动比例（standard normal stdev），默认 0.001（0.1%）.
    """

    def __init__(
        self,
        publish: Callable[[dict], object],
        *,
        instruments: list[tuple[str, float]] | None = None,
        interval_sec: float = 0.2,
        volatility: float = 0.001,
        random_seed: int | None = None,
    ) -> None:
        self._publish = publish
        self._instruments: list[tuple[str, float]] = list(
            instruments if instruments is not None else DEFAULT_INSTRUMENTS
        )
        if interval_sec <= 0:
            raise ValueError(f"interval_sec must be > 0, got {interval_sec}")
        if volatility < 0:
            raise ValueError(f"volatility must be >= 0, got {volatility}")
        self._interval = interval_sec
        self._vol = volatility
        # 用实例级 Random 实例避免污染 module-level random 状态：
        # 旧实现 `random.seed(seed)` 会影响全进程的随机数源，让其它库（含测试）
        # 拿到非预期的确定性序列，反向也导致再创建实例时序列共享.
        self._rng = random.Random(random_seed)
        # per-instrument 累计状态：last / open / high / low / pre_close /
        # volume / turnover / num_trades
        self._state: dict[str, dict] = {}
        self._task: asyncio.Task | None = None
        self._stop_event: asyncio.Event | None = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def make_tick(self, instrument_id: str, base_price: float) -> dict:
        """生成一笔合成 tick（公开供测试调用）.

        每次调用会在 self._state[instrument_id] 上累加 volume / turnover /
        num_trades，模拟一个连续的交易日.返回的 dict 与 wire schema 对齐
        （见 web_monitor/schemas.py:QuoteSnapshot.to_dict 与
        web_frontend/src/types/index.ts:QuoteData）.
        """
        # BUG-SIM-203 修复 (2026-08-17): open 提前采样并纳入 high/low 初始值 ——
        # 旧实现 high/low 初始 = base_price 且此后只含 last 序列，open 从不
        # 参与，open > base 时首笔即可产出 high < open 的不变量破坏快照
        # （K 线/振幅类计算失真）。
        open_val = round(base_price * (1.0 + self._rng.uniform(-0.005, 0.005)), 4)
        st = self._state.setdefault(
            instrument_id,
            {
                "last": base_price,
                "open": open_val,
                "high": max(base_price, open_val),
                "low": min(base_price, open_val),
                "pre_close": base_price,
                "volume": 0.0,
                "turnover": 0.0,
                "num_trades": 0,
            },
        )
        # 价格游走，钳制到板块涨跌停带内（档位单源 = a_share_market_rules）
        pct = _limit_pct(instrument_id)
        drift = self._rng.gauss(0, base_price * self._vol)
        max_change = base_price * pct
        drift = max(-max_change, min(drift, max_change))
        last = max(0.01, st["last"] + drift)
        # 关键：drift 是逐步累加的，单步钳幅不等于累计钳幅.必须在累加后再
        # 把 last 钳到涨跌停带内，否则模拟价会越走越远，最终突破
        # upper_limit/lower_limit，下游 fat-finger / 价格保护误判.
        # 独立审计 2026-09-30（#6799 复核）：涨跌停价改走权威
        # ``compute_price_limits``（板块档位 × ROUND_HALF_UP × 板块最小价格位）。
        # 原 wire 值 ``round(base*(1+pct), 4)`` 既不在 0.01 网格上、又与权威
        # HALF_UP 结果差 1 tick（base=7.85 → 8.635 vs 权威 8.64）；而该值经
        # ``ipc_bridge._ingest_quote`` → ``QuoteSnapshot.upper_limit`` →
        # ``routers/api.py`` 的下单准入比较（``req.price > upper`` → HTTP 400），
        # 会把按真实涨停价挂出的合法单误拒，且合成价永远触不到真实涨停价。
        upper_limit, lower_limit = compute_price_limits(instrument_id, base_price)
        if upper_limit is None or lower_limit is None:
            # 权威对 base_price 非正/非有限返回 (None, None) —— 跳过本 tick,
            # 不自造第二套兜底档位。
            logger.warning(
                "sim 涨跌停价自算失败 (base_price=%r), 跳过本 tick: %s",
                base_price,
                instrument_id,
            )
            return {}
        # BUG-SIM-201 (2026-08-17) 语义保持：带 = 权威涨跌停价**向内**吸附到 sim
        # 的 0.01 网格再钳 last —— 旧实现钳到浮点带之后再 round 到 0.01 网格，
        # round 可向上跨过涨停价，破坏 last 与涨跌停的不变量。股票/基金的权威价
        # 本就在 0.01 网格上（带 == 权威价），转债 3 位档向内收；floor/ceil 到
        # 网格是权威价的最宽 0.01 子带，钳制语义只收紧不放宽。
        upper_band = math.floor(upper_limit * 100) / 100.0
        lower_band = math.ceil(lower_limit * 100) / 100.0
        last = max(lower_band, min(upper_band, last))
        # A 股最小价格档位 0.01 元；band 已在网格上，此处对齐为幂等保险，
        # 避免下游策略校验"价格在 tick 网格上"时假阴.
        last = round(last * 100) / 100.0
        st["last"] = last
        st["high"] = max(st["high"], last)
        # low 初始可能等于 base_price；首笔成交后正常更新
        st["low"] = min(st["low"], last) if st["low"] > 0 else last
        # A 股最小成交单位 1 手 = 100 股；用整 lot 数生成更真实.
        traded_qty = float(self._rng.randint(1, 50) * 100)
        st["volume"] += traded_qty
        st["turnover"] += last * traded_qty
        st["num_trades"] += self._rng.randint(1, 20)
        # 10 档盘口：bid 在 last 之下、ask 在 last 之上，半步对称
        # A 股价格 tick = 0.01；不能用 0.1% 比例（高价股会跨多 tick）.
        # 同时把 bid 价格钳到 ≥ 0.01，避免低价股第十档变负.
        step = 0.01
        # SIM-N1 修复（2026-09-30 钱侧 C 组收口轮）：盘口钳入涨跌停带 ——
        # 旧实现 bid/ask 在 last 两侧对称展开不钳带，last 被钳至带沿时
        # ask[0]=last+0.01 必然越过本 tick 自报的 upper_limit（自相矛盾，
        # 下游 sandbox 成交价越限 / 涨跌停守卫误拒）。
        # 口径诚实化（独立审计 2026-09-30 #6799 复核）：钳位后带沿一侧十档同价，
        # **方向与真实封板相反** —— 真实涨停是买盘堆涨停价、卖盘稀薄，本实现是
        # 卖盘堆涨停价。故 paper 面在涨停仍可买入成交（成交乐观偏差），属 NT
        # sandbox 合成盘口的已知残留，登记不修；此处只保证「档位不越自报涨跌停」
        # 这一不变量，不宣称封板语义真实。
        bid_prices = [
            max(lower_band, max(0.01, round(last - step * (i + 1), 2))) for i in range(10)
        ]
        ask_prices = [min(upper_band, round(last + step * (i + 1), 2)) for i in range(10)]
        bid_sizes = [float(self._rng.randint(2, 80) * 100) for _ in range(10)]
        ask_sizes = [float(self._rng.randint(2, 80) * 100) for _ in range(10)]
        # NaN/Inf 兜底（理论上 max/min 钳位后不会出现，但 EventBridge 差分签名
        # 会包含这些字段，必须保证有限值）
        critical = (last, st["high"], st["low"], st["volume"], st["turnover"])
        if not all(math.isfinite(v) for v in critical):
            logger.warning(f"sim tick contains non-finite values, skipping: {instrument_id}")
            return {}
        return {
            "instrument_id": instrument_id,
            "exchange": _exchange_of(instrument_id),
            "bid_price": bid_prices[0],
            "ask_price": ask_prices[0],
            "bid_size": bid_sizes[0],
            "ask_size": ask_sizes[0],
            "last_price": last,
            "volume": st["volume"],
            "turnover": st["turnover"],
            "open": st["open"],
            "high": st["high"],
            "low": st["low"],
            "pre_close": st["pre_close"],
            "upper_limit": upper_limit,
            "lower_limit": lower_limit,
            "num_trades": st["num_trades"],
            "timestamp_ns": clock.wall_ns(),
            "bid_prices": bid_prices,
            "bid_sizes": bid_sizes,
            "ask_prices": ask_prices,
            "ask_sizes": ask_sizes,
            # DQ-XTC-053：合成行情唯一注入点。K 线聚合 / 前端横幅认 source=="sim"。
            "source": "sim",
        }

    async def _loop(self) -> None:
        assert self._stop_event is not None
        logger.info(
            f"SimQuoteSource 启动 ({len(self._instruments)} 标的, "
            f"interval={self._interval}s, vol={self._vol})"
        )
        try:
            while not self._stop_event.is_set():
                for instrument_id, base in self._instruments:
                    tick = self.make_tick(instrument_id, base)
                    if not tick:
                        continue
                    try:
                        self._publish(tick)
                    except Exception as e:
                        # 不打断循环：单条 publish 失败（IPC 抖动）应被丢弃，
                        # EventBridge 计数器会反映出来
                        logger.debug(f"sim publish_quote failed: {e}")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval)
        except asyncio.CancelledError:
            logger.debug("sim 循环取消, 按正常停止继续: interval=%r", self._interval, exc_info=True)
            pass
        logger.info("SimQuoteSource 停止")

    async def start(self) -> None:
        """启动后台合成循环.重复调用是 no-op."""
        if self._task is not None and not self._task.done():
            return
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._loop(), name="sim_quote_source")

    async def stop(self) -> None:
        """优雅停止；最多等 2s.重复调用安全."""
        if self._stop_event is not None:
            self._stop_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=2.0)
            except TimeoutError:
                self._task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._task
            except Exception as e:
                logger.debug(f"sim task exit: {e}")
            self._task = None
        self._stop_event = None
