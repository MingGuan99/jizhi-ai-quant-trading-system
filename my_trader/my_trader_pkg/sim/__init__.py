"""Paper Trading 合成行情子包.

生产 paper 撮合走 NT ``SandboxExecutionClient``（见 ``paper_sandbox``）。
本包只保留 ``--fake-quotes`` 合成行情：``SimQuoteSource`` /
``PaperTradingDataClientFactory``。自研模拟撮合客户端
（``sim/execution.py``）已随冗余专项 RD-102 裁决 B-1（2026-09-22）整体
退役删除，禁止重建或再挂进生产入口。

数据流（合成行情）
------------------
::

    SimQuoteSource
        └─→ PaperTradingMarketDataClient._handle_data() → NT DataEngine

    策略信号 → TradingNode 下单 → RiskEngine → SandboxExecutionClient
        → NT Portfolio → PositionFeed → PositionStore（与 NT 周期快照收敛）
        → DailyTradeJournal（wire_sandbox_fill_journal）→ Web IPC

    HFT paper 入口经 ``run_hft_engine.build_paper_run_surface`` 装配
    ``PaperGuardBinding``：Strategy 提交守卫接管订单（DLG/EPG/NEG 复用
    ``wire_multi_account_guards``），再由 ``PaperGuardBinding.poll`` 从 cache
    观察真实 OrderFilled 并投递 PositionFeed（成本/日损/T+1）。rc7 原生 Sandbox
    无 Python guard 注入面，旧 ``install_sandbox_guard_adapter`` 客户端方法补丁
    已退役；rc7 的兼容入口 ``wire_sandbox_fill_feed(client)`` 不再假接 Python
    Any MessageBus，只有显式 delivery 形态可用，否则 fail-closed。
    NT 在发布订单事件前已更新 Portfolio，因此投递携带其绝对持仓，反推成交前
    数量；NT 周期快照早到或晚到都不会重复累加。恢复对账合成单不当新成交。
    DailyTradeJournal 与 Web IPC 保持各自原生事件订阅。

入口
----
::

    python run_hft_engine.py --fake-quotes --paper 600000.SH
"""

from .quote_source import DEFAULT_INSTRUMENTS, SimQuoteSource

__all__ = [
    "DEFAULT_INSTRUMENTS",
    "SimQuoteSource",
]
