"""CTP 期货柜台 NautilusTrader 适配层(M0 Stub).

第三个技术通道,与 ``adapters/huaxin``、``adapters/xtquant`` 并列,经
``openctp_ctp``(官方 CTP API 的 Swig 绑定)对接中国期货公司 CTP 柜台。

设计草案见 ``docs/ctp_adapter_design.md``。

**M0 阶段边界(不连柜台)**:
- 纯函数层(``constants`` / ``types`` / ``quote_tick`` / ``order_mapping`` /
  ``position_ledger`` / ``live_trading_guard`` / ``cancel_phases``)已实现 + 单测,
  **不依赖** ``nautilus_trader`` / ``openctp_ctp``,最小环境即可 import。
- 需要 ``nautilus_trader`` / ``openctp_ctp`` 的客户端层(``execution`` /
  ``live_data_client`` / ``instrument_provider`` / ``trader_spi`` / ``md_spi`` /
  ``factories``)在 M0 为 **import-guarded 骨架**:真实柜台 I/O 方法抛
  ``NotImplementedError``,留待 M1(openctp TTS 仿真)落地。

为保证 ``import my_trader_pkg.adapters.ctp`` 在最小环境成立,本 ``__init__`` **不**导入
任何重依赖模块;消费方按需直接 ``from my_trader_pkg.adapters.ctp.<module> import ...``。
"""

from __future__ import annotations

__all__: list[str] = []
