"""IPC 命令处理器包 (C-06 收敛拆分).

从 ipc_dispatcher.py 的 CommandDispatcher God Object 中按领域拆分出独立处理器.
每个 handler 通过 ``self._d`` 引用父 CommandDispatcher 实例，访问其共享状态.

拆分布局：
  - base: CommandHandler 基类 + 共享工具函数
  - order_handler: 订单/算法/回测/改单
  - strategy_handler: 策略生命周期管理
  - risk_handler: 紧急停止/风控/合规/基础设施健康
  - system_handler: 快照/账户/策略市场
  - conditional_order_handler: 条件单/简单条件单
  - special_handler: FOF/逆回购/IPO/隔夜/盘后/资金
"""
