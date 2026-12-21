"""盘中动量观察子系统 (原退潮分歧日通道, 2026-08-21; 2026-08-22 每日可跑).

v7 §4 的独立第二战场: 退潮分歧日主链 D1 空池 (不开新仓) 是正确行为;
2026-08-22 起非退潮分歧日同样跑本通道, 旗标只作 day_mode 分层, 并与
三级池 (初级/中级/高级) 做盘中选股与仿真账户对比:

    09:35 rank_scan    全市场涨跌幅排名 (个股 xtquant + 行业/概念 THS)
                       → 初级退潮分歧日股票池 (空池合法, 禁止凑池)
    09:36 quick_filter 三 agent 快速过滤 (DSH 人设复用 + intel.llm 批量
                       快审, high_pool 同款模式; 失败 → fallback 规则兜底)
                       → 中级退潮分歧日股票池
    池定稿  launcher    专用仿真账户 (NT 引擎 --paper-real 真实行情+纸面
                       撮合) + 动量三件套策略自动买卖
    15:05 reconcile    收盘对账日报

红线: 本子系统永不接真钱通道 (契约 9 研究域 + 引擎 P0-1 资金安全互斥闸
双保险); 全部阈值为初版标定值 (intel/config.py ebb_* 段)。
权威设计文档: docs/audit-archive/batch-20260930/退潮分歧日盘中子系统_设计_v1_20260821.md。
"""

from __future__ import annotations

__all__: list[str] = []
