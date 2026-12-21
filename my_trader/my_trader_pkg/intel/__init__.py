"""intel — 初级利好股票池 AI 筛选系统 (v11 设计稿 Phase 0, 2026-08-19).

定位与边界
==========
- v4/v11 的情报层工程落地: 公告/新闻等原始信息进, 带分数的初级利好池出.
- 研究域纪律 (import-linter 契约 9): 本包禁止 import 任何 ``adapters.*``
  通道适配器; xtquant 数据下载走 scripts/ 直连 pip 包, 不经本包.
- Phase 0 = 纯规则版: L0 规则筛 + 知识库直查映射 + 规则四问打分;
  LLM 层 (llm.py) 是热插位 —— key 缺失自动降级规则版, key 到位即可接入.

模块地图
========
- config: 路径与参数 (env MT_INTEL_DATA_DIR 可覆盖)
- store: SQLite 存储 (documents/events/pool_entries/cost_ledger/watermarks)
- rules: L0 规则分类 (event_kind/direction/verifiability/magnitude)
- chain_map: 产业链映射知识库直查 (零 LLM 成本的标的映射)
- scoring: 规则四问打分 + S/A/B/C 分级
- pool: 池生命周期 (freshness 分池衰减/出池/规模上限)
- report: 晨报 Markdown 渲染
- llm: LLM 热插位 (订阅套餐兼容端点, 缺 key 抛 IntelLLMUnavailable)
- run_batch: 五批次调度 CLI 入口 (Windows 计划任务挂这里)
"""

__all__ = ["__version__"]

__version__ = "0.1.0"
