"""Alpha 研究子系统（Qlib + MLflow 整合 + 因子自动挖掘 + 模型生命周期管理）

职责边界（G-04 收敛 2026-05-08 v5）
-----------------------------------
本子系统服务于 **研究/迭代/特征工程** 阶段, 与生产链路并存:

================================  =============================================
路径                              职责
================================  =============================================
``my_trader_pkg/research/``              **本子系统**: Qlib 数据管线 / 因子挖掘 /
                                  超参扫描 / 模型生命周期; ``nt_backtest``
                                  入口仅供研究阶段快速回测, **不与实盘同构**
``my_trader_pkg/adapters/backtest_runner`` 生产/回归测试: NT BacktestEngine 包装,
                                  与实盘 100% 同构（同 ExecutionClient /
                                  同风控管道 / 同费用模型）, 用于 PR 前
                                  策略基准回归
``my_trader_pkg/strategy_support/_backtest_helpers`` ``adapters/backtest_runner`` 的内部工具
                                  （数据装载 / 标的解析）
``my_trader_pkg/run_walk_forward``       生产滚动训练入口（依赖 research 的训练器
                                  + 主线 backtest 的回测器）
================================  =============================================

**何时用 research/nt_backtest** vs **何时用 adapters/backtest_runner**?

- 研究阶段、参数扫描、多模型对比 → ``my_trader_pkg/research/nt_backtest``
- 策略 PR 前基准回归、上线前夜检 → ``my_trader_pkg/adapters/backtest_runner``

**真相源原则** (与 v1-v5 累计审计一致):
- 持仓/费用/风控/常量/时区 等 8 个权威源在 ``my_trader_pkg/`` 主线下,
  research/ 子系统**消费**这些源, 不重复定义.

子模块
------

**数据与信号**
- ``qlib_dump``          — 数据导出器：akshare 日 K → Qlib 标准 bin 目录
- ``qlib_baseline``      — Alpha158 + LightGBM baseline，跑 IC/Rank IC
- ``signal_publisher``    — 模型预测 → ``data/alpha/<model_id>/<date>.parquet``
                             供 ``strategies/multi_factor.py`` 等实盘策略消费

**训练与优化**
- ``sweep_lgbm``         — LightGBM 超参网格扫描（5 组预设）
- ``rolling_train``       — 滚动窗口训练 + 预测发布
- ``predict_signals``     — 单次训练 + 逐日截面预测发布
- ``qlib_advanced``       — 多模型训练器：TabNet / GRU / Transformer / CatBoost / XGBoost

**因子自动挖掘**
- ``factor_expression``   — 因子表达式 DSL：解析器 + 计算图求值（20+ 内置函数）
- ``factor_generator``    — 遗传算法自动因子生成（选择/交叉/变异/演化）
- ``factor_pipeline``     — 端到端管线：生成 → IC 筛选 → 回测 → 入库
- ``factor_store``        — 因子库元数据管理（SQLite 四表 + WAL 模式）

**模型生命周期（Qlib 深度集成 v2）**
- ``model_registry``      — 模型注册中心：版本管理 · A/B 测试 · 冠军/挑战者 · 信号质量追踪
- ``daily_alpha``         — 每日 Alpha 生产调度：定时训练 + 发布信号 + 注册跟踪
- ``model_monitor``       — 模型在线性能监控：预测 vs 实现 · 衰减检测 · 冠军/挑战者判据

**辅助**
- ``industry_map``        — 申万一级行业 31 类 → 成分股映射
- ``industry_neutral_optimizer`` — cvxpy LP 行业中性化权重优化
- ``portfolio_simulator`` — 纯 pandas Top-N 等权 / LP 回测
- ``dump_csi300``         — 沪深 300 批量拉取 + Qlib 导出
- ``nt_backtest``         — NautilusTrader 回测入口

CLI 快速参考
-------------
::

    # 数据准备
    python -m my_trader_pkg.research.dump_csi300 --start 2020-01-01 --end 2025-12-31

    # Baseline
    python -m my_trader_pkg.research.qlib_baseline --provider-uri data/qlib_cn_day ...

    # 超参扫描
    python -m my_trader_pkg.research.sweep_lgbm --provider-uri data/qlib_cn_day ...

    # 多模型对比
    python -m my_trader_pkg.research.qlib_advanced compare \\
        --provider-uri data/qlib_cn_day \\
        --models lgbm,catboost,gru,tabnet \\
        --train 2020-01-01 2023-12-31 \\
        --valid 2024-01-01 2024-06-30 \\
        --test 2024-07-01 2025-12-31

    # 因子自动挖掘（端到端）
    python -m my_trader_pkg.research.factor_pipeline \\
        --provider-uri data/qlib_cn_day \\
        --pop-size 100 --gens 20 --top-k 10 \\
        --db data/factor_store.db

    # 每日 Alpha 生产
    python -m my_trader_pkg.research.daily_alpha run --config configs/daily_alpha.json

    # 模型监控报告
    python -m my_trader_pkg.research.model_monitor report \\
        --model-id alpha158_lgbm_v1 \\
        --days 60

研究/实盘隔离原则
-----------------
- pyqlib / mlflow 仅在 ``[project.optional-dependencies].research`` 组内；
  实盘进程（``run_hft_engine.py``、``trader_login.py``）不依赖它们。
- 信号交接走文件契约（parquet），上下游无 import 依赖、无运行时耦合。
- ``factor_store`` / ``model_registry`` 纯 stdlib sqlite3，零外部依赖。
- 策略侧（``strategies/multi_factor.py``、``strategies/ensemble_factor.py``）
  只读 parquet 信号文件，不 import 研究侧任何模块。
"""

from __future__ import annotations

__all__: list[str] = []
