"""短线股票池 (SPEC 20260909 v1.1) —— st 泳道: 情绪周期×题材×龙头 短线 alpha.

研究域先行, st.* 池全部 ``deployable=False``, 永不自动下单 (§9.3/§5.1);
st.env 情绪环境闸 env_coeff 只供研究域名单缩放, 不接生产仓位控制 (裁-14 同款).

P1 数据面 (本包当前已实现, 镜像 lt/mt 包纪律 — 禁在包 __init__ 急切 import
子模块):
- ``st.board_series`` 涨停序列构建 (复用 momentum_entry 涨停价权威口径) +
                    跌停判定 + 连板数推导 (纯函数权威单实现)
- ``st.indicators`` 涨停生态七指标引擎 (晋级率分层/炸板率/昨日涨停今表现/
                    主线集中度, zt_pool + 1d 口径, §3.2)
- ``st.env``        st 情绪周期五档自算器 (冰点/发酵/分歧/高潮/退潮 + 强制
                    修正, §6.4; 读数缺失 fail-closed 冰点)
- ``st.pools``      run_st_scan 日批 (七指标 + 五档 + 五维评分 + 分型 +
                    三段标注落库, market_loader 注入点, 幂等哈希一致)

P2 评分模型 (SPEC v1.1 §6):
- ``st.factors``    五维因子库 (龙头梯队/封板资金/题材强度/启动位置/低吸
                    候选; 催化 E1/E2/E3 复用 mt.catalyst 通用接线)
- ``st.scoring``    五维评分 (25/25/20/20/10 标定域) + 五型分型器 + 三段
                    标注 (影子期未标定诚实全 None)

P3 生态观测层 (SPEC v1.1 §12):
- ``st.regulatory`` 监管/减持解禁信号 (rules.py 事件分类单一权威)
- ``st.backfill``   周期档历史回放 (复用 run_st_scan 幂等落库 + 样例对照
                    报告)

P4 深度研究层 (SPEC v1.1 §5.3):
- ``st.review``     DSH 六维快审批 (受益纯度/排雷/技术位置/情绪/龙头梯队/
                    席位资金, 双签第一签 → st.watch + st_hypotheses)

P5 组合与仿真 (SPEC v1.1 §9/§10.1, §14-1/§14-2/§14-6 已裁决 2026-09-10):
- ``st.portfolio``  组合约束引擎 (头部≤8/追涨类≤50%/单笔≤1%/涨跌幅档位缩放
                    /总仓位=情绪闸) + run_st_core 盘前作战清单 (双签第二签人工)
- ``st.validate``   st_validate 周批 (§10.1 指标骨架, insufficient_sample 诚实)
- ``st.exits``      四闸退出扫描 (§8.3 受控枚举: regulatory/next_day_flat/
                    break_support/profit_surge + T+1 双档语义 + §8.2 冷却再入)
- paper 接线: SIM-ST-001 (ACCOUNT_CATALOG, paper_ledger 登记) + provider
  source=st_core (显式接线, §14-1 裁决)
"""

__all__ = [
    "backfill",
    "board_series",
    "env",
    "exits",
    "factors",
    "indicators",
    "pools",
    "portfolio",
    "regulatory",
    "review",
    "scoring",
    "validate",
]
