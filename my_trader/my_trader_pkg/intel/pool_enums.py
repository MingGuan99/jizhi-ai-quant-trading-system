"""intel 层共享家：情绪周期五档受控枚举（跨泳道只读契约，E-8 收敛）。

背景（P1-22 / E-8，RD-610①）：st 五档（冰点/发酵/分歧/高潮/退潮）原本只在
``intel.st.env`` 定义，bc 侧（``intel.bc.env`` / ``intel.bc.patterns``）持有
同值字面量副本。bc 直接 import st 泳道实现属方向倒挂（``pool_contract.md`` §0
六泳道并行独立），故把**稳定枚举常量**上移本共享家：

- 六泳道只读 import 本模块，**不 import 任一泳道模块**（反向依赖零，见
  ``tests/test_p1_22_pool_enums_e8_20261020.py`` 的 AST 钉）；
- ``intel/st/env.py``、``intel/bc/env.py``、``intel/bc/patterns.py`` 仅做薄
  re-export（同一对象，旧路径不断）；
- 五档取值/语义仍以 st SPEC §6.4 为权威，本模块只做**单源落点**，不改取值。

**钉子覆盖范围（AUDIT-9102 C2/R1 登记）**：静态钉仅覆盖 `STAGE_*`/`_STAGE_*` 名称的赋值字面量；同值异名、dict/tuple 元素、AnnAssign 不在覆盖内。已知存量同值字面量（不同口径/待收）：`intel/bc/params.py` STAGE_NAME_TO_KEY、`intel/st/scoring.py` _EMOTION_BASE、`intel/st/portfolio.py:257,266`、`intel/st/validate.py` _STAGES_EMPTY、`intel/store.py:3505,3510` SQL。ms/sentiment_gate 的 ENV_*/_T_STAGE_* 与 theme_stage 五态属不同口径，显式排除。

纪律：本模块只含常量，禁止 import my_trader_pkg 下任何模块（尤其泳道实现），
避免把共享家变成新的跨泳道耦合点。
"""

from __future__ import annotations

# 环境档受控枚举（与 SPEC §6.4 表「环境档」列一致；唯一字面量落点）
STAGE_ICE = "冰点"
STAGE_FERMENT = "发酵"
STAGE_DIVERGE = "分歧"
STAGE_CLIMAX = "高潮"
STAGE_RECEDE = "退潮"

# 档位序（低→高）；同日多个修正条件命中也只降一档（语义权威在 st.env 判定逻辑）
STAGE_ORDER = (STAGE_RECEDE, STAGE_ICE, STAGE_DIVERGE, STAGE_FERMENT, STAGE_CLIMAX)

__all__ = [
    "STAGE_CLIMAX",
    "STAGE_DIVERGE",
    "STAGE_FERMENT",
    "STAGE_ICE",
    "STAGE_ORDER",
    "STAGE_RECEDE",
]
