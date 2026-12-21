"""intel 泳道中立公共层（lane-neutral）。

放**不依赖任何泳道**的共享实现，供六泳道（lt/mt/ms/st/bc/mc）与其它研究子包复用，
避免「共享实现住在某个泳道里、别的泳道反向 import」形成泳道回边
（``tests/test_intel_lane_dependency_scc.py`` 钉住六泳道导入图无强连通分量，
``tests/test_intel_pool_convergence_g6_20260913.py`` 钉住跨泳道私有符号 import）。

硬边界：

- 本包**禁 import 任何泳道**（``my_trader_pkg.intel.<泳道>``）。否则环只是换个位置：
  泳道 → common → 泳道 同样成立，只是 AST 泳道图看不见；本包另有机械钉防止复发。
- 本包也不持有泳道身份（CLI、产物文件名、批入口、池注册），只放路径/输入契约这类
  与泳道无关的公共实现。
- 泳道侧保留自己的入口模块与 re-export，既有调用面（``bc.historical_backfill`` /
  ``bc.historical_sandbox``）不变。
"""

__all__: list[str] = []
