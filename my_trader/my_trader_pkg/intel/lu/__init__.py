"""打板泳道（lu，SPEC 20261218 v1.9）—— 首板、二板、三板分板位建池的研究泳道.

研究域先行：全部池 ``deployable=False``，不接任何下单路径；本泳道不导入其他泳道模块，
监管闸等跨域判定由 ``batch_registry`` 注入。

P1「口径与初筛」（本包现状）：
- ``height``：位置读数（此前涨幅、距高点回撤）与首板 ``height_zone``（纯函数）；
- ``ladder``：当日板位表行与 §5.1 硬闸原因码（板位经共享层 ``board_height``）；
- ``outcomes``：纸面结算（E-A 竞价、E-B1 低挂 × X1 连板续持、X3 次日收盘）；
- ``series``：文件输入日线 → 共享层 ``BoardRow`` 序列与结算 bar；
- ``params``：``configs/lu_params.toml`` 唯一参数权威（缺失即拒跑）；
- ``pools``：五个池的登记、日文件路径与文档形状；
- ``scan``：``run_lu_scan`` 盘后日批（结算上一信号日 → 板位表 → 三个初筛池）。
"""
