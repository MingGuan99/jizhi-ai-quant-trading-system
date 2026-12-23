# 公开源码版运行期脚本

本目录包含公开源码版启动、自动任务注册与调度、数据采集、股票池更新、告警和哨兵等运行期脚本，与 `my_trader/configs/scheduled_tasks.toml` 配套。

主要入口：

- `register_customer_tasks.py`：standard 计划任务总注册器（启动时以 `--if-needed` 调用）；
- `register_intel_scheduled_tasks.py`、`register_ebb_tasks.py`、`register_eod_reconcile_task.py`、`register_fullmarket_auction_task.py`、`register_consistency_batch_task.py`：任务注册器；
- `project_scheduler.py`、`project_task_runner.py`、`task_health_sentinel.py`、`batch_output_sentinel.py`：调度、派发与生命周期；
- `install_batch_guard.py` 等：安装后补跑与运行辅助；
- 其余文件：启动链与上述任务使用的辅助模块。

测试、开发门禁与审计材料不在公开仓库内。公开版启动时会按 `configs/scheduled_tasks.toml` 注册 standard 计划任务；任务名沿用内部版的 `mynautilustrader*`，同一台机器请勿同时启用内部版和公开版的自动任务。

首次注册中的 `task_sentinel` 使用最高权限，需以管理员身份运行一次程序完成注册；普通权限下该任务会注册失败并导致本次注册不完整。
