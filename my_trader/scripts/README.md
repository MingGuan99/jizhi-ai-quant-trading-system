# 公开源码版运行期脚本

本目录只保留公开源码快照启动链实际导入的最小运行期辅助模块。完整内部工具链、开发门禁、审计和批量运维脚本不在公开仓库内。

清单：

- `project_scheduler.py`
- `qmt_runtime_probe_v1_2.py`
- `check_bigqmt_preflight.py`
- `os_tool_output_codec.py`
- `git_bin.py`
- `bootstrap_gate_env.py`
- `l3_alert.py`
- `register_common.py`
- `register_project_scheduler.py`

公开版桌面构建按普通终端路径启动 Web Monitor 与 HFT Engine，并探测本机 MiniQMT；能否接入行情与券商账户取决于本机 QMT 登录、账户与数据配置。公开包不含内部客户计划任务脚本，运行过程中如功能需要调用未随公开版提供的内部脚本，会按源码现有逻辑跳过或报告不可用。不要把这些最小运行期模块当作完整生产运维套件。
