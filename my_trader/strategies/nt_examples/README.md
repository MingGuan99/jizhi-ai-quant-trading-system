# NautilusTrader 官方示例策略（适配版）

本目录包含 16 个带 `Source: nautilus_trader/examples/strategies/...` 来源标注的 NautilusTrader 官方示例策略，以及本项目的接入包装。它们用于学习策略 API 和框架行为，**不是本项目的生产策略**，也未针对 A 股实盘做完整验证。

- 上游项目：<https://github.com/nautechsystems/nautilus_trader>
- 上游许可证：GNU Lesser General Public License v3.0 only（`LGPL-3.0-only`）；许可证副本见同目录 `LICENSE-LGPL-3.0-only.txt`，该副本取自上游 `v2.0.0rc8` 标签。
- 适用文件：本目录中带 `Source:` 标注的 16 个策略文件。版权归 NautilusTrader 项目及贡献者所有；相对上游的接入适配和修改不改变其 LGPL 许可。
- 本项目的 `__init__.py`、`my_trader/strategies/_bar_guard.py` 与 `my_trader/strategies/__init__.py` 是包装/兼容代码，按仓库顶层的 PolyForm Noncommercial License 1.0.0 提供。
- 这些示例代码原本就带有“测试策略、没有 alpha 优势、不要直接用于实盘”的提示，继续适用。

上游文件参考：

- <https://github.com/nautechsystems/nautilus_trader/tree/v2.0.0rc8>
- 源文件内的 `Source:` 注释给出了各文件对应的上游示例名称。
