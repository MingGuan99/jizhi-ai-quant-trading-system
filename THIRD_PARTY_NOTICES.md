# 第三方组件声明

除 `my_trader/strategies/nt_examples/` 中明确标注来源的 NautilusTrader 官方示例策略及其许可证副本外，本仓库只包含项目自身源码；其他第三方软件不作为源码的一部分随仓库分发。完整依赖见 `my_trader/pyproject.toml`、`my_trader/web_frontend/package.json` 及锁文件。

主要第三方组件包括：

- **NautilusTrader 2.0.0rc8**：交易框架，采用 GNU Lesser General Public License v3.0 only（`LGPL-3.0-only`）。上游项目：https://github.com/nautechsystems/nautilus_trader 。本仓库在 `my_trader/strategies/nt_examples/` 中包含其官方示例策略的适配版本；版权归上游项目及贡献者所有，按 LGPL-3.0-only 提供，详见该目录的 `README.md` 与 `LICENSE-LGPL-3.0-only.txt`。
- **xtquant / MiniQMT 相关 SDK**：由第三方提供，本仓库不包含其二进制或授权文件；使用者需自行从有权来源获取并遵守其许可与开户约定。
- **openctp-ctp 等 CTP 接入组件**：由各自上游按其许可证提供，本仓库不包含其二进制。
- **前端依赖**：React、Vite、Tauri 及其他 npm 包，许可证以各自包元数据为准。

如你需要再分发本仓库或修改版本，请自行核对所有依赖的许可证、商标和再分发条件。本文件不是逐项完整的 SBOM，也不构成法律意见。
