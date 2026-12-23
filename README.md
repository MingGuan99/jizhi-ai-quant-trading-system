# 极智 AI 量化交易系统

基于 NautilusTrader 2.0.0rc8 的 A 股量化交易系统公开源码仓库，覆盖交易引擎、执行与风控、回测支撑、Web Monitor、React/Tauri 桌面端，以及投研、股票池和 AI 工具模块。

> 当前 Windows 公开预览版为 **0.1.2**。它按普通终端路径启动 Web、HFT Engine，并探测本机 MiniQMT；同时会在启动时注册并调度 standard 客户计划任务（数据采集、股票池更新、告警等）。能否接入行情、券商账户以及任务是否产出数据，取决于本机 QMT 登录、账户、数据与配置。公开版仍不含生产策略库，默认 dry-run；若本机已安装内部版，请勿同时启用两版的同名计划任务。
> 首次自动任务注册中的 `task_sentinel` 需要最高权限：请以管理员身份运行一次程序完成注册；普通权限启动若出现 Access denied，任务不会被完整注册。
> 除 `my_trader/strategies/nt_examples/` 中注明的 NautilusTrader 官方示例外，本仓库不包含本项目生产策略实现、自动化测试、测试夹具或测试基建，也不包含既有审计报告、审计归档、验证记录和收据。请勿把公开预览版用于真实资金交易。

## 下载与安装

**安装包不在源码文件列表中**，而位于 GitHub Releases 页面的 **Assets** 区域。请打开 [Releases → v0.1.2 → Assets](https://github.com/MingGuan99/jizhi-ai-quant-trading-system/releases/tag/v0.1.2)。

当前 Windows 公开预览版直接下载：

- **[MSI 完整安装包（推荐新用户，约 431 MB）](https://github.com/MingGuan99/jizhi-ai-quant-trading-system/releases/download/v0.1.2/jizhi-quant-public_0.1.2_windows-x64.msi)**：下载后直接双击安装。
- **[Setup.exe 引导器（约 324 KB）](https://github.com/MingGuan99/jizhi-ai-quant-trading-system/releases/download/v0.1.2/jizhi-quant-public_0.1.2_windows-x64-setup.exe)**：**不能单独安装**。如需安装前预检，请把 MSI 和 Setup.exe **下载到同一目录**，再运行 `Setup.exe`；它不会自动联网下载 MSI，同目录没有 MSI 会报错退出。

![Release 资产列表：第一项是 Setup.exe 引导器，第二项是 MSI 完整安装包](docs/images/release-assets-install-guide.png)

两条路径最终都调用同一个 MSI 安装，安装内容相同。`Source code (zip)` / `Source code (tar.gz)` 是 GitHub 自动生成的源码归档，不是安装包。SHA-256 与更多说明见 [v0.1.2 Release 页面](https://github.com/MingGuan99/jizhi-ai-quant-trading-system/releases/tag/v0.1.2)。

## 软件特色：股票池工作台

![股票池工作台：退潮 09:30:03 初级池，多池视图、成分表与个股依据详情](docs/images/stock-pool-feature.webp)

股票池页面把池状态、成分筛选、入池依据和跨池轨迹放在同一工作区。截图展示的是“退潮 09:30:03 初级池”页面：

- **多池与快照视图**：退潮、长线、中线、中短线、短线、冰川、打板等池视图，按更新时点查看初级池快照。
- **池状态总览**：当前池的成分数、已准入数、可投/观察数和待复核数直接汇总在顶部。
- **成分表与准入筛选**：查看代码、名称、最新价、涨跌幅、开盘价、分级、准入、可投性、入池时间及入池/涨停原因；支持搜索、仅看可投、仅看跌、实时重排、分级与评审筛选，以及导出 CSV、池对比、用作回测标的。
- **个股依据联动**：选中股票后，右侧同步展示身份、入池理由、终审分级、可投性、跨池轨迹与执行绑定。

> 界面截图用于展示软件功能设计；状态栏中的“迅投 MiniQMT（实盘）”等标识只是完整功能界面的示例状态。公开版默认启动 HFT Engine 并探测本机 MiniQMT，但是否接入券商账户或启用实盘取决于本机 QMT 登录、账户与数据配置及原有门控；默认保持 dry-run，不会自动下单。实际可用功能受本地数据、配置和版次范围限制；截图中的证券、价格、涨跌及理由仅为界面示例，不构成投资建议。

## 首版范围

| 路径 | 内容 |
| --- | --- |
| `my_trader/my_trader_pkg/` | 交易引擎、执行、风控、适配器、股票池、投研、AI 与知识模块等 |
| `my_trader/web_monitor/` | FastAPI 监控后端与 API |
| `my_trader/web_frontend/` | React + Vite 前端与 Tauri 2 桌面壳（非测试源码） |
| `my_trader/strategies/nt_examples/` | NautilusTrader 官方示例策略的适配版（LGPL-3.0-only，非本项目生产策略） |
| `my_trader/qmt_bridge/` | QMT 端桥接脚本 |
| `my_trader/indicators/` | 指标入口 |
| `my_trader/scripts/` | 启动链、自动任务注册与调度、数据采集、股票池更新及告警运行脚本 |
| `my_trader/configs/` | 公开版运行与 standard 计划任务所需的基础配置、任务定义 |
| `my_trader/docs/customer/` | 公开版安装与使用说明 |
| `my_trader/start_web.py` | Web 启动入口 |
| `my_trader/pyproject.toml` | 精简后的 Python 依赖声明 |
| `public_build/` | 公开源码版的构建脚本、引导源码和第三方向依赖冻结清单 |

未纳入首版的内容包括：

- 本项目生产策略库（除 NautilusTrader 官方示例外）、自动化测试、测试夹具及测试基建（保留了少量手动诊断/基准脚本）；
- 历史审计报告、审计归档、评审记录、门禁/覆盖率/回测验收结果；
- 内部协作规则、AI 提示词与本地状态文件；
- 部分内部质量门禁/审计/实验配置、账户信息、交易数据、日志、发行包和缓存；
- 已冻结的券商专线实现、券商 SDK、DLL 以及其他第三方二进制文件。

## 环境与依赖

- Python 要求见 `my_trader/.python-version` 与 `my_trader/pyproject.toml`。
- 前端要求见 `my_trader/web_frontend/.nvmrc`、`package.json` 与 `pnpm-lock.yaml`。
- 依赖声明见 `my_trader/pyproject.toml` 和前端包的清单文件。
- `xtquant`、CTP SDK 等第三方 SDK 不随仓库分发，需要自行向对应机构或上游获取并安装。
- 公开仓库不附带原项目的测试、自检、覆盖率或发布门禁。公开构建的验证证据随 GitHub Release 说明发布。

## 公开构建与首次登录

- 构建步骤见 `public_build/README.md`；发布产物只放 GitHub Releases，不提交到源码分支。每次发布的 `public_release_manifest.json` 记录公开提交、tree、产物大小和 SHA-256。
- 公开预览版不会包含 `release_default_credentials.json`，也不会生成任何 `登录凭证.txt`。首次启动时由本机随机生成管理员初始密码，写入独立用户状态目录下的 `首启登录信息.txt`（`%LOCALAPPDATA%\jizhi-ai-quant-public`）；首次登录后必须修改密码。
- Windows 公开版使用独立的应用标识、升级码和状态目录，不覆盖内部版本或与其共用登录状态。**但自动任务沿用内部版的 `mynautilustrader*` 计划任务名，首次启动会注册或改指这些任务；同一台机器请勿同时启用两版自动任务。**

## 已知限制

- 公开源码预览版会启动 HFT Engine 并探测本机 MiniQMT；本机没有 QMT、账户或相应数据时，引擎可能无法启动或只能使用有限模式，部分页面为空或不可用。
- 已包含自动任务注册、调度及 standard 任务定义；但公开包仍不含生产策略、部分内部生产配置与数据，部分任务可能缺输入或只能使用有限子集，不能把它当作内部 1.0.135 的完整替代。
- 共享层仍保留部分历史通道命名、类型和兼容分支；已冻结的专用实现、券商 SDK 和二进制文件不在仓库内，这些共享引用尚未做完整重写。
- 安装包未做代码签名；下载后请使用 Release 页面公布的 SHA-256 校验。

## 许可证

本仓库采用 **PolyForm Noncommercial License 1.0.0**（SPDX：`PolyForm-Noncommercial-1.0.0`）。

- 许可证范围内允许非商业用途。
- **禁止商业用途；商业用途必须事先取得版权所有者的单独书面授权。** 详见 `COMMERCIAL.md`。
- 该许可证并非 OSI 认可的开源许可证，因此本仓库应称为“公开源码 / source-available”，不能称为标准意义上的开源软件。
- 例外：`my_trader/strategies/nt_examples/` 中带 `Source:` 标注的 NautilusTrader 官方示例按 `LGPL-3.0-only` 提供，不适用本项目 PolyForm 非商业许可；详见该目录的 `README.md` 与许可证副本。
- 第三方组件仍遵循各自的上游许可证，详见 `THIRD_PARTY_NOTICES.md`。

## 安全与风险

- 不要向 issue、提交、示例或日志写入账号、密码、令牌、资金账号、持仓或其他敏感数据。
- 安全问题的报告方式见 `SECURITY.md`。
- 本项目仅供研究与技术交流，不构成投资建议，不承诺任何收益，也不对交易结果承担责任。
- 实盘交易有资金损失风险。任何自动化交易行为都应先经过独立审查、模拟验证和人工风控。
