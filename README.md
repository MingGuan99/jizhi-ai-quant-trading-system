# 极智 AI 量化交易系统

基于 NautilusTrader 2.0.0rc8 的 A 股量化交易系统公开源码仓库，覆盖交易引擎、执行与风控、回测支撑、Web Monitor、React/Tauri 桌面端，以及投研、股票池和 AI 工具模块。

> 当前 Windows 公开预览版为 **0.1.0**。它默认只启动本地 Web 监控/研究界面，不启动 HFT Engine，不探测或连接券商，不注册 Windows 计划任务，也不自动下单。
> 除 `my_trader/strategies/nt_examples/` 中注明的 NautilusTrader 官方示例外，本仓库不包含本项目生产策略实现、自动化测试、测试夹具或测试基建，也不包含既有审计报告、审计归档、验证记录和收据。请勿把公开预览版用于真实资金交易。

## 首版范围

| 路径 | 内容 |
| --- | --- |
| `my_trader/my_trader_pkg/` | 交易引擎、执行、风控、适配器、股票池、投研、AI 与知识模块等 |
| `my_trader/web_monitor/` | FastAPI 监控后端与 API |
| `my_trader/web_frontend/` | React + Vite 前端与 Tauri 2 桌面壳（非测试源码） |
| `my_trader/strategies/nt_examples/` | NautilusTrader 官方示例策略的适配版（LGPL-3.0-only，非本项目生产策略） |
| `my_trader/qmt_bridge/` | QMT 端桥接脚本 |
| `my_trader/indicators/` | 指标入口 |
| `my_trader/scripts/` | 启动链导入的 9 个最小运行期脚本 |
| `my_trader/docs/customer/` | 公开版安装与使用说明 |
| `my_trader/start_web.py` | Web 启动入口 |
| `my_trader/pyproject.toml` | 精简后的 Python 依赖声明 |
| `public_build/` | 公开源码版的构建脚本、引导源码和第三方向依赖冻结清单 |

未纳入首版的内容包括：

- 本项目生产策略库（除 NautilusTrader 官方示例外）、自动化测试、测试夹具及测试基建（保留了少量手动诊断/基准脚本）；
- 历史审计报告、审计归档、评审记录、门禁/覆盖率/回测验收结果；
- 内部协作规则、AI 提示词与本地状态文件；
- 内部门禁/审计/运维脚本、完整生产配置、账户信息、交易数据、日志、发行包和缓存；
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
- Windows 公开版使用独立的应用标识、升级码和状态目录，不覆盖内部版本或与其共用登录状态。

## 已知限制

- 这是公开源码预览版：桌面端默认只启动 Web 监控/研究界面，不启动引擎或任何券商连接；未配置数据源或研究数据时，部分页面为空或不可用。
- 不提供生产策略库、完整运行配置和内部调度基础设施，因而不支持原内部版本的全部自动化任务。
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
