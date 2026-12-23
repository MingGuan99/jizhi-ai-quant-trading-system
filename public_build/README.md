# 公开源码版构建

本目录提供从公开提交构建公开源码预览版的脚本。公开版默认按普通终端路径启动 Web、HFT Engine，并探测本机 MiniQMT；启动时还会注册并调度 standard 客户计划任务。能否接入行情、券商账户以及任务是否产出数据取决于本机 QMT 登录、账户、数据与配置。自动任务沿用内部版同名的 `mynautilustrader*` 计划任务，同一台机器请勿同时启用两版自动任务。

## 前置条件

- Windows x64；Python 3.13.16、Node 26.13.1、pnpm 12.21.0、Rust ≥1.88（`Cargo.toml` 的 MSRV；本次构建实际使用 1.97.1）。
- 一个本机可信的 Python 3.13.16 嵌入式运行时目录，含 `python.exe` 和 `Lib/site-packages` 的第三方依赖；目录中不得含本项目的 `my_trader_pkg/` 或 `web_monitor/`。
- 首次运行前允许 `pnpm install --frozen-lockfile` 访问 npm registry。
- 第三方 Python 依赖清单记录在 `embedded_python_freeze.txt`；本次公开构建使用 Python 3.13.16 嵌入式运行时和同版本已安装的第三方依赖缓存。该目录不包含项目源码。

## 构建

```powershell
python public_build\build_public_release.py `
  --embedded-python D:\path\to\python-embedded `
  --output D:\temp\public-release-output
```

脚本会：

1. 拒绝脏工作树，记录当前提交和 tree；
2. 只暂存公开源码、最小运行脚本、许可证与用户文档到 Tauri `resources/app`；
3. 写入 `release_source_commit.json`；**不会生成** `release_default_credentials.json` 或任何 `登录凭证.txt`；
4. 运行前端类型检查/生产构建并执行 Tauri MSI 构建；
5. 从 `public_build/windows_setup_bootstrap` 编译同目录引导 EXE；
6. 输出 MSI、Setup.exe、`public_release_manifest.json` 与 `SHA256SUMS.txt`。

已知包装器行为：本机 Tauri 的 `light.exe` 包装器在完整写出 `wix\x64\output.msi` 与 `output.wixpdb` 后仍可能返回非零。构建脚本只在日志明确为 `light.exe` 包装失败、两个文件均为本次构建新产物时，才受控归集该次官方 light 产物，并在清单的 `build_notes` 中记录包装退出码与 `controlled_light_collection=true`；其他非零退出直接失败。不得修改 WXS 或绕过 candle/light 自拼 MSI。

## 产物范围

公开安装包只包含公开仓库中允许的源码和 NT 官方示例；不包含生产策略库、运行审计记录、开发门禁、生产配置、项目私有脚本或项目方 SDK 二进制。嵌入式 Python 中第三方依赖按各自上游许可证提供，安装包附带仓库内的许可证和声明。

构建后应使用全新状态目录验证：首启生成随机管理员密码、首次登录强制改密、重启复用已改密状态；同时复核安装包内不存在凭据文件或默认凭据 JSON。具体验收结果见 GitHub Release 说明。
