"""发行终端授权面: 授权文件落点 / 注入 / 秒退归因 (自 run_xtquant_launcher 抽出)。

抽取背景 (2026-09-29): run_xtquant_launcher.py 越过 1000 行棘轮上限, 把「授权 (license) 面」
这一整簇逐字搬迁到此, 语义/判据/顺序/日志文案零改动;
run_xtquant_launcher 侧保留同名再导出 (既有 launcher.<name> 访问入口不变)。

logger 名沿用 "hx.launcher" —— 与父模块同一 Logger 对象 (getLogger 单例), 故
tests/test_r10_batch6_rulings.py 的 patch.object(launcher.logger, "warning")
仍能捕获 _apply_license_env 的告警 (日志过滤与断言口径不变)。
"""

from __future__ import annotations

import logging
from pathlib import Path

from my_trader_pkg._terminal_bootstrap import _terminal_config_dir
from my_trader_pkg.common import license as license_common

logger = logging.getLogger("hx.launcher")


#: 客户授权文件落点名（R10-D-1 方案 B，2026-09-22 第十轮复核）。
LICENSE_FILE_NAME = "license.license"

#: 全仓通用 fail-closed 退出码：``edition_bootstrap``（授权/edition/通道装载）、
#: ``interpreter_guard``、``pre_flight_check``、``run_hft_engine`` 都用它。
#: ⚠ 它是**共用码**，不是授权专用码 —— 见 ``_license_fail_closed_hint``。
FAIL_CLOSED_EXIT_CODE = 2

#: 授权已过期/无效时的秒退指引（R11-C-2②）。
LICENSE_EXIT_HINT = (
    "  - 授权已过期/无效: 请在「设置 → 关于 / 数据管理」重新录入授权码，或联系支持续费"
)


def _license_file_path() -> Path:
    """客户授权文件落点：用户目录（与凭证/数据同源，安装目录只读）。"""
    return _terminal_config_dir() / LICENSE_FILE_NAME


def _apply_license_env(env: dict[str, str]) -> str:
    """把用户目录授权接进子进程 env，返回 ``"licensed"`` / ``"unlicensed"``。

    R10-D-1 方案 B：

    - 文件存在 ⇒ 注入 ``MT_LICENSE_FILE``（引擎 ``edition_bootstrap`` 走正式
      fail-closed 校验：签名 / edition / 通道 / 过期）；校验密钥由部署侧提供
      （``MT_LICENSE_VERIFY_KEY`` 或 ``MT_LICENSE_SIGNING_KEY``）。
    - 文件缺失 ⇒ 保持既有「未授权 = dev 模式可用」行为不变，但把日志提升为
      **显著 WARNING** —— 此前客户机悄悄跑在全功能状态，商业授权形同不存在。
    """
    lic = _license_file_path()
    if lic.is_file():
        env["MT_LICENSE_FILE"] = str(lic)
        logger.info("已装载客户授权文件: %s（引擎将走正式 fail-closed 校验）", lic)
        return "licensed"
    logger.warning(
        "未找到授权文件 %s：本次以**未授权**模式运行（功能不受限、亦不受授权约束）。"
        "如需授权，请在终端「设置 → 关于 / 数据管理」录入授权码，或把授权文件放到该路径。",
        lic,
    )
    return "unlicensed"


def _license_fail_closed_hint(
    returncode: int | None,
    *,
    env: dict[str, str] | None = None,
    license_path: Path | None = None,
) -> str | None:
    """引擎秒退时，判断能否**归因到「授权已过期/无效」**（R11-C-2②）。

    为什么不能只看退出码
    --------------------
    ``sys.exit(2)`` 是全仓**共用** fail-closed 码：``edition_bootstrap`` 的
    edition 解析 / 进程-edition 不匹配 / 授权装载 / 通道装载，外加
    ``interpreter_guard`` 与 ``pre_flight_check`` 都在用它。只看「2 ⇒ 授权过期」
    会把五类完全无关的失败都指成授权问题 —— **比不提示更坏**（客户拿着错指引
    去换授权码，真问题原地不动）。

    故本函数要求**正向确认**授权确实不可用：文件在、签名可信（有校验密钥）、
    且 ``expired`` 为真 / 签名不合法。确认不了就返回 ``None``，由既有三条指引兜底。

    返回 ``None`` 的另一情形是「未授权」（文件缺失）—— 那种形态走 dev license，
    引擎不会因授权 fail-closed，故不是本条要解释的原因。
    """
    if returncode != FAIL_CLOSED_EXIT_CODE:
        return None
    path = license_path if license_path is not None else _license_file_path()
    # 密钥查找必须**先看传入 env、再回落本进程 env**：`env`（= secure_env）里只有
    # launcher 显式注入的那几项（IPC/JWT/数据目录/授权文件路径），**不含**
    # MT_LICENSE_VERIFY_KEY —— 它由部署侧放在系统环境变量里，靠 `_run_subprocess`
    # 的 `os.environ.copy()` 继承给子进程。只看 env 会让本归因在真机上永远静默
    # （功能形同不存在），故必须回落 os.environ。
    verify_key = license_common.license_verify_key_from_env(env) or (
        license_common.license_verify_key_from_env()
    )
    # 单出口化 (fail_open_returns 棘轮): 默认值前置 + try 只做赋值 + except 只记日志,
    # 出口统一在下。语义零改变 —— 异常时 reason 保持 None, 与原先的 return None
    # 同为「归因失败 ⇒ 不给指引」。
    reason: str | None = None
    try:
        status = license_common.inspect_license_file(path, verify_key=verify_key)
    except Exception:  # 归因失败绝不能让 launcher 自己炸
        logger.debug("授权归因失败（忽略）", exc_info=True)
    else:
        reason = status.get("reason")
    if reason in {"expired", "invalid_signature"}:
        return LICENSE_EXIT_HINT
    return None
