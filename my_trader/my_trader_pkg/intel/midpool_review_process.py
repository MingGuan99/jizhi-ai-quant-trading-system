"""将本机评审凭据交给中级池定时深审子进程，退出码沿用任务原契约。"""

from __future__ import annotations

import os
import subprocess
from contextlib import nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory

from my_trader_pkg.intel.review_credentials import (
    DEEPSEEK_KEY_ENV,
    DEEPSEEK_OFFICIAL_ORIGIN,
    resolve_review_credential,
)

# 命令只包含固定程序和固定参数。评审目标作为文件内容传给 dsh，密钥仅随子进程环境传递。
_HEADLESS_COMMAND = (
    "$ErrorActionPreference = 'Stop'; "
    "$goal = Get-Content -LiteralPath 'my_trader/dsh/intel_review/mid_pool_review_goal.md' "
    "-Raw -Encoding UTF8; "
    "& npx -y '@deepseek-ai/dsh@0.2.2-rc.1' --profile headless "
    "--patch my_trader/dsh/cordis.yml $goal; exit $LASTEXITCODE"
)


def run_headless_review() -> int:
    """由宿主从 my_trader/ 调用，沿用已装载的旧凭据；设置页保存的凭据优先。"""
    env = os.environ.copy()
    credential = resolve_review_credential("deepseek")
    if credential.key:
        env[DEEPSEEK_KEY_ENV] = credential.key
    powershell = Path(env["SYSTEMROOT"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    dsh_home = (
        TemporaryDirectory(prefix="mynautilus-review-dsh-")
        if credential.official_endpoint_only
        else nullcontext()
    )
    with dsh_home as isolated_home:
        if isolated_home is not None:
            # DSH 的用户 profile 和 settings 可优先于环境端点，保存的密钥走随包默认配置。
            env["DSH_HOME"] = isolated_home
            env["DEEPSEEK_BASE_URL"] = f"{DEEPSEEK_OFFICIAL_ORIGIN}/anthropic"
            env["DEEPSEEK_SEARCH_BASE_URL"] = f"{DEEPSEEK_OFFICIAL_ORIGIN}/anthropic/v1"
            env["NODE_TLS_REJECT_UNAUTHORIZED"] = "1"
            env["NO_PROXY"] = "*"
            for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
                env.pop(name, None)
        result = subprocess.run(
            [str(powershell), "-NoProfile", "-NonInteractive", "-Command", _HEADLESS_COMMAND],
            env=env,
            cwd=Path.cwd().parent,
            check=False,
        )
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(run_headless_review())
