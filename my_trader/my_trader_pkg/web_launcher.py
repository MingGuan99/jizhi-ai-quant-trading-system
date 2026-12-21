"""Web 进程独立启动入口（托管机房 / 本机进程，不进单通道发行包）。

本机进程 的 ``hx-web.service`` 启动本文件。逻辑：
1. 用 uvicorn 启动 FastAPI，绑定 ``127.0.0.1:8000``
2. 用户通过 SSH port-forward（``ssh -L 8000:127.0.0.1:8000 colo``）访问

IPC 通道文件由 Engine 进程创建；Web 先启动也不怕——桥会指数退避重连。
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from my_trader_pkg.common.logging_setup import ensure_basic_logging

# 修正 sys.path：支持 本机进程 working directory 为项目根的调用方式
_HERE = Path(__file__).resolve().parent  # .../my_trader/python
_PROJECT_ROOT = _HERE.parent  # .../my_trader
for _p in (_PROJECT_ROOT,):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))


def _load_env_file() -> None:
    from my_trader_pkg.env_utils import load_dotenv

    load_dotenv(_PROJECT_ROOT / ".env", _HERE / ".env")


_load_env_file()

ensure_basic_logging()
logger = logging.getLogger("hx.web")


def _read_host_port() -> tuple[str, int]:
    host = os.environ.get("MT_WEB_HOST", "127.0.0.1")
    raw = os.environ.get("MT_WEB_PORT", "8000")
    try:
        port = int(raw)
    except ValueError:
        logger.warning(f"MT_WEB_PORT 值无效（{raw!r}），回退默认 8000")
        port = 8000
    return host, port


def main() -> None:
    host, port = _read_host_port()

    try:
        import uvicorn
    except ImportError:
        logger.error("uvicorn 未安装: pip install uvicorn[standard]")
        sys.exit(2)

    from my_trader_pkg.env_utils import assert_production_bind_safe

    # SEC-W03 收紧（2026-09-24）：生产 + 全网监听 + 无可信反代 ⇒ 启动即拒（原仅 WARNING）
    assert_production_bind_safe(host)

    logger.info(f"HX Web 启动: http://{host}:{port}  (仅本机；请用 SSH port-forward 访问)")
    # app 字符串 → uvicorn 自己去 import，避免在本模块导入时先把 lifespan 跑起来
    uvicorn.run(
        "web_monitor.app:app",
        host=host,
        port=port,
        log_level="info",
        access_log=False,
        workers=1,
    )


if __name__ == "__main__":
    main()
