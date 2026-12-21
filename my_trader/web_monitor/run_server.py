"""Web Monitor 后端启动入口"""

import faulthandler
import logging
import os
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path

logger = logging.getLogger(__name__)

current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
# 只插 my_trader/ 仓库根。禁止把 my_trader_pkg/ 或 web_monitor/ 当导入根
# （会复活裸名 adapters/ipc，见 web_monitor/_pyimport.py）。
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)


def _load_env_file() -> None:
    from my_trader_pkg.env_utils import load_dotenv

    load_dotenv(Path(parent_dir) / ".env")


_load_env_file()


def _resolve_log_dir() -> str:
    """日志覆盖键解析（MT_WEB_LOG_DIR → 代码根 logs）。

    2026-09-26（L3 清红 T6）：改走仓内「显式 env 覆盖」直读白名单
    ``env_utils.env_str_raw``（与 ``runtime_paths.log_dir()`` / ``data_admin``
    同款口径），语义与 ``os.environ.get(name, "").strip()`` 逐字等价 ⇒
    零行为变更。与 ``_load_env_file`` 同款函数内导入 —— 须在 sys.path 就绪后。
    2026-10-11（只读审计清偿）：ENVNS 收敛已把 HX_WEB_LOG_DIR/HX_LOG_DIR
    双键合一为 MT_WEB_LOG_DIR（schema ``web.log_dir``，见
    ``_env_resolve_table.json``），旧两级回退的第二级在机械改名中被错写成
    同名键（``A or A`` 恒不生效），按「无兼容层」裁决删除死键。
    """
    from my_trader_pkg.env_utils import env_str_raw

    return env_str_raw("MT_WEB_LOG_DIR").strip() or os.path.join(parent_dir, "logs")


# ---- 崩溃诊断:Python C 扩展层段错误时留下栈到 fault.log ----
# 服务员进程被 SIGSEGV 杀死时,faulthandler 会写入当时的 Python 线程栈,
# 便于事后定位是哪个 await / C 扩展触发的崩溃。
# 24h 审计清偿（F-F-01，2026-09-22）：fault.log 此前硬编码 <安装目录>/logs，
# 与下方 backend.log 的 R10-B-1 三级回退脱节 —— 发行态 Program Files 只读，
# open 失败回落 stderr，而发行启动链（run_hidden.vbs）stderr 不可见 ⇒ 崩溃栈
# 在客户机上无处可查。落点与 backend.log 同款三级回退。
_log_dir = _resolve_log_dir()
_fault_log_path = os.path.join(_log_dir, "fault.log")
_fault_log_fp = None
try:
    os.makedirs(_log_dir, exist_ok=True)
    _fault_log_fp = open(_fault_log_path, "a", buffering=1, encoding="utf-8")  # noqa: SIM115 — faulthandler 进程级句柄,atexit 关闭
    faulthandler.enable(file=_fault_log_fp)
except Exception:
    faulthandler.enable()  # 回退到 stderr

# 注册退出时关闭 faulthandler 文件
import atexit


def _close_fault_log() -> None:
    global _fault_log_fp
    if _fault_log_fp is not None:
        try:
            faulthandler.disable()
            _fault_log_fp.close()
        except Exception:
            logger.debug("关闭 fault.log 失败，按 atexit 继续: %r", _fault_log_path, exc_info=True)
            pass  # faulthandler cleanup is best-effort
        _fault_log_fp = None


atexit.register(_close_fault_log)

# ---- 文件日志:滚动 10MB * 5,便于崩溃后回溯 ----
# R10-B-1（2026-09-22 第十轮复核）：发行形态由 launcher 注入 MT_WEB_LOG_DIR（用户
# 目录）——缺省锚定 <安装目录>/logs 在 Program Files 下非管理员不可写。
# 三级回退与 ARCHITECTURE_CONVERGENCE 的 _resolve_log_dir 口径一致：
# MT_WEB_LOG_DIR → MT_WEB_LOG_DIR → <项目根>/logs（F-F-01 清偿后 fault.log 与
# backend.log 共用上方已解析的同一 ``_log_dir``，不再各算一份）。
os.makedirs(_log_dir, exist_ok=True)
_file_handler = RotatingFileHandler(
    os.path.join(_log_dir, "backend.log"),
    maxBytes=10 * 1024 * 1024,
    backupCount=5,
    encoding="utf-8",
)
from my_trader_pkg.common.logging_setup import BeijingFormatter

_file_handler.setFormatter(
    BeijingFormatter(
        "[%(asctime)s.%(msecs)03d] [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
)

# 2026-05-07 (F-12): 旧实现用 logging.basicConfig 配置 root logger,
# 与 logging_setup.setup_logging() 的 QueueHandler 异步架构冲突
# (后调用者覆盖先调用者的 handler 配置).
# 改为: 先走 setup_logging() 走标准异步路径,再 addHandler 单独挂载
# backend.log 的 RotatingFileHandler(保留独立日志文件不丢).
try:
    from my_trader_pkg.common.logging_setup import setup_logging

    setup_logging()
except Exception:
    # logging_setup 不可用时回退到 basicConfig(向后兼容,但失去异步队列)
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s.%(msecs)03d] [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        handlers=[logging.StreamHandler()],
    )

# 单独挂载 backend.log 文件 handler (与 engine 日志并存)
logging.getLogger().addHandler(_file_handler)
if logging.getLogger().level > logging.INFO:
    logging.getLogger().setLevel(logging.INFO)

from web_monitor.app import start_backend
from web_monitor.config import config

if __name__ == "__main__":

    # J3C-02: 启动期扫描已迁移的 HX_* 旧键（只列键名、不读值、零行为变化；
    # 模块导入期已完成 .env 加载与日志初始化）。
    from my_trader_pkg.env_utils import warn_legacy_hx_env_keys

    warn_legacy_hx_env_keys()
    # 解释器守卫 fail-fast：非权威 venv（my_trader/.venv）直接退出，
    # 防止用错解释器启动导致 xtquant 等依赖误报（逃生口 MT_ALLOW_NON_VENV=1）
    from my_trader_pkg.common.interpreter_guard import ensure_project_venv_or_exit

    ensure_project_venv_or_exit("web_monitor/run_server.py")
    from my_trader_pkg.common.dependency_health import emit_startup_dependency_health

    emit_startup_dependency_health("web_monitor")
    server = start_backend(host=config.host, port=config.port)
    server.run()
