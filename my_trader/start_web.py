#!/usr/bin/env python
"""简单的 Web Monitor 启动脚本

迅投 MiniQMT 单通道官方 Web 入口（发行包只认本文件）。
读取项目根目录的 .env（委托 ``env_utils.load_dotenv``），再补上未设定项的开发默认值。
"""

import logging
import os
import sys
import atexit
import contextlib
import faulthandler
import importlib.util
import traceback
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent


_fault_log_fp = None
if __name__ == "__main__":
    # 项目根**先行**入 path：才能在任何其他 import 之前调用公共无头流守卫
    # （模块后段也有一段等价的 sys.path 兜底，二者幂等）。
    if str(_PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(_PROJECT_ROOT))
    # 无头 std 流守卫（**common 单源**，2026-09-26 由 intel/headless_stdio 提升而来）：
    # pythonw 下 sys.stdout/stderr 为 None，不兜底则 uvicorn 的
    # DefaultFormatter.__init__ 调 sys.stdout.isatty() 抛 AttributeError ⇒
    # dictConfig 抛 ValueError ⇒ 启动即死且零留痕（见台账 P-20260926-1）。
    # sink=logs ⇒ 顶替为**文件**句柄（有 fileno、内容留痕），优于 io.StringIO。
    from my_trader_pkg.common.headless_stdio import ensure_headless_stdio
    from my_trader_pkg.common.runtime_paths import log_dir

    ensure_headless_stdio(sink=log_dir())

    # 官方发行入口直接执行 start_web.py；必须在读取 .env 前启用崩溃栈，
    # 否则启动期异常/原生扩展崩溃只留下「Web 不在线」而无现场。
    try:
        _fault_log_path = log_dir() / "fault.log"
        _fault_log_path.parent.mkdir(parents=True, exist_ok=True)
        _fault_log_fp = _fault_log_path.open("a", buffering=1, encoding="utf-8")
        faulthandler.enable(file=_fault_log_fp)
    except Exception:
        faulthandler.enable()


def _close_fault_log() -> None:
    global _fault_log_fp
    if _fault_log_fp is not None:
        with contextlib.suppress(Exception):
            faulthandler.disable()
            _fault_log_fp.close()
        _fault_log_fp = None


if __name__ == "__main__":
    atexit.register(_close_fault_log)

# python/ 下放着 env_utils / persistence / configs 等基础模块；本地直跑需手动加入
# sys.path（线上经 本机进程 EnvironmentFile 的 PYTHONPATH 暴露）。与 run_server.py 对齐。
# 必须先于 _load_env_file：官方入口委托 env_utils.load_dotenv，不再自建解析。
for _p in (str(_PROJECT_ROOT),):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def _load_env_file() -> None:
    from my_trader_pkg.env_utils import load_dotenv

    load_dotenv(_PROJECT_ROOT / ".env")


_load_env_file()

# 开发默认值；.env 里若已设置则保持不变（setdefault 不覆盖）
os.environ.setdefault("MT_WEB_PORT", "8765")
os.environ.setdefault("MT_WEB_HOST", "127.0.0.1")
os.environ.setdefault("MT_SIMULATE", "true")

# 关键依赖预检（2026-09-23）。_FIND_SPEC 做成模块级引用，便于测试注入。
_REQUIRED_WEB_DEPS: tuple[str, ...] = ("fastapi", "uvicorn")
_FIND_SPEC = importlib.util.find_spec
_DEP_EXIT_CODE = 3


def _preflight_web_deps() -> None:
    """在 ``import web_monitor.app`` 之前探关键依赖，缺失即给出**可诊断的有声失败**。

    2026-09-23 定因（见 ``docs/WebMonitor静默死亡修复_SPEC_20260919.md`` 阶段二结论）：
    启动链（计划任务 → wscript → bat → pythonw → stack_watchdog → launcher → web）的
    解释器**一路继承**；若该解释器与依赖所在环境不一致（实测某环境仅 12 个包、无 fastapi），
    web 会在 ``web_monitor/app.py:24`` 抛 ``ModuleNotFoundError`` 后 ``exit(1)``，
    而 **Traceback 随块缓冲的 stderr 句柄一起丢失** ⇒ 表现为「启动后静默死亡、零留痕」，
    该形态持续 59 天无人能定位。

    本预检把这类失败**提前并落盘**，且用**专用退出码 3** 让 launcher 侧记录的
    ``returncode`` 自解释（见 ``run_xtquant_launcher._report_child_exits``）。
    """
    from my_trader_pkg.common.runtime_paths import log_dir

    missing = [name for name in _REQUIRED_WEB_DEPS if _FIND_SPEC(name) is None]
    if not missing:
        return

    lines = [
        "=" * 72,
        "[FATAL] Web Monitor 关键依赖缺失 —— 这不是随机崩溃，是解释器与依赖环境错配",
        f"  当前解释器 : {sys.executable}",
        f"  缺失模块   : {', '.join(missing)}",
        "  成因       : 启动链（计划任务→wscript→bat→pythonw→stack_watchdog→launcher→web）",
        "               的解释器一路继承；本解释器不是装了依赖的那个。",
        "  处置       : ① 改用带依赖的解释器重启本进程（如 my_trader/.venv/Scripts/python.exe）；",
        "               或 ② 为本解释器安装依赖。",
        "  依据       : docs/WebMonitor静默死亡修复_SPEC_20260919.md 阶段二结论",
        f"  退出码     : {_DEP_EXIT_CODE}（依赖预检失败专用，便于 returncode 自解释）",
        "=" * 72,
    ]
    text = "\n".join(lines)

    # 先落盘再 print：stderr 在本启动链里是**块缓冲的文件句柄**，进程退出会丢 ——
    # 这正是本案「零留痕」的直接成因（缺口 G4）。
    try:
        dep_log = log_dir() / "web_dependency_check.log"
        dep_log.parent.mkdir(parents=True, exist_ok=True)
        with dep_log.open("a", encoding="utf-8") as fh:
            fh.write(text + "\n")
    except Exception:
        logging.getLogger(__name__).debug("依赖预检落盘失败 (non-fatal)", exc_info=True)

    print(text, file=sys.stderr, flush=True)
    sys.exit(_DEP_EXIT_CODE)


def _arm_startup_failure_logging() -> None:
    """让启动期**未捕获异常必然留痕** —— 修「零留痕」缺口 G4。

    本启动链（计划任务 → wscript → bat → pythonw → stack_watchdog → launcher → web）里，
    web 的 stdout/stderr **继承 launcher 的块缓冲文件句柄**；未捕获异常的 Traceback
    会**随进程退出一起丢失**。实测：web 每次启动后约 **9.5 秒**以 `returncode=1`
    退出（launcher `_report_child_exits` 记录 317 条），而 `web.log` 与
    `stack_launch.log` **均无任何 Traceback** —— 排查者只能看到"进程没了"。

    两个动作：① stderr **行缓冲化**（异常一写出即落盘，不攒在缓冲区等退出）；
    ② 装 `sys.excepthook` 把 Traceback **落独立文件**，不依赖 stderr 是否可达。
    """
    from my_trader_pkg.common.runtime_paths import log_dir

    # ① stderr 行缓冲（pythonw 无控制台时 sys.stderr 可能为 None，故整体 try 包裹）
    # ⚠ ``sys.stderr`` 的静态类型是 ``TextIO``（typeshed），而 ``reconfigure`` 只存在于
    #   运行时真实类型 ``io.TextIOWrapper`` 上；``pythonw`` 无控制台时它还可能为
    #   ``None``。两者叠加使直写 ``sys.stderr.reconfigure(…)`` 必然触发 ``union-attr``
    #   —— 原实现正是靠行内抑制压住它（该抑制**真必要**，不是冗余）。此处改为
    #   **探测式调用**：属性可用才调。既不需要抑制，也不必把 ``TextIO`` 强转成
    #   某个具体实现类型。
    try:
        _reconf = getattr(sys.stderr, "reconfigure", None)
        if _reconf is not None:
            _reconf(line_buffering=True)
    except (AttributeError, ValueError, OSError):
        logging.getLogger(__name__).debug("stderr 行缓冲化失败 (non-fatal)", exc_info=True)

    # ② excepthook 落盘
    def _hook(exc_type, exc, tb):
        banner = (
            "=" * 72
            + "\n[FATAL] Web Monitor 启动期未捕获异常（退出码将非 0）\n"
            + f"  解释器 : {sys.executable}\n"
            + f"  CWD    : {os.getcwd()}\n"
            + "=" * 72
            + "\n"
        )
        try:
            path = log_dir() / "web_startup_failure.log"
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(banner)
                fh.write("".join(traceback.format_exception(exc_type, exc, tb)))
                fh.write("\n")
        except Exception:
            logging.getLogger(__name__).debug("启动失败落盘失败 (non-fatal)", exc_info=True)
        sys.__excepthook__(exc_type, exc, tb)  # 保留默认 stderr 行为

    sys.excepthook = _hook


if __name__ == "__main__":
    _arm_startup_failure_logging()
    host = os.environ.get("MT_WEB_HOST", "127.0.0.1")
    port = int(os.environ.get("MT_WEB_PORT", "8765"))
    # MT_SIMULATE 仅为启动横幅遗留字段；web_monitor.app / config 不读取。
    simulate = os.environ.get("MT_SIMULATE", "true").lower() in ("1", "true", "yes")
    print(f"Starting Web Monitor on http://{host}:{port}... (simulate={simulate})")
    if not os.environ.get("MT_ADMIN_PASSWORD"):
        print(
            "WARNING: MT_ADMIN_PASSWORD 未设置，admin 登录将不可用。请检查 .env。", file=sys.stderr
        )
    # 与 web_monitor/run_server.py 对齐：先走 logging_setup 标准异步日志路径
    # (QueueHandler + QueueListener 后台线程)。本入口直接 import web_monitor.app，
    # 不会触发 run_server / app 的日志初始化，不补这条会导致两入口日志架构分叉、
    # 异步日志线程缺失（2026-08-15 py-spy 观测发现）。
    try:
        from my_trader_pkg.common.logging_setup import setup_logging

        setup_logging()
    except Exception:  # logging_setup 不可用时回退到同步日志（与 run_server.py 回退一致）
        logging.basicConfig(
            level=logging.INFO,
            format="[%(asctime)s.%(msecs)03d] [%(levelname)s] %(name)s: %(message)s",
            datefmt="%H:%M:%S",
            handlers=[logging.StreamHandler()],
        )

    # 延迟到日志初始化之后再 import，保证 app 的 import 期日志也走异步管线
    # （与 run_server.py 先 setup_logging 再 import app 的顺序一致）。
    # 先探依赖：解释器错配时给出有声失败，而不是让裸 ModuleNotFoundError 随 stderr 丢失（G4）。
    _preflight_web_deps()
    from web_monitor.app import start_backend

    server = start_backend(host=host, port=port)
    server.run()
