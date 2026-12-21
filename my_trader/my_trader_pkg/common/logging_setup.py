"""异步日志配置模块 (I6)

将热路径 logger（hx.execution / hx.market_data / hx.daily_loss / hx.adapters）
的日志写入从同步 RotatingFileHandler 改为异步 QueueHandler + QueueListener，
避免高频日志 I/O 阻塞事件循环.

架构：
  1. 读取 logging.yaml，用 dictConfig 初始化所有 handler
  2. 创建 queue.Queue(50000)（**有界队列**，防磁盘 I/O 瓶颈时 OOM；
     满载丢弃计数走 SEC-11 防护 —— CMNA-03 勘误 2026-10-01：原文「无界队列」失实）
  3. 将 queue_handler 替换为真正的 QueueHandler(queue) 实例
  4. 启动 QueueListener，后台线程负责将队列中的日志写入 console + engine_file
  5. 关机时调用 shutdown_logging() 刷新队列并停止监听线程

用法::

    from logging_setup import setup_logging, shutdown_logging

    setup_logging()          # 启动时调用
    # ... 应用运行 ...
    shutdown_logging()       # 关机时调用

依赖：
  - PyYAML（读取 logging.yaml）
  - Python 3.12+（logging.handlers.QueueHandler / QueueListener 标准库自带）
"""

from __future__ import annotations

import logging
import logging.config
import logging.handlers
import os
import queue
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from my_trader_pkg.env_utils import env_str, env_str_raw
from my_trader_pkg.common.tz_utils import CN_TZ

_logger = logging.getLogger(__name__)

# 全局引用，供 shutdown_logging() 使用
_queue: queue.Queue[Any] | None = None
_listener: logging.handlers.QueueListener | None = None
_setup_done = False

# L14 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 与 6 个进程入口
# (run_hft_engine / run_strategy_worker / run_ai_service / run_strategy_live_24a
# / run_strategy_live_sim / run_walk_forward) 原先各自的 ``logging.basicConfig``
# 格式串对齐 —— 含 %(msecs)03d 毫秒 + %H:%M:%S datefmt，作为统一 drop-in。
_BASIC_LOG_FORMAT = "[%(asctime)s.%(msecs)03d] [%(levelname)s] %(name)s: %(message)s"
_BASIC_LOG_DATEFMT = "%H:%M:%S"

# intel 批脚本历史格式 (九大域 SPEC 债-07 收敛保留): asctime 走标准库默认 datefmt
# (含年月日), 跨零点批次 (afterclose 15:45 / mc_watchdog 每 5 分钟等) 日志不可缺
# 日期上下文; 引擎/服务入口维持 _BASIC_LOG_FORMAT (L14 契约, 有钉子测试)。
_INTEL_BATCH_LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
_INTEL_BATCH_CLI_LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"


class BeijingFormatter(logging.Formatter):
    """日志 epoch 不变，所有文本日期显式按北京时间格式化。"""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:
        current = datetime.fromtimestamp(record.created, CN_TZ)
        if datefmt:
            return current.strftime(datefmt)
        rendered = current.strftime(self.default_time_format)
        if self.default_msec_format:
            return self.default_msec_format % (rendered, record.msecs)
        return rendered


def ensure_basic_logging(
    level: int = logging.INFO,
    fmt: str = _BASIC_LOG_FORMAT,
    datefmt: str | None = _BASIC_LOG_DATEFMT,
) -> None:
    """确保根 logger 至少有一个 handler（幂等）.

    替代散布各入口文件的 ``logging.basicConfig(...)`` 调用。
    已配置过的进程重复调用无副作用。level/fmt/datefmt 可传参覆盖
    (datefmt=None = 标准库默认 asctime 含年月日), 默认保持 L14 引擎口径。
    """
    if not logging.getLogger().handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(BeijingFormatter(fmt=fmt, datefmt=datefmt))
        logging.basicConfig(
            level=level,
            format=fmt,
            datefmt=datefmt,
            handlers=[handler],
        )


#: ``logging`` 内部 style 类名 → ``style`` 字符（包装既有 formatter 时保风格）。
_FORMATTER_STYLE_CHARS: dict[str, Literal["%", "{", "$"]] = {
    "PercentStyle": "%",
    "StrFormatStyle": "{",
    "StringTemplateStyle": "$",
}


class MultilineDatePrefixFormatter(BeijingFormatter):
    """委托既有 formatter 渲染，并给**多行记录的每一行**补上首行前缀。

    G3 合并后独立审计 (2026-09-29)：标准库 ``Formatter`` 对一条记录只渲染一次
    ``%(asctime)s``，``exc_info`` 的 traceback 作为 ``%(message)s`` 的续行追加
    ⇒ 落进**无日期后缀、不轮转、跨天累积**的 ``logs/stack_launch.log`` 时，异常栈
    各行（异常类型 / 文件行号 —— 最关键的诊断内容）依然无法归属日期：交付目标
    「跨天可归属」恰在最需要的位置被打穿。

    首行**逐字保持** ``inner`` 的输出 ⇒ 既有单行口径与其钉子不受影响；续行前缀 =
    首行去掉其消息部分（``record.getMessage()`` 首行）后的剩余，同一记录的续行因此
    与首行共享同一 ``asctime``（语义诚实：它们同属一条记录）。
    """

    def __init__(self, inner: logging.Formatter) -> None:
        # 保留 inner 的 **style**（dictConfig 允许 ``{`` / ``$`` 风格）：用默认 %-style
        # 解析花括号格式串会在构造期抛 ``ValueError: Invalid format … for '%' style``
        # ⇒ 入口启动期炸（观测面故障不得反噬启动）。
        # logging.Formatter.__init__ 恒设 _style/_fmt（typeshed 均有声明），但
        # ``handler.setFormatter()`` 只做赋值、**不做类型校验** ⇒ 鸭子类型
        # formatter（仅实现 ``format(record)``）没有这两个槽位。旧实现用防御式
        # ``getattr(inner, "_style", None)`` 兜底，能照常包装；改成直读后此处抛
        # ``AttributeError``，被下方 ``prefix_multiline_records_in_root`` 的
        # ``except Exception`` 吞成 debug ⇒ handler **静默失去多行日期前缀**
        # （独立审计 F2，2026-09-30：base 装得上 / head 装不上，行为回退）。
        # 故走 ``__dict__`` 读槽位：既保住兜底语义，又不落回 private_getattr
        # 棘轮的判据（该棘轮口径 = 「三参 getattr + 下划线属性名」）。
        slots = vars(inner) if hasattr(inner, "__dict__") else {}
        style = _FORMATTER_STYLE_CHARS.get(type(slots.get("_style")).__name__)
        if style is None:
            style = "%"
        super().__init__(
            fmt=slots.get("_fmt"),
            datefmt=getattr(inner, "datefmt", None),
            style=style,
        )
        self._inner = inner

    def format(self, record: logging.LogRecord) -> str:
        text = self._inner.format(record)
        if "\n" not in text:
            return text
        head, _, rest = text.partition("\n")
        first_msg_line = record.getMessage().split("\n", 1)[0]
        if not first_msg_line or not head.endswith(first_msg_line):
            return text
        prefix = head[: len(head) - len(first_msg_line)]
        if not prefix:
            return text
        return "\n".join([head, *(prefix + line for line in rest.split("\n"))])


def prefix_multiline_records_in_root() -> None:
    """把根 logger **现有** handler 的 formatter 换成 :class:`MultilineDatePrefixFormatter`.

    幂等（已是该类型即跳过；handler 无 formatter 即跳过）。只作用于已存在的
    handler ⇒ 不新增 handler、不改 level、不改格式串，纯粹为续行补前缀。
    单个 handler 装不上（异常风格 formatter 等）只记 debug 并跳过 —— 本函数在进程
    入口的模块级被调用，观测面故障**不得反噬启动**（与 alert 出口同口径）。
    """
    for handler in logging.getLogger().handlers:
        current = handler.formatter
        if current is None or isinstance(current, MultilineDatePrefixFormatter):
            continue
        try:
            handler.setFormatter(MultilineDatePrefixFormatter(current))
        except Exception:  # 观测面故障不反噬入口启动（有牙齿：test_..._log_datestamp_20260925.py）
            _logger.debug("多行前缀 formatter 安装失败(忽略): handler=%r", handler, exc_info=True)


# 热路径 logger 名称列表（使用异步 queue_handler）
_HOT_PATH_LOGGERS = [
    "hx.execution",
    "hx.market_data",
    "hx.daily_loss",
    "hx.adapters",
]

# queue_handler 对应的实际输出 handler 列表
_QUEUE_LISTENER_HANDLERS = ["console", "engine_file"]


def _lookup_named_handler(handler_name: str) -> logging.Handler | None:
    """按 dictConfig 注册名取 handler。

    ``loggerDict`` 只存 logger，不会命中 Handler。生产 ``logging.yaml`` 的
    ``engine_file`` 未挂到任何 logger，必须走 ``getHandlerByName``（3.12+）。
    杀手夹具把名字写在 root handler 的 ``_name`` 上，一并兼容。
    """
    getter = getattr(logging, "getHandlerByName", None)
    if callable(getter):
        found = getter(handler_name)
        if isinstance(found, logging.Handler):
            return found
    for rh in logging.getLogger().handlers:
        if getattr(rh, "name", None) == handler_name or getattr(rh, "_name", None) == handler_name:
            return rh
    return None


def setup_logging(
    config_path: str | None = None,
    log_dir: str | None = None,
) -> None:
    """初始化异步日志系统.

    1. 读取 logging.yaml 并用 dictConfig 配置
    2. 创建无界队列 + QueueHandler
    3. 替换热路径 logger 的 handler 为 QueueHandler
    4. 启动 QueueListener 后台线程

    Args:
        config_path: logging.yaml 路径.默认从 MT_LOG_CONFIG 环境变量或
                     项目 configs/ 目录查找.
        log_dir: 日志文件目录.默认为项目根目录下的 logs/.
    """
    global _queue, _listener, _setup_done

    if _setup_done:
        _logger.debug("logging_setup: 已初始化，跳过重复调用")
        return

    # ── 1. 定位配置文件 ──
    if config_path is None:
        config_path = env_str("MT_LOG_CONFIG", "")

    if not config_path:
        candidate = str(Path(__file__).resolve().parent.parent.parent / "configs" / "logging.yaml")
        if os.path.isfile(candidate):
            config_path = candidate

    if not config_path or not os.path.isfile(config_path):
        _logger.warning(
            "logging_setup: logging.yaml 未找到 (%s)，使用默认同步日志配置",
            config_path,
        )
        ensure_basic_logging()
        _setup_done = True
        return

    # ── 2. 读取 YAML 配置 ──
    try:
        import yaml
    except ImportError:
        _logger.warning("logging_setup: PyYAML 未安装，使用默认同步日志配置")
        ensure_basic_logging()
        _setup_done = True
        return

    try:
        with open(config_path, encoding="utf-8") as f:
            cfg = yaml.safe_load(f)
    except Exception as e:
        _logger.warning("logging_setup: 读取 %s 失败: %s", config_path, e)
        ensure_basic_logging()
        _setup_done = True
        return

    if not isinstance(cfg, dict):
        _logger.warning("logging_setup: %s 格式无效", config_path)
        ensure_basic_logging()
        _setup_done = True
        return

    # ── 3. 修正日志文件路径（相对路径 → 绝对路径） ──
    if log_dir is None:
        # R10-B-1（2026-09-22 第十轮复核）：发行形态由 launcher 注入 MT_WEB_LOG_DIR
        # （用户目录）——缺省锚定 <安装目录>/logs 在 Program Files 下非管理员
        # 不可写。用 env_str_raw（进程环境唯一事实源）：env_str 的 ConfigManager
        # 第二优先级会把冻结快照里的旧值回声回来（env_utils.py:221-230 登记的
        # 2026-08-26 实证教训，「显式设置」语义键必须直读）。缺省行为对开发
        # 形态零变化。
        log_dir = env_str_raw("MT_WEB_LOG_DIR", "").strip() or str(
            Path(__file__).resolve().parent.parent.parent / "logs"
        )
    os.makedirs(log_dir, exist_ok=True)

    for h in cfg.get("handlers", {}).values():
        if "filename" in h and not os.path.isabs(h["filename"]):
            h["filename"] = os.path.join(log_dir, os.path.basename(h["filename"]))

    # ── 4. 先用 dictConfig 初始化所有 handler（包括 queue_handler 占位符） ──
    for formatter in cfg.get("formatters", {}).values():
        if "()" not in formatter and "class" not in formatter:
            formatter["()"] = BeijingFormatter
    try:
        logging.config.dictConfig(cfg)
    except Exception as e:
        _logger.warning("logging_setup: dictConfig 失败: %s", e)
        ensure_basic_logging()
        _setup_done = True
        return

    # ── 5. 创建异步队列 + QueueHandler ──
    _queue = queue.Queue(50000)  # 有界队列，防止磁盘I/O瓶颈时OOM

    # SEC-11 fix: 自定义 CountingQueueHandler，队列满时计数而非静默丢弃
    import threading as _threading

    class CountingQueueHandler(logging.handlers.QueueHandler):
        """队列满时递增计数器而非静默丢弃，每 1000 次丢弃写 stderr 告警."""

        def __init__(self, *args: object, **kwargs: object) -> None:
            super().__init__(*args, **kwargs)  # type: ignore[arg-type]
            self._dropped: int = 0
            self._dropped_lock = _threading.Lock()

        def enqueue(self, record: logging.LogRecord) -> None:
            try:
                self.queue.put_nowait(record)
            except queue.Full:
                with self._dropped_lock:
                    self._dropped += 1
                    if self._dropped % 1000 == 1:
                        import sys

                        print(
                            f"[logging_setup] 日志队列已满，已丢弃 {self._dropped} 条记录",
                            file=sys.stderr,
                        )

    queue_handler = CountingQueueHandler(_queue)

    # ── 6. 收集 QueueListener 的输出 handler ──
    listener_handlers: list[logging.Handler] = []
    for handler_name in _QUEUE_LISTENER_HANDLERS:
        h = _lookup_named_handler(handler_name)
        if h is not None:
            listener_handlers.append(h)

    # 如果没找到命名的 handler，直接用 root 的 handlers
    if not listener_handlers:
        # 从 dictConfig 创建的 handler 中获取 console 和 engine_file
        root_logger = logging.getLogger()
        for h in root_logger.handlers:
            listener_handlers.append(h)
        # 也检查是否有独立的 engine_file handler
        for logger_name in ["hx.execution", "hx.market_data"]:
            for h in logging.getLogger(logger_name).handlers:
                if (
                    isinstance(h, logging.handlers.RotatingFileHandler)
                    and h not in listener_handlers
                ):
                    listener_handlers.append(h)

    # 去重
    seen: set[int] = set()
    unique_handlers: list[logging.Handler] = []
    for h in listener_handlers:
        if id(h) not in seen:
            seen.add(id(h))
            unique_handlers.append(h)
    listener_handlers = unique_handlers

    if not listener_handlers:
        # fallback：创建一个 console handler
        listener_handlers = [logging.StreamHandler()]

    # ── 7. 启动 QueueListener ──
    _listener = logging.handlers.QueueListener(
        _queue,
        *listener_handlers,
        respect_handler_level=True,
    )
    _listener.start()

    # ── 8. 替换热路径 logger 的 handler 为 QueueHandler ──
    for logger_name in _HOT_PATH_LOGGERS:
        lg = logging.getLogger(logger_name)
        # 移除原有 handler（包括 dictConfig 创建的 queue_handler 占位符）
        lg.handlers.clear()
        lg.addHandler(queue_handler)
        lg.propagate = False

    _setup_done = True
    _logger.info(
        "logging_setup: 异步日志已启动 (queue_handler → %s, listener_handlers=%d)",
        [type(h).__name__ for h in listener_handlers],
        len(listener_handlers),
    )


def shutdown_logging() -> None:
    """关闭异步日志系统.

    刷新队列中剩余的日志记录，然后停止 QueueListener 后台线程.
    必须在进程退出前调用，否则可能丢失最后的日志.

    安全调用：多次调用不会报错.
    """
    global _queue, _listener, _setup_done

    if not _setup_done:
        return

    if _listener is not None:
        try:
            _listener.stop()
            _logger.info("logging_setup: QueueListener 已停止")
        except Exception as e:
            # shutdown 阶段可能 logger 已不可用
            try:
                _logger.warning("logging_setup: QueueListener 停止异常: %s", e)
            except Exception:
                import sys

                print(f"[logging_setup] QueueListener 停止异常: {e}", file=sys.stderr)

    # 摘除热路径 QueueHandler，恢复向上传播，避免关停后日志进死队列。
    for logger_name in _HOT_PATH_LOGGERS:
        lg = logging.getLogger(logger_name)
        lg.handlers.clear()
        lg.propagate = True

    _queue = None
    _listener = None
    _setup_done = False


def is_setup() -> bool:
    """返回异步日志系统是否已初始化."""
    return _setup_done


def get_logger(name: str) -> logging.Logger:
    """获取 logger 并确保日志系统已初始化.

    替代各模块顶层的 ``logger = logging.getLogger(__name__)``，
    确保 logger 获取时 logging 已配置完成.

    用法::

        from logging_setup import get_logger
        logger = get_logger(__name__)
    """
    if not _setup_done:
        ensure_basic_logging()
    return logging.getLogger(name)


# ---------------------------------------------------------------------------
# R5-17③ (2026-09-20): 日志采样过滤器（tick 级高频路径日志量控制）
# ---------------------------------------------------------------------------


class RateLimitFilter(logging.Filter):
    """按 (logger, level) 键限频的日志过滤器：窗口内同键最多放行 ``max_per_window`` 条.

    用于 tick 级/高频循环路径（行情回调、逐笔处理）防日志洪水淹没真告警；
    被吞掉的记录计数到 ``suppressed_count``（快照可见，fail-visible）。
    窗口滑动、线程安全；ERROR/CRITICAL 永远放行（真告警不可被采样吞掉）。
    """

    def __init__(self, max_per_window: int = 10, window_sec: float = 60.0) -> None:
        super().__init__()
        if max_per_window <= 0:
            raise ValueError("max_per_window 必须为正")
        self._max = max_per_window
        self._window = window_sec
        self._hits: dict[tuple[str, int], list[float]] = {}
        self._lock = threading.Lock()
        self.suppressed_count = 0

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.ERROR:
            return True
        key = (record.name, record.levelno)
        now = time.monotonic()
        with self._lock:
            hits = self._hits.setdefault(key, [])
            while hits and now - hits[0] > self._window:
                hits.pop(0)
            if len(hits) >= self._max:
                self.suppressed_count += 1
                return False
            hits.append(now)
            return True

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "suppressed_count": self.suppressed_count,
                "tracked_keys": len(self._hits),
                "max_per_window": self._max,
                "window_sec": self._window,
            }
