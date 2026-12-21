"""xtdata 进程级连接 Hub（A-2）.

唯一允许调用 ``xtdata.disconnect()`` 的 owner。其它组件（exec rich-quote /
history / universe）只 ``acquire`` / ``release`` 或 ``ensure_connected``，
断连前通过监听器清空本地「已连」假象。
"""

from __future__ import annotations

import contextlib
import io
import logging
import threading
from collections.abc import Callable
from typing import Any

logger = logging.getLogger(__name__)

_DisconnectListener = Callable[[], None]


def connect_quietly(xtdata: Any, port: int) -> None:
    """调用 SDK connect，屏蔽成功横幅在非 UTF-8 stdout 上的编码异常。

    xtdata.connect() 成功后 hello() 会 print 中文横幅；Windows 控制台或重定向流为
    cp1252 时 print 抛 UnicodeEncodeError，异常从 connect 冒出后被当成连接失败
    （2026-12-08 实测：Web 进程行情快照旁路整条失效，股票池可投性整列「未知」）。
    SDK 自带 enable_hello 开关优先关闭；老版本没有该属性时退化为临时重定向 stdout，
    connect 自身的失败照常抛出，不影响既有错误处理。
    """
    had_attr = hasattr(xtdata, "enable_hello")
    previous = getattr(xtdata, "enable_hello", None)
    with contextlib.suppress(Exception):
        xtdata.enable_hello = False
    sink = io.StringIO()
    try:
        with contextlib.redirect_stdout(sink), contextlib.redirect_stderr(sink):
            xtdata.connect(port=port)
    finally:
        with contextlib.suppress(Exception):
            if had_attr:
                xtdata.enable_hello = previous
            else:
                del xtdata.enable_hello


class XtdataConnectionHub:
    """进程内单例：owner 登记 + 断连广播。

    R3-D6: ``disconnect()`` 只广播 + 真断连，**保留 owner 登记** ——
    断连后各 owner 经 listener 清本地「已连」假象，下次 ``ensure_connected``
    幂等重连。owner 生命周期由 ``acquire/ensure_connected`` 与 ``release``
    配对管理；``release(disconnect_if_idle=True)`` 是唯一的 owner 驱动拆连。
    """

    _instance: XtdataConnectionHub | None = None
    _instance_lock = threading.Lock()

    # P1-1 (2026-08-15): 实例状态在 __new__ 单例临界区初始化（非 __init__）。
    # 类级注解声明属性存在与类型 —— __new__ 内对 cls._instance 的赋值是
    # non-self 赋值, 行内注解不合法（mypy misc/attr-defined）。
    _lock: threading.Lock
    _connect_lock: threading.Lock
    _owners: set[str]
    _connected: bool
    _port: int
    _listeners: list[_DisconnectListener]

    def __new__(cls) -> XtdataConnectionHub:
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                # P1-1 (2026-08-15 并发防护专项): 状态初始化移入单例临界区。
                # 此前 __init__ 用 _initialized 守卫做 check-then-act, 并发首构
                # 会替换 _lock 对象(互斥失效)并重置 owners/listeners。
                # 见 security_sast/reports/xtquant_lock_analysis_xtdata_20260815.md。
                cls._instance._lock = threading.Lock()
                cls._instance._connect_lock = threading.Lock()
                cls._instance._owners = set()
                cls._instance._connected = False
                cls._instance._port = 0
                cls._instance._listeners = []
            return cls._instance

    def __init__(self) -> None:
        # 状态初始化已收敛至 __new__ 单例临界区 (见 P1-1 修复注), 此处无操作。
        return None

    @classmethod
    def get(cls) -> XtdataConnectionHub:
        return cls()

    @classmethod
    def _reset_for_tests(cls) -> None:
        with cls._instance_lock:
            cls._instance = None

    def add_disconnect_listener(self, cb: _DisconnectListener) -> None:
        with self._lock:
            if cb not in self._listeners:
                self._listeners.append(cb)

    def remove_disconnect_listener(self, cb: _DisconnectListener) -> None:
        with self._lock:
            self._listeners = [x for x in self._listeners if x is not cb]

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    def ensure_connected(self, owner: str, *, port: int | None = None) -> bool:
        """幂等 connect；``owner`` 计入引用集。"""
        from my_trader_pkg.adapters.xtquant import ensure_xtdata_ini, xtdata_available
        from my_trader_pkg.adapters.xtquant.port import resolve_xtdata_port, warn_if_port_mismatch

        if not xtdata_available():
            return False

        auth_port = resolve_xtdata_port()
        req = int(port) if port and port > 0 else auth_port
        warn_if_port_mismatch(req, caller=f"hub.ensure_connected[{owner}]")

        with self._lock:
            self._owners.add(owner)

        # P1-2 (2026-08-15 并发防护专项): SDK connect 与状态写原在 self._lock
        # 外执行, 并发 ensure_connected 会双 connect、disconnect 可撕掉并发
        # 建立的新连接。修复 = 独立 _connect_lock 串行化「复检 + connect +
        # 状态写」整段, 锁内复查 _connected 消除双连。
        # 锁序恒为 _connect_lock → _lock, 无环; disconnect 的断连段同用
        # _connect_lock (广播段除外, 见 disconnect), 其余方法只用 _lock。
        with self._connect_lock:
            with self._lock:
                if self._connected:
                    # 复检底层。第八轮 C1b-3 实证: 生产 SDK（本机 xtquant 版本）
                    # 既无 is_connected 也无 get_quote_server_status（2026-08-31
                    # 实测 RuntimeError「function not realize」）—— 复检在
                    # 生产恒不可行, 降级为信任 cached 状态 + 断连 listener 失效
                    # 机制; 此处显式留痕而非静默 no-op。
                    try:
                        from xtquant import xtdata

                        if hasattr(xtdata, "is_connected") and not xtdata.is_connected():
                            self._connected = False
                        else:
                            if not hasattr(xtdata, "is_connected"):
                                logger.debug(
                                    "XtdataConnectionHub: SDK 无 is_connected 探针, "
                                    "复检降级为信任 cached 状态 (owner=%s)",
                                    owner,
                                )
                            return True
                    except Exception:
                        self._connected = False

            ensure_xtdata_ini()
            try:
                from xtquant import xtdata

                connect_quietly(xtdata, auth_port)
                if hasattr(xtdata, "is_connected") and not xtdata.is_connected():
                    logger.warning(
                        "XtdataConnectionHub: connect(%s) 后 is_connected=False (owner=%s)",
                        auth_port,
                        owner,
                    )
                    with self._lock:
                        self._owners.discard(owner)
                    return False
                with self._lock:
                    self._connected = True
                    self._port = auth_port
                    owners = sorted(self._owners)
                logger.info(
                    "XtdataConnectionHub: connected port=%s owner=%s owners=%s",
                    auth_port,
                    owner,
                    owners,
                )
                return True
            except Exception as e:
                logger.warning(
                    "XtdataConnectionHub: connect 失败 port=%s owner=%s: %s",
                    auth_port,
                    owner,
                    e,
                )
                with self._lock:
                    self._owners.discard(owner)
                return False

    def release(self, owner: str, *, disconnect_if_idle: bool = False) -> None:
        """释放 owner；仅当 ``disconnect_if_idle`` 且无剩余 owner 时真 disconnect。

        R3-D6: owner 登记在 ``disconnect()`` 中不再被清空，本方法的 idle 判定
        因此是真实引用计数语义（修前 disconnect 无条件 ``_owners.clear()``，
        refcount 失真，idle 分支为死设施）。
        """
        with self._lock:
            self._owners.discard(owner)
            idle = not self._owners
        if disconnect_if_idle and idle:
            self.disconnect(reason=f"release:{owner}")

    def disconnect(self, *, reason: str = "") -> None:
        """唯一真断连入口：先广播监听器，再调 SDK disconnect。

        R3-D6: **保留 owner 登记**（不再无条件 ``_owners.clear()``）——
        断连是连接层事件，owner 的持有意愿不因一次断连消失；各 owner 经
        listener 清本地「已连」假象后，按需 ``ensure_connected`` 幂等重连。
        调用方如不再持有，应先 ``release(owner)`` 再调本方法。
        """
        listeners: list[_DisconnectListener]
        with self._lock:
            listeners = list(self._listeners)
        for cb in listeners:
            try:
                cb()
            except Exception as e:
                logger.debug("disconnect listener 失败 (non-fatal): %s", e)
        # P1-2b (2026-08-17 独立审计): SDK disconnect 与「_connected=False 状态
        # 写」纳入 _connect_lock —— 否则与 ensure_connected 的「复检 + connect +
        # 状态写」并发时, 本方法可在 connect 建立新连接后将其撕掉, 留下
        # _connected=True 假象 (P1-2 只串行化了 connect 一侧, 断连侧竞态仍在)。
        # 广播保持在锁外: 监听器只清本地旗标不回入 hub, 锁外广播避免经
        # listener 自身锁形成 ABBA。锁序 _connect_lock → _lock, 无环。
        with self._connect_lock:
            with self._lock:
                self._connected = False
            try:
                from my_trader_pkg.adapters.xtquant import xtdata_available

                if not xtdata_available():
                    return
                from xtquant import xtdata

                if hasattr(xtdata, "disconnect"):
                    xtdata.disconnect()
                logger.info("XtdataConnectionHub: disconnected (%s)", reason or "unspecified")
            except Exception as e:
                logger.warning("XtdataConnectionHub: disconnect 异常: %s", e)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "connected": self._connected,
                "port": self._port,
                "owners": sorted(self._owners),
            }


def get_hub() -> XtdataConnectionHub:
    return XtdataConnectionHub.get()
