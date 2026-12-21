"""交易通道（trade channel）单例 —— 前端可在运行时切换 UI 路由偏好.

设计动机
--------
后端启动时通过环境变量决定**注册了哪些** data/exec client（华鑫 / xtquant /
paper）—— 这是 NautilusTrader 框架的硬约束，client 列表在 TradingNode 启动
后无法增删. 但用户在前端经常需要在多个已就绪的通道间切换"默认下单/订阅
方向"，例如：
- 默认 ``xtquant_miniqmt``：交易走大QMT（bigqmt_rpc），行情走本地 MiniQMT
  （miniquote_xtdata，level1 全推）；
- 切到 ``paper``：本地纸交易（不发真实订单）.
- ``huaxin`` 已冻结：仍留在内部枚举供旧持久化回落，**不出现在用户面切换列表**.

本模块负责：
1. 维护当前激活通道（in-memory + JSON 持久化）；
2. 通道枚举 + 元数据（label/description/默认值）；
3. 切换时广播 WebSocket 事件 ``trade_channel_changed`` 到 ``system.status``
   topic，让所有客户端同步.

⚠️ 不直接控制 NT 的 client 注册 —— 那是启动期的事，由 ``node_builder`` 读
环境变量决定. 本模块仅作为 Web 层的"运行时 UI 偏好 + 命令路由提示"的单
一真源.

持久化文件位置
--------------
``$MT_STATE_DB`` 同目录下的 ``trade_channel.json``，默认
``~/my_trader/data/trade_channel.json``. 选 JSON 而非 SQLite 是因为字段
极少（一个标量），无需 schema 迁移开销.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from my_trader_pkg.env_utils import env_bool, env_str

logger = logging.getLogger(__name__)


def _on_windows() -> bool:
    """平台判定走函数调用：mypy 的 platform=linux 静态窄化会把非 Windows 分支判为不可达。"""
    return sys.platform.startswith("win")


def _channel_available(channel_id: str) -> tuple[bool, str]:
    """判断某个通道当前进程能否真正使用. 返回 ``(available, reason)``.

    用于前端提示：本地 Windows + miniqmt 已起进程时 ``xtquant_miniqmt`` 应
    available；Linux 或缺包则 unavailable，避免用户切过去之后困惑.

    两层检查：
    1. import / 平台检查（本函数前半）—— 依赖是否装好；
    2. 本进程 client 注册对齐（``_inprocess_registration_available``, P1-4）——
       engine 是否真的注册了该通道的 data/exec client.
    """
    if channel_id == "xtquant_miniqmt":
        if not _on_windows():
            return False, "MiniQMT 仅在 Windows 上可用"
        try:
            from my_trader_pkg.adapters.xtquant import xtdata_available, xtquant_import_diagnostic

            try:
                available = xtdata_available()
            except (
                OSError,
                RuntimeError,
                ImportError,
            ) as e:  # xtdata_available 仅返回布尔, 精确捕获替代 BLE001 — 可用性检查绝不外抛（snapshot() 不得 500）
                return False, f"xtquant 可用性检查异常（已降级）: {e!r}"
            if not available:
                # 动态文案：按探测失败类别区分（2026-08 误报修复），不再无脑提示 pip install
                diag = xtquant_import_diagnostic()
                category = str(diag.get("category", "unknown"))
                exe = diag.get("executable") or sys.executable
                err = diag.get("error_repr", "")
                if category == "not_installed":
                    return False, (
                        f"当前进程解释器未安装 xtquant（解释器: {exe}，"
                        "权威环境应为 my_trader/.venv，请在该环境启动本服务）"
                    )
                if category == "dll_load_failed":
                    return False, (
                        f"xtquant 导入失败：DLL 依赖加载失败（{err}）；解释器: {exe}。"
                        "请检查该环境 xtquant 安装完整性与 VC++ 运行时"
                    )
                return False, f"xtquant 导入失败（类别={category}，{err}）；解释器: {exe}"
        except ImportError:
            return False, "xtquant 适配器未就绪"
    elif channel_id == "huaxin":
        try:
            from my_trader_pkg.adapters.huaxin import factories
        except ImportError:
            return False, "华鑫适配器未就绪"
    elif channel_id == "paper":
        try:
            import my_trader_pkg.common.paper_sandbox as _paper_sandbox
        except ImportError:
            return False, "纸面 Sandbox 接线未就绪"
        if not callable(getattr(_paper_sandbox, "sandbox_fee_bps", None)):
            return False, "纸面 Sandbox 接线未就绪"
    else:
        return False, "未知通道"
    return _inprocess_registration_available(channel_id)


def _inprocess_registration_available(channel_id: str) -> tuple[bool, str]:
    """P1-4 (资金安全): 通道可用性与本进程 venue_router 的真实注册情况对齐.

    背景：旧实现只查 import/平台，不查本进程是否注册了该通道 client。进程只
    注册了 xtquant data（exec 未启用）时 UI 仍显示"可用" → 用户 POST 切通道
    → engine 侧旧实现 data 切了、exec 残留旧柜台（静默分裂，真实资金错通道
    下单）。``venue_router.switch_to`` 现已对这类目标原子拒切（ValueError →
    Web 502），此处把同一判断前置到可用性查询，UI 直接显示不可用及原因，
    与 engine 汇报口径一致，避免"看着可用、一切就 502"的困惑.

    Web 与 Engine 分进程部署时本进程没有 router 单例（``get_router()`` 为
    None），无法得知 engine 注册情况 → 跳过本检查返回可用，由 POST 时
    engine ack 兜底（拒切会 502，不会静默分裂）.
    """
    try:
        from my_trader_pkg.execution.venue_router import channel_side_ready, get_router
    except ImportError:
        return True, ""
    router = get_router()
    if router is None:
        return True, ""
    clients = router.channel_clients(channel_id)
    if not clients:
        return False, "本进程未注册该通道 client（engine 未装配/未启用该通道）"
    if not channel_side_ready(clients.get("exec")):
        return False, "本进程未注册该通道 exec client（仅行情）；切入会造成下单仍走旧通道，已禁切"
    if not channel_side_ready(clients.get("data")):
        return (
            False,
            "本进程未注册该通道 data client（无行情）；切入会造成行情/风控取价留在旧通道，已禁切",
        )
    return True, ""


@dataclass(frozen=True)
class ChannelInfo:
    """通道元数据（前端按钮渲染用）."""

    id: str
    label: str
    description: str
    requires_windows: bool = False
    is_default: bool = False


# 已知通道枚举 —— 默认 xtquant_miniqmt（用户需求："默认迅投 miniqmt 交易通道"）.
# 顺序即前端下拉显示顺序.
CHANNELS: tuple[ChannelInfo, ...] = (
    ChannelInfo(
        id="xtquant_miniqmt",
        label="迅投 MiniQMT",
        # 2026-11-15：xtquant 通道现为双域部署 —— 交易由 大QMT 负责
        # （bigqmt_rpc），行情由 MiniQMT 负责（miniquote_xtdata）。
        # 通道 id 与 label 保持不变以避免持久化/前端引用断裂，
        # 由描述说明两个域各自的承担方。
        description="交易：大QMT；行情：MiniQMT（xtquant 双域，level1 全推）",
        requires_windows=True,
        is_default=True,
    ),
    ChannelInfo(
        id="huaxin",
        label="华鑫柜台",
        description="华鑫 lev2 行情 + 柜台交易（生产/灰度）",
    ),
    ChannelInfo(
        id="paper",
        label="纸交易",
        description="本地撮合，不发真实订单",
    ),
)

_DEFAULT_CHANNEL_ID = next((c.id for c in CHANNELS if c.is_default), CHANNELS[0].id)

# 华鑫柜台已冻结：用户面切换列表永不出现（与是否 XTQUANT_ONLY 无关）。
_FROZEN_HIDDEN: frozenset[str] = frozenset({"huaxin"})
# 发行锁通道的旧名；现与冻结集合相同，保留以免外部测试/文档引用断裂。
_XTQUANT_ONLY_HIDDEN: frozenset[str] = _FROZEN_HIDDEN


def _xtquant_only() -> bool:
    """发行 MiniQMT 单通道：``XTQUANT_ONLY=1`` 时额外锁定迅投 MiniQMT."""
    return bool(env_bool("XTQUANT_ONLY"))


def _visible_channels() -> tuple[ChannelInfo, ...]:
    """当前进程应对前端暴露的通道枚举.

    华鑫柜台通道已冻结，快照与切换页都不列出；旧 ``trade_channel.json``
    若仍写着 ``huaxin``，加载时回落默认 MiniQMT。
    """
    return tuple(c for c in CHANNELS if c.id not in _FROZEN_HIDDEN)


def _resolved_persist_path() -> Path:
    explicit = env_str("MT_TRADE_CHANNEL_FILE", "").strip()
    if explicit:
        return Path(explicit).expanduser()
    project_root = Path(__file__).resolve().parent.parent.parent  # .../my_trader
    return project_root / "data" / "trade_channel.json"


@dataclass
class _State:
    active_channel: str = _DEFAULT_CHANNEL_ID
    level1_whole_subscribed: bool = False
    last_changed_ts_ms: int = 0
    last_changed_by: str = ""
    metadata: dict = field(default_factory=dict)


class TradeChannelManager:
    """通道状态管理（线程安全单例）."""

    _instance: TradeChannelManager | None = None
    _instance_lock = threading.Lock()

    def __new__(cls) -> TradeChannelManager:
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
        return cls._instance

    def __init__(self) -> None:
        if getattr(self, "_initialized", False):
            return
        self._lock = threading.Lock()
        self._state = _State()
        self._persist_path = _resolved_persist_path()
        self._load_from_disk()
        self._initialized = True

    @classmethod
    def _reset_for_tests(cls) -> None:
        """仅供测试：清单例 + 内存状态 + 持久化文件. 生产代码勿调."""
        with cls._instance_lock:
            instance = cls._instance
            cls._instance = None
        # POLL-01u: 单测之间持久化文件若残留, 新实例 __init__ 会重新加载旧状态
        # (如 level1_whole_subscribed=True), 导致跨测试污染. 测试复位时一并清理.
        persist_path = getattr(instance, "_persist_path", None) or _resolved_persist_path()
        try:
            if persist_path.exists():
                persist_path.unlink()
        except Exception:
            logger.warning("trade_channel: 测试复位时清理持久化文件失败", exc_info=True)

    def _load_from_disk(self) -> None:
        # L-16 (audit_miniqmt_findings.md): 区分"文件不存在"和"文件损坏".
        # 旧实现 try/except 把这两类统一吞掉, 运维无法区分"全新部署"和"磁盘
        # 损坏". 现在分三段:
        #   1. 不存在 → info: 全新部署, 走默认值;
        #   2. JSONDecodeError → error + 告警: 损坏(磁盘异常 / 人为编辑出错);
        #   3. 其他异常(权限/编码等) → error: 不可读, 走默认.
        if not self._persist_path.exists():
            logger.info(
                "trade_channel: 持久化文件 %s 不存在, 使用默认通道 %s (全新部署/首次启动)",
                self._persist_path,
                self._state.active_channel,
            )
            return
        try:
            raw = self._persist_path.read_text(encoding="utf-8")
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            logger.error(
                "trade_channel: 持久化文件 %s 损坏 (JSON 解析失败: %s), "
                "使用默认通道 %s; 请联系运维人工检查文件内容",
                self._persist_path,
                e,
                self._state.active_channel,
            )
            self._notify_alert_persist_corrupt(str(e))
            return
        except Exception as e:
            logger.error(
                "trade_channel: 读取持久化文件 %s 异常: %s, 使用默认通道 %s",
                self._persist_path,
                e,
                self._state.active_channel,
            )
            return

        try:
            ch = str(data.get("active_channel", "")).strip()
            valid_ids = {c.id for c in _visible_channels()}
            if ch in valid_ids:
                self._state.active_channel = ch
            elif ch and ch not in valid_ids:
                logger.warning(
                    "trade_channel: 持久化通道 %s 不在当前可见枚举（冻结或发行裁剪 XTQUANT_ONLY=%s），回落默认 %s",
                    ch,
                    _xtquant_only(),
                    self._state.active_channel,
                )
            self._state.level1_whole_subscribed = bool(data.get("level1_whole_subscribed", False))
            self._state.last_changed_ts_ms = int(data.get("last_changed_ts_ms", 0))
            self._state.last_changed_by = str(data.get("last_changed_by", ""))
            md = data.get("metadata") or {}
            if isinstance(md, dict):
                self._state.metadata = md
        except Exception as e:
            logger.warning(
                "trade_channel: 持久化文件 %s 内容字段解析异常: %s, 部分字段沿用默认",
                self._persist_path,
                e,
            )

    @staticmethod
    def _notify_alert_persist_corrupt(reason: str) -> None:
        """L-16: 文件损坏触发 alert. alert_notifier 不可用时静默, 不阻断启动.

        P3 修复 (2026-08-16): 原 ``from alert_notifier import notify_alert`` 是
        死 import —— 权威模块在 ``adapters.alert_notifier`` 且导出名是
        ``send_alert``, 该分支此前永远 ImportError 静默返回, 告警从未发出过.
        """
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert
        except ImportError:
            return
        try:
            send_alert(
                title="trade_channel_persist_corrupt",
                message=f"trade_channel.json 损坏, 已回落默认值: {reason}",
                level="error",
                category="trade_channel",
            )
        except Exception as e:
            logger.debug("trade_channel: alert_notifier 通知失败: %s", e)

    def _save_to_disk(self) -> None:
        """写入 JSON 持久化文件. 失败抛异常, 由 caller 决定回滚或忽略.

        旧实现 ``except Exception: logger.warning(...)`` 会导致**内存已更新但
        磁盘旧值**, 重启后通道回退到旧值, 运维无感知 (M-25). 现在改为不吞
        异常 —— caller (``set_active`` / ``mark_level1_whole_subscribed``)
        负责回滚内存状态, 保持内存与磁盘一致.

        Windows 上 os.replace() 可能因杀毒软件/索引器短暂锁定目标文件而
        报 [WinError 5] 拒绝访问（即使持有线程锁），加入指数退避重试。
        """
        self._persist_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "active_channel": self._state.active_channel,
            "level1_whole_subscribed": self._state.level1_whole_subscribed,
            "last_changed_ts_ms": self._state.last_changed_ts_ms,
            "last_changed_by": self._state.last_changed_by,
            "metadata": self._state.metadata,
        }
        tmp = self._persist_path.with_name(
            self._persist_path.name + f".tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
        )
        try:
            tmp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
            )
            max_retries = 5 if sys.platform == "win32" else 1
            for attempt in range(max_retries):
                try:
                    tmp.replace(self._persist_path)
                    break
                except PermissionError:
                    if attempt == max_retries - 1:
                        raise
                    time.sleep(0.01 * (2**attempt))
        finally:
            with contextlib.suppress(OSError):
                tmp.unlink()

    def get_active(self) -> str:
        with self._lock:
            return self._state.active_channel

    def is_level1_whole_subscribed(self) -> bool:
        with self._lock:
            return self._state.level1_whole_subscribed

    def mark_level1_whole_subscribed(self, value: bool) -> None:
        """记录 level1 全推订阅状态. 持久化失败时回滚内存, 不 raise.

        诊断旁路调用 (xtdata_client 启动 / 关闭路径), 不应阻断主链路;
        但仍需保证内存与磁盘一致, 否则重启后状态不可信 (M-25).
        """
        with self._lock:
            prev = self._state.level1_whole_subscribed
            self._state.level1_whole_subscribed = value
            try:
                self._save_to_disk()
            except Exception as e:
                self._state.level1_whole_subscribed = prev
                logger.warning(
                    f"trade_channel: mark_level1_whole_subscribed({value}) 持久化失败, 已回滚 ({e})"
                )

    def snapshot(self) -> dict:
        with self._lock:
            active_id = self._state.active_channel
            available_channels = []
            active_avail = False
            active_reason = ""
            for c in _visible_channels():
                avail, reason = _channel_available(c.id)
                if c.id == active_id:
                    active_avail = avail
                    active_reason = reason
                available_channels.append(
                    {
                        "id": c.id,
                        "label": c.label,
                        "description": c.description,
                        "requires_windows": c.requires_windows,
                        "is_default": c.is_default,
                        "is_available": avail,
                        "unavailable_reason": reason,
                    }
                )
            return {
                "active_channel": active_id,
                "active_is_available": active_avail,
                "active_unavailable_reason": active_reason,
                "level1_whole_subscribed": self._state.level1_whole_subscribed,
                "last_changed_ts_ms": self._state.last_changed_ts_ms,
                "last_changed_by": self._state.last_changed_by,
                "available_channels": available_channels,
            }

    def set_active(self, channel_id: str, operator: str = "") -> dict:
        """切换激活通道. 返回新快照.

        - 非法 id → ``ValueError`` (M-24 之前已有).
        - 当前进程不可用的通道 (例如 Linux 上切 ``xtquant_miniqmt``) →
          ``ValueError`` 含 reason (M-24 新增). 前端可直接展示错误.
        - 持久化失败 → 回滚内存状态, 抛 ``ValueError`` 含 reason (M-25 新增).
          内存与磁盘保持一致, 避免重启后通道悄然回退;
          统一用 ``ValueError`` 是为了让现有 router(routers/trade_channel.py)
          的 ``except ValueError → HTTPException(400)`` 能携带错误明示给前端,
          避免 500 暴露栈.
        """
        valid_ids = {c.id for c in _visible_channels()}
        if channel_id not in valid_ids:
            if channel_id == "huaxin":
                raise ValueError("华鑫柜台通道已冻结，不能切换")
            raise ValueError(f"未知 channel_id: {channel_id!r}")

        available, reason = _channel_available(channel_id)
        if not available:
            raise ValueError(f"通道 {channel_id!r} 不可用: {reason}")

        from my_trader_pkg.common.clock import clock as _clock

        now_ms = int(_clock.wall_ns() / 1_000_000)
        with self._lock:
            prev_channel = self._state.active_channel
            prev_ts = self._state.last_changed_ts_ms
            prev_by = self._state.last_changed_by

            self._state.active_channel = channel_id
            self._state.last_changed_ts_ms = now_ms
            self._state.last_changed_by = operator
            try:
                self._save_to_disk()
            except Exception as e:
                self._state.active_channel = prev_channel
                self._state.last_changed_ts_ms = prev_ts
                self._state.last_changed_by = prev_by
                logger.error(f"trade_channel: 切换到 {channel_id!r} 持久化失败, 已回滚 ({e})")
                raise ValueError(f"通道切换持久化失败: {e}") from e
        snap = self.snapshot()
        logger.info(
            "trade_channel: 已切换到 %s (operator=%s)",
            channel_id,
            operator or "anonymous",
        )
        return snap


def overlay_engine_known_channels(
    snap: dict,
    known_channels: list[str] | tuple[str, ...] | None,
    switchable_channels: list[str] | tuple[str, ...] | None = None,
    routing_capability: dict | None = None,
) -> dict:
    """用 engine ``known_channels`` / ``switchable_channels`` 校正 is_available.

    Web 与 Engine 分进程时本进程没有 venue_router，``_channel_available``
    会把 paper / MiniQMT 判可用；engine 若未装配完整 data/exec，POST 会被
    502 拒切。GET 对账拿到 engine 已注册通道后，把未注册或不可切通道标
    为不可用，避免「看着能切、一点就失败」。

    ``switchable_channels`` 与 ``switch_to`` 预检同口径（data+exec 双齐全）。
    旧引擎不传该字段（``None``）时回退到 ``known_channels``（兼容）；
    显式空列表表示全员不可切，必须按不可用处理，不得回退。

    ``known_channels`` 同样区分「未提供」与「显式空」：只有 ``None`` 才表示
    引擎未提供信息（保留本进程 import 检查结果）；``[]`` 表示引擎没有注册
    任何通道，是比本地判断更强的结论，此时所有可见通道与 active 一律不可用
    （本进程已判不可用的行保留原有、更精确的原因），reason 明确「engine 未
    注册任何通道」。旧实现把两者都当「无信息」早退，导致引擎零注册时 UI
    仍显示可切、点击必被 502 拒切（2026-11-16）。

    例外（``restart_only``）：此时 ``switchable_channels`` 恒为空，原因是
    **引擎级**没有动态 routing backend，不是某个通道缺 client。该状态下只按
    ``known_channels`` 判「本进程是否装配」，可达性由 ``switch_available`` /
    ``restart_hint`` 表达，避免把正在跑的激活通道标成「不可用」(2026-11-15)。
    """
    capability = routing_capability if isinstance(routing_capability, dict) else None
    restart_only = bool(capability.get("restart_only")) if capability is not None else False
    if capability is not None:
        # Capability 是跨进程状态的唯一动作模式来源；保留原始结构供前端和
        # 诊断页机器消费，同时在旧字段上投影不可切换状态。
        snap["venue_routing_capability"] = dict(capability)
        snap["routing_capability"] = dict(capability)
        if restart_only:
            from my_trader_pkg.execution.venue_router import restart_hint_for_channel

            reason = str(capability.get("reason") or "公开动态 venue routing backend 不可用")
            snap["restart_only"] = True
            snap["runtime_switch_available"] = False
            snap["switch_available"] = False
            snap["restart_reason"] = reason
            active = snap.get("active_channel")
            snap["active_switch_available"] = False
            for channel in snap.get("available_channels") or []:
                if not isinstance(channel, dict):
                    continue
                cid = str(channel.get("id") or "")
                # 2026-11-15 修正：restart_only 说明的是「不能运行时切过去」，
                # 不等于「该通道不可用」。旧实现把 is_available 一并置 False 并
                # 覆盖 unavailable_reason，导致正在跑的通道也被贴「不可用」，
                # 且同一段长文案在每行重复。现在只标「需重启切换」，可用性
                # 仍由本进程注册情况如实回答（is_available 不动）。
                channel["restart_only"] = True
                channel["restart_reason"] = reason
                channel["switch_available"] = False
                channel["restart_required"] = True
                if cid and cid != active:
                    # 激活通道就是当前在跑的那条，不需要"切过去"的重启提示。
                    channel["restart_hint"] = restart_hint_for_channel(cid)

    if known_channels is None:
        # 引擎未提供信息（旧引擎 / 非 engine 路径）：保持本进程可用性判断。
        return snap
    if not known_channels:
        # 显式空集合 = 引擎没有任何已注册通道。这是强结论，不能与 None 一起
        # 当「无信息」早退；否则 UI 仍按 import 检查显示可切，POST 必被 502。
        reason = "engine 未注册任何通道（无法运行时切入）"
        snap["engine_known_channels"] = []
        if switchable_channels is not None:
            snap["engine_switchable_channels"] = []
        for channel in snap.get("available_channels") or []:
            if not isinstance(channel, dict):
                continue
            if not channel.get("is_available"):
                # 本进程已判不可用（平台不支持 / import 失败）：那里的原因比
                # 「引擎零注册」更精确、更可行动，不得被本结论覆盖；只翻转仍
                # 显示可用的那几行（与非空分支同构，见下方 ``if not ch.get(...)``）。
                continue
            channel["is_available"] = False
            channel["unavailable_reason"] = reason
        if snap.get("active_is_available"):
            snap["active_is_available"] = False
            snap["active_unavailable_reason"] = reason
        return snap
    known = {str(x) for x in known_channels if x}
    if not known:
        # 非空容器但过滤后无有效 id（畸形回执，如 ["", None]）：沿用旧行为，
        # 不把损坏载荷当成「引擎零通道」；None 分支已覆盖真正的「未提供」。
        return snap
    snap["engine_known_channels"] = sorted(known)
    if switchable_channels is None:
        switchable = known
    else:
        switchable = {str(x) for x in switchable_channels if x}
        snap["engine_switchable_channels"] = sorted(switchable)
    for ch in snap.get("available_channels") or []:
        cid = str(ch.get("id") or "")
        if not cid or not ch.get("is_available"):
            continue
        if cid not in known:
            ch["is_available"] = False
            ch["unavailable_reason"] = "engine 未注册该通道 client（无法运行时切入）"
        elif restart_only and not switchable:
            # 引擎级 ``switchable_channels`` 为空（rc8 无动态 routing backend）
            # 是**全局**结论，不代表单通道不可用：已由 ``switch_available=False``
            # + ``restart_hint`` 表达。但列表非空时仍要按通道过滤——否则「只有
            # 行情 client、缺 exec」的单边通道会被当成可用（2026-11-15 审计 P3）。
            continue
        elif cid not in switchable:
            ch["is_available"] = False
            if cid == "xtquant_miniqmt":
                ch["unavailable_reason"] = (
                    "当前引擎未装配 大QMT 交易客户端（纸交易/仿真模式不会注册真实下单通道），"
                    "无法运行时切入；请以 大QMT 交易 + MiniQMT 行情 模式重启引擎后再切换"
                )
            else:
                ch["unavailable_reason"] = (
                    "engine 未装配该通道完整 data/exec 路由（无法运行时切入）"
                )
        else:
            continue
        if cid == snap.get("active_channel"):
            snap["active_is_available"] = False
            snap["active_unavailable_reason"] = ch["unavailable_reason"]
    return snap


def get_manager() -> TradeChannelManager:
    return TradeChannelManager()
