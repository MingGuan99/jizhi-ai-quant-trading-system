"""审计事件流分析器

实时 tail JSONL 审计日志，应用规则引擎检测异常模式：
- CancelRateRule：多窗口撤单率检测
- OrderFrequencyEwmaRule：下单频率 EWMA 突变检测

触发告警时写入 anomaly_log_dir/audit_anomaly.jsonl。

事件名契约（AUD-02, 2026-10-01）：规则匹配**生产事件名**（xttrader_submit /
xttrader_callback 实写形态）——``ORDER_SUBMITTED`` / ``ORDER_CANCELLED`` /
``ORDER_PART_CANCELLED``；旧 ``ORDER_SUBMIT``/``CANCEL_SUBMIT`` 与生产事件流
零交集（整层空转），已废弃。
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Callable
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.audit_stream_analyzer")

#: AUD-02: 与生产事件流对齐的 ORDER 事件名（写侧 xttrader_submit.py:599 /
#: xttrader_callback.py:746,795）。规则入参域不含这些键 ⇒ 恒空转的死规则。
ORDER_SUBMIT_EVENTS: frozenset[str] = frozenset({"ORDER_SUBMITTED"})
ORDER_CANCEL_EVENTS: frozenset[str] = frozenset({"ORDER_CANCELLED", "ORDER_PART_CANCELLED"})
ORDER_RULE_EVENTS: frozenset[str] = ORDER_SUBMIT_EVENTS | ORDER_CANCEL_EVENTS

# ── 规则基类 ─────────────────────────────────────────────────────────────────


class BaseRule:
    """规则基类。"""

    def on_event(self, event: dict) -> list[dict]:
        """处理单个事件，返回告警列表。"""
        raise NotImplementedError


# ── 撤单率规则 ───────────────────────────────────────────────────────────────


class CancelRateRule(BaseRule):
    """多窗口撤单率检测规则。

    维护 10s / 60s / 5min 三个滑动窗口，
    当 cancel_rate = cancel / (submit + cancel) 超过阈值时触发告警。
    """

    WINDOWS: list[tuple[str, float]] = [
        ("10s", 10.0),
        ("60s", 60.0),
        ("5min", 300.0),
    ]

    def __init__(self, config: dict) -> None:
        self._thresholds: dict[str, float] = {
            "10s": config.get("cancel_rate_threshold_10s", 0.9),
            "60s": config.get("cancel_rate_threshold_60s", 0.8),
            "5min": config.get("cancel_rate_threshold_5min", 0.7),
        }
        # 每个窗口维护 (ts_ns, event_type) 的 deque
        self._events: dict[str, deque] = {
            "10s": deque(),
            "60s": deque(),
            "5min": deque(),
        }

    def on_event(self, event: dict) -> list[dict]:
        """处理事件，返回告警列表。"""
        if event.get("category") != "ORDER":
            return []

        event_type = event.get("event")
        if event_type not in ORDER_RULE_EVENTS:
            return []

        ts_ns = event.get("ts_ns", time.time_ns())

        # 向每个窗口添加事件
        for window_name, _ in self.WINDOWS:
            self._events[window_name].append((ts_ns, event_type))

        # 清理过期事件并计算撤单率
        alerts: list[dict] = []
        for window_name, window_seconds in self.WINDOWS:
            window_ns = int(window_seconds * 1_000_000_000)
            cutoff = ts_ns - window_ns
            dq = self._events[window_name]

            # 清理过期
            while dq and dq[0][0] < cutoff:
                dq.popleft()

            # 计算撤单率（AUD-02: 按生产事件名计数）
            submit_count = sum(1 for _, et in dq if et in ORDER_SUBMIT_EVENTS)
            cancel_count = sum(1 for _, et in dq if et in ORDER_CANCEL_EVENTS)
            total = submit_count + cancel_count

            if total == 0:
                continue

            cancel_rate = cancel_count / total
            threshold = self._thresholds[window_name]

            if cancel_rate > threshold:
                alerts.append(
                    {
                        "rule": "cancel_rate",
                        "window": window_name,
                        "cancel_rate": cancel_rate,
                        "threshold": threshold,
                        "cancel_count": cancel_count,
                        "submit_count": submit_count,
                        "ts_ns": ts_ns,
                    }
                )

        return alerts


# ── 下单频率 EWMA 规则 ───────────────────────────────────────────────────────


class OrderFrequencyEwmaRule(BaseRule):
    """下单频率 EWMA 突变检测规则。

    按**分组键**维护下单时间间隔的 EWMA；当实际间隔 dt < ewma / multiplier
    时触发突变告警。

    分组键（IND-04, 2026-10-01）= ``payload.strategy_id`` → ``payload.inst`` →
    ``"unknown"`` 优先序：生产 ORDER_SUBMITTED 不写 strategy_id，只按 strategy_id
    分组会让全市场塌进一个桶（跨标的交错使 dt 偏小 ⇒ 误报 + 互相掩盖）。
    告警字段名沿用 ``strategy_id``（既有消费方/钉子契约），其值是**实际分组键**。
    """

    def __init__(self, config: dict) -> None:
        self._alpha: float = config.get("freq_ewma_alpha", 0.1)
        self._multiplier: float = config.get("freq_multiplier", 3.0)
        # per-strategy 状态: {strategy_id: {"last_ts_ns": int, "ewma": float}}
        self._state: dict[str, dict[str, Any]] = {}

    def on_event(self, event: dict) -> list[dict]:
        """处理事件，返回告警列表。"""
        if event.get("category") != "ORDER":
            return []
        if event.get("event") not in ORDER_SUBMIT_EVENTS:
            return []

        payload = event.get("payload", {})
        # IND-04 (独立审计 #6874): 生产 ORDER_SUBMITTED 的 payload
        # （xttrader_submit.py:599）只有 coid/inst/side/qty/price/otype/venue ——
        # 全仓 ``get_dyn_audit_emitter().emit(`` 调用点**零个**写 strategy_id。
        # 只读 strategy_id ⇒ 所有标的的提交流塌进单一 "unknown" 桶：
        # ① docstring 承诺的「按 strategy_id 分组」是死契约；
        # ② 多标的交错到达使 dt 系统性偏小 ⇒ 既误报「频率突变」又互相掩盖；
        # ③ 告警里 strategy_id="unknown" 无法归因。
        # 与 AUD-02（事件名与生产零交集 ⇒ 整层空转）同根因、同文件，属其漏网维度。
        # 分组键优先序：strategy_id（若将来生产者补写）→ inst（生产真写键）→ unknown。
        strategy_id = payload.get("strategy_id") or payload.get("inst") or "unknown"
        ts_ns = event.get("ts_ns", time.time_ns())

        if strategy_id not in self._state:
            # 首次出现，初始化状态
            self._state[strategy_id] = {
                "last_ts_ns": ts_ns,
                "ewma": None,
            }
            return []

        state = self._state[strategy_id]
        last_ts_ns = state["last_ts_ns"]
        dt = (ts_ns - last_ts_ns) / 1_000_000_000  # 转换为秒

        # 更新状态
        state["last_ts_ns"] = ts_ns

        if state["ewma"] is None:
            # 第二次事件，初始化 EWMA
            state["ewma"] = dt
            return []

        ewma = state["ewma"]

        # 检测突变：dt < ewma / multiplier
        alerts: list[dict] = []
        if dt < ewma / self._multiplier:
            alerts.append(
                {
                    "rule": "order_freq_ewma",
                    "strategy_id": strategy_id,
                    "dt_seconds": dt,
                    "ewma_seconds": ewma,
                    "multiplier": self._multiplier,
                    "ts_ns": ts_ns,
                }
            )

        # 更新 EWMA（无论是否告警都更新）
        state["ewma"] = self._alpha * dt + (1 - self._alpha) * ewma

        return alerts


# ── 流分析器 ─────────────────────────────────────────────────────────────────


class AuditStreamAnalyzer:
    """审计事件流分析器。

    以 daemon 线程 tail JSONL 文件，将事件分发给规则引擎，
    触发告警时写入 anomaly 日志。
    """

    def __init__(
        self,
        jsonl_path: Path,
        config: dict | None = None,
        anomaly_log_dir: Path | None = None,
        on_alert: Callable[[dict], None] | None = None,
    ) -> None:
        self._jsonl_path = Path(jsonl_path)
        self._config = config or {}
        self._anomaly_log_dir = Path(anomaly_log_dir) if anomaly_log_dir else None
        # R6-03：可选告警回调——把检测到的异常实时推给告警链（alert_notifier/dyn_audit），
        # 而不仅落 anomaly 文件。None 时行为与旧版完全一致（仅写文件），零回归。
        self._on_alert = on_alert

        # 初始化规则
        self._rules: list[BaseRule] = [
            CancelRateRule(self._config),
            OrderFrequencyEwmaRule(self._config),
        ]

        # 线程控制
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._events_processed: int = 0
        # O-3（AUD 批一）: 规则引擎异常计数——规则挂掉零可见性的观测面缺口
        self._rule_failures: int = 0
        self._lock = threading.Lock()

    @property
    def is_running(self) -> bool:
        """是否正在运行。"""
        return self._thread is not None and self._thread.is_alive()

    @property
    def events_processed(self) -> int:
        """已处理事件数。"""
        with self._lock:
            return self._events_processed

    @property
    def rule_failures(self) -> int:
        """规则引擎异常计数（O-3: 规则挂掉须可观测，不再静默 continue）。"""
        with self._lock:
            return self._rule_failures

    def start(self) -> None:
        """启动 daemon tail 线程。"""
        if self.is_running:
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._tail_loop, daemon=True, name="audit-stream-analyzer"
        )
        self._thread.start()

    def stop(self) -> None:
        """停止 tail 线程。"""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def _tail_loop(self) -> None:
        """tail 主循环（AUD-01 rotation-aware、零长持句柄）。

        AUD-01（P1）: 旧实现单次 ``open`` 后**长持句柄**——Windows 上写方
        rotation 的 ``os.replace`` 直接 WinError 32（审计文件回到无界增长，
        LOGS-R1 实测 652MB 形态回归）；POSIX 上 rename 成功后旧 fd 永久失明。
        根治：**按需 open-read-close 轮询 + 代际检测**（(st_dev, st_ino) 变化
        或 size 回缩 ⇒ 新代从头读）——任何时刻都不持有跨轮句柄，rename 不再被
        读方阻塞。O-1: 半行缓冲——未凑齐 ``\\n`` 的残包留到下一轮再拼。
        """
        # 1. 等待文件存在
        while not self._jsonl_path.exists():
            if self._stop_event.is_set():
                return
            time.sleep(0.1)

        offset = 0
        gen: tuple[int, int] | None = None
        buf = b""
        first = True
        # 2. 轮询循环（无长持句柄）
        while not self._stop_event.is_set():
            try:
                st = self._jsonl_path.stat()
            except OSError:
                time.sleep(0.05)
                continue
            ident = (st.st_dev, st.st_ino)
            if gen is None or ident != gen or st.st_size < offset:
                # 首代 / 轮转（rename+新建 ⇒ ino 变）/ 截断（size 回缩）：
                # 新代从头读；首代从末尾起（只跟踪新事件, 与旧行为一致）。
                gen = ident
                buf = b""
                offset = st.st_size if first else 0
                first = False
            if st.st_size <= offset:
                time.sleep(0.05)
                continue
            # 3. 按需读取本代增量（open→read→close，窗口毫秒级）
            try:
                with open(self._jsonl_path, "rb") as f:
                    f.seek(offset)
                    chunk = f.read()
            except OSError:
                time.sleep(0.05)
                continue
            if not chunk:
                time.sleep(0.05)
                continue
            offset += len(chunk)
            buf += chunk
            # 4. 逐完整行消费（半行留缓冲）
            while b"\n" in buf:
                line_bytes, buf = buf.split(b"\n", 1)
                line = line_bytes.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except (json.JSONDecodeError, ValueError):
                    logger.debug("audit: 行 JSON 解析失败跳过: %r", line[:120], exc_info=True)
                    continue
                self._process_event(event)
                with self._lock:
                    self._events_processed += 1

    def _process_event(self, event: dict) -> None:
        """将事件分发给所有规则，收集告警并写入 anomaly 日志。"""
        all_alerts: list[dict] = []
        for rule in self._rules:
            try:
                alerts = rule.on_event(event)
                all_alerts.extend(alerts)
            except Exception:
                # O-3: 不再静默吞——计数留痕（规则引擎挂掉必须可观测）
                with self._lock:
                    self._rule_failures += 1
                logger.debug("规则 %s 处理事件失败", type(rule).__name__, exc_info=True)

        # 写入 anomaly 日志
        if all_alerts and self._anomaly_log_dir:
            self._write_anomalies(all_alerts, event)

        # R6-03：实时推给告警链（回调失败不得掀翻 tail 线程）
        if all_alerts and self._on_alert is not None:
            for alert in all_alerts:
                try:
                    self._on_alert(alert)
                except Exception:  # 告警回调失败不得掀翻 tail 线程（BLE001 已在 ruff ignore 列表）
                    logger.debug("on_alert 回调失败 (non-fatal)", exc_info=True)

    def _write_anomalies(self, alerts: list[dict], source_event: dict) -> None:
        """将告警写入 anomaly JSONL 文件。"""
        log_dir = self._anomaly_log_dir
        if log_dir is None:
            return
        log_dir.mkdir(parents=True, exist_ok=True)
        anomaly_file = log_dir / "audit_anomaly.jsonl"

        for alert in alerts:
            record = {
                "category": "ALERT",
                "event": "ANOMALY_DETECTED",
                "alert": alert,
                "ts_ns": source_event.get("ts_ns", time.time_ns()),
            }
            try:
                with open(anomaly_file, "a", encoding="utf-8") as f:
                    f.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
            except OSError:
                logger.debug("audit: 异常写入失败跳过: %r", anomaly_file, exc_info=True)
                continue
