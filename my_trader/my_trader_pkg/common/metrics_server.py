"""Engine 进程内嵌的 Prometheus metrics 端点.

设计目标
--------
- **不依赖 prometheus_client**（华鑫托管机房可能禁装新包）；用 stdlib http.server
  输出 Prometheus text exposition format.如果 ``prometheus_client`` 已安装，则
  优先用它（更标准的 helpers）.
- 使用 ``ThreadingHTTPServer`` 替代 ``HTTPServer``，支持并发处理多个抓取请求.
- **Engine 进程独立暴露**，不经 IPC、不经 Web —— Web/Engine 任一挂掉时另一边
  仍能被 Prometheus 抓到指标.
- **零阻塞**：HTTP 端点跑在独立 daemon 线程；交易热路径只做无锁原子计数.

绑定
----
环境变量（见 docs/ENVIRONMENT.md）::

    MT_METRICS_BIND   默认 "127.0.0.1"
    MT_METRICS_PORT   默认 9100
    MT_METRICS_TOKEN  可选 Bearer token（/metrics 鉴权）

抓取
----
::

    curl http://127.0.0.1:9100/metrics

如果端口被占用或绑定失败，metrics server 会记录 warning 但**不会抛出**，
不影响交易主链路启动.
"""

from __future__ import annotations

import logging
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .clock import clock
from my_trader_pkg.env_utils import _os_env_raw, env_int, env_str

logger = logging.getLogger(__name__)


_DEFAULT_BIND = "127.0.0.1"
_DEFAULT_PORT = 9100
_MIN_PORT = 0
_MAX_PORT = 65535


def _escape_label_value(v: str) -> str:
    """按 Prometheus exposition format 规范转义标签值.

    - 反斜杠 → \\\\
    - 双引号 → \\"
    - 换行  → \\n

    若不转义，``event_type='cmd"x'`` 会输出 ``event_type="cmd"x"``，
    抓取器会从第二个 ``"`` 截断 → 解析错误.
    虽然当前所有 label 来自常量，加这层兜底是廉价的防御.
    """
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


class _Counter:
    """单调计数器，线程安全."""

    __slots__ = ("_created", "_lock", "_values", "help", "labels", "name")

    def __init__(self, name: str, help_: str, labels: tuple[str, ...] = ()):
        self.name = name
        self.help = help_
        self.labels = labels
        self._values: dict[tuple[str, ...], int] = {}
        # M-43 fix: 记录每个 label 组合的创建时间戳（OpenMetrics _created）
        self._created: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def inc(self, *label_values: str, by: int = 1) -> None:
        if len(label_values) != len(self.labels):
            logger.warning(
                f"Counter {self.name}: label count mismatch, expected {len(self.labels)} got {len(label_values)}"
            )
            return
        key = label_values
        with self._lock:
            if key not in self._values:
                self._created[key] = time.time()
            self._values[key] = self._values.get(key, 0) + by

    def set_total(self, total: int, *label_values: str) -> None:
        """镜像外部单调计数器：仅当 total > 当前值时按差值 inc.

        用于把 Rust 侧 AtomicU64 统计搬到 Prometheus Counter 语义.
        """
        if len(label_values) != len(self.labels):
            logger.warning(
                f"Counter {self.name}: label count mismatch, expected {len(self.labels)} got {len(label_values)}"
            )
            return
        key = label_values
        with self._lock:
            current = self._values.get(key, 0)
            if total > current:
                if key not in self._values:
                    self._created[key] = time.time()
                self._values[key] = total

    def render(self) -> str:
        # M-43 复审(2026-06-11):本端点声明 Content-Type text/plain; version=0.0.4
        # (classic Prometheus 文本格式),`_created` 是 OpenMetrics 专属语义 ——
        # 在 0.0.4 输出会被 Prometheus 当独立 untyped 序列摄入(序列数近似翻倍的
        # 纯噪声),且 `xxx_total_created` 命名也不合 OpenMetrics 规范(应去 _total)。
        # 故不输出 _created 行;创建时间戳仍在 self._created 跟踪,待真正提供
        # OpenMetrics 端点(协商 content-type + family 分组 + # EOF)时再输出。
        out = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} counter"]
        with self._lock:
            snapshot = dict(self._values)
        if not snapshot:
            return "\n".join(out)
        for key, val in snapshot.items():
            if self.labels:
                tags = ",".join(
                    f'{k}="{_escape_label_value(v)}"'
                    for k, v in zip(self.labels, key, strict=False)
                )
                out.append(f"{self.name}{{{tags}}} {val}")
            else:
                out.append(f"{self.name} {val}")
        return "\n".join(out)


class _Gauge:
    """单值/带标签 gauge，线程安全."""

    __slots__ = ("_lock", "_values", "help", "labels", "name")

    def __init__(self, name: str, help_: str, labels: tuple[str, ...] = ()):
        self.name = name
        self.help = help_
        self.labels = labels
        self._values: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def set(self, value: float, *label_values: str) -> None:
        if len(label_values) != len(self.labels):
            logger.warning(
                f"Gauge {self.name}: label count mismatch, expected {len(self.labels)} got {len(label_values)}"
            )
            return
        with self._lock:
            self._values[label_values] = float(value)

    def render(self) -> str:
        out = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} gauge"]
        with self._lock:
            snapshot = dict(self._values)
        if not snapshot:
            out.append(f"{self.name} 0")
            return "\n".join(out)
        for key, val in snapshot.items():
            if self.labels:
                tags = ",".join(
                    f'{k}="{_escape_label_value(v)}"'
                    for k, v in zip(self.labels, key, strict=False)
                )
                out.append(f"{self.name}{{{tags}}} {val}")
            else:
                out.append(f"{self.name} {val}")
        return "\n".join(out)


class _Histogram:
    """带标签直方图，线程安全.

    输出 Prometheus text exposition format::

        # HELP name ...
        # TYPE name histogram
        name_bucket{labels,le="B1"}  N
        ...
        name_bucket{labels,le="+Inf"} N
        name_count{labels}  N
        name_sum{labels}    SUM

    所有桶是累积计数（Prometheus 标准语义）.
    """

    __slots__ = ("_counts", "_lock", "_sums", "_values", "buckets", "help", "labels", "name")

    def __init__(
        self,
        name: str,
        help_: str,
        labels: tuple[str, ...] = (),
        buckets: tuple[float, ...] = (1.0, 5.0, 10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0),
    ):
        self.name = name
        self.help = help_
        self.labels = labels
        self.buckets = tuple(sorted(buckets))
        self._values: dict[tuple[str, ...], list[int]] = {}
        self._sums: dict[tuple[str, ...], float] = {}
        self._counts: dict[tuple[str, ...], int] = {}
        self._lock = threading.Lock()

    def observe(self, value: float, *label_values: str) -> None:
        if len(label_values) != len(self.labels):
            logger.warning(
                f"Histogram {self.name}: label count mismatch, expected {len(self.labels)} got {len(label_values)}"
            )
            return
        key = label_values
        with self._lock:
            buckets = self._values.setdefault(key, [0] * len(self.buckets))
            for i, b in enumerate(self.buckets):
                if value <= b:
                    buckets[i] += 1
            self._counts[key] = self._counts.get(key, 0) + 1
            self._sums[key] = self._sums.get(key, 0.0) + value

    def render(self) -> str:
        out = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} histogram"]
        with self._lock:
            keys = list(self._values.keys())
        if not keys:
            return "\n".join(out)
        for key in keys:
            with self._lock:
                buckets = list(self._values.get(key, [0] * len(self.buckets)))
                count = self._counts.get(key, 0)
                total = self._sums.get(key, 0.0)
            tags = ",".join(
                f'{k}="{_escape_label_value(v)}"' for k, v in zip(self.labels, key, strict=False)
            )
            tags_with_comma = (tags + ",") if tags else ""
            # observe() 已对所有 value <= bucket 的桶都自增，buckets[i] 即累计计数.
            # 这里直接输出，不能再做一次 prefix-sum，否则会产生平方级偏差.
            for i, b in enumerate(self.buckets):
                le = "Inf" if b == float("inf") else str(b)
                out.append(f'{self.name}_bucket{{{tags_with_comma}le="{le}"}} {buckets[i]}')
            # MEDIUM-005 修复: 添加 Prometheus 标准要求的 +Inf bucket
            out.append(f'{self.name}_bucket{{{tags_with_comma}le="+Inf"}} {count}')
            out.append(f"{self.name}_count{{{tags}}} {count}")
            out.append(f"{self.name}_sum{{{tags}}} {total}")
        return "\n".join(out)


class MetricsRegistry:
    """全局指标注册表（Engine 进程一份）.

    指标命名约定
    ------------
    - ``hx_huaxin_*`` — 华鑫适配器级指标
    - ``hx_ipc_*`` — IPC 通道级指标
    - ``hx_engine_*`` — Engine 进程级指标
    - ``hx_circuit_breaker_*`` — 熔断器级指标

    覆盖项目规则 7.3 要求的全部最小指标集.
    """

    def __init__(self) -> None:
        self.engine_uptime_seconds = _Gauge("hx_engine_uptime_seconds", "Engine 进程已启动秒数")
        self.engine_started_at_seconds = _Gauge(
            "hx_engine_started_at_seconds", "Engine 启动时间（unix 秒）"
        )
        self.ipc_events_published_total = _Counter(
            "hx_ipc_events_published_total",
            "通过 IPC 推送的事件总数",
            labels=("event_type",),
        )
        self.ipc_event_clients = _Gauge("hx_ipc_event_clients", "当前事件通道连接数")
        # 峰值负载审计 PL-6 (2026-09-28): SPEC §5.2 必采信号的引擎侧 gauge ——
        # loop lag / 事件入站漏斗深度与最老年龄 / 每客户端队列帧数与最老帧年龄。
        self.engine_loop_lag_ms = _Gauge(
            "hx_engine_loop_lag_ms",
            "引擎事件循环滞后（1s 心跳实际超时毫秒；行情/回调/命令同步段阻塞的总和）",
        )
        self.ipc_event_funnel_pending = _Gauge(
            "hx_ipc_event_funnel_pending",
            "IPC 事件入站合并漏斗当前积压条数（PL-2 单闭包漏斗）",
        )
        self.ipc_event_funnel_oldest_age_ms = _Gauge(
            "hx_ipc_event_funnel_oldest_age_ms",
            "IPC 事件入站漏斗最老条目年龄（毫秒；0=空）",
        )
        self.ipc_event_client_queue_frames = _Gauge(
            "hx_ipc_event_client_queue_frames",
            "所有事件客户端队列帧数合计（满 512/客户端 触发 drop-oldest）",
        )
        self.ipc_event_client_queue_oldest_age_ms = _Gauge(
            "hx_ipc_event_client_queue_oldest_age_ms",
            "事件客户端队列最老帧年龄（毫秒，跨队列取最大；0=全空）",
        )
        self.sqlite_slow_execute_total = _Counter(
            "hx_sqlite_slow_execute_total",
            "SQLite 慢执行累计（执行耗时 >50ms，按 op=execute/executemany/commit 分桶；"
            "锁等待/busy 重试的可观测代理）",
            labels=("op",),
        )
        self.sqlite_slow_execute_max_ms = _Gauge(
            "hx_sqlite_slow_execute_max_ms",
            "SQLite 最慢单次执行毫秒（窗口内最大，含锁等待形态）",
        )
        self.ipc_command_handled_total = _Counter(
            "hx_ipc_command_handled_total",
            "已处理的命令数（按结果分桶）",
            labels=("cmd_type", "result"),  # result=success|error|timeout
        )
        self.huaxin_quotes_received_total = _Counter(
            "hx_huaxin_quotes_received_total", "华鑫 SDK 推送的行情 tick 数"
        )
        self.huaxin_connected = _Gauge(
            "hx_huaxin_connected", "华鑫前置机连接状态（1=已连接 0=断开）"
        )
        self.strategies_running = _Gauge("hx_strategies_running", "当前 RUNNING 状态的策略数")

        # === 项目规则 7.3 最小指标集 ===

        # 行情入队延迟 Histogram
        self.huaxin_quote_ingress_ns = _Histogram(
            "hx_huaxin_quote_ingress_ns",
            "回调入队纳秒耗时",
            labels=("exchange",),
            buckets=(1000, 5000, 10000, 50000, 100000, 500000, 1000000),
        )

        # 下单到回报 RTT Histogram
        self.huaxin_order_rtt_ms = _Histogram(
            "hx_huaxin_order_rtt_ms",
            "下单到回报 RTT（毫秒）",
            labels=("status",),
            buckets=(1, 5, 10, 50, 100, 500, 1000, 5000),
        )

        # 重连次数 Counter
        self.huaxin_reconnect_total = _Counter(
            "hx_huaxin_reconnect_total",
            "华鑫适配器重连总次数",
            labels=("reason",),
        )

        # 熔断器状态 Gauge
        self.circuit_breaker_state = _Gauge(
            "hx_circuit_breaker_state",
            "熔断器状态（0=CLOSED/1=HALF_OPEN/2=OPEN）",
            labels=("name",),
        )

        # IPC 事件丢弃 Counter
        self.ipc_event_drop_total = _Counter(
            "hx_ipc_event_drop_total",
            "因 per-client queue 满被丢弃的事件",
            labels=("topic",),
        )
        # IPC 事件 ACK 延迟 Gauge：Engine 发布 seq 与 Web 确认 seq 之差
        self.ipc_event_ack_lag = _Gauge(
            "hx_ipc_event_ack_lag",
            "事件通道 ACK 延迟（未确认的事件数）",
            labels=("event_type",),
        )
        # IPC EventJournal 状态
        self.ipc_event_journal_segments = _Gauge(
            "hx_ipc_event_journal_segments",
            "EventJournal 当前分片数",
        )
        self.ipc_event_journal_size_bytes = _Gauge(
            "hx_ipc_event_journal_size_bytes",
            "EventJournal 当前活跃分片字节数",
        )
        # IPC 客户端 ACK 超时断开计数
        self.ipc_client_ack_timeout_total = _Counter(
            "hx_ipc_client_ack_timeout_total",
            "因 ACK 超时被断开的 Web 客户端数",
        )
        # 命令 ack 写入超时（对端假死不读 socket，drain 超过 event_drain_timeout）
        self.ipc_ack_write_timeout_total = _Counter(
            "hx_ipc_ack_write_timeout_total",
            "命令 ack 写入超时（判定对端假死）计数",
        )
        # 命令 ack 编码失败（payload 含非 JSON 值，回退为错误 ack）计数
        self.ipc_ack_encode_failed_total = _Counter(
            "hx_ipc_ack_encode_failed_total",
            "命令 ack 编码失败（回退错误 ack）计数",
        )
        self.ipc_l2_restricted_discarded_total = _Counter(
            "hx_ipc_l2_restricted_discarded_total",
            "L2 原始数据因监管合规被丢弃的次数（quote_tick/trade_tick/order_queue）",
            labels=("event_type",),
        )
        self.ipc_quote_filtered_discarded_total = _Counter(
            "hx_ipc_quote_filtered_discarded_total",
            "聚合行情因前端未关注而被丢弃的次数（quote_snapshot/kline_1m）",
            labels=("event_type",),
        )

        # 背压控制丢弃 Counter
        self.huaxin_quotes_dropped_total = _Counter(
            "hx_huaxin_quotes_dropped_total",
            "背压控制导致的数据丢弃总数",
        )

        # ── M-03 (audit_miniqmt_findings): xtdata 适配器可观测性 ──
        # 对比 huaxin 完整 perf_stats, xtdata 修前 0 个指标暴露; 加 4 个
        # 基础 Counter 让运维能从 /metrics 看到行情链路健康度.
        self.xtdata_tick_total = _Counter(
            "hx_xtdata_tick_total",
            "xtdata 单条 tick 处理总数 (含过滤 / 成功两类)",
        )
        self.xtdata_whole_callback_total = _Counter(
            "hx_xtdata_whole_callback_total",
            "xtdata 全推 (subscribe_whole_quote) 回调入口总次数",
        )
        # R10-A-1 (2026-09-23 第十轮复核): 行情断流窗口计数 —— 断线重连后按
        # 「上次最后 tick → 重连重订」算出的窗口数（超过阈值才计数）。此前断流
        # 窗口既无回补也无事件，bar 驱动策略静默跳过信号而无人知晓。
        # 漏注册 = _inc_metric_safe 静默 no-op = 断流窗口在 Prometheus 恒缺失
        # （R3-D2 钉子拦住）。
        self.xtdata_data_gap_total = _Counter(
            "hx_xtdata_data_gap_total",
            "xtdata 行情断流窗口数（重连后窗口时长 >= XTQUANT_DATA_GAP_MIN_SEC）",
        )
        # 行情→指令 e2e 延迟直方图 (2026-09-08): producer 在
        # xttrader_submit.submit_order_impl 全部闸门通过、order_stock RPC
        # 发送前 observe(发送时刻 - 该标的最近一条成功转换 tick 的交易所
        # ts_event)。市价/限价单与列表通道 (逐腿复用) 全覆盖; 本地拒单路径
        # 不采样; 该标的尚无成功 tick 不采样。值含策略决策计算 —— 系统机械
        # 管道毫秒级, 大桶即策略自算时间。漏注册 = 打点静默 no-op。
        self.quote_to_order_latency_ms = _Histogram(
            "hx_quote_to_order_latency_ms",
            "行情交易所时间(ts_event)→下单指令发出(发送时刻)延迟（ms）",
            buckets=(1, 2, 5, 10, 20, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 120000),
        )
        # 全推白名单提前过滤计数 (2026-09-05 #4671 白名单治活锁带入; 生产引用在
        # xtdata_client.py 白名单 miss 分支)。漏注册 = _inc_metric_safe 静默
        # no-op = 过滤量在 Prometheus 恒缺失 (R3-D2 钉子拦住)。
        self.xtdata_whole_filtered_total = _Counter(
            "hx_xtdata_whole_filtered_total",
            "xtdata 全推白名单提前过滤掉的 tick 数（#4671 白名单 miss 分支）",
        )
        # 全推回放旧帧丢弃计数 (2026-09-09 回放过滤): 订阅/重连瞬间 SDK 回放
        # 8-9 分钟全市场逐笔积压 (百万级, 盘中实测), 会话水位线之前的旧帧
        # 批级快丢 + 逐帧兜底合计丢弃 tick 数。漏注册 = _inc_metric_safe
        # 静默 no-op (R3-D2 钉子拦住)。
        self.xtdata_whole_replay_dropped_total = _Counter(
            "hx_xtdata_whole_replay_dropped_total",
            "xtdata 全推回放旧帧丢弃 tick 数（会话水位线过滤）",
        )
        # 全推行情干旱告警计数 (2026-09-23 阶段 1 全推供数观测机制化收口):
        # xtdata_client._check_whole_quote_dry 在冷却窗放行时 _inc_metric_safe
        # ("xtdata_whole_dry_total")。**漏注册 = 该计数在 Prometheus 恒缺失**
        # (静默 no-op)；R3-D2 钉子（引用名 ⊆ 已注册集合）拦住。
        # 名字更正 (G3 合并后独立审计 2026-09-29): 原注释写的
        # ``_maybe_alert_whole_dry`` 全树不存在（方法真名如上），照旧名排障会追空。
        self.xtdata_whole_dry_total = _Counter(
            "hx_xtdata_whole_dry_total",
            "xtdata 全推行情干旱(whole dry)告警计数（冷却窗放行次数）",
        )
        self.xtdata_invalid_code_total = _Counter(
            "hx_xtdata_invalid_code_total",
            "xtdata InstrumentId 解析失败计数 (来自 SDK 推送的非法 stock_code)",
        )
        self.xtdata_unexpected_error_total = _Counter(
            "hx_xtdata_unexpected_error_total",
            "xtdata 同线程兜底捕获的下游未预期异常计数 (_convert_batch 等)",
        )
        # 全推 e2e 延迟直方图 (2026-09-08 实测常态化观测): producer 在
        # xtdata_client._convert_and_handle_inner 的 ts_init/ts_event 定稿处
        # observe((ts_init-ts_event)/1e6)。含交易所→QMT→SDK→转换出口全链,
        # 订阅重放旧帧会自然落入大桶 (实测口径见
        # docs/audit-archive/batch-20260930/全推行情真实延迟实测_20260908.md §3)。parsed_event<=0 的
        # 无交易所时间帧不 observe。
        self.xtdata_quote_e2e_latency_ms = _Histogram(
            "hx_xtdata_quote_e2e_latency_ms",
            "xtdata 全推 tick 交易所时间→转换出口延迟（ms；重放旧帧入大桶）",
            buckets=(
                250,
                500,
                1000,
                1500,
                2000,
                3000,
                5000,
                10000,
                30000,
                120000,
                600000,
                3600000,
            ),
        )
        # ── 全推安全开闸 (2026-08-28): Sandbox 撮合层容错守卫 ──
        # producer: engine/sandbox_guard._SandboxInstrumentGate.allow 丢弃路径。
        self.sandbox_unmatched_drop_total = _Counter(
            "hx_sandbox_unmatched_drop_total",
            "Sandbox 撮合跳过的未注册标的行情总数（全推池外标的，不撮合仅丢弃，"
            "总线/Web 行情扇出不受影响）",
        )
        # 盲审 P2-2: fail-open 是终态闩（播种失败后无重试），置 1 常驻可观测。
        self.sandbox_gate_fail_open = _Gauge(
            "hx_sandbox_gate_fail_open",
            "Sandbox 容错闸门 fail-open 标志（1=播种失败退裸 Sandbox，"
            "全推未注册标的恢复崩死风险，须立即排查）",
        )
        # P1-03 (2026-07-24): 方案 B 断流告警 —— 距上次成功 tick 的秒数。
        # scrape 时由 render() 采样 adapters.xtquant.xtdata_client.get_last_tick_age_seconds。
        self.xtdata_last_tick_age_seconds = _Gauge(
            "hx_xtdata_last_tick_age_seconds",
            "距 xtdata 上次成功处理 tick 的秒数（方案 B 本机进程 重启告警信号）",
        )
        # 2026-10-02 24h 审计 P2: age 对「从未收到 tick」与「1 秒内刚收到」都返回 0.0
        # （歧义哨兵, 见 xtdata_client.has_received_tick docstring / 台账 F-C-05）。
        # DR 行情流验证等跨进程消费方需要区分「链路从未就绪」与「仍在刷新」—— 补 0/1 伴随指标。
        self.xtdata_has_received_tick = _Gauge(
            "hx_xtdata_has_received_tick",
            "xtdata 是否曾成功处理过任一 tick（1=是, 0=从未; 消除 "
            "hx_xtdata_last_tick_age_seconds 的 0.0 歧义哨兵）",
        )
        # T-7 (audit 2026-07-24): extras/depth10 降级计数器（生产已 _inc_metric_safe）
        self.xtdata_extras_error_total = _Counter(
            "hx_xtdata_extras_error_total",
            "xtdata tick_to_extras 转换异常计数（tick 仍发布，extras 降级）",
        )
        self.xtdata_depth10_error_total = _Counter(
            "hx_xtdata_depth10_error_total",
            "xtdata L2→OrderBookDepth10 转换异常计数（tick 仍发布，depth10 降级）",
        )
        # R3-D2 (audit 2026-07-25): D-4 soft 降级计数器补注册（T-7 同类回归）——
        # 生产引用在 xtdata_client._safe_handle_data 连续失败超阈分支；
        # 漏注册 = _inc_metric_safe 静默 no-op = 安全降级事件在 Prometheus 恒缺失。
        self.xtdata_handle_error_soft_total = _Counter(
            "hx_xtdata_handle_error_soft_total",
            "xtdata _handle_data 连续失败超阈但不触发重连的 soft 降级计数（D-4）",
        )
        # P2-3 (独立审计 2026-09-29, d71c4a3ce): 行情活跃窗口内全推重订失败计数 ——
        # 生产引用在 xtdata_client._resume_whole_market_subscription 的 except 分支；
        # 漏注册 = _inc_metric_safe 静默 no-op = 「窗口内完全无行情」在 Prometheus 恒缺失。
        self.xtdata_whole_resub_fail_total = _Counter(
            "hx_xtdata_whole_resub_fail_total",
            "xtdata 行情活跃窗口内恢复全推订阅失败次数（P2-3, 下周期重试）",
        )
        # 终审修复 (2026-08-08 F4): 跨线程派发丢弃计数器注册 —— 生产引用在
        # xtdata_client._on_whole_market_tick / _on_xtquant_tick 的 loop 关闭分支;
        # 漏注册 = _inc_metric_safe 静默 no-op = 整批 tick 丢弃在 Prometheus 恒缺失.
        self.xtdata_dispatch_drop_total = _Counter(
            "hx_xtdata_dispatch_drop_total",
            "xtdata 跨线程派发因 loop 已关闭被丢弃的批次数（终审 F4）",
        )
        # D-1 (2026-09-05): SDK→loop 合并背压可观测 —— merged = loop 落后时被
        # latest-wins 覆盖丢弃的中间 tick 数（与 whole_callback_total 比率 >1%
        # 持续 = loop 落后告警判据）; drain_cycle = 单次排空的续排轮数。
        # 漏注册 = _inc_metric_safe 静默 no-op。
        self.xtdata_pending_merged_total = _Counter(
            "hx_xtdata_pending_merged_total",
            "xtdata 全推 pending 合并背压 latest-wins 覆盖掉的中间 tick 数（D-1）",
        )
        self.xtdata_pending_drain_cycle_total = _Counter(
            "hx_xtdata_pending_drain_cycle_total",
            "xtdata 全推 pending 合并背压 drain 排空轮数（D-1）",
        )
        # D-2′ (2026-09-05): L1 不再构建 OrderBookDepth10 —— skipped 为收益
        # 口径 (正常即大数); bypass_error 为旁路缓存写失败计数 (非致命)。
        self.xtdata_depth10_skipped_total = _Counter(
            "hx_xtdata_depth10_skipped_total",
            "xtdata L1 跳过 OrderBookDepth10 构建、改走五档旁路缓存的 tick 数（D-2′）",
        )
        self.xtdata_depth_bypass_error_total = _Counter(
            "hx_xtdata_depth_bypass_error_total",
            "xtdata L1 五档旁路缓存写失败计数（D-2′, 非致命 tick 仍发布）",
        )
        # R3-D2 (audit 2026-07-25): L2 逐笔委托/逐笔成交计数器补注册 —— 生产引用
        # 在 xtdata_client._convert_and_handle 的 l2order/l2transaction 分支；
        # 漏注册 = _inc_metric_safe 静默 no-op = L2 处理量在 Prometheus 恒缺失。
        self.xtdata_l2_order_total = _Counter(
            "hx_xtdata_l2_order_total",
            "xtdata L2 逐笔委托（l2order）处理总数",
        )
        self.xtdata_l2_transaction_total = _Counter(
            "hx_xtdata_l2_transaction_total",
            "xtdata L2 逐笔成交（l2transaction）处理总数",
        )

        # Rust dispatch_queue 背压监控
        self.huaxin_dispatch_queue_size = _Gauge(
            "hx_huaxin_dispatch_queue_size", "Rust 派发队列当前长度"
        )
        self.huaxin_dispatch_queue_peak = _Gauge(
            "hx_huaxin_dispatch_queue_peak", "Rust 派发队列峰值长度"
        )
        self.huaxin_dispatch_queue_capacity = _Gauge(
            "hx_huaxin_dispatch_queue_capacity", "Rust 派发队列容量上限"
        )
        self.huaxin_dispatch_queue_drops_total = _Counter(
            "hx_huaxin_dispatch_queue_drops_total",
            "Rust 派发队列因满批量丢弃的累计条数",
        )
        self.huaxin_dispatch_queue_utilization_pct = _Gauge(
            "hx_huaxin_dispatch_queue_utilization_pct",
            "Rust 派发队列使用率（0-100）",
        )

        # === Phase 5: 全推行情感控指标 ===

        self.hx_dispatch_queue_drops_priority_total = _Counter(
            "hx_dispatch_queue_drops_priority_total",
            "派发队列分级丢弃总数（按优先级分桶）",
            labels=("priority",),  # P1, P2
        )

        self.hx_subscribed_symbols_gauge = _Gauge(
            "hx_subscribed_symbols_gauge",
            "当前全推订阅的标的数量",
        )

        # 只看行情标的并发额度（uds_connector._RUNTIME_REGISTRATION_MAX，2026-12-04）
        self.hx_runtime_watch_in_use = _Gauge(
            "hx_runtime_watch_in_use",
            "只看行情标的当前占用的并发额度（已订阅 + 注册在途）",
        )
        self.hx_runtime_watch_rejected_total = _Counter(
            "hx_runtime_watch_rejected_total",
            "只看行情标的因并发额度满被拒的次数（每只每次被拒计一次）",
        )
        self.hx_runtime_watch_released_total = _Counter(
            "hx_runtime_watch_released_total",
            "只看行情标的无关注方后退订归还额度的只数",
        )

        self.hx_arrival_rate_per_sec = _Gauge(
            "hx_arrival_rate_per_sec",
            "行情到达速率估计（条/秒，指数滑动均值）",
        )

        # D-12a (行情热路径设计集 §12): 行情负荷三速率 gauge ——
        # 生产者 = my_trader_pkg.common.tick_rate_metrics (250ms 节流写)
        self.hx_tick_rate_per_sec = _Gauge(
            "hx_tick_rate_per_sec",
            "tick 转换速率（条/秒，EWMA α=0.05）",
        )
        self.hx_whole_cb_rate_per_sec = _Gauge(
            "hx_whole_cb_rate_per_sec",
            "全推 SDK 回调批次速率（批/秒，EWMA）",
        )
        self.hx_tick_rate_peak_60s = _Gauge(
            "hx_tick_rate_peak_60s",
            "tick 转换速率 60s 滚动峰值（条/秒）",
        )

        self.hx_quote_processing_latency_us = _Histogram(
            "hx_quote_processing_latency_us",
            "单条 QuoteTick 处理延迟（微秒，BatchProcessor 上报）",
            buckets=(1, 5, 10, 20, 50, 100, 500, 1000),
        )

        self.hx_quote_batch_size = _Histogram(
            "hx_quote_batch_size",
            "每次 drain 的批次大小",
            buckets=(1, 5, 10, 20, 50, 100, 200, 500),
        )

        self.hx_degradation_level = _Gauge(
            "hx_degradation_level",
            "当前降级级别（0=正常, 1=轻度, 2=中度, 3=重度）",
        )

        # === A4 行情会话状态机 / 反压监控 (报告 4.3 节补齐) ===

        # 行情会话状态机当前状态（每个 state label 暴露一个 0/1 gauge）
        self.huaxin_feed_state = _Gauge(
            "hx_huaxin_feed_state",
            "HuaxinDualLiveDataClient 当前状态（活跃 state 值=1，其它=0）",
            labels=("state",),
        )

        # FO-3 阶段 D：NT ComponentState 风格映射（与 huaxin_feed_state 同步推送，
        # 复用 NT 标准词汇便于跨适配器统一监控）
        self.huaxin_nt_state = _Gauge(
            "hx_huaxin_nt_state",
            "HuaxinDualLiveDataClient 当前状态（NT ComponentState 风格）",
            labels=("state",),
        )

        # L2/L1 failover 触发次数，按原因分桶
        self.huaxin_failover_total = _Counter(
            "hx_huaxin_failover_total",
            "行情通道 failover 累计次数（L2→L1）",
            labels=("reason",),
        )

        # _BoundedThreadPoolExecutor 队列深度占比（0.0~1.0）
        self.huaxin_executor_queue_depth_ratio = _Gauge(
            "hx_huaxin_executor_queue_depth_ratio",
            "行情有界线程池队列深度占比（queue.qsize / maxsize）",
        )

        # ring buffer 当前 writer 与 reader 的 seq 差（积压槽数）
        self.huaxin_ring_buffer_lag_slots = _Gauge(
            "hx_huaxin_ring_buffer_lag_slots",
            "Tick ring buffer 当前 writer-reader 积压槽数",
        )

        # ring buffer 因满而丢弃的累计 tick 数
        self.huaxin_ring_buffer_dropped_total = _Counter(
            "hx_huaxin_ring_buffer_dropped_total",
            "Tick ring buffer 因写入时缓冲已满而丢弃的累计 tick 数",
        )

        # === Level1/Level2 数据链路审计 v3 / v4 修复配套监控指标 ===
        # 引用：Level1_Level2_最终审查报告_v4.md §6 / §7

        # M-20 配套：drain notifier 全局覆盖告警（多 dual client 误装配场景）
        self.huaxin_drain_notifier_overwrite_total = _Counter(
            "hx_huaxin_drain_notifier_overwrite_total",
            "drain notifier 被另一客户端覆盖累计次数（M-20 sanity check）",
        )

        # M-11 配套：未知错误码降级 recoverable 触发计数（用于补错误码字典）
        self.huaxin_unknown_error_code_total = _Counter(
            "hx_huaxin_unknown_error_code_total",
            "classify_fault_severity 命中未知码、降级 recoverable 累计次数（需补字典）",
        )

        # M-2 配套：系统时钟跳变检测（NTP step / 容器迁移）
        self.huaxin_clock_jump_total = _Counter(
            "hx_huaxin_clock_jump_total",
            "_check_if_trading_time 检测到 wall clock 跳变 ≥60s 的累计次数",
        )

        # F-6 配套：failback 等首笔 tick 超时（需要 _l2_acquiring 兜底覆盖空窗）
        self.huaxin_failback_no_tick_total = _Counter(
            "hx_huaxin_failback_no_tick_total",
            "L2 failback 在等待首笔 tick 超时仍执行 swap 的累计次数",
        )

        # H-12 配套：L1 通道可观测性
        self.huaxin_l1_reconnect_total = _Counter(
            "hx_huaxin_l1_reconnect_total",
            "HuaxinL1LiveDataClient 内部 stale 守护触发 reconnect 累计次数",
        )
        self.huaxin_l1_stale_seconds = _Gauge(
            "hx_huaxin_l1_stale_seconds",
            "HuaxinL1 最近一次 stale 检测时的行情陈旧秒数（>0 表示触发了 reconnect）",
        )

        # M-1 / M-14 配套：breaker OPEN 时主热路径丢 tick 计数
        self.huaxin_quotes_dropped_breaker_total = _Counter(
            "hx_huaxin_quotes_dropped_breaker_total",
            "on_quote_wrapper 入口因熔断器 OPEN 而丢弃的 tick 累计数",
        )

        # M-13 配套：reconcile_request 无订阅者
        self.huaxin_reconcile_no_subscriber_total = _Counter(
            "hx_huaxin_reconcile_no_subscriber_total",
            "重连后发布 reconcile_request 但无订阅者的累计次数（HuaxinExecutionClient 未启动）",
        )

        # v7 配套（2026-05-11）：reconcile 派发完全失败 + 精度回退兜底
        self.huaxin_reconcile_dispatch_failed_total = _Counter(
            "hx_huaxin_reconcile_dispatch_failed_total",
            "重连后 reconcile 经 msgbus + direct_ref 双路均失败的累计次数（持仓 desync 风险）",
        )
        self.huaxin_reconcile_no_event_loop_total = _Counter(
            "hx_huaxin_reconcile_no_event_loop_total",
            "重连后 reconcile 触发时未拿到运行中的 asyncio loop，整笔跳过的累计次数",
        )
        self.huaxin_precision_fallback_used_total = _Counter(
            "hx_huaxin_precision_fallback_used_total",
            "to_nautilus_quote_tick / to_nautilus_order_book_depth10 精度推断走 instrument_id 前缀兜底（InstrumentProvider 未预热）累计次数",
        )

        # L-7 配套：订单/成交回报构造失败（必填字段缺失等）
        self.huaxin_order_report_construct_failed_total = _Counter(
            "hx_huaxin_order_report_construct_failed_total",
            "HuaxinOrderReport dataclass 构造失败被丢弃的累计次数",
        )
        self.huaxin_trade_report_construct_failed_total = _Counter(
            "hx_huaxin_trade_report_construct_failed_total",
            "HuaxinTradeReport dataclass 构造失败被丢弃的累计次数",
        )

        # M-1 配套：BatchProcessor 队列满丢弃
        self.huaxin_batch_dropped_total = _Counter(
            "hx_huaxin_batch_dropped_total",
            "BatchProcessor 队列满或解析失败丢弃的累计 tick 数",
        )

        # dead-letter 回调异常计数(tick_converter inc_dead_letter 经 hasattr 探测,
        # 未注册时永久 no-op —— 审计修复 2026-06-11 补注册)
        self.huaxin_dead_letter_order_report_total = _Counter(
            "hx_huaxin_dead_letter_order_report_total",
            "order_report 回调异常进入 dead-letter 的累计次数",
        )
        self.huaxin_dead_letter_trade_report_total = _Counter(
            "hx_huaxin_dead_letter_trade_report_total",
            "trade_report 回调异常进入 dead-letter 的累计次数",
        )

        # 条件单子系统（A-08 配套）：metric_helper 的四个 helper 以 hasattr 探测本
        # 注册表属性, 但全库从未注册 → hasattr 恒 False → helper 永久 no-op
        # (pyright 交叉审计 2026-08-15 发现, 与上方 dead-letter「未注册时永久
        # no-op」同族). 补注册后探测即命中, 条件单可观测性指标恢复计数.
        self.huaxin_conditional_orders_total = _Counter(
            "hx_huaxin_conditional_orders_total",
            "条件单总数（按类型和最终状态）",
            labels=("cond_type", "status"),
        )
        self.huaxin_conditional_trigger_latency_seconds = _Histogram(
            "hx_huaxin_conditional_trigger_latency_seconds",
            "条件单触发延迟（条件满足到下单提交，秒）",
            labels=("cond_type",),
            buckets=(0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0),
        )
        self.huaxin_active_conditional_orders = _Gauge(
            "hx_huaxin_active_conditional_orders",
            "活跃条件单数量",
            labels=("cond_type", "instrument_id"),
        )
        self.huaxin_conditional_events_total = _Counter(
            "hx_huaxin_conditional_events_total",
            "条件单事件总数（按事件类型）",
            labels=("event_type",),
        )

        # === 系统级负载指标（共享服务器外部负载联动降级） ===

        self.hx_system_load_1m = _Gauge(
            "hx_system_load_1m",
            "系统 1 分钟平均负载（/proc/loadavg）",
        )
        self.hx_system_load_5m = _Gauge(
            "hx_system_load_5m",
            "系统 5 分钟平均负载（/proc/loadavg）",
        )
        self.hx_system_load_15m = _Gauge(
            "hx_system_load_15m",
            "系统 15 分钟平均负载（/proc/loadavg）",
        )
        self.hx_system_running_threads = _Gauge(
            "hx_system_running_threads",
            "系统当前运行中线程数（/proc/loadavg）",
        )
        self.hx_system_total_threads = _Gauge(
            "hx_system_total_threads",
            "系统总线程数（/proc/loadavg）",
        )
        self.hx_system_cpu_steal_pct = _Gauge(
            "hx_system_cpu_steal_pct",
            "CPU steal 时间百分比（0-100，/proc/stat，hypervisor 层面被其他 VM 抢占的时间）",
        )

        # 时钟漂移监控（柜台 vs 系统时间）
        self.clock_skew_seconds = _Gauge(
            "hx_clock_skew_seconds",
            "柜台时间与系统时间偏差（秒；正=柜台快，负=柜台慢）",
            labels=("source",),
        )

        # 行情→Web 端到端延迟（quote.timestamp_ns → bridge.publish_quote 出口）
        # 由 bridge_actor.publish_quote 在 publish 前 observe(now_ns - quote_ts_ns)
        self.quote_e2e_latency_ms = _Histogram(
            "hx_quote_e2e_latency_ms",
            "行情从柜台时间戳到 Engine publish 的延迟（ms）",
            buckets=(0.5, 1, 5, 10, 50, 100, 500, 1000),
        )

        # 健康/就绪状态（/healthz /readyz 共用）
        self.engine_ready = _Gauge(
            "hx_engine_ready",
            "Engine 是否就绪（1=就绪 0=未就绪 / 启动中）",
        )
        self.engine_ready.set(0.0)

        # === 交易侧指标（告警规则依赖） ===

        self.order_submit_total = _Counter(
            "hx_order_submit_total",
            "下单请求总数（含成功和被风控拒绝）",
            labels=("result",),
        )

        self.order_cancel_total = _Counter(
            "hx_order_cancel_total",
            "撤单请求总数",
            labels=("result",),
        )

        self.order_pending_gauge = _Gauge(
            "hx_order_pending",
            "当前未决订单数（按标的分桶）",
            labels=("instrument_id",),
        )

        self.order_reject_total = _Counter(
            "hx_order_reject_total",
            "柜台拒单总数（按原因分桶）",
            labels=("reason",),
        )

        # === 数据质量监控指标（DataQualityMonitor 上报） ===

        self.data_quality_score = _Gauge(
            "hx_data_quality_score",
            "数据质量分（0-100，由 DataQualityMonitor 离线/批量校验后上报）",
            labels=("data_type",),
        )

        self.data_quality_failed_total = _Counter(
            "hx_data_quality_failed_total",
            "数据质量校验失败次数",
            labels=("data_type",),
        )

        # === 风控状态指标（告警规则依赖） ===

        self.risk_breach_total = _Counter(
            "hx_risk_breach_total",
            "风控硬限制触发总次数",
            labels=("guard_type",),
        )

        self.daily_loss_ratio = _Gauge(
            "hx_daily_loss_ratio",
            "日内亏损占限额比例（0-1，≥1 表示已触发硬限制）",
        )

        self.net_exposure_ratio = _Gauge(
            "hx_net_exposure_ratio",
            "净敞口占限额比例（0-1，≥1 表示已触发硬限制）",
        )

        self.drawdown_pct = _Gauge(
            "hx_drawdown_pct",
            "当前日内最大回撤百分比（0-100）",
        )

        self.emergency_stop_active = _Gauge(
            "hx_emergency_stop_active",
            "紧急停止是否激活（1=已触发紧急停止 0=正常）",
        )

        # === 9.2 SLO 可观测性指标（从 Rust PerfStats 快照推送到 Prometheus） ===
        # SLO #1: C++ 行情回调 → Python 延迟（MARKET_DATA_PERF 镜像）
        self.huaxin_callback_calls_total = _Counter(
            "hx_huaxin_callback_calls_total",
            "C++ SDK 行情回调 processed 总次数（由 Rust MARKET_DATA_PERF 快照，仅真实行情模式）",
        )
        self.huaxin_callback_latency_p50_ns = _Gauge(
            "hx_huaxin_callback_latency_p50_ns",
            "C++ 行情回调延迟 p50（纳秒；SLO 对 p99 ≤ 10000）",
        )
        self.huaxin_callback_latency_p90_ns = _Gauge(
            "hx_huaxin_callback_latency_p90_ns",
            "C++ 行情回调延迟 p90（纳秒）",
        )
        self.huaxin_callback_latency_p95_ns = _Gauge(
            "hx_huaxin_callback_latency_p95_ns",
            "C++ 行情回调延迟 p95（纳秒）",
        )
        self.huaxin_callback_latency_p99_ns = _Gauge(
            "hx_huaxin_callback_latency_p99_ns",
            "C++ 行情回调延迟 p99（纳秒；SLO target ≤ 10000 = 10 μs）",
        )
        self.huaxin_callback_latency_p99_9_ns = _Gauge(
            "hx_huaxin_callback_latency_p99_9_ns",
            "C++ 行情回调延迟 p99.9（纳秒）",
        )
        self.huaxin_callback_latency_avg_ns = _Gauge(
            "hx_huaxin_callback_latency_avg_ns",
            "C++ 行情回调延迟算术均值（纳秒）",
        )
        self.huaxin_callback_latency_max_ns = _Gauge(
            "hx_huaxin_callback_latency_max_ns",
            "C++ 行情回调延迟窗口内最大值（纳秒）",
        )

        # SLO #2: HuaxinQuoteTick → Nautilus QuoteTick 转换延迟
        self.huaxin_tick_convert_latency_p99_ns = _Gauge(
            "hx_huaxin_tick_convert_latency_p99_ns",
            "HuaxinQuoteTick → Nautilus QuoteTick 转换延迟 p99（纳秒；SLO ≤ 30000）",
        )

        # SLO #3: 策略 on_quote_tick → submit_order 延迟
        self.strategy_submit_order_latency_p99_ns = _Gauge(
            "hx_strategy_submit_order_latency_p99_ns",
            "策略 on_quote_tick → submit_order 延迟 p99（纳秒；SLO ≤ 50000）",
        )

        # SLO #5: 重连恢复时间（距断开到订阅完成）
        self.huaxin_reconnect_duration_seconds = _Gauge(
            "hx_huaxin_reconnect_duration_seconds",
            "最近一次华鑫重连耗时（秒；SLO ≤ 3.0）."
            "断开检测 → 登录成功 + 重订阅完成的 wall-clock，由 ReconnectManager 上报",
        )

        # === Rust ERROR_METRICS 错误计数器（从 Rust ErrorMetrics::get_stats() 镜像） ===
        self.huaxin_error_total = _Counter(
            "hx_huaxin_error_total",
            "Rust C++ 层错误计数（按错误类型分桶）",
            labels=("error_type",),
        )

        # === 2026-05 审查修复 SLO 指标 ===
        # 数据由各业务模块在状态变化时调用 .set() / .inc() 上报
        # F-11/S-01: 事件死信队列
        self.huaxin_dlq_size = _Gauge(
            "hx_huaxin_dlq_size",
            "事件死信队列当前长度（generate_order_* 失败后入队）",
        )
        self.huaxin_dlq_enqueued_total = _Counter(
            "hx_huaxin_dlq_enqueued_total",
            "DLQ 累计入队次数（含已被驱逐项）",
        )
        self.huaxin_dlq_drained_total = _Counter(
            "hx_huaxin_dlq_drained_total",
            "DLQ 累计成功重试出队次数",
        )
        # S-08/S-09: 不确定状态订单
        self.huaxin_uncertain_orders_count = _Gauge(
            "hx_huaxin_uncertain_orders_count",
            "处于 uncertain 状态的订单数（提交/撤单超时未对账）",
        )
        # F-06: FSM 非法转换
        self.huaxin_fsm_violation_total = _Counter(
            "hx_huaxin_fsm_violation_total",
            "订单状态机违规次数（非法转换或并发回报错乱）",
        )
        # F-03: OrderRef 池
        self.huaxin_order_ref_pool_remaining = _Gauge(
            "hx_huaxin_order_ref_pool_remaining",
            "OrderRef 池剩余可用数（接近 0 时新订单 fail-fast）",
        )
        # S-04: 撤单监管红线
        self.huaxin_daily_cancel_total = _Gauge(
            "hx_huaxin_daily_cancel_total",
            "当日累计撤单数（监管硬上限 20000，由 send_cancel_to_huaxin 计数）",
        )
        # S-12: 数据流丢失（与 huaxin_reconnect_total 平级，但单独计数便于告警）
        self.huaxin_data_stream_loss_total = _Counter(
            "hx_huaxin_data_stream_loss_total",
            "data_stream_monitor 检测到行情数据流断开次数（30s 心跳超时）",
        )

        # ─────────────────────────────────────────────────────────────────────
        # F 项（2026-05-08）：补齐 runbook §5 监控告警清单中未注册的 metric.
        #
        # 旧实现：metric_helper.py 中的 inc_terminal_post_event / inc_cancel_revert
        # 等调用走 ``getattr(reg, "<name>")``，若 registry 未注册会 AttributeError
        # 被 try/except 吞掉 → 灰度告警系统拿不到数据但代码不报错（盲飞风险）.
        # 新策略：在此处显式注册所有 runbook §5 列出的 metric，让 prometheus
        # /metrics 端点能正确导出，告警规则有数据可读.
        # ─────────────────────────────────────────────────────────────────────

        # N-26：终态订单收到不同状态回报（触发对账）
        self.huaxin_terminal_post_event_total = _Counter(
            "hx_huaxin_terminal_post_event_total",
            "终态订单收到不同状态回报次数（触发对账，N-26）",
        )

        # N-01/R-01：撤单 acquire+revert 原子化
        self.huaxin_cancel_acquire_failed_total = _Counter(
            "hx_huaxin_cancel_acquire_failed_total",
            "撤单 acquire_cancel_slot 失败次数（rate-limit 触发，N-01）",
        )
        self.huaxin_cancel_revert_total = _Counter(
            "hx_huaxin_cancel_revert_total",
            "撤单失败后回退 cancel_slot 预扣计数次数（N-01）",
        )
        self.huaxin_cancel_rate_per_sec = _Gauge(
            "hx_huaxin_cancel_rate_per_sec",
            "当前秒级撤单速率（监管 ≤ 300/秒）",
        )

        # 熔断器状态（0=CLOSED, 1=HALF_OPEN, 2=OPEN）
        # 注：已在 §9.2 SLO 区域注册为 hx_circuit_breaker_state（行 290），
        # 此处不再重复注册；preflight_check.py 使用 "circuit_breaker_state" 属性名校验.

        # N-07：行情 NaN/Inf 拒整 tick 计数
        self.huaxin_quote_invalid_count = _Counter(
            "hx_huaxin_quote_invalid_count",
            "quote tick NaN/Inf 整笔丢弃次数（N-07）",
        )

        # N-23：Python::try_attach 失败（GIL 不可用）
        self.huaxin_callback_attach_failed_total = _Counter(
            "hx_huaxin_callback_attach_failed_total",
            "Rust 回调 Python::try_attach 失败次数（进程关闭瞬间，N-23）",
        )

        # N-02：RiskPipeline 关键 guard 缺失
        self.huaxin_pipeline_guard_missing_total = _Counter(
            "hx_huaxin_pipeline_guard_missing_total",
            "RiskPipeline 关键 guard 加载失败计数（N-02）",
        )

        # 风控拒单趋势（按 reason label）
        self.risk_chain_reject_total = _Counter(
            "hx_risk_chain_reject_total",
            "风控链路拒单总数（按拒单原因分桶）",
            labels=("reason",),
        )

        # G-12：佣金估算偏差（与柜台真实值对比）
        self.trade_commission_diff_abs = _Gauge(
            "hx_trade_commission_diff_abs",
            "成交佣金估算与柜台真实值绝对差额（元，warning 阈值 5.0）",
        )

        # R-02：modify 撤单超时
        self.modify_cancel_timeout_total = _Counter(
            "hx_modify_cancel_timeout_total",
            "modify 撤后追的撤单超时次数（10s，R-02）",
        )

        # N-17：FeedState 非法转换
        self.huaxin_feed_state_violation_total = _Counter(
            "hx_huaxin_feed_state_violation_total",
            "FeedState 非法状态转换次数（N-17）",
        )

        # F-XX：行情 ring buffer 队列丢弃（容量满）
        self.huaxin_quote_queue_drop_total = _Counter(
            "hx_huaxin_quote_queue_drop_total",
            "行情 ring buffer 满时丢弃 tick 数",
        )

        # 重连次数（与 huaxin_reconnect_total 区别：本指标是当前周期的尝试数）
        self.huaxin_reconnect_attempts = _Gauge(
            "hx_huaxin_reconnect_attempts",
            "当前重连周期的尝试次数（warning 阈值 > 3）",
        )

        # ─────────────────────────────────────────────────────────────────────
        # L-06 (audit_miniqmt_findings.md): xttrader (迅投 QMT 交易适配器)
        # Prometheus 指标. 对照 huaxin 适配器同名指标命名风格.
        # MED-1 chip 已加 xtdata 行情侧 metric, 这里补齐交易侧.
        # ─────────────────────────────────────────────────────────────────────
        self.xttrader_order_submit_total = _Counter(
            "xttrader_order_submit_total",
            "xttrader 下单总数（按结果 ok/gate_rejected/risk_rejected/error 分桶）",
            labels=("status",),
        )
        self.xttrader_order_cancel_total = _Counter(
            "xttrader_order_cancel_total",
            "xttrader 撤单总数（按结果分桶）",
            labels=("status",),
        )
        self.xttrader_callback_total = _Counter(
            "xttrader_callback_total",
            "xttrader 回调累计次数（按 type=order/trade/asset/position 分桶）",
            labels=("type",),
        )
        self.xttrader_reconnect_total = _Counter(
            "xttrader_reconnect_total",
            "xttrader 重连累计次数（_reconnect_trader 每次启动+1）",
        )
        self.xttrader_heartbeat_miss_total = _Counter(
            "xttrader_heartbeat_miss_total",
            "xttrader 心跳丢失累计次数（query_stock_asset 返回 None 或异常）",
        )
        # DQ-XTA-9 追修 (24h 审计 2026-08-21): 生产 _inc_metric 已引用但此前
        # 未注册 —— getattr 缺名静默 no-op, /metrics 无该 family, watchdog
        # 资金漂移自动告警永久取不到数 (同 T-7 先例)。
        self.xttrader_fund_reconcile_total = _Counter(
            "xttrader_fund_reconcile_total",
            "xttrader 盘中资金对账累计（按 result=drift/ok 分桶, DQ-XTA-9 比对）",
            labels=("result",),
        )
        self.xttrader_fill_synth_id_both_missing_total = _Counter(
            "xttrader_fill_synth_id_both_missing_total",
            "xttrader live 成交回调 traded_id 与 traded_time 双缺累计次数（F-T2-1 危险区："
            "兜底 trade_id 退化为仅 vol|px，同订单等量等价多笔可能被 NT 去重漏记/仓位少计；"
            "无法在 trade_id 层安全区分，由当日 EOD 柜台对账兜底，此指标供盘中监控/告警）",
        )
        # 峰值负载审计 PL-4 (2026-09-28): 成交去重表日内超容驱逐（跨日键已先行
        # 清扫，此计数 >0 即当日 >10 万笔极端洪峰且存在重连补发重复入账风险）。
        self.xttrader_trade_dedup_intra_day_evict_total = _Counter(
            "xttrader_trade_dedup_intra_day_evict_total",
            "xtquant 成交去重表日内超容驱逐最老键累计（危险区：当日重连补发被驱逐键"
            "将绕过去重闸重复入账，EOD 对账必须核实；跨日键清扫不计入此指标）",
        )
        # 峰值负载审计 PL-5 (2026-09-28): 终态成交缺口无法闭合（F-T2-1 碰撞吞帧
        # 或柜台/本地不一致的显式暴露面，楔死方向保守但需人工介入）。
        self.xttrader_terminal_gap_persistent_total = _Counter(
            "xttrader_terminal_gap_persistent_total",
            "xtquant 终态 confirmed>booked 且无在途投递的重复评估累计（缺口无法由"
            "等待闭合：疑似合成 trade_id 碰撞被去重吞帧或柜台/本地不一致，须 EOD "
            "对账核实并人工介入）",
        )
        # T-7 (audit 2026-07-24): 生产 _inc_metric 已引用但此前未注册 → Prometheus 恒 0
        self.xttrader_nt_event_lost = _Counter(
            "xttrader_nt_event_lost",
            "xttrader NT 事件生成失败/丢失累计（按 type=order/trade/asset/position 分桶）",
            labels=("type",),
        )
        self.xttrader_defer_dropped = _Counter(
            "xttrader_defer_dropped",
            "xttrader 关闭期/事件循环关闭时丢弃回调累计（按 reason 分桶）",
            labels=("reason",),
        )
        # 终审独立审计 P2 补留痕 (2026-08-08 F6): 不可归属成交 (coid 还原失败)
        # 不写 NT fill, 补 metric + 节流 warning 保审计留痕; 权威兜底仍 EOD 对账.
        self.xttrader_fill_unattributed_total = _Counter(
            "xttrader_fill_unattributed_total",
            "xttrader on_stock_trade coid 还原失败的不可归属成交累计（不入 NT, EOD 对账兜底）",
        )
        # 入站边界校验缺口审计 (2026-08-16) 新增指标组.
        self.xttrader_fill_invalid_volume_total = _Counter(
            "xttrader_fill_invalid_volume_total",
            "xttrader on_stock_trade 非法成交量(非正 int)拒收累计（P1-1）",
        )
        self.xttrader_fill_invalid_price_total = _Counter(
            "xttrader_fill_invalid_price_total",
            "xttrader on_stock_trade 非法成交价(非有限/非正)拒收累计（P2-2）",
        )
        self.xttrader_asset_invalid_total = _Counter(
            "xttrader_asset_invalid_total",
            "xttrader on_stock_asset 脏资产帧拒收累计（labels: none_payload/dirty_fields）",
            labels=("reason",),
        )
        self.xttrader_position_invalid_total = _Counter(
            "xttrader_position_invalid_total",
            "xttrader on_stock_position 脏持仓帧拒收累计（labels: negative_volume/empty_code）",
            labels=("reason",),
        )
        self.xttrader_coid_unresolved_total = _Counter(
            "xttrader_coid_unresolved_total",
            "xttrader 回调 coid 还原失败累计（labels: order/trade, 非本通道单属高频合法路径）",
            labels=("flow",),
        )
        self.xttrader_order_status_unknown_total = _Counter(
            "xttrader_order_status_unknown_total",
            "xttrader on_stock_order 未识别订单状态累计（SDK 升级新增状态预警）",
        )
        # #11 (2026-08-16): 生产 _inc_metric 已引用但此前未注册的死指标 → Prometheus 恒 0.
        self.xttrader_position_rebuild_total = _Counter(
            "xttrader_position_rebuild_total",
            "xttrader 重连后持仓快照重建计数（labels: ok/failed）",
            labels=("result",),
        )
        self.xttrader_reconcile_consistency_total = _Counter(
            "xttrader_reconcile_consistency_total",
            "xttrader 三层一致性审计调用计数（labels: ok/mismatch）",
            labels=("result",),
        )
        # xtdata 族 prom 名沿用 hx_ 前缀惯例.
        self.xtdata_tick_filtered_total = _Counter(
            "hx_xtdata_tick_filtered_total",
            "xtdata L1 tick 拒收累计（BUG-XTD-111，与 tick_total 分口径）",
        )
        self.xtdata_l2_transaction_filtered_total = _Counter(
            "hx_xtdata_l2_transaction_filtered_total",
            "xtdata L2 逐笔成交拒收累计（G8）",
        )
        self.xtdata_l2_order_filtered_total = _Counter(
            "hx_xtdata_l2_order_filtered_total",
            "xtdata L2 逐笔委托拒收累计（G8）",
        )
        self.xtdata_extras_filtered_total = _Counter(
            "hx_xtdata_extras_filtered_total",
            "xtdata extras 拒收(不缓存)累计（G8）",
        )
        self.xtdata_depth10_filtered_total = _Counter(
            "hx_xtdata_depth10_filtered_total",
            "xtdata 十档簿拒收(空簿)累计（G8）",
        )
        self.xtdata_empty_code_total = _Counter(
            "hx_xtdata_empty_code_total",
            "xtdata 入站帧缺 code 拒收累计（G8）",
        )
        # P1 移植 (2026-08-11): 提交→首回报 RTT（对齐华鑫 huaxin_order_rtt_ms）.
        self.xttrader_order_rtt_seconds = _Histogram(
            "hx_xttrader_order_rtt_seconds",
            "xttrader 下单到首回报 RTT（秒）",
            labels=(),
            buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0),
        )
        # P3-B5 (2026-08-11): 交易回调时间戳回绕钳位计数（按 order/trade 分桶）.
        self.xttrader_ts_clamp_total = _Counter(
            "xttrader_ts_clamp_total",
            "xttrader 交易回调时间戳回绕钳位累计（按 kind=order/trade 分桶）",
            labels=("kind",),
        )

        # === P6 热路径 Profiler 指标（从 profiling.get_hot_path_stats() 快照推送） ===
        self.hx_hot_path_calls_total = _Gauge(
            "hx_hot_path_calls_total",
            "热路径调用次数（按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_total_seconds = _Gauge(
            "hx_hot_path_total_seconds",
            "热路径累计耗时（秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_p50_ns = _Gauge(
            "hx_hot_path_p50_ns",
            "热路径延迟 p50（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_p90_ns = _Gauge(
            "hx_hot_path_p90_ns",
            "热路径延迟 p90（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_p95_ns = _Gauge(
            "hx_hot_path_p95_ns",
            "热路径延迟 p95（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_p99_ns = _Gauge(
            "hx_hot_path_p99_ns",
            "热路径延迟 p99（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_p99_9_ns = _Gauge(
            "hx_hot_path_p99_9_ns",
            "热路径延迟 p99.9（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_avg_ns = _Gauge(
            "hx_hot_path_avg_ns",
            "热路径延迟算术均值（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_max_ns = _Gauge(
            "hx_hot_path_max_ns",
            "热路径延迟窗口内最大值（纳秒，按 path 分桶）",
            labels=("path",),
        )
        self.hx_hot_path_min_ns = _Gauge(
            "hx_hot_path_min_ns",
            "热路径延迟窗口内最小值（纳秒，按 path 分桶）",
            labels=("path",),
        )

        # === Worker 进程指标（strategy_worker 进程独立暴露） ===
        self.hx_worker_ipc_connected = _Gauge(
            "hx_worker_ipc_connected",
            "Worker IPC 连接状态（1=已连接 0=断开）",
        )
        self.hx_worker_strategies_active = _Gauge(
            "hx_worker_strategies_active",
            "Worker 进程中活跃的 RemoteStrategy 数量",
        )
        self.hx_worker_intents_sent_total = _Counter(
            "hx_worker_intents_sent_total",
            "Worker 发送的 OrderIntent 总数",
            labels=("result",),  # success / error
        )
        self.hx_worker_ipc_reconnects_total = _Counter(
            "hx_worker_ipc_reconnects_total",
            "Worker IPC 重连总次数",
        )
        self.hx_worker_dispatch_latency_us = _Histogram(
            "hx_worker_dispatch_latency_us",
            "Worker 消息分发延迟（微秒）",
            labels=("msg_type",),
            buckets=(10, 50, 100, 500, 1000, 5000, 10000),
        )

        # === AI Service 进程指标（run_ai_service 进程独立暴露, 默认 :9203） ===
        # 与 hx_worker_ipc_* 对齐; 由 AIService._healthcheck_loop 更新,
        # 同时经 Agent IPC health_check 响应透传给 Web /api/health 的 ai 段.
        self.hx_ai_ipc_connected = _Gauge(
            "hx_ai_ipc_connected",
            "AI Service→HFT IPC 连接状态（1=已连接 0=断开）",
        )
        self.hx_ai_ipc_ping_failures_total = _Counter(
            "hx_ai_ipc_ping_failures_total",
            "AI Service 心跳 ping 失败累计次数（含半开连接探测）",
        )
        self.hx_ai_ipc_halfopen_close_total = _Counter(
            "hx_ai_ipc_halfopen_close_total",
            "连续 ping 失败达阈值主动断开（半开连接熔断动作）累计次数",
        )
        self.hx_ai_ipc_reconnect_total = _Counter(
            "hx_ai_ipc_reconnect_total",
            "AI Service→HFT IPC 重连尝试总次数",
            labels=("result",),  # success / error
        )

        self._started_at = clock.wall_sec()
        self.engine_started_at_seconds.set(self._started_at)

    def _collect_hot_path_stats(self) -> None:
        """P6: 从 profiling.get_hot_path_stats() 拉取快照并推送到 Prometheus Gauges.

        仅在 MT_PROFILE_HOT_PATHS=1 时 profiling 模块有实际数据；
        否则 get_hot_path_stats() 返回空 dict，Gauge 保持未初始化状态（不渲染）.
        """
        try:
            from my_trader_pkg.common.profiling import get_hot_path_stats

            stats = get_hot_path_stats()
            for path, entry in stats.items():
                labels = (path,)
                self.hx_hot_path_calls_total.set(entry.get("calls", 0), *labels)
                self.hx_hot_path_total_seconds.set(entry.get("total_ns", 0) / 1e9, *labels)
                self.hx_hot_path_p50_ns.set(entry.get("p50_ns", 0), *labels)
                self.hx_hot_path_p90_ns.set(entry.get("p90_ns", 0), *labels)
                self.hx_hot_path_p95_ns.set(entry.get("p95_ns", 0), *labels)
                self.hx_hot_path_p99_ns.set(entry.get("p99_ns", 0), *labels)
                self.hx_hot_path_p99_9_ns.set(entry.get("p99_9_ns", 0), *labels)
                self.hx_hot_path_avg_ns.set(entry.get("avg_ns", 0), *labels)
                self.hx_hot_path_max_ns.set(entry.get("max_ns", 0), *labels)
                self.hx_hot_path_min_ns.set(entry.get("min_ns", 0), *labels)
        except ImportError:
            logger.debug("profiling 不可导入，跳过 hot_path 指标: %r", __name__, exc_info=True)
            pass
        except Exception as e:
            logger.debug(f"hot_path stats collection failed: {e}")

    def _collect_xtdata_tick_age(self) -> None:
        """P1-03: scrape 前采样 xtdata 距上次 tick 的秒数（方案 B 告警信号）。

        同步采样 0/1 伴随指标 ``hx_xtdata_has_received_tick``（2026-10-02 24h 审计 P2）:
        ``get_last_tick_age_seconds`` 对「从未收到」与「刚收到」都返回 0.0 —— 消费方
        需要它区分「链路从未就绪」与「仍在刷新」（台账 F-C-05 同型，进程内先例
        xttrader_callback._on_oto_progress 的 ``got_tick`` 双指标判据）。
        """
        try:
            from my_trader_pkg.adapters.xtquant.xtdata_client import (
                get_last_tick_age_seconds,
                has_received_tick,
            )

            self.xtdata_last_tick_age_seconds.set(get_last_tick_age_seconds())
            self.xtdata_has_received_tick.set(1.0 if has_received_tick() else 0.0)
        except Exception as e:
            logger.debug("xtdata last_tick_age 采样失败: %s", e)

    def render(self) -> str:
        # P6: 在每次 Prometheus scrape 前采集热路径统计
        self._collect_hot_path_stats()
        self._collect_xtdata_tick_age()

        # 每次抓取时刷新 uptime
        self.engine_uptime_seconds.set(clock.wall_sec() - self._started_at)
        parts = [
            self.engine_uptime_seconds.render(),
            self.engine_started_at_seconds.render(),
            self.ipc_events_published_total.render(),
            self.ipc_event_clients.render(),
            self.engine_loop_lag_ms.render(),
            self.ipc_event_funnel_pending.render(),
            self.ipc_event_funnel_oldest_age_ms.render(),
            self.ipc_event_client_queue_frames.render(),
            self.ipc_event_client_queue_oldest_age_ms.render(),
            self.sqlite_slow_execute_total.render(),
            self.sqlite_slow_execute_max_ms.render(),
            self.ipc_command_handled_total.render(),
            self.huaxin_quotes_received_total.render(),
            self.huaxin_connected.render(),
            self.strategies_running.render(),
            # 项目规则 7.3 最小指标集
            self.huaxin_quote_ingress_ns.render(),
            self.huaxin_order_rtt_ms.render(),
            self.huaxin_reconnect_total.render(),
            self.circuit_breaker_state.render(),
            self.ipc_event_drop_total.render(),
            self.ipc_event_ack_lag.render(),
            self.ipc_event_journal_segments.render(),
            self.ipc_event_journal_size_bytes.render(),
            self.ipc_client_ack_timeout_total.render(),
            self.huaxin_quotes_dropped_total.render(),
            # M-03 (audit_miniqmt_findings): xtdata 适配器可观测性
            self.xtdata_tick_total.render(),
            self.xtdata_whole_callback_total.render(),
            # R10-A-1 (2026-09-23): 断流窗口计数（消除"断流窗口静默"）
            self.xtdata_data_gap_total.render(),
            self.xtdata_quote_e2e_latency_ms.render(),
            self.quote_to_order_latency_ms.render(),
            self.xtdata_invalid_code_total.render(),
            self.xtdata_unexpected_error_total.render(),
            self.xtdata_last_tick_age_seconds.render(),
            self.xtdata_extras_error_total.render(),
            self.xtdata_depth10_error_total.render(),
            self.xtdata_extras_filtered_total.render(),
            self.xtdata_depth10_filtered_total.render(),
            self.xtdata_l2_transaction_filtered_total.render(),
            self.xtdata_l2_order_filtered_total.render(),
            self.xtdata_empty_code_total.render(),
            self.xtdata_handle_error_soft_total.render(),
            self.xtdata_has_received_tick.render(),
            # P2-3 (2026-09-29): 行情活跃窗口内全推重订失败计数必须进 render() ——
            # 仅注册不渲染 = /metrics 恒缺失（R8 C3 / G3 #6267 P2-1 同型）。
            self.xtdata_whole_resub_fail_total.render(),
            self.xtdata_dispatch_drop_total.render(),
            self.huaxin_dispatch_queue_size.render(),
            self.huaxin_dispatch_queue_peak.render(),
            self.huaxin_dispatch_queue_capacity.render(),
            self.huaxin_dispatch_queue_drops_total.render(),
            self.huaxin_dispatch_queue_utilization_pct.render(),
            # Phase 5: 全推行情感控
            self.hx_dispatch_queue_drops_priority_total.render(),
            self.hx_subscribed_symbols_gauge.render(),
            self.hx_runtime_watch_in_use.render(),
            self.hx_runtime_watch_rejected_total.render(),
            self.hx_runtime_watch_released_total.render(),
            self.hx_arrival_rate_per_sec.render(),
            self.hx_tick_rate_per_sec.render(),
            self.hx_whole_cb_rate_per_sec.render(),
            self.hx_tick_rate_peak_60s.render(),
            self.hx_quote_processing_latency_us.render(),
            self.hx_quote_batch_size.render(),
            self.hx_degradation_level.render(),
            # A4 行情会话状态机 / 反压监控
            self.huaxin_feed_state.render(),
            self.huaxin_nt_state.render(),
            self.huaxin_failover_total.render(),
            self.huaxin_executor_queue_depth_ratio.render(),
            self.huaxin_ring_buffer_lag_slots.render(),
            self.huaxin_ring_buffer_dropped_total.render(),
            # Level1/Level2 数据链路审计 v3 / v4 修复配套监控指标
            self.huaxin_drain_notifier_overwrite_total.render(),
            self.huaxin_unknown_error_code_total.render(),
            self.huaxin_clock_jump_total.render(),
            self.huaxin_failback_no_tick_total.render(),
            self.huaxin_l1_reconnect_total.render(),
            self.huaxin_l1_stale_seconds.render(),
            self.huaxin_quotes_dropped_breaker_total.render(),
            self.huaxin_reconcile_no_subscriber_total.render(),
            self.huaxin_reconcile_dispatch_failed_total.render(),
            self.huaxin_reconcile_no_event_loop_total.render(),
            self.huaxin_precision_fallback_used_total.render(),
            self.huaxin_order_report_construct_failed_total.render(),
            self.huaxin_trade_report_construct_failed_total.render(),
            self.huaxin_batch_dropped_total.render(),
            self.huaxin_dead_letter_order_report_total.render(),
            self.huaxin_dead_letter_trade_report_total.render(),
            self.huaxin_conditional_orders_total.render(),
            self.huaxin_conditional_trigger_latency_seconds.render(),
            self.huaxin_active_conditional_orders.render(),
            self.huaxin_conditional_events_total.render(),
            # 系统级负载指标（共享服务器外部负载联动降级）
            self.hx_system_load_1m.render(),
            self.hx_system_load_5m.render(),
            self.hx_system_load_15m.render(),
            self.hx_system_running_threads.render(),
            self.hx_system_total_threads.render(),
            self.hx_system_cpu_steal_pct.render(),
            self.clock_skew_seconds.render(),
            self.quote_e2e_latency_ms.render(),
            self.engine_ready.render(),
            self.order_submit_total.render(),
            self.order_cancel_total.render(),
            self.order_pending_gauge.render(),
            self.order_reject_total.render(),
            self.data_quality_score.render(),
            self.data_quality_failed_total.render(),
            self.risk_breach_total.render(),
            self.daily_loss_ratio.render(),
            self.net_exposure_ratio.render(),
            self.drawdown_pct.render(),
            self.emergency_stop_active.render(),
            # 9.2 SLO 可观测性指标
            self.huaxin_callback_calls_total.render(),
            self.huaxin_callback_latency_p50_ns.render(),
            self.huaxin_callback_latency_p90_ns.render(),
            self.huaxin_callback_latency_p95_ns.render(),
            self.huaxin_callback_latency_p99_ns.render(),
            self.huaxin_callback_latency_p99_9_ns.render(),
            self.huaxin_callback_latency_avg_ns.render(),
            self.huaxin_callback_latency_max_ns.render(),
            self.huaxin_tick_convert_latency_p99_ns.render(),
            self.strategy_submit_order_latency_p99_ns.render(),
            self.huaxin_reconnect_duration_seconds.render(),
            # Rust ERROR_METRICS 错误计数器
            self.huaxin_error_total.render(),
            # 2026-05 审查修复 SLO 指标（对应 hx_audit_2026_05 告警组）
            self.huaxin_dlq_size.render(),
            self.huaxin_dlq_enqueued_total.render(),
            self.huaxin_dlq_drained_total.render(),
            self.huaxin_uncertain_orders_count.render(),
            self.huaxin_fsm_violation_total.render(),
            self.huaxin_order_ref_pool_remaining.render(),
            self.huaxin_daily_cancel_total.render(),
            self.huaxin_data_stream_loss_total.render(),
            # F 项：补齐 runbook §5 监控告警清单 metric
            self.huaxin_terminal_post_event_total.render(),
            self.huaxin_cancel_acquire_failed_total.render(),
            self.huaxin_cancel_revert_total.render(),
            self.huaxin_cancel_rate_per_sec.render(),
            self.huaxin_quote_invalid_count.render(),
            self.huaxin_callback_attach_failed_total.render(),
            self.huaxin_pipeline_guard_missing_total.render(),
            self.risk_chain_reject_total.render(),
            self.trade_commission_diff_abs.render(),
            self.modify_cancel_timeout_total.render(),
            self.huaxin_feed_state_violation_total.render(),
            self.huaxin_quote_queue_drop_total.render(),
            self.huaxin_reconnect_attempts.render(),
            # L-06: xttrader 交易适配器指标
            self.xttrader_order_submit_total.render(),
            self.xttrader_order_cancel_total.render(),
            self.xttrader_callback_total.render(),
            self.xttrader_reconnect_total.render(),
            self.xttrader_heartbeat_miss_total.render(),
            self.xttrader_fund_reconcile_total.render(),
            self.xttrader_fill_synth_id_both_missing_total.render(),
            self.xttrader_trade_dedup_intra_day_evict_total.render(),
            self.xttrader_terminal_gap_persistent_total.render(),
            self.xttrader_nt_event_lost.render(),
            self.xttrader_defer_dropped.render(),
            self.xttrader_fill_unattributed_total.render(),
            self.xttrader_fill_invalid_volume_total.render(),
            self.xttrader_fill_invalid_price_total.render(),
            self.xttrader_asset_invalid_total.render(),
            self.xttrader_position_invalid_total.render(),
            self.xttrader_coid_unresolved_total.render(),
            self.xttrader_order_status_unknown_total.render(),
            self.xttrader_position_rebuild_total.render(),
            self.xttrader_reconcile_consistency_total.render(),
            # P6 热路径 Profiler 指标
            self.hx_hot_path_calls_total.render(),
            self.hx_hot_path_total_seconds.render(),
            self.hx_hot_path_p50_ns.render(),
            self.hx_hot_path_p90_ns.render(),
            self.hx_hot_path_p95_ns.render(),
            self.hx_hot_path_p99_ns.render(),
            self.hx_hot_path_p99_9_ns.render(),
            self.hx_hot_path_avg_ns.render(),
            self.hx_hot_path_max_ns.render(),
            self.hx_hot_path_min_ns.render(),
            # Worker 进程指标
            self.hx_worker_ipc_connected.render(),
            self.hx_worker_strategies_active.render(),
            self.hx_worker_intents_sent_total.render(),
            self.hx_worker_ipc_reconnects_total.render(),
            self.hx_worker_dispatch_latency_us.render(),
            # R8 C3 (2026-09-06): 补齐注册却从未进 render() 的 20 个指标 —— 此前
            # 生产在自增 (xtdata 全推过滤/sandbox fail-open 终态闩/AI IPC 健康/
            # xttrader RTT 等) 但 /metrics 恒不可见, 告警信号失效。
            self.xtdata_whole_filtered_total.render(),
            self.xtdata_whole_replay_dropped_total.render(),
            # G3 审计 #6267 P2-1 (2026-09-28): #6400 只补了注册、漏了渲染 ——
            # 与下方 R8 C3 同型（注册却从未进 render() ⇒ /metrics 恒缺失）。
            self.xtdata_whole_dry_total.render(),
            self.xtdata_tick_filtered_total.render(),
            self.sandbox_unmatched_drop_total.render(),
            self.sandbox_gate_fail_open.render(),
            self.xtdata_pending_merged_total.render(),
            self.xtdata_pending_drain_cycle_total.render(),
            self.xtdata_depth10_skipped_total.render(),
            self.xtdata_depth_bypass_error_total.render(),
            self.xtdata_l2_order_total.render(),
            self.xtdata_l2_transaction_total.render(),
            self.ipc_l2_restricted_discarded_total.render(),
            self.ipc_quote_filtered_discarded_total.render(),
            self.ipc_ack_write_timeout_total.render(),
            self.ipc_ack_encode_failed_total.render(),
            self.xttrader_order_rtt_seconds.render(),
            self.xttrader_ts_clamp_total.render(),
            self.hx_ai_ipc_connected.render(),
            self.hx_ai_ipc_ping_failures_total.render(),
            self.hx_ai_ipc_halfopen_close_total.render(),
            self.hx_ai_ipc_reconnect_total.render(),
        ]
        return "\n".join(parts) + "\n"


# 模块级单例：交易热路径直接 import 使用
registry = MetricsRegistry()

# AI Service 可选注入的健康摘要 (HFT 进程保持 None)
_ai_health_summary: dict | None = None


def set_ai_health_summary(summary: dict | None) -> None:
    """AI Service 启动后写入退化摘要, 供 ``/healthz`` 暴露 ``degraded``."""
    global _ai_health_summary
    _ai_health_summary = dict(summary) if summary else None


class _Handler(BaseHTTPRequestHandler):
    # M-30 FIX: 可选的 Bearer token 鉴权
    _metrics_token: str | None = None
    timeout = 15  # 请求超时（秒），避免慢客户端占用线程

    def do_GET(self) -> None:
        # /healthz 与 /readyz 不需要 token —— 给 本机健康探针 使用
        if self.path == "/healthz":
            # liveness: 恒 200; HFT 保持 status=ok。AI Service 注入摘要后可标 degraded。
            payload: dict = {
                "status": "ok",
                "uptime_sec": clock.wall_sec() - registry._started_at,
            }
            if _ai_health_summary is not None:
                degraded = list(_ai_health_summary.get("degraded") or [])
                payload["degraded"] = degraded
                payload["ai_healthy"] = bool(_ai_health_summary.get("healthy", not degraded))
                ready_val = next(iter(registry.engine_ready._values.values()), 0.0)
                payload["ready"] = bool(ready_val >= 1.0)
                if degraded or not payload["ready"]:
                    payload["status"] = "degraded"
            self._respond_json(200, payload)
            return
        if self.path == "/readyz":
            ready_val = next(iter(registry.engine_ready._values.values()), 0.0)
            ready = bool(ready_val >= 1.0)
            payload = {"ready": ready, "uptime_sec": clock.wall_sec() - registry._started_at}
            self._respond_json(200 if ready else 503, payload)
            return
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        # M-30 FIX: 如果设置了 MT_METRICS_TOKEN，校验 Bearer token
        if self._metrics_token:
            auth = self.headers.get("Authorization", "")
            # 关键：必须用 hmac.compare_digest 做常数时间比较，
            # `auth[7:] != self._metrics_token` 是早退式逐字符比较，
            # 攻击者可通过响应时延逐位推断 token.
            import hmac as _hmac

            provided = auth[7:] if auth.startswith("Bearer ") else ""
            if not provided or not _hmac.compare_digest(provided, self._metrics_token):
                self.send_response(401)
                self.send_header("WWW-Authenticate", 'Bearer realm="metrics"')
                self.end_headers()
                return
        body = registry.render().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _respond_json(self, status: int, payload: dict) -> None:
        import json as _json

        body = _json.dumps(payload, allow_nan=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: Any) -> None:
        # stdlib 默认会 print 到 stderr，这里改走 logging.debug 避免污染日志
        logger.debug("metrics http: " + fmt, *args)


def _read_bind_port() -> tuple[str, int]:
    # 运行时 MT_METRICS_* 优先于 ConfigManager 快照：run_ai_service / pytest
    # monkeypatch 常在 get_config() 已加载后再改 env；只读缓存会 bind 错端口，
    # 端口占用时 start() 误报 True（L3 红项根因）。
    raw_bind = env_str("MT_METRICS_BIND", "").strip()
    bind = raw_bind or _DEFAULT_BIND
    # 端口：env 在则现解析；未设才走 env_int → ConfigManager.get_int。
    # 禁止 env_str(PORT)——schema 是 INT，get_str 会被 bind 地址污染。
    raw_port = _os_env_raw("MT_METRICS_PORT")
    if raw_port is not None:
        try:
            port = int(raw_port)
        except ValueError:
            logger.warning(
                "MT_METRICS_PORT=%r 无法解析为整数，回退 %d",
                raw_port,
                _DEFAULT_PORT,
            )
            port = _DEFAULT_PORT
    else:
        port = env_int("MT_METRICS_PORT", _DEFAULT_PORT)
    # 校验端口范围 —— 否则 HTTPServer.bind 会抛 OverflowError（不在 OSError 之内），
    # 让 start() 的 except OSError 漏过，整个 Engine 启动失败.允许 0 表示系统分配.
    if port < _MIN_PORT or port > _MAX_PORT:
        logger.warning(
            f"MT_METRICS_PORT={port} 超出合法范围 [{_MIN_PORT}-{_MAX_PORT}]，回退 {_DEFAULT_PORT}"
        )
        port = _DEFAULT_PORT
    return bind, port


def _read_metrics_token() -> str | None:
    # 运行时 MT_METRICS_TOKEN 优先于 ConfigManager 快照：与 bind/port 同构；
    # run_ai_service / pytest monkeypatch 常在 get_config() 已加载后再改 env。
    token = env_str("MT_METRICS_TOKEN", "").strip()
    return token or None


_server: ThreadingHTTPServer | None = None
_thread: threading.Thread | None = None
_lifecycle_lock = threading.Lock()


def start() -> bool:
    """启动后台 metrics HTTP 服务.失败时**只 warn 不抛**.

    Returns
    -------
    bool
        True 表示已启动；False 表示因端口占用或权限问题未启动（不影响主链路）.
    """
    global _server, _thread
    # 加锁串行化，避免并发 start 同时 bind 同一端口造成 OSError 与 _server 引用泄漏
    with _lifecycle_lock:
        if _server is not None:
            return True
        bind, port = _read_bind_port()
        _Handler._metrics_token = _read_metrics_token()
        # P2-4 (GLM5.2 审计): 绑定非回环地址且未配 token → fail-closed 拒启 metrics.
        # 否则 hx_order_submit_total / hx_risk_breach_total / hx_daily_loss_ratio /
        # hx_emergency_stop_active 等敏感运营指标会无鉴权暴露到全网. metrics 属非关键
        # 旁路,故 return False(不暴露)而非 raise,避免可观测性误配拖垮交易主链路.
        if bind not in ("127.0.0.1", "localhost", "::1") and not _Handler._metrics_token:
            logger.error(
                "metrics 绑定非回环地址 %s 但未设 MT_METRICS_TOKEN —— 敏感指标无鉴权暴露风险,"
                "拒绝启动 metrics(请设 MT_METRICS_TOKEN 或绑回 127.0.0.1)",
                bind,
            )
            _server = None
            return False
        try:
            _server = ThreadingHTTPServer((bind, port), _Handler)
        except (OSError, OverflowError) as e:
            # OverflowError 兜底：极端情况下 _read_bind_port 校验仍可能漏过（如 None）
            logger.warning(f"metrics server 启动失败 {bind}:{port} ({e})；继续不带 metrics")
            _server = None
            return False
        # 解析实际绑定端口（MT_METRICS_PORT=0 时系统分配，需要拿到真实端口）
        actual_port = _server.server_address[1] if _server.server_address else port
        _thread = threading.Thread(
            target=_server.serve_forever,
            name="hx_metrics_http",
            daemon=True,
        )
        _thread.start()
        logger.info(f"Engine metrics: http://{bind}:{actual_port}/metrics")
        return True


def stop() -> None:
    """优雅停止.被 Engine 入口的 finally 调."""
    global _server, _thread
    with _lifecycle_lock:
        if _server is None:
            return
        srv = _server
        thr = _thread
        _server = None
        _thread = None
    # 在锁外执行 shutdown/join，避免持锁期间阻塞另一个 start() 调用
    try:
        srv.shutdown()
        srv.server_close()
    except Exception as e:
        logger.debug(f"metrics server stop: {e}")
    # join 线程：shutdown() 已让 serve_forever 返回，但仍要 join 防止
    # stop() 返回后线程仍在 finishing 而 daemon thread 引用消失.
    if thr is not None and thr is not threading.current_thread():
        try:
            thr.join(timeout=2.0)
        except Exception as e:
            logger.debug(f"metrics thread join: {e}")


def is_running() -> bool:
    return _server is not None


def is_port_available(host: str = _DEFAULT_BIND, port: int = _DEFAULT_PORT) -> bool:
    """供测试/启动前自检用."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        s.close()


__all__ = ["MetricsRegistry", "is_port_available", "is_running", "registry", "start", "stop"]


# ===========================================================================
# Standalone 模式入口 (N1: prometheus_exporter 独立进程生命周期加固)
#
# 用法:
#   MT_METRICS_PORT=9100 python -m metrics_server
#
# 支持 SIGTERM/SIGINT 优雅关闭.
# 本机进程 hx-prometheus.service 可直接指向此入口.
# ===========================================================================


def _standalone_metrics_loop(stop_event: threading.Event, interval: float = 5.0) -> None:
    """定期从 Rust 层拉取真实 SLO 指标并写入 registry.

    仅在独立进程模式下运行（Engine 内嵌模式由 run_hft_engine.py 装配的
    engine_assembly.metrics_tick_loop 负责）.
    """
    logger.info("standalone metrics loop started (interval=%.1fs)", interval)
    try:
        import time as _time
    except ImportError:
        return

    while not stop_event.is_set():
        try:
            try:
                from my_trader_pkg.adapters.huaxin.market.data_client_factory import (
                    HuaxinMarketDataClientHelper,
                )

                perf = HuaxinMarketDataClientHelper.get_perf_stats()
            except Exception:
                perf = {}

            if perf:
                total_calls = int(perf.get("total_calls", 0))
                registry.huaxin_callback_calls_total.set_total(total_calls)
                for pctile in ("p50", "p90", "p95", "p99", "p99_9"):
                    key = f"{pctile}_ns"
                    val = perf.get(key)
                    if val is not None:
                        gauge_name = f"huaxin_callback_latency_{pctile}_ns"
                        gauge = getattr(registry, gauge_name, None)
                        if gauge is not None:
                            gauge.set(float(val))

            try:
                from my_trader_pkg.adapters.huaxin.market.data_client_factory import (
                    HuaxinMarketDataClientHelper,
                )

                errs = HuaxinMarketDataClientHelper.get_error_metrics()
            except Exception:
                errs = {}

            if errs:
                for err_type, cnt in errs.items():
                    if cnt and int(cnt) > 0:
                        registry.huaxin_error_total.set_total(int(cnt), err_type)

        except Exception as e:
            logger.debug(f"standalone metrics loop tick error: {e}")

        stop_event.wait(timeout=interval)


def _run_standalone() -> None:
    """独立进程主函数：启动 HTTP server + metrics collection loop."""
    import signal as _signal
    import sys

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        logger.info("received signal %d, shutting down", signum)
        stop_event.set()

    _signal.signal(_signal.SIGTERM, _handle_signal)
    _signal.signal(_signal.SIGINT, _handle_signal)

    if not start():
        logger.error("metrics server standalone failed to start")
        sys.exit(1)

    bind, port = _read_bind_port()
    logger.info("metrics server standalone running on %s:%d", bind, port)

    loop_thread = threading.Thread(
        target=_standalone_metrics_loop,
        args=(stop_event,),
        name="hx_metrics_standalone_loop",
        daemon=True,
    )
    loop_thread.start()

    try:
        while not stop_event.is_set():
            if not is_running():
                logger.error("metrics server unexpectedly stopped, exiting")
                break
            stop_event.wait(timeout=1.0)
    finally:
        logger.info("metrics server standalone stopping...")
        stop()

    loop_thread.join(timeout=3.0)
    logger.info("metrics server standalone exited")


if __name__ == "__main__":
    _run_standalone()
