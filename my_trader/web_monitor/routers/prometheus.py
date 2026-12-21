"""Prometheus /metrics 端点（F-3 可观测性骨架落地）

从 SystemMetricsCollector（IPC 事件处理延迟）和 DataStore（引擎状态 + 订单历史）
读取数据，生成符合 Prometheus text format（0.0.4）的响应。

不依赖 prometheus_client 全局 REGISTRY：每次 scrape 都用手工 text format 生成
最新快照，既避免全局单例状态污染测试，也保证 Prometheus 每次拉到实时值。
"""

from __future__ import annotations

import math
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import PlainTextResponse

# 模块级导入：供测试侧 patch("web_monitor.routers.prometheus.SystemMetricsCollector", ...)
# 使用 try/except 应对测试环境中缺失 psutil 等可选依赖的情况
try:
    from web_monitor.schemas import DataStore
    from web_monitor.ws_manager import SystemMetricsCollector
except ImportError:
    try:
        from ..schemas import DataStore
        from ..ws_manager import SystemMetricsCollector
    except ImportError:
        SystemMetricsCollector = None  # type: ignore[assignment,misc]
        DataStore = None  # type: ignore[assignment,misc]

prometheus_router = APIRouter(tags=["observability"])

_METRICS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

# 拒单原因关键词 → 标准 label 值映射（顺序决定优先级：先匹配的先返回）
# daily_loss 必须在 rate_limit 之前，否则 "daily loss limit" 会被 "limit" 误分为 rate_limit
_REASON_RULES: list[tuple[tuple[str, ...], str]] = [
    (("fat", "finger", "notional", "qty", "数量", "金额", "胖指"), "fat_finger"),
    (("daily", "loss", "日亏", "亏损", "drawdown", "daily_loss"), "daily_loss"),
    (("exposure", "net", "敞口"), "net_exposure"),
    (("circuit", "breaker", "熔断"), "circuit_breaker"),
    (("dry", "run", "allow_live", "live_trading"), "dry_run"),
    (("rate", "submit_rate", "order_rate", "频率", "过快", "rate_limit"), "rate_limit"),
]


def _classify_reason(reason: str) -> str:
    """将拒单原因字符串归类为标准 label 值。"""
    low = reason.lower()
    for keywords, label in _REASON_RULES:
        if any(kw in low for kw in keywords):
            return label
    return "other"


def _safe_float(v: Any, default: float = 0.0) -> float:
    try:
        f = float(v)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError, OverflowError):
        return default


def _engine_online_value() -> float:
    """引擎在线状态（1.0/0.0）——与 /readyz 同源（ipc_bridge.engine_online 权威）。

    AW-1（告警接线审计 2026-09-16）：HFTEngineDown 原先挂在
    hft_engine_uptime_seconds 上，而该指标度量的是 Web Monitor 进程自身
    运行时长（SystemMetricsCollector 的 psutil create_time），引擎死亡时它
    照常增长 → 告警结构上不可能因引擎宕机触发。本指标才是引擎宕机检测的
    权威数据源（bridge 未初始化 / IPC 断开 / 引擎退出 → 0）。
    """
    bridge: Any = None
    try:
        try:
            from web_monitor.ipc_bridge import get_bridge as _get_bridge
        except ImportError:  # pragma: no cover - 包内相对导入兜底
            from ..ipc_bridge import get_bridge as _get_bridge

        bridge = _get_bridge()
    except Exception:
        bridge = None
    # getattr 守卫：engine_online 现为纯 bool 属性, 未来实现若抛异常不拖垮 /metrics
    return 1.0 if (bridge is not None and bool(getattr(bridge, "engine_online", False))) else 0.0


def _platform_metrics_lines() -> list[str]:
    """R6-01：渲染跨域平台指标（platform_metrics 收集器快照）+ SLO release_blocked gauge。

    消除「metrics_server 交易热路径 vs Web /metrics 手工 5 指标」的出口割裂，
    并让 R1 §I SLO→release_blocked 可被 Prometheus 抓取告警。观测层失败不拖垮 /metrics。

    2026-09-21 独立审计修复（PR #5880）：
    - SLO 观测值改经 ``observed_from_platform_snapshot`` 映射换算（此前原名直喂
      导致两套命名零交集、release_blocked 恒 0 的恒绿假闸）；
    - 异常分支丢弃半成品行（此前返回已渲染一半的文本，可能产出破损的
      Prometheus text format——孤立 # TYPE 行会让整段抓取解析失败）。
    """
    out: list[str] = []
    try:
        from my_trader_pkg.common.platform_metrics import get_platform_metrics
        from my_trader_pkg.common.slo_gate import evaluate_slo, observed_from_platform_snapshot

        snap = get_platform_metrics().snapshot()
        rendered: set[str] = set()
        for s in snap:
            name = s["name"]
            if name not in rendered:
                out.append(f"# TYPE {name} {s.get('kind', 'gauge')}")
                rendered.add(name)
            labels = s.get("labels") or {}
            lbl = "".join(f',{k}="{v}"' for k, v in sorted(labels.items()))
            lbl = "{" + lbl[1:] + "}" if lbl else ""
            out.append(f"{name}{lbl} {s['value']}")
        observed = observed_from_platform_snapshot(snap)
        slo = evaluate_slo(observed)
        out.append("# TYPE slo_release_blocked gauge")
        out.append(f"slo_release_blocked {1.0 if slo['release_blocked'] else 0.0}")
    except Exception:
        # 观测层失败不得拖垮 /metrics（与既有防御式一致）；半成品行一并丢弃
        out = []
    return out


def _build_metrics_text() -> str:
    """读取运行时数据，生成 Prometheus text format 0.0.4 字符串。"""
    try:
        sys_m: dict[str, Any] = SystemMetricsCollector().collect()
    except Exception:
        sys_m = {}

    try:
        ds = DataStore()
        engine_m: dict[str, Any] = ds.get_engine_metrics()
        orders: list[dict[str, Any]] = ds.get_recent_orders(limit=5000)
    except Exception:
        engine_m = {}
        orders = []

    # ── tick 延迟 P99 (µs) ──────────────────────────────────────────
    tick_p99_us = _safe_float(sys_m.get("latency_p99_ns", 0)) / 1000.0

    # ── 订单延迟 P99 (µs)：优先取引擎侧回调延迟，无则降级为 tick 延迟 ─
    raw_order = engine_m.get("huaxin_callback_latency_p99_ns") or engine_m.get(
        "order_latency_p99_ns"
    )
    order_p99_us = _safe_float(raw_order, default=tick_p99_us * 1000.0) / 1000.0

    # ── 引擎进程 uptime (秒) ────────────────────────────────────────
    uptime_sec = _safe_float(sys_m.get("uptime_seconds", 0))

    # ── guard 拒单计数（滚动窗口）──────────────────────────────────
    reason_counts: dict[str, int] = {}
    for o in orders:
        if o.get("status") == "REJECTED":
            label = _classify_reason(str(o.get("rejection_reason") or ""))
            reason_counts[label] = reason_counts.get(label, 0) + 1

    lines: list[str] = []

    # hft_tick_latency_p99_us
    lines += [
        "# HELP hft_tick_latency_p99_us HFT tick 事件 P99 延迟（微秒，IPC 处理链路）",
        "# TYPE hft_tick_latency_p99_us gauge",
        f"hft_tick_latency_p99_us {tick_p99_us:.3f}",
    ]

    # hft_order_latency_p99_us
    lines += [
        "# HELP hft_order_latency_p99_us HFT 下单回调 P99 延迟（微秒）",
        "# TYPE hft_order_latency_p99_us gauge",
        f"hft_order_latency_p99_us {order_p99_us:.3f}",
    ]

    # hft_engine_online
    # AW-1: 引擎宕机检测的权威指标（见 _engine_online_value docstring）。
    lines += [
        "# HELP hft_engine_online 引擎在线状态（1=在线，0=离线；与 /readyz 同源）",
        "# TYPE hft_engine_online gauge",
        f"hft_engine_online {_engine_online_value():.1f}",
    ]

    # hft_engine_uptime_seconds
    # AW-1 口径修正：本指标度量的是 Web Monitor 进程自身运行时长（本端点所在
    # 进程），不是引擎进程 —— 引擎宕机检测请用 hft_engine_online，勿再挂告警。
    lines += [
        "# HELP hft_engine_uptime_seconds Web Monitor 进程运行时长（秒；引擎在线状态见 hft_engine_online）",
        "# TYPE hft_engine_uptime_seconds gauge",
        f"hft_engine_uptime_seconds {uptime_sec:.3f}",
    ]

    # guard_reject_total
    # K1-026: 统计口径是「滚动窗口内拒单数」, 旧单滑出窗口时计数回落（非单调）——
    # 声明为 counter 会让 rate()/increase() 按单调假设算出失真值, 应为 gauge。
    lines += [
        "# HELP guard_reject_total 被风控 Guard 拒绝的订单数（滚动窗口统计）",
        "# TYPE guard_reject_total gauge",
    ]
    for reason, count in sorted(reason_counts.items()):
        lines.append(f'guard_reject_total{{reason="{reason}"}} {count}')
    # 保证即使无拒单也存在该指标（使 Prometheus 不报 absent）
    if not reason_counts:
        lines.append('guard_reject_total{reason="none"} 0')

    # R6-01：统一曝光跨域平台指标 + SLO release_blocked（消除指标出口割裂）
    lines += _platform_metrics_lines()

    lines.append("")  # 末尾空行
    return "\n".join(lines)


_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})


def _is_loopback_host(host: str | None) -> bool:
    return (host or "") in _LOOPBACK_HOSTS


# response_model=str：/metrics 载荷是 Prometheus text format **字符串**（response_class
# 保持 text/plain；OpenAPI 记 type: string），不是 JSON 模型占位。
@prometheus_router.get(
    "/metrics",
    response_class=PlainTextResponse,
    response_model=str,
    summary="Prometheus scrape 端点",
    description=(
        "返回 Prometheus text format 0.0.4 指标快照。仅回环来源免鉴权；"
        "非回环来源 401（SEC-W03 加固：0.0.0.0 绑定时防 LAN 无凭证探测实盘指标）。"
    ),
)
async def scrape_metrics(request: Request) -> PlainTextResponse:
    # /metrics 在 auth 中间件 PUBLIC_PATHS 白名单内, 非回环来源必须在端点内自查
    # (2026-08-28 90 天审计裁决: /metrics 无鉴权暴露交易运行指标)
    client_host = request.client.host if request.client else None
    if not _is_loopback_host(client_host):
        raise HTTPException(
            status_code=401,
            detail="metrics 仅限回环来源 (本机 Prometheus); 远程抓取请走 SSH 隧道",
        )
    content = _build_metrics_text()
    return PlainTextResponse(content, media_type=_METRICS_CONTENT_TYPE)
