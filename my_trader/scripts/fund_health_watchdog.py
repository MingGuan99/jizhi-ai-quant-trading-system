#!/usr/bin/env python3
"""资金链路健康 watchdog —— 指标增量信号 → alert_notifier 告警（无桌面弹窗）。

动机（长期质量战略 · 支柱四, 2026-08-19）
----------------------------------------
bug 造成的资金漂移应以数据形态自我暴露, 而非等下一轮人肉审计。本脚本轮询
metrics_server 的 /metrics 端点 (stdlib urllib), 对资金链路计数器做**增量检测**,
越过阈值经 ``adapters.alert_notifier.send_alert`` 发告警 (日志/面板/webhook,
禁桌面弹窗 —— 见记忆 no-desktop-popup-alerts)。

检测信号 (指标名与 _inc_metric 打点一一对应)
--------------------------------------------
- xttrader_heartbeat_miss_total: 心跳丢包 (通道活性)
- xttrader_fund_reconcile_total{...="drift"}: DQ-XTA-9 盘中资金比对偏差
- xttrader_asset_invalid_total: 资金/资产脏值拒收 (None/NaN/负)
- xttrader_reconcile_consistency_total{...="mismatch"}: 三层一致性审计失配
- xttrader_nt_event_lost: NT 事件丢失 (翻译层异常兜底)

用法
----
::

    python scripts/fund_health_watchdog.py --once --dry-run   # 单次试跑不告警
    python scripts/fund_health_watchdog.py --once             # 单次检测+告警
    python scripts/fund_health_watchdog.py                    # 长驻轮询 (60s)

部署: 按 live 计划任务同款配方注册 (主树路径, 工作日盘中时段; 教训: 注册晚于
触发点当日不跑属正常)。MT_METRICS_PORT 覆盖端口 (默认 9100)。
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any, NotRequired, TypedDict
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir

_REPO = Path(__file__).resolve().parent.parent


def state_file() -> Path:
    """返回资金健康 watchdog 的增量基线文件。"""
    return runtime_log_dir(root=_REPO) / "fund_health_watchdog_state.json"


_STATE_FILE = state_file()


class _SignalSpec(TypedDict):
    threshold: int
    title: str
    label: NotRequired[str]


_SIGNALS: dict[str, _SignalSpec] = {
    "xttrader_heartbeat_miss_total": {"threshold": 5, "title": "xtquant 心跳丢失增量"},
    "xttrader_fund_reconcile_total": {
        "label": "drift",
        "threshold": 1,
        "title": "盘中资金对账偏差",
    },
    "xttrader_asset_invalid_total": {"threshold": 3, "title": "资金脏值拒收增量"},
    "xttrader_reconcile_consistency_total": {
        "label": "mismatch",
        "threshold": 1,
        "title": "对账一致性失配",
    },
    "xttrader_nt_event_lost": {"threshold": 1, "title": "NT 事件丢失增量"},
}

logger = logging.getLogger("fund_health_watchdog")


def _in_trading_session() -> bool:
    """当前是否处于 A 股交易时段；无法判定时按交易时段处理（保持 fail-closed）。

    夜间/周末没有成交就没有资金对账样本，missing_fund_signals 是预期降级，
    不应把计划任务打成 rc=2；交易时段内仍按原语义返回 2。
    """
    try:
        from my_trader_pkg.common.tz_utils import now_cn
        from my_trader_pkg.market.trading_session import is_a_share_trading_session

        return bool(is_a_share_trading_session(now_cn())[0])
    except Exception:
        return True


def _fetch_metrics(port: int) -> dict[str, dict[str, int]]:
    """拉 /metrics Prometheus 文本 → {family: {labels_str: value}}。"""
    url = f"http://127.0.0.1:{port}/metrics"
    req = urllib.request.Request(url)
    token = os.environ.get("MT_METRICS_TOKEN", "")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    # nosec B310 —— URL 为本机 metrics 端点硬编码 http://127.0.0.1:<port>,
    # port 来自 int() 解析, 无 file://自定义 scheme 注入面。
    with urllib.request.urlopen(req, timeout=10) as resp:  # nosec B310
        text = resp.read().decode("utf-8", errors="replace")
    out: dict[str, dict[str, int]] = {}
    for line in text.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        if "{" in line:
            name, rest = line.split("{", 1)
            labels, _, value = rest.partition("}")
            out.setdefault(name.strip(), {})[labels.strip()] = _int(value)
        else:
            name, _, value = line.partition(" ")
            out.setdefault(name.strip(), {})[""] = _int(value)
    return out


def _int(v: str) -> int:
    try:
        return int(float(v.strip()))
    except (TypeError, ValueError):
        return 0


def _load_state() -> dict[str, int]:
    if _STATE_FILE.exists():
        try:
            return json.loads(_STATE_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
    return {}


def _save_state(state: dict[str, int]) -> None:
    _STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    # XP-024 (24h 审计 2026-08-21): 原子落盘 —— 直写目标路径在进程被杀/
    # 断电窗口留下截断 JSON, _load_state 静默返 {} → 基线重置 → 已积累
    # 增量信号全部丢失 (不告警无日志); tmp + os.replace 原子替换消除
    # 损坏窗口 (同卷 rename 原子性)。
    _tmp = _STATE_FILE.with_suffix(".json.tmp")
    _tmp.write_text(
        json.dumps(state, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    os.replace(_tmp, _STATE_FILE)


def _delta_key(name: str, labels: str) -> str:
    return f"{name}@{labels or '_'}" if labels else name


def evaluate(port: int, *, dry_run: bool = False) -> dict[str, Any]:
    metrics = _fetch_metrics(port)
    if not metrics:
        # XP-025: 空 metrics (端点 200 但家族全缺) 不得把空状态落盘覆盖基线
        # —— 覆盖后下一轮 prev 空 → 全量重播种 → 窗口内越阈被吞。
        return {"alerts": [], "dry_run": dry_run, "note": "empty_metrics"}
    prev = _load_state()
    _seeding = not prev  # 首轮: 全量建基线不告警 (防启动告警风暴)
    alerts: list[dict[str, Any]] = []
    new_state: dict[str, int] = prev.copy()
    observed = False
    for name, spec in _SIGNALS.items():
        fam = metrics.get(name, {})
        for labels, value in fam.items():
            key = _delta_key(name, labels)
            expected_label = spec.get("label")
            if expected_label is not None and expected_label not in labels:
                continue
            observed = True
            _prev_v = prev.get(key, value) if _seeding else prev.get(key, 0)
            if _prev_v > value:
                # XP-026: 计数器回落 = 引擎重启 registry 归零 —— 增量从零
                # 起算, max(0, v-prev) 会把重启后新漂移吞到计数追平旧峰值。
                delta = value
            else:
                delta = value - _prev_v
            new_state[key] = value
            if delta >= spec["threshold"]:
                alerts.append(
                    {
                        "name": name,
                        "labels": labels,
                        "delta": delta,
                        "threshold": spec["threshold"],
                        "title": spec["title"],
                    }
                )
    if not observed:
        # 非空响应不等于资金信号可观测；不能清空已积累的增量基线。
        return {"alerts": [], "dry_run": dry_run, "note": "missing_fund_signals"}
    if not dry_run:
        # XP-027: 试跑 (--dry-run) 只计算不落盘 —— 原实现无条件落盘, 试跑
        # 会把当次计数烤进生产基线, 下一次真跑的 delta 从新基线起算, 窗口
        # 内真实越阈被吞 (docstring「单次试跑不告警」语义之外的状态污染)。
        _save_state(new_state)
    if alerts and not dry_run:
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert

            for a in alerts:
                send_alert(
                    title=f"[fund-health] {a['title']}",
                    message=(
                        f"资金链路信号越阈: {a['name']}{{{a['labels']}}} 窗口增量 "
                        f"{a['delta']} >= {a['threshold']}"
                    ),
                    level="warning",
                    category="fund_health",
                )
        except Exception as e:
            logger.warning("告警通道不可达 (non-fatal): %s", e)
    return {"alerts": alerts, "dry_run": dry_run}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="资金链路健康 watchdog")
    p.add_argument("--once", action="store_true", help="单次检测后退出")
    p.add_argument("--dry-run", action="store_true", help="只计算不告警")
    p.add_argument("--interval", type=int, default=60, help="长驻轮询间隔秒 (默认 60)")
    args = p.parse_args(argv)
    ensure_basic_logging(
        level=logging.INFO, fmt="%(levelname)s %(name)s: %(message)s", datefmt=None
    )
    port = int(os.environ.get("MT_METRICS_PORT", "9100"))
    while True:
        rc = 0
        try:
            r = evaluate(port, dry_run=args.dry_run)
            for a in r["alerts"]:
                print(f"[ALERT] {a['title']}: {a['name']} +{a['delta']}", flush=True)
            if r.get("note"):
                in_session = _in_trading_session()
                rc = 2 if in_session else 0
                print(f"[DEGRADED] 资金链路信号不可观测: {r['note']}", flush=True)
                if not in_session:
                    print("[OK] 非交易时段无资金样本，按降级非失败处理", flush=True)
            elif not r["alerts"]:
                print("[OK] 资金链路信号正常", flush=True)
        except Exception as e:
            logger.warning("metrics 拉取失败 (引擎未起属 degraded, 非故障): %s", e)
            rc = 2
            print("[DEGRADED] 资金链路信号不可观测: metrics 拉取失败", flush=True)
        if args.once:
            return rc
        time.sleep(args.interval)


if __name__ == "__main__":
    sys.exit(main())
