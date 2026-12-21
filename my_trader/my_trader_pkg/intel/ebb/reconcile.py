"""退潮分歧日收盘对账与日报 (15:05 计划任务, 2026-08-21).

v1 口径 (诚实标注能力边界):
- 池快照/闸门/拉起元数据从 data/intel/ebb/ 落盘产物直读 (权威);
- 成交明细以专用引擎审计日志 (data/intel/ebb/engine/ebb_commands_*.log)
  尽力解析为准 —— paper 撮合走 NT 内存组合, 无独立账本文件, 解析失败
  时日报如实标注「成交明细不可得」, 不编造数字;
- 收盘价用 xtquant get_full_tick 收盘快照 (判定以 xtquant 自建为准),
  失败降级为不估值只报池与订单统计。

日报: data/intel/ebb/report_YYYYMMDD.md —— 空池日也出报告 (记录
「未开仓」, v7 §4 空池合法同样是有效观测样本)。

用法: python -m my_trader_pkg.intel.ebb.reconcile [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
import re
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.common import tz_utils
from my_trader_pkg.common.tz_utils import CN_TZ, parse_iso_cn
from my_trader_pkg.intel.pool_read_contract import PoolReadStatus

logger = logging.getLogger("intel.ebb.reconcile")


def _read_json(path: Path) -> tuple[dict[str, Any] | None, str]:
    """读 ebb 落盘 JSON，保留 ``ok``/``missing``/``unreadable``/``invalid_shape`` 四态.

    坏产物不得折叠成「缺失」：报告需要保留不可读或形状非法的真实状态。
    """
    if not path.exists():
        return None, "missing"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("读取失败 %s: %s", path, exc)
        return None, "unreadable"
    if not isinstance(payload, dict):
        return None, "invalid_shape"
    return payload, "ok"


def read_ebb_artifact(path: Path) -> dict[str, Any] | None:
    """兼容旧调用：只返回载荷；需区分缺失/不可读/坏形状时用 ``_read_json``。"""
    payload, _status = _read_json(path)
    return payload


def rank_artifact_paths(cfg: IntelConfig, today: _dt.date) -> tuple[Path, Path]:
    """同日初级池产物与板块故障诊断落点 (写入方与读取方共用的唯一路径源)."""
    stamp = today.strftime("%Y%m%d")
    return (
        cfg.ebb_dir / f"ebb_primary_pool_{stamp}.json",
        cfg.ebb_dir / f"rank_scan_failure_{stamp}.json",
    )


def read_rank_scan_state(
    cfg: IntelConfig, today: _dt.date
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, str]]:
    """读同日主池与尚未被较新有效产物解除的板块故障；返回两者读取状态。"""
    primary_path, failure_path = rank_artifact_paths(cfg, today)
    primary, primary_status = _read_json(primary_path)
    failure, failure_status = _read_json(failure_path)
    statuses = {"primary_pool": primary_status, "rank_scan_failure": failure_status}
    if (
        failure is None
        or failure.get("date") != today.isoformat()
        or failure.get("status") != PoolReadStatus.DEGRADED
    ):
        return primary, None, statuses
    if (
        primary
        and primary.get("date") == today.isoformat()
        and isinstance(primary.get("entries"), list)
    ):
        primary_at = parse_iso_cn(primary.get("generated_at"))
        failed_at = parse_iso_cn(failure.get("generated_at"))
        if primary_at is not None and failed_at is not None and primary_at > failed_at:
            return primary, None, statuses
    return primary, failure, statuses


# 审计日志成交行尽力解析 (ipc_dispatcher 命令日志口径, 含 FILL/成交 字样行)
_FILL_HINT_RE = re.compile(r"(FILL|filled|成交)", re.IGNORECASE)


def _safe_float(raw: Any, default: float = 0.0) -> float:
    """tick/板块字段转 float; 脏值或非有限回 default, 不炸收盘日报.

    ``float('inf')`` 成功且 ``inf > 0`` 为真, 收盘快照会把 inf 写进 payload,
    ``json.dumps(..., allow_nan=False)`` 让 15:05 CLI 以非零退出.
    """
    try:
        if raw is None or raw == "":
            return default
        parsed = float(raw)
    except (TypeError, ValueError):
        logger.debug("reconcile 字段非数值, 保守按 %s: %r", default, raw)
        return default
    if not math.isfinite(parsed):
        logger.debug("reconcile 字段非有限, 保守按 %s: %r", default, raw)
        return default
    return parsed


def _boards_summary(boards: Any, *, limit: int = 5) -> str:
    """强势板块摘要: 跳过非 dict / 脏 chg, 不让 format 炸日报."""
    parts: list[str] = []
    for b in (boards or [])[:limit]:
        if not isinstance(b, dict):
            continue
        name = b.get("name")
        if not name:
            continue
        chg = b.get("chg")
        try:
            if chg is None or chg == "":
                continue
            chg_f = float(chg)
        except (TypeError, ValueError):
            logger.debug("日报板块 chg 非数值, 跳过: name=%r chg=%r", name, chg)
            continue
        parts.append(f"{name} {chg_f:+.1f}%")
    return ", ".join(parts)


def _tick_on_day(tick: dict[str, Any], day: _dt.date) -> bool:
    """全推时点（毫秒）必须落在业务日当天（北京时间），缺失或异常一律不采纳."""
    ms = _safe_float(tick.get("time"), default=-1.0)
    if ms <= 0:
        return False
    start_dt = _dt.datetime.combine(day, _dt.time.min, tzinfo=CN_TZ)
    start = start_dt.timestamp() * 1000
    return start <= ms < start + 86_400_000


def fetch_close_prices(
    codes: list[str], xtdata: Any = None, *, day: _dt.date | None = None
) -> dict[str, float | None]:
    """收盘快照现价 (15:05 时点 = 收盘价口径); 失败记 None 不阻断.

    传 day 时只采纳时点落在该业务日的全推；全推只代表当前，历史日期重做日报
    拿到其他日期的报价一律记 None（不可得），不得标成该日收盘价。
    """
    if not codes:
        return {}
    if xtdata is None:
        try:
            from xtquant import xtdata as _xt
        except ImportError:
            return {c: None for c in codes}
        xtdata = _xt
    out: dict[str, float | None] = {c: None for c in codes}
    try:
        ticks = xtdata.get_full_tick(codes) or {}
    except Exception as e:
        # 行情不可得只降级, 日报照出 (BLE001 全局豁免在案)
        logger.warning("收盘快照失败: %r", e)
        return out
    for c in codes:
        tk = (ticks or {}).get(c)
        if isinstance(tk, dict) and (day is None or _tick_on_day(tk, day)):
            px = _safe_float(tk.get("lastPrice"))
            if px > 0:
                out[c] = px
    return out


def scan_audit_fills(cfg: IntelConfig, today: _dt.date) -> list[str]:
    """审计日志成交行尽力采集 (原文行留痕, 不做过度解析; C-04 公开化 2026-09-13)."""
    log = cfg.ebb_dir / "engine" / f"ebb_commands_{today.strftime('%Y%m%d')}.log"
    if not log.exists():
        return []
    hits: list[str] = []
    try:
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            if _FILL_HINT_RE.search(line):
                hits.append(line.strip()[:240])
                if len(hits) >= 200:  # 截断防产物膨胀
                    break
    except OSError as e:
        logger.warning("审计日志读取失败 %s: %s", log, e)
    return hits


_scan_audit_fills = scan_audit_fills  # C-04 兼容别名 (旧引用), 归零后退役


_STRATEGY_KEYWORDS = ("TickMomentumStrategy", "ORBStrategy", "LimitUpChaserStrategy")


def _strategy_attribution(fills: list[str]) -> dict[str, int]:
    """三策略成交归因 (v1 尽力口径): 按成交行内策略名关键字分桶计数.

    引擎日志成交/订单行携带策略组件名 (如 TickMomentumStrategy-001),
    无策略名的成交行归 unknown (v1 口径诚实标注, 独立账本待 v1.5)。
    """
    out: dict[str, int] = {k: 0 for k in _STRATEGY_KEYWORDS}
    out["unknown"] = 0
    for line in fills:
        matched = False
        for kw in _STRATEGY_KEYWORDS:
            if kw in line:
                out[kw] += 1
                matched = True
                break
        if not matched:
            out["unknown"] += 1
    return out


def build_report(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    now_fn: Any = None,
) -> dict[str, Any]:
    """汇总当日全链产物 → 日报 payload (并落 markdown)."""
    stamp = today.strftime("%Y%m%d")
    # 日报「生成时刻」按北京时钟 (原宿主本地裸 now, 同型 BC-02/03)。
    now = tz_utils.as_cn((now_fn or tz_utils.now_cn)())
    artifact_status: dict[str, str] = {}
    flag, artifact_status["day_flag"] = _read_json(cfg.ebb_dir / f"day_flag_{stamp}.json")
    skip, artifact_status["skip"] = _read_json(cfg.ebb_dir / f"skip_{stamp}.json")
    primary, board_failure, rank_statuses = read_rank_scan_state(cfg, today)
    artifact_status.update(rank_statuses)
    mid, artifact_status["mid_pool"] = _read_json(cfg.ebb_dir / f"mid_pool_{stamp}.json")
    gate, artifact_status["gate_report"] = _read_json(cfg.ebb_dir / f"gate_report_{stamp}.json")
    launch, artifact_status["launch"] = _read_json(cfg.ebb_dir / "engine" / f"launch_{stamp}.json")
    bad_artifacts = {
        name: state
        for name, state in artifact_status.items()
        if state in {"unreadable", "invalid_shape"}
    }

    admitted_codes: list[str] = []
    if gate:
        admitted_codes = [
            str(e["code"])
            for e in gate.get("entries", [])
            if isinstance(e, dict) and e.get("admitted") is True and e.get("code")
        ]
    closes = fetch_close_prices(admitted_codes, xtdata, day=today) if admitted_codes else {}
    fills = scan_audit_fills(cfg, today)

    from my_trader_pkg.intel.ebb import day_flag as _day_flag

    day_mode, _resolved = _day_flag.resolve_day_mode(cfg, today)
    prefix = "退潮分歧日" if day_mode == _day_flag.DAY_MODE_EBB else "日常盘中观察"
    primary_sources = (primary or {}).get("degraded_sources")
    # 修复前的产物可能把板块主源失败写成空池，已有来源标记可以识别。
    legacy_board_failure = isinstance(primary_sources, list) and "strong_boards" in primary_sources
    if bad_artifacts:
        status = f"{prefix} · 产物不可读或形状非法 ({', '.join(sorted(bad_artifacts))})"
    elif board_failure is not None or legacy_board_failure:
        status = f"{prefix} · 初级池降级 (强势板块不可得)"
    elif skip is None and primary is None:
        status = f"{prefix} · 未跑管线 (尚无初级池产物)"
    elif primary is not None and not primary.get("entries"):
        status = f"{prefix} · 初级池空 (无强势板块或无达标个股, v7 §4 合法)"
    elif mid is not None and not admitted_codes:
        status = f"{prefix} · 中级池无 admitted (agent/闸门全拒, 未开仓)"
    elif launch:
        status = (
            f"{prefix} · 仿真引擎运行中 (pid={launch.get('pid')}, 账户 {launch.get('account_tag')})"
        )
    else:
        status = f"{prefix} · 引擎未拉起 (拉起窗口外或异常, 见日志)"

    lines: list[str] = [
        f"# 盘中子系统日报 {today.isoformat()}",
        "",
        f"- 状态: {status}",
        f"- 生成时刻: {now.isoformat(timespec='seconds')}",
    ]
    if flag:
        lines.append(
            f"- 日型旗标: {flag.get('day_type')} (来源 {flag.get('source')}, 备注 {flag.get('note') or '无'})"
        )
    if skip:
        lines.append(f"- 跳过原因: {skip.get('reason')}")
    if bad_artifacts:
        lines.append(
            "- 坏产物状态: "
            + ", ".join(f"{name}={state}" for name, state in sorted(bad_artifacts.items()))
        )
    if board_failure is not None:
        lines.append(f"- 初级池降级原因: {board_failure.get('reason')}")
    if primary and not legacy_board_failure:
        boards = primary.get("strong_boards") or []
        board_txt = _boards_summary(boards)
        lines.append(
            f"- 初级池: {len(primary.get('entries') or [])} 只 (强势板块 {len(boards) if isinstance(boards, list) else 0} 个: "
            + (board_txt if board_txt else " —— 无")
            + ")"
        )
    if mid:
        lines.append(
            f"- 中级池: {len(mid.get('entries') or [])} 条 (filter_mode={mid.get('filter_mode')}); "
            f"闸门 admitted {len(admitted_codes)} / gated {(gate or {}).get('gated_n', '-')}"
        )
    if launch:
        cash = _safe_float(launch.get("initial_cash"))
        cash_txt = f"{cash:,.0f}" if cash > 0 else "不可得"
        lines.append(
            f"- 仿真账户: {launch.get('account_tag')} 初始资金 {cash_txt} "
            f"策略 [{launch.get('strategies')}]"
        )
    lines.append(f"- 成交留痕 (审计日志尽力解析): {len(fills)} 行")
    attribution = _strategy_attribution(fills)
    lines.append(
        "- 分策略归因 (v1 尽力口径): "
        + ", ".join(f"{k}={v}" for k, v in attribution.items() if v)
        + (" (无成交行)" if not fills else "")
    )
    if fills:
        lines.extend([f"  - {f}" for f in fills[:20]])
        if len(fills) > 20:
            lines.append(f"  - …(共 {len(fills)} 行, 完整见审计日志)")
    else:
        lines.append("  - 无成交行 (未开仓, 或 paper 撮合明细 v1 口径不可解析 —— 诚实标注)")
    if admitted_codes:
        lines.append("- admitted 标的收盘快照:")
        for c in admitted_codes:
            px = closes.get(c)
            lines.append(f"  - {c}: {f'{px:.2f}' if px else '不可得'}")
    compare_payload: dict[str, Any] | None = None
    try:
        from my_trader_pkg.intel.ebb.compare import build_compare, format_compare_md

        compare_payload = build_compare(cfg, today, xtdata=xtdata, now_fn=now_fn)
        lines.append("")
        lines.extend(format_compare_md(compare_payload))
    except Exception as exc:
        logger.warning("盘中对比未产出 (不阻断日报): %s", exc)
    lines.extend(
        [
            "",
            "> 成交/持仓明细以引擎审计日志为准, 独立账本文件化待 v1.5;",
            "> 本子系统为仿真研究域, 永不接真钱通道;",
            "> 2026-08-22 起非退潮分歧日同样跑盘中观察, 并与三级池对比。",
        ]
    )
    report_md = "\n".join(lines) + "\n"
    cfg.ebb_dir.mkdir(parents=True, exist_ok=True)
    # R2-B8 (B8-1): 原子写 (md 文本, tmp+replace)
    import os as _os

    _tmp = cfg.ebb_dir / f".report_{stamp}.md.tmp.{_os.getpid()}"
    _tmp.write_text(report_md, encoding="utf-8")
    _os.replace(_tmp, cfg.ebb_dir / f"report_{stamp}.md")
    payload = {
        "date": today.isoformat(),
        "status": status,
        "day_mode": day_mode,
        "admitted_codes": admitted_codes,
        "fills_n": len(fills),
        "closes": closes,
        "compare": (compare_payload or {}).get("verdict") if compare_payload else None,
        "report_path": str(cfg.ebb_dir / f"report_{stamp}.md"),
        # 主批终态证据：缺失阶段/降级不得写 OK；compare 只是日报内嵌对照，不是本批收据。
        "skipped": skip is not None,
        "skip_reason": str((skip or {}).get("reason") or ""),
        "degraded": board_failure is not None
        or legacy_board_failure
        or (skip is None and primary is None),
        "artifact_status": artifact_status,
        "bad_artifacts": bad_artifacts,
    }
    logger.info("ebb 日报落盘: %s (%s)", payload["report_path"], status)
    return payload


def _write_slot_heartbeat(
    cfg: IntelConfig, today: _dt.date, *, status: str, reason: str = "", **fields: Any
) -> None:
    """标准排程入口的独立主心跳（不与 compare/日志共用收据）。"""
    from my_trader_pkg.intel.heartbeat import write_heartbeat

    write_heartbeat(
        "ebb_reconcile",
        data_dir=cfg.data_dir,
        date=today,
        status=status,
        reason=reason or "",
        **fields,
    )


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser(description="退潮分歧日收盘对账日报")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import ensure_basic_logging, _INTEL_BATCH_LOG_FORMAT

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        payload = build_report(cfg, today)
    except Exception:
        logger.exception("ebb reconcile 失败")
        _write_slot_heartbeat(cfg, today, status="failed", reason="exception")
        return 1
    if payload.get("skipped"):
        status = "skipped"
    elif payload.get("degraded"):
        status = "degraded"
    else:
        status = "ok"
    _write_slot_heartbeat(
        cfg,
        today,
        status=status,
        reason=str(payload.get("skip_reason") or ""),
        admitted_n=len(payload.get("admitted_codes") or []),
        fills_n=int(payload.get("fills_n") or 0),
    )
    print(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


__all__ = ["build_report", "fetch_close_prices", "main"]


if __name__ == "__main__":
    import sys

    sys.exit(main())
