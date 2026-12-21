"""策略生命周期闭环（策略库 SPEC §8，S4）—— 晋级门槛机械函数 + 现役首轮普查.

分工（SPEC §8-1/8-2）:
- **晋级三闸**（``evaluate_promotion``）: 纯机械判定, 输入显式参数化 ——
  回测→paper (pool_backtest 对照超额 ≥ 0) / paper→SIM (健康无枯竭 + 最小样本
  交易日) / SIM→实盘 (A5 增益过 P5 门槛 + **人工签核, 永不自动化**)。
- **普查**（``run_strategy_census``）: registry 33 策略 × 运行证据扫描 →
  首轮观察名单（status 非 active, 或「应跑支线无运行证据」）。

健康/漂移监控（strategy_health_monitor / strategy_drift_monitor）是进程内
实时件、无历史落盘 —— 普查不伪造其结论, 只聚合既有运行产物
（paper 报告 / ebb 池 / mc 系列池）; 监控告警由 ``evaluate_promotion`` 的
``health_alerts`` 入参显式喂入。

SIM→实盘闸与 A5 衔接: ``read_p5_threshold_audit`` 读 agent_eval_summary 的
``p5_threshold_audit``（增益判定与门槛判定永远人工, SPEC §16 A5）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any
from my_trader_pkg.common.tz_utils import cn_trading_day

logger = logging.getLogger("strategy_support.lifecycle")

MIN_SAMPLE_TRADING_DAYS = 20
"""paper→SIM 最小样本交易日（与 P5 二十交易日重标纪律同源, SPEC §8-1）。"""


class Stage(str, Enum):
    """生命周期阶段（SPEC §8 流水线）。"""

    BACKTEST = "backtest"
    PAPER = "paper"
    SIM = "sim"
    LIVE = "live"


_STAGE_ORDER = (Stage.BACKTEST, Stage.PAPER, Stage.SIM, Stage.LIVE)


@dataclass(frozen=True)
class GateResult:
    """单闸判定: passed + 失败原因（通过时 reason=""）。"""

    gate: str
    passed: bool
    reason: str = ""


@dataclass(frozen=True)
class PromotionAssessment:
    """晋级评估结论: 全闸通过才 passed=True; reasons 汇总失败原因。"""

    strategy_id: str
    from_stage: Stage
    to_stage: Stage
    passed: bool
    gates: list[GateResult] = field(default_factory=list)

    @property
    def reasons(self) -> list[str]:
        return [g.reason for g in self.gates if not g.passed and g.reason]


def evaluate_promotion(
    strategy_id: str,
    *,
    from_stage: Stage,
    backtest_excess_pct: float | None = None,
    health_alerts: list[str] | None = None,
    sample_days: int | None = None,
    health_history_complete: bool | None = None,
    eval_oos_pass: bool | None = None,
    human_signoff: bool = False,
) -> PromotionAssessment:
    """晋级机械判定（纯函数; 各闸输入由调用方从对应权威产物喂入）。

    - backtest→paper: ``backtest_excess_pct``（pool_backtest 对照超额）≥ 0;
    - paper→sim: ``health_alerts`` 为空 且 ``sample_days`` ≥ 20;
    - sim→live: ``eval_oos_pass``（A5/P5 门槛）为真 且 ``human_signoff`` 为真
      —— 人工签核是最后一公里, 永不自动化（Agent SPEC 边界三）。
    """
    to_stage = _next_stage(from_stage)
    gates: list[GateResult] = []
    if to_stage == Stage.PAPER:
        gates.append(
            GateResult(
                "backtest_excess",
                backtest_excess_pct is not None and backtest_excess_pct >= 0.0,
                ""
                if backtest_excess_pct is not None and backtest_excess_pct >= 0.0
                else f"对照组超额 {backtest_excess_pct!r} 缺失或为负 (须 ≥ 0)",
            )
        )
    elif to_stage == Stage.SIM:
        alerts = health_alerts or []
        gates.append(
            GateResult("health_no_alerts", not alerts, f"健康告警未清: {alerts}" if alerts else "")
        )
        days = sample_days or 0
        gates.append(
            GateResult(
                "min_sample_days",
                days >= MIN_SAMPLE_TRADING_DAYS,
                f"样本交易日 {days} < {MIN_SAMPLE_TRADING_DAYS}",
            )
        )
        if health_history_complete is not None:
            gates.append(
                GateResult(
                    "health_history_complete",
                    health_history_complete is True,
                    "健康历史未覆盖完整样本窗口" if not health_history_complete else "",
                )
            )
    elif to_stage == Stage.LIVE:
        gates.append(
            GateResult(
                "eval_oos_p5",
                eval_oos_pass is True,
                "A5 增益未过 P5 门槛 (或无评估产物)",
            )
        )
        gates.append(GateResult("human_signoff", human_signoff is True, "缺人工签核 (永不自动)"))
    else:
        raise ValueError(f"{from_stage!r} 无下一阶段可晋级")
    passed = all(g.passed for g in gates)
    return PromotionAssessment(strategy_id, from_stage, to_stage, passed, gates)


def _next_stage(stage: Stage) -> Stage:
    try:
        return _STAGE_ORDER[_STAGE_ORDER.index(stage) + 1]
    except IndexError as exc:
        raise ValueError(f"{stage!r} 已是最高阶段") from exc


def read_p5_threshold_audit(report_path: Path) -> dict[str, Any] | None:
    """读最新 agent_eval_summary 的 p5_threshold_audit（缺失/损坏 → None）。

    返回结构以 A5 产物为准; SIM→实盘闸把 ``passed`` 全绿 + 人工签核作为
    ``eval_oos_pass`` 的喂入依据。判定永远人工, 本函数只做机械读取。
    """
    try:
        payload = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("agent_eval_summary 读取失败: %s %r", report_path.name, e)
        return None
    audit = payload.get("p5_threshold_audit")
    return audit if isinstance(audit, dict) else None


# ---- 首轮普查（SPEC §8-2 裁决: 现役 33 策略健康/漂移普查 → 观察名单） ----

# 各策略「应有的运行证据形态」（与 S1 分型清单同源维护）:
#   paper   = paper_portfolio 日报 strategies[].name
#   ebb     = ebb 中级池产物（ebb 三策略纸面链）
#   mc      = mc 系列池产物（momentum_confirm SIM 链）
#   opt_in  = 显式 env 开启才跑（remote 4 变体）, 无产物不算异常
#   env_deploy = MT_ENGINE_STRATEGIES 按需装配（unbound 引擎策略）, 无常态产物
_EXPECTED_EVIDENCE_PAPER = frozenset(
    {
        "my_ema_cross",
        "macd_cross",
        "atr_trailing_stop",
        "bollinger_breakout",
        "donchian_turning_point",
        "event_driven",
        "ml_enhanced_trend",
    }
)
_EXPECTED_EVIDENCE_EBB = frozenset({"tick_momentum", "orb_breakout", "limit_up_chaser"})
_EXPECTED_EVIDENCE_MC = frozenset({"momentum_confirm"})


def _expected_evidence(strategy_id: str, remote_ids: frozenset[str]) -> str:
    if strategy_id in _EXPECTED_EVIDENCE_PAPER:
        return "paper"
    if strategy_id in _EXPECTED_EVIDENCE_EBB:
        return "ebb"
    if strategy_id in _EXPECTED_EVIDENCE_MC:
        return "mc"
    if strategy_id in remote_ids:
        return "opt_in"
    return "env_deploy"


def _scan_paper_evidence(data_dir: Path) -> dict[str, str]:
    """paper_portfolio 日报 → {strategy_name: 最新日期 YYYYMMDD}。"""
    out: dict[str, str] = {}
    for p in sorted((data_dir / "paper_portfolio").glob("paper_*.json")):
        stamp = p.stem.removeprefix("paper_")
        try:
            payload = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后跳过该日报
            logger.debug("paper 日报读取失败, 跳过: %s %r", p.name, e)
            continue
        for s in payload.get("strategies") or []:
            name = str(s.get("name") or "")
            if name:
                out[name] = max(out.get(name, ""), stamp)
    return out


def _scan_dir_recent(data_dir: Path, sub: str, pattern: str, within_days: int = 7) -> bool:
    """目录树内 pattern 产物是否有近 within_days 天文件（ebb/mc 证据形态, rglob 含子目录）。"""
    import re

    cutoff = (cn_trading_day() - _dt.timedelta(days=within_days)).strftime("%Y%m%d")
    pat = re.compile(pattern)
    base = data_dir / sub
    if not base.is_dir():
        return False
    for f in base.rglob("*"):
        m = pat.search(f.name)
        if m and m.group(1) >= cutoff:
            return True
    return False


def run_strategy_census(data_dir: Path) -> dict[str, Any]:
    """现役策略首轮普查 → census dict（含观察名单; 只读, 不改 registry）。

    观察名单判据: status != active, 或「应有证据形态的支线无近期产物」
    （该跑没跑 = 治理关注点）。opt_in / env_deploy 无产物不算异常。
    """
    from my_trader_pkg.strategy_support.strategy_evidence import strategy_version

    # 下方 backtest_entries 导入即触发 strategies 包初始化 (_register_all 壳灌入)
    from strategies.backtest_entries import ensure_all_backtest_registered
    from strategies.registry import StrategyStatus, get_registry
    from strategies.remote.registry import REMOTE_STRATEGY_REGISTRY

    ensure_all_backtest_registered()
    registry = get_registry()
    remote_ids = frozenset(REMOTE_STRATEGY_REGISTRY)
    paper_ev = _scan_paper_evidence(data_dir)
    ebb_recent = _scan_dir_recent(data_dir, "ebb", r"mid_pool_(\d{8})")
    mc_recent = _scan_dir_recent(data_dir, "momentum_confirm", r"(?:series_\d+|advanced)_(\d{8})")

    rows: list[dict[str, Any]] = []
    observation: list[str] = []
    for sid in sorted(registry):
        e = registry[sid]
        expected = _expected_evidence(sid, remote_ids)
        if expected == "paper":
            found, detail = (
                bool(paper_ev.get(sid)),
                paper_ev.get(sid, ""),
            )
        elif expected == "ebb":
            found, detail = ebb_recent, "ebb mid_pool 近 7 日" if ebb_recent else "无近期产物"
        elif expected == "mc":
            found, detail = mc_recent, "mc 系列/高级池近 7 日" if mc_recent else "无近期产物"
        elif expected == "opt_in":
            found, detail = True, "opt-in (无常态产物要求)"
        else:
            found, detail = True, "env 按需装配 (无常态产物要求)"
        status = e.status.value if isinstance(e.status, StrategyStatus) else str(e.status)
        flags: list[str] = []
        if status != StrategyStatus.ACTIVE.value:
            flags.append(f"status={status}")
        if not found:
            flags.append(f"missing_evidence={expected}")
        if flags:
            observation.append(f"{sid} ({'; '.join(flags)})")
        rows.append(
            {
                "id": sid,
                "strategy_version": strategy_version(sid),
                "pool_binding": e.pool_binding.value,
                "status": status,
                "expected_evidence": expected,
                "evidence_found": found,
                "evidence_detail": detail,
                "flags": flags,
            }
        )
    return {
        "date": cn_trading_day().isoformat(),
        "strategies_n": len(rows),
        "active_n": sum(1 for r in rows if r["status"] == "active"),
        "observation_list": observation,
        "strategies": rows,
        "note": "首轮普查 (SPEC §8-2 裁决): 健康/漂移监控为进程内实时件无历史落盘, "
        "本普查聚合既有运行产物; 监控告警经 evaluate_promotion.health_alerts 显式喂入。",
    }


CENSUS_ARTIFACT_DIRNAME = "strategy_census"
"""普查产物目录名（data_dir 下）。读者 ``intel.promotion_feed._load_census_path`` 同源。"""


def write_strategy_census(data_dir: Path, census: dict[str, Any]) -> Path:
    """落盘普查产物 → 返回产物路径。**唯一写方**（批与 CLI 共用, 禁第二份实现）。

    2026-09-18 缺陷修复: 此前只有 ``scripts/run_strategy_census.py`` 会落盘, 而
    **计划任务走的是 ``run_batch --batch census``**（见 ``intel_tasks/intel_census.bat``）
    —— 该分支只把 ``run_strategy_census()`` 的返回值拿去拼 message/stats, **从不落盘**
    ⇒ 周批每周跑、``LastResult=0``、日志正常完成, 产物却停在 2026-08-26（实测三周）;
    读者 ``promotion_feed`` 取目录里最新文件并视为有效 ⇒ **长期吃陈旧普查**。
    两侧判据（任务级看退出码 / watchdog 看心跳）都看不见, 只有产出维度能抓。

    **SB1-F3 原子写契约**（保留, 勿退化）: 临时文件 + ``Path.replace`` ⇒ 下游按日
    读取要么全有要么全无。直接 ``write_text`` 中断会留残缺 JSON, 而**当日产物即坏**
    且下游读取无校验。
    """
    out_dir = Path(data_dir) / CENSUS_ARTIFACT_DIRNAME
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"strategy_census_{str(census['date']).replace('-', '')}.json"
    tmp_path = out_path.with_suffix(".json.tmp")
    tmp_path.write_text(
        json.dumps(census, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    tmp_path.replace(out_path)
    return out_path


__all__ = [
    "CENSUS_ARTIFACT_DIRNAME",
    "MIN_SAMPLE_TRADING_DAYS",
    "GateResult",
    "PromotionAssessment",
    "Stage",
    "evaluate_promotion",
    "read_p5_threshold_audit",
    "run_strategy_census",
    "write_strategy_census",
]
