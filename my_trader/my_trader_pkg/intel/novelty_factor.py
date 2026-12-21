"""P2.3 新颖度/发酵度因子有效性 (历史近邻 vs 事后收益).

P1 已弃 Qdrant 进程, 近邻权威 = MiniLM 384 + numpy 余弦 (``intel.cluster``).
本模块不加载模型、不连行情: 调用方注入 (novelty, fermentation, fwd_ret)
行, 输出 Spearman IC. 样本不足不编造结论.
"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.intel.calibrate import _MIN_DAYS
from my_trader_pkg.intel.cluster import _SIM_THRESHOLD
from my_trader_pkg.intel.scoring import four_q
from my_trader_pkg.intel.validate import spearman as _spearman

_MIN_ROWS = 8


def neighbor_novelty(
    *,
    nearest_sim: float | None,
    last_seen_days: int | None,
    novelty_known: bool = True,
) -> float:
    """近邻相似度 + last_seen_days → 四问新颖度 (与生产 four_q 同口径).

    nearest_sim ≥ cluster 阈值视为同事件冷饭, last_seen_days 按 30 日切桶.
    """
    if nearest_sim is not None and nearest_sim >= _SIM_THRESHOLD:
        days = 0 if last_seen_days is None else min(last_seen_days, 30)
        return four_q(
            _dummy_verdict(),
            theme_id="x",
            evidence_count=1,
            theme_nodes=10,
            novelty_days=days,
            novelty_known=True,
        )["novelty"]
    return four_q(
        _dummy_verdict(),
        theme_id="x",
        evidence_count=1,
        theme_nodes=10,
        novelty_days=last_seen_days,
        novelty_known=novelty_known,
    )["novelty"]


def _dummy_verdict() -> Any:
    from my_trader_pkg.intel.rules import RuleVerdict

    return RuleVerdict(
        is_noise=False,
        event_kind="测试",
        direction="利好",
        verifiability="预期型",
        magnitude="行业级",
        confidence=0.8,
    )


def evaluate_factor(rows: list[dict[str, float]]) -> dict[str, Any]:
    """新颖度/发酵度 vs 事后收益 IC.

    每行须含 novelty / fermentation / fwd_ret. 不改 config, 只出建议.
    """
    nov = [float(r["novelty"]) for r in rows]
    ferm = [float(r["fermentation"]) for r in rows]
    rets = [float(r["fwd_ret"]) for r in rows]
    out: dict[str, Any] = {
        "sample_n": len(rows),
        "conclusion_ready": len(rows) >= _MIN_ROWS,
        "neighbor_backend": "minilm_numpy",  # 不是 Qdrant
        "sim_threshold": _SIM_THRESHOLD,
    }
    if len(rows) < _MIN_ROWS:
        out["verdict"] = f"样本不足 ({len(rows)}/{_MIN_ROWS}), 不产出因子结论"
        return out

    # B3 (2026-09-09 轮 8 钉子): 常数列 (无方差) 的 Spearman IC 不可定义
    # (分母为零, 数值退化为伪正/伪负) —— 豁免该维度, 不参与正/负判定。
    def _flat(xs: list[float]) -> bool:
        return len({round(x, 6) for x in xs}) <= 1

    flat = [k for k, xs in (("novelty", nov), ("fermentation", ferm)) if _flat(xs)]
    active = {k: xs for k, xs in (("novelty", nov), ("fermentation", ferm)) if not _flat(xs)}
    for k, xs in active.items():
        out[f"ic_{k}"] = round(_spearman(xs, rets), 4)
    pos = [k for k in active if out[f"ic_{k}"] > 0]
    if flat:
        out["flat_dims"] = flat
        if not pos:
            out["verdict"] = (
                f"无方差维度 {flat} 豁免 (常数列 IC 不可定义); 余下维度 IC 均非正, 维持现状权重"
            )
        else:
            out["verdict"] = (
                f"无方差维度 {flat} 豁免 (常数列 IC 不可定义); "
                f"正 IC 维度 {pos} (须 ≥{_MIN_DAYS} 交易日样本外复核)"
            )
    elif not pos:
        out["verdict"] = "新颖度/发酵度 IC 均非正, 维持现状权重"
    else:
        out["verdict"] = f"正 IC 维度 {pos} (须 ≥{_MIN_DAYS} 交易日样本外复核)"
    return out


__all__ = ["evaluate_factor", "neighbor_novelty"]
