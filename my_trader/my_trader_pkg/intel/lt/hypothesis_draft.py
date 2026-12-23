"""长线逻辑假设「研究草稿」(AUD-20261211-lt-pool-audit 新增能力 L2-N1)。

生产事实 (2026-12-11 只读取证): lt.watch 48 条种子假设 EPS 三情景**全部为空**,
``lt_promote`` 12-01 批 100 只入围候选 95 只以 ``no_hypothesis`` 拒绝, 10-02 的
``lt_core`` 48 只全部门槛拒 —— 漏斗卡在「人工补假设」一步, 核心池结构性为空。

SPEC §6.3 与 :func:`stats_common.three_multiplier` 明文: EPS 三情景**人工录入、
禁止自动预测**。故本模块只做**研究待办 + 有出处的参考草稿**, 绝不写 ``lt_hypotheses``:

- ``lt_scan`` 当日成功后, 对「入围 (admitted) 且无活跃假设」的候选、以及「在池但
  假设缺 EPS 情景」的观察成员, 用**当批已校验的财务/行情因子**算一份参考草稿,
  写 ``lt_pools/drafts/lt_hypothesis_drafts_YYYYMMDD.json`` (原子替换, 不入库)。
- 草稿只是「把公开财报外推三年」的机械口径 (无估值扩张假设), 每个数字带算式与
  输入; 由研究员用 ``lt hypothesis adopt`` 核对/改写后**以人工身份**转正 (写操作者、
  走与 ``hypothesis add`` 同一事务与校验), 机器不代签。

草稿公式 (标定域初值, 与评分/门槛参数无关, 只影响参考值):
    g      = clip(营收 3 年 CAGR, 缺则净利同比, [-20%, +40%])
    中性   EPS_3y = EPS_全年 × (1+g)^3
    乐观   EPS_3y = EPS_全年 × (1+min(max(1.5g, g), 50%))^3
    悲观   EPS_3y = EPS_全年 × (1+min(0.3g, g))^3
    PE_target = clip(当前 PE, [5, 60]) (无估值扩张); PE_bear = 0.7 × PE_target
EPS 缺失/非正 (亏损) 或增速全缺 → 不起草, 只进待办 (``reason`` 写明须人工研究)。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.stats_common import three_multiplier

logger = logging.getLogger("intel.lt.hypothesis_draft")

DRAFT_METHOD = "fin_extrapolation_v1"
GROWTH_MIN, GROWTH_MAX = -0.20, 0.40
BULL_GROWTH_MAX = 0.50
PE_MIN, PE_MAX = 5.0, 60.0
PE_BEAR_RATIO = 0.7
DRAFT_DISCLAIMER = (
    "机器参考草稿: 公开财报机械外推, 非盈利预测、非投资建议; 不得自动写入 lt_hypotheses, "
    "须研究员核对后经 `lt hypothesis adopt` 以人工身份录入 (SPEC §6.3 人工录入纪律)。"
)


def _finite(x: Any) -> float | None:
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return None
    v = float(x)
    return v if math.isfinite(v) else None


def draft_scenarios(fin: dict[str, Any], price: float | None) -> dict[str, Any]:
    """单票参考草稿; 不可起草时 ``{"draftable": False, "reason": ...}``。"""
    eps = _finite(fin.get("eps"))
    if eps is None:
        return {"draftable": False, "reason": "eps_missing"}
    if eps <= 0:
        return {"draftable": False, "reason": "eps_non_positive"}
    cagr = _finite(fin.get("rev_3y_cagr"))
    yoy = _finite(fin.get("np_yoy"))
    raw_g, g_source = (cagr, "rev_3y_cagr") if cagr is not None else (yoy, "np_yoy")
    if raw_g is None:
        return {"draftable": False, "reason": "growth_missing"}
    g = min(GROWTH_MAX, max(GROWTH_MIN, raw_g))
    # 乐观 +0.5|g|、悲观 -0.7|g| (正增速即 1.5g / 0.3g); |g| 取 5% 下限, 负增速也拉开三情景
    spread = max(abs(g), 0.05)
    g_bull = min(g + 0.5 * spread, BULL_GROWTH_MAX)
    g_bear = g - 0.7 * spread
    px = _finite(price)
    if px is None or px <= 0:
        return {"draftable": False, "reason": "price_missing"}
    pe_now = px / eps
    pe_target = round(min(PE_MAX, max(PE_MIN, pe_now)), 2)
    pe_bear = round(pe_target * PE_BEAR_RATIO, 2)
    eps_neutral = round(eps * (1 + g) ** 3, 4)
    eps_bull = round(eps * (1 + g_bull) ** 3, 4)
    eps_bear = round(eps * (1 + g_bear) ** 3, 4)
    upside = three_multiplier(
        eps_bull=eps_bull,
        eps_neutral=eps_neutral,
        eps_bear=eps_bear,
        pe_target=pe_target,
        pe_bear=pe_bear,
        price=px,
    )
    return {
        "draftable": True,
        "method": DRAFT_METHOD,
        "eps_bull": eps_bull,
        "eps_neutral": eps_neutral,
        "eps_bear": eps_bear,
        "pe_target": pe_target,
        "pe_bear": pe_bear,
        "upside_pct": upside,
        "inputs": {
            "eps": round(eps, 4),
            "eps_basis": fin.get("eps_basis"),
            "fin_report_period": fin.get("fin_report_period"),
            "growth_raw": round(raw_g, 4),
            "growth_source": g_source,
            "growth_used": round(g, 4),
            "growth_bull": round(g_bull, 4),
            "growth_bear": round(g_bear, 4),
            "price": round(px, 4),
            "pe_now": round(pe_now, 2),
        },
    }


def build_drafts(
    packed: dict[str, Any],
    *,
    candidates: list[dict[str, Any]],
    active_hypothesis_codes: set[str],
    watch_missing_eps: dict[str, str],
) -> list[dict[str, Any]]:
    """研究待办清单 (按初筛分降序): 入围无假设候选 + 观察池缺 EPS 成员。

    ``candidates``: ``[{"code", "score", "path_type"}]`` (lt_scan 当批 admitted, 已按分排序);
    ``watch_missing_eps``: ``{code: hypothesis_id}`` (观察池/核心池在池但假设三情景为空)。
    """
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _one(code: str, kind: str, extra: dict[str, Any]) -> None:
        if code in seen:
            return
        seen.add(code)
        pack = packed.get(code)
        factors = (pack or {}).get("factors") or {}
        fin = factors.get("fin") or {}
        pf = factors.get("pf") or {}
        pos = factors.get("pos") or {}
        draft = (
            draft_scenarios(fin, pf.get("price"))
            if pack
            else {
                "draftable": False,
                "reason": "no_factor_pack",
            }
        )
        rows.append(
            {
                "code": code,
                "worklist": kind,
                **extra,
                "research_attention": {
                    "report_count": pos.get("report_count"),
                    "institution_ratio": pos.get("institution_ratio"),
                },
                "draft": draft,
            }
        )

    for cand in candidates:
        code = str(cand["code"])
        if code in active_hypothesis_codes:
            continue
        _one(
            code,
            "primary_no_hypothesis",
            {"score": cand.get("score"), "path_type": cand.get("path_type") or ""},
        )
    for code, hid in sorted(watch_missing_eps.items()):
        _one(code, "watch_missing_eps", {"hypothesis_id": hid})
    return rows


def gate_preview(draft: dict[str, Any], cfg: Any) -> dict[str, Any]:
    """草稿空间对核心/观察门槛的**上界**预判 (L2-05 裁决: 分批人工录入的排序依据)。

    只按草稿自身 PE 算; 核心池实跑还会用行业中位/自身 80 分位封顶 PE 并要求二签,
    故 ``core_ok`` 只表示「值得先审」, 不代表必然入核心。
    """
    up = draft.get("upside_pct") or {}
    neutral, bear = _finite(up.get("neutral")), _finite(up.get("bear"))
    core_ok = (
        neutral is not None
        and bear is not None
        and neutral >= float(cfg.lt_core_upside_min_pct)
        and bear >= float(cfg.lt_core_downside_max_pct)
    )
    watch_ok = neutral is not None and neutral >= float(cfg.lt_watch_upside_min_pct)
    return {"core_ok": core_ok, "watch_ok": watch_ok}


def _review_rank(row: dict[str, Any]) -> tuple[int, float]:
    gp = row.get("gate_preview") or {}
    tier = 0 if gp.get("core_ok") else 1 if gp.get("watch_ok") else 2
    score = _finite(row.get("score"))
    return tier, -(score if score is not None else float("-inf"))


def render_review_sheet(biz_date: _dt.date, rows: list[dict[str, Any]], cfg: Any) -> str:
    """人工审阅表 (Markdown): 草稿可过核心门槛者在前, 同档按初筛分降序。"""
    ordered = sorted(rows, key=_review_rank)
    core_n = sum(1 for r in rows if (r.get("gate_preview") or {}).get("core_ok"))
    lines = [
        f"# 长线假设审阅表 {biz_date.isoformat()}",
        "",
        f"> {DRAFT_DISCLAIMER}",
        "",
        f"- 待办 {len(rows)} 只，可起草 {sum(1 for r in rows if r['draft'].get('draftable'))} 只，"
        f"草稿自身过核心门槛（中性 ≥{cfg.lt_core_upside_min_pct:g}% 且悲观 "
        f"≥{cfg.lt_core_downside_max_pct:g}%）{core_n} 只。",
        f"- 建议先审「核心」档，凑足核心池下限 {cfg.lt_core_min} 只；核心池实跑还会封顶 PE 并要求二签。",
        "- 录入：`python -m my_trader_pkg.intel.lt.cli hypothesis adopt --code <代码> "
        f"--draft-date {biz_date.strftime('%Y%m%d')} --thesis <投资逻辑> [人工改写的 EPS/PE]`",
        "",
        "| 档 | 代码 | 来源 | 初筛分 | 增速(用/源) | EPS 中性/乐观/悲观 | PE 目标/悲观 | 空间 中性/悲观 % | 备注 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in ordered:
        d = r["draft"]
        gp = r.get("gate_preview") or {}
        tier = "核心" if gp.get("core_ok") else "观察" if gp.get("watch_ok") else "-"
        if not d.get("draftable"):
            lines.append(
                f"| - | {r['code']} | {r['worklist']} | {r.get('score', '')} | | | | | "
                f"须人工研究：{d.get('reason')} |"
            )
            continue
        inp, up = d.get("inputs") or {}, d.get("upside_pct") or {}
        lines.append(
            f"| {tier} | {r['code']} | {r['worklist']} | {r.get('score', '')} | "
            f"{inp.get('growth_used')}/{inp.get('growth_source')} | "
            f"{d['eps_neutral']}/{d['eps_bull']}/{d['eps_bear']} | {d['pe_target']}/{d['pe_bear']} | "
            f"{up.get('neutral')}/{up.get('bear')} | 报告期 {inp.get('fin_report_period')} |"
        )
    return "\n".join(lines) + "\n"


def review_sheet_path(lt_dir: Path, biz_date: _dt.date) -> Path:
    return Path(lt_dir) / "drafts" / f"lt_hypothesis_review_{biz_date.strftime('%Y%m%d')}.md"


def drafts_path(lt_dir: Path, biz_date: _dt.date) -> Path:
    return Path(lt_dir) / "drafts" / f"lt_hypothesis_drafts_{biz_date.strftime('%Y%m%d')}.json"


def write_drafts(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    packed: dict[str, Any],
    admitted: list[dict[str, Any]],
) -> dict[str, Any]:
    """lt_scan 成功后调用: 生成并原子写研究待办/草稿文件; 返回 stats 摘要。"""
    from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text

    hyps = st.lt_hypotheses_list(status="active")
    active_codes = {str(h["code"]) for h in hyps}
    by_id = {str(h["hypothesis_id"]): h for h in hyps}
    watch_missing: dict[str, str] = {}
    # 观察池与核心池成员都按条目绑定 id 取假设 (独审 IA3-05), 两层都要列入待办
    pool_entries = [
        e for layer in ("watch", "core") for e in st.lt_pool_entries(layer=layer, active_only=True)
    ]
    for entry in pool_entries:
        hid = str(entry.get("hypothesis_id") or "")
        hyp = by_id.get(hid)
        if hyp is None or hyp.get("eps_neutral") is None or hyp.get("pe_target") is None:
            watch_missing[str(entry["code"])] = hid
    rows = build_drafts(
        packed,
        candidates=admitted,
        active_hypothesis_codes=active_codes,
        watch_missing_eps=watch_missing,
    )
    for row in rows:
        if row["draft"].get("draftable"):
            row["gate_preview"] = gate_preview(row["draft"], cfg)
    path = drafts_path(cfg.lt_dir, biz_date)
    path.parent.mkdir(parents=True, exist_ok=True)
    drafted = sum(1 for r in rows if r["draft"].get("draftable"))
    core_ok_n = sum(1 for r in rows if (r.get("gate_preview") or {}).get("core_ok"))
    atomic_write_json(
        path,
        {
            "date": biz_date.isoformat(),
            "meta": {
                "engine": "lt.hypothesis_draft",
                "method": DRAFT_METHOD,
                "disclaimer": DRAFT_DISCLAIMER,
                "adopt_cli": "python -m my_trader_pkg.intel.lt.cli hypothesis adopt "
                "--code <code> --draft-date YYYYMMDD --thesis <投资逻辑> "
                "[--eps-neutral <人工值> ... | --accept-draft-values]",
            },
            "counts": {"worklist_n": len(rows), "drafted_n": drafted, "core_ok_n": core_ok_n},
            "items": rows,
        },
    )
    sheet = review_sheet_path(cfg.lt_dir, biz_date)
    atomic_write_text(sheet, render_review_sheet(biz_date, rows, cfg))
    return {
        "path": str(path),
        "review_sheet": str(sheet),
        "worklist_n": len(rows),
        "drafted_n": drafted,
        "core_ok_n": core_ok_n,
    }


def load_draft(lt_dir: Path, draft_date: _dt.date, code: str) -> dict[str, Any] | None:
    """读某日草稿文件中单票草稿 (``draftable`` 才返回); 文件/条目缺失 → None。

    文件存在却读不出 (权限/坏 JSON) 原样抛 ``OSError``/``ValueError``, 由调用方报错,
    不与「没有草稿」混为一谈。
    """
    import json

    path = drafts_path(lt_dir, draft_date)
    if not path.exists():  # 只有「不存在」算无草稿; 权限等错误由 exists/read_text 上抛
        return None
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):  # 顶层被篡改/截断成非对象 = 无可用草稿 (IA2-06)
        return None
    items = payload.get("items") or []
    if not isinstance(items, list):  # 独审 IA3-04: 结构损坏是坏读, 不是「无草稿」
        raise ValueError(f"草稿 items 非列表: {type(items).__name__}")
    for item in items:
        if isinstance(item, dict) and str(item.get("code")) == code:
            draft = item.get("draft") or {}
            return draft if draft.get("draftable") else None
    return None


__all__ = [
    "DRAFT_DISCLAIMER",
    "DRAFT_METHOD",
    "build_drafts",
    "draft_scenarios",
    "drafts_path",
    "gate_preview",
    "load_draft",
    "render_review_sheet",
    "review_sheet_path",
    "drafts_after_scan",
    "write_drafts",
]


def drafts_after_scan(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    packed: dict[str, Any],
    entries: list[dict[str, Any]],
    historical_date: _dt.date | None,
) -> dict[str, Any]:
    """lt_scan 发布后写研究待办/参考草稿 (L2-N1); 失败只留痕, 不改初筛结论。"""
    if historical_date is not None:
        return {"skipped": "historical"}
    admitted = [
        {
            "code": e["code"],
            "score": e["reviews"]["lt_scan"]["score"],
            "path_type": e["reviews"]["lt_scan"]["path_type"],
        }
        for e in entries
        if e["final"]["admitted"]
    ]
    try:
        return write_drafts(cfg, st, biz_date, packed, admitted)
    except Exception as exc:  # 草稿是研究辅助产物, 不得拖垮已发布的初筛
        logger.warning("lt 假设草稿生成失败 (不影响初筛): %s", str(exc)[:160])
        return {"error": str(exc)[:200]}
