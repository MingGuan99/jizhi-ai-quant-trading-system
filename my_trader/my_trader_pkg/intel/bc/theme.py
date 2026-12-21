"""bc 题材归属与位次（2026-09-22 v1.19 抽取：消除「同语义双实现」）。

**为什么独立成模块**：本模块的三件事此前内联在 ``bc.pools.run_bc_scan`` 里，
而 ``research.bc_pool_rebuild``（PIT 逐日重建，供 NT 回测消费）需要**同一口径**
重算。若在回放里复刻一遍即为「同语义双实现」（``.trae/rules/authority_sources.md``
禁止）⇒ 抽取为独立权威家，生产与回放共用。

口径说明：
- **行业唯一口径**（2026-12-03 用户裁决 R1）：申万一级，来源是行情包封包时取到的全市场
  映射（数据集 ``industry_sw1``）。行情包涨停行的行业由同一份映射填写，三级取值
  「当日涨停行 → 前一日涨停行 → 包内全市场映射」因此同口径；涨停池文档（东财二级）
  不再作为行业来源，也不参与题材首日比较（见 :func:`drop_document_industry`）。
- **题材归属** ``industry_with_source``：按上面三级取值，并返回来源
  （``zt_today`` / ``zt_prev`` / ``universe_map``）供审计。
- **位次**：域 = 当日涨停码 ∪ 断板码；按**昨日连板高度**降序取位次；昨日无板
  （``height < 1``）**不产位次**（首板票不参与「龙头」判定）—— 并列取代码升序（稳定 / 幂等）。
- **题材首日**：纯函数家在 ``scan_helpers._is_theme_first_day``（只拿同口径前一日行业集合
  比较，不可判返回 ``None``）；本模块 :func:`theme_first_day` 只加「规则只约束当日涨停票」
  这一适用面，生产与回放共用这一个入口。
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

__all__ = [
    "REASON_NEW_LISTING_UNCLASSIFIED",
    "INDUSTRY_SOURCE_PREV_ZT",
    "INDUSTRY_SOURCE_UNIVERSE",
    "INDUSTRY_SOURCE_ZT",
    "PrevIndustries",
    "UniverseIndustry",
    "drop_document_industry",
    "industry_gap_report",
    "industry_missing_stats",
    "industry_of",
    "listing_window",
    "industry_with_source",
    "prev_industry_set",
    "theme_first_day",
    "theme_rank_map",
    "universe_industry",
    "universe_notes",
]

#: 条目 ``industry_source`` 受控取值（同一口径的三级来源）
INDUSTRY_SOURCE_ZT = "zt_today"
INDUSTRY_SOURCE_PREV_ZT = "zt_prev"
INDUSTRY_SOURCE_UNIVERSE = "universe_map"
#: 前一日涨停行缺行业、但上市日证实为未分类新股的 input_gaps 原因码（N-1）
REASON_NEW_LISTING_UNCLASSIFIED = "new_listing_unclassified"
#: 行情包 ``industry_sw1`` 的可用性三态（与封包侧 ``limit_inputs`` 同值），另加三种消费侧态：
#: ``MISSING`` = 包内没有该数据集（旧包/历史包/未走行情包），``INVALID`` = 行形态非法，
#: ``STALE`` = 观察行业务日不是本次扫描业务日（不拿别日映射充当日口径）。
_USABLE = frozenset({"AVAILABLE", "PARTIAL"})


class PrevIndustries(frozenset[str]):
    """前一交易日涨停的同口径行业集合，另带 ``missing_n``：取不到行业的涨停行只数。

    ``missing_n > 0`` 时，当日票行业不在集合里也不能断言「题材首日」——缺行业的那几只
    可能正与它同属一个行业，判据按保守口径返回不可判（见 ``_is_theme_first_day``）。

    ``new_listing_unclassified`` 是例外：缺行业的原因是「新股尚未被申万分类」且上市日已
    由行情包 ``instrument_detail.OpenDate`` 证实在窗口内，这类行不计 ``missing_n``（它们
    还没有行业，不可能与当日票同属某行业），单列留痕 ``{code: 上市自然日数}``。上市日
    未知或超窗的缺行业行仍计 ``missing_n``（fail closed，N-1 修复）。
    """

    missing_n: int
    new_listing_unclassified: dict[str, int]

    def __new__(
        cls,
        names: Iterable[str],
        missing_n: int = 0,
        new_listing_unclassified: Mapping[str, int] | None = None,
    ) -> PrevIndustries:
        obj = super().__new__(cls, names)
        obj.missing_n = missing_n
        obj.new_listing_unclassified = dict(new_listing_unclassified or {})
        return obj


@dataclass(frozen=True)
class UniverseIndustry:
    """包内全市场申万一级映射的消费视图（键为裸六位码）。"""

    status: str
    by_code: Mapping[str, str] = field(default_factory=dict)
    source_observed_at: str = ""
    covered_n: int = 0
    expected_n: int = 0

    @property
    def usable(self) -> bool:
        return self.status in _USABLE and bool(self.by_code)

    def evidence(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "source": "qmt_sw1_sector",
            "source_observed_at": self.source_observed_at,
            "covered_n": self.covered_n,
            "expected_n": self.expected_n,
        }


def universe_industry(rows: Any, business_day: str) -> UniverseIndustry:
    """``industry_sw1`` 数据集行 → 消费视图；缺席、形态非法或业务日不符都不可用，不猜。

    ``business_day`` 为扫描业务日（ISO）：观察行 ``biz_date`` 必须与之相等。
    """
    if rows is None:
        return UniverseIndustry("MISSING")
    if not isinstance(rows, list) or not all(isinstance(row, Mapping) for row in rows):
        return UniverseIndustry("INVALID")
    observations = [row for row in rows if row.get("record_type") == "observation"]
    members = [row for row in rows if row.get("record_type") == "member"]
    if len(observations) != 1 or len(observations) + len(members) != len(rows):
        return UniverseIndustry("INVALID")
    head = observations[0]
    if str(head.get("biz_date") or "") != business_day:
        return UniverseIndustry("STALE")
    by_code: dict[str, str] = {}
    for row in members:
        code, name = str(row.get("code") or ""), str(row.get("industry") or "").strip()
        if not code or not name or code in by_code:
            return UniverseIndustry("INVALID")
        by_code[code] = name
    status = str(head.get("industry_status") or "")
    if status not in {*_USABLE, "UNAVAILABLE"} or (status in _USABLE) != bool(by_code):
        return UniverseIndustry("INVALID")
    return UniverseIndustry(
        status=status,
        by_code=by_code,
        source_observed_at=str(head.get("source_observed_at") or ""),
        covered_n=len(by_code),
        expected_n=int(head.get("expected_n") or 0),
    )


def drop_document_industry(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """涨停池文档只提供成员与盘中字段，不提供行业（文档是东财二级，非唯一口径）。"""
    return [{**row, "industry": ""} for row in rows]


def industry_with_source(
    code: str,
    zt_by_code: Mapping[str, Any],
    prev_zt_by_code: Mapping[str, Any],
    universe: UniverseIndustry | None = None,
) -> tuple[str, str]:
    """题材归属 + 来源：当日涨停行 → 前一日涨停行 → 包内全市场映射（三者同口径）。

    无归属返回 ``("", "")``；调用方按逐票输入缺口处理，不造默认行业。
    """
    today = str((zt_by_code.get(code) or {}).get("industry") or "").strip()
    if today:
        return today, INDUSTRY_SOURCE_ZT
    prev = str((prev_zt_by_code.get(code) or {}).get("industry") or "").strip()
    if prev:
        return prev, INDUSTRY_SOURCE_PREV_ZT
    mapped = str((universe.by_code if universe is not None else {}).get(code) or "").strip()
    if mapped:
        return mapped, INDUSTRY_SOURCE_UNIVERSE
    return "", ""


def industry_of(
    code: str,
    zt_by_code: Mapping[str, Any],
    prev_zt_by_code: Mapping[str, Any],
    universe: UniverseIndustry | None = None,
) -> str:
    """题材归属（只取行业名）；口径与来源见 :func:`industry_with_source`。"""
    return industry_with_source(code, zt_by_code, prev_zt_by_code, universe)[0]


def listing_window(market: Mapping[str, Any], params: Any) -> dict[str, Any]:
    """``prev_industry_set`` 的新股豁免入参：包内上市日（``list_days_ago``）+ 参数窗口（N-1）。"""
    return {
        "list_days_ago": market.get("list_days_ago") or {},
        "new_listing_days": params.new_listing_unclassified_days,
    }


def prev_industry_set(
    prev_rows: Iterable[Mapping[str, Any]],
    universe: UniverseIndustry | None,
    *,
    prev_known: bool,
    list_days_ago: Mapping[str, int] | None = None,
    new_listing_days: int = 0,
) -> PrevIndustries | None:
    """前一交易日涨停的同口径行业集合；不可判返回 ``None``。

    ``prev_known=False``（前一日涨停名单缺失且未被观察为零涨停）或前一日有涨停却一只
    都取不到行业时，集合不可判。部分行取不到行业时集合照常返回，缺失只数记在
    ``missing_n``（由判据保守处理并进 ``input_gaps``）。行业取值与当日同一份映射（行内
    行业由封包时同一映射填写，缺则查映射），不跨口径。

    新股例外（N-1）：缺行业行的上市自然日数（``list_days_ago``，行情包
    ``instrument_detail.OpenDate`` 算得）在 ``[0, new_listing_days]`` 内，视为「新股未分类」，
    不计 ``missing_n``，另记 ``new_listing_unclassified``。``list_days_ago`` 缺该码（上市日
    未知）或 ``new_listing_days <= 0`` 一律仍计缺失，禁止凭代码前缀猜新股。
    """
    if not prev_known:
        return None
    rows = list(prev_rows)
    resolved = [
        industry_of(str(row.get("code") or ""), {}, {str(row.get("code") or ""): row}, universe)
        for row in rows
    ]
    names = {name for name in resolved if name}
    new_listing: dict[str, int] = {}
    missing_n = 0
    for row, name in zip(rows, resolved, strict=True):
        if name:
            continue
        code = str(row.get("code") or "")
        age = (list_days_ago or {}).get(code)
        if (
            new_listing_days > 0
            and isinstance(age, int)
            and not isinstance(age, bool)
            and 0 <= age <= new_listing_days
        ):
            new_listing[code] = age
        else:
            missing_n += 1
    if rows and not names and missing_n:
        return None
    return PrevIndustries(names, missing_n=missing_n, new_listing_unclassified=new_listing)


def theme_rank_map(
    rank_domain: Any,
    prev_height: dict[str, int],
    industry_of_fn: Any,
) -> dict[str, int]:
    """题材内位次：同行业按**昨日连板高度**降序取位次（并列取并集序，稳定）。

    逐字节搬迁自 ``bc/pools.py`` 的位次段（v1.19）：先按行业聚类，再对每个行业内的码
    按 ``prev_height`` 计算「比我高的有几个」+1；``height < 1`` 直接跳过（不产位次）。

    Args:
        rank_domain: 位次域（生产 = 当日涨停码 ∪ 断板码）。
        prev_height: 码 → **昨日**连板高度。
        industry_of_fn: 码 → 行业（生产传入 ``industry_of`` 的偏函数）。

    Returns:
        ``{code: rank}``，仅含 ``height >= 1`` 的码；行业内并列者 rank 相同。
    """
    members_by_ind: dict[str, list[str]] = {}
    for c in rank_domain:
        ind = industry_of_fn(c)
        if ind:
            members_by_ind.setdefault(ind, []).append(c)
    theme_rank_by_code: dict[str, int] = {}
    for _ind, codes in members_by_ind.items():
        for c in codes:
            height = prev_height.get(c, 0)
            if height < 1:
                continue  # 昨日无板 → 不产位次（首板票不参与「龙头」判定）
            theme_rank_by_code[c] = 1 + sum(1 for o in codes if prev_height.get(o, 0) > height)
    return theme_rank_by_code


def universe_notes(universe: UniverseIndustry) -> list[tuple[str, bool]]:
    """映射可用性留痕 ``[(原因, 是否整批降级)]``：整体不可用硬降级，覆盖不足只留痕（R2）。"""
    if universe.status == "AVAILABLE":
        return []
    label = "覆盖不足" if universe.usable else "不可用"
    return [(f"行业源{label}（industry_sw1={universe.status}）", not universe.usable)]


def _review(entry: Mapping[str, Any]) -> Mapping[str, Any]:
    return entry["reviews"]["bc_scan"]


def _required_industry_missing(entries: list[dict[str, Any]], required: set[str]) -> int:
    """题材维必需候选中无行业的只数（准入展示与 gate 字段共用的唯一计数口径）。"""
    return sum(
        1 for e in entries if e["code"] in required and not str(_review(e)["industry"]).strip()
    )


def industry_missing_stats(
    entries: list[dict[str, Any]],
    max_ratio: float,
    *,
    theme_required_codes: set[str],
    universe_usable: bool,
) -> tuple[int, float, str]:
    """行业缺口 → ``(准入无行业数, 准入无行业占比, 整批降级留痕)``（R2，2026-12-03）。

    ``degraded`` 只表示数据源不可用或核心输入缺失：单票缺行业是逐票输入缺口，只计数
    进 ``industry_missing_n`` / ``input_gaps``，由研究层题材维逐票处理，不再让整批降级。
    ``max_ratio``（``industry_missing_max_ratio``）现在约束的是**题材维必需候选**（当日
    涨停与断板候选，题材首日/位次/龙头都依赖其行业）中无行业的占比：映射整体可用却
    超过该比例，说明核心输入实质缺失，仍整批降级。映射整体不可用另由「行业源不可用」
    单独降级，此处不混算。边界契约为严格 ``>``，阈值数值不在代码修复中改动。
    """
    admitted = [e for e in entries if e["final"]["admitted"]]
    missing_n = sum(1 for e in admitted if not str(_review(e)["industry"]).strip())
    ratio = missing_n / len(admitted) if admitted else 0.0
    required = [e for e in entries if e["code"] in theme_required_codes]
    req_missing = _required_industry_missing(entries, set(theme_required_codes))
    reason = ""
    if universe_usable and required and req_missing / len(required) > max_ratio:
        reason = (
            f"industry_missing: 题材维必需候选（涨停/断板）{len(required)} 只中 {req_missing} 只"
            f"无行业（{req_missing / len(required):.0%} > {max_ratio:.0%}）：核心输入缺失，"
            "下游不写新 watch"
        )
    return missing_n, ratio, reason


def industry_gap_report(
    entries: list[dict[str, Any]],
    staged: Iterable[Mapping[str, Any]],
    universe: UniverseIndustry,
    prev_industries: frozenset[str] | None,
    max_ratio: float,
) -> tuple[int, float, list[tuple[str, bool]], dict[str, Any]]:
    """扫描尾部的行业缺口汇总 → ``(准入无行业数, 占比, 留痕[(原因, 硬?)], input_gaps)``。

    ``input_gaps`` 是逐票输入缺口（R2）：不计 ``degraded``，供研究层逐票处理与审计留痕。
    """
    required = {str(s["code"]) for s in staged if s["is_board"] or s["broken_board"]}
    missing_n, ratio, reason = industry_missing_stats(
        entries, max_ratio, theme_required_codes=required, universe_usable=universe.usable
    )
    missing = sorted(
        e["code"] for e in entries if e["final"]["admitted"] and not str(_review(e)["industry"])
    )
    unverifiable = sorted(e["code"] for e in entries if _review(e).get("theme_first_day") is None)
    # gate 口径：与展示比率分离，只按题材维必需候选（涨停/断板）计算准入前置。
    # 分母只取实际进入 entries 的必需码：未进入研究/准入面的码不构成行业覆盖缺口。
    entry_codes = {str(e["code"]) for e in entries}
    gate_required = required & entry_codes
    gate_missing_n = _required_industry_missing(entries, gate_required)
    gate_missing_ratio = gate_missing_n / len(gate_required) if gate_required else 0.0
    prev_new_listing: dict[str, int] = getattr(prev_industries, "new_listing_unclassified", {})
    notes = [(reason, True)] if reason else []
    if unverifiable:
        notes.append((f"题材首日不可判 {len(unverifiable)} 只涨停票：不准入待复核", False))
    gaps = {
        "industry_missing_n": len(missing),
        "industry_missing_codes": missing,
        "industry_gate_required_n": len(gate_required),
        "industry_gate_missing_n": gate_missing_n,
        "industry_gate_missing_ratio": gate_missing_ratio,
        "theme_first_day_unverifiable_n": len(unverifiable),
        "theme_first_day_unverifiable_codes": unverifiable,
        "prev_industries_known": prev_industries is not None,
        "prev_limit_industry_missing_n": getattr(prev_industries, "missing_n", 0),
        # N-1：前一日缺行业但上市日已证实在窗口内的新股，不计缺失，单列并带原因。
        "prev_limit_new_listing_unclassified_n": len(prev_new_listing),
        "prev_limit_new_listing_unclassified": [
            {"code": code, "list_days_ago": age, "reason": REASON_NEW_LISTING_UNCLASSIFIED}
            for code, age in sorted(prev_new_listing.items())
        ],
        "industry_universe": universe.evidence(),
    }
    return missing_n, ratio, notes, gaps


def theme_first_day(
    industry: str,
    prev_industries: frozenset[str] | set[str] | None,
    *,
    limit_up: bool = True,
) -> bool | None:
    """题材首日（生产与回放唯一入口）：规则只约束当日涨停票，非涨停形态票恒不适用。

    判据转发 ``scan_helpers._is_theme_first_day``（不另立实现）；``None`` = 不可判，
    调用方不得折回 ``False``（工单 C-03）。
    """
    if not limit_up:
        return False
    from my_trader_pkg.intel.bc.scan_helpers import _is_theme_first_day

    return _is_theme_first_day(industry, prev_industries)
