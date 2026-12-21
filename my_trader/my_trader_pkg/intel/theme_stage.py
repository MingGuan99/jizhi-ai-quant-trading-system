"""题材发酵五态派生 (MSAS SPEC §6.4 / §14-5 前置；2026-09-12 (b) 直通裁决).

背景（§6.4.1 已登记）：`ms/scoring.score_rhythm` 期望的「启动/发酵/高潮/退潮/冰点」
是**题材发酵周期**，而题材库五态（candidate/observed/active/dormant/archived）是
**词典生命周期** —— 两者不是同一对象，直接映射会让 100/131 个题材同档、横截面
区分度为零。故本条按用户裁决 **(b) 直通**：由「题材内涨停生态 × 成员等权动量」
派生发酵五态，并**唯一在本模块定义**（ms 侧只读，禁双实现）。

规则（透明决策表，阈值全部标定域初值，变更走 SPEC §13 四步审批）::

    优先级 退潮 > 高潮 > 发酵 > 启动 > 冰点（风险优先，对齐「快降慢升」）

    退潮  lu_prev>0 且 lu ≤ lu_prev×EBB_DROP_RATIO 且 mom5 < EBB_MOM_MAX  (腰斩+动量转负)
    高潮  lu ≥ CLIMAX_LU_MIN (拥挤兑现区) 或 max_board ≥ CLIMAX_BOARD_MIN
    发酵  lu ≥ FERMENT_LU_MIN 且 (lu ≥ lu_prev 或 mom5 > 0)
    启动  lu ≥ LAUNCH_LU_MIN 且 (lu_prev == 0 或 (mom5 > LAUNCH_MOM_MIN 且 lu_prev ≤ 1))
    冰点  lu == 0
    其余  None —— 「有零星涨停但不成规模」的模糊带**不硬塞档**（诚实留空，其余子因子
          照常归一，不伪造精度）

纪律：
- 纯函数 `compute_stages` 无 IO、输入显式 → 可单测、可回放；
- **涨停生态源优先级**: ① `zt_pool`（采集侧涨停池, 与 `st/indicators.board_ecology` 主源
  同口径, 逐日 35~150 行）② `ms_board_series` 当日行（1d 自算兜底 —— 日批 16:25 早于
  1d 落地时近乎空表, 2026-09 生产实证, 不可作唯一源）；两源皆空 → **全题材 None**
  （诚实降级）；禁把「取不到」当「冰点」—— 否则全市场节奏维被静默打到 0.1，且无告警；
- 动量样本 < MIN_MEMBER_SAMPLES → 该题材动量 None（退潮/启动的动量条件按缺失处理）；
- **前日对照锚取不到**（锚日缺失 / 该日同源行不可读 → `prev_known=False`，审计
  2026-09-12 TH-B1-01）→ 依赖 `lu_prev` 的「发酵不低于前日」「启动前日无涨停」
  两条证据一律不成立，落诚实留空 None；**禁把缺数据当乐观档**（与「禁当冰点」
  同源纪律，库重建 / 断档后首日不得全题材误判为启动）；
- 每日落 ``data/intel/theme_stage/stage_YYYYMMDD.json``（主题档 + 子输入快照），
  供审计与后续标定（该序列即未来阈值标定的基线）。
  **口径断点 (2026-09-13, 题材库审计二轮)**: 该日之前 ``inputs.members`` 含
  `theme_members` 的「双形态行」（同一 (题材, 股票) 同时以裸码与带交易所后缀码
  落库, 371 对/63 题材）, 使成员计数虚高 (13,980; 去重应为 13,609) 并连带影响
  由它派生的档位口径; 该日起消费侧已去重、存量行已清理。**存量工件不回填**
  (理由: PIT —— 回填会造出当时并不存在的值, 且与同日已落盘的 ms_scores/
  mt_signals 产生新的不一致; 同 `theme_intensity` 历史日防覆盖与
  `chain_map_snapshots` 历史缺口不重建的既有纪律)。**故以本序列作阈值标定样本时,
  只应取 2026-09-13 及之后的日期**; 存量工件无生成戳, 断点只能按日期判定
  (详见 docs/audit-archive/batch-20260930/题材库逐行精读审计_发现报告_第二轮_20260913.md §10.2)。
"""

from __future__ import annotations

import datetime as _dt
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.theme_stage")

# ---- 标定域初值（SPEC §6.4.1 / §13 四步审批）----
LAUNCH_LU_MIN = 1  # 启动: 当日涨停家数下限
FERMENT_LU_MIN = 3  # 发酵: 当日涨停家数下限 (成规模)
CLIMAX_LU_MIN = 8  # 高潮: 涨停家数进入拥挤兑现区
CLIMAX_BOARD_MIN = 4  # 高潮: 或最高连板高度达此值
EBB_DROP_RATIO = 0.5  # 退潮: 涨停家数较前日腰斩
EBB_MOM_MAX = -0.02  # 退潮: 成员等权 5 日动量上限 (转负)
LAUNCH_MOM_MIN = 0.0  # 启动: 动量转正阈值
MOM_WINDOW = 5  # 成员等权动量窗口 (交易日)
MIN_MEMBER_SAMPLES = 3  # 动量最小样本 (成员有效收盘数)
ARTIFACT_DIR = "theme_stage"

STAGES = ("启动", "发酵", "高潮", "退潮", "冰点")


def theme_momentum(
    closes_by_code: dict[str, list[float]],
    members_by_theme: dict[str, list[str]],
    *,
    window: int = MOM_WINDOW,
    min_samples: int = MIN_MEMBER_SAMPLES,
) -> dict[str, float | None]:
    """题材成员等权动量 (window 日收益均值); 样本不足 → None (不猜不补)。"""
    out: dict[str, float | None] = {}
    for theme, codes in members_by_theme.items():
        rets: list[float] = []
        for code in codes:
            closes = closes_by_code.get(code) or []
            if len(closes) < window + 1:
                continue
            base = closes[-(window + 1)]
            last = closes[-1]
            if base > 0 and last > 0:
                rets.append(last / base - 1.0)
        out[theme] = (sum(rets) / len(rets)) if len(rets) >= min_samples else None
    return out


def limit_up_by_theme(
    board_rows: list[dict[str, Any]], themes_of: dict[str, list[str]]
) -> tuple[dict[str, int], dict[str, int]]:
    """当日涨停生态按题材聚合 → ({题材: 涨停家数}, {题材: 最高连板}).

    口径与 ``ms/catalyst`` 的 theme_resonance 同源（``themes_of`` 多归属全计入）:
    仅 ``is_limit_up`` 行参与; 无题材归属的涨停码不进任何题材。
    """
    counts: dict[str, int] = {}
    boards: dict[str, int] = {}
    for row in board_rows:
        if not row.get("is_limit_up"):
            continue
        code = str(row.get("code") or "")
        bc = int(row.get("board_count") or 0)
        for tid in themes_of.get(code) or []:
            counts[tid] = counts.get(tid, 0) + 1
            boards[tid] = max(boards.get(tid, 0), bc)
    return counts, boards


def derive_stage(
    *,
    lu: int,
    lu_prev: int,
    max_board: int,
    mom5: float | None,
    prev_known: bool = True,
) -> str | None:
    """单题材五态判定 (纯函数; 规则见模块 docstring, 优先级 退潮>高潮>发酵>启动>冰点)。

    ``prev_known``（审计 2026-09-12 · TH-B1-01）: 前日对照锚是否真的取到了数据。
    为 ``False`` 时 ``lu_prev`` 是「不可得」的占位 0 而非「前日确实 0 涨停」,
    此时**不得冒充证据**: 依赖 ``lu_prev`` 的两条分支（发酵的「不低于前日」、
    启动的「前日无涨停/前日 ≤1」）一律不成立 —— 缺数据落「诚实留空」(None),
    与模块纪律「禁把取不到当冰点」同源（不得反向落乐观档）。
    """
    if (
        prev_known
        and lu_prev > 0
        and lu <= lu_prev * EBB_DROP_RATIO
        and mom5 is not None
        and mom5 < EBB_MOM_MAX
    ):
        return "退潮"
    if lu >= CLIMAX_LU_MIN or max_board >= CLIMAX_BOARD_MIN:
        return "高潮"
    if lu >= FERMENT_LU_MIN and ((prev_known and lu >= lu_prev) or (mom5 is not None and mom5 > 0)):
        return "发酵"
    if (
        prev_known
        and lu >= LAUNCH_LU_MIN
        and (lu_prev == 0 or (mom5 is not None and mom5 > LAUNCH_MOM_MIN and lu_prev <= 1))
    ):
        return "启动"
    if lu == 0:
        return "冰点"
    return None


def compute_stages(
    *,
    themes: list[str],
    lu_by_theme: dict[str, int],
    prev_lu_by_theme: dict[str, int],
    max_board_by_theme: dict[str, int],
    mom_by_theme: dict[str, float | None],
    prev_known: bool = True,
) -> dict[str, str | None]:
    """全题材五态 (缺题材计数按 0 计 —— 当日该题材无涨停是**有效事实**, 非缺数据).

    ``prev_known`` 见 ``derive_stage``: 前日对照面（同源行）取不到时须传 False,
    否则「当日 0 涨停之外」的一律按 lu_prev=0 判启动/发酵 = 把缺数据当证据。
    """
    out: dict[str, str | None] = {}
    for tid in themes:
        out[tid] = derive_stage(
            lu=int(lu_by_theme.get(tid, 0)),
            lu_prev=int(prev_lu_by_theme.get(tid, 0)),
            max_board=int(max_board_by_theme.get(tid, 0)),
            mom5=mom_by_theme.get(tid),
            prev_known=prev_known,
        )
    return out


def artifact_path(cfg: Any, biz_date: _dt.date) -> Path:
    return Path(cfg.data_dir) / ARTIFACT_DIR / f"stage_{biz_date.strftime('%Y%m%d')}.json"


def _prev_session_with_rows(st: Any, biz_date: _dt.date) -> _dt.date | None:
    """< biz_date 最近一个有 ms_board_series 行的交易日 (退潮/启动的对照锚)。"""
    try:
        dates = st.ms_board_series_dates(limit=30)
    except Exception as e:  # 表不可读 → 无对照锚 (退潮/启动判定按 lu_prev=0 处理)
        logger.debug("ms_board_series 日期面不可读: %r", e)
        return None
    # R3-08 修复 (2026-09-13, 三轮审计 S2): ms_board_series_dates 返回**升序**
    # (store.py:3154-3158: `ORDER BY biz_date DESC LIMIT ?` 后 reversed), 故原
    # `for d in dates: if d < biz_date: return d` 命中升序列表首个元素 = 30 日
    # 窗口内**最旧**一日, 与本函数自述「< biz_date 最近一个有行的交易日」相反
    # (实测 biz_date=2026-09-11 → 返回 2026-08-03, 正确应为 09-10)。改用同库
    # 既有正确惯用法 (ms/catalyst.py:501 同式)。ms/ 泳道内的同型调用点属划出
    # 子域, 本轮不自裁。
    return max((d for d in dates if d < biz_date), default=None)


def _normalize_zt(zt_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """zt_pool 行 → 生态统一形状 (zt_pool 行本身即涨停收盘股, 故 is_limit_up=1)。"""
    return [
        {
            "code": str(r.get("code") or ""),
            "is_limit_up": 1,
            "board_count": int(r.get("board_count") or 0),
        }
        for r in zt_rows
    ]


def _ecology_rows_same_source(st: Any, prev_date: _dt.date, source: str) -> list[dict[str, Any]]:
    """前日对照行 (与当日**同源**, 避免跨源口径混比); 不可读 → 空 (按 lu_prev=0)。"""
    try:
        if source == "zt_pool":
            return _normalize_zt(st.zt_pool_rows(prev_date))
        return [dict(r) for r in st.ms_board_series_rows(prev_date)]
    except Exception as e:
        logger.debug("题材五态: 前日对照行不可读 (%s): %r", source, e)
        return []


def members_by_theme(themes_of: dict[str, list[str]]) -> dict[str, list[str]]:
    """``themes_of`` ({码: [题材…]}) 反演为 {题材: [码…]} (多归属全计入, 与
    ``ms/catalyst`` 的 theme_resonance 计数口径同源)。"""
    out: dict[str, list[str]] = {}
    for code, tids in themes_of.items():
        for tid in tids:
            out.setdefault(tid, []).append(code)
    return out


def theme_amount_share_pct(
    closes_by_code: dict[str, list[float]],
    vols_by_code: dict[str, list[float]],
    members: dict[str, list[str]],
    *,
    min_samples: int = MIN_MEMBER_SAMPLES,
) -> dict[str, float | None]:
    """题材成交额占比分位 (0-100, 越高越拥挤) —— ``score_rhythm`` 的 crowding 子因子。

    口径: 题材成员当日成交额**代理** (收盘 × 成交量, 量纲统一故占比/分位不受影响,
    2026-09-12 登记为代理口径) 合计 ÷ 全体样本合计 = 占比; 再取**当日题材间横截面
    分位** ×100 —— 时序分位需 250 日基线 (现无积累), 故先出可用的横截面分位并显式
    登记口径差异。有效成员 < ``min_samples`` → None (不猜); **可算题材 < 2 个 → 全 None**
    (单一题材的横截面分位恒 100, 无信息量, 禁伪造)。
    """
    amounts: dict[str, float] = {}
    for tid, codes in members.items():
        total = 0.0
        n = 0
        for code in codes:
            closes = closes_by_code.get(code) or []
            vols = vols_by_code.get(code) or []
            if not closes or not vols:
                continue
            last_c = closes[-1]
            last_v = vols[-1]
            if last_c > 0 and last_v > 0:
                total += last_c * last_v
                n += 1
        if n >= min_samples and total > 0:
            amounts[tid] = total
    grand = sum(amounts.values())
    if grand <= 0 or len(amounts) < 2:
        return {tid: None for tid in members}
    vals = list(amounts.values())
    out: dict[str, float | None] = {}
    for tid in members:
        a = amounts.get(tid)
        if a is None:
            out[tid] = None
            continue
        out[tid] = round(100.0 * sum(1 for v in vals if v <= a) / len(vals), 4)
    return out


def _ecology_rows(
    st: Any,
    biz_date: _dt.date,
    *,
    fallback_today: dict[str, int] | None = None,
) -> tuple[list[dict[str, Any]], str, _dt.date | None]:
    """当日涨停生态行 (归一为 ``{code, is_limit_up, board_count}``)。

    源优先级（与 ``st/indicators.board_ecology`` 主源口径一致）:
    ① ``zt_pool`` 采集侧涨停池 —— 权威日常源 (逐日 35~150 行, 含连板数);
    ② ``ms_board_series`` 当日行 —— 1d 自算兜底 (日批 16:25 早于 1d 落地时为空,
       2026-09 生产实证: 多日近乎空表, 属既有系统性缺口, 故不可作唯一源);
    ③ ``fallback_today`` = 批内 ``{裸码: 连板数}`` (本批 board_loader 的 1d 自算
       涨停行)。ms 日批在落 ``ms_board_series`` **之前**就要判五态, 两库源在
       首日/zt_pool 缺采时皆空 (2026-11-30 实证: 全题材 None) —— 批内行与
       ②同一 1d 口径, 只是尚未落库, 故作为第三兜底; 无前日锚 (prev=None),
       由 ``compute_stages`` 的 ``prev_known=False`` 诚实处理。
    三源皆空 → ``([], "missing", None)`` 诚实降级 (调用侧传 None, 禁当冰点)。

    返回 ``(rows, source, prev_anchor)``: ``prev_anchor`` = 前日对照锚 (zt_pool 走
    采集日顺延, ms_board_series 走库内日期面)。
    """
    try:
        zt_rows = st.zt_pool_rows(biz_date)
    except Exception as e:
        logger.debug("zt_pool 行不可读: %r", e)
        zt_rows = []
    if zt_rows:
        prev: _dt.date | None = None
        try:
            prev = st.zt_pool_prev_date(biz_date)
        except Exception as e:
            logger.debug("zt_pool 前日锚不可读: %r", e)
        return _normalize_zt(zt_rows), "zt_pool", prev

    try:
        ms_rows = st.ms_board_series_rows(biz_date)
    except Exception as e:
        logger.debug("ms_board_series 行不可读: %r", e)
        ms_rows = []
    if ms_rows:
        return [dict(r) for r in ms_rows], "ms_board_series", _prev_session_with_rows(st, biz_date)

    if fallback_today:
        rows = [
            {"code": str(code), "is_limit_up": 1, "board_count": int(board)}
            for code, board in fallback_today.items()
            if int(board) > 0
        ]
        if rows:
            return rows, "batch_board_counts", None
    return [], "missing", None


def stage_map_for_batch(
    *,
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    themes_of: dict[str, list[str]],
    closes_map: dict[str, list[float]],
    write_artifact: bool = True,
    today_limit_rows: dict[str, int] | None = None,
) -> dict[str, str | None]:
    """批内装配: 当日/前日涨停生态 × 成员动量 → {题材: 五态}; 缺数据 → 全 None。

    ``today_limit_rows`` = 本批 1d 自算 ``{裸码: 连板数}`` (可选); 两库源皆空时
    参与判定 (见 ``_ecology_rows`` 兜底③), 避免 ms 日批在落 ``ms_board_series``
    之前把「本批已算出的涨停」误当缺数据。

    返回空 dict 表示**当日涨停生态不可用**（zt_pool / ms_board_series / 批内行皆空）
    —— 调用侧据此传 None（禁把缺数据当冰点, 见模块 docstring 纪律）。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    members = members_by_theme(themes_of)
    themes = sorted(members)
    if not themes:
        # 无题材可判 (题材库空 / PIT 快照缺失) → 不读生态面 (省 IO), 诚实空
        return {}

    rows_today, source, prev_date = _ecology_rows(st, biz_date, fallback_today=today_limit_rows)
    if not rows_today:
        logger.warning("题材五态: 当日涨停生态三源皆空 → 全题材诚实 None (不记冰点)")
        return {}

    rows_prev = _ecology_rows_same_source(st, prev_date, source) if prev_date else []
    # 前日对照锚可取性 (审计 2026-09-12 · TH-B1-01): 锚日缺失/该日同源行不可读时,
    # lu_prev 一律 0 只是占位 —— 不得据此判「启动/发酵」(缺数据不得冒充乐观档证据;
    # 库重建 / 断档后首日即此状态)。anchor 可用性由「是否真取到前日行」判定。
    prev_known = bool(rows_prev)

    lu_today, board_today = limit_up_by_theme(rows_today, themes_of)
    lu_prev, _ = limit_up_by_theme(rows_prev, themes_of)
    mom = theme_momentum(closes_map, members)
    stages = compute_stages(
        themes=themes,
        lu_by_theme=lu_today,
        prev_lu_by_theme=lu_prev,
        max_board_by_theme=board_today,
        mom_by_theme=mom,
        prev_known=prev_known,
    )

    if write_artifact:
        payload = {
            "date": biz_date.isoformat(),
            "schema_version": "1",
            "prev_date": prev_date.isoformat() if prev_date else None,
            "prev_known": prev_known,
            "ecology_source": source,
            "n_themes": len(themes),
            "stage_n": {s: sum(1 for v in stages.values() if v == s) for s in STAGES},
            "n_unclassified": sum(1 for v in stages.values() if v is None),
            "thresholds": {
                "LAUNCH_LU_MIN": LAUNCH_LU_MIN,
                "FERMENT_LU_MIN": FERMENT_LU_MIN,
                "CLIMAX_LU_MIN": CLIMAX_LU_MIN,
                "CLIMAX_BOARD_MIN": CLIMAX_BOARD_MIN,
                "EBB_DROP_RATIO": EBB_DROP_RATIO,
                "EBB_MOM_MAX": EBB_MOM_MAX,
                "MOM_WINDOW": MOM_WINDOW,
            },
            "stages": stages,
            "inputs": {
                tid: {
                    "lu": int(lu_today.get(tid, 0)),
                    "lu_prev": int(lu_prev.get(tid, 0)),
                    "max_board": int(board_today.get(tid, 0)),
                    "mom5": mom.get(tid),
                    "members": len(members.get(tid) or []),
                }
                for tid in themes
            },
        }
        path = artifact_path(cfg, biz_date)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            atomic_write_json(path, payload)
        except OSError as e:  # 落盘失败不影响评分链路 (只丢审计面)
            logger.warning("题材五态快照落盘失败 (%s): %s", path.name, str(e)[:120])

    return stages


__all__ = [
    "STAGES",
    "members_by_theme",
    "theme_amount_share_pct",
    "theme_momentum",
    "limit_up_by_theme",
    "derive_stage",
    "compute_stages",
    "artifact_path",
    "stage_map_for_batch",
]
