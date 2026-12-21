"""ms 三快闸机械触发 + pool_admission_log 100% 回放留痕 (SPEC 20260909 §8.3/§8.4/§15-3).

背景 (2026-09-11 深度审计 §5 GAP / 报告 D8): 三快闸退出原先只有人工
``ms.cli exit`` 一条留痕路径, **无机械触发** —— §15-3「三快闸退出枚举 100%
落 ``pool_admission_log``, 触发条件与动作可逐条回放」判 FAIL. 本模块补齐
「日频机械扫描 + 留痕 (只留痕+建议, 不改池成员)」, 形态镜像 st 泳道
``st/exits.py`` (纯函数扫描 + 装配写留痕), 并复用既有权威实现 (不另立口径).

受控枚举 (单一权威, 不另立):
- ``exit_reason`` = SPEC §8.3 表值, **直接复用** ``ms.cli`` 的受控枚举常量
  (board_fail / break_ma10 / break_ma20 / emotion_ebb / crowding_top);
- ``action`` = SPEC §8.3「动作」列机械表达 (next_day_exit / clear / halve /
  reduce_to_env_coeff);
- ``decision`` = 既有受控枚举 ``rejected`` (淘汰/退出语义, 与 ``ms.cli.cmd_exit``
  及 ``store.ms_pool_exit_and_log`` 同口径);
- ``pool_layer`` = ``ms_exit`` (本模块新增留痕层, 与 ms_scan/watch/core 并列;
  §8.1 只点名三层, ms_exit 为 §15-3 回放可证新增, 已登记回报)。

三闸机械判定 (SPEC §8.3 触发列, 逐条证据数值化可回放):

| 闸 | reason | 机械触发 | 动作 |
| :--- | :--- | :--- | :--- |
| 板闸 | board_fail | ①前交易日连板 ≥N 且当日未涨停 (断板) ②当日跌停 (板走人走
极端形态) ③当日炸板未回封 (``touched_limit``) | 次日离场 |
| 线闸 | break_ma10 | 浮盈中收盘破 10 日线 | 减半 |
| 线闸 | break_ma20 | 破 20 日线次日未收回 (两日双破确认) | 清仓 |
| 情绪闸 | emotion_ebb | 环境档 ∈ {退潮, 冰点} 且读数在场 (真机械判档) |
连板型全清 / 趋势型降仓至系数上限 |
| 情绪闸 | crowding_top | 反身性快环 exhausted + 慢环 dulled 双确认 (§8.4) |
连板型离场 / 趋势型减半 |

诚实边界 (不机械产, 与 st/exits.py 同纪律; 缺数据一律不动作):
- 「低开 >3% 无承接」需开盘价 —— ``ms_board_series`` 只承载收盘/最高与涨停
  事实, 无 open 字段 → 不可机械判定, 不伪造触发;
- 「无弱转强承接」豁免取当日 ``mt_signals`` 的 weak_to_strong / auction_strength
  (承接事实, §7.2 受控枚举); **承接读数不可得 → 断板子句不触发** (fail-closed,
  与「读数可得但为空集 = 当日确无承接」严格区分);
- 停牌与断板在 1d 面不可分辨 (停牌日无 bar; ``ms_board_series`` 只存涨停/炸板
  行) → 断板证据显式标注 ``today_bar_known=False`` 交人工复核兜底;
- 破 20 日线的「次日不收回」用**两日双破**机械等价形式 (前日与当日各自收盘均
  低于各自 MA20), 不引入跨日 pending 状态;
- 均线口径 = 最近 n 根收盘算术平均 (与 ``ms.factors.ma_bull_4`` 内
  ma5/10/20/60 同口径); 该模块未导出 ma_n 公共函数, 此处纯函数实现, 收敛点已
  登记回报 (可提取至 factors 公用);
- 跌停判定复用 ``board_series_common.is_limit_down_bar`` (单一权威); 无名称时
  ST 5% 档落 10cm 档 —— 与温度计 C5 同口径的已知漏判边界;
- 路径专属闸只对已分型主体生效 (板闸 = board_leader / 线闸 = trend_surge);
  ``path_type`` 缺失 → 只参与全局情绪闸 (fail-closed: 分型不可判不硬套口径)。

留痕语义 (§15-3): 只写 ``pool_admission_log`` (pool_layer=ms_exit,
decision=rejected, reason=受控枚举, payload=证据 JSON), **不改池成员**
(研究域 deployable=False; 退出动作由既有流程/人工消费). 每 (日, 码) 只写一行:
``store.log_admissions`` 的幂等自然键为 (biz_date, pool_layer, code, decision)
(#5049 写入侧幂等, 同键先 DELETE 再 INSERT) —— 同码同日多闸各行会互相覆盖,
故 scan 结果按 ``_HIT_PRIORITY`` 取最高者落库, **全部命中进 payload["hits"]**
保 100% 逐条回放. append-only: 数据源故障时零写入 (不撤回旧行);
「有效空结论撤回本日旧行」需 store 侧删除 API (本 PR 不动 store, 待协调项).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from typing import Any, Callable, Sequence

from my_trader_pkg.env_utils import env_str_raw

from my_trader_pkg.intel.ms.catalyst import (
    SIGNAL_AUCTION_STRENGTH,
    SIGNAL_WEAK_TO_STRONG,
)
from my_trader_pkg.intel.ms.cli import (
    EXIT_BOARD_FAIL,
    EXIT_BREAK_MA10,
    EXIT_BREAK_MA20,
    EXIT_CROWDING_TOP,
    EXIT_EMOTION_EBB,
)

# 闸门判定 / 当日 bar 证据面 / 受控枚举唯一家 = ms.exits_gates (2026-12-01 拆分:
# 宿主逼近大文件阈值 1000 行)。此处按原名单向导入, 既有消费方仍可按
# ``ms.exits.<name>`` 取到同一函数对象 (转发身份, 非第二实现)。
from my_trader_pkg.intel.ms.exits_gates import (
    ACTION_CLEAR,
    ACTION_HALVE,
    ACTION_NEXT_DAY_EXIT,
    ACTION_REDUCE_TO_ENV_COEFF,
    ACTIONS,
    GATE_BOARD,
    GATE_ENV,
    GATE_MA,
    GATE_REFLEX,
    _board_gate,
    _ma,
    _ma_gate,
    _num,
    _round,
    _routed_symbols,
    default_price_meta_loader,
)
from my_trader_pkg.intel.ms.reflexivity import reflexivity_signal
from my_trader_pkg.intel.ms.sentiment_gate import ENV_ICE, ENV_RECEDE

logger = logging.getLogger("intel.ms.exits")

# 本模块可产出的 exit_reason (SPEC §8.3 受控枚举子集; 单一权威 = ms.cli)
REASONS = (
    EXIT_BOARD_FAIL,
    EXIT_BREAK_MA10,
    EXIT_BREAK_MA20,
    EXIT_EMOTION_EBB,
    EXIT_CROWDING_TOP,
)

# 留痕层与 decision (§15-3; decision 取既有受控枚举)
POOL_LAYER_MS_EXIT = "ms_exit"
DECISION_REJECTED = "rejected"

# 断板子句豁免信号 (承接事实; §7.2 受控枚举, 单一权威 = ms.catalyst)
_TRADE_THROUGH_SIGNALS = (SIGNAL_WEAK_TO_STRONG, SIGNAL_AUCTION_STRENGTH)

# 同码多引擎评分行折叠优先级 (A3-01: board 行在前、trend 行在后, 后写覆盖会让
# 板闸被跳过; 与 reflexivity.momentum_pctile_change「取首个 board」口径一致)
_ENGINE_PRIORITY = {"board": 0, "trend": 1, "event": 2}

# 同码多闸命中时落库优先级 (个体闸 > 全局闸; 清仓 > 减半)
_HIT_PRIORITY = (
    (GATE_BOARD, EXIT_BOARD_FAIL),
    (GATE_MA, EXIT_BREAK_MA20),
    (GATE_MA, EXIT_BREAK_MA10),
    (GATE_ENV, EXIT_EMOTION_EBB),
    (GATE_REFLEX, EXIT_CROWDING_TOP),
)

# 默认参数 (标定域; 装配侧经 cfg 覆盖, 未登记键取默认)
_DEF_MIN_PREV_BOARDS = 1
_DEF_MA_SHORT = 10
_DEF_MA_LONG = 20
_DEF_BOARD_WINDOW = 5
_DEF_SLOW_MAX_AGE_DAYS = 10

# kill-switch (急停): cfg.ms_fast_exits_enabled=False 或 env 真值 (仓库 HX_* 风格)
_KILL_SWITCH_ENV = "MT_MS_FAST_EXITS_DISABLED"
_TRUTHY = ("1", "true", "yes", "on")


def fast_exits_enabled(cfg: Any) -> bool:
    """kill-switch 判定: cfg 开关 (未登记默认启用) + env 硬闸 (急停优先)."""
    if not bool(getattr(cfg, "ms_fast_exits_enabled", True)):
        return False
    raw = (
        env_str_raw(_KILL_SWITCH_ENV).strip().lower()
    )  # env_utils (P44: 显式设置类判定键禁 os.environ 直读)
    return raw not in _TRUTHY


# ---- 纯函数判定 ----


def _code_of(value: Any) -> str:
    """裸码归一 (去后缀/空白; 空 → "")."""
    code = str(value or "").strip()
    return code.split(".")[0] if code else ""


def _engine_rank(engine: Any) -> int:
    """评分行的引擎优先级 (board > trend > event; 未知引擎排在已知之后)."""
    return _ENGINE_PRIORITY.get(str(engine or ""), len(_ENGINE_PRIORITY))


def _subject_map(
    score_rows: Sequence[dict[str, Any]] | None,
    pool_entries: Sequence[dict[str, Any]] | None,
) -> dict[str, dict[str, Any]]:
    """扫描主体集: 池条目 ∪ 当日评分候选 (同码池条目优先 —— 带成本基准).

    ms 连板型「日度进出、板在人在板走人走」(§8.2), 当日 ``ms_scores`` 候选与
    池条目同为机械退出观测对象; 池条目带 ``entry_price`` (线闸浮盈基准) 与
    ``path_type`` (分型), 故同码以池条目为准。

    评分行按 ``engine`` 优先级折叠 (A3-01): 同码同日可同时存在 board/trend/event
    三行, 以 code 为键后写覆盖会让 trend 行夺走 ``path_type``、板闸不再评估;
    此处按 board > trend > event 取一 (同引擎重复行保留首个), 与
    ``reflexivity.momentum_pctile_change`` 的「取首个 board」口径一致。
    """
    subjects: dict[str, dict[str, Any]] = {}
    ranks: dict[str, int] = {}
    for row in score_rows or []:
        code = _code_of(row.get("code"))
        if not code:
            continue
        rank = _engine_rank(row.get("engine"))
        if code in subjects and rank >= ranks[code]:
            continue
        subjects[code] = {
            "code": code,
            "path_type": str(row.get("path_type") or ""),
            "entry_price": None,
            "entry_layer": "",
            "source": "ms_scores",
        }
        ranks[code] = rank
    for entry in pool_entries or []:
        code = _code_of(entry.get("code"))
        if not code:
            continue
        subjects[code] = {
            "code": code,
            "path_type": str(entry.get("path_type") or ""),
            "entry_price": _num(entry.get("entry_price")),
            "entry_layer": str(entry.get("layer") or ""),
            "source": "ms_pool_entries",
        }
    return subjects


def _env_hits(
    subjects: dict[str, dict[str, Any]],
    *,
    env: dict[str, Any] | None,
    biz_date: _dt.date,
    env_stages: Sequence[str],
) -> list[dict[str, Any]]:
    """情绪闸·环境档判定 (SPEC §8.3 emotion_ebb): 环境档 ∈ ``env_stages`` 全码命中.

    冰点档有两源: 温度计读数在场时的机械判档, 与读数缺失的 fail-closed 默认档
    (§6.4) —— 后者不得触发退出建议 (缺数据不动作), 按 ``thermo_stage`` 在场性
    区分 (2026-09-11 审计 fail-open 同族纪律)。
    """
    if not env:
        return []
    stage = str(env.get("env_stage") or "")
    if stage not in tuple(env_stages):
        return []
    thermo_stage = env.get("thermo_stage")
    if stage == ENV_ICE and not thermo_stage:
        logger.debug("环境档冰点但温度计读数缺席 (fail-closed 默认档), 情绪闸不动作: %s", biz_date)
        return []
    evidence: dict[str, Any] = {
        "date": biz_date.isoformat(),
        "env_stage": stage,
        "thermo_stage": thermo_stage,
        "ebb": bool(env.get("ebb")),
        "env_coeff": _round(env.get("env_coeff")),
    }
    hits: list[dict[str, Any]] = []
    for code in sorted(subjects):
        path = str(subjects[code].get("path_type") or "")
        hits.append(
            {
                "code": code,
                "gate": GATE_ENV,
                "reason": EXIT_EMOTION_EBB,
                "action": (ACTION_CLEAR if path == "board_leader" else ACTION_REDUCE_TO_ENV_COEFF),
                "clause": "env_stage",
                "evidence": {**evidence, "path_type": path},
            }
        )
    return hits


def _reflex_hits(
    subjects: dict[str, dict[str, Any]],
    *,
    quick: dict[str, Any] | None,
    slow: dict[str, Any] | None,
    biz_date: _dt.date,
) -> list[dict[str, Any]]:
    """情绪闸·反身性双确认 (SPEC §8.4): 快环 exhausted + 慢环 dulled 全码命中.

    判定复用 ``reflexivity.reflexivity_signal`` (单一权威, 不重算快慢环口径);
    仅双确认 (fast_exhausted and slow_dulled) 触发退出建议 —— 单快环确认是
    「降仓观察」不是退出, 不在本闸 (诚实边界)。
    """
    if not quick or not slow:
        return []
    signal = reflexivity_signal(quick, slow)
    if not (signal.get("fast_exhausted") and signal.get("slow_dulled")):
        return []
    evidence: dict[str, Any] = {
        "date": biz_date.isoformat(),
        "fast_exhausted": True,
        "slow_dulled": True,
        "signals": list(quick.get("signals") or []),
        "high_board_pctile": _round(quick.get("high_board_pctile")),
        "promotion_3down": bool(quick.get("promotion_3down")),
        "note": "正反馈衰竭 + 利好钝化双确认 (§8.4)",
    }
    hits: list[dict[str, Any]] = []
    for code in sorted(subjects):
        path = str(subjects[code].get("path_type") or "")
        hits.append(
            {
                "code": code,
                "gate": GATE_REFLEX,
                "reason": EXIT_CROWDING_TOP,
                "action": ACTION_CLEAR if path == "board_leader" else ACTION_HALVE,
                "clause": "reflexivity_double_confirm",
                "evidence": {**evidence, "path_type": path},
            }
        )
    return hits


def scan_fast_exits(
    *,
    biz_date: _dt.date,
    board_by_day: dict[_dt.date, list[dict[str, Any]]] | None = None,
    score_rows: Sequence[dict[str, Any]] | None = None,
    pool_entries: Sequence[dict[str, Any]] | None = None,
    closes_by_code: dict[str, list[float]] | None = None,
    today_bar_by_code: dict[str, dict[str, Any]] | None = None,
    env: dict[str, Any] | None = None,
    reflex_quick: dict[str, Any] | None = None,
    reflex_slow: dict[str, Any] | None = None,
    trade_through_codes: set[str] | None = None,
    min_prev_boards: int = _DEF_MIN_PREV_BOARDS,
    ma_short: int = _DEF_MA_SHORT,
    ma_long: int = _DEF_MA_LONG,
    env_stages: Sequence[str] = (ENV_RECEDE, ENV_ICE),
) -> list[dict[str, Any]]:
    """三快闸机械判定 (纯函数, 无 IO; SPEC §8.3/§8.4).

    输入: 近 N 日 ``ms_board_series`` 行 (``board_by_day``) / 当日 ``ms_scores``
    行 / 活跃池条目 / 1d 收盘序列 (均线闸) / **当日 bar 证据面**
    (``today_bar_by_code``) / 环境档读数 (``ms_env`` payload) / 反身性快慢环读数 /
    当日承接信号码集。输出逐条 ``{code, gate, reason, action, clause, evidence}``
    (evidence 含判定数值与日期, 可逐条回放)。

    ``today_bar_by_code`` (SM-1, 2026-12-01) = ``{code: {"last_day", "pre_close",
    "is_limit_down"}}``: 给出时板闸/线闸只对**末根 bar 日期 == 业务日**的码判定,
    跌停改用交易所权威 ``is_limit_down`` / 当日前收口径。``None`` = 旧调用契约
    (只凭收盘序列), 生产装配两条路径均供给证据面。

    fail-closed: 任一子句所需数据缺失 (承接读数 None / 收盘序列缺 / 成本基准缺 /
    当日涨停序列缺席 / 当日 bar 证据缺失) → 该子句不产出, 不凭缺数据误触发。
    """
    subjects = _subject_map(score_rows, pool_entries)
    board_map = board_by_day or {}
    # 当日序列在库 = 读数可得 (整日缺席 → 板闸子句 fail-closed, 不把缺数据当断板)
    today_series_known = biz_date in board_map
    prev_days = [d for d in sorted(board_map) if d < biz_date]
    prev_day = prev_days[-1] if prev_days else None
    today_rows = {
        _code_of(r.get("code")): r
        for r in (board_map.get(biz_date) or [])
        if _code_of(r.get("code"))
    }
    prev_rows = {
        _code_of(r.get("code")): r
        for r in ((board_map.get(prev_day) or []) if prev_day is not None else [])
        if _code_of(r.get("code"))
    }
    closes_map = closes_by_code or {}
    hits: list[dict[str, Any]] = []
    for code in sorted(subjects):
        subject = subjects[code]
        path = str(subject.get("path_type") or "")
        if path == "board_leader":
            hit = _board_gate(
                code=code,
                biz_date=biz_date,
                today_series_known=today_series_known,
                prev_day=prev_day,
                prev_row=prev_rows.get(code),
                today_row=today_rows.get(code),
                closes=closes_map.get(code),
                trade_through_codes=trade_through_codes,
                min_prev_boards=min_prev_boards,
                today_bar_by_code=today_bar_by_code,
            )
            if hit is not None:
                hits.append(hit)
        elif path == "trend_surge":
            hit = _ma_gate(
                code=code,
                biz_date=biz_date,
                closes=closes_map.get(code),
                entry_price=subject.get("entry_price"),
                ma_short=ma_short,
                ma_long=ma_long,
                today_bar_by_code=today_bar_by_code,
            )
            if hit is not None:
                hits.append(hit)
        # 其他分型 (event_pulse / 未分型): 无三快闸路径专属机械闸; 未分型
        # (path_type 缺失) 不硬套口径 (fail-closed), 仅参与全局情绪闸
    hits.extend(_env_hits(subjects, env=env, biz_date=biz_date, env_stages=env_stages))
    hits.extend(_reflex_hits(subjects, quick=reflex_quick, slow=reflex_slow, biz_date=biz_date))
    return hits


# ---- 留痕写入 ----


def _hit_rank(hit: dict[str, Any]) -> int:
    key = (str(hit.get("gate") or ""), str(hit.get("reason") or ""))
    return _HIT_PRIORITY.index(key) if key in _HIT_PRIORITY else len(_HIT_PRIORITY)


def collapse_exit_rows(
    exits: Sequence[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """按码折叠判定 (同码多闸取最高优先, 全部命中保留) → {code: [hit,...]}.

    store ``log_admissions`` 幂等自然键 (biz_date, pool_layer, code, decision)
    不含 reason (#5049) —— 同码同日多闸分行会互相 DELETE 覆盖, 故每 (日, 码)
    只落一行, 其余命中进 payload["hits"] 保逐条回放 (§15-3)。
    """
    by_code: dict[str, list[dict[str, Any]]] = {}
    for hit in exits:
        code = _code_of(hit.get("code"))
        if not code:
            continue
        by_code.setdefault(code, []).append(hit)
    for code in by_code:
        by_code[code] = sorted(by_code[code], key=_hit_rank)
    return by_code


def _row_payload(row_hits: Sequence[dict[str, Any]]) -> str:
    top = row_hits[0]
    payload = {
        "source": "ms.exits",
        "gate": top.get("gate"),
        "reason": top.get("reason"),
        "action": top.get("action"),
        "clause": top.get("clause"),
        "evidence": top.get("evidence") or {},
        "hits": [
            {
                "gate": h.get("gate"),
                "reason": h.get("reason"),
                "action": h.get("action"),
                "clause": h.get("clause"),
                "evidence": h.get("evidence") or {},
            }
            for h in row_hits
        ],
    }
    return json.dumps(payload, ensure_ascii=False, allow_nan=False, sort_keys=True)


def _guard_existing_exits(
    st: Any, biz_date: _dt.date, rows: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], int]:
    """旧行 top 严格高于新 top (``_HIT_PRIORITY``) → 保留旧 top 仅并入新命中 (无新增不写), 否则覆盖 (MS-N04); 读旧行失败上抛."""
    old: dict[str, dict[str, Any]] = {}
    for r in st.admission_rows(biz_date, POOL_LAYER_MS_EXIT):
        try:
            pl = json.loads(r.get("payload") or "{}")
        except (TypeError, ValueError) as e:
            logger.debug("ms_exit 旧行载荷不可解析 %s: %r", r.get("code"), e)
            continue
        if r.get("decision") == DECISION_REJECTED and isinstance(pl, dict):
            old[str(r.get("code"))] = pl
    out: list[dict[str, Any]] = []
    kept = 0
    for row in rows:
        prev = old.get(row["code"])
        if prev is None or _hit_rank(prev) >= _hit_rank(row):
            out.append(row)
            continue
        kept += 1
        have = prev.get("hits") or []
        seen = {(h.get("gate"), h.get("reason")) for h in have}
        new = json.loads(row["admission"][5])["hits"]
        fresh = [h for h in new if (h.get("gate"), h.get("reason")) not in seen]
        if fresh:
            payload = _row_payload([*(have or [prev]), *fresh])
            out.append({**row, "admission": (*row["admission"][:4], prev["reason"], payload)})
    return out, kept


def apply_fast_exits(
    cfg: Any,
    st: Any,
    *,
    biz_date: _dt.date,
    exits: Sequence[dict[str, Any]],
    dry_run: bool = False,
) -> dict[str, Any]:
    """判定 → ``pool_admission_log`` 留痕 (pool_layer=ms_exit, decision=rejected).

    只写留痕 (不改池成员、不写再入冷却 —— ms 为研究域, 退出动作由既有流程/人工
    消费); 幂等由 store ``log_admissions`` 自然键承担 (重跑同 (日,码) 覆盖单行,
    不重复灌水)。``dry_run=True`` → 只返回将写行, 不触库。
    """
    by_code = collapse_exit_rows(exits)
    rows: list[dict[str, Any]] = []
    for code in sorted(by_code):
        row_hits = by_code[code]
        top = row_hits[0]
        rows.append(
            {
                "code": code,
                "gate": top.get("gate"),
                "reason": top.get("reason"),
                "action": top.get("action"),
                "hits_n": len(row_hits),
                "admission": (
                    biz_date.isoformat(),
                    POOL_LAYER_MS_EXIT,
                    code,
                    DECISION_REJECTED,
                    str(top.get("reason")),
                    _row_payload(row_hits),
                ),
            }
        )
    summary = {
        "ok": True,
        "dry_run": bool(dry_run),
        "written_n": 0,
        "codes_n": len(rows),
        "hits_n": len(exits),
        "rows": rows,
        "message": "",
    }
    if dry_run:
        summary["message"] = f"dry_run: 将写 {len(rows)} 行 (ms_exit), 未触库"
        return summary
    if not rows:
        summary["message"] = "无判定: 零写入 (append-only, 不撤回本日旧行)"
        return summary
    try:
        to_write, kept_n = _guard_existing_exits(st, biz_date, rows)
    except Exception as e:  # 旧行不可读: 故障≠无旧行, 零写入并回报
        logger.warning("ms_exit 旧行读取失败, 本次零写入: %r", e)
        summary.update(ok=False, guard_fault=repr(e)[:120], message="旧行读取失败: 零写入")
        return summary
    summary["kept_n"] = kept_n
    if to_write:
        summary["written_n"] = int(st.log_admissions([r["admission"] for r in to_write]))
    summary["message"] = f"ms_exit 留痕 {summary['written_n']} 行 (判定 {len(exits)} 条)"
    return summary


# ---- 装配 (IO) ----


def _read_env(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    """当日 ``ms_env_YYYYMMDD.json`` 读数 (环境档 + 快环段); 缺失/损坏 → None.

    只读**当日**文件 (PIT: 情绪闸触发基准 = 当日盘后读数); 路径命名与
    ``ms.pools._env_file_path`` 同约定 (收敛时改导入, 已登记回报)。
    """
    path = cfg.ms_dir / f"ms_env_{biz_date.strftime('%Y%m%d')}.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("ms_env 读数不可读 %s: %r", path.name, e)
        return None
    return payload if isinstance(payload, dict) and payload else None


def _quick_from_env(env: dict[str, Any] | None) -> dict[str, Any] | None:
    """ms_env 落盘的 reflexivity 段 → ``daily_quick_loop`` 同构快环读数.

    env 段键名 ``fast_exhausted`` vs ``reflexivity_signal`` 读 ``exhausted``
    (2026-09-11 审计 B1 键名断裂同型) → 此处归一; 归一口径与
    ``reflexivity.read_latest_quick`` 一致 (后者取 ≤ biz_date 最近一份, 本函数
    只接当日 env, 由 ``_read_env`` 保证 PIT)。
    """
    if not env:
        return None
    seg = env.get("reflexivity")
    if not isinstance(seg, dict) or not seg:
        return None
    return {
        "exhausted": bool(seg.get("fast_exhausted")),
        "signals": list(seg.get("signals") or []),
        "day_action": seg.get("action"),
        "high_board_pctile": seg.get("high_board_pctile"),
        "promotion_3down": seg.get("promotion_3down"),
        "source": "ms_env",
    }


def _read_reflex_slow(
    cfg: Any,
    biz_date: _dt.date,
    *,
    max_age_days: int = _DEF_SLOW_MAX_AGE_DAYS,
) -> dict[str, Any] | None:
    """≤ biz_date 最近一份 ms_review 投影的慢环读数 (dulled), 带新鲜度闸.

    慢环是周频读数 (§8.4), 但用陈旧读数触发退出 = 拿历史态当当日态 —— 超
    ``max_age_days`` 自然日 → 视为不可得 (fail-closed, 双确认不成立)。
    """
    reviews_dir = cfg.ms_dir / "reviews"
    for candidate in sorted(reviews_dir.glob("ms_review_*.json"), reverse=True):
        stamp = candidate.stem.rsplit("_", 1)[-1]
        if len(stamp) != 8 or not stamp.isdigit() or stamp > biz_date.strftime("%Y%m%d"):
            continue
        try:
            payload = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.debug("ms_review 投影不可读 %s: %r", candidate.name, e)
            continue
        slow = payload.get("reflexivity_slow")
        if not isinstance(slow, dict) or not slow:
            continue
        try:
            day = _dt.date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:]))
        except ValueError:
            # 定宽 8 位数字但非法日期 (如 ms_review_20260230.json): 跳过该文件。
            # 原实现该行落在上方 try 之外 → ValueError 抛穿 run_ms_fast_exits,
            # 当日三快闸留痕零写入 (崩批而非 fail-closed); 同函数其余读数一律 try
            # 隔离, 此处补齐 (审计 F-11, 2026-09-12)。
            logger.debug("ms_review 文件名日期非法, 跳过: %s", candidate.name)
            continue
        if (biz_date - day).days > int(max_age_days):
            logger.debug(
                "慢环读数陈旧 (%s → %s, > %d 日): 双确认不成立 (fail-closed)",
                stamp,
                biz_date.isoformat(),
                max_age_days,
            )
            return None
        return slow
    return None


def _read_trade_through_signals(st: Any, biz_date: _dt.date) -> set[str] | None:
    """当日「承接」信号码集 (弱转强 / 竞价强势) —— 断板子句豁免输入.

    读数可得但为空集 = 当日确无承接 (事实); 读取失败 → None (不可得, 断板子句
    fail-closed 不触发) —— 与「无数据」不可混淆 (pool_write_retract_guard §0)。
    """
    try:
        rows = st.mt_signals_rows(since=biz_date)
    except Exception as e:
        logger.warning("承接信号读取失败 (断板子句 fail-closed): %s", str(e)[:80])
        return None
    out: set[str] = set()
    for row in rows:
        if str(row.get("biz_date") or "")[:10] != biz_date.isoformat():
            continue
        if str(row.get("signal_type") or "") in _TRADE_THROUGH_SIGNALS:
            code = _code_of(row.get("code"))
            if code:
                out.add(code)
    return out


def _default_price_loader(
    codes: list[str], biz_date: _dt.date, *, lookback_days: int | None = None
) -> dict[str, list[float]]:
    """1d 收盘序列装载 (均线闸输入): 带后缀码 + ``lt.factors.load_price_series``.

    与 ms 因子装载同权威 (lt.factors 单一实现); 裸码必须带后缀 (批量全炸
    invalid stockCode 实证); 取数失败 → 空 dict (诚实降级, 均线闸 fail-closed)。

    ``lookback_days`` 覆盖窗口长度 (日历日; 缺省 = ``lt.factors`` 的 1100):
    验证侧对同一码取「同起点双锚点」序列 (退出日 bar 对数) 时需要, 见
    ``ms.validate._break_ma_recoveries``。既有调用方不传即旧行为。
    """
    from my_trader_pkg.intel.lt.factors import load_price_series

    syms = _routed_symbols(codes)
    if not syms:
        return {}
    if lookback_days is None:
        return load_price_series(syms, as_of=biz_date)
    return load_price_series(syms, as_of=biz_date, lookback_days=int(lookback_days))


def run_ms_fast_exits(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    dry_run: bool = False,
    board_window: int = _DEF_BOARD_WINDOW,
    price_loader: Callable[[list[str], _dt.date], dict[str, list[float]]] | None = None,
    today_bar_loader: (Callable[[list[str], _dt.date], dict[str, dict[str, Any]]] | None) = None,
    entries: Sequence[dict[str, Any]] | None = None,
    score_rows: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """三快闸机械触发装配 (读库/读盘 → 扫描 → 留痕; 日频, SPEC §8.3/§15-3).

    - 只留痕 (pool_layer=ms_exit) 不改池成员、不写冷却; ``dry_run=True`` 只返回
      将写行不触库; kill-switch = ``cfg.ms_fast_exits_enabled`` /
      env ``MT_MS_FAST_EXITS_DISABLED``;
    - 逐项读数隔离: 任一读数不可得 → 记 degraded + note, 对应子句 fail-closed
      不动作 (不凭缺数据误触发), 其余子句照常;
    - ``price_loader`` / ``today_bar_loader`` / ``entries`` / ``score_rows`` 为测试
      注入点 (默认走库 + ``lt.factors``)。``today_bar_loader`` 供当日 bar 证据面
      (末根日期 / 交易所前收 / 权威跌停标记; SM-1): 只在未注入 ``price_loader``
      时由默认 meta 装载器一并供给; 显式注入 ``price_loader`` 而**不注入**
      ``today_bar_loader`` 时按旧调用契约 (无日期证据) 走既有口径。
    """
    if not fast_exits_enabled(cfg):
        return {
            "ok": True,
            "degraded": False,
            "dry_run": bool(dry_run),
            "skipped": True,
            "message": (
                "ms 三快闸机械触发已关闭 (kill-switch: cfg.ms_fast_exits_enabled "
                f"/ env {_KILL_SWITCH_ENV})"
            ),
            "stats": {},
            "exits": [],
        }
    degraded = False
    notes: list[str] = []
    try:
        pool_entries = (
            list(entries) if entries is not None else list(st.ms_pool_entries(active_only=True))
        )
    except Exception as e:
        pool_entries, degraded = [], True
        notes.append(f"池条目读取失败: {str(e)[:80]}")
    try:
        scores = list(score_rows) if score_rows is not None else list(st.ms_scores_rows(biz_date))
    except Exception as e:
        scores, degraded = [], True
        notes.append(f"评分行读取失败: {str(e)[:80]}")
    board_by_day: dict[_dt.date, list[dict[str, Any]]] = {}
    try:
        for d in st.ms_board_series_dates(limit=int(board_window)):
            board_by_day[d] = list(st.ms_board_series_rows(d))
    except Exception as e:
        board_by_day, degraded = {}, True
        notes.append(f"涨停序列读取失败: {str(e)[:80]}")
    boards_fresh = biz_date in board_by_day
    if not boards_fresh:
        notes.append(f"当日涨停序列缺席 ({biz_date.isoformat()}): 板闸 fail-closed 不动作")
    env = _read_env(cfg, biz_date)
    if env is None:
        notes.append(
            f"当日环境档读数缺席 (ms_env_{biz_date.strftime('%Y%m%d')}.json): 情绪闸不动作"
        )
    slow = _read_reflex_slow(cfg, biz_date)
    if slow is None:
        notes.append("慢环读数不可得 (无新鲜 ms_review 投影): 反身性双确认不成立")
    trade_through = _read_trade_through_signals(st, biz_date)
    if trade_through is None:
        notes.append("承接信号读取失败: 断板子句 fail-closed 不动作")

    subjects = _subject_map(scores, pool_entries)
    closes_by_code: dict[str, list[float]] = {}
    # 当日 bar 证据面: None = 未提供 (旧调用契约), 非 None = 严格口径 (SM-1)
    today_bar_by_code: dict[str, dict[str, Any]] | None = None
    ma_codes = sorted(
        code
        for code, s in subjects.items()
        if str(s.get("path_type") or "") in {"trend_surge", "board_leader"}
    )
    if ma_codes:
        if price_loader is None and today_bar_loader is None:
            # 默认路径: 一次 meta 取数同时供收盘序列与末根日期, 不重复取行情。
            try:
                metas = default_price_meta_loader(ma_codes, biz_date) or {}
            except Exception as e:
                metas, degraded = {}, True
                notes.append(f"1d 收盘序列读取失败 (线闸 fail-closed): {str(e)[:80]}")
            closes_by_code = {
                str(code): [float(x) for x in (info.get("closes") or [])]
                for code, info in metas.items()
                if info.get("closes")
            }
            today_bar_by_code = {
                str(code): {
                    "last_day": str(info.get("last_date") or ""),
                    "pre_close": info.get("pre_close"),
                }
                for code, info in metas.items()
            }
        else:
            loader = price_loader or _default_price_loader
            try:
                closes_by_code = loader(ma_codes, biz_date) or {}
            except Exception as e:
                closes_by_code, degraded = {}, True
                notes.append(f"1d 收盘序列读取失败 (线闸 fail-closed): {str(e)[:80]}")
            if today_bar_loader is not None:
                try:
                    today_bar_by_code = today_bar_loader(ma_codes, biz_date) or {}
                except Exception as e:
                    today_bar_by_code, degraded = {}, True
                    notes.append(f"当日 bar 证据读取失败 (板闸/线闸 fail-closed): {str(e)[:80]}")
        if not closes_by_code:
            notes.append("1d 收盘序列为空 (线闸 fail-closed 不动作)")
    exits = scan_fast_exits(
        biz_date=biz_date,
        board_by_day=board_by_day,
        score_rows=scores,
        pool_entries=pool_entries,
        closes_by_code=closes_by_code,
        today_bar_by_code=today_bar_by_code,
        env=env,
        reflex_quick=_quick_from_env(env),
        reflex_slow=slow,
        trade_through_codes=trade_through,
    )
    applied = apply_fast_exits(cfg, st, biz_date=biz_date, exits=exits, dry_run=dry_run)
    if applied.get("guard_fault"):
        notes.append(f"ms_exit 旧行读取失败 (零写入): {applied['guard_fault']}")
    degraded = degraded or not boards_fresh or env is None or bool(applied.get("guard_fault"))
    ok = bool(subjects) or env is not None or boards_fresh
    if not ok:
        notes.append("输入全缺 (无池条目/评分行/涨停序列/环境档): 拒绝空跑")
    message = (
        f"ms 三快闸机械扫描: 主体 {len(subjects)} 只, 判定 {len(exits)} 条, "
        f"{'将写' if dry_run else '留痕'} {applied['written_n']} 行 "
        f"(板闸/线闸/情绪闸; deployable=False 不改池成员)"
    )
    if notes:
        message += " | " + "; ".join(notes)
    return {
        "ok": ok,
        "degraded": bool(degraded),
        "dry_run": bool(dry_run),
        "skipped": False,
        "message": message,
        "stats": {
            "subjects_n": len(subjects),
            "hits_n": len(exits),
            "written_n": int(applied["written_n"]),
            "codes_n": int(applied["codes_n"]),
            "board_days_n": len(board_by_day),
            "boards_fresh": boards_fresh,
            "env_available": env is not None,
            "slow_available": slow is not None,
            "trade_through_available": trade_through is not None,
            "ma_codes_n": len(ma_codes),
            "closes_n": len(closes_by_code),
        },
        "exits": exits,
        "rows": applied["rows"],
    }


__all__ = [
    "ACTION_CLEAR",
    "ACTION_HALVE",
    "ACTION_NEXT_DAY_EXIT",
    "ACTION_REDUCE_TO_ENV_COEFF",
    "ACTIONS",
    "DECISION_REJECTED",
    "GATE_BOARD",
    "GATE_ENV",
    "GATE_MA",
    "GATE_REFLEX",
    "POOL_LAYER_MS_EXIT",
    "REASONS",
    "apply_fast_exits",
    "collapse_exit_rows",
    "fast_exits_enabled",
    "run_ms_fast_exits",
    "scan_fast_exits",
]
