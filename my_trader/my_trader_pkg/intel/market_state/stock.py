"""MSAS 个股层 M4 —— 个股冷热特征逐日沉淀（只落盘不消费）—— SPEC §6.5。

**定位（影子期，零行为消费）**：把**既有表/工件里已经存在的**个股冷热事实逐日
装配成一条可回放的时间序列，原子落
``data/intel/market_state/stock/features_YYYYMMDD.json``，供「≥1 季度后」的 M4
标定使用（SPEC §6.5 时间域约束）。本模块**只读聚合既有产物，不重算任何既有指标，
不新造特征，不产出任何买卖信号**（SPEC §1.3/§5.1/§13 权威源唯一纪律）。

**五个 SPEC §6.5 特征族与单源**（每键唯一来源，禁跨源拼口径）::

    题材拥挤度    theme_id / theme_stage / theme_crowding_pct
    封单强度      seal_strength（+ 封板五因子原始字段，同源 zt_pool）
    龙虎榜机构净买 lhb_inst_net_wan
    缩量加速      volume_ratio / mom20 / mom60
    位置安全      dd_52w_pct / ma_bull / rps120 / rps250

- **ms 侧**：``ms_scores.payload`` 单源（ms 批 16:25 落盘；MSAS 只读不重算）。
- **zt 侧**：``documents(doc_type='zt_pool')`` 单源，走 ``intel.store`` 的权威解析
  （``read_zt_pool_rows``，禁第二份解析实现）。``seal_strength`` = 封板资金 ÷
  流通市值，**口径与 ``st/factors.capital_factors`` 的 ``seal_ratio`` 逐字同式**
  （该值在 st 侧属批内中间量、未落盘；本模块只沉淀同一口径，禁另行演化；
  ``tests/test_intel_market_state_m4_20260913.py`` 有跨模块漂移守卫钉）。
- **题材侧**：``theme_stage/stage_YYYYMMDD.json`` 工件（ms 批落盘）单源读五态，
  本模块**不判五态**。

**诚实边界（与 M2/M3 同纪律）**:
- 缺数据一律记 ``None``，**禁记 0**；来源覆盖率逐键落 ``coverage`` 计数可判别。
- 表/工件不可读 → 该源 ``unreadable``（与「当日确实无数据」形态可判别）；三源全部
  不可读 → 整体 ``status=unreadable``。
- **三源皆空不落盘**（``status=insufficient``）—— 数据源失败 ≠ 空结论，禁写空工件
  顶掉已有序列（``pool_write_retract_guard.md`` §3 同纪律）。
- **PIT**：全部按 ``biz_date`` 精确取当日行/当日工件，未来行不取。
- 幂等：无时间戳字段，同输入重跑**逐字节一致**（``atomic_write_json`` 原子替换）。

**未落盘的缺口（诚实登记，见 ``artifact['gaps']``）**:
- ``theme_crowding_pct``（题材拥挤度分位）权威口径需价量（``close×vol``，见
  ``theme_stage.theme_amount_share_pct``），该序列未落盘 → MSAS 禁自读行情，恒 None。
- st 口径的缩量加速（连板≥3 且当日额 < 前日额）与位置安全原始因子同为批内中间量、
  未落盘 → 本序列沉淀 ms 侧可得素材（``volume_ratio``/``mom20``/``dd_52w_pct`` …）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.num_utils import to_finite_float as _num
from my_trader_pkg.intel.market_state import constants as C

logger = logging.getLogger("intel.market_state.stock")

# 特征键 → **单源**声明（审计面；每键唯一来源，禁跨源拼口径 —— 测试钉校验键集与单源）
FEATURE_SOURCES: dict[str, str] = {
    "theme_id": "ms_scores.payload.theme_id",
    "theme_stage": "theme_stage/stage_YYYYMMDD.json (ms 批落盘工件)",
    "theme_crowding_pct": "未落盘 (口径需 close×vol, 见 theme_stage.theme_amount_share_pct) → 恒 None",
    "seal_strength": "documents(zt_pool) 封板资金÷流通市值 (口径同 st/factors.capital_factors)",
    "seal_amount": "documents(zt_pool) 封板资金",
    "float_mv": "documents(zt_pool) 流通市值",
    "board_count": "documents(zt_pool) 连板数",
    "break_times": "documents(zt_pool) 炸板次数",
    "first_seal": "documents(zt_pool) 首次封板时间",
    "turnover": "documents(zt_pool) 换手率",
    "lhb_inst_net_wan": "ms_scores.payload.lhb_inst_net_wan",
    "volume_ratio": "ms_scores.payload.volume_ratio",
    "mom20": "ms_scores.payload.mom20",
    "mom60": "ms_scores.payload.mom60",
    "rps120": "ms_scores.payload.rps120",
    "rps250": "ms_scores.payload.rps250",
    "dd_52w_pct": "ms_scores.payload.dd_52w_pct",
    "ma_bull": "ms_scores.payload.ma_bull",
    "play_type": "st_scores.play_type",
}

# 行内元数据键 (非特征: 来源覆盖标记, 供「缺数据 vs 无该源」判别)
_META_KEYS = ("src",)

# SPEC §6.5 五族 → 特征键归组 (测试钉校验: 全覆盖且互不重叠)
FEATURE_GROUPS: dict[str, tuple[str, ...]] = {
    "题材拥挤度": ("theme_id", "theme_stage", "theme_crowding_pct"),
    "封单强度": (
        "seal_strength",
        "seal_amount",
        "float_mv",
        "board_count",
        "break_times",
        "first_seal",
        "turnover",
    ),
    "龙虎榜机构净买": ("lhb_inst_net_wan",),
    "缩量加速": ("volume_ratio", "mom20", "mom60"),
    "位置安全": ("dd_52w_pct", "ma_bull", "rps120", "rps250"),
    # st 分型 = 未来标定的**分组键** (五型打法族), 非 SPEC 五族之一, 故单列
    "st 分型(分组键)": ("play_type",),
}

_MS_KEYS = (
    "theme_id",
    "lhb_inst_net_wan",
    "volume_ratio",
    "mom20",
    "mom60",
    "dd_52w_pct",
    "ma_bull",
    "rps120",
    "rps250",
)
_GAPS = (
    "题材拥挤度 theme_crowding_pct: 权威口径需价量 (theme_stage.theme_amount_share_pct), "
    "该序列未落盘 → MSAS 禁自读行情, 恒 None (待 ms 侧落盘后接线)",
    "st 口径缩量加速 (连板≥3 且当日额<前日额) 与位置安全原始因子为 st 批内中间量、未落盘 "
    "→ 本序列只沉淀 ms 侧可得素材 (volume_ratio/mom20/dd_52w_pct/ma_bull/rps120/rps250)",
    "温度分标定 pending: 需 ≥1 季度序列积累 (SPEC §6.5 时间域约束), 当前零行为消费",
)


def stock_dir(cfg: Any) -> Path:
    return Path(cfg.market_state_dir) / "stock"


def stock_artifact_path(cfg: Any, biz_date: _dt.date) -> Path:
    return stock_dir(cfg) / f"features_{biz_date.strftime('%Y%m%d')}.json"


def _is_bare_code(code: str) -> bool:
    return len(code) == 6 and code.isascii() and code.isdigit()


def _put_fact(target: dict[str, Any], conflicts: set[str], key: str, value: Any) -> None:
    """多来源同码同日合并: 值一致保留 / 缺测不覆盖已知 / 冲突置 None 并登记。

    同码同日多引擎 (``ms_scores`` 主键含 engine 维) 是既有事实; 冲突时**不猜**
    (同 ``st/factors`` 龙虎榜机构净额冲突纪律: 冲突则降级为缺失)。
    """
    if key in conflicts:
        return
    if value is None:  # 缺测不覆盖已知, 也不与已知值构成「冲突」(缺测 ≠ 冲突)
        return
    if key not in target or target[key] is None:
        target[key] = value
        return
    if target[key] != value:
        target[key] = None
        conflicts.add(key)


def _ms_factor(payload: dict[str, Any], key: str) -> Any:
    """取 ms 因子值 —— 兼容**两代 payload 形态**（生产实证，两形态并存）::

    - trend 引擎: 因子**平铺 payload 顶层**（``trend_engine`` 组装, 2026-09-14 实测）;
    - board 引擎: 因子嵌在 ``payload["factors"]``（``packs[code]["factors"]`` 原样落盘,
      2026-09-11 实测）。

    只做读取兼容，**不改写上游**（上游形态收敛属 ms 泳道事权）。
    """
    if key in payload:
        return payload.get(key)
    factors = payload.get("factors")
    if isinstance(factors, dict):
        return factors.get(key)
    return None


def _read_ms_factors(
    db_path: Path, biz_date: _dt.date
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """ms 侧逐票因子 (``ms_scores.payload`` 单源; 多引擎冲突 → None)。"""
    from my_trader_pkg.intel.store import read_only_rows

    try:
        rows = read_only_rows(
            db_path,
            "SELECT engine, code, payload FROM ms_scores WHERE biz_date=? ORDER BY code, engine",
            (biz_date.isoformat(),),
        )
    except sqlite3.Error as e:  # 库文件缺失/损坏/表不存在 → 诚实 unreadable
        return {}, {"status": "unreadable", "n": 0, "note": f"ms_scores 不可读: {str(e)[:80]}"}
    out: dict[str, dict[str, Any]] = {}
    conflicts: dict[str, set[str]] = {}
    bad = 0
    nested = 0
    for r in rows:
        code = str(r["code"] or "")
        if not _is_bare_code(code):
            continue
        try:
            payload = json.loads(r["payload"] or "{}")
        except (json.JSONDecodeError, TypeError):
            payload = None
        if not isinstance(payload, dict):
            bad += 1
            continue
        if "factors" in payload:
            nested += 1
        row = out.setdefault(code, {})
        conf = conflicts.setdefault(code, set())
        for key in _MS_KEYS:
            value = _ms_factor(payload, key)
            if key == "ma_bull":
                value = bool(value) if isinstance(value, bool) else None
            elif key != "theme_id":
                value = _num(value)
            else:
                value = str(value) if value else None
            _put_fact(row, conf, key, value)
    n_conf = sum(1 for c in conflicts.values() if c)
    note = "ms_scores.payload 单源"
    if nested:
        note += f"; {nested} 行 board 引擎嵌套 factors 形态已兼容读取"
    if bad:
        note += f"; {bad} 行 payload 损坏已跳过"
    if n_conf:
        note += f"; {n_conf} 码多引擎冲突字段降级 None"
    return out, {"status": "ok", "n": len(out), "note": note}


def _read_st_play_type(db_path: Path, biz_date: _dt.date) -> tuple[dict[str, str], dict[str, Any]]:
    """st 侧分型 (``st_scores.play_type`` 单源; 五维分不重复沉淀 —— 同键可 join)。"""
    from my_trader_pkg.intel.store import read_only_rows

    try:
        rows = read_only_rows(
            db_path,
            "SELECT code, play_type FROM st_scores WHERE biz_date=? ORDER BY code",
            (biz_date.isoformat(),),
        )
    except sqlite3.Error as e:
        return {}, {"status": "unreadable", "n": 0, "note": f"st_scores 不可读: {str(e)[:80]}"}
    out: dict[str, str] = {}
    for r in rows:
        code = str(r["code"] or "")
        if _is_bare_code(code) and str(r["play_type"] or ""):
            out[code] = str(r["play_type"])
    return out, {"status": "ok", "n": len(out), "note": "st_scores.play_type 单源"}


def _read_zt_facts(
    db_path: Path, biz_date: _dt.date
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """涨停池逐票事实 (``documents(doc_type='zt_pool')`` 单源, 权威解析在 intel.store)。"""
    from my_trader_pkg.intel import store as _store

    try:
        rows = _store.read_zt_pool_rows(db_path, biz_date)
    except sqlite3.Error as e:
        return {}, {"status": "unreadable", "n": 0, "note": f"documents 不可读: {str(e)[:80]}"}
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        code = str(r.get("code") or "")
        if not _is_bare_code(code):
            continue
        seal = _num(r.get("seal_amount"))
        mv = _num(r.get("float_mv"))
        # 封单强度 = 封板资金 ÷ 流通市值 (口径同 st/factors.capital_factors.seal_ratio,
        # round 6; st 侧为批内中间量未落盘, 此处只沉淀同一口径, 漂移由测试钉守卫)
        strength = round(seal / mv, 6) if (seal is not None and mv is not None and mv > 0) else None
        out[code] = {
            "seal_strength": strength,
            "seal_amount": seal,
            "float_mv": mv,
            "board_count": r.get("board_count"),
            "break_times": r.get("break_times"),
            "first_seal": r.get("first_seal"),
            "turnover": _num(r.get("turnover")),
        }
    return out, {"status": "ok", "n": len(out), "note": "documents(zt_pool) 单源"}


def _read_theme_stages(cfg: Any, biz_date: _dt.date) -> tuple[dict[str, str], dict[str, Any]]:
    """题材五态工件 (题材侧单源; 本模块不判五态, 只读 ms 批落盘的工件)。"""
    from my_trader_pkg.intel.theme_stage import artifact_path

    path = artifact_path(cfg, biz_date)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("题材五态工件不可读 (%s): %r", path.name, e)
        return {}, {
            "status": "insufficient",
            "n": 0,
            "note": f"题材五态工件缺失 ({path.name}) —— 当日 ms 批未跑或生态缺数据",
        }
    stages = payload.get("stages") if isinstance(payload, dict) else None
    if not isinstance(stages, dict):
        return {}, {"status": "insufficient", "n": 0, "note": "题材五态工件结构非法"}
    return (
        {str(k): str(v) for k, v in stages.items() if v},
        {"status": "ok", "n": len(stages), "note": "theme_stage 工件单源"},
    )


def accumulate_stock_features(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """M4 个股冷热特征逐日沉淀（只落盘不消费；SPEC §6.5）。

    装配 = ms 侧因子 + st 侧分型 + zt 侧封板事实 + 题材五态，逐票一行（universe =
    三源码集并集）。原子落 ``market_state/stock/features_YYYYMMDD.json``；三源皆空
    或全部不可读 → **不落盘**（数据源失败 ≠ 空结论，禁顶掉已有序列）。

    返回摘要 dict（``status``/``n_codes``/``coverage``/``source_status``/``gaps``/``artifact``）。
    """
    ms_map, ms_st = _read_ms_factors(cfg.db_path, biz_date)
    st_map, st_st = _read_st_play_type(cfg.db_path, biz_date)
    zt_map, zt_st = _read_zt_facts(cfg.db_path, biz_date)
    stages, th_st = _read_theme_stages(cfg, biz_date)

    codes = sorted(set(ms_map) | set(st_map) | set(zt_map))
    source_status = {
        "ms_scores": ms_st,
        "st_scores": st_st,
        "zt_pool": zt_st,
        "theme_stage": th_st,
    }
    unreadable_sources = [
        name
        for name in ("ms_scores", "st_scores", "zt_pool")
        if source_status[name]["status"] == "unreadable"
    ]
    base: dict[str, Any] = {
        "n_codes": len(codes),
        "source_status": source_status,
        "gaps": list(_GAPS),
    }
    if not codes:
        all_unreadable = all(
            source_status[k]["status"] == "unreadable"
            for k in ("ms_scores", "st_scores", "zt_pool")
        )
        status = "unreadable" if all_unreadable else "insufficient"
        logger.warning(
            "M4 个股特征: 三源皆空 (status=%s) → 不落盘 (禁以空工件顶掉已有序列)", status
        )
        return {
            **base,
            "status": status,
            "note": (
                "行源不可读 (库/表缺失) → 不落盘"
                if all_unreadable
                else "当日三源无行 → 不落盘 (空数据 ≠ 无特征)"
            ),
        }

    rows: dict[str, dict[str, Any]] = {}
    for code in codes:
        row: dict[str, Any] = {}
        src: list[str] = []
        ms_row = ms_map.get(code)
        if ms_row is not None:
            src.append("ms")
            row.update(ms_row)
            theme_id = ms_row.get("theme_id")
            row["theme_stage"] = stages.get(str(theme_id)) if theme_id else None
        if code in st_map:
            src.append("st")
            row["play_type"] = st_map[code]
        if code in zt_map:
            src.append("zt")
            row.update(zt_map[code])
        # 键集恒定 (含 None): 缺失可判别, 不因当日缺源而改变行形状
        row["theme_crowding_pct"] = None  # 缺口登记: 权威口径需价量 → 未落盘
        for key, _source in FEATURE_SOURCES.items():
            row.setdefault(key, None)
        row["src"] = src
        rows[code] = {key: row[key] for key in FEATURE_SOURCES} | {"src": src}

    coverage = {key: sum(1 for r in rows.values() if r[key] is not None) for key in FEATURE_SOURCES}
    artifact = {
        "date": biz_date.isoformat(),
        "schema_version": C.SCHEMA_VERSION,
        "calibration": "uncalibrated",
        "consumer": "none (影子期只落盘不消费, SPEC §6.5)",
        "source": "ms_scores.payload + st_scores.play_type + documents(zt_pool) + theme_stage 工件",
        "feature_sources": FEATURE_SOURCES,
        "n_codes": len(rows),
        "source_status": source_status,
        "coverage": coverage,
        "gaps": list(_GAPS),
        "rows": rows,
    }
    path = stock_artifact_path(cfg, biz_date)
    if unreadable_sources and path.exists():
        # 数据源失败 ≠ 空结论: 某源不可读时若照写, 该源字段会回退成 None 并顶掉
        # 同日已有完整工件 (pool_write_retract_guard.md §3 同纪律)。
        logger.warning(
            "M4 个股特征: 源不可读 (%s) 且当日工件已存在 → 保留原件, 不覆盖",
            ",".join(unreadable_sources),
        )
        return {
            **base,
            "status": "unreadable",
            "note": (f"源不可读 ({','.join(unreadable_sources)}) → 保留当日既有工件, 不覆盖"),
        }
    try:
        atomic_write_json(path, artifact)
    except OSError as e:  # 落盘失败不炸中枢 (与 M2/M3 同纪律)
        logger.warning("M4 个股特征落盘失败 (%s): %s", path.name, str(e)[:120])
        return {**base, "status": "error", "coverage": coverage, "note": "工件落盘失败"}
    status = "degraded" if unreadable_sources else "ok"
    note = "个股冷热特征逐日沉淀 (只落盘不消费; 温度分标定 pending)"
    if unreadable_sources:
        note = (
            f"部分源不可读 ({','.join(unreadable_sources)}) → 已落当日可见事实, "
            "缺失源字段为 None (无既有工件可保留)"
        )
    return {
        **base,
        "status": status,
        "calibration": "uncalibrated",
        "coverage": coverage,
        "artifact": f"stock/{path.name}",
        "note": note,
    }


def read_day_features(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    """当日特征工件只读回读 (注记层/研究侧入口); 缺失/损坏/日期不符 → None。"""
    path = stock_artifact_path(cfg, biz_date)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("M4 个股特征工件不可读 (%s): %r", path.name, e)
        return None
    if not isinstance(payload, dict) or payload.get("date") != biz_date.isoformat():
        return None
    return payload


def series_days(cfg: Any) -> int:
    """已沉淀日数 (features_*.json 计数; 目录缺失 → 0)。供标定进度注记。"""
    try:
        return sum(1 for _ in stock_dir(cfg).glob("features_*.json"))
    except OSError:  # pragma: no cover - 目录不可枚举 (权限/IO)
        return 0


def stock_feature_note(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """M4 个股层摘要注记（进 ``layers.stock``; **零消费**，温度分标定仍 pending）。

    读当日特征工件 → 计数摘要（覆盖率/来源状态/已沉淀日数）；工件缺失 →
    ``insufficient``（禁当 0；与「无特征」形态可判别）。
    """
    payload = read_day_features(cfg, biz_date)
    if payload is None:
        return {
            "status": "insufficient",
            "calibration": "uncalibrated",
            "note": "当日个股特征工件缺失 (M4 沉淀未跑或当日无行; 不落空工件)",
            "artifact": None,
            "days": series_days(cfg),
        }
    # 工件可被外部损坏: 内层结构非法一律降级 (与「根非 dict」同标准, 2026-09-13 盲审)
    raw_status = payload.get("source_status")
    status_map = raw_status if isinstance(raw_status, dict) else {}
    return {
        "status": "ok",
        "calibration": "uncalibrated",
        "note": "个股冷热特征逐日沉淀中 (只落盘不消费; 温度分标定 pending)",
        "n_codes": payload.get("n_codes"),
        "coverage": payload.get("coverage"),
        "source_status": {
            k: (v.get("status") if isinstance(v, dict) else None) for k, v in status_map.items()
        },
        "days": series_days(cfg),
        "gaps": payload.get("gaps"),
        "artifact": f"stock/features_{biz_date.strftime('%Y%m%d')}.json",
    }


__all__ = [
    "FEATURE_SOURCES",
    "FEATURE_GROUPS",
    "stock_dir",
    "stock_artifact_path",
    "accumulate_stock_features",
    "read_day_features",
    "series_days",
    "stock_feature_note",
]
