"""st 池产物面助手 (2026-09-15 自 ``st/pools.py`` 拆出).

质量棘轮 ``python_large_files`` 清偿 (宿主 1019 行 → 1000 行内): 本模块承接
``st.scan`` 日批与 UI **共用**的产物契约面 —— 池文件层受控枚举 ``_FILE_LAYERS``、
权威产物路径 ``st_pool_file_path``、幂等载荷哈希 ``payload_hash``、涨停复检文案
``_cross_msg``。**纯搬运零语义改动**: 函数体/注释与拆分前 ``st/pools.py`` 逐字节
相同, 宿主保留同名再导出 (F401 已全局豁免), 既有 ``st_pools.payload_hash`` /
``st_pools.st_pool_file_path`` 等调用面与 patch 目标不变。

2026-11-29 ST-N02: 同日有效重跑的准入撤回接线 (``log_scan_admissions``) 也落本模块 ——
与发布归档槽 ``previous`` 字节同源, 且只复用 ``IntelStore.retract_rerun_admissions``,
不另立撤回语义; 放在本模块也避免 1000 行宿主 ``st/pools.py`` 越过大小棘轮。

2026-12-03 短线池深度审计 P1-3 (硬降级不得撤回旧有效结论): 故障收据
(``st_scan_failure_YYYYMMDD.json``) 的路径/原子写/只读/清理, 与不可用日降级标记
落盘在本模块; ``build_scan_candidates`` 为候选条目装配的纯计算搬运 (零语义改动),
同样用于避免宿主越过 1000 行大小棘轮。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import as_cn

logger = logging.getLogger("intel.st.pool_artifacts")


# 池文件层受控枚举: primary (st.scan 日文件); watch/core 常驻 SQLite 条目
# (P4/P5 消费), 传入即 ValueError (镜像 mt _FILE_LAYERS).
_FILE_LAYERS = ("primary",)


def st_scan_publication_lock(cfg: Any, *, blocking: bool = True) -> AbstractContextManager[None]:
    """同一库的短线收盘扫描发布与评审写入共用互斥。"""
    db_path = Path(cfg.db_path).resolve()
    return exclusive_file_lock(
        db_path.with_name(f".{db_path.name}.st-scan.lock"), blocking=blocking
    )


def payload_hash(entries: list[Any]) -> str:
    """池文件 entries 的载荷哈希 (幂等重跑一致): 仅业务载荷, 不含运行期时间戳.

    与 mt/lt 同语义 (归一排序 JSON 键); 各泳道自持一份是既定惯例, 非双实现.
    自持豁免登记: 股票池跨泳道口径对照表_20260913.md 口径 9 (C-06 登档).
    """
    canon = json.dumps(entries, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _cross_msg(cross: dict[str, Any]) -> str:
    """涨停复检的 message 片段 (2026-09-15): 源缺失时不渲染「匹配率」。

    源 (zt_pool 文档) 缺失而 1d 自算可用时, 复检**不成立** —— 旧实现照旧打印
    「1d 复算交集 0 只, 匹配率 0.00%」, 读者会误判为两口径相互矛盾 (实证:
    2026-09-15 afterclose 挂死致涨停池未落库, message 报 0.00%, 真因是源缺失)。
    """
    if cross.get("source_missing"):
        return "源缺失: zt_pool 文档未落库, 涨停数为 1d 自算回退, 复检不参与"
    rate = cross.get("match_rate")
    shown = f"{rate:.2%}" if isinstance(rate, (int, float)) else "n/a"
    return f"1d 复算交集 {cross['match_n']} 只, 匹配率 {shown}"


def st_pool_file_path(cfg: Any, pool_id: str, biz_date: _dt.date) -> Path:
    """权威池名 ``"st.scan"`` → st 产物文件路径 (UI/批共用, 禁散落拼路径).

    只接受 ``"st.scan"`` (文件层 primary); watch/core 无日文件 (SQLite 常驻条目),
    其余传入即 ValueError (P4/P5 消费)。

    **2026-09-12 消兼容层 (§13.3 / B08 G9 遗留③)**: 退役旧别名 ``"scan"`` /
    ``"primary"`` —— 实测生产零调用方 (全部调用点传 ``spec.pool_id`` 或字面量
    ``"st.scan"``), 仅测试钉其等价性, 属死兼容面。
    """
    if str(pool_id) != "st.scan":
        raise ValueError(f"st 文件层非法: {pool_id!r}（只接受 'st.scan'）")
    layer = str(_FILE_LAYERS[0])
    return cfg.st_dir / f"st_{layer}_{biz_date.strftime('%Y%m%d')}.json"


def valid_close_publication(store: Any, cfg: Any, day: _dt.date) -> dict[str, Any] | None:
    """当日已有同次发布的有效收盘日文件与库内环境时返回其证明；不可核验时返回 None。

    失败重跑据此判定是否必须保留旧版：证明存在则不得以故障环境覆盖有效收盘环境。
    """
    from my_trader_pkg.intel.pool_read_contract import PoolContractError, read_close_scan_artifact

    path = st_pool_file_path(cfg, "st.scan", day)
    proof: dict[str, Any] | None = None
    if path.exists():
        try:
            _, proof = read_close_scan_artifact(
                path, day, store.st_env_by_date(day.isoformat()), payload_hash
            )
        except (OSError, ValueError, KeyError, TypeError, PoolContractError) as exc:
            logger.info("st_scan %s 无可保留的有效收盘发布: %s", day, exc)
    return proof


#: 故障收据 schema 版本 (P1-3, 2026-12-03 审计): 收据只证明「本轮尝试硬降级」,
#: 不是可消费结论; 读侧据此把保留的旧结论降级展示并封执行。
_SCAN_FAILURE_SCHEMA = "st_scan_failure.v1"


def st_scan_failure_path(cfg: Any, biz_date: _dt.date) -> Path:
    """同日 st_scan 硬降级尝试的故障收据路径 (与规范日文件同目录不同名)。"""
    return cfg.st_dir / f"st_scan_failure_{biz_date.strftime('%Y%m%d')}.json"


def write_scan_failure_receipt(
    cfg: Any,
    biz_date: _dt.date,
    *,
    scan_id: str,
    reasons: list[str],
    unavailable: bool,
    preserve_previous: bool,
    preserved_scan_id: str | None = None,
    generated_at: str | None = None,
) -> Path:
    """原子写硬降级尝试故障收据 (P1-3): 只证明「本轮尝试降级」, 禁当结论消费。

    数据源/质量硬降级时即使保留旧有效结论 (不撤回评分/信号/日文件), 「本轮尝试
    降级」也必须可观测 —— 收据含业务日、扫描身份、降级原因与是否保留旧版; 读侧
    据此把保留的旧结论降级展示并封执行, 不把旧件当「最新有效新鲜数据」。
    """
    path = st_scan_failure_path(cfg, biz_date)
    document = {
        "schema_version": _SCAN_FAILURE_SCHEMA,
        "business_day": biz_date.isoformat(),
        "scan_id": scan_id,
        "generated_at": generated_at or as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "attempt": "close_scan",
        "degraded": True,
        "unavailable": bool(unavailable),
        "preserve_previous": bool(preserve_previous),
        "preserved_scan_id": preserved_scan_id or None,
        # 强制声明「不是结论」: 读侧/复盘不得把收据当可准入、可执行或可替换的结论。
        "conclusion": False,
        "reasons": [str(reason) for reason in reasons if str(reason).strip()],
    }
    atomic_write_json(path, document, durable=True)
    logger.warning(
        "st_scan %s 硬降级尝试已写故障收据 (保留旧结论=%s): %s",
        biz_date,
        preserve_previous,
        path,
    )
    return path


def record_failed_close_scan(
    cfg: Any,
    biz_date: _dt.date,
    *,
    scan_id: str,
    reasons: list[str],
    unavailable: bool,
    preserved_scan_id: str | None = None,
    enabled: bool = True,
) -> Path | None:
    """按相位开关写故障收据; 返回收据路径或 None (preopen 等非收盘相位不写)。"""
    if not enabled:
        return None
    return write_scan_failure_receipt(
        cfg,
        biz_date,
        scan_id=scan_id,
        reasons=reasons,
        unavailable=unavailable,
        preserve_previous=preserved_scan_id is not None,
        preserved_scan_id=preserved_scan_id,
    )


def write_market_unavailable_marker(
    cfg: Any,
    pool_path: Path,
    biz_date: _dt.date,
    *,
    scan_id: str,
    env_payload: dict[str, Any],
) -> None:
    """当日尚无规范日文件时落「数据源不可用」降级标记 (UI 只读本文件)。"""
    cfg.st_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(
        pool_path,
        {
            "date": biz_date.isoformat(),
            "snapshot_id": "close",  # pool_contract C1
            "degraded": True,
            "scan_id": scan_id,
            "generated_at": as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {"engine": "st.scoring", "llm_enabled": False, "shadow": bool(cfg.st_shadow)},
            "env": env_payload,
            "payload_hash": payload_hash([]),
            "entries": [],
            "retract_guard": "market_unavailable",
        },
    )


def read_scan_failure_receipt(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    """读取当日故障收据 (只读): 缺失/损坏/schema 或语义不符一律按无收据处理。"""
    path = st_scan_failure_path(cfg, biz_date)
    raw: bytes | None = None
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        raw = None
    except OSError as exc:
        logger.warning("st_scan 故障收据不可读, 按无收据处理: %s (%s)", path, exc)
        raw = None
    if raw is None:
        return None
    document: Any = None
    try:
        document = json.loads(raw)
    except ValueError as exc:
        logger.warning("st_scan 故障收据损坏, 按无收据处理: %s (%s)", path, exc)
        document = None
    if (
        not isinstance(document, dict)
        or document.get("schema_version") != _SCAN_FAILURE_SCHEMA
        or document.get("business_day") != biz_date.isoformat()
        or document.get("degraded") is not True
        or document.get("conclusion") is not False
    ):
        logger.warning("st_scan 故障收据身份/语义不符, 按无收据处理: %s", path)
        return None
    return document


def clear_scan_failure_receipt(cfg: Any, biz_date: _dt.date) -> bool:
    """有效结论原子替换成功后清理当日故障收据; 返回是否确有旧收据被清理。

    清理失败只留痕: 读侧继续保持降级 (fail-safe 方向是不会把旧件误报为新鲜有效)。
    """
    path = st_scan_failure_path(cfg, biz_date)
    cleared = False
    try:
        path.unlink()
        cleared = True
    except FileNotFoundError:
        cleared = False
    except OSError as exc:
        logger.warning("st_scan 故障收据清理失败 (读侧仍按降级): %s (%s)", path, exc)
        cleared = False
    return cleared


_RERUN_REASON = "rerun_not_reproduced"


def _previous_scan_id(publication: Any) -> str:
    """上一版同日收盘发布文件自身的 ``scan_id``（无旧版/损坏时空串，不猜）。"""
    previous = getattr(publication, "previous", None)
    if not previous:
        return ""
    document: Any = None
    try:
        document = json.loads(previous)
    except (TypeError, ValueError) as exc:
        logger.debug("st_scan 上一版发布不可解析，撤回 trace 缺 orig_scan_id: %r", exc)
    value = document.get("scan_id") if isinstance(document, dict) else None
    return value if isinstance(value, str) else ""


def build_scan_candidates(
    scored_board: list[dict[str, Any]],
    scored_low_pull: list[dict[str, Any]],
    *,
    investable_codes: set[str],
    d1_limit_codes: set[str],
    biz_date: _dt.date,
    position: dict[str, Any],
    theme: dict[str, Any],
    board_candidate_min: int,
) -> tuple[list[dict[str, Any]], list[tuple[str, str, str, str, str, str]]]:
    """st.scan 候选条目与准入留痕行装配 (P1-3 补丁批自 ``st/pools.py`` 纯搬运)。

    搬迁原因: 宿主 ``st/pools.py`` 因 P1-3 硬降级守卫越过 1000 行大小棘轮, 本函数
    为**零语义改动的纯计算搬运** (条目形状 / 准入原因 / final 字段逐字保持), 供宿主
    在写库前装配 entries 与 pool_admission_log 行。语义权威仍是 SPEC v1.1 §6/§8.3:
    admitted = 可投域内、容量预筛通过的连板 ≥2 涨停候选; 低吸族 observe 口径 (P3
    标定后放行); 分型机械不可判 (play_type='') → needs_review (DSH 辅助 P4)。
    """
    from my_trader_pkg.intel.st import factors as stf

    def _capacity_reason(item: dict[str, Any]) -> str:
        mv = item["row"].get("float_mv")
        if not isinstance(mv, (int, float)) or not math.isfinite(mv) or mv <= 0:
            return "float_mv_missing"
        if not (position.get(str(item["row"]["code"])) or {}).get("cap_ok"):
            return "below_float_mv_floor"
        return ""

    def _entry(
        r: dict[str, Any], item: dict[str, Any], admitted: bool, reason: str
    ) -> tuple[dict[str, Any], tuple[str, str, str, str, str, str]]:
        code = str(r["code"])
        bc = int(r.get("board_count") or 0)
        notes = ""
        if item["play_type"] == "":
            notes = "分型机械不可判 (DSH 辅助 P4)"
        elif reason == "low_pull_observe":
            notes = "低吸族观察口径 (P3 标定后放行)"
        if reason == "below_float_mv_floor":
            notes = "流通市值低于短线池预筛下限"
        elif reason == "float_mv_missing":
            notes = "流通市值缺失，无法确认容量预筛"
        entry = {
            "code": code,
            "reviews": {
                "st_scan": {
                    "score": item["total"],
                    "dims": item["dims"],
                    "play_type": item["play_type"],
                    "missing": item["missing"],
                    "board_count": bc,
                    "industry": str(r.get("industry") or ""),
                    "break_times": r.get("break_times"),
                    "seal_amount": r.get("seal_amount"),
                    "first_seal": str(r.get("first_seal") or ""),
                    "turnover": r.get("turnover"),
                    **stf.theme_provenance(theme.get(code) or {}),
                }
            },
            "final": {
                "admitted": admitted,
                "needs_review": bool(item["missing"])
                or item["total"] is None
                or item["play_type"] == ""
                or reason in ("low_pull_observe", "float_mv_missing"),
                "notes": notes,
            },
        }
        adm = (
            biz_date.isoformat(),
            "st_scan",
            code,
            "admitted" if admitted else "rejected",
            reason,
            json.dumps(
                {
                    "score": item["total"],
                    "play_type": item["play_type"],
                    "board_count": bc,
                },
                ensure_ascii=False,
                allow_nan=False,
            ),
        )
        return entry, adm

    entries: list[dict[str, Any]] = []
    admission: list[tuple[str, str, str, str, str, str]] = []
    for item in scored_board:
        code = str(item["row"]["code"])
        if code not in investable_codes:
            admission.append(
                (biz_date.isoformat(), "st_scan", code, "rejected", "outside_investable", "{}")
            )
            continue
        bc = int(item["row"].get("board_count") or 0)
        capacity_reason = _capacity_reason(item)
        admitted = bc >= board_candidate_min and code in d1_limit_codes and not capacity_reason
        entry, admission_row = _entry(
            item["row"],
            item,
            admitted=admitted,
            reason=capacity_reason
            or ("board_candidate" if admitted else "unverified_or_first_board"),
        )
        entries.append(entry)
        admission.append(admission_row)
    for item in scored_low_pull:
        code = str(item["row"]["code"])
        if code not in investable_codes:
            admission.append(
                (biz_date.isoformat(), "st_scan", code, "rejected", "outside_investable", "{}")
            )
            continue
        entry, admission_row = _entry(
            item["row"],
            item,
            admitted=False,
            reason=_capacity_reason(item) or "low_pull_observe",
        )
        entries.append(entry)
        admission.append(admission_row)
    return entries, admission


def log_scan_admissions(
    store: Any,
    rows: list[tuple[str, str, str, str, str, str]],
    scan_id: str,
    degraded: bool,
    publication: Any = None,
) -> list[str]:
    """落 st_scan 准入留痕；同日有效重跑时同事务撤回上一轮不再出现的旧准入。

    ST-N02（执行工单 2026-11-26）：``log_admissions`` 的自然键只顶替「同码同决策」，
    同日完整重跑里不再产出的码不会被重写，旧 ``admitted`` 行永久残留并被
    ``cohort.admission_events`` 继续计入准入统计。本函数复用
    ``IntelStore.retract_rerun_admissions``（BC-05 / MS-05 同写法：原地改写不删行，
    payload 留撤回时间 / 双批次 scan_id / 原理由，历史可追溯）。

    调用方须已在 ``store.publication_transaction()`` 内（本函数不提交）。
    ``degraded=True`` 或本轮无留痕行时不撤回：前者不是有效结论，后者无可锚定的
    业务日行（正式路径下空留痕必伴硬 note 降级）。返回本轮撤回的码（升序）。

    ``publication`` 为本次收盘发布认领的归档槽（``CloseScanPublication``）：其
    ``previous`` 是上一版同业务日文件的原始字节, 供撤回 trace 记录 ``orig_scan_id``;
    无旧版时该键省略（不臆造批次身份）。
    """
    store.log_admissions(rows)
    if degraded or not scan_id or not rows:
        return []
    trace: dict[str, Any] = {
        "retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat(),
        "scan_id": scan_id,
    }
    orig_scan_id = _previous_scan_id(publication)
    if orig_scan_id:
        trace["orig_scan_id"] = orig_scan_id
    retracted = store.retract_rerun_admissions(
        _dt.date.fromisoformat(str(rows[0][0])),
        "st_scan",
        {str(row[2]) for row in rows if str(row[1]) == "st_scan" and str(row[3]) == "admitted"},
        reason=_RERUN_REASON,
        trace=trace,
        _commit=False,
    )
    if retracted:
        logger.info("st_scan 同日重跑撤回上一轮旧准入 %d 只: %s", len(retracted), retracted)
    return retracted
