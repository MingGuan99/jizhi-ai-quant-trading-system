"""bc 盘前作战清单 (SPEC 20260912 §7.1 P4, 交易日 08:20): ``run_bc_review``。

输入优先级（SPEC 20261130 §12.1）：active ``bc.watch`` → 无 active 时回退前一日
``bc_primary`` 的 admitted 条目（标 ``research_missing``）；另叠加当前 ``open``
假设（四要素计划）+ 隔夜风险面（复用 ``st.regulatory`` 的规则事件分类，命中即在
清单上打风险标记）。输出 = ``bc_review_YYYYMMDD.json``：**研究域清单，非执行建议**。

环境闸关闭（退潮 / 熔断 degraded / 系数 ≤0）只标 ``env_closed`` 提示「今日不新开仓」，
**不是** watch 退出原因（§9.4）：已有 watch 照常进清单，不写 ``exit_reason``。

**双签（P4/§12.2）**：watch 行的 ``sign`` 从池条目 payload 透出真实签态
``{"first": {...}, "second": {...}, "history_n": n}``（缺失一侧保持空串，不伪造
签名）；回退 ``bc_primary`` 的 fallback 行没有研究签，保持 ``reviewer_1/2`` 空占位。
``deployable=False`` 恒定（研究域，永不自动下单，红线 §13-1）。批本身**不做任何
交易动作**。

**同日重跑归档（审计 2026-12-02 P2-6）**：源可用且目标已存在、结论内容不同时，
先把旧版硬链接认领进 ``<cfg.bc_dir>/bt_versions/<stem>__rNNN.json``（独占、不可覆盖）
再替换；内容相同（除 ``generated_at``）的幂等重跑不归档；归档失败**不替换**并显式
失败。源不可用时的「保留旧清单」撤回腿不受影响（在写盘前早退）。
"""

from __future__ import annotations

import calendar
import datetime as _dt
import json
import logging
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.bc import params as bcparams
from my_trader_pkg.intel.bc import research_report as bcrr
from my_trader_pkg.intel.bc import version_archive
from my_trader_pkg.intel.bc.env import FUSING_DEGRADED
from my_trader_pkg.intel.bc.pools import bc_pool_file_path
from my_trader_pkg.intel.bc.scan_helpers import scan_publication_issue
from my_trader_pkg.intel.pool_enums import STAGE_RECEDE
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.store import read_bc_env_by_date
from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

logger = logging.getLogger("intel.bc.review")

#: 存储读取面可枚举失败（IntelStore = SQLite；测试替身可能抛 RuntimeError/TypeError）
_STORE_FAILURES: tuple[type[BaseException], ...] = (
    OSError,
    RuntimeError,
    AttributeError,
    KeyError,
    TypeError,
    ValueError,
    sqlite3.Error,
)

#: 清单条数上限（镜像 st 作战清单口径：核心池 3~8 的 3 倍观察面）
_MAX_ROWS = 24
#: review 源 primary 的日期/过期核验上限（交易日）；超出回溯窗口按日期不可判处理
_MAX_SOURCE_AGE_TRADING_DAYS = 32
_PRIMARY_PREFIX = "bc_primary_"

#: 同日重跑旧版清单归档（审计 2026-12-02 P2-6）：实现在 ``version_archive``（共享唯一源）。
ReviewArchiveError = version_archive.VersionArchiveError


def _latest_primary(
    cfg: Any, before: _dt.date, *, max_back: int = 7
) -> tuple[Path | None, dict[str, Any] | None, list[tuple[_dt.date, str]]]:
    """回溯最近一份 ``bc_primary``（≤ ``before``）；找不到 → (None, None, [])。

    撤回守卫标记文件（``retract_guard`` 键, entries=[] 伪清单）不是有效结论
    (pool_write_retract_guard §0) —— 跳过并继续回溯上一交易日, 不把「故障
    标记日」当「零 admitted 日」消费 (2026-09-15 增量审计 IA-1, E3 沙箱
    实证旧实现不回跳)。跳过日随第三返回值上抛供 message/stats 留痕。放宽档
    (require_upstream=false) 的合法 degraded 产物带 entries、无 retract_guard
    键, 不受影响。
    """
    day = before
    skipped: list[tuple[_dt.date, str]] = []
    configured_db = getattr(cfg, "db_path", None)
    db_path = Path(configured_db) if configured_db is not None else None
    for _ in range(max_back):
        path = bc_pool_file_path(cfg, "bc.scan", day)
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            raw = None
        except OSError as exc:
            logger.warning("bc_primary 读取失败 %s: %r", path, exc)
            return path, None, skipped
        try:
            doc = json.loads(raw) if raw is not None else None
            payload = doc if isinstance(doc, dict) else None
            env = (
                read_bc_env_by_date(db_path, day)
                if db_path is not None and db_path.is_file()
                else None
            )
        except (OSError, ValueError, sqlite3.Error) as exc:
            logger.warning("bc_primary 解析或环境读取失败 %s: %r", path, exc)
            return path, None, skipped
        if issue := scan_publication_issue(raw, payload, {} if env is None else env.get("payload")):
            return path, None, [*skipped, (day, issue)]
        if raw is not None:
            if not (payload and payload.get("retract_guard")):
                return path, payload, skipped
            skipped.append((day, str(payload["retract_guard"])))
        day = previous_trading_day(day)
    return None, None, skipped


def _primary_file_date(value: Any) -> _dt.date | None:
    """从 ``bc_primary_YYYYMMDD.json`` 路径提取业务日；``.historical.json`` 等变体不认。"""
    name = Path(str(value or "")).name
    if not (name.startswith(_PRIMARY_PREFIX) and name.endswith(".json")):
        return None
    token = name[len(_PRIMARY_PREFIX) : -len(".json")]
    if len(token) != 8 or not token.isdigit():
        return None
    year, month, day = int(token[:4]), int(token[4:6]), int(token[6:8])
    if not _dt.MINYEAR <= year <= _dt.MAXYEAR or not 1 <= month <= 12:
        return None
    if not 1 <= day <= calendar.monthrange(year, month)[1]:
        return None
    return _dt.date(year, month, day)


def _trading_day_age(expected: _dt.date, source: _dt.date) -> int | None:
    """``source`` 距 ``expected`` 的交易日数（往后回溯；超出窗口/非交易日返回 None）。"""
    if source > expected:
        return None
    cursor = expected
    for age in range(1, _MAX_SOURCE_AGE_TRADING_DAYS + 1):
        cursor = previous_trading_day(cursor)
        if cursor == source:
            return age
        if cursor < source:
            return None
    return None


def review_source_status(payload: dict[str, Any] | None, day: _dt.date) -> dict[str, Any]:
    """bc_review 源 primary 的**日期/过期**核验（只读纯函数，生成与复核共用）。

    规则：review 日的**前一交易日**才是合法源；源缺失 → ``stale=None``（不适用）；
    源文件日期无法解析或 ≠ 前一交易日 → ``stale=True``。``.historical.json`` 不是
    规范 primary（``_primary_file_date`` 不认），旧池/旧样例不得当 ``day`` 的池。
    """
    source = str((payload or {}).get("source_primary") or "")
    expected = previous_trading_day(day)
    parsed = _primary_file_date(source)
    stale: bool | None = None if not source else parsed != expected
    return {
        "source_primary": source,
        "source_primary_date": parsed.isoformat() if parsed else "",
        "expected_source_date": expected.isoformat(),
        "age_trading_days": _trading_day_age(expected, parsed) if parsed else None,
        "stale": stale,
    }


def build_checklist(
    primary: dict[str, Any] | None,
    hypotheses: list[dict[str, Any]],
    risk_hits: dict[str, str],
) -> list[dict[str, Any]]:
    """清单装配（纯函数，离线可测）：admitted 条目 × 假设计划 × 风险标记。"""
    if not primary:
        return []
    hyp_by_code = {str(h.get("code")): h for h in hypotheses}
    rows: list[dict[str, Any]] = []
    for entry in primary.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        final = entry.get("final") or {}
        if not final.get("admitted"):
            continue
        code = str(entry.get("code") or "")
        hyp = hyp_by_code.get(code) or {}
        plan = hyp.get("plan_json") or {}
        review = (entry.get("reviews") or {}).get("bc_scan") or {}
        rows.append(
            {
                "code": code,
                "score": final.get("score"),
                "play_type": final.get("play_type") or review.get("play_type") or "",
                "track": final.get("track") or review.get("track") or "",
                "pattern_hits": review.get("pattern_hits") or [],
                "driver": hyp.get("driver") or "",
                "node": hyp.get("node") or "",
                "falsify": hyp.get("falsify") or [],
                "stop_ref": plan.get("stop_ref"),
                "hypothesis_id": hyp.get("hypothesis_id") or "",
                "risk_flag": risk_hits.get(code) or "",
                "sign": {"reviewer_1": "", "reviewer_2": ""},
            }
        )
    rows.sort(key=lambda r: (-(r["score"] or 0.0), r["code"]))
    return rows[:_MAX_ROWS]


def _summary(value: Any, *, max_len: int = 200) -> str:
    """把计划片段压成盘前可读的一行摘要（``exit_plan`` 优先取时间节点+条件）。"""
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()[:max_len]
    if isinstance(value, dict):
        parts = [
            str(value[key]).strip()
            for key in ("time_node", "condition")
            if value.get(key) not in (None, "")
        ]
        if not parts:
            parts = [f"{k}={v}" for k, v in value.items() if v not in (None, "")]
        return "；".join(parts)[:max_len]
    if isinstance(value, (list, tuple)):
        return "；".join(str(v).strip() for v in value if str(v).strip())[:max_len]
    return str(value)[:max_len]


def _first_number(*values: Any) -> float | None:
    """返回第一个有限数值（布尔不算数）；全无 → None。"""
    for value in values:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        number = float(value)
        if number == number and number not in (float("inf"), float("-inf")):
            return number
    return None


def _watch_plan_payload(entry: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """watch 条目 → (payload, plan)；payload 已由 store 解析，脏值一律空 dict。"""
    payload = entry.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    research = payload.get("research")
    research = research if isinstance(research, dict) else {}
    plan = payload.get("plan")
    if not isinstance(plan, dict):
        plan = research.get("plan")
    return payload, plan if isinstance(plan, dict) else {}


def _watch_sign_ref(payload: dict[str, Any]) -> dict[str, Any]:
    """watch 行签态引用（watch SPEC 20261130 §12.2）：从池条目 payload 透出真实双签。

    payload 已带 ``signs`` / ``sign_history``（research.py:938-942、watch_sign.py:115）
    才升级为 ``{"first", "second", "history_n"}``；缺失一侧用空串占位（**不伪造**签名）。
    payload 完全没有签数据时保持旧空串占位兼容：不把「未研究/无签」写成已研究。
    """
    signs = payload.get("signs")
    history = payload.get("sign_history")
    if not isinstance(signs, dict) and not isinstance(history, list):
        return {"reviewer_1": "", "reviewer_2": ""}
    first = signs.get("first") if isinstance(signs, dict) else None
    second = signs.get("second") if isinstance(signs, dict) else None
    return {
        "first": first if isinstance(first, dict) and first else "",
        "second": second if isinstance(second, dict) and second else "",
        "history_n": len(history) if isinstance(history, list) else 0,
    }


def _watch_row(entry: dict[str, Any], risk_hits: dict[str, str]) -> dict[str, Any]:
    """单条 active watch → 清单行（行字段与 primary 行保持同一可读面）。"""
    code = str(entry.get("code") or "")
    payload, plan = _watch_plan_payload(entry)
    research = payload.get("research")
    research = research if isinstance(research, dict) else {}
    falsify = plan.get("falsify")
    return {
        "code": code,
        "score": _first_number(payload.get("score"), research.get("confidence")),
        "play_type": str(
            payload.get("play_type")
            or research.get("play_type")
            or plan.get("play_type")
            or plan.get("entry_type")
            or ""
        ),
        "track": str(plan.get("track") or payload.get("track") or ""),
        "pattern_hits": payload.get("pattern_hits")
        if isinstance(payload.get("pattern_hits"), list)
        else [],
        "driver": str(plan.get("driver") or ""),
        "node": str(plan.get("node") or ""),
        "falsify": [str(f) for f in falsify] if isinstance(falsify, list) else [],
        "stop_ref": plan.get("stop_ref"),
        "hypothesis_id": str(entry.get("hypothesis_id") or ""),
        "entered_at": str(entry.get("entered_at") or ""),
        "entry_ref": entry.get("entry_ref"),
        "exit_plan": _summary(plan.get("exit_plan")),
        "thesis": _summary(plan.get("thesis")),
        "risk_flag": risk_hits.get(code) or "",
        "sign": _watch_sign_ref(payload),
        # 报告身份原样透出（payload 有才非空；primary fallback 行无研究报告，不补键）
        "research_sha256": str(payload.get("research_sha256") or ""),
        "report_sha256": str(payload.get("report_sha256") or ""),
    }


def build_watch_checklist(
    watch_entries: list[dict[str, Any]], risk_hits: dict[str, str]
) -> list[dict[str, Any]]:
    """active watch 清单装配（纯函数）：按 ``entered_at``、``code`` 升序，截断 24 行。"""
    rows = [
        _watch_row(entry, risk_hits)
        for entry in watch_entries
        if isinstance(entry, dict) and str(entry.get("code") or "")
    ]
    rows.sort(key=lambda r: (r["entered_at"], r["code"]))
    return rows[:_MAX_ROWS]


def _active_watch_entries(st: Any, biz_date: _dt.date) -> list[dict[str, Any]] | Unknown:
    """active ``bc.watch`` 读取；读失败 → ``Unknown``（调用方显式回退 primary）。"""
    getter = getattr(st, "bc_pool_entries", None)
    if not callable(getter):
        return []
    try:
        entries = getter(layer="watch", active_only=True, use_date=biz_date)
    except _STORE_FAILURES as exc:
        logger.warning("bc.watch 不可读: %r", exc)
        return Unknown(f"bc_pool_entries unreadable: {exc}")
    return [entry for entry in entries if isinstance(entry, dict)]


def _bc_env(st: Any, biz_date: _dt.date) -> dict[str, Any] | None | Unknown:
    """当日 bc 环境；读失败 → ``Unknown``（调用方显式按未关闭处理并留痕）。"""
    getter = getattr(st, "bc_env_by_date", None)
    if not callable(getter):
        return None
    try:
        env = getter(biz_date)
    except _STORE_FAILURES as exc:
        logger.warning("bc_env 不可读: %r", exc)
        return Unknown(f"bc_env unreadable: {exc}")
    return env if isinstance(env, dict) else None


def env_gate_closed(env: dict[str, Any] | None) -> bool:
    """环境闸是否关闭（退潮 / 熔断 degraded / 系数 ≤0）；只影响展示与新开仓提示。"""
    if not isinstance(env, dict):
        return False
    if str(env.get("stage") or "") == STAGE_RECEDE:
        return True
    if str(env.get("fusing_state") or "") == FUSING_DEGRADED:
        return True
    coeff = env.get("env_coeff")
    return isinstance(coeff, (int, float)) and not isinstance(coeff, bool) and float(coeff) <= 0.0


def _research_pending_n(cfg: Any, day: _dt.date) -> int:
    """当日 ``bc_research`` 报告的 pending 行数（只读；缺失/不自洽 → 0 不阻断清单）。

    2026-12-02 审计 #7：旧实现恒 0 并注释「无只读访问器」。现复用
    :func:`research_report.load_report`（只读、校验报告自哈希），报告缺失/过期/非法
    一律按 0 处理并在 debug 留痕 —— 盘前清单不因研究报告问题而阻断。
    """
    try:
        report = bcrr.load_report(cfg, day)
        stats = report.get("stats")
        pending_n = max(0, int((stats or {}).get("pending_n") or 0))
    except (bcrr.ReportError, OSError) as exc:
        logger.debug("bc_research 报告不可读，pending_n 记 0: %r", exc)
        pending_n = 0
    except (TypeError, ValueError):
        # 报告字段不自洽（非整数值）同样记 0，不阻断盘前清单。
        pending_n = 0
    return pending_n


#: 研究新鲜度原因码（行级 ``research_stale_reason`` / 文档级 ``research_stale_reasons`` 共用）
STALE_REPORT_MISSING = "research_report_missing"
STALE_REPORT_INCONSISTENT = "research_report_inconsistent"
STALE_STATUS_NOT_OK = "research_status_not_ok"
STALE_IDENTITY_MISMATCH = "research_identity_mismatch"
STALE_CODE_NOT_IN_REPORT = "research_code_not_in_report"


def _load_research(cfg: Any, day: _dt.date) -> tuple[dict[str, Any] | None, list[str]]:
    """读前一交易日研究报告并核「全局」新鲜度；返回 (报告或 None, 全局陈旧原因)。

    只复用 :func:`research_report.load_report`（不新造状态源）。缺失 / 不可读 / 自哈希
    不自洽 / ``research_status`` 非 ok 都是陈旧：报告不可信时不返回报告（也就不产出待定行）。
    """
    try:
        report = bcrr.load_report(cfg, day)
    except bcrr.StaleReportError as exc:
        return None, [f"{STALE_REPORT_INCONSISTENT}：{exc}"]
    except (bcrr.ReportError, OSError) as exc:
        return None, [f"{STALE_REPORT_MISSING}：{day.isoformat()} 研究报告不可用（{exc}）"]
    status = str(report.get("research_status") or "")
    if status != "ok":
        return None, [
            f"{STALE_STATUS_NOT_OK}：{day.isoformat()} 研究报告 research_status={status!r}"
        ]
    return report, []


def _watch_identity_issue(
    entry: dict[str, Any], report: dict[str, Any], report_codes: set[str]
) -> str:
    """单条 watch 的报告身份核对；一致或无法判定 → 空串，不一致 → 原因码加说明。

    只核**随报告落库**的身份：``research_sha256``（人工签不改它，故无签名假阳性）与
    ``report_rev``；``report_sha256`` 随每次签名变化，不在此比对。跨日持仓（本报告里
    没有该码，且不是报告日入池）对应更早的报告，不拿当日报告硬比。
    """
    code = str(entry.get("code") or "")
    payload, _plan = _watch_plan_payload(entry)
    if code not in report_codes:
        entered = str(entry.get("entered_at") or "")[:10]
        # bc.watch 的 entered_at 唯一写入值是 use_date（入池/使用日），报告 biz_date 比它早一个
        # 交易日；只比 biz_date 会让本判据恒不成立（D-06 残留）。use_date 缺失时退回 biz_date。
        report_use_day = str(report.get("use_date") or report.get("biz_date") or "")[:10]
        if entered == report_use_day:
            return f"{STALE_CODE_NOT_IN_REPORT}：{code} 报告日入池但不在当日研究报告内"
        return ""
    want_hash = str(payload.get("research_sha256") or "")
    if want_hash and want_hash != str(report.get("research_sha256") or ""):
        return f"{STALE_IDENTITY_MISMATCH}：{code} research_sha256 与研究报告不一致"
    want_rev = payload.get("report_rev")
    if (
        want_rev is not None
        and want_rev != report.get("rev")
        and not _rolled_back_to(report, want_rev, want_hash)
    ):
        return (
            f"{STALE_IDENTITY_MISMATCH}：{code} report_rev={want_rev!r}"
            f" 与研究报告 rev={report.get('rev')!r} 不一致"
        )
    return ""


def _rolled_back_to(report: dict[str, Any], want_rev: Any, want_hash: str) -> bool:
    """池行是否按回滚目标版对齐（N6）：显式回滚把 r10 内容重封为 r13，池行仍记 r10。

    只在报告带 ``rolled_back_from``、池行 ``report_rev`` 即其 ``rev``、且池行研究哈希非空并与
    报告一致（回滚不改研究内容，``research_sha256`` 相同）时成立；缺哈希不放行。
    """
    origin = report.get("rolled_back_from")
    return (
        isinstance(origin, dict)
        and want_rev == origin.get("rev")
        and bool(want_hash)
        and want_hash == str(report.get("research_sha256") or "")
    )


def _pending_fallback_rows(
    report: dict[str, Any] | None, exclude: set[str], risk_hits: dict[str, str]
) -> list[dict[str, Any]]:
    """研究报告里仍待定（``watch_pending``）的码 → 回退行（``research_pending=True``）。

    待定码不在 watch 池，没有入池价与签态；行字段与 watch 行同一可读面，不伪造签名。
    """
    if not isinstance(report, dict):
        return []
    rows: list[dict[str, Any]] = []
    for entry in report.get("entries") or []:
        if not isinstance(entry, dict) or str(entry.get("status") or "") != "watch_pending":
            continue
        code = str(entry.get("code") or "")
        if not code or code in exclude:
            continue
        raw_plan = entry.get("plan")
        plan: dict[str, Any] = raw_plan if isinstance(raw_plan, dict) else {}
        falsify = plan.get("falsify")
        rows.append(
            {
                "code": code,
                "score": _first_number(entry.get("confidence")),
                "play_type": str(plan.get("play_type") or plan.get("entry_type") or ""),
                "track": str(plan.get("track") or ""),
                "pattern_hits": [],
                "driver": str(plan.get("driver") or ""),
                "node": str(plan.get("node") or ""),
                "falsify": [str(f) for f in falsify] if isinstance(falsify, list) else [],
                "stop_ref": plan.get("stop_ref"),
                "hypothesis_id": str(entry.get("hypothesis_id") or ""),
                "entered_at": "",
                "entry_ref": None,
                "exit_plan": _summary(plan.get("exit_plan")),
                "thesis": _summary(plan.get("thesis")),
                "risk_flag": risk_hits.get(code) or "",
                "sign": {"reviewer_1": "", "reviewer_2": ""},
                "research_sha256": str(report.get("research_sha256") or ""),
                "report_sha256": str(report.get("report_sha256") or ""),
                "research_pending": True,
                "research_pending_reason": str(entry.get("admission_reason") or ""),
            }
        )
    rows.sort(key=lambda r: (-(r["score"] or 0.0), r["code"]))
    return rows


def _open_hypotheses(st: Any) -> list[dict[str, Any]] | Unknown:
    """在册 open 假设；读失败 → ``Unknown``（调用方显式按空清单继续并留痕）。"""
    from my_trader_pkg.intel.bc import hypotheses as bch

    try:
        return st.bc_hypotheses_list(status=bch.STATUS_OPEN)
    except _STORE_FAILURES as exc:
        logger.warning("open 假设不可读: %r", exc)
        return Unknown(f"bc_hypotheses_list unreadable: {exc}")


def review_archive_dir(cfg: Any) -> Path:
    """旧版清单归档目录：``<cfg.bc_dir>/bt_versions``（审计 2026-12-02 P2-6）。"""
    return version_archive.archive_dir_for(cfg.bc_dir)


def _archive_previous_version(cfg: Any, path: Path) -> Path:
    """把旧版当日清单独占认领进 ``__rNNN`` 归档槽（测试 monkeypatch 点）。"""
    return version_archive.claim_archive(bc_dir=cfg.bc_dir, path=path)


def _archive_before_replace(cfg: Any, path: Path, document: dict[str, Any]) -> Path | None:
    """同日重跑先归档旧版（首跑/内容相同不归档）；失败抛 ``ReviewArchiveError``。"""
    try:
        if not path.exists():
            return None
        previous = path.read_bytes()
    except OSError as exc:
        raise ReviewArchiveError(f"当日清单不可读，拒绝替换：{path}") from exc
    if version_archive.same_content(previous, document):
        return None
    return _archive_previous_version(cfg, path)


def run_bc_review(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    params: bcparams.BcParams | None = None,
) -> dict[str, Any]:
    """bc_review 盘前批：作战清单落盘（研究域；watch 行引用真实签态，fallback 空置）。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.bc import hypotheses as bch
    from my_trader_pkg.intel.store import IntelStore

    p = params or bcparams.load_bc_params()
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        biz_date = business_day(today, now=None if today is not None else now_cn())
        if not is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10))):
            return {
                "ok": True,
                "degraded": False,
                "message": f"bc_review 跳过：{biz_date} 非交易日（无盘前清单）",
                "stats": {"rows_n": 0, "skipped": "non_trading_day"},
            }
        prev_bd = previous_trading_day(biz_date)
        # 输入优先级（§12.1）：active bc.watch 优先；无 active 才回退 primary 并标
        # research_missing。研究不是硬依赖：watch 读不出不阻断盘前清单，但「读失败」
        # 与「确实无 active watch」在结果面必须可区分（degraded + stats 留痕）。
        watch_rows = _active_watch_entries(st, biz_date)
        watch_read_failed = is_unknown(watch_rows)
        if watch_read_failed:
            logger.warning("bc.watch 不可读：按无 active 回退 primary（原因见上条日志）")
        watch_entries: list[dict[str, Any]] = [] if is_unknown(watch_rows) else watch_rows
        watch_active = bool(watch_entries)
        source_kind = "bc_watch" if watch_active else "bc_primary"
        research_missing = not watch_active
        # pending 行读当日 bc_research 报告（只读；缺失/不自洽按 0，不阻断清单）。
        pending_n = _research_pending_n(cfg, prev_bd)
        # 研究新鲜度（D-06）：前一交易日报告缺失 / 非 ok / 与 watch 行身份不一致 ⇒ 过期
        # watch 不得当当日已研究结论输出（R10=b：保留行 + 红标，不清空）。
        research_report, research_stale_reasons = _load_research(cfg, prev_bd)
        if not watch_active:
            research_stale_reasons = []  # 无 active watch 已由 research_missing 表达
        row_stale: dict[str, str] = {}
        if watch_active and research_report is not None:
            report_codes = {
                str(e.get("code") or "")
                for e in research_report.get("entries") or []
                if isinstance(e, dict)
            }
            for w in watch_entries:
                issue = _watch_identity_issue(w, research_report, report_codes)
                if issue:
                    row_stale[str(w.get("code") or "")] = issue
            research_stale_reasons = sorted(set(row_stale.values()))
        research_stale = bool(research_stale_reasons)
        src_path: Path | None = None
        primary: dict[str, Any] | None = None
        skipped_markers: list[tuple[_dt.date, str]] = []
        hypotheses: list[dict[str, Any]] = []
        hypotheses_read_failed = False
        source_unavailable = ""
        source_status = review_source_status(None, biz_date)
        if watch_active:
            open_hypotheses = _open_hypotheses(st)
            if is_unknown(open_hypotheses):
                hypotheses_read_failed = True
                logger.warning("open 假设不可读：按空清单继续（原因见上条日志）")
            else:
                hypotheses = open_hypotheses
        else:
            src_path, primary, skipped_markers = _latest_primary(cfg, prev_bd)
            if primary is not None:
                # 假设是跨日状态。读取后再次核对源发布身份，避免把两次扫描拼成清单。
                try:
                    hypotheses = st.bc_hypotheses_list(status=bch.STATUS_OPEN)
                except _STORE_FAILURES as exc:
                    logger.warning("open 假设不可读：按空清单继续（原因见上条日志）: %r", exc)
                    hypotheses_read_failed = True
                confirmed_path, confirmed, latest_markers = _latest_primary(cfg, prev_bd)
                if confirmed_path != src_path or confirmed != primary:
                    primary, skipped_markers = None, latest_markers
            source_status = review_source_status(
                {"source_primary": str(src_path) if src_path else ""}, biz_date
            )
            source_stale = source_status["stale"] is True
            # 源不可用三态（BC-06，2026-11-24）：缺失 / 不可读 / 过期都**不是**「零入池」结论。
            # 过期（日期 ≠ 前一交易日 / 文件日期不可解析）⇒ 不拿旧池拼当日清单：旧样例
            # （如 11-04 源写进 11-13 review）不得被当成 11-13 池（fail-closed）。
            source_unavailable = (
                "missing"
                if src_path is None
                else "unreadable"
                if primary is None
                else "stale"
                if source_stale
                else ""
            )
        source_primary = "" if watch_active else (str(src_path) if src_path else "")
        # 环境闸（§9.4）：退潮 / 熔断 degraded / 系数 ≤0 → env_closed；只影响展示与
        # 「今日不新开仓」提示，**不是** watch 退出原因，不写 exited_at/exit_reason。
        # 环境行由 bc_scan 按**源扫描日 D**（= 前一交易日）落库，T 日行要到 T 盘后才写，
        # 故盘前必须读 D：读 T 会让 env_closed 恒 False（§12.3「今日不新开仓」提示失效）。
        env_date = prev_bd
        env_snapshot = _bc_env(st, env_date)
        env_doc: dict[str, Any] | None = None
        if is_unknown(env_snapshot):
            env_read_failed = True
            logger.warning("环境闸状态不可判：按未关闭处理（原因见上条日志）")
        else:
            env_read_failed = False
            env_doc = env_snapshot
        env_closed = env_gate_closed(env_doc)
        path = cfg.bc_dir / f"bc_review_{biz_date.strftime('%Y%m%d')}.json"
        source_stats = {
            "source_primary": source_primary,
            "source_primary_date": source_status["source_primary_date"],
            "source_age_trading_days": source_status["age_trading_days"],
            "source_stale": source_status["stale"],
            "source_unavailable": source_unavailable,
            "skipped_guard_days": len(skipped_markers),
            "env_date": env_date.isoformat(),
        }
        source_note = _source_unavailable_note(source_unavailable, source_status, skipped_markers)
        if source_unavailable and path.is_file():
            # pool_write_retract_guard §0：源失败的空集不是结论 —— 当日清单已存在则保留，
            # 不撤回；blocked / preserve_previous 经 run_batch 心跳白名单进心跳。
            logger.warning("bc_review %s；当日清单已存在，保留不覆盖 %s", source_note, path)
            return {
                "ok": False,
                "degraded": True,
                "message": f"bc_review {source_note}；当日清单已存在，保留不覆盖 → {path}",
                "stats": {
                    **source_stats,
                    "blocked": "source_unavailable",
                    "preserve_previous": True,
                    "path": str(path),
                },
            }
        if watch_active:
            codes = sorted({str(e.get("code") or "") for e in watch_entries if e.get("code")})
        else:
            codes = (
                []
                if source_unavailable
                else sorted(
                    {str(e.get("code") or "") for e in (primary or {}).get("entries") or [] if e}
                )
            )
        pending_codes = [
            str(e.get("code") or "")
            for e in (research_report or {}).get("entries") or []
            if isinstance(e, dict) and e.get("status") == "watch_pending" and e.get("code")
        ]
        codes = sorted(set(codes) | set(pending_codes))
        risk_hits: dict[str, str] = {}
        risk_read_failed = False
        if codes:
            try:
                from my_trader_pkg.intel.st.regulatory import regulatory_hits

                for hit in regulatory_hits(st, biz_date, set(codes)):
                    risk_hits[str(hit["code"])] = str(hit.get("kind") or "")
            except Exception as e:  # 风险面不可得不炸清单，但属输入失败 → degraded 如实置位
                risk_read_failed = True
                logger.warning("隔夜风险面读取失败（清单照出，风险标记缺省为空）: %r", e)
        if watch_active:
            rows = build_watch_checklist(watch_entries, risk_hits)
        elif source_unavailable:
            rows = []
        else:
            rows = build_checklist(primary, hypotheses, risk_hits)
        # 待定码以回退行补入（不与已在清单的码重复，总量仍受 _MAX_ROWS 限制）。
        pending_rows = _pending_fallback_rows(
            research_report, {str(r["code"]) for r in rows}, risk_hits
        )
        rows = [*rows, *pending_rows][:_MAX_ROWS]
        for row in rows:
            # 环境闸关闭时行仍在清单内（不删行、不写退出），仅标记今日不新开仓。
            row["env_closed"] = env_closed
            row.setdefault("research_pending", False)
            # 红标（R10=b）：全局陈旧（报告缺失/非 ok）整表标红；身份不一致只标对应行。
            reason = ""
            if watch_active and not row["research_pending"]:
                reason = (
                    research_stale_reasons[0]
                    if research_stale and not row_stale
                    else row_stale.get(str(row["code"]), "")
                )
            row["research_stale"] = bool(reason)
            row["research_stale_reason"] = reason
        source_identity = _source_degrade_identity(
            None if watch_active or source_unavailable else primary
        )
        cfg.bc_dir.mkdir(parents=True, exist_ok=True)
        document = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {
                "engine": "bc.review",
                "llm_enabled": False,
                "deployable": False,
                "disclaimer": "研究域清单，非执行建议；标的均为历史研究样例",
            },
            "source_primary": source_primary,
            "source_primary_date": source_status["source_primary_date"],
            "source_age_trading_days": source_status["age_trading_days"],
            "source_stale": source_status["stale"],
            "source_unavailable": source_unavailable,
            **source_identity,
            "source_kind": source_kind,
            "env_closed": env_closed,
            "env_date": env_date.isoformat(),
            "env_read_failed": env_read_failed,
            "research_missing": research_missing,
            "research_stale": research_stale,
            "research_stale_reasons": research_stale_reasons,
            "watch_n": len(watch_entries),
            "pending_n": pending_n,
            "dual_sign_required": True,
            "rows": rows,
        }
        try:
            archived_path = _archive_before_replace(cfg, path, document)
        except ReviewArchiveError as exc:
            # 归档失败不得替换当前清单（旧版可能就此丢失）：显式失败交给 run_batch 心跳。
            logger.warning("bc_review 旧版归档失败，保留当日清单不替换: %s", exc)
            return {
                "ok": False,
                "degraded": True,
                "message": f"bc_review 旧版归档失败，保留当日清单不替换：{exc}",
                "stats": {
                    **source_stats,
                    "blocked": "archive_failed",
                    "archive_error": str(exc),
                    "preserve_previous": True,
                    "path": str(path),
                },
            }
        atomic_write_json(path, document)
        if archived_path is not None:
            logger.info("bc_review 同日重跑旧版已归档: %s → %s", path, archived_path)
        n_risk = sum(1 for r in rows if r["risk_flag"])
        # 有效空结论（BC-07）：源可用但零入池是预期态，只进 stats，不置 degraded；
        # degraded 留给源不可用、源 primary 本身降级与风险面读取失败（G-01：降级源的
        # 零入池不是有效空结论，pool_write_retract_guard 与裁决④要求降级尝试单列健康态）。
        source_degraded = source_identity["source_degraded"]
        if watch_active:
            empty_reason = ""
        else:
            empty_reason = (
                ""
                if rows or source_unavailable
                else "source_degraded_empty"
                if source_degraded
                else "zero_admitted"
            )
        reasons = [source_note] if source_note else []
        if research_missing:
            reasons.append("无 active bc.watch，回退 bc_primary（research_missing）")
        if research_stale:
            reasons.append(
                "研究陈旧（research_stale，行保留加红标）：" + "；".join(research_stale_reasons)
            )
        if env_closed:
            reasons.append("环境闸关闭（env_closed）：已有 watch 仅展示，今日不新开仓")
        if source_degraded:
            why = "；".join(source_identity["source_degrade_reasons"]) or "原因未留痕"
            reasons.append(f"源 primary 为降级产物（{why}）")
        if empty_reason == "zero_admitted":
            reasons.append("前一交易日 bc_primary 零入池（有效空结论）")
        elif empty_reason == "source_degraded_empty":
            reasons.append("降级源零入池，不作有效空结论")
        if risk_read_failed:
            reasons.append("隔夜风险面读取失败，风险标记缺省为空")
        if watch_read_failed:
            reasons.append("bc.watch 读取失败，按无 active watch 回退 primary")
        if hypotheses_read_failed:
            reasons.append("假设清单读取失败，假设字段缺省为空")
        if env_read_failed:
            reasons.append(
                f"环境闸状态读取失败（{env_date.isoformat()}），按未关闭处理且不据此提示"
            )
        read_failed = watch_read_failed or hypotheses_read_failed or env_read_failed
        return {
            "ok": True,
            "degraded": bool(source_unavailable)
            or source_degraded
            or research_stale
            or risk_read_failed
            or read_failed,
            "message": (
                f"bc_review 完成: 清单 {len(rows)} 条（风险标记 {n_risk} 条，双签位待人工）"
                + ("；".join(reasons) if reasons else "")
                + f" → {path}"
            ),
            "stats": {
                "rows_n": len(rows),
                "risk_flagged_n": n_risk,
                "risk_read_failed": risk_read_failed,
                "watch_read_failed": watch_read_failed,
                "hypotheses_read_failed": hypotheses_read_failed,
                "env_read_failed": env_read_failed,
                "empty_reason": empty_reason,
                "source_kind": source_kind,
                "env_closed": env_closed,
                "research_missing": research_missing,
                "research_stale": research_stale,
                "research_stale_reasons": research_stale_reasons,
                "research_pending_rows_n": len(pending_rows),
                "watch_n": len(watch_entries),
                "pending_n": pending_n,
                **source_stats,
                **source_identity,
                "hypotheses_open_n": len(hypotheses),
                "archived_previous": str(archived_path) if archived_path is not None else "",
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


def _source_degrade_identity(primary: dict[str, Any] | None) -> dict[str, Any]:
    """源 primary 的降级身份原样透传（G-01）；源不可用时传 None，三字段取空值。

    ``degraded`` 取真值即按降级处理（含非布尔真值，fail-closed）；理由列表只收
    字符串化后的非空项，不改 bc_scan 侧字段名。
    """
    payload = primary or {}
    degraded = bool(payload.get("degraded"))
    raw_reasons = payload.get("degrade_reasons")
    reasons = (
        [str(r) for r in raw_reasons if str(r)]
        if degraded and isinstance(raw_reasons, list)
        else []
    )
    return {
        "source_degraded": degraded,
        "source_degrade_reasons": reasons,
        "source_scan_id": str(payload.get("scan_id") or ""),
    }


def _source_unavailable_note(
    source_unavailable: str,
    source_status: dict[str, Any],
    skipped_markers: list[tuple[_dt.date, str]],
) -> str:
    """源不可用的留痕文案（message / 心跳共用；源可用且无跳过日返回空串）。"""
    parts: list[str] = []
    if source_unavailable == "stale":
        age = source_status["age_trading_days"]
        age_text = f"{age} 个交易日" if isinstance(age, int) else "（超出可回溯窗口）"
        parts.append(
            f"源 primary 不可用：{source_status['source_primary_date'] or '日期不可解析'}"
            f" 已过期{age_text}（应有 {source_status['expected_source_date']}）；"
            "不把旧池当当日池"
        )
    elif source_unavailable == "unreadable":
        parts.append("源 primary 不可用：前一交易日 bc_primary 不可读")
    elif source_unavailable == "missing":
        parts.append("源 primary 不可用：回溯窗口内无 bc_primary")
    if skipped_markers:
        parts.append(
            "跳过撤回守卫标记日: " + "；".join(f"{d.isoformat()}({r})" for d, r in skipped_markers)
        )
    return "；".join(parts)


__all__ = [
    "ReviewArchiveError",
    "build_checklist",
    "build_watch_checklist",
    "env_gate_closed",
    "review_archive_dir",
    "review_source_status",
    "run_bc_review",
]
