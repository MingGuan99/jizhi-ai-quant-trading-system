"""长线池数据面证据探针 (SPEC 20260908 §7.1/§10.2/§15; 审计 REQ-L-005/006 待证据项).

两项待证据能力的机械半边, 只产出**可复核的证据产物**, 不改变池状态、不下单:

- ``finance_coverage_probe``: 可投域内可计算的财务因子 → 覆盖率产物
  (默认验收线 ≥80%)。另报「本泳道实际消费的
  四表 (Income/CashFlow/PershareIndex/Balance)」, 不冒充更宽数据面的八表全集。
- ``recompute_consistency_check``: 同一历史业务日重跑 ``lt_scan`` 两次 →
  ``lt_primary`` 业务载荷哈希一致 (幂等/重算一致的机械证据, SPEC §10.2)。

诚实纪律 (与全泳道一致): 分母为 0 / 取数失败 / 文件缺失一律显式标记
(``insufficient_data`` / ``missing``), 禁止占位数字冒充结论。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
import shutil
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.adapters.common.safe_parse import safe_float
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.lt.data_probe")

# 本泳道财务因子实际消费的表 (lt.factors._FIN_TABLES 同口径;
# 八表全集属更宽数据面, 本探针不冒充)
_LT_FIN_TABLES = ("Income", "CashFlow", "PershareIndex", "Balance")

# 表 → 该表字段 (lt.factors._store_financial 行结构的字段归属)
_TABLE_FIELDS: dict[str, tuple[str, ...]] = {
    "Income": ("revenue", "net_profit", "cogs"),
    "CashFlow": ("ocf",),
    "PershareIndex": ("eps", "bps", "roe", "gear_ratio", "gross_profit_inc"),
    "Balance": ("goodwill", "total_equity"),
}
_ALL_FIELDS = tuple(f for fields in _TABLE_FIELDS.values() for f in fields)
_COVERAGE_FACTORS = (
    "rev_3y_cagr",
    "np_yoy",
    "roe",
    "eps",
    "bps",
    "gross_margin",
    "ocf_np_ratio",
    "goodwill_ratio",
    "debt_ratio",
)

# SPEC §15 验收线「财务因子可投域覆盖 ≥80%」的机械口径 (可被参数覆盖);
# 注意与 lt_finance_coverage_alarm(0.5 报批告警线) 语义不同, 不得混用 ——
# 告警线是「疑似联接失效」的运行期阈值, 验收线是 SPEC 的交付判据。
_COVERAGE_TARGET_PCT = 80.0

# 结构性可为空的字段: 无商誉的公司 goodwill 恒空属正常, 不计入数据缺口
_NULLABLE_FIELDS = ("goodwill",)


def _coverage_dir(cfg: Any) -> Path:
    return cfg.lt_dir / "coverage"


def _sample_codes(codes: list[str], sample_n: int | None) -> tuple[list[str], int]:
    """确定性抽样 (排序后等步长): 控制取数成本, 同输入同样本 (可重算)。

    返回 (样本, 步长); sample_n 为 None/≥总量 → 全量, 步长 1。
    """
    ordered = sorted({str(c) for c in codes})
    if sample_n is None or sample_n >= len(ordered):
        return ordered, 1
    if sample_n <= 0:
        return [], 1
    stride = max(1, len(ordered) // sample_n)
    return ordered[::stride][:sample_n], stride


def _load_default(codes: list[str], *, as_of: _dt.date) -> dict[str, list[dict[str, Any]]]:
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import load_financial_history

    syms: list[str] = []
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            syms.append(sym)
    # 加载器返回裸码键, 与 codes 同口径 (lt.pools._default_factor_loader 同款)
    return load_financial_history(syms, as_of=as_of) if syms else {}


def _finite_financial_value(value: Any) -> float | None:
    parsed = safe_float(value, default=math.nan)
    return parsed if math.isfinite(parsed) else None


def finance_coverage_probe(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    codes: list[str] | None = None,
    sample_n: int | None = None,
    threshold_pct: float | None = None,
    loader: Callable[..., dict[str, list[dict[str, Any]]]] | None = None,
) -> dict[str, Any]:
    """财务可见性覆盖率探针: 可投域分母 × 各表/各字段可用性.

    覆盖分子为至少有一项有限财务因子的标的数。逐字段诊断统计最新披露行的有限值。
    全量运行的分母为业务日可投域 (``universe_rows`` 的 ``in_investable``)。
    抽样运行以实际样本为分母，报告样本量与步长。
    产物: ``cfg.lt_dir/coverage/lt_finance_coverage_YYYYMMDD.json``。
    """
    from my_trader_pkg.intel.fin_ttm import valid_period
    from my_trader_pkg.intel.lt.factors import financial_factors
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        universe: list[str] = []
        if codes is not None:
            universe = [str(c) for c in codes]
        else:
            rows = st.universe_rows(biz_date)
            universe = [str(r["code"]) for r in rows if r.get("in_investable")]
        denominator_n = len({str(c) for c in codes}) if codes is not None else len(set(universe))
        sample, stride = _sample_codes(universe, sample_n)
        load = loader or _load_default
        hist: dict[str, list[dict[str, Any]]] = {}
        load_error = ""
        if sample:
            try:
                hist = load(sample, as_of=biz_date) or {}
            except Exception as e:  # 取数失败不炸批: 诚实标记, 不产出假覆盖率
                load_error = f"{type(e).__name__}: {str(e)[:160]}"
                logger.warning("财务覆盖探针取数失败 (按缺失处理): %s", load_error)

        field_present: dict[str, int] = {f: 0 for f in _ALL_FIELDS}
        has_any = 0
        latest_anns: list[str] = []
        for code in sample:
            rows = hist.get(code) or []
            if not rows:
                continue
            finite_rows = []
            for row in rows:
                tag = valid_period(row.get("timetag"))
                finite_rows.append(
                    {
                        **row,
                        "timetag": tag if tag.isascii() else "",
                        **{f: _finite_financial_value(row.get(f)) for f in _ALL_FIELDS},
                    }
                )
            factors = financial_factors(finite_rows)
            if any(_finite_financial_value(factors[f]) is not None for f in _COVERAGE_FACTORS):
                has_any += 1
            latest = finite_rows[-1]  # load_financial_history 已按披露日升序
            ann = str(latest.get("ann_time") or "")
            if ann:
                latest_anns.append(ann)
            for f in _ALL_FIELDS:
                if latest.get(f) is not None:
                    field_present[f] += 1

        sample_n_eff = len(sample)
        # 判据 = SPEC §15 验收线 (80%), 与运行期告警线 lt_finance_coverage_alarm
        # 语义不同; 显式传参可覆盖 (报告里记录来源, 便于复核时对齐口径)。
        if threshold_pct is None:
            threshold = _COVERAGE_TARGET_PCT
            threshold_source = "SPEC §15 验收线"
        else:
            threshold = float(threshold_pct)
            threshold_source = "调用方覆盖"

        def _pct(n: int) -> float | None:
            return round(n / sample_n_eff * 100.0, 2) if sample_n_eff else None

        tables: dict[str, dict[str, Any]] = {}
        for table, fields in _TABLE_FIELDS.items():
            present = sum(1 for f in fields if field_present[f] > 0)
            # 表级判据: 该表全部字段在该标的集合里至少各命中一次 (表可用);
            # 同时在 fields 段给出逐字段更细口径。
            tables[table] = {
                "fields_present_n": present,
                "fields_total_n": len(fields),
                "usable": present == len(fields),
            }
        report: dict[str, Any] = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "denominator_n": denominator_n,
            "sampled_n": sample_n_eff,
            "sample_stride": stride,
            "sampled": sample_n_eff != denominator_n,
            "has_financial_n": has_any,
            "coverage_pct": _pct(has_any),
            "threshold_pct": threshold,
            "threshold_source": threshold_source,
            "nullable_fields": list(_NULLABLE_FIELDS),
            "nullable_note": "结构性可为空字段 (如无商誉公司) 的缺失不计入数据缺口",
            "tables": tables,
            "fields": {
                f: {"present_n": field_present[f], "pct": _pct(field_present[f])}
                for f in _ALL_FIELDS
            },
            "latest_ann_max": max(latest_anns) if latest_anns else None,
            "latest_ann_min": min(latest_anns) if latest_anns else None,
            "pit_rule": "披露日 <= 业务日 (lt.factors.load_financial_history as_of 截断)",
            "tables_consumed": list(_LT_FIN_TABLES),
            "lane_note": (
                "本探针只报长线泳道实际消费的四表字段可用性; 更宽数据面的八表全集不在本泳道口径内"
            ),
            "load_error": load_error,
            "conclusion": "insufficient_data",
        }
        cov = report["coverage_pct"]
        if sample_n_eff == 0 or cov is None:
            report["reason"] = "可投域分母为 0, 无法计算覆盖率 (拒绝空跑)"
        elif load_error:
            report["reason"] = f"取数失败: {load_error} (按缺失处理, 不产出结论)"
        elif cov >= threshold:
            report["conclusion"] = "ok"
        else:
            report["conclusion"] = "below_target"
            report["reason"] = f"覆盖率 {cov}% < 阈值 {threshold}%"

        out_dir = _coverage_dir(cfg)
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / f"lt_finance_coverage_{biz_date.strftime('%Y%m%d')}.json"
        atomic_write_json(path, report)
        scope = (
            f"样本 {sample_n_eff}/{denominator_n} 只"
            if report["sampled"]
            else f"全量 {denominator_n} 只"
        )
        stats_fields = ("coverage_pct", "conclusion", "sampled", "sampled_n", "denominator_n")
        return {
            "ok": True,
            "degraded": report["conclusion"] != "ok",
            "message": (
                f"财务覆盖探针: {scope}, "
                f"有可计算财务因子 {has_any} 只 → 覆盖率 {cov}% (阈值 {threshold}%) ⇒ "
                f"{report['conclusion']} → {path}"
            ),
            "stats": {"path": str(path), **{k: report[k] for k in stats_fields}},
            "report": report,
        }
    finally:
        if own:
            st.close()


def _load_recompute_pack(biz_date: _dt.date) -> Any:
    from my_trader_pkg.common.runtime_paths import terminal_state_root
    from my_trader_pkg.intel.common.historical_pack import load_sealed_backfill
    from my_trader_pkg.intel.lt.market_input import load_lt_market_input_pack

    receipt = load_sealed_backfill(terminal_state_root() / "data" / "lakehouse", biz_date)
    return load_lt_market_input_pack(
        receipt["pack_path"],
        expected_sha256=receipt["pack_sha256"],
        business_day=biz_date,
        historical_date=biz_date,
    )


def _default_scan_fn(cfg: Any, biz_date: _dt.date, pack: Any) -> dict[str, Any]:
    from my_trader_pkg.intel.lt.pools import run_lt_scan

    return run_lt_scan(
        cfg,
        today=biz_date,
        market_input_pack=pack,
        require_market_input_pack=True,
        historical_date=biz_date,
    )


def _db_file_identity(path: Path) -> tuple[int, int, int, int]:
    stat = path.stat()
    return stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _sandbox_for_recompute(cfg: Any, work_root: Path) -> Any:
    from my_trader_pkg.intel.common.historical_pack import sha256_file
    from my_trader_pkg.intel.common.historical_sandbox import (
        SandboxIsolationError,
        assert_isolated_sandbox,
    )

    # SQLite 的只读连接也可能创建 WAL 旁文件。只读原文件字节，SQLite 在副本上打开。
    data_dir = assert_isolated_sandbox(cfg, work_root / "scan")
    data_dir.mkdir(parents=True, exist_ok=False)
    sandbox = replace(cfg, data_dir=data_dir)
    db_path = Path(cfg.db_path)
    wal_path = db_path.with_name(f"{db_path.name}-wal")
    has_wal = wal_path.exists()
    sources = (db_path, wal_path) if has_wal else (db_path,)
    copies = [data_dir / path.name for path in sources]
    before = [_db_file_identity(path) for path in sources]
    for source, copy in zip(sources, copies, strict=True):
        shutil.copyfile(source, copy)
    for source, copy in zip(sources, copies, strict=True):
        if sha256_file(source) != sha256_file(copy):
            raise SandboxIsolationError(f"复制期间历史库发生变化: {source}")
    after = [_db_file_identity(path) for path in sources]
    if wal_path.exists() != has_wal or before != after:
        raise SandboxIsolationError(f"复制期间历史库文件集发生变化: {db_path}")
    with closing(sqlite3.connect(sandbox.db_path.as_uri() + "?mode=rw", uri=True)) as snapshot:
        snapshot.execute("PRAGMA schema_version").fetchone()
    return sandbox


def _payload_for_hash(payload: dict[str, Any]) -> list[Any]:
    """剥掉运行期字段后的业务载荷 (哈希只看业务内容, 与 payload_hash 口径一致)."""
    body = dict(payload)
    body.pop("generated_at", None)
    return [body.get("date"), body.get("meta"), body.get("entries")]


def _verify_recompute_payload(
    result: dict[str, Any] | None,
    path: Path,
    day: _dt.date,
    read: Callable[[], dict[str, Any] | None],
) -> tuple[dict[str, Any] | None, dict[str, Any], str]:
    from my_trader_pkg.intel.market_data.pack import canonical_sha256

    if not isinstance(result, dict) or result.get("ok") is not True:
        return None, {}, "本轮扫描未成功"
    if not path.is_file() or path.is_symlink():
        return None, {}, "本轮 lt_primary 文件缺失或非法"
    stats = result.get("stats")
    if not isinstance(stats, dict):
        return None, {}, "本轮缺少有效落盘收据"
    receipt_path = stats.get("path")
    output = stats.get("pool_scan_output")
    if not isinstance(receipt_path, (str, Path)) or Path(receipt_path) != path:
        return None, {}, "本轮收据未指向应落盘的 lt_primary 文件"
    if not isinstance(output, dict) or not output.get("content_sha256"):
        return None, {}, "本轮收据缺少载荷摘要"
    payload = read()
    if not isinstance(payload, dict) or payload.get("date") != day.isoformat():
        return None, {}, "本轮载荷缺失或业务日不符"
    if output["content_sha256"] != canonical_sha256(payload):
        return None, {}, "本轮收据摘要与实际载荷不符"
    return payload, stats, ""


def recompute_consistency_check(
    cfg: Any,
    dates: list[_dt.date] | None = None,
    *,
    today: _dt.date | None = None,
    store: Any = None,
    runs: int = 2,
    scan_fn: Callable[[Any, _dt.date], dict[str, Any]] | None = None,
    read_payload_fn: Callable[[Any, _dt.date], dict[str, Any] | None] | None = None,
    hash_fn: Callable[[list[Any]], str] | None = None,
) -> dict[str, Any]:
    """历史业务日重算一致性 (SPEC §10.2/REQ-L-006): 同日重跑 N 次 → 业务载荷哈希.

    默认对最近三个 ``lt_scan`` 业务日各重跑两次。在独占沙箱内重跑，每日使用同一个
    封存行情包。至少两轮扫描成功且各轮文件通过本轮收据校验才比较。诊断文件位于独立
    临时目录，路径经 ``stats.path`` 返回。``scan_fn``/``read_payload_fn`` 为测试注入点。
    """
    import json

    from my_trader_pkg.intel.common.historical_pack import HistoricalBackfillError
    from my_trader_pkg.intel.common.historical_sandbox import (
        SandboxIsolationError,
        is_same_or_descendant,
    )
    from my_trader_pkg.intel.lt.pools import lt_pool_file_path
    from my_trader_pkg.intel.store import IntelStore

    report_date = business_day(today)
    requested_runs = max(0, int(runs))
    scratch = Path(tempfile.gettempdir())
    if is_same_or_descendant(scratch, Path(cfg.data_dir)):
        raise SandboxIsolationError(f"历史重算临时目录位于原数据根下: {scratch}")
    with tempfile.TemporaryDirectory(dir=scratch, prefix="lt-recompute-") as work_dir:
        sandbox = None
        setup_error = None
        if requested_runs < 2:
            setup_error = "重算一致性至少需要两轮扫描"
        else:
            try:
                sandbox = _sandbox_for_recompute(cfg, Path(work_dir))
            except (OSError, sqlite3.Error, SandboxIsolationError) as exc:
                setup_error = f"历史库无法生成隔离副本: {exc}"
        if hash_fn is None:
            from my_trader_pkg.intel.lt.pit_series import payload_hash

            hash_fn = payload_hash
        if dates is None:
            dates = []
            if sandbox is not None:
                if store is None:
                    with closing(IntelStore(sandbox.db_path)) as snapshot:
                        dates = list(snapshot.lt_score_dates(limit=3))
                else:
                    dates = list(store.lt_score_dates(limit=3))

        def _read(cfg_: Any, d: _dt.date) -> dict[str, Any] | None:
            path = lt_pool_file_path(cfg_, "primary", d)
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return None

        reader = read_payload_fn or _read
        items: list[dict[str, Any]] = []
        for d in sorted(dates):
            hashes: list[str | None] = []
            stats: dict[str, Any] = {}
            failures: list[dict[str, Any]] = []
            pack = None
            reason = setup_error
            if sandbox is not None and scan_fn is None:
                try:
                    pack = _load_recompute_pack(d)
                except (HistoricalBackfillError, OSError, ValueError) as exc:
                    reason = f"历史封存行情不可用: {exc}"
            if reason is None and sandbox is not None:
                path = lt_pool_file_path(sandbox, "primary", d)
                for round_number in range(1, requested_runs + 1):
                    round_hash: str | None = None
                    try:
                        # 每轮先清理隔离区上一轮日文件，因而缺新写入时无法通过收据校验。
                        path.unlink(missing_ok=True)
                        res = (
                            _default_scan_fn(sandbox, d, pack)
                            if scan_fn is None
                            else scan_fn(sandbox, d)
                        )
                        payload, run_stats, error = _verify_recompute_payload(
                            res, path, d, partial(reader, sandbox, d)
                        )
                        if payload is not None:
                            round_hash = hash_fn(_payload_for_hash(payload))
                            stats = run_stats
                    except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
                        error = f"重算或收据校验失败: {exc}"
                    hashes.append(round_hash)
                    if error:
                        failures.append({"round": round_number, "reason": error})
            first = hashes[0] if hashes else None
            valid_runs = sum(h is not None for h in hashes)
            item: dict[str, Any] = {
                "date": d.isoformat(),
                "runs": len(hashes),
                "valid_runs": valid_runs,
                "hashes": hashes,
                "scored_n": stats.get("scored_n"),
                "admitted_n": stats.get("admitted_n"),
                "payload_found": valid_runs > 0,
                "match": bool(
                    valid_runs == requested_runs
                    and first is not None
                    and all(h == first for h in hashes)
                ),
                "conclusion": "insufficient_data",
            }
            if reason is not None:
                item["reason"] = reason
            elif failures:
                item["failures"] = failures
                item["reason"] = failures[0]["reason"]
            elif item["match"]:
                item["conclusion"] = "consistent"
            else:
                item["conclusion"] = "inconsistent"
                item["reason"] = "同业务日重跑业务载荷哈希不一致 (幂等性被破坏)"
            items.append(item)

        consistent_n = sum(i["conclusion"] == "consistent" for i in items)
        if any(i["conclusion"] == "inconsistent" for i in items):
            conclusion = "inconsistent"
        elif not consistent_n:
            conclusion = "insufficient_data"
        elif consistent_n == len(items):
            conclusion = "consistent"
        else:
            conclusion = "partial"
        report: dict[str, Any] = {
            "date": report_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "dates_n": len(items),
            "runs_per_date": requested_runs,
            "consistent_n": consistent_n,
            "hash_scope": "lt_primary 业务载荷 (剥 generated_at)",
            "items": items,
            "conclusion": conclusion,
        }
        if setup_error is not None:
            report["reason"] = setup_error
        elif not items:
            report["reason"] = "无可重算业务日 (lt_scores 无历史日期)"
        elif consistent_n != len(items):
            report["reason"] = "存在不一致或缺失日期, 不结论为一致"
        out_dir = Path(tempfile.mkdtemp(dir=scratch, prefix="lt-recompute-report-"))
        path = out_dir / f"lt_recompute_{report_date.strftime('%Y%m%d')}.json"
        atomic_write_json(path, report)
        return {
            "ok": True,
            "degraded": report["conclusion"] != "consistent",
            "message": (
                f"重算一致性: {consistent_n}/{len(items)} 个业务日重跑载荷哈希一致 "
                f"⇒ {report['conclusion']} → {path}"
            ),
            "stats": {"path": str(path), "conclusion": report["conclusion"]},
            "report": report,
        }


__all__ = ["finance_coverage_probe", "recompute_consistency_check"]
