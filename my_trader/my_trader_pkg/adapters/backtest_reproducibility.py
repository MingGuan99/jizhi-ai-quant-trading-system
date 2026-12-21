"""回测实际数据复现清单：内容、池截面、复权因子与撮合配置。"""

from __future__ import annotations

import hashlib
import json
import logging
import platform
import shutil
import subprocess
from datetime import date, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Iterable

from .backtest_query_identity import compute_query_snapshot_hash

logger = logging.getLogger(__name__)

_GIT = shutil.which("git") or "git"
_SCHEMA_VERSION = 1
_RECORD_FIELDS = (
    "ts_event",
    "ts_init",
    "bar_type",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "bid_price",
    "ask_price",
    "bid_size",
    "ask_size",
    "action",
    "order",
    "price",
    "size",
    "flags",
    "sequence",
)


def _normalize(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        return value if value == value and abs(value) != float("inf") else str(value)
    if isinstance(value, dict):
        return {str(k): _normalize(value[k]) for k in sorted(value, key=str)}
    if isinstance(value, (list, tuple, set, frozenset)):
        values = [_normalize(v) for v in value]
        return values if not isinstance(value, (set, frozenset)) else sorted(values, key=str)
    if (is_mock := type(value).__module__.startswith("unittest.mock")) or hasattr(value, "value"):
        return str(value) if is_mock else _normalize(value.value)
    return str(value)


def canonical_json(value: Any) -> str:
    return json.dumps(
        _normalize(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def stable_hash(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _record_projection(record: Any) -> dict[str, Any]:
    fields: dict[str, Any] = {"type": type(record).__name__}
    for name in _RECORD_FIELDS:
        try:
            value = object.__getattribute__(record, name)
        except AttributeError as exc:
            logger.debug("复现清单 record 缺字段 %s, 跳过: %s", name, exc)
            continue
        if callable(value):
            continue
        fields[name] = _normalize(value)
    if len(fields) == 1:
        fields["value"] = str(record)
    return fields


def _record_timestamp(record: Any, name: str) -> int | None:
    try:
        value = object.__getattribute__(record, name)
    except AttributeError:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def content_hash(records: Iterable[Any]) -> tuple[str, int, int | None, int | None]:
    records = list(records)
    projections = [_record_projection(record) for record in records]
    timestamps = [
        ts
        for record in records
        for ts in (_record_timestamp(record, "ts_event"),)
        if ts is not None
    ]
    return (
        stable_hash(projections),
        len(projections),
        min(timestamps) if timestamps else None,
        max(timestamps) if timestamps else None,
    )


def source_content_hash(locator: str | None) -> str | None:
    """源定位符内容哈希；任何读盘异常 → None（旁路元数据，2026-09-14 审计）。

    复现清单在回测**已完成之后**才装配（调用方见 ``backtest_runner``），此处冒泡会
    把整体判 FAILED 并丢弃结果 —— 与「快照失败只降级、不吞回测」的纪律相悖。
    """
    if not locator:
        return None
    try:
        return _source_content_hash_impl(locator)
    except Exception as exc:
        logger.warning("源内容哈希失败 (%s): %r", locator, exc)
        return None


def _source_content_hash_impl(locator: str) -> str | None:
    path = Path(locator)
    if path.is_file():
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()
    if not path.is_dir():
        # 2026-10-15（NT 研究链源级身份）：real(xtdata) 路径的源**没有本地文件**
        # （数据在行情服务的 datadir 里），此前一律返回 None ⇒ 真实回测的
        # ``source_content_hash`` 恒为 null，「同输入重放」无法证明「读到同一份源」。
        # 对**非文件系统定位符**（如 ``xtquant-cache://…``，由 backtest_runner 依
        # 查询参数确定性构造）改用「定位符字符串的稳定摘要」：它绑定
        # instrument/type/period/fq/fill/窗口，可区分不同查询；真实记录本身仍由
        # ``content_hash`` 绑定。空定位符仍返回 None（诚实缺失，不伪造）。
        if "://" in locator:
            return stable_hash({"locator": locator})
        return None
    entries: list[dict[str, Any]] = []
    for child in sorted(p for p in path.rglob("*") if p.is_file()):
        digest = hashlib.sha256()
        with child.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        entries.append({"path": str(child.relative_to(path)), "sha256": digest.hexdigest()})
    return stable_hash(entries)


def adjustment_factors_snapshot(symbol: str, adjust_mode: str) -> dict[str, Any]:
    """读取与回测同源的原始复权因子，供实验清单固化。"""
    mode = str(adjust_mode or "none")
    if mode not in {"front", "back"}:
        return {"effective_mode": mode, "factor_source": None, "factors": [], "warnings": []}
    try:
        from my_trader_pkg.market.historical import load_adjust_factors, validate_adjust_factors
    except ImportError as exc:
        return {
            "effective_mode": mode,
            "factor_source": None,
            "factors": [],
            "warnings": [f"复权因子模块不可用: {exc}"],
        }
    try:
        factors = load_adjust_factors(str(symbol))
        report = validate_adjust_factors(factors)
        normalized = [
            {"date": str(row.get("date")), "factor": float(row["factor"])}
            for row in factors
            if row.get("factor") is not None
        ]
    except Exception as exc:
        # 读盘/解析异常（损坏 parquet → ArrowInvalid、非法代码 → ValueError、字段转换
        # 失败 → TypeError）不得冒泡：复现清单是回测完成后的旁路元数据，冒泡会把整体
        # 判 FAILED 并丢弃结果（2026-09-14 审计）。
        logger.warning("复权因子读取失败 (%s): %r", symbol, exc)
        return {
            "effective_mode": "none",
            "factor_source": "historical.load_adjust_factors",
            "factors": [],
            "warnings": [f"复权因子读取失败: {exc!r}"],
        }
    warnings = [str(value) for value in report.get("warnings", [])]
    if not report.get("ok"):
        warnings.extend(str(value) for value in report.get("errors", []))
        return {
            "effective_mode": "none",
            "factor_source": "historical.load_adjust_factors",
            "factors": [],
            "warnings": warnings,
        }
    if not normalized:
        warnings.append("复权因子表没有 factor 列")
    return {
        "effective_mode": mode if normalized else "none",
        "factor_source": "historical.load_adjust_factors",
        "factors": normalized,
        "warnings": warnings,
    }


# R8-A-4 (2026-09-21): **服务端复权**来源标记。
# worker / 线程模式的 real 数据集来自 xtquant 通道（``data_source=None`` + bar/tick
# 走 ``get_kline_bars_via_xtdata``），该通道把 ``dividend_type=fq`` 透传给
# ``get_market_data_ex``（``adapters/xtquant/xtdata_history.py:68-73,468``）⇒ 价格已由
# 服务端**真实复权**，不依赖本地复权因子库是否存在。清单据此登记复权来源（字符串取
# R8 实施 SPEC §T5-2 原值，不自造魔法值）；``_SERVER_ADJUSTED_PREFIX`` 是判据位认得的形态。
SERVER_ADJUSTED_FACTOR_SOURCE = "xtdata:dividend_type=fq"
_SERVER_ADJUSTED_PREFIX = "xtdata:"

#: 非服务端复权路径（file / load_data / 合成 / 混合来源）的因子来源标记。
_LOCAL_FACTOR_SOURCE = "historical.load_adjust_factors"


def build_adjustment_block(
    instrument_ids: Iterable[str],
    adjust_mode: str,
    *,
    data_origins: Iterable[str] = (),
    data_type: str = "",
) -> dict[str, Any]:
    """构造回测快照的 ``adjustment`` 块 —— **worker 与线程模式共用的唯一实现**。

    R8-A-4 修复（2026-09-21）：此前 ``_backtest_worker`` 自行硬编码
    ``{"effective_mode": adjust_mode, "factor_source": None, "factors": []}`` ——
    宣称已按 front/back 复权却拿不出任何因子，而判据（本模块 :func:`build_data_snapshot`
    复权段）对「请求 front/back 且因子清单为空」判 ``blocked`` ⇒ web 提交的 front/back
    回测清单**恒 blocked**（恒红指标淹没真 blocked）。此处把口径收敛成一处，按**数据路径**
    分流，禁止两侧各写一份同语义实现。

    分流口径（**不弱化**）：
    - ``data_type == "tick"`` 且请求 front/back ⇒ **诚实回落 none**（24h 审计清偿
      2026-09-22）：xtdata 官方文档明言 ``dividend_type``「对 tick 等其他周期数据
      无效」（``docs/xtdata.md``），tick 加载通道也没有传过 fq 参数 —— 修前「全
      real 即宣称服务端已复权」把 tick 任务从诚实的 blocked 翻成假 ready；
    - ``data_origins`` 非空且**全为** ``real``（xtdata 通道，服务端 ``dividend_type=fq``
      已复权）且请求 front/back ⇒ ``factor_source=SERVER_ADJUSTED_FACTOR_SOURCE``，
      ``effective_mode`` 取请求模式（复权已真实生效，不因本地因子库缺失而虚报 ``none``）；
    - 其余（file / load_data / 合成 / 来源混合 / 未记录来源）⇒ 维持本地因子库判定：
      **逐标的都拿到真实因子**才认 front/back，否则诚实回落 ``none``。

    Args:
        instrument_ids: 本次回测解析出的标的 id（与清单 ``resolved_instrument_ids`` 同源）。
        adjust_mode: 请求的复权模式（``none`` / ``front`` / ``back``）。
        data_origins: 本次回测各数据集来源（``real`` / ``file`` / ``synthetic``）。
        data_type: 数据周期类型（``bar`` / ``tick``；缺省按 bar 口径，兼容旧调用方）。

    Returns:
        ``{"effective_mode", "factor_source", "factors", "warnings"}``。
    """
    mode = str(adjust_mode or "none").strip().lower()
    dtype = str(data_type or "").strip().lower()
    ids = [str(value) for value in instrument_ids]
    origins = [str(value) for value in data_origins]
    snapshots = [adjustment_factors_snapshot(instrument_id, mode) for instrument_id in ids]
    warnings = [
        str(warning) for snapshot in snapshots for warning in (snapshot.get("warnings") or [])
    ]
    rows = [
        {"instrument_id": instrument_id, **factor}
        for instrument_id, snapshot in zip(ids, snapshots, strict=True)
        for factor in (snapshot.get("factors") or [])
    ]
    if mode not in {"front", "back"}:
        return {
            "effective_mode": mode,
            "factor_source": None,
            "factors": rows,
            "warnings": warnings,
        }
    if dtype == "tick":
        return {
            "effective_mode": "none",
            "factor_source": None,
            "factors": rows,
            "warnings": [
                *warnings,
                "tick 数据不支持复权（xtdata 官方文档：dividend_type 对 tick 等周期无效），"
                "请求的 " + mode + " 复权未生效",
            ],
        }
    if origins and all(origin == "real" for origin in origins):
        return {
            "effective_mode": mode,
            "factor_source": SERVER_ADJUSTED_FACTOR_SOURCE,
            "factors": rows,
            "warnings": warnings,
        }
    every_instrument_has_factors = all(snapshot.get("factors") for snapshot in snapshots)
    return {
        "effective_mode": mode if every_instrument_has_factors else "none",
        "factor_source": _LOCAL_FACTOR_SOURCE,
        "factors": rows,
        "warnings": warnings,
    }


def build_data_snapshot(
    *,
    job: dict[str, Any],
    query_snapshot_hash: str | None,
    datasets: list[dict[str, Any]],
    resolved_instrument_ids: list[str],
    adjustment: dict[str, Any],
    execution: dict[str, Any],
) -> dict[str, Any]:
    dataset_rows: list[dict[str, Any]] = []
    reproducibility_status = "ready"
    for dataset in datasets:
        records = list(dataset.get("records") or [])
        digest, count, first_ts, last_ts = content_hash(records)
        origin = str(dataset.get("origin") or "unknown")
        row = {
            "instrument_id": str(dataset.get("instrument_id") or ""),
            "data_type": str(dataset.get("data_type") or ""),
            "origin": origin,
            "record_count": count,
            "first_ts": first_ts,
            "last_ts": last_ts,
            "content_hash": digest if records else None,
            "source_locator": dataset.get("source_locator"),
            "source_content_hash": source_content_hash(dataset.get("source_locator")),
        }
        dataset_rows.append(row)
        if not records or not row["content_hash"] or origin == "synthetic":
            reproducibility_status = "blocked"
    pool_ids = sorted({str(value) for value in resolved_instrument_ids if value})
    pool_snapshot = {
        "requested": job.get("universe"),
        "resolved_instrument_ids": pool_ids,
        "content_hash": stable_hash(pool_ids) if pool_ids else None,
        "is_mock": bool((job.get("_universe_meta") or {}).get("is_mock", False)),
    }
    if not pool_ids:
        reproducibility_status = "blocked"
    adjustment_row = {
        "requested_mode": str(job.get("adjust_mode") or "none"),
        "effective_mode": str(adjustment.get("effective_mode") or job.get("adjust_mode") or "none"),
        "factor_source": adjustment.get("factor_source"),
        "factors": adjustment.get("factors") or [],
        "content_hash": stable_hash(adjustment.get("factors") or []),
        "warnings": [str(w) for w in adjustment.get("warnings") or []],
    }
    if adjustment_row["requested_mode"] in {"front", "back"} and (
        # R8-A-4 (2026-09-21): 服务端复权（xtdata ``dividend_type=fq``）路径下，复权因子的
        # **权威持有者**是行情服务端，本地因子库为空并不代表未复权 —— 此时以
        # ``factor_source`` 的 ``xtdata:`` 前缀（见 SERVER_ADJUSTED_FACTOR_SOURCE）替代
        # 「因子清单非空」这一支。**只豁免这一支**：``effective_mode`` 与请求模式不符
        # （含以 none 兜底的诚实降级）仍判 blocked，file / 合成路径口径不变。
        adjustment_row["effective_mode"] != adjustment_row["requested_mode"]
        or (
            not adjustment_row["factors"]
            and not str(adjustment_row["factor_source"] or "").startswith(_SERVER_ADJUSTED_PREFIX)
        )
    ):
        reproducibility_status = "blocked"
    # 2026-10-15（输入身份统一）：记下本次回测**声明**消费的湖仓封存日线输入。
    # 与 intel 链 ``daily_market_input/daily_market_sha256`` 同一对身份
    # （产者 ``lakehouse/daily_history_job.py:74``），消除「同一批行情两条链两套口径」。
    # 只记生产方给出的 sha256（不重读文件算摘要：语义是「声明消费了哪份输入」，
    # 不是「此刻磁盘上那份的摘要」）。缺省（未提供）= None，老调用方 manifest 不变。
    daily_input: dict[str, str] | None = None
    daily_evidence = None
    declared_locator = job.get("daily_market_input")
    declared_digest = job.get("daily_market_sha256")
    if (declared_locator is None) != (declared_digest is None):
        raise ValueError("daily_market_input 与 daily_market_sha256 必须成对提供")
    if declared_locator is not None:
        text = str(declared_locator)
        digest_text = str(declared_digest)
        if not text:
            raise ValueError("daily_market_input 不能为空字符串")
        if len(digest_text) != 64 or any(ch not in "0123456789abcdef" for ch in digest_text):
            raise ValueError("daily_market_sha256 必须是 64 位小写十六进制 sha256")
        daily_input = {"locator": text, "sha256": digest_text}
        from my_trader_pkg.intel.lakehouse_market import LakehouseMarket

        business_date = job.get("daily_market_business_date") or str(job.get("end_date") or "")[:10]
        reader = LakehouseMarket(text, digest_text, today=date.fromisoformat(business_date))
        daily_evidence = dict(reader.evidence)
    manifest = {
        "schema_version": _SCHEMA_VERSION,
        "query_snapshot_hash": query_snapshot_hash,
        "strategy_commit_sha": job.get("strategy_commit_sha"),
        "data_window": {
            "start_date": str(job.get("start_date") or ""),
            "end_date": str(job.get("end_date") or ""),
            "data_type": str(job.get("data_type") or ""),
            "data_period": job.get("data_period"),
        },
        "daily_market_input": daily_input,
        "daily_market_evidence": daily_evidence,
        "datasets": dataset_rows,
        "pool_snapshot": pool_snapshot,
        "adjustment": adjustment_row,
        "execution": _normalize(execution),
        "reproducibility_status": reproducibility_status,
    }
    manifest["content_snapshot_hash"] = stable_hash(dataset_rows)
    manifest["manifest_hash"] = stable_hash(manifest)
    return manifest


def _sha256_text(value: Any) -> bool:
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def _aware_time(value: Any) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("可得时间必须为带时区 ISO8601 字符串")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("可得时间必须带时区")
    return parsed


def require_usage(manifest: dict[str, Any] | None, usage: str | None = None) -> None:
    """快照可复现与历史可得性分开判定；不把 UNKNOWN 升为 PIT。"""
    if not isinstance(manifest, dict):
        raise ValueError("任务封套缺失")
    declared = manifest.get("usage")
    requested = usage or declared
    if requested not in {"snapshot_research", "historical_pit"}:
        raise ValueError("未知回测证据用途")
    if usage is not None and declared != requested:
        raise ValueError("调用用途与任务封套声明不一致")
    if requested == "historical_pit" and manifest.get("pit_status") != "verified":
        raise ValueError("historical_pit 要求已验证的历史可得性")


def execution_provenance() -> dict[str, Any]:
    """只取实际安装烙印或干净代码候选；策略版本不能代替执行器版本。"""
    package = Path(__file__).resolve().parents[1]
    stamp = package / "release_source_commit.json"
    revision = None
    state = "unknown"
    try:
        if stamp.is_file():
            source = json.loads(stamp.read_bytes())
            if not isinstance(source, dict):
                raise ValueError("发行烙印不是对象")
            revision = source.get("source_commit") or source.get("commit")
            state = "release_stamp"
        else:
            candidate = subprocess.run(
                [_GIT, "rev-parse", "HEAD"],
                cwd=package,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=3,
                check=True,
            ).stdout.strip()
            dirty = subprocess.run(
                [_GIT, "status", "--porcelain", "--untracked-files=normal"],
                cwd=package,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=3,
                check=True,
            ).stdout
            if not dirty:
                revision, state = candidate, "clean_git_candidate"
            else:
                state = "working_tree_dirty"
    except (OSError, ValueError, subprocess.SubprocessError):
        state = "unavailable"
    if (
        not isinstance(revision, str)
        or len(revision) != 40
        or any(c not in "0123456789abcdef" for c in revision)
    ):
        revision = None
    dependencies = {}
    for distribution in ("nautilus_trader", "pandas", "numpy", "pyarrow", "pyqlib", "lightgbm"):
        try:
            dependencies[distribution] = version(distribution)
        except PackageNotFoundError:
            logger.debug("发行清单依赖 %s 未安装，按缺失记录", distribution)
            continue
    return {
        "source_revision": revision,
        "source_identity_status": state,
        "python_version": platform.python_version(),
        "dependencies": dependencies,
    }


def build_job_manifest(
    job: dict[str, Any],
    *,
    engine: str,
    semantic_mode: str | None,
    data_snapshot: dict[str, Any] | None = None,
    research_input: list[dict[str, Any]] | None = None,
    research_effective_config: dict[str, Any] | None = None,
    evidence_status: str | None = None,
    provenance: dict[str, Any] | None = None,
    migration_reason: str | None = None,
) -> dict[str, Any]:
    """唯一任务封套构造器；只引用原输入证据，不推断缺失的历史事实。"""
    run_id = str(job.get("job_id") or job.get("run_id") or "")
    if not run_id:
        raise ValueError("任务封套缺少固定 job_id/run_id")
    standard = engine == "nt" and semantic_mode == "execution_fidelity"
    snapshot = data_snapshot
    input_ref = None
    config_ref = None
    status = evidence_status or "unverified"
    if standard and snapshot is not None:
        original = {k: v for k, v in snapshot.items() if k != "manifest_hash"}
        if snapshot.get("manifest_hash") != stable_hash(original):
            raise ValueError("原 data_snapshot.manifest_hash 不一致")
        input_ref = {"kind": "nt_data_snapshot", "manifest_hash": snapshot["manifest_hash"]}
        config_ref = "data_snapshot.execution"
        status = "verified" if snapshot.get("reproducibility_status") == "ready" else "blocked"
    elif research_input is not None:
        input_ref = {"kind": "research_input", "content_sha256": stable_hash(research_input)}
        config_ref = "job_manifest.research_effective_config"
        complete = (
            bool(research_input)
            and research_effective_config is not None
            and all(
                isinstance(row, dict)
                and _sha256_text(row.get("content_sha256"))
                and row.get("locator")
                and row.get("schema")
                for row in research_input
            )
        )
        status = "verified" if complete else "unverified"
    if status != "blocked" and evidence_status in {"pending", "blocked", "unverified"}:
        status = evidence_status
    as_of = job.get("as_of")
    available_at = job.get("available_at")
    _aware_time(as_of)
    _aware_time(available_at)
    # 当前固定日线 reader 明确不承诺历史可得性；声明引用也不能证明
    # load_data 的实际记录来自该 snapshot。仅保留原 evidence，不升格 PIT。
    pit_status = "unknown"
    available_at = None
    if provenance is None and migration_reason:
        provenance = {"source_revision": None, "python_version": None, "dependencies": None}
    if provenance is None and not isinstance(job.get("_execution_provenance"), dict):
        job["_execution_provenance"] = execution_provenance()
    prov = provenance if provenance is not None else job["_execution_provenance"]
    prov = {
        **prov,
        "strategy_revision": job.get("strategy_commit_sha"),
        "parent_run_id": job.get("parent_run_id"),
    }
    if status == "verified" and not prov.get("source_revision"):
        status = "unverified"
    manifest = {
        "schema_version": 1,
        "run_id": run_id,
        "parent_run_id": job.get("parent_run_id"),
        "engine": engine,
        "semantic_mode": semantic_mode,
        "strategy_id": str(job.get("strategy_id") or job.get("model_id") or ""),
        "evidence_status": status,
        "input_manifest_ref": input_ref,
        "research_input": _normalize(research_input),
        "effective_config_ref": config_ref,
        "research_effective_config": _normalize(research_effective_config),
        "as_of": as_of,
        "available_at": available_at,
        "pit_status": pit_status,
        "usage": job.get("usage") or "snapshot_research",
        "result_schema_version": 1,
        "provenance": _normalize(prov),
        "fallback_policy": "explicit_opt_in" if job.get("allow_synthetic") else "fail_closed",
    }
    if migration_reason:
        manifest["migration_reason"] = migration_reason
    validate_job_manifest(manifest)
    require_usage(manifest)
    return manifest


def validate_job_manifest(
    manifest: dict[str, Any] | None,
    *,
    result: dict[str, Any] | None = None,
    allow_pending: bool = True,
) -> None:
    """新运行只读 schema1；历史转换需显式留痕，不提供运行期旧 reader。"""
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise ValueError("任务封套必须为 schema1")
    required = {
        "run_id",
        "parent_run_id",
        "engine",
        "semantic_mode",
        "strategy_id",
        "evidence_status",
        "input_manifest_ref",
        "research_input",
        "effective_config_ref",
        "research_effective_config",
        "as_of",
        "available_at",
        "pit_status",
        "usage",
        "result_schema_version",
        "provenance",
        "fallback_policy",
    }
    if (
        not required.issubset(manifest)
        or not isinstance(manifest["run_id"], str)
        or not manifest["run_id"]
    ):
        raise ValueError("任务封套字段不完整")
    modes = {
        "nt": {"execution_fidelity", "nt_research_diagnostic"},
        "qlib": {"signal_research"},
        "ideal": {"idealized_diagnostic"},
    }
    engine, mode = manifest["engine"], manifest["semantic_mode"]
    historical = bool(manifest.get("migration_reason"))
    if not (engine == "unknown" and mode is None and historical) and (
        engine not in modes or mode not in modes[engine]
    ):
        raise ValueError("执行引擎与语义模式不一致")
    status = manifest["evidence_status"]
    if status not in {"pending", "verified", "unverified", "blocked"} or (
        status == "pending" and not allow_pending
    ):
        raise ValueError("任务封套证据状态无效")
    if manifest["pit_status"] not in {"unknown", "verified", "invalid"}:
        raise ValueError("任务封套 PIT 状态无效")
    if manifest["usage"] not in {"snapshot_research", "historical_pit"}:
        raise ValueError("任务封套用途无效")
    if manifest["result_schema_version"] != 1 or manifest["fallback_policy"] not in {
        "fail_closed",
        "explicit_opt_in",
    }:
        raise ValueError("结果版本或回退合同无效")
    cutoff, available = _aware_time(manifest["as_of"]), _aware_time(manifest["available_at"])
    if manifest["pit_status"] == "verified" and (
        cutoff is None or available is None or available > cutoff
    ):
        raise ValueError("已验证 PIT 缺少有效时间边界")
    ref = manifest["input_manifest_ref"]
    if status == "verified" and not isinstance(ref, dict):
        raise ValueError("已验证封套缺输入证据")
    if status == "verified" and (
        engine == "unknown"
        or not isinstance(manifest["provenance"], dict)
        or not manifest["provenance"].get("source_revision")
    ):
        raise ValueError("已验证封套缺执行代码来源")
    if isinstance(ref, dict):
        if ref.get("kind") == "nt_data_snapshot":
            if mode != "execution_fidelity" or not _sha256_text(ref.get("manifest_hash")):
                raise ValueError("标准 NT 输入引用无效")
            if result is not None:
                snapshot = result.get("data_snapshot")
                if (
                    not isinstance(snapshot, dict)
                    or snapshot.get("manifest_hash") != ref["manifest_hash"]
                ):
                    raise ValueError("结果与输入原件引用不一致")
                if (
                    stable_hash({k: v for k, v in snapshot.items() if k != "manifest_hash"})
                    != ref["manifest_hash"]
                ):
                    raise ValueError("输入原件被修改")
        elif ref.get("kind") == "research_input":
            if ref.get("content_sha256") != stable_hash(manifest["research_input"]):
                raise ValueError("研究输入清单摘要不一致")
            if status == "verified" and (
                not manifest["research_input"]
                or manifest["research_effective_config"] is None
                or not all(
                    isinstance(row, dict)
                    and _sha256_text(row.get("content_sha256"))
                    and row.get("schema")
                    and row.get("locator")
                    for row in manifest["research_input"]
                )
            ):
                raise ValueError("已验证研究封套缺实际输入/配置")
        else:
            raise ValueError("未知输入引用种类")
    if result is not None:
        if result.get("reproducibility_status") == "blocked" and status != "blocked":
            raise ValueError("输入复现已 blocked，封套不得放行")
        if result.get("job_id") is not None and str(result["job_id"]) != manifest["run_id"]:
            raise ValueError("结果运行身份不一致")
        if mode == "nt_research_diagnostic":
            from my_trader_pkg.research.nt_backtest_contract import (
                assert_research_result_not_promotable,
            )

            assert_research_result_not_promotable(result)
    require_usage(manifest)


def attach_job_manifest(
    result: dict[str, Any],
    job: dict[str, Any],
    *,
    engine: str = "nt",
    semantic_mode: str = "execution_fidelity",
    research_input: list[dict[str, Any]] | None = None,
    research_effective_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """执行者在保存/发布前封存一次；跨进程消费只验证原件，不重建。"""
    if engine in {"qlib", "ideal"}:
        result.update(
            {
                "nt_engine_run": False,
                "research_only": True,
                "diagnostic_only": True,
                "tradable_nav_available": False,
                "promotion_allowed": False,
                "promotion_requires": "standard_nt_backtest_risk_engine",
            }
        )
        if engine == "qlib":
            result.update(engine_kind="qlib_signal_research", valuation_kind="signal_quality")
    if "job_manifest" in result and result["job_manifest"].get("evidence_status") != "pending":
        validate_job_manifest(result["job_manifest"], result=result)
        return result
    snapshot = result.get("data_snapshot")
    if semantic_mode == "execution_fidelity" and isinstance(snapshot, dict):
        bypass = (snapshot.get("execution") or {}).get("risk_engine_bypass")
        if isinstance(bypass, bool):
            result.update(
                {
                    "engine_kind": "nautilus_backtest",
                    "valuation_kind": "nt_backtest_execution",
                    "nt_engine_run": True,
                    "risk_engine_bypass": bypass,
                    "research_only": False,
                    "diagnostic_only": False,
                    "tradable_nav_available": not bypass,
                    "promotion_allowed": False,
                    "promotion_requires": "existing_domain_acceptance",
                }
            )
    result["job_manifest"] = build_job_manifest(
        job,
        engine=engine,
        semantic_mode=semantic_mode,
        data_snapshot=result.get("data_snapshot"),
        research_input=research_input,
        research_effective_config=research_effective_config,
    )
    if result.get("reproducibility_status") == "blocked":
        result["job_manifest"]["evidence_status"] = "blocked"
    validate_job_manifest(result["job_manifest"], result=result)
    return result


def research_input_row(locator: str, data: Any, *, schema: str) -> dict[str, Any]:
    """摘要覆盖实际加载的研究数据，不以路径名称替代数据内容。"""

    def project(value: Any) -> Any:
        if hasattr(value, "columns") and hasattr(value, "itertuples"):
            return {
                "columns": [str(c) for c in value.columns],
                "index": [str(i) for i in value.index],
                "rows": [list(row) for row in value.itertuples(index=False, name=None)],
            }
        if hasattr(value, "index") and hasattr(value, "tolist"):
            return {"index": [str(i) for i in value.index], "values": value.tolist()}
        if isinstance(value, dict):
            return {str(k): project(v) for k, v in value.items()}
        if isinstance(value, (tuple, list)):
            return [project(v) for v in value]
        return value

    return {
        "locator": locator,
        "schema": schema,
        "content_sha256": stable_hash(project(data)),
        "available_at": None,
    }


def attach_aggregate_manifest(
    result: dict[str, Any],
    job: dict[str, Any],
    *,
    children: list[dict[str, Any]],
    effective_config: dict[str, Any],
) -> dict[str, Any]:
    """父编排只引用子原件；多执行结果不伪造为一次标准 NT 输入。"""
    refs = []
    for child in children:
        validate_job_manifest(child.get("job_manifest"), result=child, allow_pending=False)
        manifest = child["job_manifest"]
        refs.append(
            {
                "run_id": manifest["run_id"],
                "input_manifest_ref": manifest["input_manifest_ref"],
                "evidence_status": manifest["evidence_status"],
            }
        )
    result["job_manifest"] = build_job_manifest(
        job,
        engine="nt",
        semantic_mode="execution_fidelity",
        evidence_status="unverified",
    )
    result["job_manifest"]["child_execution_refs"] = refs
    result["job_manifest"]["orchestration_config"] = _normalize(effective_config)
    result["job_manifest"]["evidence_reason"] = (
        "multiple_execution_inputs_not_single_execution"
        if refs
        else "missing_child_execution_input_originals"
    )
    if any(ref["evidence_status"] == "blocked" for ref in refs):
        result["job_manifest"]["evidence_status"] = "blocked"
    return result


def comparison_differences(
    left_result: dict[str, Any],
    right_result: dict[str, Any],
    *,
    comparison_axes: list[str] | None = None,
    allowed_parameter_paths: set[str] | None = None,
    usage: str = "snapshot_research",
) -> dict[str, Any]:
    """旁列永远可看；统计只允许经真实参数 schema 批准的实验轴差异。"""
    axes = comparison_axes or []
    allowed = allowed_parameter_paths or set()
    reasons: list[str] = []
    manifests: list[dict[str, Any] | None] = [
        left_result.get("job_manifest"),
        right_result.get("job_manifest"),
    ]
    for index, (manifest, result) in enumerate(
        zip(manifests, (left_result, right_result), strict=True)
    ):
        try:
            validate_job_manifest(manifest, result=result, allow_pending=False)
            require_usage(manifest, usage)
        except (ValueError, TypeError, KeyError) as exc:
            reasons.append(f"{'left' if index == 0 else 'right'}: {exc}")
    axis_valid = all(
        axis == "strategy_id"
        or (
            isinstance(axis, str)
            and axis.startswith("parameters.")
            and axis in allowed
            and not any(part in {"", "*", "**"} for part in axis.split("."))
            and not any(
                word in axis.lower()
                for word in ("commission", "slippage", "stamp_tax", "risk", "leverage")
            )
        )
        for axis in axes
    )
    if not axis_valid:
        reasons.append("比较轴未通过策略参数 schema 白名单")
    differences: list[str] = []
    _unknown = object()

    def view(result: dict[str, Any], manifest: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        config = (
            (result.get("data_snapshot") or {}).get("execution")
            if manifest.get("semantic_mode") == "execution_fidelity"
            else manifest.get("research_effective_config")
        )
        config = dict(config or {})
        # 9960-SECOND-01: 封套执行原件为参数第一权威; 与顶层旁证不一致按未知处理。
        sealed = config.pop("parameters", _unknown)
        declared = result.get("parameters", _unknown)
        candidates = [value for value in (sealed, declared) if value is not _unknown]
        if len(candidates) == 2 and canonical_json(candidates[0]) != canonical_json(candidates[1]):
            parameters = None
        else:
            parameters = candidates[0] if candidates else None
        known = isinstance(parameters, dict)
        return {
            "effective_config": config,
            "strategy_id": manifest.get("strategy_id"),
            "parameters": parameters if known else {},
        }, known

    def collect(a: Any, b: Any, path: str = "") -> None:
        if isinstance(a, dict) and isinstance(b, dict):
            for key in sorted(a.keys() | b.keys()):
                collect(a.get(key), b.get(key), f"{path}.{key}" if path else key)
        elif a != b:
            differences.append(path)

    if all(isinstance(m, dict) for m in manifests):
        left, right = manifests[0] or {}, manifests[1] or {}
        left_view, left_known = view(left_result, left)
        right_view, right_known = view(right_result, right)
        collect(left_view, right_view)
        if not (left_known and right_known):
            reasons.append("策略参数未知或参数证据不一致")
        for key in ("engine", "semantic_mode"):
            if left.get(key) != right.get(key):
                reasons.append(f"{key} 不一致")
        if any((m or {}).get("evidence_status") != "verified" for m in manifests):
            reasons.append("输入字节/配置证据未验证")

        def input_content(result: dict[str, Any], manifest: dict[str, Any]) -> Any:
            if manifest.get("semantic_mode") == "execution_fidelity":
                return (result.get("data_snapshot") or {}).get("content_snapshot_hash")
            return (manifest.get("input_manifest_ref") or {}).get("content_sha256")

        content = input_content(left_result, left)
        if not content or content != input_content(right_result, right):
            reasons.append("实际消费内容身份不同或缺失")
        risk_keys: tuple[str, ...] = (
            "engine_kind",
            "valuation_kind",
            "nt_engine_run",
            "research_only",
            "diagnostic_only",
            "tradable_nav_available",
            "promotion_allowed",
            "promotion_requires",
        )
        if left.get("engine") == "nt" or right.get("engine") == "nt":
            risk_keys = (*risk_keys, "risk_engine_bypass")

        def risk(result: dict[str, Any], key: str) -> Any:
            return (
                result.get(key) if key in result else (result.get("risk_metadata") or {}).get(key)
            )

        if any(risk(left_result, k) != risk(right_result, k) for k in risk_keys):
            reasons.append("风险覆盖不一致")
        if any(
            any(risk(result, k) is None for k in risk_keys)
            for result in (left_result, right_result)
        ):
            reasons.append("风险覆盖事实缺失")
        boolean_risk = tuple(
            k for k in risk_keys if k not in {"engine_kind", "valuation_kind", "promotion_requires"}
        )
        if any(
            any(not isinstance(risk(result, k), bool) for k in boolean_risk)
            for result in (left_result, right_result)
        ):
            reasons.append("风险覆盖事实类型不明")

        def is_axis(path: str) -> bool:
            return path in axes

        if any(not is_axis(path) for path in differences):
            reasons.append("非比较轴的生效配置不同")
    return {
        "parallel_display_allowed": True,
        "statistically_comparable": not reasons,
        "reasons": reasons,
        "configuration_differences": differences,
        "pit_warning": any(
            isinstance(m, dict) and m.get("pit_status") != "verified" for m in manifests
        ),
    }


__all__ = [
    "SERVER_ADJUSTED_FACTOR_SOURCE",
    "adjustment_factors_snapshot",
    "build_adjustment_block",
    "build_data_snapshot",
    "build_job_manifest",
    "validate_job_manifest",
    "attach_job_manifest",
    "require_usage",
    "comparison_differences",
    "research_input_row",
    "execution_provenance",
    "attach_aggregate_manifest",
    "canonical_json",
    "content_hash",
    "source_content_hash",
    "stable_hash",
]
