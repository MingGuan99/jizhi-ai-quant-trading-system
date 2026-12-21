"""隔离实验的薄适配器；业务规则仍由各域现有实现负责。"""

from __future__ import annotations

import json
import math
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

# 依赖目录有意保守；目录内任意实现变化均使对应实验节点失效。
# ⚠ 禁整目录登记 ``adapters``：该目录含华鑫冻结面，``_implementation`` 会 ``read_bytes()`` 它。
DEPENDENCIES = {
    "documents": ("knowledge/ingestion",),
    "themes": ("intel/chain_map.py",),
    "graph": ("kg", "intel/store.py", "intel/theme_db.py", "intel/config.py", "intel/chain_map.py"),
    "query": ("kg",),
    "chunks": ("knowledge/chunker.py",),
    "st_score": ("intel/st/scoring.py",),
    "lt_primary": (
        "research/pool_comparison_inputs.py",
        "research/pool_comparison_lt.py",
        "intel/lt",
        "intel/config.py",
        "intel/store.py",
        "intel/store_pool_lt.py",
        "intel/pool_series.py",
        # lt_scan 的覆盖率阈值、业务日与摘要口径直接决定当日是否入池。
        "intel/market_data/pack.py",
        "intel/market_data_sync.py",
        "intel/source_registry.py",
    ),
    # 2026-10-15：行情策略回放节点 —— 逐文件登记回测链（禁 ``adapters`` 整目录）。
    "bars_backtest": (
        "adapters/backtest_runner.py",
        "adapters/backtest_config.py",
        "adapters/backtest_reproducibility.py",
        "backtest_results_paths.py",
        "adapters/dataset_version.py",
        "strategy_support/_backtest_helpers.py",
        "strategies",
        "research/experiment_bars_runner.py",
    ),
}

#: 实验行情输入允许的列（顺序即 CSV 表头；与 ``_backtest_helpers.csv_to_bars``
#: 的 ``ts_event/timestamp/ts`` 兼容口径对齐，这里固定为 ``ts_event``）。
_BARS_COLUMNS = ("ts_event", "open", "high", "low", "close", "volume")

#: 行情策略回放的最大 bar 行数（防止把实验节点变成任意长回测入口）。
_BARS_MAX_ROWS = 200_000


def _rows(value: Any) -> list[dict[str, Any]]:
    """校验封存行情行，返回规范化后的行列表（fail-visible，不做静默修补）。"""
    if not isinstance(value, dict) or not isinstance(value.get("bars"), list):
        raise ValueError("bars_backtest 输入必须为 {bars: [...]}")
    bars = value["bars"]
    if not bars:
        raise ValueError("bars_backtest 输入为空：拒绝产出零成交的假结论")
    if len(bars) > _BARS_MAX_ROWS:
        raise ValueError(f"bars 行数超过上限 {_BARS_MAX_ROWS}")
    rows: list[dict[str, Any]] = []
    previous_ts: int | None = None
    for index, bar in enumerate(bars):
        if not isinstance(bar, dict) or set(bar) != set(_BARS_COLUMNS):
            raise ValueError(f"第 {index} 行字段必须恰为 {list(_BARS_COLUMNS)}")
        ts = bar["ts_event"]
        if type(ts) is not int:
            raise ValueError(f"第 {index} 行 ts_event 必须为整数纳秒")
        if previous_ts is not None and ts <= previous_ts:
            # 拒绝乱序/重复：排序会把输入错误静默修好，掩盖上游缺陷。
            raise ValueError(f"第 {index} 行 ts_event 未严格递增（loader 不排序）")
        previous_ts = ts
        numbers: dict[str, float] = {}
        for name in ("open", "high", "low", "close", "volume"):
            raw = bar[name]
            if type(raw) not in (int, float) or not math.isfinite(float(raw)):
                raise ValueError(f"第 {index} 行 {name} 必须为有限数值")
            numbers[name] = float(raw)
        if numbers["high"] < max(numbers["open"], numbers["close"], numbers["low"]):
            raise ValueError(f"第 {index} 行 high 低于 OHLC 其它值（OHLC 不自洽）")
        if numbers["low"] > min(numbers["open"], numbers["close"], numbers["high"]):
            raise ValueError(f"第 {index} 行 low 高于 OHLC 其它值（OHLC 不自洽）")
        if numbers["volume"] < 0:
            raise ValueError(f"第 {index} 行 volume 为负")
        rows.append({"ts_event": ts, **numbers})
    return rows


def _write_bars_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    body = "\n".join(
        f"{row['ts_event']},{row['open']!r},{row['high']!r},{row['low']!r},"
        f"{row['close']!r},{row['volume']!r}"
        for row in rows
    )
    path.write_text(
        ",".join(_BARS_COLUMNS) + "\n" + body + "\n",
        encoding="utf-8",
    )


def _project(result: dict[str, Any]) -> dict[str, Any]:
    """白名单投影：只保留跨运行**逐字节确定**的字段。

    实测排除面（探针）：``manifest_hash`` / ``content_snapshot_hash`` /
    ``source_locator`` / ``source_content_hash`` / ``perf_monitor`` /
    ``dataset.dataset_version`` / ``job_id`` / ``run_trace_id`` / ``trader_id``
    —— 它们含节点独占目录路径或每轮生成的身份。

    ``execution`` 段保留业务语义敏感的有效执行配置（业务守卫开关 / 涨跌停价 /
    可转债规则 / 资金 / 成交价口径），使「交易约束改变」在投影与 ``compare``
    中显式可见，不被抹成「同条件」。
    """
    from my_trader_pkg.adapters.backtest_reproducibility import stable_hash

    snapshot = result.get("data_snapshot") or {}
    datasets = snapshot.get("datasets") or []
    execution = snapshot.get("execution") or {}
    metric_fields = (
        "sharpe",
        "total_return_pct",
        "max_drawdown_pct",
        "win_rate_pct",
        "total_trades",
    )
    raw_metrics = result.get("metrics") or {}
    return {
        "schema": 1,
        "strategy_id": result.get("strategy_id"),
        "symbol": result.get("symbol"),
        "data_period": result.get("data_period"),
        "adjust_mode": result.get("adjust_mode"),
        "fill_price_mode": result.get("fill_price_mode"),
        "reproducibility_status": result.get("reproducibility_status"),
        "execution": {
            "business_guard_enabled": execution.get("business_guard_enabled"),
            "instrument_limits": execution.get("instrument_limits") or {},
            "cb_rules": execution.get("cb_rules") or {},
            "initial_capital": execution.get("initial_capital"),
            "fill_price_mode": execution.get("fill_price_mode"),
        },
        "metrics": {name: raw_metrics.get(name) for name in metric_fields},
        "trades": {
            "count": len(result.get("trades") or []),
            "content_hash": stable_hash(result.get("trades") or []),
        },
        "equity_curve": {
            "count": len(result.get("equity_curve") or []),
            "content_hash": stable_hash(result.get("equity_curve") or []),
        },
        "datasets": [
            {
                "instrument_id": item.get("instrument_id"),
                "data_type": item.get("data_type"),
                "origin": item.get("origin"),
                "record_count": item.get("record_count"),
                "first_ts": item.get("first_ts"),
                "last_ts": item.get("last_ts"),
                "content_hash": item.get("content_hash"),
            }
            for item in datasets
        ],
        "data_quality": result.get("data_quality"),
    }


def _bars_effective_config(config: dict[str, Any]) -> dict[str, Any]:
    """bars_backtest 的有效执行配置（缓存键、报告封存与投影共用同一来源）。

    与 ``_bars_backtest`` 的默认值保持一致：纯计算默认 ``business_guard_enabled=False``
    （无涨跌停价、无可转债规则），业务约束回测须在 config 显式给出
    ``business_guard_enabled=true`` 与 ``instrument_limits``。
    """
    from my_trader_pkg.adapters.backtest_config import RESEARCH_BACKTEST_INITIAL_CASH

    instrument_limits = config.get("instrument_limits")
    if instrument_limits is None:
        instrument_limits = {}
    cb_rules = config.get("cb_rules")
    if cb_rules is None:
        cb_rules = {}
    return {
        "business_guard_enabled": bool(config.get("business_guard_enabled", False)),
        "instrument_limits": instrument_limits,
        "cb_rules": cb_rules,
        "initial_capital": config.get("initial_capital", RESEARCH_BACKTEST_INITIAL_CASH),
        "fill_price_mode": "close",
    }


def effective_config(adapter: str, config: dict[str, Any]) -> dict[str, Any]:
    """缓存查找前形成确定的有效执行配置；进入缓存键与报告。

    普通适配器 ``config`` 即有效配置；``bars_backtest`` 需解析业务守卫默认值，
    使「纯计算」与「业务约束回测」成为显式、可比较的两种口径。
    """
    if adapter == "bars_backtest":
        return _bars_effective_config(config)
    return dict(config)


def _bars_backtest(inputs: dict[str, Any], config: dict[str, Any], work: Path) -> dict[str, Any]:
    """封存行情 → 落 CSV → 独立子进程跑回测 → 确定性投影。

    子进程是**隔离红线**：``backtest_runner`` 在 import 期固化 ``_RESULTS_DIR``，
    子进程内必须先设环境再 import（经 ``env_utils.scoped_env`` 授权形态，值由
    命令行参数传入），否则产物落进仓库 ``logs/backtest_results/``。
    """
    _only(
        config,
        {
            "strategy_id",
            "symbol",
            "data_period",
            "initial_capital",
            "adjust_mode",
            "business_guard_enabled",
            "instrument_limits",
            "cb_rules",
        },
    )
    effective = _bars_effective_config(config)
    rows = _rows(inputs.get("bars"))
    symbol = str(config.get("symbol") or "")
    strategy_id = str(config.get("strategy_id") or "")
    if not symbol or not strategy_id:
        raise ValueError("bars_backtest 必须给出 strategy_id 与 symbol")
    data_period = str(config.get("data_period") or "1d")
    adjust_mode = str(config.get("adjust_mode") or "none")
    capital = effective["initial_capital"]
    business_guard_enabled = effective["business_guard_enabled"]
    instrument_limits = effective["instrument_limits"]
    cb_rules = effective["cb_rules"]
    # 类型校验：业务守卫开关必须是布尔；涨跌停价 / 可转债规则必须是对象。
    if type(config.get("business_guard_enabled", False)) is not bool:
        raise ValueError("business_guard_enabled 必须为布尔值")
    if not isinstance(instrument_limits, dict):
        raise ValueError("instrument_limits 必须为对象")
    if not isinstance(cb_rules, dict):
        raise ValueError("cb_rules 必须为对象")

    csv_path = work / "bars.csv"
    _write_bars_csv(csv_path, rows)
    # 节点独占结果目录：经命令行参数传给子进程（子进程内以
    # ``env_utils.scoped_env`` 授权形态在 runner import 前落地），
    # 隔离断言在子进程侧复核。
    results_dir = work / "results"
    results_dir.mkdir(parents=True, exist_ok=True)
    # 回测区间必须覆盖封存 bar 的真实跨度：``resolve_time_range`` 在起止为空时
    # 会回退默认窗口，与输入可能完全不重合 ⇒ `DATA_NOT_FOUND`（实测踩过）。
    # 这里由 bar 自身的纳秒时间戳推导 UTC 日期，**不做任何猜测**。
    from datetime import UTC, datetime

    start_date = datetime.fromtimestamp(rows[0]["ts_event"] / 1e9, tz=UTC).date().isoformat()
    end_date = datetime.fromtimestamp(rows[-1]["ts_event"] / 1e9, tz=UTC).date().isoformat()
    job = {
        "_work": str(work),
        "_business_guard_enabled": business_guard_enabled,
        "job_id": "experiment-bars",
        "strategy_id": strategy_id,
        "symbol": symbol,
        "data_source": str(csv_path),
        "data_type": "bar",
        "data_period": data_period,
        "adjust_mode": adjust_mode,
        "fill_price_mode": "close",
        "initial_capital": capital,
        "instrument_limits": instrument_limits,
        "cb_rules": cb_rules,
        "start_date": start_date,
        "end_date": end_date,
        "parameters": {},
    }
    job_path = work / "job.json"
    out_path = work / "result.json"
    # allow_nan=False: job 内的 ``instrument_limits`` / ``cb_rules`` / ``initial_capital``
    # 都源自实验 manifest 的 config（外部可注入字段）—— 严格序列化让 NaN/Inf
    # **在此显式抛错**，而不是写进 job.json 后被 runner/引擎当合法数值使用
    # （涨跌停价取 NaN 会让守卫口径静默失效）。
    job_path.write_text(json.dumps(job, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    # 子进程 cwd 是节点目录，拿不到本树包 ⇒ 显式透传父进程 sys.path（首个非空项即包根）。
    child_env = dict(os.environ)
    parent_path = os.pathsep.join(entry for entry in sys.path if entry)
    child_env["PYTHONPATH"] = parent_path
    child_env["PYTHONIOENCODING"] = "utf-8"
    try:
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "my_trader_pkg.research.experiment_bars_runner",
                str(job_path),
                str(out_path),
                # 节点独占路径经**命令行参数**显式传给子进程（子进程内以
                # env_utils.scoped_env 授权形态生效）—— 不再由宿主 env 隐式传递，
                # 使「产物只写本节点」成为显式参数而非环境耦合。
                "--results-dir",
                str(results_dir),
                "--state-db",
                str(work / "state.db"),
            ],
            cwd=str(work),
            env=child_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=1800,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        # run 已终止并等待直属子进程、关闭管道；只把明确超时接入原节点失败协议。
        # 不消费已落盘的中间结果，不扩大未知错误、取消或后续持久化故障的捕获面。
        diagnostics = []
        for name, value in (("stdout", exc.stdout), ("stderr", exc.stderr)):
            output_text = (
                value.decode("utf-8", errors="replace") if isinstance(value, bytes) else value or ""
            )
            diagnostics.append(f"{name}={output_text[-500:]}")
        raise RuntimeError(f"回测子进程超时（{exc.timeout} 秒）：{'；'.join(diagnostics)}") from exc
    if not out_path.is_file():
        raise ValueError(
            f"回测子进程未产出结果（rc={completed.returncode}）：stderr={completed.stderr[-500:]}"
        )
    payload = json.loads(out_path.read_text(encoding="utf-8"))
    if "__error__" in payload:
        raise ValueError(payload["__error__"])
    # 失败态必须先拦：否则 ``_project`` 会把 FAILED 投影成「metrics 全 None、
    # datasets 空、两轮输出还逐字节相同」的**假确定性**（实测踩过：DATA_NOT_FOUND
    # 被吞成空结果）。这与本仓「失败不当空结论」纪律一致。
    status = str(payload.get("status") or "")
    if completed.returncode != 0 or status != "DONE" or payload.get("success") is False:
        raise ValueError(
            f"回测未成功（rc={completed.returncode}, status={status or '<缺失>'}）："
            f"{payload.get('error') or payload.get('message')}"
        )
    # 封存**实际生效值**（非请求值/默认值）：从回测产物反读业务守卫开关，与
    # 声明比对，不一致即显式失败 —— 宿主环境或装配层若悄悄改动了生效口径，
    # 这里会拦住，而不是把「声明 1 实际 0」当成功（对齐「失败不当空结论」纪律）。
    snapshot = payload.get("data_snapshot") or {}
    execution = snapshot.get("execution") or {}
    actual_guard_enabled = execution.get("business_guard_enabled")
    if actual_guard_enabled != business_guard_enabled:
        raise ValueError(
            f"业务守卫实际生效值与声明不一致: 声明={business_guard_enabled}, "
            f"实际={actual_guard_enabled}"
        )
    return _project(payload)


def _only(config: dict[str, Any], allowed: set[str]) -> None:
    if set(config) - allowed:
        raise ValueError(f"未知配置字段: {sorted(set(config) - allowed)}")


def _themes(value: dict[str, Any]) -> list[dict[str, Any]]:
    from my_trader_pkg.intel.chain_map import norm_code

    themes = value["themes"]
    seen: set[str] = set()
    for row in themes:
        tid = row["theme_id"]
        if not tid or tid in seen or not row["name"]:
            raise ValueError("题材身份缺失或重复")
        seen.add(tid)
        codes = set()
        for node in row.get("nodes", []):
            code = norm_code(str(node.get("code") or ""))
            if not code or code in codes:
                raise ValueError("题材成员 code 非法或归一后重复")
            codes.add(code)
    return themes


def execute(adapter: str, inputs: dict[str, Any], config: dict[str, Any], work: Path) -> Any:
    """只消费已封存 JSON；可写数据库/图谱路径必须位于本节点独占目录。"""
    if adapter == "documents":
        from my_trader_pkg.knowledge.ingestion.base import raw_to_document

        _only(config, set())
        result = []
        seen = set()
        for item in inputs["raw"]:
            doc = raw_to_document(item["source"], item["raw"])
            if not doc.content or doc.doc_id in seen:
                raise ValueError("正文缺失或文档身份重复，不能当作有效空结果")
            seen.add(doc.doc_id)
            result.append({**doc.to_metadata(), "content": doc.content})
        return result
    if adapter == "themes":
        from my_trader_pkg.intel.chain_map import ChainMap

        _only(config, {"limit"})
        mapping = ChainMap(_themes(inputs["catalog"]))
        limit = config.get("limit", 3)
        if type(limit) is not int or limit < 1:
            raise ValueError("limit 必须为正整数")
        return [
            {"doc_id": d["doc_id"], "matches": mapping.match_text(d["content"], limit=limit)}
            for d in inputs["documents"]
        ]
    if adapter == "graph":
        from my_trader_pkg.intel.store import IntelStore
        from my_trader_pkg.intel.theme_db import seed_themes_from_json
        from my_trader_pkg.kg.ingest.chain_map import ingest_chain_map
        from my_trader_pkg.kg.store import KGStore

        _only(config, set())
        themes = _themes(inputs["catalog"])
        seed = work / "themes.json"
        seed.write_text(
            json.dumps({"themes": themes}, ensure_ascii=False, allow_nan=False), encoding="utf-8"
        )
        db = work / "intel.sqlite"
        store = IntelStore(db)
        try:
            count = seed_themes_from_json(store, seed)
            if count != len(themes):
                raise ValueError("题材导入不完整")
            if sum(len(t.get("nodes", [])) for t in store.theme_dicts()) != sum(
                len(t.get("nodes", [])) for t in themes
            ):
                raise ValueError("题材成员导入不完整")
        finally:
            store.close()
        graph = KGStore(work / "graph.json", autosave=False)
        if themes and ingest_chain_map(graph, str(db)).get("skipped"):
            raise ValueError("图谱灌入跳过，不能算成功")

        # created_at 是本轮写入时间，不是事实字段；稳定投影用于差异比较。
        def stable(value: Any) -> dict[str, Any]:
            return {k: v for k, v in value.to_dict().items() if k != "created_at"}

        return {
            "entities": [stable(e) for e in graph.list_entities()],
            "triples": [stable(t) for t in sorted(graph.triples(), key=lambda t: t.key)],
        }
    if adapter == "query":
        from my_trader_pkg.kg.query import KGQuery
        from my_trader_pkg.kg.store import KGStore
        from my_trader_pkg.kg.types import KGEntity, KGTriple

        _only(config, {"entities", "max_hop", "limit"})
        graph = KGStore(work / "query.json", autosave=False)
        for e in inputs["graph"]["entities"]:
            graph.upsert_entity(KGEntity.from_dict(e))
        for t in inputs["graph"]["triples"]:
            graph.add_triple(KGTriple.from_dict(t), strict=True)
        query = KGQuery(graph)
        return {
            entity: sorted(
                query.neighbors(
                    entity, max_hop=config.get("max_hop", 1), limit=config.get("limit", 20)
                )
            )
            for entity in config["entities"]
        }
    if adapter == "chunks":
        from my_trader_pkg.knowledge.chunker import TextChunker

        _only(config, {"chunk_size", "overlap", "min_chunk_size"})
        chunker = TextChunker(**config)
        return [
            {"doc_id": d["doc_id"], "index": c.index, "offset": c.offset, "text": c.text}
            for d in inputs["documents"]
            for c in chunker.chunk(d["content"])
        ]
    if adapter == "st_score":
        from my_trader_pkg.intel.st.scoring import five_dim_score

        _only(config, {"weights"})
        keys = {"emotion", "theme", "leader", "capital", "position"}
        weights = config["weights"]
        if (
            set(weights) != keys
            or any(
                type(v) not in (int, float) or not math.isfinite(v) or v < 0
                for v in weights.values()
            )
            or sum(weights.values()) <= 0
        ):
            raise ValueError("五维权重必须完整、有限、非负且总和大于零")
        cfg = SimpleNamespace(**{f"st_w_{k}": v for k, v in weights.items()})
        result = []
        for row in inputs["factors"]:
            dims = row["dims"]
            if set(dims) != keys or any(
                v is not None
                and (type(v) not in (int, float) or not math.isfinite(v) or not 0 <= v <= 100)
                for v in dims.values()
            ):
                raise ValueError("ST 各维必须为 0–100 或显式缺失 None")
            _, total, missing = five_dim_score(cfg, dims, row["play_type"])
            result.append({"code": row["code"], "score": total, "missing": missing})
        return result
    if adapter == "lt_primary":
        from my_trader_pkg.research.pool_comparison_lt import materialize

        return materialize(inputs, config, work)
    if adapter == "bars_backtest":
        return _bars_backtest(inputs, config, work)
    raise ValueError(f"未登记的实验适配器: {adapter}")
