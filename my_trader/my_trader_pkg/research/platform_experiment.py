"""投研各域共用的离线实验入口；有限 DAG 求值，不注册任务、不启用业务写方。

python -m my_trader_pkg.research.platform_experiment run manifest.json --output <目录>
python -m my_trader_pkg.research.platform_experiment compare <基线report> <实验report>
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import re
import sqlite3
import subprocess
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_text
from my_trader_pkg.common.contracts import ExperimentLedgerFactory, ExperimentRunEnvelope
from my_trader_pkg.research import experiment_adapters as adapters
from scripts.git_bin import repository_env, resolve_git_bin

APP = Path(__file__).resolve().parents[2]
_ID = re.compile(r"[a-z][a-z0-9_-]{0,63}\Z")


def encoded(value: Any) -> bytes:
    """稳定 JSON，不接受 NaN/Infinity。"""
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"重复 JSON 字段: {key}")
        out[key] = value
    return out


def decode_json(content: bytes) -> Any:
    value = json.loads(content, object_pairs_hook=_pairs)
    encoded(value)  # 拒绝 JSON 扩展数值，不能伪造稳定摘要。
    return value


def read_json(path: Path) -> Any:
    return decode_json(path.read_bytes())


def _time(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("时点必须包含时区")
    return result


def _ordered(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    if manifest.get("schema") != 1 or not manifest.get("stages"):
        raise ValueError("需要 schema=1 和非空 stages")
    if not isinstance(manifest.get("inputs"), dict) or not isinstance(manifest.get("stages"), list):
        raise ValueError("inputs 必须为对象且 stages 必须为数组")
    cutoff = _time(manifest["as_of"])
    available = set()
    for name, item in manifest["inputs"].items():
        # 结构性缺键统一按非法 manifest 报 ValueError，不透出 KeyError 裸栈。
        if not isinstance(item, dict) or not {"kind", "path", "sha256"} <= item.keys():
            raise ValueError(f"输入声明缺必需字段: {name}")
        if not _ID.fullmatch(name) or item["kind"] not in {"synthetic", "captured"}:
            raise ValueError("输入名称或来源类型非法")
        if not item.get("origin") or _time(item["available_at"]) > cutoff:
            raise ValueError("输入缺来源或在 as_of 后才可得")
        if not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]):
            raise ValueError("输入必须钉住 SHA256")
        available.add(f"input:{name}")
    pending = manifest["stages"][:]
    for stage in pending:
        if not isinstance(stage, dict) or not {"id", "adapter", "inputs"} <= stage.keys():
            raise ValueError("stage 必须含 id/adapter/inputs")
        if not isinstance(stage["inputs"], dict):
            raise ValueError("stage inputs 必须为对象")
    names = [stage["id"] for stage in pending]
    reserved = {
        "experiment",
        "inputs",
        "con",
        "prn",
        "aux",
        "nul",
        *(f"com{i}" for i in range(10)),
        *(f"lpt{i}" for i in range(10)),
    }
    if len(set(names)) != len(names) or any(not _ID.fullmatch(n) or n in reserved for n in names):
        raise ValueError("节点身份非法或重复")
    ordered = []
    while pending:
        ready = [s for s in pending if set(s["inputs"].values()) <= available]
        if not ready:
            raise ValueError("存在循环或未声明的输入依赖")
        for stage in ready:
            if stage["adapter"] not in adapters.DEPENDENCIES:
                raise ValueError(f"未知适配器: {stage['adapter']}")
            ordered.append(stage)
            available.add(f"stage:{stage['id']}")
            pending.remove(stage)
    return ordered


def _implementation(adapter: str) -> dict[str, str]:
    pkg = APP / "my_trader_pkg"
    stamp = pkg / "release_source_commit.json"
    dependencies = (
        [stamp, APP / "pyproject.toml"]
        if stamp.is_file()
        else [APP / "uv.lock", APP / ".python-version"]
    )
    paths = [Path(__file__), Path(adapters.__file__), *dependencies]
    for name in (
        *adapters.DEPENDENCIES[adapter],
        "common/contracts.py",
        "research/platform_ledger_bridge.py",
    ):
        path = pkg / name
        if not path.exists():
            # 2026-10-15：依赖名可相对**应用根**（如 ``strategies`` 位于 ``APP/strategies``，
            # 不在 ``my_trader_pkg/`` 下）。此前只按 pkg 拼路径 ⇒ 该类依赖被**静默丢弃**，
            # 表现为「登记了却对实现身份零贡献」（宣称登记实则没绑，比漏登记更隐蔽）。
            alt = APP / name
            path = alt if alt.exists() else path
        paths.extend(sorted(path.rglob("*.py")) if path.is_dir() else [path])
    return {p.relative_to(APP).as_posix(): digest(p.read_bytes()) for p in paths}


def _revision() -> str:
    if (APP / "my_trader_pkg" / "release_source_commit.json").is_file():
        from my_trader_pkg.adapters.backtest_reproducibility import execution_provenance

        identity = execution_provenance()
        revision = identity["source_revision"]
        if not isinstance(revision, str) or identity["source_identity_status"] != "release_stamp":
            raise RuntimeError("实验代码身份无法取证：安装源码烙印无效")
        return revision
    git = resolve_git_bin()
    if not git:
        raise RuntimeError("实验代码身份无法取证: Git 不可用")
    return subprocess.check_output(
        [git, "rev-parse", "HEAD"],
        cwd=APP,
        env=repository_env(),
        text=True,
        encoding="utf-8",
        timeout=15,
    ).strip()


def _write(path: Path, value: Any) -> None:
    # 本轮目录独占且报告逐次原子替换；崩溃后保留 running/failed，不伪装完整成功。
    atomic_write_text(path, encoded(value).decode("utf-8"))


def _cached(previous: Path | None, sid: str, key: str) -> tuple[Any, dict[str, Any]] | None:
    if previous is None:
        return None
    report = read_json(previous)
    if report["status"] != "succeeded":
        return None
    old = report["stages"].get(sid)
    if old is None or old["status"] != "succeeded" or old["key"] != key:
        return None
    # 不信任报告中的绝对 locator；仅允许既定节点产物位置。
    path = previous.parent / sid / "result.json"
    content = path.read_bytes()
    if digest(content) != old["sha256"]:
        raise ValueError(f"复用产物摘要损坏: {sid}")
    return read_json(path), {
        "report": str(previous.resolve()),
        "run_id": old["run_id"],
        "source_revision": report["source_revision"],
    }


def run(
    manifest_path: Path,
    output: Path,
    *,
    reuse: Path | None = None,
    ledger_factory: ExperimentLedgerFactory | None = None,
) -> Path:
    """封存输入后逐节点求值，失败只阻断依赖后继，独立节点继续并如实入账。"""
    manifest = read_json(manifest_path)
    stages = _ordered(manifest)
    sealed = {}
    for name, item in manifest["inputs"].items():
        content = (manifest_path.parent / item["path"]).read_bytes()
        if digest(content) != item["sha256"]:
            raise ValueError(f"输入摘要不匹配: {name}")
        sealed[name] = content
    implementations = {s["adapter"]: _implementation(s["adapter"]) for s in stages}
    # 缓存查找前形成确定的有效执行配置（业务守卫开关/涨跌停价/资金等语义敏感项），
    # 进入缓存键与报告封存：影响语义的配置变化据此使缓存正确失效，而非依赖原始
    # 请求值或适配器内部默认值。配置属于节点实例；同类型适配器只共享实现指纹，
    # 不能共享有效配置，否则兄弟节点会互相覆盖并污染缓存与比较。
    effective = {
        s["id"]: adapters.effective_config(s["adapter"], s.get("config", {})) for s in stages
    }
    environment = {
        "python": sys.version,
        "platform": sys.platform,
        "sqlite": sqlite3.sqlite_version,
        "installed": sorted(
            (d.metadata["Name"], d.version) for d in importlib.metadata.distributions()
        ),
    }
    environment_hash = digest(encoded(environment))
    revision = _revision()
    run_id = f"experiment-{uuid.uuid4().hex}"
    directory = output.resolve() / run_id
    directory.mkdir(parents=True, exist_ok=False)
    snapshot = directory / "inputs"
    snapshot.mkdir()
    values = {}
    keys = {}
    for name, content in sealed.items():
        path = snapshot / f"{name}.json"
        path.write_bytes(content)
        values[f"input:{name}"] = read_json(path)
        keys[f"input:{name}"] = digest(encoded(manifest["inputs"][name]))
    _write(directory / "manifest.json", manifest)
    envelope = ExperimentRunEnvelope(1, run_id, revision, manifest["as_of"], "running")
    report: dict[str, Any] = {
        **envelope.to_mapping(),
        "schema": 1,
        "code": implementations,
        "python": sys.version,
        "environment": environment,
        "environment_hash": environment_hash,
        "as_of": manifest["as_of"],
        "inputs": manifest["inputs"],
        "availability_evidence": "caller_declared",
        "status": "running",
        "stages": {},
    }
    report_path = directory / "report.json"
    _write(report_path, report)
    artifact_ids: dict[str, str] = {}
    if ledger_factory is None:
        # 默认入口仅在装配边界加载具体 writer，研究编排本身保持无 writer 依赖。
        from my_trader_pkg.research.platform_ledger_bridge import core_ledger_factory

        ledger_factory = core_ledger_factory
    with ledger_factory(directory / "core.sqlite", revision, run_id) as ledger:
        ledger.register_task(
            task_id="experiment",
            task_name="投研隔离实验",
            execution_class="finite",
            config_hash=digest(encoded(manifest)),
            source_revision=revision,
        )
        parent = ledger.start_run(
            task_id="experiment", batch_id=run_id, source_revision=revision, candidate_id=run_id
        )
        report["ledger_run_id"] = parent.run_id
        for stage in stages:
            sid = stage["id"]
            dependencies = stage["inputs"]
            key = digest(
                encoded(
                    {
                        "adapter": stage["adapter"],
                        "config": stage.get("config", {}),
                        "effective": effective[sid],
                        "inputs": {k: keys.get(v) for k, v in dependencies.items()},
                        "code": implementations[stage["adapter"]],
                        "python": sys.version,
                        "environment_hash": environment_hash,
                        "as_of": manifest["as_of"],
                    }
                )
            )
            ledger.register_task(
                task_id=sid,
                task_name=sid,
                execution_class="finite",
                config_hash=key,
                source_revision=revision,
            )
            record = ledger.start_run(
                task_id=sid,
                batch_id=run_id,
                source_revision=revision,
                candidate_id=run_id,
                parent_run_id=parent.run_id,
                metadata={"experiment": True},
            )
            result: dict[str, Any] = {
                "key": key,
                "run_id": record.run_id,
                "status": "running",
                "effective": effective[sid],
            }
            report["stages"][sid] = result
            _write(report_path, report)
            missing = [d for d in dependencies.values() if d not in values]
            if missing:
                result.update(status="blocked", error=f"上游失败: {missing}")
                ledger.finish_run(
                    record.run_id,
                    status="blocked",
                    quality_state="unknown",
                    error_code="UPSTREAM_FAILED",
                    error_message=result["error"],
                )
                _write(report_path, report)
                continue
            work = directory / sid
            work.mkdir()
            try:
                cached = _cached(reuse, sid, key)
                if cached is None:
                    data = adapters.execute(
                        stage["adapter"],
                        {k: values[v] for k, v in dependencies.items()},
                        stage.get("config", {}),
                        work,
                    )
                else:
                    data, result["reused_from"] = cached
                path = work / "result.json"
                _write(path, data)
                sha = digest(path.read_bytes())
                # 产物可得时点是本轮实际生成时间，不能倒填输入的 as_of。
                now = datetime.now(UTC).isoformat()
                aid = ledger.record_artifact(
                    run_id=parent.run_id,
                    artifact_kind=stage["adapter"],
                    locator=str(path),
                    content_hash=sha,
                    schema_version="experiment-1",
                    parser_version=key,
                    quality_state="valid",
                    published_at=now,
                    ingested_at=now,
                    biz_date=_time(manifest["as_of"]).date().isoformat(),
                    available_at=now,
                    lineage_parent_ids=[
                        artifact_ids[d] for d in dependencies.values() if d in artifact_ids
                    ],
                    metadata={
                        "input_as_of": manifest["as_of"],
                        "reuse": result.get("reused_from"),
                        "stage_run_id": record.run_id,
                    },
                )
                ledger.finish_run(record.run_id, status="succeeded", quality_state="valid")
                values[f"stage:{sid}"] = read_json(path)
                keys[f"stage:{sid}"] = key
                artifact_ids[f"stage:{sid}"] = aid
                result.update(status="succeeded", sha256=sha)
            except (
                ValueError,
                TypeError,
                LookupError,
                OSError,
                RuntimeError,
                ImportError,
                sqlite3.Error,
            ) as exc:
                # 预期的输入/运行错误入账；未知程序错误保留 running 证据并向调用方抛出。
                result.update(status="failed", error=f"{type(exc).__name__}: {exc}")
                ledger.finish_run(
                    record.run_id,
                    status="failed",
                    quality_state="rejected",
                    error_code="EXPERIMENT_FAILED",
                    error_message=result["error"],
                )
            _write(report_path, report)
        report["status"] = (
            "succeeded"
            if all(s["status"] == "succeeded" for s in report["stages"].values())
            else "failed"
        )
        if any(_implementation(a) != h for a, h in implementations.items()):
            report.update(status="failed", error="运行期间实现发生变化，证据无效")
        ledger.finish_run(
            parent.run_id,
            status=report["status"],
            quality_state="valid" if report["status"] == "succeeded" else "rejected",
            detail={"error": report.get("error"), "report": str(report_path)},
        )
    _write(report_path, report)
    return report_path


def compare(baseline: Path, variant: Path) -> dict[str, Any]:
    """输出内容差异、可比性与条件一致性；失败节点没有空结果语义。

    三组判据口径：
    - ``same_inputs``：封存输入声明与 cutoff 相同；
    - ``same_conditions``：各节点有效执行配置（业务守卫开关/涨跌停价/资金等）相同，
      为 False 时属「受控变体」或约束改变，``condition_differences`` 显式列出差异，
      不得无标识地当作「同条件」结果；
    - ``comparable``：同输入且两侧均完整成功 —— 算法/参数变体在此口径下仍可对照。
    """
    left, right = read_json(baseline), read_json(variant)
    # 结构性缺键/错形态统一按非法输入报 ValueError，不透出 KeyError/AttributeError
    # 裸栈 —— 与 _ordered 对 manifest 的契约一致（#7647）；compare 入口曾漏同治，
    # 把 manifest（stages 为数组）误当 report 传入会裸崩（2026-10-13 审计清偿）。
    for report, source in ((left, baseline), (right, variant)):
        if (
            not isinstance(report, dict)
            or not isinstance(report.get("stages"), dict)
            or not all(
                isinstance(stage, dict) and "status" in stage for stage in report["stages"].values()
            )
            or not isinstance(report.get("inputs"), dict)
            or "as_of" not in report
            or "status" not in report
        ):
            raise ValueError(
                f"比较输入不是合法运行报告（inputs/as_of/status/stages 形态不符）: {source}"
            )
    same_inputs = left["inputs"] == right["inputs"] and left["as_of"] == right["as_of"]
    # 有效执行配置（业务约束）差异：逐节点比较报告封存的 effective 段。交易约束
    # 改变必须显式呈现，不能无标识地当作「同条件」结果；缺 effective（旧报告）视为
    # None，与有值侧不同 ⇒ 显式差异，而不是补造配置。
    condition_differences = {}
    for sid in sorted(left["stages"].keys() | right["stages"].keys()):
        left_effective = (left["stages"].get(sid) or {}).get("effective")
        right_effective = (right["stages"].get(sid) or {}).get("effective")
        if left_effective != right_effective:
            condition_differences[sid] = {
                "baseline": left_effective,
                "variant": right_effective,
            }
    same_conditions = not condition_differences
    differences = {}
    for sid in sorted(left["stages"].keys() | right["stages"].keys()):
        rows = []
        for report, path in ((left, baseline), (right, variant)):
            stage = report["stages"].get(sid)
            if stage is None or stage["status"] != "succeeded":
                rows.append({"status": None if stage is None else stage["status"]})
            else:
                artifact = path.parent / sid / "result.json"
                content = artifact.read_bytes()
                if digest(content) != stage["sha256"]:
                    raise ValueError(f"比较产物摘要损坏: {sid}")
                # 产物与报告同用严格解析：拒绝重复键与非有限值，不把 NaN 放进差异结果。
                rows.append({"status": "succeeded", "value": read_json(artifact)})
        if rows[0] != rows[1]:
            differences[sid] = {"baseline": rows[0], "variant": rows[1]}
    return {
        "same_inputs": same_inputs,
        "same_conditions": same_conditions,
        "condition_differences": condition_differences,
        "comparable": same_inputs and left["status"] == right["status"] == "succeeded",
        "differences": differences,
        "baseline": str(baseline.resolve()),
        "variant": str(variant.resolve()),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="投研数据平台隔离实验与差异比较")
    sub = parser.add_subparsers(dest="command", required=True)
    replay = sub.add_parser("run")
    replay.add_argument("manifest", type=Path)
    replay.add_argument("--output", type=Path, required=True)
    replay.add_argument("--reuse", type=Path)
    comparison = sub.add_parser("compare")
    comparison.add_argument("baseline", type=Path)
    comparison.add_argument("variant", type=Path)
    args = parser.parse_args(argv)
    if args.command == "compare":
        result = compare(args.baseline, args.variant)
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
        return 0 if result["comparable"] else 2
    from my_trader_pkg.research.platform_ledger_bridge import core_ledger_factory

    report = run(args.manifest, args.output, reuse=args.reuse, ledger_factory=core_ledger_factory)
    print(report)
    return 0 if read_json(report)["status"] == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
