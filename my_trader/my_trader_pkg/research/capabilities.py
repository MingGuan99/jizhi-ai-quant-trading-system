"""目标解释器只读能力检查；不安装、不联网、不修复运行环境。"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import importlib.metadata
import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any, NoReturn

CAPABILITIES = ("qlib-runtime", "qlib-provider", "lightgbm-online")
PROBE_TIMEOUT = 120
_ROOT = Path(__file__).resolve().parents[2]


class CapabilityError(RuntimeError):
    """保留机器码和完整能力回执，供任务失败与 HTTP 错误传播。"""

    def __init__(self, receipt: dict[str, Any]) -> None:
        self.receipt = receipt
        super().__init__(f"{receipt['capability']}:{receipt['reason_code']}")


def _receipt(capability: str, status: str, reason: str, detail: str = "") -> dict[str, Any]:
    return {
        "schema_version": 1,
        "capability": capability,
        "status": status,
        "reason_code": reason,
        "python_executable": sys.executable,
        "python_version": sys.version.split()[0],
        "distribution_versions": {},
        "module_origins": {},
        "detail": detail,
    }


def exit_code(receipt: dict[str, Any]) -> int:
    """探针退出码与旧 ensure 综合自检退出码分开。"""
    reason = receipt["reason_code"]
    if reason == "probe_timeout":
        return 4
    if reason == "probe_internal_error":
        return 70
    return {"available": 0, "missing": 2, "incompatible": 3}[receipt["status"]]


def _inspect(capability: str, provider: str | None) -> dict[str, Any]:
    out = _receipt(capability, "available", "available")
    top = "lightgbm" if capability == "lightgbm-online" else "pyqlib"
    try:
        out["distribution_versions"][top] = importlib.metadata.version(top)
    except importlib.metadata.PackageNotFoundError:
        return _receipt(capability, "missing", "dependency_missing", top)
    if capability != "lightgbm-online":
        from packaging.requirements import Requirement

        project = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        specs = project["project"]["optional-dependencies"]["research"]
        if not specs:
            raise ValueError("research extra 缺失")
        for spec in specs:
            req = Requirement(spec)
            if req.marker and not req.marker.evaluate():
                continue
            try:
                version = importlib.metadata.version(req.name)
            except importlib.metadata.PackageNotFoundError:
                out.update(status="incompatible", reason_code="import_failed", detail=req.name)
                return out
            out["distribution_versions"][req.name] = version
            if not req.specifier.contains(version, prereleases=True):
                out.update(status="incompatible", reason_code="version_mismatch", detail=str(req))
                return out
    else:
        from packaging.requirements import Requirement

        project = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        optional = project["project"].get("optional-dependencies", {})
        specs = optional.get("lightgbm", [])
        optional_req: Requirement | None = next(
            (Requirement(x) for x in specs if Requirement(x).name == "lightgbm"), None
        )
        if optional_req is not None and not optional_req.specifier.contains(
            out["distribution_versions"][top], prereleases=True
        ):
            out.update(
                status="incompatible", reason_code="version_mismatch", detail=str(optional_req)
            )
            return out
    modules = (
        (("lightgbm", "Booster"),)
        if capability == "lightgbm-online"
        else (
            ("qlib", "init"),
            ("qlib.data", "D"),
            ("qlib.contrib.data.handler", "Alpha158"),
            ("qlib.data.dataset", "DatasetH"),
            ("qlib.data._libs.rolling", None),
            ("qlib.data._libs.expanding", None),
        )
    )
    try:
        for name, attribute in modules:
            module = importlib.import_module(name)
            out["module_origins"][name] = str(module.__file__)
            if attribute and not hasattr(module, attribute):
                out.update(
                    status="incompatible", reason_code="api_missing", detail=f"{name}.{attribute}"
                )
                return out
    except Exception as exc:
        out.update(status="incompatible", reason_code="import_failed", detail=type(exc).__name__)
        return out
    if capability == "qlib-provider":
        # 局部 import：killer 测试 patch env_utils.env_str 后仍按调用时重解析。
        from my_trader_pkg.env_utils import env_str

        raw_provider = provider or env_str("MT_QLIB_PROVIDER_URI", "").strip()
        path = Path(raw_provider or "data/qlib_cn_day").expanduser()
        if not path.is_absolute():
            path = _ROOT / path
        if not path.exists():
            out.update(status="missing", reason_code="provider_missing", detail="provider不存在")
            return out
        try:
            if (
                not (path / "calendars/day.txt").is_file()
                or not (path / "instruments/all.txt").is_file()
                or not (path / "features").is_dir()
            ):
                raise ValueError("provider结构不完整")
            import qlib
            from qlib.data import D

            qlib.init(
                provider_uri=str(path),
                region="cn",
                expression_cache=None,
                dataset_cache=None,
                kernels=1,
            )
            # Qlib按全局calendar裁切返回标的有效区间；不能要求退市标的覆盖全局末日。
            instruments = D.list_instruments(D.instruments("all"), as_list=False)
            if not instruments:
                raise ValueError("provider无样本")
            instrument, intervals = next(iter(instruments.items()))
            start, end = intervals[0]
            calendar = D.calendar(start_time=start, end_time=end, freq="day")
            if not len(calendar):
                raise ValueError("provider有效区间无交易日")
            # 只读一个标的在自身有效区间内最多5个交易日，不扩全市场特征扫描。
            frame = D.features(
                [instrument],
                ["$close"],
                start_time=calendar[-min(5, len(calendar))],
                end_time=calendar[-1],
            )
            if frame.empty or frame.dropna().empty:
                raise ValueError("provider读取为空")
        except Exception as exc:
            out.update(
                status="incompatible", reason_code="provider_invalid", detail=type(exc).__name__
            )
    return out


def probe(
    capability: str, *, python_executable: str | None = None, provider: str | None = None
) -> dict[str, Any]:
    """隔离子进程，限制导入挂起，验证 JSON 与子进程退出码一致。"""
    if capability not in CAPABILITIES:
        raise ValueError(f"未知能力: {capability}")
    exe = python_executable or sys.executable
    # 直接执行同一源文件，既不依赖 editable 映射，也不要求宿主 PYTHONPATH。
    command = [
        exe,
        "-B",
        "-X",
        "utf8",
        str(Path(__file__).resolve()),
        "--capability",
        capability,
        "--format",
        "json",
        "--inspect",
    ]
    if provider is not None:
        command.extend(["--provider", provider])
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    try:
        proc = subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=PROBE_TIMEOUT,
            env=env,
            check=False,
        )
        out = json.loads(proc.stdout)
        keys = set(_receipt(capability, "available", "available"))
        if (
            not isinstance(out, dict)
            or set(out) != keys
            or out["schema_version"] != 1
            or out["capability"] != capability
        ):
            raise ValueError("探针JSON合同错误")
        if out["status"] not in (
            "available",
            "missing",
            "incompatible",
        ) or proc.returncode != exit_code(out):
            raise ValueError("探针退出码与状态不一致")
        if not all(
            isinstance(out[k], str)
            for k in ("reason_code", "python_executable", "python_version", "detail")
        ) or not all(isinstance(out[k], dict) for k in ("distribution_versions", "module_origins")):
            raise ValueError("探针字段类型错误")
        return out
    except subprocess.TimeoutExpired:
        out = _receipt(capability, "incompatible", "probe_timeout")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        out = _receipt(capability, "incompatible", "probe_internal_error", type(exc).__name__)
    out["python_executable"] = exe
    return out


def require(capability: str, *, provider: str | None = None) -> dict[str, Any]:
    """显式能力调用不能把缺失或损坏当空成功。"""
    out = probe(capability, provider=provider)
    if out["status"] != "available":
        raise CapabilityError(out)
    return out


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(64, f"{message}\n")


def main(argv: list[str] | None = None) -> int:
    parser = _Parser(description=__doc__)
    parser.add_argument("--capability", choices=CAPABILITIES, required=True)
    parser.add_argument("--format", choices=("json",), default="json")
    parser.add_argument("--provider")
    parser.add_argument("--inspect", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.inspect:

        def deny_network(event: str, arguments: tuple[Any, ...]) -> None:
            if event.startswith("socket.") or event in (
                "subprocess.Popen",
                "os.system",
                "os.posix_spawn",
                "os.posix_spawnp",
            ):
                raise OSError("能力探针禁止联网")

        sys.addaudithook(deny_network)
        try:
            # 第三方导入的 stdout 不得污染机器合同；诊断仅进 stderr。
            with contextlib.redirect_stdout(sys.stderr):
                out = _inspect(args.capability, args.provider)
        except Exception as exc:
            out = _receipt(
                args.capability, "incompatible", "probe_internal_error", type(exc).__name__
            )
    else:
        out = probe(args.capability, provider=args.provider)
    print(json.dumps(out, ensure_ascii=False, allow_nan=False))
    return exit_code(out)


if __name__ == "__main__":
    # 探针（probe）以**脚本方式**起子进程，且剥离 PYTHONPATH；发行树 resources/app 源码树
    # 没有 editable .pth、python._pth 也不含 app 根 => 子进程的 sys.path[0] 只是包内目录。
    # 只在脚本模式补根，避免污染宿主进程的 sys.path。
    if str(_ROOT) not in sys.path:
        sys.path.insert(0, str(_ROOT))
    raise SystemExit(main())
