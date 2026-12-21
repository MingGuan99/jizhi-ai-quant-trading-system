"""回测结果目录与结果文件枚举的**单源**实现 (ED-F11, 2026-09-22).

历史三口径 (三次登记三次局部修从未收敛, docs/项目执行债清单_20260922.md ED-F11):
  - ``adapters/backtest_runner.py``: env > ``logs/backtest_results`` (cwd 相对);
  - ``intel/strategy_research.py``: env > ``_ROOT/logs/backtest_results`` (绝对);
  - ``adapters/backtest_api.py``: **无视 env**, 恒 ``__file__`` 三级父目录相对。
外加 ``web_monitor/routers/backtest_analysis.py`` 第三种无过滤 glob 与
``get_saved_results`` 孪生双实现 (过滤口径互异)。

本模块收敛为唯一实现:
  - **目录解析单口径**: ``MT_BACKTEST_RESULTS_DIR`` (env_str: 进程 env 第一优先,
    ConfigManager ``backtest.results_dir`` 第二优先) > 仓库根
    ``<my_trader>/logs/backtest_results`` 绝对缺省。相对值一律锚定仓库根
    (不再随 cwd 漂移 —— 在文档约定的 ``cd my_trader`` 起跑形态下与旧值恒等)。
  - **结果文件枚举单口径**: ``*.json`` 且排除三类非结果产物
    (``_bt_job_*`` job 中间件 / ``*_report.json`` 报告产物 / ``hyperopt_*`` 寻优
    产物 —— 两版 ``get_saved_results`` 排除口径的并集), mtime 降序,
    单文件 stat 失败跳过不中断。

行为影响 (收敛时有据可查):
  1. api 侧 (及其 ``get_saved_results``) 开始尊重 ``MT_BACKTEST_RESULTS_DIR``
     —— 旧恒用 ``__file__`` 相对路径即登记在案的缺陷本体;
  2. runner 缺省从 cwd 相对改为仓库根绝对锚定 —— cwd == my_trader (唯一文档
     起跑形态, subprocess 均 cwd=_ROOT) 时路径不变;
  3. 两版 ``get_saved_results`` / baseline_trend glob 统一用并集过滤
     (各自只受益: 互相补齐对方已修过的产物排除)。

钉子 (tests/test_backtest_results_paths_single_source.py): 三消费方解析同一
env 结果一致 + 仓内不得再出现第二处目录解析/路径字面量 (静态 tripwire)。
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str

logger = logging.getLogger(__name__)

ENV_VAR = "MT_BACKTEST_RESULTS_DIR"
# 仓库根 = my_trader/ (本文件位于 my_trader/my_trader_pkg/)
_REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DIR = _REPO_ROOT / "logs" / "backtest_results"

# 两版 get_saved_results 排除口径的并集 (见模块 docstring):
#   runner 版排除 *_report.json / _bt_job_* (任务 #1, 2026-08-04);
#   api 版排除 hyperopt_* (BS-4, 审计 2026-09-15)。
_EXCLUDED_PREFIXES = ("_bt_job_", "hyperopt_")
_EXCLUDED_SUFFIXES = ("_report.json",)


def resolve_results_dir() -> Path:
    """回测结果目录唯一解析: env/配置 > 仓库根绝对缺省.

    相对值 (含 schema 缺省 ``logs/backtest_results``) 一律锚定仓库根,
    与 cwd 解耦 —— cwd == my_trader 时与旧三口径缺省值全部恒等。
    """
    raw = env_str(ENV_VAR, "").strip()
    if not raw:
        return DEFAULT_DIR
    p = Path(raw)
    return p if p.is_absolute() else (_REPO_ROOT / p)


def ensure_results_dir() -> Path:
    """解析并确保目录存在 (替代三处各自的 ``mkdir(parents=True, exist_ok=True)``)."""
    d = resolve_results_dir()
    d.mkdir(parents=True, exist_ok=True)
    return d


def is_result_json(path: Path) -> bool:
    """是否为「回测结果 JSON」—— 排除 job 中间件 / 报告产物 / 寻优产物."""
    name = path.name
    if not name.endswith(".json"):
        return False
    return not name.startswith(_EXCLUDED_PREFIXES) and not name.endswith(_EXCLUDED_SUFFIXES)


def iter_result_files(
    directory: Path | str | None = None, limit: int | None = None
) -> list[Path] | Unknown:
    """枚举目录下回测结果 JSON, mtime 降序 (limit 截断).

    目录不存在（glob 不抛）= 确定空 → ``[]``；目录**不可读**（OSError）= 读值
    未知 → ``Unknown``（exec-20260926：旧实现同返 ``[]``，与「无结果」不可分，
    三个消费方据此渲染「无回测结果」而掩盖目录故障）。单文件 stat 失败跳过
    (mtime 按 0.0 语义即剔除), 不中断整体枚举 —— 与 runner 版 ``_safe_mtime``
    / api 版逐文件跳过口径一致。
    """
    d = Path(directory) if directory is not None else resolve_results_dir()
    try:
        candidates = [p for p in d.glob("*.json") if is_result_json(p)]
    except OSError as e:
        logger.warning("回测结果目录不可读 (读值未知): %s: %s", d, e, exc_info=True)
        return Unknown(f"results dir unreadable: {e}")
    ranked: list[tuple[float, Path]] = []
    for p in candidates:
        try:
            ranked.append((p.stat().st_mtime, p))
        except OSError as e:
            logger.debug("回测结果文件不可 stat, 跳过: %s: %s", p, e, exc_info=True)
            continue
    ranked.sort(key=lambda t: t[0], reverse=True)
    files = [p for _, p in ranked]
    return files[:limit] if limit is not None else files


def read_saved_results(
    directory: Path,
    limit: int,
    *,
    enumerate_files: Callable[[Path, int], list[Path] | Unknown],
    log: logging.Logger,
    format_saved_at: Callable[[float], str] | None = None,
    log_file_errors: bool = False,
) -> list[dict[str, Any]]:
    """读取结果摘要的唯一实现；入口各自保留时间展示格式和日志策略。

    枚举器由入口传入，保留既有注入面；先截断文件再读内容，坏文件不补位。
    API 保留 epoch 秒并先 stat；runner 通过格式器保留 UTC ISO 字符串，
    仍先投影字段再 stat，避免「非对象 JSON 且文件消失」时改变批次降级方向。
    """
    results: list[dict[str, Any]] = []
    try:
        files = enumerate_files(directory, limit)
        if is_unknown(files):
            log.warning("回测结果目录不可读 (读值未知), 已保存列表降级为空: %s", directory)
            return []
        for path in files:
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                from my_trader_pkg.adapters.backtest_reproducibility import validate_job_manifest

                if not isinstance(data, dict) or not isinstance(data.get("job_manifest"), dict):
                    raise ValueError(
                        "saved backtest job_manifest missing; offline migration required"
                    )
                validate_job_manifest(data["job_manifest"], result=data)
                mtime = path.stat().st_mtime if format_saved_at is None else None
                results.append(
                    {
                        "job_id": data.get("job_id", path.stem),
                        "strategy_id": data.get("strategy_id", ""),
                        "symbol": data.get("symbol", ""),
                        "status": data.get("status", "UNKNOWN"),
                        "metrics": data.get("metrics", {}),
                        "job_manifest": data["job_manifest"],
                        "engine": data["job_manifest"]["engine"],
                        **{
                            key: data[key]
                            for key in (
                                "engine_kind",
                                "valuation_kind",
                                "nt_engine_run",
                                "risk_engine_bypass",
                                "research_only",
                                "diagnostic_only",
                                "tradable_nav_available",
                                "promotion_allowed",
                                "promotion_requires",
                            )
                            if key in data
                        },
                        "saved_at": (
                            format_saved_at(path.stat().st_mtime)
                            if format_saved_at is not None
                            else mtime
                        ),
                    }
                )
            except (json.JSONDecodeError, OSError) as exc:
                if log_file_errors:
                    log.debug("回测结果文件读取失败, 跳过: %s: %s", path, exc, exc_info=True)
    except ValueError:
        raise
    except Exception as exc:
        log.warning(f"读取回测结果列表失败: {exc}")
    return results
