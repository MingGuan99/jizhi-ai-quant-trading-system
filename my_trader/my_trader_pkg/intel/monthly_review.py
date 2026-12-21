"""泳道月度晋级评审批 —— pool_contract C14/C16（2026-09-14 实施序第 5 步）.

每月 1 日盘后跑（st 19:25 / bc 19:45 / ms 20:05）：读泳道 params TOML 的
``[lane]`` 晋级门槛 + 数该泳道 primary 产物交易日 → 出 C14 晋级状态
（达标/未达标/待标定），报告落 ``data/intel/reports/``；心跳由 run_batch
统一尾写（sample_days 供终判观察，与 call_auction_p3a 同款）。

**只供给证据，不执行任何晋级动作**（晋级 = 人裁决，pool_contract C14）；
不改池成员、不写库、不触发晋升通道。
"""

from __future__ import annotations

import json
import logging
import pathlib
import re
import tomllib
from datetime import date
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("intel.monthly_review")

# params TOML 落点（configs/<lane>_params.toml；测试可 monkeypatch 指临时目录）
_PARAMS_DIR = pathlib.Path(__file__).resolve().parents[2] / "configs"

_BATCH_TO_LANE = {
    "st_monthly_review": "st",
    "ms_monthly_review": "ms",
    "bc_monthly_review": "bc",
}


def _lane_dir(cfg: IntelConfig, lane: str) -> pathlib.Path:
    return {"st": cfg.st_dir, "ms": cfg.ms_dir, "bc": cfg.bc_dir}[lane]


#: bc 历史回补产物的文件名后缀。生产者权威 =
#: `my_trader_pkg.intel.bc.historical_backfill.BC_HISTORICAL_SUFFIX`；本模块不导入该模块
#: （它链式导入 bc.pools/bc.fetch/historical_sandbox，会给 st/ms 的评审批挂上 bc 深度
#: 依赖），一致性由 tests/test_bc_historical_counting_20261118.py 机械钉死。
_BACKFILL_SUFFIX = ".historical.json"

#: 泳道 primary 产物的合法文件名: ``<lane>_primary_YYYYMMDD.json`` 与历史回补件
#: ``<lane>_primary_YYYYMMDD.historical.json``。旧实现用 ``f"{lane}_primary_*.json"``
#: 宽 glob, 把同日代次件 ``.g1.json``、沙箱件 ``.sandbox.json`` 也数进观测日
#: (现网 ms 19 天里 3 天重复, 2026-12-01 池链审计 DY-2 修复)。
_PRIMARY_NAME_RE = re.compile(
    r"^(?P<lane>st|ms|bc|lt|mt)_primary_\d{8}(?P<backfill>\.historical)?\.json$"
)


def _split_observed_days(
    files: list[pathlib.Path],
) -> tuple[list[pathlib.Path], int, int]:
    """区分真实观测日、降级标记产物与历史回补产物（C14 证据口径，2026-09-14 审计）。

    泳道在「交易日硬失败日」会落一份 ``{"degraded": true, ...}`` 标记文件（见
    st/bc/ms pools 的降级写入口），与日文件同名同目录 —— 旧实现按 glob 计数会把
    故障日算成观测日，虚增 C14 的「已积累交易日」读数且报告不披露。读不出的产物
    同样不计（无法证实即不算证据）。

    **历史回补不算观测日（2026-11-18 修复）**：``bc/historical_backfill.py`` 产出
    ``bc_primary_YYYYMMDD.historical.json``（载荷 ``historical_backfill=true`` /
    ``promotion_eligible=false`` / ``run_kind="backfill"``），重算的是**过去**某一
    交易日的历史输入。它同样被 ``f"{lane}_primary_*.json"`` 的 glob 命中 —— 原先只剔
    ``degraded`` 的口径把这份历史身份产物算成 1 个新观测日（现网实测多计 1 日）。
    判定取两个独立信号之并集：文件名以 ``_BACKFILL_SUFFIX`` 结尾 **或** 载荷
    ``historical_backfill is True``；任一命中即不计观测日。本处只改证据口径的计数，
    不改历史文件、不动 C14 阈值、不放宽晋级判据。

    Returns:
        ``(有效观测文件, 降级/不可读文件数, 历史回补文件数)``。``backfill_days`` 目前
        无外部消费方，只作报告诊断字段 —— 让「被剔除的历史回补份数」在 C14 证据里可见，
        既不进 ``stats`` 也不改心跳既有键面。
    """
    observed: list[pathlib.Path] = []
    degraded = 0
    backfill = 0
    for path in files:
        # 文件名是生产者写死的身份，先于解析判定：不可读的历史回补件也不该记成故障日。
        if path.name.lower().endswith(_BACKFILL_SUFFIX):
            backfill += 1
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            degraded += 1
            continue
        if isinstance(payload, dict) and payload.get("historical_backfill") is True:
            backfill += 1
            continue
        if isinstance(payload, dict) and payload.get("degraded") is True:
            degraded += 1
            continue
        observed.append(path)
    return observed, degraded, backfill


def _primary_files(lane_dir: pathlib.Path, lane: str) -> list[pathlib.Path]:
    """按**严格文件名**取该泳道 primary 产物（同日代次件/沙箱件不算观测日）."""
    if not lane_dir.exists():
        return []
    out: list[pathlib.Path] = []
    for path in lane_dir.glob(f"{lane}_primary_*.json"):
        m = _PRIMARY_NAME_RE.match(path.name)
        if m is None or m.group("lane") != lane:
            continue
        out.append(path)
    return sorted(out)


def run_monthly_review(
    cfg: IntelConfig, batch: str, *, today: date | None = None
) -> dict[str, Any]:
    """C14 晋级证据批：{ok, degraded, message, stats}（不晋级、不改池）."""
    lane = _BATCH_TO_LANE[batch]
    if today is None:
        today = business_day(now=now_cn())

    params_path = _PARAMS_DIR / f"{lane}_params.toml"
    try:
        params = tomllib.loads(params_path.read_text(encoding="utf-8"))
        min_days = int(params["lane"]["observation_min_days"])
    except (OSError, tomllib.TOMLDecodeError, KeyError, ValueError) as e:
        logger.warning("%s params 读取失败, 按待标定诚实降级: %r", lane, e)
        return {
            "ok": False,
            "degraded": True,
            "message": (
                f"{lane}_monthly_review params 缺失/损坏 ({e}), 晋级判定待标定 —— "
                "不默认放行 (pool_contract C14/C6)"
            ),
            "stats": {"verdict": "待标定"},
        }

    lane_dir = _lane_dir(cfg, lane)
    files = _primary_files(lane_dir, lane)
    observed, degraded_days, backfill_days = _split_observed_days(files)
    n_days = len(observed)
    verdict = "达标" if n_days >= min_days else "未达标"

    report = {
        "lane": lane,
        "date": today.isoformat(),
        "generated_at": now_cn().isoformat(),
        "observation_min_days": min_days,
        "observed_days": n_days,
        # sample_days 键补齐 (2026-09-15 增量审计 IE-5): docstring 承诺心跳携带
        # sample_days 供终判观察, 实现只有 observed_days (同值不同名) —— 键名
        # 契约漂移, 补同值键兑现 docstring 承诺。
        "sample_days": n_days,
        "degraded_days": degraded_days,
        # 历史回补产物（bc_primary_YYYYMMDD.historical.json / historical_backfill=true）
        # 不计观测日，只作诊断披露（2026-11-18 修复：现网被虚计 1 日）。
        "backfill_days": backfill_days,
        "first_day": observed[0].stem if observed else "",
        "last_day": observed[-1].stem if observed else "",
        "verdict": verdict,
        "note": (
            "评审批只供给 C14 证据; 晋级动作 = 人裁决 (pool_contract C14); "
            "degraded_days = 降级标记/不可读产物（只标故障日, 不计观测日, 2026-09-14 审计）; "
            "backfill_days = 历史回补产物（.historical.json / historical_backfill=true, "
            "不计观测日, 2026-11-18 修复）"
        ),
    }
    out_dir = cfg.data_dir / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(out_dir / f"{lane}_monthly_review_{today.strftime('%Y%m')}.json", report)
    return {
        "ok": True,
        "degraded": False,
        "message": (
            f"{lane}_monthly_review 完成: 有效观测 {n_days} 交易日 "
            f"(降级标记 {degraded_days} 日、历史回补 {backfill_days} 份已剔除; "
            f"门槛 {min_days}) → 晋级判定 {verdict} → "
            f"{out_dir / f'{lane}_monthly_review_{today.strftime("%Y%m")}.json'}"
        ),
        "stats": {"verdict": verdict, "observed_days": n_days},
    }
