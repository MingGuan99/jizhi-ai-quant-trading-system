"""退潮分歧日日型旗标 (v1 旗标制, 2026-08-21; 2026-08-22 改为日型标注).

日型判定来源: 温度计自动判型优先 (``auto_day_type.py``, J-01 执行方案
SPEC 2026-09-13), 无有效读数回退人工旗标再回退 daily。**2026-09-13 用户
裁决「全部启用」** —— 裁-14 冻结解除, ``AUTO_DAY_TYPE`` 置 True (置 False
可回退纯人工旗标, 单行可审计)。

2026-08-22 用户裁决: 盘中子系统**每天都跑**, 旗标不再作硬闸, 只作
日型标注 (``ebb_divergence`` / ``daily_intraday``), 便于与三级池对比
时按日型分层统计。无旗标同样合法, 走日常盘中观察通道。

旗标路径: ``data/intel/ebb/day_flag_YYYYMMDD.json``::

    {"date": "2026-08-21", "day_type": "ebb_divergence",
     "source": "pre_review", "note": "E1 分歧/外围承压/预期 0-4 只",
     "written_at": "..."}

用法::

    python -m my_trader_pkg.intel.ebb.day_flag --set [--note "..."]   # 写今日旗标
    python -m my_trader_pkg.intel.ebb.day_flag --check [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import os
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.ebb.day_flag")

DAY_TYPE = "ebb_divergence"
DAY_MODE_EBB = "ebb_divergence"
DAY_MODE_DAILY = "daily_intraday"

# J-01 日型自动判型 kill-switch (2026-09-13 用户裁决「全部启用」——裁-14 冻结
# 解除, 执行方案 SPEC §2.4): True 时 resolve_day_mode 优先温度计自动判型
# (瓦解→ebb_divergence, 其余→daily), 无有效读数回退人工旗标再回退 daily。
# 置 False 可单行回退纯人工旗标 (可审计)。
AUTO_DAY_TYPE = True


def flag_path(cfg: IntelConfig, d: _dt.date) -> Path:
    return cfg.ebb_dir / f"day_flag_{d.strftime('%Y%m%d')}.json"


def read_day_flag(cfg: IntelConfig, d: _dt.date) -> dict[str, Any] | None | Unknown:
    """读当日旗标; 缺失/日期不符 → ``None``（确定无旗标）; 读失败/损坏 → ``Unknown``.

    exec-20260926 三态收敛: 旧实现把「读炸了」与「确实没有旗标」折叠成同一个
    ``None``。``path.exists()`` 前置守已承载「确定缺失」，故 except 分支是纯
    「读值未知」。消费点 ``is_ebb_day`` 对两种情况都走「无有效旗标」分支，
    行为不变（沿 fail-closed 保守判 daily）。
    """
    p = flag_path(cfg, d)
    if not p.exists():
        return None
    try:
        payload = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("旗标读取失败 (读值未知) %s: %s", p, e)
        return Unknown("day flag unreadable")
    if not isinstance(payload, dict) or payload.get("date") != d.isoformat():
        return None
    return payload


def is_ebb_day(cfg: IntelConfig, d: _dt.date) -> tuple[bool, dict[str, Any] | None]:
    """当日是否退潮分歧日 (旗标 day_type 严格匹配)."""
    flag = read_day_flag(cfg, d)
    if flag is None or is_unknown(flag):
        return False, None
    return flag.get("day_type") == DAY_TYPE, flag


def resolve_day_mode(cfg: IntelConfig, d: _dt.date) -> tuple[str, dict[str, Any] | None]:
    """解析当日运行日型 (标注, 不作硬闸).

    默认: 有退潮分歧日旗标 → ``ebb_divergence``; 否则 → ``daily_intraday``.
    盘中管线两种日型都跑, 产物带 day_mode 供对比分层.
    ``AUTO_DAY_TYPE`` 开启时 (2026-09-13 用户裁决「全部启用」, 默认开): 温度计自动判型优先
    (瓦解→ebb_divergence, 其余→daily), 无有效读数回退人工旗标再回退 daily
    —— 自动判型只读不写, 旗标文件不受任何影响。
    P4.6 温度计接线 (2026-08-26, 注记不改判): 返回的旗标 dict 附
    ``thermo`` 字段 (温度计 v2 读数, 未标定仅注记)。
    """
    ok, flag = is_ebb_day(cfg, d)
    mode = DAY_MODE_EBB if ok else DAY_MODE_DAILY
    out: dict[str, Any] | None = {**flag} if flag is not None else None
    if AUTO_DAY_TYPE:
        from my_trader_pkg.intel.ebb.auto_day_type import auto_day_type

        # as_of=d (IE-1): 历史重跑日按该日截温度计读数, 不被当下最新读数污染;
        # 在线消费 d=今日时与旧行为等价 (最新读数即 ≤ 今日)。
        auto = auto_day_type(cfg.thermo_dir, as_of=d)
        if auto is not None:
            mode = auto
            if out is None:
                # 自动判型无旗标时合成诚实来源载体 (不写 day_type 键, 语义仍标注)
                out = {"date": d.isoformat(), "source": "thermo_auto"}
            out["auto_day_type"] = auto
    from my_trader_pkg.intel.thermometer import thermo_annotation

    thermo = thermo_annotation(cfg, d)
    if thermo is not None:
        if out is None:
            # 无人工旗标时不合成旗标语义 (day_type 仍人工唯一来源), 只挂注记载体
            out = {"date": d.isoformat(), "source": "thermo_annotation_only"}
        out["thermo"] = thermo
    return mode, out


def write_day_flag(
    cfg: IntelConfig,
    d: _dt.date,
    *,
    source: str = "manual",
    note: str = "",
) -> Path:
    """写旗标 (幂等覆盖); 返回路径."""
    cfg.ebb_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "date": d.isoformat(),
        "day_type": DAY_TYPE,
        "source": source,
        "note": note,
        "written_at": now_cn().isoformat(),
    }
    p = flag_path(cfg, d)
    # B8-W7 (2026-08-28): 原裸 write_text 半写文件会被读侧 (read_day_flag 的
    # json.loads) 当异常炸链; tmp + os.replace 原子替换 (heartbeat.py 同款)。
    tmp = p.with_name(f"{p.name}.tmp.{os.getpid()}")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    os.replace(tmp, p)
    logger.info("退潮分歧日旗标已写: %s", p)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="退潮分歧日日型旗标")
    parser.add_argument("--set", action="store_true", help="写今日旗标")
    parser.add_argument("--check", action="store_true", help="检查指定日期旗标")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument("--source", default="manual", help="旗标来源 (默认 manual)")
    parser.add_argument("--note", default="", help="预审结论备注")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import ensure_basic_logging, _INTEL_BATCH_LOG_FORMAT

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.source_registry import business_day

    d = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    if args.set:
        write_day_flag(cfg, d, source=args.source, note=args.note)
        return 0
    ok, flag = is_ebb_day(cfg, d)
    print(
        json.dumps(
            {"date": d.isoformat(), "is_ebb_divergence": ok, "flag": flag},
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if ok else 1


__all__ = [
    "AUTO_DAY_TYPE",
    "DAY_MODE_DAILY",
    "DAY_MODE_EBB",
    "DAY_TYPE",
    "flag_path",
    "is_ebb_day",
    "main",
    "read_day_flag",
    "resolve_day_mode",
    "write_day_flag",
]


if __name__ == "__main__":
    raise SystemExit(main())
