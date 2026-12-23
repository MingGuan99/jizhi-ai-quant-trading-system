"""可投域缺失日快照的显式恢复入口：只补缺口，不写常规心跳、不发布题材源。

用法::

    python -m scripts.recover_universe_day --biz-date 20261116
        --daily-market-input <reference.json> --daily-market-sha256 <sha256>

    # 开发态按当前湖仓水位绑定固定日线引用（源数据日 = 目标的上一交易日）
    python -m scripts.recover_universe_day --biz-date 20261116
        --lakehouse-state-dir <绝对湖仓目录>

正常路径（run_batch --batch universe）只写 next_trading_day(today)：D 批漏跑后
D+1 快照没有生成者。本入口按显式 biz_date 调用 run_universe(recovery_biz_date=...)，
源数据日固定为目标日的上一交易日，源数据日与正常批的 PIT 口径一致；目标已有
快照则拒绝覆盖。恢复不写 universe 常规心跳，也不触发 run_batch 的 theme-source
发布，避免把补缺口冒充成「运行日 universe 批已跑」。
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from my_trader_pkg.common.runtime_paths import assert_code_root_matches_runtime_env
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.lakehouse_market import (
    daily_market_inputs,
    daily_market_reference_from_state,
)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.universe import run_universe
from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day


def _biz_date(value: str) -> dt.date:
    try:
        return dt.datetime.strptime(value, "%Y%m%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"业务日须 YYYYMMDD: {value}") from exc


def _market_adapter(args: argparse.Namespace, source_day: dt.date) -> Any:
    """按源数据日重绑固定日线输入；恢复必须显式给出引用或开发态湖仓水位。"""
    if args.daily_market_input or args.daily_market_sha256:
        if not (args.daily_market_input and args.daily_market_sha256):
            raise ValueError("--daily-market-input 与 --daily-market-sha256 必须成对提供")
        return daily_market_inputs(
            args.daily_market_input, args.daily_market_sha256, today=source_day
        )
    state_dir = args.lakehouse_state_dir
    if not state_dir and os.environ.get("MT_ENV", "").strip() == "dev":
        state_dir = os.environ.get("MT_LAKEHOUSE_DAILY_STATE_DIR", "").strip()
    if not state_dir:
        raise ValueError(
            "恢复必须显式提供成对的 --daily-market-input/--daily-market-sha256, "
            "或 --lakehouse-state-dir (dev 态可用 MT_LAKEHOUSE_DAILY_STATE_DIR)"
        )
    path, sha256 = daily_market_reference_from_state(state_dir)
    return daily_market_inputs(path, sha256, today=source_day)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--biz-date", required=True, type=_biz_date, help="待补快照归属交易日 YYYYMMDD"
    )
    parser.add_argument(
        "--data-dir", default="", help="覆盖 intel 数据目录 (默认 MT_INTEL_DATA_DIR)"
    )
    parser.add_argument(
        "--daily-market-input", default="", help="固定日线输入引用 JSON (与 sha256 成对)"
    )
    parser.add_argument("--daily-market-sha256", default="", help="固定日线输入引用文件 SHA256")
    parser.add_argument(
        "--lakehouse-state-dir", default="", help="开发态湖仓状态目录 (读当前水位引用)"
    )
    args = parser.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, OSError) as exc:
            logging.getLogger(__name__).debug("stdout 重绑 UTF-8 失败: %s", exc)
    biz_date: dt.date = args.biz_date
    try:
        assert_code_root_matches_runtime_env()
        if not is_trading_day_strict(biz_date):
            raise ValueError(f"目标 {biz_date} 不是确认交易日")
        if biz_date > business_day(now=now_cn()):
            raise ValueError(f"目标 {biz_date} 晚于运行日，禁止恢复未来快照")
        source_day = previous_trading_day(biz_date)
        market = _market_adapter(args, source_day)
        cfg = (
            IntelConfig(data_dir=Path(args.data_dir), clustering_enabled=False)
            if args.data_dir
            else IntelConfig.from_env()
        )
        result: dict[str, Any] = run_universe(cfg, recovery_biz_date=biz_date, xtdata=market)
        evidence = getattr(market, "evidence", None)
        if evidence is not None:
            stats = result.setdefault("stats", {})
            if isinstance(stats, dict):
                stats["daily_market_input"] = evidence
    except (ImportError, OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
        result = {
            "batch": "universe",
            "ok": False,
            "blocked": True,
            "preserve_previous": True,
            "message": str(exc),
            "stats": {},
        }
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, default=str))
    return 0 if result.get("ok") else 2


if __name__ == "__main__":
    raise SystemExit(main())
