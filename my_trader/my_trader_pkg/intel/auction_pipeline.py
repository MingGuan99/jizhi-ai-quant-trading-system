"""竞价后池链的单一运行包装器。

计划任务登记的是一条不可拆分的 pipeline。这里复用各阶段已有的 CLI
``main``，只负责保留原 BAT 的顺序和失败传播，不复制任何业务算法。
"""

from __future__ import annotations

import argparse
import logging

logger = logging.getLogger(__name__)


def _stage_args(date_text: str) -> list[str]:
    return ["--date", date_text] if date_text else []


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser(description="竞价后中级池→高级池→细分池→D1→D1.5 单链")
    parser.add_argument("--date", default="", help="YYYYMMDD（缺省由各阶段按既有口径取今日）")
    args = parser.parse_args(argv)

    from my_trader_pkg.intel import auction_rank, decision, high_pool, horizon_pools, momentum_entry

    stages = (
        ("auction_rank", auction_rank.main),
        ("high_pool", high_pool.main),
        ("horizon_pools", horizon_pools.main),
        ("decision", decision.main),
        ("momentum_entry", momentum_entry.main),
    )
    stage_argv = _stage_args(args.date)
    for name, stage in stages:
        exit_code = stage(stage_argv)
        if exit_code != 0:
            logger.error("竞价管线阶段失败：%s rc=%s；后续阶段不再执行", name, exit_code)
            return int(exit_code)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
