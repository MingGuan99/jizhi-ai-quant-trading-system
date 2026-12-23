"""一致性度量周批 CLI (Agent SPEC §13 L2, A3) — 周五盘后独立任务入口.

与 batch 任务同款三件套: 短命进程 + 心跳 + 退出码 0/1/2。
用法: python scripts/run_consistency_batch.py [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import sys
from pathlib import Path


_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir  # noqa: E402

logger = logging.getLogger("consistency_batch")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(levelname)s %(name)s %(message)s", datefmt=None
    )
    try:
        from my_trader_pkg.env_utils import load_dotenv

        load_dotenv(_ROOT / ".env")
    except Exception:
        logger.debug("load_dotenv 失败 (忽略)", exc_info=True)
    from my_trader_pkg.common.tz_utils import cn_trading_day
    from my_trader_pkg.intel.config import IntelConfig

    today = _dt.datetime.strptime(args.date, "%Y%m%d").date() if args.date else cn_trading_day()
    cfg = IntelConfig.from_env()
    try:
        from my_trader_pkg.intel.consistency_batch import run_consistency_batch

        result = run_consistency_batch(cfg, today)
        from my_trader_pkg.intel.agent_ledger import record

        record(
            cfg.db_path,
            role="R5",
            engine="intel.llm-batch",
            task="consistency_batch",
            model_tier="flash",
            status="ok",
            n_outputs=result["ready_groups"],
            artifacts=[result["path"]],
            evidence_ids=[],
            gate=f"ready_groups={result['ready_groups']}",
            biz_date=today.isoformat(),
        )
    except Exception:
        import traceback

        log_dir = runtime_log_dir(root=_ROOT)
        log_dir.mkdir(parents=True, exist_ok=True)
        with (log_dir / "consistency_batch_error.log").open("a", encoding="utf-8") as f:
            f.write(f"--- {_project_now_cn().isoformat()} ---\n")
            f.write(traceback.format_exc())
        return 2
    hb_dir = cfg.heartbeat_dir
    hb_dir.mkdir(parents=True, exist_ok=True)
    (hb_dir / "consistency.json").write_text(
        json.dumps(
            {
                "ts": _project_now_cn().isoformat(),
                "date": today.isoformat(),
                "ready_groups": result["ready_groups"],
            },
            ensure_ascii=False,
            allow_nan=False,
        ),
        encoding="utf-8",
    )
    logger.info("一致性周批: ready_groups=%s", result["ready_groups"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
