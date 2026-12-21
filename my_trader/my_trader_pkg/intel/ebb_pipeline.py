"""ebb 盘中管线的单一运行包装器。

复用原 ``intel_ebb_pipeline.bat`` 的四段顺序及 D2「失败不阻断」政策；
包装器本身不承载池算法，也不保留旧入口兼容分支。

20261004 双编排一步收敛 (B05-C02): bat 改单入口调本模块后, D2 状态对
(``d2_confirm_status.log`` 的 D2-START/D2-EXIT 行, 2026-09-13 零落盘根因
审计的「三种结局可辨」观测) 随编排一并由本模块承载 —— 落点经
``runtime_paths.log_dir`` 权威 (客户态与 bat 头注入的 ``MT_WEB_LOG_DIR`` 同源)。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
from pathlib import Path

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn

logger = logging.getLogger(__name__)

_D2_STATUS_LOG = "d2_confirm_status.log"


def _append_d2_status(text: str) -> None:
    """D2 状态对单行追加落盘 (bat 侧 ``echo ... 1>>`` 的模块侧等价物)。

    三种结局可辨 (2026-09-13 零落盘根因审计): 无 START 行 = 管线未跑到 D2 段;
    有 START 无 EXIT = 进程在 D2 段中途死; START + EXIT rc = 完整运行 (rc 辨
    成败)。写失败只告警不阻断 —— 状态对是观测面, 与 bat 侧 echo 同为
    best-effort, 不得反噬管线本身。
    """
    log_path = runtime_log_dir(root=Path(__file__).resolve().parents[2]) / _D2_STATUS_LOG
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        stamp = _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(timespec="seconds")
        with log_path.open("a", encoding="utf-8") as f:
            f.write(f"{text} {stamp}\n")
    except OSError:
        logger.warning("D2 状态对写入失败: %s", log_path, exc_info=True)


def _stage_args(date_text: str) -> list[str]:
    return ["--date", date_text] if date_text else []


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser(description="ebb 初级池→D2→快速过滤→对比单链")
    parser.add_argument("--date", default="", help="YYYYMMDD（缺省由各阶段按既有口径取今日）")
    args = parser.parse_args(argv)

    from my_trader_pkg.intel import d2_confirm
    from my_trader_pkg.intel.ebb import compare, quick_filter, rank_scan

    stage_argv = _stage_args(args.date)
    if rank_scan.main(stage_argv) != 0:
        logger.error("ebb 管线阶段失败：rank_scan；后续阶段不再执行")
        return 1
    _append_d2_status("D2-START")
    d2_exit = d2_confirm.main(stage_argv)
    _append_d2_status(f"D2-EXIT {int(d2_exit)}")
    if d2_exit == d2_confirm.D2_RETRYABLE_EXIT:
        logger.warning("ebb 管线 D2 输入不足，可重试，继续后续阶段")
    elif d2_exit != 0:
        logger.warning("ebb 管线 D2 阶段失败，按既有 BAT 合同继续：rc=%s", d2_exit)
    for name, stage in (("quick_filter", quick_filter.main), ("compare", compare.main)):
        exit_code = stage(stage_argv)
        if exit_code != 0:
            logger.error("ebb 管线阶段失败：%s rc=%s；后续阶段不再执行", name, exit_code)
            return int(exit_code)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
