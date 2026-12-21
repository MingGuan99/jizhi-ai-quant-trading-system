"""SQLite 数据库维护工具 — VACUUM + integrity_check.

由 本机进程 timer (hx-db-maintenance.timer) 在交易日 15:30 自动触发，
也可手动执行：python my_trader_pkg/tools/db_maintenance.py

功能：
1. PRAGMA integrity_check — 检测数据库损坏
2. VACUUM — 回收空间、整理碎片
3. ANALYZE — 更新查询优化器统计信息
4. 记录维护结果到日志
"""

import logging
from typing import Any
import os
import sys
from pathlib import Path

from my_trader_pkg.common.clock import clock

_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("db_maintenance")


def run_maintenance() -> Any:
    import sqlite3

    db_path = os.environ.get("MT_DB_PATH", str(_project_root / "data" / "huaxin.db"))
    if not os.path.exists(db_path):
        logger.error("数据库文件不存在: %s", db_path)
        return {"error": "db_not_found"}

    results = {}

    conn = sqlite3.connect(db_path)
    # 存储层横切审计 (§7.5 连接面补齐): 本工具对活库跑 integrity_check + VACUUM;
    # VACUUM 需排他锁 (SPEC §7.6 因此要求只在非交易时段计划任务跑), 原状只剩 connect
    # 隐式 5s 扛锁 → 拿不到锁即维护失败。显式对齐 §7.5/#5640 口径 30s。
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        logger.info("开始 integrity_check ...")
        cursor = conn.execute("PRAGMA integrity_check")
        check_result = cursor.fetchone()[0]
        results["integrity"] = check_result
        if check_result == "ok":
            logger.info("integrity_check: OK")
        else:
            logger.error("integrity_check 失败: %s", check_result)
            return results

        logger.info("开始 VACUUM ...")
        t0 = clock.monotonic_sec()
        conn.execute("VACUUM")
        elapsed = clock.monotonic_sec() - t0
        results["vacuum_sec"] = round(elapsed, 2)
        logger.info("VACUUM 完成 (%.2fs)", elapsed)

        logger.info("开始 ANALYZE ...")
        conn.execute("ANALYZE")
        results["analyze"] = "ok"
        logger.info("ANALYZE 完成")

        db_size_mb = os.path.getsize(db_path) / (1024 * 1024)
        results["db_size_mb"] = round(db_size_mb, 2)
        logger.info("数据库大小: %.2f MB", db_size_mb)

    finally:
        conn.close()

    return results


def main() -> Any:
    logger.info("=== 数据库维护开始 ===")
    try:
        results = run_maintenance()
        if results.get("integrity") != "ok":
            logger.critical("数据库损坏！需要从备份恢复.")
            sys.exit(2)
    except Exception as e:
        logger.exception("数据库维护失败: %s", e)
        sys.exit(1)
    logger.info("=== 数据库维护结束 ===")


if __name__ == "__main__":
    main()
