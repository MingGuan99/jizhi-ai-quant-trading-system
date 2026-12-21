"""MS board 当日 canonical 产物的原子发布辅助 (从 ms.pools 下沉).

发布顺序 (2026-11-18 复核恢复): **先切 generation pointer，pointer 提交成功后再写
canonical JSON**。canonical 只是 active envelope 的投影，永远不得领先 pointer:

- pointer 步失败或进程在其中被杀: SQLite 事务未提交，pointer 留旧代；canonical
  从未被触碰，仍是上一代原字节 (或当日首发时根本不存在)。无需回滚 canonical，
  所以旧文件即便不是合法 JSON 也原样保留，不会出现「回滚失败、新内容留在
  canonical 上」的半发布态。
- pointer 已提交、canonical 写入前被杀: pointer 是新代、canonical 仍是完整旧代。
  按 active 读的消费方 (UI ``_load_ms_scan``、store 的 board/scores/admission
  读面) 读到完整新代；直接读 canonical 的消费方读到完整旧代，并须按本调用心跳的
  ``pool_scan_output.content_sha256`` 对账 (不符即 fail-closed)，不会拼出混代。
  重跑分配新代号，pointer 与 canonical 再次一致 (幂等)。
- 不撤回已提交的 pointer: 已发布代是不可变快照 (pool_contract C1)，canonical
  写失败只以异常上浮让本批失败可见，由重跑补齐投影 (pool_write_retract_guard §0)。

旧顺序 (canonical 先写、pointer 失败再回滚) 在两步之间硬崩溃时会留下
「canonical 新代、pointer 旧代」，且当日首发无 pointer 时 UI 会回退读 canonical，
看到一个从未激活的代 (PR #10822 独立审计 R3)。

并发: 两步在同一把**跨进程**文件锁内完成 (锁选型唯一权威
``common.audit.exclusive_file_lock``，与 lt_scan 同形 ``<canonical>.json.lock``)。
进程内 RLock 挡不住「手工重跑与调度同时运行」: 两个进程交错时会出现 A 切 gN、
B 切 gN+1、B 写 canonical、A 再写 canonical 的倒挂。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock


def publish_board_artifact(
    pool_path: Path,
    artifact: dict[str, Any],
    biz_date: date,
    store: Any,
    publisher: Callable[..., Any],
    *,
    board_rows: list[dict[str, Any]],
    score_rows: list[dict[str, Any]],
) -> None:
    """先切 pointer，成功后写 canonical；任一步失败原样抛出，不撤回已提交 pointer。"""
    from my_trader_pkg.intel.store import read_admission_rows

    envelope_payload = {
        **artifact,
        "board_rows": board_rows,
        "score_rows": score_rows,
        "admission_rows": read_admission_rows(None, biz_date, "ms_scan", connection=store._conn),
    }
    with exclusive_file_lock(pool_path.with_suffix(".json.lock")):
        publisher(biz_date, envelope_path=pool_path, envelope_payload=envelope_payload)
        # pointer 已提交: 此后崩溃只会留下「canonical 旧代完整、pointer 新代」，见模块注释。
        atomic_write_json(pool_path, artifact, durable=True)
