"""互动易全量批（irm_full）逐文档阶段的时间预算、进度日志与心跳推进。

背景（2026-12-01/03/04 连续三日现场）：批在抓取完成、embedding 模型加载之后
进入逐文档循环，旧实现在这一段**零日志、零心跳**，也没有任何时间上限 ——
近邻检索退化（见 ``intel/cluster_index.py``）时进程以约 1.5 核空转 6 小时以上，
心跳停在抓取末尾的「105/105 批」，日志停在模型加载，直到人工收尸；
期间挡住安装、长期占用 CPU。

本模块补三件事：

1. **批级时间预算**：文档阶段可用时长 = min(文档阶段上限, 批级总预算 − 抓取已用)。
   复用盘后批既有的 ``DocProcessingBudget``（一篇要么完整处理、要么不碰）。
   用尽即停止：剩余文档本批不入库（原始归档已保存），批按「降级完成」收尾
   （``ok=True, degraded=True`` ⇒ 退出码 1），并在 stats 写已处理 / 剩余条数与
   原因码 —— 不当成功，也不静默。
   退出码去向：irm_full 由计划任务直接拉起、不经 ``project_task_runner``，#11650 的
   completed+degraded 账本档对它不生效；且它不在任务健康哨兵的「降级完成」放行集
   ⇒ rc=1 由哨兵 ``exit_code_defect`` 按退出码通道告警，并作为 A 类任务自动重跑。
   重跑会续补剩余文档（2026-12-05 裁决：修复后算法够快，保留自动重跑）。

   **续补保证依赖「全窗重抓」**：``fetchers_c3.fetch_irm_full`` 每次以固定起点
   （2000-01-01）全窗口拉取，未入库的文档下一批（或重跑）会再次出现，按 doc_id
   幂等跳过已入库的、补入剩余的。若抓取改成按水位增量拉取，必须同步改造补漏机制
   （例如持久化未处理 doc_id 或回退水位），否则预算截断的文档将永久丢失。
2. **进度日志**：每 N 篇或每 M 秒一行，写明已处理、新入库、入簇与已用时长。
3. **心跳推进**：同一节奏覆盖写进行中心跳（ok=True 的进行中态，终态仍由批尾覆盖），
   让「慢」与「卡死」可由心跳是否推进区分。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

logger = logging.getLogger("intel.run_batch")

#: 批级总预算（秒，从批开始计，含抓取）。须明显低于任务健康哨兵对本任务的
#: 挂死线（``task_health_sentinel._HANG_MAX_RUN_MIN`` 中 irm_full = 480 分钟），
#: 让批自己先降级收尾并留下可归因的原因码，而不是被收尸。
IRM_FULL_BATCH_BUDGET_S = 6 * 60 * 60

#: 文档阶段自身上限（秒）。修复后实测量级：日均 1.5–2 万篇新文档，
#: 单篇聚簇（embedding + 矩阵近邻 + 写库）为几十毫秒级，十几分钟可完成；
#: 一小时上限只作安全阀，触发即说明又出现了量级退化。
IRM_FULL_DOC_BUDGET_S = 60 * 60

#: 进度节奏：每处理这么多篇，或距上次报告超过这么多秒，报告一次（取先到者）。
IRM_FULL_DOC_PROGRESS_EVERY = 500
IRM_FULL_DOC_PROGRESS_EVERY_S = 60.0

#: 预算用尽的原因码（stats["degraded_reason"] 与批 message 同词）。
REASON_DOC_BUDGET_EXHAUSTED = "irm_full_doc_budget_exhausted"

#: 进度计时时钟（单调钟；模块级名供测试注入假时钟）。
_progress_clock: Callable[[], float] = time.monotonic


def doc_stage_limit_s(elapsed_s: float) -> float:
    """文档阶段可用时长：文档阶段上限与批级剩余预算取小，不为负。"""
    return max(0.0, min(float(IRM_FULL_DOC_BUDGET_S), IRM_FULL_BATCH_BUDGET_S - elapsed_s))


class DocStageProgress:
    """逐文档阶段的进度报告器：按篇数或时长节奏写日志并推进心跳。"""

    def __init__(
        self,
        total: int,
        beat: Callable[[str], None],
        *,
        every: int | None = None,
        every_s: float | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.total = total
        self._beat = beat
        self._every = max(1, int(IRM_FULL_DOC_PROGRESS_EVERY if every is None else every))
        self._every_s = float(IRM_FULL_DOC_PROGRESS_EVERY_S if every_s is None else every_s)
        self._clock = clock if clock is not None else _progress_clock
        self._started = self._clock()
        self._last = self._started
        self.reports = 0

    def tick(self, done: int, stats: dict[str, Any]) -> None:
        """已完成 ``done`` 篇后调用；到点才报告。"""
        now = self._clock()
        if done % self._every and done != self.total and now - self._last < self._every_s:
            return
        self._last = now
        self.reports += 1
        message = (
            f"irm_full 文档处理中: {done}/{self.total} 篇 "
            f"(新入库 {stats.get('docs_new', 0)}, 入簇 {stats.get('clustered', 0)}, "
            f"已用 {now - self._started:.0f}s)"
        )
        logger.info("%s", message)
        try:
            self._beat(message)
        except Exception as exc:  # 心跳写失败不反噬文档处理（旁路），但留痕
            logger.warning("irm_full 文档阶段进度心跳写入失败: %s", exc)


def budget_degraded_note(receipt: dict[str, Any]) -> str:
    """预算用尽时并入批 message 的可读说明（含原因码与条数）。"""
    source = (receipt.get("sources") or {}).get("irm_full") or {}
    return (
        f"逐文档处理超预算降级收尾 (reason={REASON_DOC_BUDGET_EXHAUSTED}, "
        f"预算 {receipt.get('budget_s', 0):.0f}s, 已用 {receipt.get('spent_s', 0)}s, "
        f"已处理 {source.get('processed', 0)} 篇, "
        f"{source.get('remaining', 0)} 篇本批未入库、留待下一批)"
    )


__all__ = [
    "IRM_FULL_BATCH_BUDGET_S",
    "IRM_FULL_DOC_BUDGET_S",
    "IRM_FULL_DOC_PROGRESS_EVERY",
    "IRM_FULL_DOC_PROGRESS_EVERY_S",
    "REASON_DOC_BUDGET_EXHAUSTED",
    "DocStageProgress",
    "budget_degraded_note",
    "doc_stage_limit_s",
]
