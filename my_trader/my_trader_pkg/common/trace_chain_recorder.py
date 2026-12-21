"""运行产物侧的跨域交易链证据录制器（GAP-09 / R2-05 接线）。

背景与定位
----------
``my_trader_pkg/common/trace_chain.py`` 已实现 ``trace-chain.v2`` 的强校验，
但此前**没有任何生产调用方** —— 即审计缺口 R2-05「能力有、接线无」。
本模块是该能力的**生产出口**：把一次回测运行的进度阶段转成合规的事件序列，
并在运行结束时用 ``validate_trace_chain(strict=True)`` 自检。

与「跨进程事件总线」的边界（如实声明，不得夸大）
------------------------------------------------
本仓的生产拓扑是**单通道 MiniQMT**，回测以**独立子进程**运行，进程内没有
可区分的 signal / order / fill 独立出口。因此本模块**不是**跨进程统一五阶段
事件总线，而是「**回测运行产物**」的最小可行出口：在回测进度钩子处按序记录
五阶段事件，失败则显式标 ``blocked``，绝不静默通过。

五阶段 → 回测进度钩子的最小可行映射（真实行号见
``my_trader_pkg/adapters/_backtest_worker.py``）::

    research -> :250 / :325   (STAGE_LOADING_DATA: 解析策略 / 加载历史行情)
    signal   -> :473          (STAGE_WARMUP: 注册策略与守卫)
    order    -> :510          (STAGE_RUNNING: 运行回测引擎)
    fill     -> :531          (STAGE_AGGREGATING: 汇总权益与成交)
    nav      -> :531          (同段，独立 event_id，父为 fill)

说明：回测进程内只有 4 个真实进度钩子，signal/order/fill 无法在进程内独立
区分，故 fill 与 nav 落在同一段但使用**不同 event_id**，以保持父链严格前进
（``stage_order_invalid`` 不会触发）。

语义约定
--------
* ``stage`` 必须取自 ``REQUIRED_STAGES``；未知阶段一律 ``ValueError``
  （宁可炸在源头，也不写一条注定不合规的事件）。
* **两遍模型（并发下仍收敛到同一条合法链）**：``record()`` 只按**到达顺序**
  追加叶子，不做顺序校验；``events()`` / ``finalize()`` 读取时做两件事：
  ① **重排**为 ``REQUIRED_STAGES`` 的稳定非递减序列（同阶段保持到达顺序）；
  ② **折叠**为「每阶段恰一个」的规范事件（取该阶段最早到达者），并把重复
  次数记在 ``duplicate_count`` / ``duplicate_event_ids``。多线程任意交错录制
  因而都收敛到同一条阶段严格前进、无环、``event_id`` 唯一的链。
* 折叠是**必要**的：校验器要求 ``research`` 事件**全部**父为 ``None``，且父阶段
  必须**严格早于**子阶段 —— 两者同时成立意味着链中至多一个 ``research``，
  且同一阶段不能有两个事件（否则后一个必然 ``stage_order_invalid`` 或
  ``parent_required``）。故重复录制的语义是**幂等折叠 + 保留重复计数**。
* 严格顺序的**发布闸**仍在 ``finalize()``：若某阶段 ``s`` 到达时，到达序更早
  处**已经**出现过严格更高的阶段（``t > s``），则 ``s`` 是在链已推进到 ``t``
  之后才录的 —— 任何折叠方案都无法唯一表达该序列（折叠只保留每阶段最早到达
  者，会把 ``s`` 排到 ``t`` 之前，等于静默改写历史），判
  ``stage_order_regression:<s>`` 并 ``blocked=True``，绝不静默通过。
  *允许* 的情形：**同阶段内任意次重复**（并发交错重录同一 stage——
  如 ``research signal signal order fill fill nav``），因为它们折叠后仍可唯一
  表达，只记 ``stage_repeated`` warning。注意：绕过中间阶段（如先录 ``nav``
  再回录 ``signal``）属于倒退，必须 blocked。
* 同一 ``stage`` 重复 ``record()``：追加事件并记 ``stage_repeated:<stage>``
  warning，最终折叠到该阶段规范事件，校验仍 ``valid=True``。调用方据此可
  无脑重试（幂等）。
* ``account_id`` / ``pool_id`` 缺省为 ``""``。空值会让 strict 校验报
  ``scope_missing_account_or_pool``，从而 ``finalize()`` 判 ``blocked=True``。
  这是**刻意的 fail-closed**：不编造业务账户名（单账户回测进程本就没有真实
  账户上下文），由调用方显式提供真实范围后才可能通过。
* ``code_sha`` 必须 40 位 hex、``config_hash`` 必须 64 位 hex。**绝不伪造**
  （不 hash 回测运行时的可变配置来凑 64 位 hex —— 会产出看似成立实则虚假的
  身份）。拿不到就留空，由 ``finalize()`` 判 ``invalid_code_sha`` /
  ``invalid_config_hash`` 并标 ``blocked``。
* ``run_trace_id`` 缺省从 ``TRACE_ID`` 环境变量读取（回测 worker 由父进程
  注入 ``run_trace_id``），再缺省为空串。

线程安全
--------
回测 worker 可能在子线程写进度，故内部状态由 ``threading.Lock`` 串行化；
``record`` / ``events`` / ``finalize`` 均可并发调用。
"""

from __future__ import annotations

import re
import threading
import uuid
from typing import Any

from my_trader_pkg.common.trace_chain import (
    REQUIRED_STAGES,
    TRACE_SCHEMA_VERSION,
    validate_trace_chain,
)
from my_trader_pkg.env_utils import env_str_raw


_STAGE_INDEX: dict[str, int] = {stage: index for index, stage in enumerate(REQUIRED_STAGES)}
_GIT_SHA_RE = re.compile(r"\A[0-9a-fA-F]{40}\Z")
_CONFIG_HASH_RE = re.compile(r"\A[0-9a-fA-F]{64}\Z")

#: 阶段顺序倒退：重排后仍存在「晚阶段先到」——正常按序录制绝不会发生。
STAGE_ORDER_REGRESSION = "stage_order_regression"
#: 阶段名不在 ``REQUIRED_STAGES`` 内。
UNKNOWN_STAGE = "unknown_stage"


class TraceChainRecorder:
    """把一次运行的过程转成合规 ``trace-chain.v2`` 事件序列。

    典型用法::

        recorder = TraceChainRecorder(
            account_id=job.get("account_id", ""),
            pool_id=job.get("pool_id", ""),
            code_sha=job.get("code_sha", ""),
            config_hash=job.get("config_hash", ""),
        )
        recorder.record("research", memo="解析策略与标的")   # -> "research-1-<uuid>"
        ...
        verdict = recorder.finalize()                       # 严格模式自检
        result["trace_chain"] = verdict

    Attributes:
        run_trace_id: 本条链的关联标识；同链内所有事件共享。
    """

    def __init__(
        self,
        *,
        account_id: str = "",
        pool_id: str = "",
        code_sha: str = "",
        config_hash: str = "",
        trace_id: str = "",
    ) -> None:
        """构造录制器。

        Args:
            account_id: 账户范围；缺省 ``""``（缺省会导致 strict 校验 fail-closed）。
            pool_id: 股票池范围；缺省 ``""``（同上）。
            code_sha: 40 位 hex 代码版本；缺省 ``""``（不伪造）。
            config_hash: 64 位 hex 配置摘要；缺省 ``""``（不伪造）。
            trace_id: 关联标识；缺省回落 ``TRACE_ID`` 环境变量，再回落 ``""``。
        """
        self._lock = threading.Lock()
        self._account_id = "" if account_id is None else str(account_id)
        self._pool_id = "" if pool_id is None else str(pool_id)
        self._code_sha = "" if code_sha is None else str(code_sha)
        self._config_hash = "" if config_hash is None else str(config_hash)
        resolved_trace_id = "" if trace_id is None else str(trace_id)
        if not resolved_trace_id:
            # 关联标识是父进程注入的**进程级环境上下文**（非业务配置）,
            # 读取走 env_utils 权威入口的直读形态（authority_sources.md
            # 「环境变量访问权威入口」）—— 业务流程禁止裸读 os.environ。
            resolved_trace_id = env_str_raw("TRACE_ID")
        self.run_trace_id = resolved_trace_id
        self._events: list[dict[str, Any]] = []
        self._warnings: list[str] = []

    # ------------------------------------------------------------------ #
    # 录制
    # ------------------------------------------------------------------ #
    def record(self, stage: str, *, memo: str = "") -> str:
        """追加一个阶段事件，返回其 ``event_id``。

        事件按**到达顺序**追加为叶子；阶段顺序的规范化与父链重连发生在
        ``finalize()``（见模块 docstring 的「两遍模型」）。因此多线程并发
        （即使含子线程乱序写进度）也不会破坏父链单调性。

        同一阶段可重复调用：追加为新事件，重排后相邻同类按到达顺序摆放，
        父链仍严格前进。

        Args:
            stage: 阶段名，必须属于 ``REQUIRED_STAGES``。
            memo: 人可读备注，落 ``memo`` 字段。

        Returns:
            新建事件的 ``event_id``（形如 ``"order-3-<hex>"``）。

        Raises:
            ValueError: ``stage`` 不在 ``REQUIRED_STAGES`` 内。
        """
        stage_key = str(stage).strip()
        if stage_key not in _STAGE_INDEX:
            raise ValueError(f"{UNKNOWN_STAGE}:{stage_key!r}")
        with self._lock:
            if any(str(event.get("stage")) == stage_key for event in self._events):
                # 重复录制: 记 warning, 最终折叠到该阶段规范事件 (见 docstring)。
                self._warnings.append(f"stage_repeated:{stage_key}")
            event_id = f"{stage_key}-{len(self._events) + 1}-{uuid.uuid4().hex[:12]}"
            self._events.append(
                {
                    # 到达序号（1 起）—— 同阶段排序的稳定 tie-breaker。
                    "arrival_seq": len(self._events) + 1,
                    "event_id": event_id,
                    "stage": stage_key,
                    "run_trace_id": self.run_trace_id,
                    "parent_event_id": None,
                    "schema_version": TRACE_SCHEMA_VERSION,
                    "account_id": self._account_id,
                    "pool_id": self._pool_id,
                    "code_sha": self._code_sha,
                    "config_hash": self._config_hash,
                    "memo": str(memo),
                }
            )
            return event_id

    @staticmethod
    def _reorder(raw_events: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[str]]:
        """把到达顺序事件重排为 ``REQUIRED_STAGES`` 稳定非递减序列。

        Args:
            raw_events: 按到达顺序排列的原始事件（含 ``arrival_seq``）。

        Returns:
            ``(events, errors)`` —— 按阶段非递减（同阶段按到达序）重排后的
            事件列表；以及阶段倒退诊断（``stage_order_regression:<stage>``）。
            父链重连由 ``_collapse_to_canonical`` 在折叠后完成。

        See Also:
            ``_collapse_to_canonical`` —— 折叠为「每阶段恰一个」的规范链并
            重连父指针（``research`` 根 + 严格前进）。
        """
        errors: list[str] = []
        # 真倒退判定（「跳过已录高阶段后再回退」）：若某阶段 ``s`` 到达时，
        # 到达序更早的位置**已经**出现过严格更高的阶段 ``t > s``，则 ``s`` 是
        # 在链已推进到 ``t`` 之后才录的 —— 这是任何折叠方案都无法唯一表达的
        # 序列（折叠只保留每阶段最早到达者，会把 ``s`` 排到 ``t`` 之前，等于
        # 静默改写历史）-> 记 ``stage_order_regression`` 并 ``blocked``。
        #
        # 允许的情形（不报倒退）: 同阶段内任意次重复（并发交错重录同一 stage）。
        # 不允许: 绕过中间阶段后再回录（如 nav 之后回录 signal）—— 折叠会把
        # signal 排到 nav 之前，等于静默改写录制历史，必须 blocked。
        # 关键：``max_index_seen`` 必须取**到达至今的全局最大阶段索引**（含
        # 本轮之前已出现过的），否则「nav 之后回录 signal」会被误判成
        # 「signal 先于 nav 补录」。因此每轮用 max 更新，不要只在前进时更新。
        seen_higher_before: set[str] = set()
        max_index_seen = -1
        for event in sorted(raw_events, key=lambda item: int(item.get("arrival_seq") or 0)):
            index = _STAGE_INDEX.get(str(event.get("stage")), -1)
            if index < 0:
                continue
            if index < max_index_seen:
                # 此前已有严格更高阶段到达 -> 本阶段是倒退（回录）
                seen_higher_before.add(str(event.get("stage")))
            max_index_seen = max(max_index_seen, index)
        for stage in sorted(seen_higher_before, key=lambda name: _STAGE_INDEX[name]):
            errors.append(f"{STAGE_ORDER_REGRESSION}:{stage}")
        ordered = sorted(
            raw_events,
            key=lambda event: (
                _STAGE_INDEX.get(str(event.get("stage")), len(REQUIRED_STAGES)),
                int(event.get("arrival_seq") or 0),
            ),
        )
        return ordered, errors

    @staticmethod
    def _collapse_to_canonical(
        ordered: list[dict[str, Any]],
        errors: list[str],
    ) -> list[dict[str, Any]]:
        """把重排后的事件序列折叠为「每阶段恰一个」的规范链。

        折叠是**必要**的而非优化 —— ``validate_trace_chain(strict=True)`` 有两条
        硬约束，任何「保留重复事件」的方案都会撞上其一:

        * ``research_root_parent_must_be_null``：要求 ``stage == "research"``
          的事件**全部**父为 ``None``;
        * 父阶段必须**严格早于**子阶段（否则 ``stage_order_invalid``）。

        二者同时成立 -> 链中至多一个 ``research``；而同一阶段的两个事件若都
        保留，后一个必然要么父指同阶段（``stage_order_invalid``）要么父为
        ``None``（非 research 时触发 ``parent_required``）。因此「同一 stage
        重复 record」的正确语义是**幂等折叠到该阶段的规范事件**，并把重复次数
        记在 ``duplicate_count`` / ``duplicate_event_ids`` 上（证据保留，不丢信息）。

        折叠后每个阶段取**最早到达**（``arrival_seq`` 最小）的那个事件，因此
        ``event_id`` 天然唯一、无环、阶段严格前进，必定 ``valid=True``。
        正常按序不重复录制时，本函数是恒等变换。

        Args:
            ordered: 已重排（阶段非递减）的事件列表。
            errors: 就地追加诊断（当前仅保留形参以便扩展）。

        Returns:
            每阶段恰一个事件的规范链（保持阶段顺序）。
        """
        del errors  # 预留：折叠本身不产生新错误，顺序问题在 _reorder 报出。
        duplicate_counts: dict[str, int] = {}
        duplicate_ids: dict[str, list[str]] = {}
        for event in ordered:
            stage = str(event.get("stage"))
            duplicate_counts[stage] = duplicate_counts.get(stage, 0) + 1
            if duplicate_counts[stage] > 1:
                duplicate_ids.setdefault(stage, []).append(str(event["event_id"]))
        canonical: list[dict[str, Any]] = []
        first_by_stage: set[str] = set()
        for event in ordered:
            stage = str(event.get("stage"))
            if stage in first_by_stage:
                continue
            first_by_stage.add(stage)
            kept = {key: value for key, value in event.items() if key != "arrival_seq"}
            kept["duplicate_count"] = duplicate_counts.get(stage, 1)
            kept["duplicate_event_ids"] = duplicate_ids.get(stage, [])
            canonical.append(kept)
        # 重连父链: 首个 research 为根, 其余父为前一事件 (阶段严格前进)
        previous_id: str | None = None
        for event in canonical:
            event["parent_event_id"] = previous_id
            previous_id = str(event["event_id"])
        return canonical

    # ------------------------------------------------------------------ #
    # 读取
    # ------------------------------------------------------------------ #
    def events(self) -> list[dict[str, Any]]:
        """返回**规范化后的规范链**（每阶段恰一个事件、父链已重连）的浅拷贝。

        规范化在读取时进行，不修改内部到达顺序缓冲 —— 因此可安全并发调用。
        同阶段被多次 ``record()`` 时折叠为该阶段的规范事件，重复次数落在
        ``duplicate_count`` / ``duplicate_event_ids``。
        """
        with self._lock:
            raw = [dict(event) for event in self._events]
            warnings = list(self._warnings)
        ordered, order_errors = self._reorder(raw)
        return self._collapse_to_canonical(ordered, order_errors)

    def warnings(self) -> list[str]:
        """返回录制期间的告警（如 ``stage_repeated:nav``）。"""
        with self._lock:
            return list(self._warnings)

    def event_count(self) -> int:
        """已录制事件数。"""
        with self._lock:
            return len(self._events)

    # ------------------------------------------------------------------ #
    # 终检
    # ------------------------------------------------------------------ #
    def finalize(self, *, strict: bool = True) -> dict[str, Any]:
        """严格校验并给出放行判据。

        ``blocked`` 当且仅当校验不通过（``valid=False``）；**校验失败绝不返回
        ``valid=True``**，避免错误被静默吞掉。

        Args:
            strict: 是否走 ``trace-chain.v2`` 生产放行闸（默认 ``True``，
                不应改为 ``False`` 作为发布放行判据）。

        Returns:
            ``{"schema_version", "event_count", "run_trace_id", "stages",
            "errors", "valid", "blocked", "warnings", "events", "block_reason"}``。
        """
        with self._lock:
            raw = [dict(event) for event in self._events]
            warnings = list(self._warnings)
        ordered, order_errors = self._reorder(raw)
        snapshot = self._collapse_to_canonical(ordered, order_errors)
        verdict = validate_trace_chain(snapshot, strict=strict)
        errors = [*order_errors, *(verdict.get("errors") or [])]
        blocked = len(errors) > 0
        # 空链补一条显式原因（校验器对空输入只给 event_count_zero，
        # 产物侧补 unrecorded_stages 让「漏录了哪些阶段」一眼可见）。
        if not snapshot:
            errors = sorted(set([*errors, "trace_chain_not_recorded"]))
        else:
            recorded = {str(event.get("stage")) for event in snapshot}
            missing = [stage for stage in REQUIRED_STAGES if stage not in recorded]
            if missing:
                errors = sorted(set([*errors, "unrecorded_stages:" + ",".join(missing)]))
        return {
            "schema_version": str(verdict.get("schema_version") or TRACE_SCHEMA_VERSION),
            "event_count": int(verdict.get("event_count") or 0),
            "run_trace_id": verdict.get("run_trace_id"),
            "stages": list(verdict.get("stages") or []),
            "errors": errors,
            "valid": not blocked,
            "blocked": blocked,
            "block_reason": errors[0] if errors else "",
            "warnings": warnings,
            "events": snapshot,
        }

    # ------------------------------------------------------------------ #
    # 派生
    # ------------------------------------------------------------------ #
    def isolation_records(self) -> list[dict[str, Any]]:
        """把本链的 ``(account_id, pool_id)`` 范围转成隔离校验输入。

        单条链只有一组账户/池范围，故每条已录事件产出一条记录（``strategy_id``
        / ``instrument_id`` 由同一 ``event_id`` 派生，保证同一链内四元键唯一）。
        未提供范围时返回空列表 —— 交给 ``validate_account_pool_isolation``
        fail-closed（``isolated=False`` + ``NO_RECORDS``）。
        """
        snapshot = self.events()
        if not self._account_id.strip() or not self._pool_id.strip():
            return []
        return [
            {
                "account_id": self._account_id,
                "pool_id": self._pool_id,
                "strategy_id": str(event.get("stage") or ""),
                "instrument_id": str(event.get("event_id") or ""),
            }
            for event in snapshot
        ]


__all__ = [
    "TraceChainRecorder",
    "STAGE_ORDER_REGRESSION",
    "UNKNOWN_STAGE",
]
