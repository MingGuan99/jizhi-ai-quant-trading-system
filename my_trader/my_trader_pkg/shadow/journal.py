"""Shadow Journal — 影子模型对照记录的 append-only 写入器 (Phase 4 S4.1).

每次 ``ShadowRunner.predict`` 都产出一条 :class:`ShadowRecord`:

::

    {
        "ts": "2026-05-15T12:34:56.789+00:00",
        "request_id": "req-...uuid",
        "model_id": "alpha_lgbm",
        "champion_version_id": "alpha_lgbm__v3",
        "champion_pred": [0.42, -0.13, ...],     # 序列化为 list[float]
        "champion_latency_us": 1234,
        "shadows": [
            {
                "version_id": "alpha_lgbm__v4",
                "pred": [...],
                "latency_us": 1500,
                "error": null,
                "timed_out": false,
                "agreement": 0.92                  # sign / class agreement
            },
            ...
        ],
        "feature_meta": {"row_count": 100, "feature_count": 24},
        "tag": "auto"                              # 调用方自定义
    }

写入路径
========
- 默认: ``logs/shadow_predictions.jsonl``
- ``MT_SHADOW_LOG_DIR`` / ``MT_SHADOW_LOG_NAME`` 可覆盖目录 / 文件名
- ``MT_SHADOW_LOG_MAX_BYTES`` (默认 50MB) / ``MT_SHADOW_LOG_BACKUP`` (默认 30)
  控制轮转, 复用 ``common.audit.AuditWriter`` 的文件锁与轮转清理。
  **落盘为无签名 JSONL** (MS-C-10, 2026-09-14 宣称勘误: ``write_jsonl`` 不带
  HMAC 签名 —— 防篡改签名接线登记 T-OBSERVE, 待 ``MT_AUDIT_HMAC_KEY`` 语义裁决)

红线
====
- 写盘失败 **绝不抛** — 记 ``logger.exception`` 后继续 (`R1` 不能拖垮主流程)
- ``record.pred`` 任意 numpy/pandas 对象先 ``_pred_to_list`` 摊平再写, 避免
  下游解析失败 (审计文件要可机器读)
"""

from __future__ import annotations

import logging
import threading
import uuid
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.journal_support import (
    get_jsonl_writer,
    iter_jsonl_records,
    reset_jsonl_writer,
    resolve_log_dir,
)
from my_trader_pkg.env_utils import env_int, env_str

logger = logging.getLogger("hx.shadow.journal")


# ──────────────────────────────────────────────────────────────────────────────
# Records
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ShadowVersionRecord:
    """单个影子版本的对照结果."""

    version_id: str
    pred: list[Any] = field(default_factory=list)
    latency_us: int = 0
    error: str | None = None
    timed_out: bool = False
    agreement: float | None = None
    """与冠军预测的一致率, 由 :class:`ShadowRunner` 计算.

    回归任务: pearson-like 简化 (sign 一致率), 分类任务: argmax 一致率.
    None 表示 runner 未计算 (e.g. 影子报错时)."""

    truncated: bool = False
    """C4-F7 (2026-09-30): ``pred`` 是否被 :func:`pred_to_list_ex` 截断
    (超 ``max_items=4096`` 加 sentinel). 截断不改变 agreement 计算 (仍按截断后
    序列, 深修已登记), 只做留痕 —— 下游报告可据此识别被截断的对照."""


@dataclass(slots=True)
class ShadowRecord:
    """一次影子对照的完整记录."""

    ts: str
    """ISO UTC ms 精度时间戳."""

    request_id: str
    """单次推理的唯一标识, 调用方可用此 id 串联日志与下单决策."""

    model_id: str
    """业务模型 ID (跨版本统一), 与 ``ModelRegistry.model_id`` 对齐."""

    champion_version_id: str
    """冠军版本 ID."""

    champion_pred: list[Any]
    """冠军预测结果, 已摊平为 list."""

    champion_latency_us: int

    shadows: list[ShadowVersionRecord] = field(default_factory=list)

    feature_meta: dict[str, Any] = field(default_factory=dict)
    """e.g. ``{"row_count": 100, "feature_count": 24}``. 不存原始特征 (大且敏感)."""

    tag: str = ""
    """调用方自定义标签, 用于报告维度切分 (e.g. ``"intraday"`` / ``"eod"``)."""

    champion_pred_truncated: bool = False
    """C4-F7 (2026-09-30): ``champion_pred`` 是否被 :func:`pred_to_list_ex` 截断
    (超 4096 项加 sentinel)。仅留痕, 不改变下游计算口径。"""

    def to_dict(self) -> dict[str, Any]:
        """转 dict, 内嵌 ``shadows`` 也逐项摊平."""
        d = asdict(self)
        return d


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────


def pred_to_list_ex(pred: Any, *, max_items: int = 4096) -> tuple[list[Any], bool]:
    """摊平并返回 ``(list, truncated)`` —— C4-F7 (2026-09-30) 截断显式留痕版.

    语义与 :func:`pred_to_list` 完全一致 (超出 ``max_items`` 截断并加 sentinel
    ``"...truncated..."`` 末尾), 额外返回截断是否发生的布尔值, 供调用方在
    :class:`ShadowVersionRecord` / :class:`ShadowRecord` 上打 ``truncated`` 标志。
    """
    if pred is None:
        return [], False
    # numpy / pandas
    if hasattr(pred, "tolist"):
        try:
            out = pred.tolist()
        except Exception:
            out = list(pred)
    elif isinstance(pred, (list, tuple)):
        out = list(pred)
    else:
        # 标量
        try:
            out = [float(pred)]
        except (TypeError, ValueError):
            out = [str(pred)]
    if not isinstance(out, list):
        out = [out]
    truncated = len(out) > max_items
    if truncated:
        out = out[:max_items] + ["...truncated..."]

    # 内部 numpy 标量也得 cast (json.dumps 不接受 np.float64 in some setups)
    def _coerce(v: Any) -> Any:
        if isinstance(v, (int, float, str, bool)) or v is None:
            return v
        if hasattr(v, "item"):  # numpy scalar
            try:
                return v.item()
            except Exception:
                logger.debug("shadow 标量转换失败按字符串兜底: %r", v, exc_info=True)
                pass
        if isinstance(v, (list, tuple)):
            return [_coerce(x) for x in v]
        return str(v)

    return [_coerce(v) for v in out], truncated


def pred_to_list(pred: Any, *, max_items: int = 4096) -> list[Any]:
    """把 numpy/pandas/list/标量 摊平为 python list, 上限 ``max_items``.

    超出上限截断并加 sentinel ``"...truncated..."`` 末尾, 防 jsonl 行膨胀.
    需要显式截断标志的调用方 (C4-F7 留痕) 用 :func:`pred_to_list_ex`。
    """
    values, _truncated = pred_to_list_ex(pred, max_items=max_items)
    return values


# ──────────────────────────────────────────────────────────────────────────────
# Sink protocol & writer
# ──────────────────────────────────────────────────────────────────────────────


ShadowJournalSink = Callable[[ShadowRecord], None]
"""可插入的下游 sink 类型 (e.g. Kafka producer / Iceberg writer)."""


class ShadowJournal:
    """In-memory append-only journal + 可选磁盘 sink (复用 ``AuditWriter``).

    线程安全. 写盘异常被吞 (记 logger), **不会** 反噬调用方.

    Parameters
    ----------
    persistent : bool
        ``True`` (默认) 时启用 ``AuditWriter`` JSONL 落盘. 测试可置 ``False``.
    sink : ShadowJournalSink, optional
        额外的下游 sink (Kafka / 自定义). 与 persistent 互不冲突, 顺序执行.
    in_memory_limit : int
        in-memory ``entries`` 队列上限, 防止长跑进程内存膨胀. 默认 10_000.
    """

    def __init__(
        self,
        *,
        persistent: bool = True,
        sink: ShadowJournalSink | None = None,
        in_memory_limit: int = 10_000,
    ) -> None:
        self._entries: list[ShadowRecord] = []
        self._lock = threading.Lock()
        self._persistent = persistent
        self._sink = sink
        self._limit = max(0, int(in_memory_limit))
        self._writer = _get_shadow_writer() if persistent else None
        # C4-F4 (2026-09-30): 队列砍头累计计数 —— 超限丢内存条目不再无痕
        self._dropped_from_queue = 0

    def append(self, record: ShadowRecord) -> None:
        """记录一条影子对照. 永不抛 (失败转 logger)."""
        with self._lock:
            self._entries.append(record)
            if self._limit and len(self._entries) > self._limit:
                # 砍掉最早 10% 避免每次 append 都 O(n)
                drop = max(1, self._limit // 10)
                del self._entries[:drop]
                # C4-F4 (2026-09-30): 砍头留痕 —— 计数 + warning (砍头行为不变)
                self._dropped_from_queue += drop
                logger.warning(
                    "shadow journal in-memory 队列超限 (%d), 砍头丢弃最早 %d 条 "
                    "(累计丢弃 %d 条; 磁盘 JSONL 不受影响)",
                    self._limit,
                    drop,
                    self._dropped_from_queue,
                )
        # writer / sink 在锁外, 防止 IO 拖慢主流程
        if self._writer is not None:
            try:
                self._writer.write_jsonl(record.to_dict())
            except Exception:
                logger.exception(
                    "shadow journal AuditWriter 落盘异常 (request_id=%s)",
                    record.request_id,
                )
        if self._sink is not None:
            try:
                self._sink(record)
            except Exception:
                logger.exception(
                    "shadow journal sink 异常 (request_id=%s, 不影响主流程)",
                    record.request_id,
                )

    def entries(self) -> list[ShadowRecord]:
        """快照当前 in-memory 队列 (浅拷贝)."""
        with self._lock:
            return list(self._entries)

    @property
    def dropped_from_queue(self) -> int:
        """C4-F4 (2026-09-30): 因 in-memory 队列超限被砍头的累计条数.

        诚实口径（2026-09-30 #6799 独立复核勘误）：本属性当前**无生产消费方** ——
        报告（``DailyShadowReport``）与 router（``journal_tail``）均未接线，运维
        可见面仍是砍头时的 ``logger.warning``（已含累计条数）。保留本属性作为
        进程内诊断 / 测试读面；接线到报告或 router 之前不得宣称「不再只能翻日志」。
        """
        return self._dropped_from_queue

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def clear(self) -> None:
        """清空 in-memory 队列 (磁盘日志不动). 测试 / 报告生成后清队列时用."""
        with self._lock:
            self._entries.clear()


# ──────────────────────────────────────────────────────────────────────────────
# AuditWriter 单例 (H-04: 机制收敛到 common.journal_support)
# ──────────────────────────────────────────────────────────────────────────────


def _resolve_log_dir() -> str:
    """落盘目录解析（保留无参签名供 cli / 测试调用）—— 委托 journal_support."""
    return resolve_log_dir("MT_SHADOW_LOG_DIR")


# 默认日志文件名单一权威 (R8 B 线「journal env 胶水」清偿, 2026-09-22):
# 原本在 journal writer 落盘与 cli 默认读路径两处双写字面量, 归一为本常量。
SHADOW_LOG_NAME_DEFAULT = "shadow_predictions.jsonl"


def resolve_log_name() -> str:
    """日志文件名解析 (SHD-N4, 2026-09-30 归一三处调用点).

    ``MT_SHADOW_LOG_NAME`` strip 后为空视为未设, 回落 ``SHADOW_LOG_NAME_DEFAULT``
    —— journal writer / cli / web router 三处共用同一语义, 消灭「空串当文件名」
    (原 ``os.environ.get(name, DEFAULT)`` 在 env 设为空串时会产出空文件名)。
    """
    return env_str("MT_SHADOW_LOG_NAME", SHADOW_LOG_NAME_DEFAULT)


def _get_shadow_writer() -> Any:
    """获取 ``shadow_predictions.jsonl`` 的 :class:`AuditWriter` 单例.

    勘误 (SHD-N1, 2026-09-30): 早先「与 ``ai_decision.jsonl`` 同源以保持签名链
    格式一致」的宣称与实现不符 —— 本文件走 ``write_jsonl``, 落盘为**行内无签名**
    JSONL (防篡改靠独立 sidecar 哈希链)。完整口径已收敛为单源, 见
    ``common/journal_support.get_jsonl_writer`` docstring（2026-09-30 #6799
    独立复核: 原 4 处分散宣称改为 1 处权威 + 3 处指针）。接线登记 T-OBSERVE。
    """
    return get_jsonl_writer(
        cache_key="shadow",
        log_dir=resolve_log_dir("MT_SHADOW_LOG_DIR"),
        log_name=resolve_log_name(),
        max_bytes=env_int("MT_SHADOW_LOG_MAX_BYTES", 50 * 1024 * 1024),
        backup_count=env_int("MT_SHADOW_LOG_BACKUP", 30),
        retention_days=env_int("MT_SHADOW_LOG_RETENTION_DAYS", 365),
        check_every=env_int("MT_SHADOW_LOG_CHECK_EVERY", 200),
    )


def reset_shadow_writer() -> None:
    """测试辅助 — 清掉单例引用 (与 reset_ai_decision_writer 同模式)."""
    reset_jsonl_writer("shadow")


# ──────────────────────────────────────────────────────────────────────────────
# Reader (供 ShadowReportBuilder 离线扫描)
# ──────────────────────────────────────────────────────────────────────────────


def iter_journal_lines(
    path: str | Path,
    *,
    since_ts: str | None = None,
    until_ts: str | None = None,
) -> Iterable[dict[str, Any]]:
    """流式读取 JSONL 文件, 解析每行成 dict.

    无效行 (`json.JSONDecodeError`) 跳过并记 warning, 不抛 — 与 audit 同模式.
    ``since_ts`` / ``until_ts`` (ISO 字符串) 过滤 —— 比较口径见
    ``common/journal_support.ts_lt/ts_ge``（C8-14, 2026-09-30: 双侧均可解析时按
    **时刻**比较, 跨偏移写法 ``Z``/``+00:00``/``-05:00`` 不再取反; 任一侧解析
    失败回退字典序）。
    """
    return iter_jsonl_records(
        path,
        since_ts=since_ts,
        until_ts=until_ts,
        log_label="shadow journal",
    )


# ──────────────────────────────────────────────────────────────────────────────
# Factory helpers
# ──────────────────────────────────────────────────────────────────────────────


def new_record(
    *,
    model_id: str,
    champion_version_id: str,
    champion_pred: Any,
    champion_latency_us: int,
    request_id: str | None = None,
    feature_meta: dict[str, Any] | None = None,
    tag: str = "",
) -> ShadowRecord:
    """构造一条 :class:`ShadowRecord` 骨架, 调用方再 append ``shadows``."""
    champ_list, champ_truncated = pred_to_list_ex(champion_pred)
    if champ_truncated:
        # C4-F7 (2026-09-30): champion 预测截断留痕 (不改变下游计算口径)
        logger.warning(
            "shadow journal: champion_pred 超过 4096 项被截断 (model_id=%s, "
            "champion_version_id=%s) —— 该记录已标记 champion_pred_truncated=True",
            model_id,
            champion_version_id,
        )
    return ShadowRecord(
        ts=datetime.now(UTC).isoformat(timespec="milliseconds"),
        request_id=request_id or f"req-{uuid.uuid4().hex[:16]}",
        model_id=model_id,
        champion_version_id=champion_version_id,
        champion_pred=champ_list,
        champion_latency_us=int(max(0, champion_latency_us)),
        shadows=[],
        feature_meta=dict(feature_meta or {}),
        tag=tag,
        champion_pred_truncated=champ_truncated,
    )


__all__ = [
    "ShadowJournal",
    "ShadowJournalSink",
    "ShadowRecord",
    "ShadowVersionRecord",
    "iter_journal_lines",
    "new_record",
    "pred_to_list",
    "reset_shadow_writer",
]
