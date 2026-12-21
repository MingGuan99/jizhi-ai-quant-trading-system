"""保留清理留痕形状收敛 helper —— 三套保留策略删除日志的**唯一家** (2026-10-06).

背景 (普查 #13 处置 A): ``intel.raw_archive.cleanup_raw`` /
``intel.retention.cleanup_decision_artifacts`` / ``intel.retention.cleanup_intraday_snapshots``
是三条**破坏性**滚动清理路径, 而原状是「删了也几乎看不见」—— raw 侧只
``return removed`` (零日志), 决策产物/盘中快照侧只记两个计数, 无路径/字节/耗时。
叠加「90 日窗口而数据最老仅约两个月」⇒ 这三条路径**从未在真实数据上执行过**,
删除行为长期不可观测。

本模块把三者共用的**日志形状**收敛到一处 (同 ``heartbeat.py`` 收敛心跳 JSON 形状
的理由: 各写各的必然漂移, 改了 A 忘 B)。**纯格式化, 零控制流, 不参与任何删除判定**
—— 判定依据与作用范围仍分别由 raw_archive / retention 各自的权威实现负责。

字段清单 (固定顺序; 缺任一项即形状回归, 钉子见
``tests/test_intel_retention_deleter_20261006.py`` 与
``tests/test_intel_history_no_delete_20261006.py``):
策略名 / 判定依据 / 扫描数 / 命中数(与命中字节) / 删除数(与删除字节) /
被删路径样本 (上限 :data:`SAMPLE_LIMIT`) / 耗时。

**2026-10-06 用户裁决后语义变更 (关停不删)**: 三套策略今后**不再删除任何文件**
(见 :data:`HISTORY_DELETE_DISABLED_REASON`), 故实际调用恒有 ``deleted=0``, 保留
``命中`` 字段表达「若不关停会删多少」⇒ 留痕能力不降级。同一天的三套策略关停理由
在此**单源定义** (两处各写一份必然漂移), 由 raw_archive / retention 各自导入。

**下沉 common (2026-10-06 解耦)**: 本模块原为 ``intel.retention_trace``。因 market 侧
``market.data_retention`` (``data/quotes`` 整日分区同属该裁决) 也需要同一常量与同一
留痕形状, 索引式复用会造出 **market → intel 跨域依赖** —— 而 market 侧文件与 intel 改动
若不同批合入即 ImportError。故常量与格式化函数**下沉共享层 common**, 两侧各自从
``common`` 导入; ``intel.retention_trace`` 保留为再导出薄壳以兼容既有 import 路径。
"""

from __future__ import annotations

from collections.abc import Sequence

#: 三套保留策略**共用**的关停理由 —— 2026-10-06 用户裁决原文:
#: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用, 所有的模块
#: 必须遵守这个裁决。」关停后策略仍扫描并报告「若不关停会删哪些/多少」, 只是不再
#: 执行任何 unlink; 本常量随返回值 ``reason`` 与留痕 ``已禁用[...]`` 一并落盘,
#: 使「为什么没删」与「本来会删什么」都可从日志与 stats 直接追溯。
HISTORY_DELETE_DISABLED_REASON = "用户裁决 2026-10-06: 采集历史数据不得删除(长期保留供回测)"

#: 被删路径样本上限 —— 日志可读性取舍: 一次滚动可能删几百件, 全列会淹没真告警;
#: 样本用于「删的是不是我以为的那批」的现场判读, 全量清单需要时由调用方另行落
#: stats / 报告, 不落日志。
SAMPLE_LIMIT = 5


def sweep_summary(
    *,
    strategy: str,
    basis: str,
    scanned: int,
    matched: int,
    matched_bytes: int,
    deleted: int,
    deleted_bytes: int,
    samples: Sequence[str],
    elapsed_sec: float,
    extra: str = "",
    disabled_reason: str = "",
) -> str:
    """拼一行删除留痕 (纯函数)。

    Args:
        strategy: 策略名 (含模块与函数, 便于从日志直接定位实现)。
        basis: 判定依据原文 (日期口径 + 窗口 + 扫描面)。
        scanned: 扫描到的候选文件数 (作用域内全部, 未判龄前)。
        matched: 命中删除判据的文件数。
        matched_bytes: 命中文件的字节合计 (含随后 unlink 失败者)。
        deleted: 实际 unlink 成功数 (2026-10-06 裁决后恒为 0)。
        deleted_bytes: 实际删除的字节合计 (同上恒为 0)。
        samples: 被删/命中路径样本 (前 :data:`SAMPLE_LIMIT` 条进日志)。
        elapsed_sec: 本次清理耗时 (秒); 由调用方用 ``time.monotonic()`` 量取。
        extra: 策略自有附加信息 (如 ``by_dir`` 分目录计数), 原样并入行尾。
        disabled_reason: 非空即表示该策略已被用户裁决关停 —— 行内插入
            ``已禁用[<理由>](若未关停将删 N 件)``, 省略数按 ``matched`` 计。

    Returns:
        单行字符串 (字段顺序固定, 供 ``logger.info("%s", ...)`` 原样写入)。
    """
    shown = list(samples)[:SAMPLE_LIMIT]
    parts = [
        f"保留清理[{strategy}]",
        f"判据={basis}",
        f"扫描={scanned}",
        f"命中={matched}({matched_bytes} 字节)",
        f"删除={deleted}({deleted_bytes} 字节)",
    ]
    line = "; ".join(parts)
    if disabled_reason:
        line += f"; 已禁用[{disabled_reason}](若未关停将删 {matched} 件)"
    line += f"; 样本={'; '.join(shown) if shown else '-'}"
    line += f"; 耗时={elapsed_sec * 1000.0:.0f}ms"
    # 关停态下被删数恒 0, 省略数只有按命中数计才有意义 (否则永远算不出「没列出几个」)
    omitted = (matched if disabled_reason else deleted) - len(shown)
    if omitted > 0:
        unit = "命中" if disabled_reason else "被删"
        line += f"; 另 {omitted} 个{unit}路径未列"
    if extra:
        line += f"; {extra}"
    return line


__all__ = ["HISTORY_DELETE_DISABLED_REASON", "SAMPLE_LIMIT", "sweep_summary"]
