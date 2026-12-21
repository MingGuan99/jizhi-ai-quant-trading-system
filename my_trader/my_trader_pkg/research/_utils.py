"""research 子系统内部公共工具（D-12 收敛 2026-05-08）.

汇总 research 子模块此前各自复制粘贴的小工具函数，作为唯一权威源.
不暴露给 research 之外的代码（保持 research/实盘 解耦原则）.
"""

from __future__ import annotations

from datetime import UTC, datetime

# N-051 补修 (2026-08-17): 交易日历/数据日期是北京日期, 日期类工具按北京时区
# 取值 (与 research_worker N-051a / engine_assembly._cn_today_str 口径一致);
# 时间戳类 (now_iso) 保持 UTC 不变.
# 债-06: 时区常量收敛到 tz_utils 权威源 (tz_utils 为纯 stdlib 叶子模块,
# 本模块"零重依赖"约定不受影响), 禁止自建 +8 固定偏移.
from my_trader_pkg.common.tz_utils import _CN_TZ


def now_iso() -> str:
    """返回当前 UTC 时间的 ISO 8601 秒级字符串.

    汇总自 ``daily_alpha`` / ``factor_store`` / ``model_registry`` 三处此前
    完全相同的 ``_now_iso()`` 复制粘贴.
    """
    return datetime.now(UTC).isoformat(timespec="seconds")


def today_str() -> str:
    """返回当前北京日期的 ``YYYY-MM-DD`` 字符串.

    N-051 补修: 原按 UTC 取日期, 北京 00:00-07:59 运行的任务会记到 UTC 前一日,
    与交易日历 (北京日期) 错位. 消费方 (factor_store snapshot_date 等) 均为
    交易日历语义.
    """
    return datetime.now(_CN_TZ).strftime("%Y-%m-%d")


class ResearchJobCancelled(RuntimeError):
    """研究链路协作取消信号 (N-006, 2026-08-16).

    research_worker 对支持 ``should_cancel`` 检查点的执行器注入回调;
    执行器 (如 rolling_train 段循环) 检查到取消后抛出本异常,
    worker 据此按 ``cancelled`` (而非 ``failed``) 收尾。
    放在本纯 stdlib 模块: worker 侧可零重依赖地 lazy import。
    """


__all__ = ["ResearchJobCancelled", "now_iso", "today_str"]
