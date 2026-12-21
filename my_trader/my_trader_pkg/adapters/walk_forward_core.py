"""共享滚动切片引擎 —— walk-forward 窗口生成的唯一权威源.

DQ-BT-501 物理收敛（2026-08-19，用户裁决）：此前仓库存在两套独立的 walk-forward
切片实现 —— ``adapters/hyperopt.py::walk_forward_optimize``（滚动参数寻优，等分
切片）与 ``python/run_walk_forward.py``（固定参数滚动回测验证，日期滚动切片），
参数模型与消费面均无交集但切片语义各自维护，属「同语义、双实现」漂移面。
本模块把两套切片逻辑收敛为唯一权威源，两入口均消费本引擎：

- ``generate_equal_windows``：等分模式（hyperopt 寻优语义）—— 把 ``total_days``
  按 ``n_segments`` 等分，每段内按 ``is_oos_ratio`` 换算 IS/OOS 天数，从
  ``end_ns`` 倒推不相交且有序的段边界（IS 结束 == OOS 开始，杜绝前视偏差）。
- ``generate_rolling_windows``：滚动模式（CLI 回测验证语义）—— 日期区间按
  ``train_window`` / ``test_window`` / ``step`` 正推滚动，尾段 ``test_end``
  截断到用户 ``end`` 边界（BUG-BT-502 的截断逻辑上移至此；截断后为空的尾段
  丢弃）。

``is_oos_ratio`` 合法边界 ``[0.3, 0.9]``（原 hyperopt 硬校验现值）以本模块的
``IS_OOS_RATIO_MIN`` / ``IS_OOS_RATIO_MAX`` / ``validate_is_oos_ratio`` 为唯一
权威（消除 R8 DQ-BT-F701 登记的三层漂移面：web 路由 ``backtest_optimization.py``
与前端 ``useOptimizationController.ts`` 的前置校验值须与此对齐）。

纯标准库实现，无 NautilusTrader / Optuna 依赖 —— 可被任何进程（web monitor /
CLI / engine）安全 import。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)

NS_PER_DAY = 24 * 3600 * 1_000_000_000

# is_oos_ratio 唯一权威边界（原 hyperopt.walk_forward_optimize 硬校验现值）：
# IS 段过小寻优无意义（<0.3），OOS 段过小验证无意义（>0.9）。
# 路由（backtest_optimization.py 的 _parse_float_field min/max）与前端
# （useOptimizationController.ts / WalkForwardConfig.tsx）的前置校验须与此对齐。
IS_OOS_RATIO_MIN = 0.3
IS_OOS_RATIO_MAX = 0.9


@dataclass(frozen=True)
class WalkForwardWindow:
    """walk-forward 切片元数据（两系统共享的唯一权威结构）.

    时间边界一律用 Unix nanos（int，天粒度对齐或保留 end_ns 原始精度）；
    ``train_end_ns == test_start_ns``（IS 结束即 OOS 开始，不相交且无缝）。

    属性:
        idx: 段序号（从 0 起，等分模式即 segment 编号，滚动模式即 CLI 的 idx）
        train_start_ns / train_end_ns: 训练（IS）窗口边界 [start, end)
        test_start_ns / test_end_ns: 测试（OOS）窗口边界 [start, end)
        is_days: IS 窗口天数（等分模式按 is_oos_ratio 换算；滚动模式即 train_window）
        oos_days: OOS 窗口天数（滚动模式尾段截断后为实际天数，>=1）
    """

    idx: int
    train_start_ns: int
    train_end_ns: int
    test_start_ns: int
    test_end_ns: int
    is_days: int
    oos_days: int


def validate_is_oos_ratio(is_oos_ratio: float) -> float:
    """校验 is_oos_ratio 落在唯一权威边界 [0.3, 0.9]，越界抛 ``ValueError``.

    消息文本保持原 hyperopt 硬校验现值（``is_oos_ratio must be in [0.3, 0.9]``），
    既有测试按该消息 match。
    """
    if not IS_OOS_RATIO_MIN <= is_oos_ratio <= IS_OOS_RATIO_MAX:
        raise ValueError(f"is_oos_ratio must be in [{IS_OOS_RATIO_MIN}, {IS_OOS_RATIO_MAX}]")
    return is_oos_ratio


def split_is_oos_days(seg_days: int, is_oos_ratio: float) -> tuple[int, int]:
    """按 is_oos_ratio 把段天数换算为 (is_days, oos_days)（唯一权威换算公式）.

    ``is_days = max(1, int(seg_days * is_oos_ratio))``（截断取整）、
    ``oos_days = max(1, seg_days - is_days)``。极小段各自钳到 >=1，此时
    ``is_days + oos_days`` 可能大于 ``seg_days`` —— 与原 hyperopt 行为一致：
    days 仅作无显式边界时的回退窗口长度，真实窗口以 ns 边界为准（调用方
    ``_run_single_trial`` 给定 end_ts_ns 时按窗口长度校正 days）。
    """
    validate_is_oos_ratio(is_oos_ratio)
    is_days = max(1, int(seg_days * is_oos_ratio))
    oos_days = max(1, seg_days - is_days)
    return is_days, oos_days


def generate_equal_windows(
    *,
    total_days: int,
    n_segments: int,
    is_oos_ratio: float,
    end_ns: int,
) -> list[WalkForwardWindow]:
    """等分模式窗口生成（hyperopt.walk_forward_optimize 寻优语义）.

    把 ``total_days`` 按 ``n_segments`` 等分（``total_days // n_segments``，
    整除余数天不入段 —— 保持原语义，尾部余数被丢弃而非截断使用），每段内
    ``is_oos_ratio`` 比例做 IS、剩余做 OOS，从 ``end_ns`` 倒推段边界。

    ``end_ns`` 通常是 ``clock.wall_ns()``（Unix nanos）—— 整数 ns 运算保留
    其原始精度（E-01：必须 wall-clock，不得用 perf_ns 单调计数器）。
    """
    if n_segments < 2:
        raise ValueError("n_segments must be ≥ 2")
    validate_is_oos_ratio(is_oos_ratio)

    seg_days = max(1, total_days // n_segments)
    is_days, oos_days = split_is_oos_days(seg_days, is_oos_ratio)

    total_start_ns = end_ns - total_days * NS_PER_DAY
    windows: list[WalkForwardWindow] = []
    for i in range(n_segments):
        seg_start_ns = total_start_ns + i * seg_days * NS_PER_DAY
        seg_end_ns = total_start_ns + (i + 1) * seg_days * NS_PER_DAY
        # IS 结束 == OOS 开始（不相交且无缝；AUDIT-2026-07-17 B-02 的前视偏差修复
        # 语义随引擎收敛 —— IS 与 OOS 终点不再重叠在 now）
        windows.append(
            WalkForwardWindow(
                idx=i,
                train_start_ns=seg_start_ns,
                train_end_ns=seg_start_ns + is_days * NS_PER_DAY,
                test_start_ns=seg_start_ns + is_days * NS_PER_DAY,
                test_end_ns=seg_end_ns,
                is_days=is_days,
                oos_days=oos_days,
            )
        )
    return windows


def date_str_to_ns(date_str: str) -> int:
    """``YYYY-MM-DD`` 日期字符串 → UTC 0 点 Unix nanos.

    与 ``run_walk_forward._run_one_segment`` 的 start_ts 计算同式
    （MED-06：UTC 显式 tzinfo，此前 naive datetime 依赖本地时区致段指标不可比）。
    """
    return int(
        datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=UTC).timestamp() * 1_000_000_000
    )


def ns_to_date_str(ns: int) -> str:
    """Unix nanos → ``YYYY-MM-DD``（UTC）。与 ``date_str_to_ns`` 互为反函数。"""
    return datetime.fromtimestamp(ns / 1_000_000_000, tz=UTC).strftime("%Y-%m-%d")


def generate_rolling_windows(
    *,
    start: str,
    end: str,
    train_window: int,
    test_window: int,
    step: int,
) -> list[WalkForwardWindow]:
    """滚动模式窗口生成（run_walk_forward.py 固定参数回测验证语义）.

    从 ``start`` 起按 ``step`` 滚动：每窗 train [cursor, cursor+train_window)、
    test [train_end, train_end+test_window)；尾段 ``test_end`` 超出用户 ``end``
    时截断到 ``end``（LOW-12），截断后为空的尾段丢弃。

    BUG-BT-502（2026-08-19）：截断段的 ``oos_days`` 取实际窗口天数
    （``(test_end - test_start).days``，>=1）—— 回测加载窗口与段标注一致，
    不越过用户 end 边界。该逻辑原在 CLI 侧修复，此处上移为引擎语义。

    注：``train_window`` 仅用于定位 ``test_start``（本模式不做参数寻优）；
    ``step < test_window`` 的相邻 test 段重叠提示属调用方（CLI）职责，
    引擎不改算法（允许用户有意 overlap）。
    """
    # R8 C2 (2026-09-06): 入口校验非正参数 —— step<=0 时 cursor 永不推进,
    # while True 每轮 append 相同窗口 → 无界内存/挂死 (CLI --step 仅 type=int
    # 无正数校验); train/test_window<=0 同理产出空窗。对照 generate_equal_windows
    # 对 n_segments<2 有校验, 此处补齐同口径。
    if step < 1:
        raise ValueError(f"step 必须为正整数天 (got {step}); step<=0 会使窗口永不推进")
    if train_window < 1:
        raise ValueError(f"train_window 必须为正整数天 (got {train_window})")
    if test_window < 1:
        raise ValueError(f"test_window 必须为正整数天 (got {test_window})")

    start_dt = datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    end_dt = datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=CN_TZ)

    windows: list[WalkForwardWindow] = []
    cursor = start_dt
    idx = 0
    while True:
        train_start = cursor
        train_end = train_start + timedelta(days=train_window)
        test_start = train_end
        test_end = test_start + timedelta(days=test_window)
        # LOW-12：尾段截断到 end；截断后为空则丢弃（不静默吞掉尾部可回测数据，
        # 也不产出空窗口）
        if test_end > end_dt:
            test_end = min(test_end, end_dt)
            if test_start >= test_end:
                logger.info(f"尾部段 {test_start.date()} → {test_end.date()} 截断后为空, 跳过")
                break
        # BUG-BT-502：截断后按实际窗口天数下传（>=1）
        oos_days = max(1, (test_end - test_start).days)
        windows.append(
            WalkForwardWindow(
                idx=idx,
                train_start_ns=date_str_to_ns(train_start.strftime("%Y-%m-%d")),
                train_end_ns=date_str_to_ns(train_end.strftime("%Y-%m-%d")),
                test_start_ns=date_str_to_ns(test_start.strftime("%Y-%m-%d")),
                test_end_ns=date_str_to_ns(test_end.strftime("%Y-%m-%d")),
                is_days=train_window,
                oos_days=oos_days,
            )
        )
        cursor = cursor + timedelta(days=step)
        idx += 1
    return windows
