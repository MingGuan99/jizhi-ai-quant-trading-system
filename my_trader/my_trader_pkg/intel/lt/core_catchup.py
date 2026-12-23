"""lt_core 季度结论漏跑自愈 (AUD-20261211-lt-pool-audit L2-02)。

问题 (生产只读取证, 2026-12-11):

- (历史) ``lt_core`` 只在 1/4/7/10 月 2 日 18:25 注册一次, 且 ARC-02b 起只读**同日**行情包。
  季首 2 日落在非交易日 (2027-01-02 周六元旦、2027-10-02 国庆) 时当日无包 ⇒ 预检
  BLOCKED, 计划任务没有补跑槽, 核心池要等下一个季度。
- 2026-10-02 那次 ``lt_core`` 产物写到了旧数据目录后丢失, 状态目录只剩 09-08 的
  遗留文件 (无 ``conclusion_valid``) ⇒ ``paper_lt`` 每个交易日读池 INVALID 跳过。

本模块只做**判定 + 调用既有批函数**, 不新建第二套 lt_core 实现:
周批 ``lt_scan`` 当日成功后, 若「本期锚点 (见 quarter_anchor) 以来没有任何合法
lt_core 产物」, 用同一份已校验的当日行情包调用 :func:`run_lt_core_batch` 补出本季度
结论。合法 = 规范文件名 ``lt_core_YYYYMMDD.json``、``conclusion_valid is True`` 且不是
历史回补产物 (``historical_backfill`` 缺省)。这是补跑到期判据, 比读池契约宽 (不校验信封
其余字段): 信封坏但结论在的产物由读池告警暴露, 不在此重复补跑。
锚点改为「三大一小」后 (2026-12-12 P1, 见 :func:`quarter_anchor`) 判据不变。
锚定周五当天不补跑: 正点 lt_core 槽 (18:25) 自会运行, 补跑只会抢跑并把正点槽挤成同日重跑。
补跑失败只进 lt_scan 的消息与 stats (``lt_core_catchup``), 由 watchdog 读心跳告警。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import re
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.lt.core_catchup")

_CORE_FILE = re.compile(r"^lt_core_(\d{8})\.json$")


def quarter_anchor(day: _dt.date) -> _dt.date:
    """day 所处复评期的锚点 (≤ day 的最近一个「三大一小」锚定日)。

    2026-12-12 三池节奏改造 P1 (用户批准): 原「季首月 2 日」与财报披露错位 (4 月 2 日复评仍用
    去年三季报), 改为 5/9/11 月首个完整交易周的周五 (大复评) + 2 月首个周五 (小复评),
    口径唯一权威在 ``intel.pool_cadence`` (交易日判定走 ``market/trading_session``)。
    """
    from my_trader_pkg.intel.pool_cadence import latest_kind_anchor

    return latest_kind_anchor("lt_quarter", day)[0]


def latest_valid_core_date(lt_dir: Path, *, not_after: _dt.date) -> _dt.date | None:
    """lt_dir 内 ``≤ not_after`` 的最近一份合法 lt_core 产物日期; 无 → None。

    目录不存在 = 从未产出 (全新安装), 返回 None; 存在却不可列举 (权限/是文件) 原样抛
    ``OSError`` —— ``Path.glob`` 会吞扫描期 OSError 返回空, 故显式 ``os.scandir`` (独审 IA3-02),
    由 :func:`run_core_catchup` 记为补跑失败并告警, 不当成「无产物」。
    坏文件/坏日期名逐个跳过并告警 —— 它们本就不是合法结论。
    """
    import os

    root = Path(lt_dir)
    if not root.exists():
        return None
    with os.scandir(root) as it:
        names = sorted((e.name for e in it if e.name.startswith("lt_core_")), reverse=True)
    for name in names:
        m = _CORE_FILE.match(name)
        if not m:
            continue
        try:
            day = _dt.date.fromisoformat(m.group(1))
        except ValueError:
            logger.warning("lt_core 产物文件名日期非法, 跳过: %s", name)
            continue
        if day > not_after:
            continue
        try:
            payload = json.loads((root / name).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("lt_core 产物不可读, 不计为合法结论: %s (%s)", name, exc)
            continue
        if (
            isinstance(payload, dict)
            and payload.get("conclusion_valid") is True
            and not payload.get("historical_backfill")
        ):
            return day
    return None


def catchup_due(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """本季度是否缺合法 lt_core 结论: ``{"due", "anchor", "latest_valid"}``。

    锚点当天恒不到期 (正点 lt_core 槽负责), 见模块说明。
    """
    anchor = quarter_anchor(biz_date)
    latest = latest_valid_core_date(cfg.lt_dir, not_after=biz_date)
    return {
        "due": biz_date != anchor and (latest is None or latest < anchor),
        "anchor": anchor.isoformat(),
        "latest_valid": latest.isoformat() if latest else None,
    }


def run_core_catchup(cfg: Any, biz_date: _dt.date, market_input_pack: Any) -> dict[str, Any]:
    """lt_scan 成功后调用; 未到期返回 ``{"due": False, ...}``, 到期则补跑并回传结论摘要。"""
    try:
        state = catchup_due(cfg, biz_date)
    except OSError as exc:  # 产物目录不可读: 不猜「有/无结论」, 记为补跑失败交 watchdog 告警
        logger.warning("lt_core 产物目录不可读, 本次不判补跑: %s", exc)
        return {
            "due": None,
            "anchor": quarter_anchor(biz_date).isoformat(),
            "latest_valid": None,
            "ran": True,
            "ok": False,
            "message": f"lt_core 产物目录不可读: {exc}",
        }
    if not state["due"]:
        return state
    from my_trader_pkg.intel.lt.pools import run_lt_core_batch

    logger.info(
        "lt_core 本季度 (锚点 %s) 无合法结论 (最近 %s), 随 lt_scan 补跑",
        state["anchor"],
        state["latest_valid"],
    )
    try:
        result = run_lt_core_batch(cfg, biz_date, market_input_pack)
    except Exception as exc:  # 补跑失败不得改写 lt_scan 终态; 显式留痕
        logger.warning("lt_core 补跑异常: %s", exc)
        return {**state, "ran": True, "ok": False, "message": f"lt_core 补跑异常: {exc}"}
    return {
        **state,
        "ran": True,
        "ok": bool(result.get("ok")) and not bool(result.get("degraded")),
        "message": str(result.get("message") or "")[:300],
    }


__all__ = ["catchup_due", "latest_valid_core_date", "quarter_anchor", "run_core_catchup"]
