"""盘前股票池刷新批 handler（PR-2，2026-12-09）。

只重跑既有 lane scan（st→bc→ms，周一追加 lt→mt），复用各 lane 的写闸/归档/
新 generation；handler 内部显式 ``D = previous_trading_day(now_cn())`` 解析 D 日
已封存行情包，**不走** ``run_batch --date`` 历史闸。取数失败/日历不可得一律
fail-closed 并保留盘后旧有效池（``pool_write_retract_guard``）。

本模块从 ``batch_registry`` 拆出，理由：``batch_registry`` 受 ``python_large_files``
棘轮约束（≤1000 行，只减不增）；盘前刷新的分发逻辑落独立模块，``batch_registry``
只保留一行注册。可 monkeypatch 的依赖（时钟/交易日历/行情 caller）一律**函数内**导入，
保证测试 ``monkeypatch.setattr`` 与既有 patch 面不变。
"""

from __future__ import annotations

import datetime as _dt
from datetime import date
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ


def mt_pool_biz_date(raw: Any) -> date | None:
    """``pool_biz_date`` 入参归一：``date`` 原样，``YYYYMMDD`` 字符串解析；其余返回 None。"""
    if raw is None:
        return None
    if isinstance(raw, date):
        return raw
    if isinstance(raw, str) and raw.strip():
        parsed: date | None = None
        try:
            parsed = _dt.datetime.strptime(raw.strip(), "%Y%m%d").replace(tzinfo=CN_TZ).date()
        except ValueError:
            parsed = None
        return parsed
    return None


def run_preopen_pool_refresh(ctx: Any) -> Any:
    """盘前股票池刷新批入口（``batch_registry.BATCH_REGISTRY`` 直接注册本函数）。"""
    import hashlib
    import json
    from pathlib import Path
    from types import SimpleNamespace

    from my_trader_pkg.common import tz_utils
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.intel.batch_registry import BATCH_REGISTRY, BatchContext, BatchResult
    from my_trader_pkg.intel.market_data import MarketInputPack
    from my_trader_pkg.intel.market_data.caller import resolve_scheduled_input
    from my_trader_pkg.market import trading_session

    def _fail(message: str, **extra: Any) -> BatchResult:
        return BatchResult(
            "preopen_pool_refresh",
            ok=False,
            message=message,
            stats={
                "preserve_previous": True,
                "executable_set": [],
                "business_day": None,
                **extra,
            },
        )

    now = tz_utils.now_cn()
    today = now.date()
    # 严格交易日历：calendar_degraded_for / is_trading_day_strict 的降级（越界 / 日历
    # 不可得）会 fail-closed；previous_trading_day 在这些形态下只做工作日近似，不得猜。
    if trading_session.calendar_degraded_for(today):
        return _fail(
            "盘前池刷新 fail-closed: 交易日历越界（calendar_degraded_for）",
            calendar_degraded=True,
        )
    if not trading_session.is_trading_day_strict(today):
        return _fail(
            "盘前池刷新 fail-closed: 非交易日或交易日历不可得（is_trading_day_strict=False）",
            calendar_degraded=True,
        )
    day = trading_session.previous_trading_day(today)
    if trading_session.calendar_degraded_for(day) or not trading_session.is_trading_day_strict(day):
        return _fail(
            f"盘前池刷新 fail-closed: 上一交易日 {day.isoformat()} 日历不可核",
            calendar_degraded=True,
        )

    state_dir = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    if not state_dir:
        return _fail("盘前池刷新 fail-closed: 缺少 MT_LAKEHOUSE_DAILY_STATE_DIR")
    try:
        resolved = resolve_scheduled_input(
            batch="ms_scan",
            state_dir=state_dir,
            business_day=day.isoformat(),
            cutoff_id="afterclose",
            bind_invocation=False,
        )
        pack = MarketInputPack.read(
            resolved["target_path"],
            expected_sha256=resolved["pack_sha256"],
            verify_references=True,
        )
        # resolve_scheduled_input 回填的 executable_set 是单批 ["ms_scan"]；完整授权面
        # 需读发布收据（复用同一 caller 已校验的收据 + 摘要，不新造第二套发布路径）。
        receipt_path = Path(resolved["publication_receipt"])
        receipt_raw = receipt_path.read_bytes()
        if hashlib.sha256(receipt_raw).hexdigest() != resolved["publication_receipt_sha256"]:
            return _fail("盘前池刷新 fail-closed: 行情发布收据摘要不符")
        publication = json.loads(receipt_raw)
        executable_set = set(publication.get("executable_set") or [])
    except Exception as exc:  # 解析失败保留旧池，不撤回
        return _fail(f"盘前池刷新 fail-closed: 行情包解析失败: {exc}")

    lanes = ["st_scan", "bc_scan", "ms_scan"]
    # 周一定位到上周五（calendar 日差 3 天）：追加 lt/mt 周频池刷新。
    monday_refresh = today.weekday() == 0 and day.weekday() == 4
    if monday_refresh:
        lanes.extend(["lt_scan", "mt_scan"])

    base_args = {**vars(ctx.args), "date": f"{day:%Y%m%d}"}
    # 周一 mt 周频池：显式注入池业务键 = next_trading_day(day)（次日标签），feed 仍绑定 day；
    # lt/其余 lane 不注入（lt 与 day 同标签）。普通/历史回补路径 pool_biz_date 为 None。
    pool_biz_date = trading_session.next_trading_day(day) if monday_refresh else None
    lane_results: dict[str, dict[str, Any]] = {}
    skipped: list[str] = []
    succeeded = 0
    for lane in lanes:
        if lane not in executable_set:
            skipped.append(lane)
            continue
        lane_kwargs = dict(base_args)
        if lane == "mt_scan" and pool_biz_date is not None:
            lane_kwargs["pool_biz_date"] = pool_biz_date.strftime("%Y%m%d")
        lane_ctx = BatchContext(
            batch=lane,
            cfg=ctx.cfg,
            args=SimpleNamespace(**lane_kwargs),
            heartbeat_today=day,
            market_input_pack=pack,
        )
        try:
            r = BATCH_REGISTRY[lane](lane_ctx)
        except Exception as exc:  # lane 未处理异常 = 保留旧结论，不阻断其余 lane
            r = BatchResult(
                lane,
                ok=False,
                message=f"{lane} 未处理异常: {exc!r}",
                stats={"preserve_previous": True, "executable_set": []},
            )
        if isinstance(r, int):
            r = BatchResult(
                lane,
                ok=r == 0,
                degraded=r == 1,
                message=f"{lane} 退出码 {r}",
                stats={},
            )
        lane_results[lane] = {
            "ok": bool(r.ok),
            "degraded": bool(r.degraded),
            "message": r.message,
            "preserve_previous": bool((r.stats or {}).get("preserve_previous")),
        }
        if r.ok:
            succeeded += 1
    executed = [lane for lane in lanes if lane not in skipped]
    ok = succeeded >= 1
    degraded = any(not item["ok"] or item["degraded"] for item in lane_results.values())
    preserve_previous = (not ok) or degraded or bool(skipped)
    notes: list[str] = []
    if skipped:
        notes.append(f"跳过未授权: {','.join(skipped)}")
    if degraded:
        notes.append("降级（保留盘后旧有效池）")
    message = (
        f"盘前池刷新 D={day.isoformat()}: 成功 {succeeded}/{len(executed)} lane"
        f"（st→bc→ms{', 周一 lt/mt' if len(lanes) > 3 else ''}）"
        + ((" · " + "；".join(notes)) if notes else "")
    )
    return BatchResult(
        "preopen_pool_refresh",
        ok=ok,
        degraded=degraded,
        message=message,
        stats={
            "business_day": day.isoformat(),
            "run_day": today.isoformat(),
            "lanes": lane_results,
            "skipped_not_authorized": skipped,
            "executable_set": sorted(executable_set),
            "succeeded": succeeded,
            "preserve_previous": preserve_previous,
        },
    )


__all__ = ["mt_pool_biz_date", "run_preopen_pool_refresh"]
