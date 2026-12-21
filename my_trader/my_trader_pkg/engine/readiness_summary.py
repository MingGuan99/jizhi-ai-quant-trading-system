"""盘前「今日数据就绪」汇总（R10-A-3 方案 A，2026-09-22 第十轮复核）。

## 为什么需要它

R10 复核发现三处消费面的降级方向**互不一致且互不知情**（各有书面设计理由，故不判缺陷）：

- EOD 漂移闸：状态文件 missing/stale → **放行** + WARNING（不拦启动）；
- 池文件：missing/stale → 诚实空仓，remote 策略**回落静态 env 标的**继续交易；
- 盘前预检（``pre_flight_check``）：launcher 启动引擎前**会**跑一次并逐项落日志
  （ED-D05 接线，2026-09-26 落地；**只留痕、不阻断启动** —— 阻断属行为变更须独立裁决）。

合起来的风险：批次链断裂的早晨，引擎照常开盘、按静态标的交易，唯一痕迹是散落在
各进程的 WARNING/INFO —— 没有人能一眼回答「今天凭什么开盘」。

## 本模块做什么（方案 A：只补齐信息，不改行为）

启动时聚合四项判据，产出**一条**结构化 WARNING（含逐项明细）+ 主动告警：
1. EOD 漂移闸状态（是否有当日状态文件 / 结果）；
2. 池快照新鲜度（intel 数据目录里最新池产物日期）；
3. 开盘持仓基线是否存在（前一个已完成交易日）；
4. 行情连通（最近 tick 年龄，可选）。

**明确不做**：不拦启动、不改任何消费面语义（这是 A-3 方案 A 与 B/C 的分界：先有数据
支撑再谈是否升级为 fail-closed）。任一项探测失败只记「未知」，绝不用未知值冒充就绪。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: 池产物文件名通配（intel 数据目录）
_POOL_GLOBS = ("high_pool*.json", "pool_*.json", "horizon_*pool*.json")

#: T-07 (2026-09-24, P0 七件套): 权威池产物 glob。
#:
#: 事故背景: 上面三个旧 glob 与**实际产物命名不符** —— 真实产物是
#: ``<mc>/pools/primary.json`` / ``advanced_YYYYMMDD.json`` 与
#: ``<mc>/series/series_<k>_YYYYMMDD.json`` (见 McConfig.pool_dir /
#: series_dir)。旧 glob 在 ``data/intel`` 下 rglob 恒找不到 ⇒ 恒报「未找到池
#: 产物」的**假红**，让就绪汇总失去意义。T-07 改为按**生产消费同源路径**
#: (McConfig 的 pool_dir / series_dir) 检查，不再靠名字猜测。
_AUTHORITATIVE_POOL_GLOBS = ("primary*.json", "advanced_*.json", "intermediate*.json")
_AUTHORITATIVE_SERIES_GLOBS = ("series_*.json",)


@dataclass(frozen=True)
class ReadinessItem:
    """单项就绪判据（``ok=None`` 表示无法判定，绝不冒充就绪）。"""

    name: str
    ok: bool | None
    detail: str

    @property
    def status_text(self) -> str:
        if self.ok is None:
            return "未知"
        return "就绪" if self.ok else "**不就绪**"


def _probe_eod_drift() -> ReadinessItem:
    """EOD 漂移闸：状态文件是否存在、内容是否对应当前交易日。"""
    try:
        from my_trader_pkg.reconciliation.eod_drift_gate import (
            default_status_path,
            latest_completed_trading_day,
        )

        path = default_status_path()
        if not path.is_file():
            return ReadinessItem("EOD 漂移闸", False, f"状态文件不存在: {path}")
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as e:
            return ReadinessItem("EOD 漂移闸", False, f"状态文件不可读: {e}")
        trade_date = str(payload.get("trade_date", "")) if isinstance(payload, dict) else ""
        expected = latest_completed_trading_day() or ""
        fresh = bool(trade_date) and (not expected or trade_date == expected)
        return ReadinessItem(
            "EOD 漂移闸",
            fresh,
            f"状态文件 trade_date={trade_date or '缺失'}（期望 {expected or '未知'}）",
        )
    except Exception as e:  # 探测失败 = 未知（不冒充）
        return ReadinessItem("EOD 漂移闸", None, f"探测失败: {e}")


def _probe_pool_freshness() -> ReadinessItem:
    """池快照新鲜度：按**生产消费同源路径**检查最新池产物日期。

    T-07 (2026-09-24, P0 七件套): 路径统一。

    修前: 在 ``runtime_data_dirs()["intel"]`` 下 rglob 三个**与实际命名不符**
    的 glob ``high_pool*/pool_*/horizon_*pool*`` —— 真实产物名是
    ``primary.json`` / ``advanced_YYYYMMDD.json`` / ``series_<k>_YYYYMMDD.json``
    且落在 ``<mc>/pools`` 与 ``<mc>/series`` 子目录 ⇒ 恒找不到 ⇒ 恒假红
    「未找到池产物」，就绪汇总对池维度永久失效。

    修后: 用 McConfig 的 ``pool_dir`` / ``series_dir``（**与策略消费同一权威
    路径**）遍历真实产物。池产物目录探测失败时才回退到旧 intel 目录扫描，
    保持「探测失败只记未知，绝不冒充就绪」的口径。
    """
    try:
        from my_trader_pkg.intel.momentum_confirm.config import McConfig

        mc_cfg = McConfig.from_env()
        search_dirs = [mc_cfg.pool_dir, mc_cfg.series_dir]
        candidates: list[Path] = []
        for d in search_dirs:
            if not d.is_dir():
                continue
            for pattern in (*_AUTHORITATIVE_POOL_GLOBS, *_AUTHORITATIVE_SERIES_GLOBS):
                candidates.extend(d.glob(pattern))
        if not candidates:
            # 权威路径无产物：回退旧扫描（兼容早期布局/迁移期），仍无则不就绪。
            candidates = _fallback_pool_scan()
        if not candidates:
            return ReadinessItem(
                "池快照",
                False,
                f"未找到池产物（{'、'.join(str(d) for d in search_dirs)}）",
            )
        newest = max(candidates, key=lambda p: p.stat().st_mtime)
        # DTZ011/DTZ012：显式带时区（A 股口径统一走 CN_TZ 单源）
        from my_trader_pkg.common.tz_utils import CN_TZ

        mtime_date = datetime.fromtimestamp(newest.stat().st_mtime, tz=CN_TZ).date()
        age_days = (datetime.now(tz=CN_TZ).date() - mtime_date).days
        # 当日或前一日视为新鲜（批次在收盘后跑，次日盘前用昨日产物属正常）
        fresh = age_days <= 1
        return ReadinessItem(
            "池快照", fresh, f"最新产物 {newest.name}（{mtime_date.isoformat()}，{age_days} 天前）"
        )
    except Exception as e:
        return ReadinessItem("池快照", None, f"探测失败: {e}")


def _fallback_pool_scan() -> list[Path]:
    """兼容回退：旧 intel 目录下的宽 glob（迁移期/早期布局兜底）。"""
    try:
        from my_trader_pkg.common.runtime_paths import runtime_data_dirs

        intel_dir = runtime_data_dirs()["intel"]
        if not intel_dir.is_dir():
            return []
        found: list[Path] = []
        for pattern in _POOL_GLOBS:
            found.extend(intel_dir.rglob(pattern))
        return found
    except Exception:
        return []


def _probe_opening_baseline() -> ReadinessItem:
    """开盘持仓基线：前一个已完成交易日（次优为最近任一）的基线文件是否存在。"""
    try:
        from my_trader_pkg.reconciliation.eod_drift_gate import latest_completed_trading_day
        from my_trader_pkg.reconciliation.eod_reconciliation import _get_baseline_dir

        base_dir = Path(_get_baseline_dir())
        if not base_dir.is_dir():
            return ReadinessItem("开盘基线", False, f"基线目录不存在: {base_dir}")
        expected_day = latest_completed_trading_day() or ""
        if expected_day:
            target = base_dir / f"opening_baseline_{expected_day}.json"
            if target.is_file():
                return ReadinessItem("开盘基线", True, f"已找到 {target.name}")
            return ReadinessItem("开盘基线", False, f"缺 {target.name}（目录: {base_dir}）")
        files = sorted(base_dir.glob("opening_baseline_*.json"))
        if files:
            return ReadinessItem("开盘基线", True, f"最近可用 {files[-1].name}（无法确定期望日）")
        return ReadinessItem("开盘基线", False, f"目录内无基线文件（{base_dir}）")
    except Exception as e:
        return ReadinessItem("开盘基线", None, f"探测失败: {e}")


def _in_alert_session() -> bool:
    """当前是否处于「应有关注行情」的时段（交易日 09:15-11:35 / 12:55-15:05）。

    判不了（日历/时区异常/被强制休市）一律返回 ``False`` ⇒ 调用方退化为「未知」，
    绝不因此误报「不就绪」（与本模块「不用未知值冒充就绪」同向）。
    """
    try:
        from my_trader_pkg.market.trading_session import is_alert_hours

        return bool(is_alert_hours())
    except Exception:
        return False


def _probe_market_data(*, data_client: Any | None = None) -> ReadinessItem:
    """行情连通：**是否收到过** tick + 最近 tick 年龄。

    2026-09-23 24h 审计：修前用 ``get_last_tick_age_seconds`` 的**歧义哨兵** —— 该函数
    对「从未收到 tick」与「1 秒内刚收到」**同返 0.0**（其本人 docstring 自证，故同窗口
    另有 ``has_received_tick()`` 专为区分二者而引入），于是 ``age=0 < 60`` 恒判「就绪」：
    MiniQMT 未启动/未登录时汇总照样报「行情连通=就绪」，本模块「回答今天凭什么开盘」的
    核心目的对行情维度失效；且 ``age < 0`` 那条「冷启动」分支**永不可达**（该函数恒返回
    ≥0）。修后先问「收到过没有」，再谈年龄：

    - 交易时段内从未收到 ⇒ **不就绪**（可操作：去查 MiniQMT 登录与订阅）；
    - 非交易时段从未收到 ⇒ **未知**（冷启动/休市属正常，不冒充就绪）；
    - 收到过 ⇒ 按年龄判（<60s 为就绪）。
    """
    try:
        if data_client is not None:
            has_tick = getattr(data_client, "has_received_tick", None)
            age_fn = getattr(data_client, "get_last_tick_age_seconds", None)
            port = vars(data_client).get("_data_port")
            if not callable(has_tick) and port is not None:
                has_tick = getattr(port, "has_received_tick", None)
            if not callable(age_fn) and port is not None:
                age_fn = getattr(port, "get_last_tick_age_seconds", None)
            if callable(has_tick) and callable(age_fn):
                if not bool(has_tick()):
                    if _in_alert_session():
                        return ReadinessItem(
                            "行情连通", False, "交易时段内尚未收到任何 tick —— 行情链路未就绪"
                        )
                    return ReadinessItem("行情连通", None, "尚无 tick 记录（非交易时段/冷启动）")
                age = float(age_fn())
                return ReadinessItem("行情连通", age < 60.0, f"最近 tick 年龄 {age:.0f}s")
        from my_trader_pkg.adapters.xtquant.xtdata_client import (
            get_last_tick_age_seconds,
            has_received_tick,
        )

        if not has_received_tick():
            if _in_alert_session():
                return ReadinessItem(
                    "行情连通", False, "交易时段内尚未收到任何 tick —— 行情链路未就绪"
                )
            return ReadinessItem("行情连通", None, "尚无 tick 记录（非交易时段/冷启动）")
        age = float(get_last_tick_age_seconds())
        return ReadinessItem("行情连通", age < 60.0, f"最近 tick 年龄 {age:.0f}s")
    except Exception as e:
        return ReadinessItem("行情连通", None, f"探测失败: {e}")


def collect_readiness(*, data_client: Any | None = None) -> list[ReadinessItem]:
    """聚合四项就绪判据（每项独立探测，互不影响）。"""
    return [
        _probe_eod_drift(),
        _probe_pool_freshness(),
        _probe_opening_baseline(),
        _probe_market_data(data_client=data_client),
    ]


def summarize(items: list[ReadinessItem]) -> str:
    """单行摘要（供日志/告警正文）。"""
    parts = [f"{i.name}={i.status_text.replace('**', '')}" for i in items]
    return "；".join(parts)


def log_readiness_summary(*, alert: bool = True, data_client: Any | None = None) -> dict[str, Any]:
    """启动期调用：全部就绪 → INFO 一条；有不就绪 → WARNING 一条 + 主动告警。

    返回摘要 dict（供测试与后续可能的 UI 消费）。**任何分支都不抛** —— 汇总自身
    异常不得阻断引擎启动。
    """
    try:
        items = collect_readiness(data_client=data_client)
    except Exception as e:  # 兜底：连聚合都失败
        logger.warning("盘前就绪汇总失败（不阻断启动）: %s", e)
        return {"ok": False, "items": [], "summary": f"汇总失败: {e}"}

    not_ready = [i for i in items if i.ok is False]
    unknown = [i for i in items if i.ok is None]
    summary = summarize(items)
    detail = "\n".join(f"  - {i.name}: {i.status_text} — {i.detail}" for i in items)

    if not not_ready:
        logger.info("盘前就绪汇总: %s%s", summary, f"（{len(unknown)} 项未知）" if unknown else "")
    else:
        logger.warning(
            "盘前就绪汇总: %s（%d 项不就绪，%d 项未知）—— 引擎将照常启动；"
            "请核对下列明细，必要时先补齐数据再交易：\n%s",
            summary,
            len(not_ready),
            len(unknown),
            detail,
        )
        if alert:
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="盘前数据就绪不足",
                    message=(
                        f"{len(not_ready)} 项数据未就绪：{summary}。引擎已照常启动，"
                        f"策略可能回落到静态标的或缺少核对基线，请核对。\n{detail}"
                    ),
                    level="warning",
                    category="readiness",
                )
            except Exception:
                logger.debug("盘前就绪告警投递失败 (non-fatal)", exc_info=True)

    return {
        "ok": not not_ready,
        "items": [
            {"name": i.name, "ok": i.ok, "detail": i.detail, "status": i.status_text} for i in items
        ],
        "summary": summary,
    }
