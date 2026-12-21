"""合规报告自动生成

从 DailyTradeJournal 和 EngineSnapshot 中提取数据，
生成结构化合规报告，支持 JSON / CSV / HTML 格式导出.

报告内容：
  - 交易概览（总成交笔数/金额/方向分布）
  - 持仓变动（各标的净持仓变化）
  - 风控事件（熔断触发/日内亏损告警/仓位超限）
  - 审计日志摘要（人工干预命令统计）

生成时机：
  - 收盘后自动生成（由 EOD 定时任务触发）
  - 手动触发（通过 Web API）

落点目录 env 键（登记表, R11-A-6）：``MT_REPORT_DIR`` → 缺省
``runtime_paths.log_dir() / "reports"``（即 ``MT_WEB_LOG_DIR`` 派生，
顶级缺省 ``<state_root>/logs/reports``）。
"""

from __future__ import annotations

import csv
import html as html_mod
import io
import json
import logging
import re as _re
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.runtime_paths import log_dir
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)

# R11-A-6: 旧缺省 "logs/reports" 是 CWD 相对 —— 计划任务链（schtasks → wscript
# → bat）从不 cd，CWD = C:\Windows\System32 ⇒ 非管理员写系统目录必败；发行态也不
# 注入 MT_REPORT_DIR。缺省改锚 runtime_paths：MT_WEB_LOG_DIR 派生子目录 →
# <state_root>/logs/reports。保留模块级常量名不变：既有测试以
# ``monkeypatch.setattr(cr_mod, "_REPORT_DIR", ...)`` 为隔离缝，改名即静默失效。
_REPORT_DIR: str = env_str("MT_REPORT_DIR", "") or str(log_dir() / "reports")

# F-055 修复 (2026-08-16): trade_date 仅接受 YYYY-MM-DD, 与 /compliance/export
# 的 R4-04-WEB 口径一致。generate 的入参校验在 web 路由层, 此处为 _persist
# 的落盘前兜底 (防御纵深): 任何非日期值一律拒绝, 杜绝未来调用方绕过路由层
# 校验后把任意字符串拼进文件名。
_DATE_RE = _re.compile(r"\d{4}-\d{2}-\d{2}")


class ComplianceReport:
    """合规报告生成器."""

    def __init__(self) -> None:
        self._report_dir = Path(_REPORT_DIR)
        self._report_dir.mkdir(parents=True, exist_ok=True)

    def generate(self, trade_date: str | None = None) -> dict[str, Any]:
        """生成合规报告.trade_date 格式 YYYY-MM-DD，默认今天."""
        if trade_date is None:
            # audit/#275 M-02: A 股按 CST 日历计交易日, UTC 在 00:00-08:00 时
            # 会把昨天误标成"今天"; 用 CN_TZ 单源 (tz_utils.cn_trading_day).
            trade_date = cn_trading_day().isoformat()

        report: dict[str, Any] = {
            "report_type": "compliance_daily",
            "trade_date": trade_date,
            "generated_at": clock.wall_sec(),
            "generated_at_iso": datetime.now(UTC).isoformat(),
            "trading_summary": self._build_trading_summary(),
            "risk_events": self._build_risk_events(),
            "self_trade": self._build_self_trade_summary(),
            "audit_summary": self._build_audit_summary(),
        }
        self._persist(report)
        return report

    def _build_self_trade_summary(self) -> dict[str, Any]:
        """自成交/对倒检测摘要（R8 工程债三项 §三：事后检测计数入合规报告）."""
        result: dict[str, Any] = {}
        try:
            from my_trader_pkg.risk.self_trade_detector import get_self_trade_detector

            summary = get_self_trade_detector().summary()
            result = {
                "enabled": summary["enabled"],
                "window_sec": summary["window_sec"],
                "min_notional": summary["min_notional"],
                "detection_count": summary["detection_count"],
                "recent_event_count": len(summary["recent_events"]),
            }
        except Exception as e:
            logger.debug(f"self trade summary build failed: {e}")
            result = {"enabled": None, "available": False, "error": str(e)}
        # 检测器 2（对倒，跨账户）：嫌疑计数与观察计数分开呈现（§3.3 裁定语义）
        try:
            from my_trader_pkg.risk.self_trade_detector import get_wash_trading_detector

            wash = get_wash_trading_detector().summary()
            result["wash_trading"] = {
                "window_sec": wash["window_sec"],
                "min_symmetry": wash["min_symmetry"],
                "suspect_count": wash["suspect_count"],
                "observation_count": wash["observation_count"],
            }
        except Exception as e:
            logger.debug(f"wash trading summary build failed: {e}")
            result["wash_trading"] = {"available": False, "error": str(e)}
        return result

    def _build_trading_summary(self) -> dict[str, Any]:
        try:
            from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

            journal = get_daily_journal()
            summary = journal.get_summary()
            instrument_summary = journal.get_instrument_summary()
            return {
                "total_trades": summary.get("trade_count", 0),
                "total_buy_qty": summary.get("total_buy_qty", 0),
                "total_sell_qty": summary.get("total_sell_qty", 0),
                "total_buy_amount": summary.get("total_buy_amount", 0),
                "total_sell_amount": summary.get("total_sell_amount", 0),
                "total_commission": summary.get("total_commission", 0),
                "instruments": {
                    k: {
                        "net_qty": v.get("net_qty", 0),
                        "total_amount": v.get("total_amount", 0),
                        "trade_count": v.get("trade_count", 0),
                    }
                    for k, v in instrument_summary.items()
                },
            }
        except Exception as e:
            logger.debug(f"trading summary build failed: {e}")
            return {"available": False, "error": str(e)}

    @staticmethod
    def _load_guard_snapshot(snap: Any, base: str) -> dict[str, Any] | None:
        """读守卫快照：组合级精确键优先，其次任一账户后缀键（v2 每账户键）.

        诊断级只读面（best-effort）：多账户时取首个命中键；逐账户明细走
        engine_snapshot.db 直查，不在日报层展开。
        """
        from my_trader_pkg.engine.engine_snapshot_wiring import GUARD_KEY_PREFIX

        exact = snap.load(GUARD_KEY_PREFIX + base)
        if exact is not None:
            return exact
        prefix = GUARD_KEY_PREFIX + base + ":"
        try:
            for key in snap.list_keys():
                if key.startswith(prefix):
                    try:
                        return snap.load(key)
                    except Exception as e:  # nosec B112 —— 诊断只读面 best-effort：单键损坏继续扫下一键
                        logger.debug(f"guard snapshot key {key} 读失败，继续前缀扫描: {e}")
                        continue
        except Exception as e:  # nosec B110 —— 诊断只读面 best-effort：list_keys 失败按无后缀键处理
            logger.debug(f"guard snapshot list_keys 失败: {e}")
        return None

    def _build_risk_events(self) -> dict[str, Any]:
        events: dict[str, Any] = {
            "circuit_breaker": None,
            "daily_loss": None,
            "position_guard": None,
        }
        try:
            from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot

            snap = get_engine_snapshot()
            cb_data = self._load_guard_snapshot(snap, "circuit_breaker")
            if cb_data:
                events["circuit_breaker"] = {
                    "state": cb_data.get("state", "UNKNOWN"),
                    "failure_count": cb_data.get("failure_count"),
                }
            # R2F-304（2026-08-17）：读键与 engine_snapshot_wiring._GUARD_KEYS
            # 对齐（原 daily_loss / position_guard 全库零写入方且与 wiring 键
            # 名不符——wiring 接线后仍会读到 None 的契约漂移）。
            # R8 工程债三项 §1.4.3（2026-09-07）：读键随 wiring 落地改
            # ``guard:`` 前缀（v2 起每账户实例带 :<account_id> 后缀，前缀
            # 扫描兼容两种形态）；三键任一有值即 available=True（降真话标记
            # 「guard_snapshot_not_wired」自动退役）。
            dl_data = self._load_guard_snapshot(snap, "daily_loss_guard")
            if dl_data:
                events["daily_loss"] = {
                    # get_state 产 breached (非 triggered): 原读 "triggered" 键不存在
                    # → 恒 False → 日内亏损守卫实际熔断时日报/前端瞒报"正常"(假阴性)。
                    # realized_pnl 快照设计上不含，不另查账本或把缺值补成零。
                    "realized_pnl": dl_data.get("realized_pnl"),
                    "triggered": dl_data.get("breached"),
                }
            pg_data = self._load_guard_snapshot(snap, "engine_position_guard")
            if pg_data:
                events["position_guard"] = {
                    # get_state 产 default_max_position (非 default_max): 原读恒 0。
                    # positions 快照设计上不含，缺值保持未知；显式空字典仍是已知零。
                    "positions": pg_data.get("positions"),
                    "default_max": pg_data.get("default_max_position"),
                }
        except Exception as e:
            logger.debug(f"risk events build failed: {e}")
        # 第八轮 G3-3 降真话 (2026-09-06): 守卫快照链未接线 —— 三键全仓
        # 无写方(守卫类未实现 snapshot/restore 接口对), 生产恒读到 None。
        # 显式标记不可用, 不再呈现「看似有数据的风控事件段」假象。
        if all(events.get(k) is None for k in ("circuit_breaker", "daily_loss", "position_guard")):
            events["available"] = False
            events["reason"] = "guard_snapshot_not_wired"
        else:
            events["available"] = True
        return events

    def _build_audit_summary(self) -> dict[str, Any]:
        try:
            # MT_AUDIT_LOG 环境变量直读路径(避免触发 ConfigManager 重量初始化);
            # 测试环境通过本变量注入 tmp path, 生产未设时回退到 common.audit.
            audit_env = env_str("MT_AUDIT_LOG", "").strip()
            if audit_env:
                audit_path = Path(audit_env)
            else:
                # A-18 收敛 (2026-05-09): 走 common.audit 统一路径入口,
                # 替代直接 import engine_config.AUDIT_LOG.
                from my_trader_pkg.common.audit import get_commands_audit_writer

                audit_path = get_commands_audit_writer().path
            if not audit_path.exists():
                return {"total_commands": 0, "commands": {}}
            cmd_counts: dict[str, int] = {}
            total = 0
            with open(audit_path, encoding="utf-8", errors="replace") as f:
                for line in f:
                    parts = line.strip().split(" | ")
                    if len(parts) >= 3:
                        # 第八轮 G2 修复: 行格式 ts | event_type | args_json | status，
                        # 命令名在 parts[1]；parts[2] 是脱敏参数 JSON，旧实现按参数
                        # 内容分桶致命令计数失真。
                        cmd = parts[1].strip()
                        cmd_counts[cmd] = cmd_counts.get(cmd, 0) + 1
                        total += 1
            return {"total_commands": total, "commands": cmd_counts}
        except Exception as e:
            logger.debug(f"audit summary build failed: {e}")
            return {"available": False, "error": str(e)}

    def _persist(self, report: dict[str, Any]) -> None:
        trade_date = str(report.get("trade_date", "unknown"))
        if not _DATE_RE.fullmatch(trade_date):
            raise ValueError(f"invalid trade_date for report persist: {trade_date!r}")
        try:
            datetime.strptime(trade_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
        except ValueError:
            # 第八轮 G2 转交修复: 正则只验形状不验日历, 2026-02-31 这类
            # 非法日期会落盘成垃圾文件名, 兜底前先做日历合法性校验。
            raise ValueError(
                f"calendar-invalid trade_date for report persist: {trade_date!r}"
            ) from None
        json_path = (self._report_dir / f"compliance_{trade_date}.json").resolve()
        if json_path.parent != self._report_dir.resolve():
            raise ValueError(f"report path escapes report dir: {json_path}")
        try:
            with open(json_path, "w", encoding="utf-8") as f:
                json.dump(report, f, ensure_ascii=False, indent=2, default=str, allow_nan=False)
            logger.info(f"合规报告已保存: {json_path}")
        except Exception as e:
            # J3-B4 F-6（2026-09-28）：落盘失败不得「返回成功报告 + 静默吞」——
            # 合规产物会静默丢失（list_reports 看不到、export 每次重生成）。
            # 上抛交由调用方决定，成功返回必须与「已持久」一致。
            logger.error(f"合规报告保存失败: {json_path} ({e})")
            raise

    def export_csv(self, report: dict[str, Any]) -> str:
        """将交易概览导出为 CSV 字符串."""
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["instrument_id", "net_qty", "total_amount", "trade_count"])
        summary = report.get("trading_summary", {})
        if summary.get("error") or summary.get("available") is False:
            raise ValueError(f"交易概览不可用: {summary.get('error', '读取失败')}")
        instruments = summary.get("instruments", {})
        for inst_id, data in instruments.items():
            writer.writerow(
                [
                    inst_id,
                    data.get("net_qty", 0),
                    data.get("total_amount", 0),
                    data.get("trade_count", 0),
                ]
            )
        return output.getvalue()

    def export_html(self, report: dict[str, Any]) -> str:
        """将合规报告导出为简单 HTML."""
        ts = report.get("trading_summary", {})
        re = report.get("risk_events", {})
        au = report.get("audit_summary", {})

        def display(summary: dict[str, Any], key: str) -> str:
            if summary.get("error") or summary.get("available") is False:
                return "不可用"
            value = summary.get(key)
            return "不可用" if value is None else html_mod.escape(str(value))

        def failure_note(summary: dict[str, Any]) -> str:
            if summary.get("error") or summary.get("available") is False:
                return (
                    '<p style="color:#b00">数据不可用: '
                    + html_mod.escape(str(summary.get("error", "读取失败")))
                    + "</p>"
                )
            return ""

        rows = ""
        for inst_id, data in ts.get("instruments", {}).items():
            rows += f"<tr><td>{html_mod.escape(str(inst_id))}</td><td>{data.get('net_qty', 0)}</td><td>{data.get('total_amount', 0)}</td><td>{data.get('trade_count', 0)}</td></tr>"
        cmd_rows = ""
        for cmd, count in au.get("commands", {}).items():
            cmd_rows += f"<tr><td>{html_mod.escape(str(cmd))}</td><td>{count}</td></tr>"
        cb = re.get("circuit_breaker") or {}
        dl = re.get("daily_loss") or {}
        risk_note = (
            '<p style="color:#b00">守卫快照未接线, 风控事件段不可用 (guard_snapshot_not_wired)</p>'
            if re.get("available") is False
            else ""
        )
        return f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><title>合规报告 {html_mod.escape(str(report.get("trade_date", "")))}</title>
<style>body{{font-family:sans-serif;margin:2em}}table{{border-collapse:collapse;width:100%}}th,td{{border:1px solid #ddd;padding:8px;text-align:left}}th{{background:#f5f5f5}}</style>
</head><body>
<h1>合规报告 — {html_mod.escape(str(report.get("trade_date", "")))}</h1>
<h2>交易概览</h2>
{failure_note(ts)}
<p>总成交: {display(ts, "total_trades")} 笔 | 买入金额: {display(ts, "total_buy_amount")} | 卖出金额: {display(ts, "total_sell_amount")} | 手续费: {display(ts, "total_commission")}</p>
<table><tr><th>标的</th><th>净持仓</th><th>总金额</th><th>成交笔数</th></tr>{rows}</table>
<h2>风控事件</h2>
{risk_note}
<p>熔断器: {html_mod.escape(str(cb.get("state", "N/A")))} | 日内亏损触发: {html_mod.escape(str(dl.get("triggered", "N/A")))}</p>
<h2>审计摘要</h2>
{failure_note(au)}
<p>总命令数: {display(au, "total_commands")}</p>
<table><tr><th>命令</th><th>次数</th></tr>{cmd_rows}</table>
<p>生成时间: {html_mod.escape(str(report.get("generated_at_iso", "")))}</p>
</body></html>"""

    def list_reports(self) -> list[dict[str, Any]]:
        """列出所有已保存的合规报告."""
        reports: list[dict[str, Any]] = []
        for f in sorted(self._report_dir.glob("compliance_*.json")):
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
                summary = data.get("trading_summary", {})
                available = (
                    not summary.get("error")
                    and summary.get("available") is not False
                    and summary.get("total_trades") is not None
                )
                reports.append(
                    {
                        "trade_date": data.get("trade_date", ""),
                        "generated_at_iso": data.get("generated_at_iso", ""),
                        "total_trades": summary.get("total_trades") if available else None,
                        "available": available,
                        "reason": "" if available else str(summary.get("error", "交易概览未提供")),
                    }
                )
            except Exception:
                logger.debug("加载报告文件失败 (跳过): %s", f.name, exc_info=True)
        return reports


_GLOBAL_REPORT: ComplianceReport | None = None
# A-11 收敛 (2026-05-09): 全局单例改双重检查 + Lock, 与 price_limit_tracker / nav_estimator 等
# 已收敛单例对齐, 防止多线程首次初始化时构造两次 ComplianceReport.
_GLOBAL_REPORT_LOCK = threading.Lock()


def get_compliance_report() -> ComplianceReport:
    global _GLOBAL_REPORT
    if _GLOBAL_REPORT is None:
        with _GLOBAL_REPORT_LOCK:
            if _GLOBAL_REPORT is None:
                _GLOBAL_REPORT = ComplianceReport()
    return _GLOBAL_REPORT


__all__ = [
    "ComplianceReport",
    "get_compliance_report",
]
