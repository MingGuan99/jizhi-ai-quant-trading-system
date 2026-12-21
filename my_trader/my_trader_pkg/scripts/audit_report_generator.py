"""审计报告生成器

从 SQLite 审计数据库读取 audit_events / audit_daily_metrics，
生成日报 / 周报 / 月报 Markdown 文件。

CLI 用法：
    python audit_report_generator.py daily [--date 2026-07-26] [--db path] [--output dir]
    python audit_report_generator.py weekly [--week 2026-W30] [--db path] [--output dir]
    python audit_report_generator.py monthly [--month 2026-07] [--db path] [--output dir]
"""

from __future__ import annotations

import argparse
import re
import sqlite3
import sys
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

# 兼容源码 checkout 中按脚本路径执行，项目导入须晚于包根自举。
_project_root = Path(__file__).resolve().parents[2]
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from my_trader_pkg.common.tz_utils import cn_trading_day, now_cn

# ── 工具函数 ─────────────────────────────────────────────────────────────────


def _group_by_category(events: list[dict]) -> dict[str, int]:
    """按事件类别分组计数。"""
    counter: Counter = Counter()
    for ev in events:
        counter[ev.get("category", "UNKNOWN")] += 1
    return dict(counter)


def _group_by_severity(events: list[dict]) -> dict[str, int]:
    """按严重程度分组计数。"""
    counter: Counter = Counter()
    for ev in events:
        counter[ev.get("severity", "UNKNOWN")] += 1
    return dict(counter)


def _count_guard_triggers(events: list[dict]) -> int:
    """统计风控 guard 触发次数（category==RISK 且 event 以 GUARD 开头）。"""
    return sum(
        1
        for ev in events
        if ev.get("category") == "RISK" and ev.get("event", "").startswith("GUARD")
    )


def _count_reconcile_diffs(events: list[dict]) -> int:
    """统计对账差异次数（category==RECONCILE）。"""
    return sum(1 for ev in events if ev.get("category") == "RECONCILE")


def _get_anomaly_events(events: list[dict]) -> list[dict]:
    """提取异常事件（ERROR / CRITICAL）。"""
    return [ev for ev in events if ev.get("severity") in ("ERROR", "CRITICAL")]


def _health_score_color(score: float) -> str:
    """健康度评分对应颜色标识。"""
    if score >= 90:
        return "🟢"
    elif score >= 60:
        return "🟡"
    else:
        return "🔴"


def _compute_health_score(events: list[dict]) -> float:
    """根据事件严重程度计算健康度评分。

    满分 100，每个 ERROR 扣 10 分，每个 CRITICAL 扣 25 分。
    """
    if not events:
        return 100.0

    score = 100.0
    for ev in events:
        severity = ev.get("severity", "INFO")
        if severity == "ERROR":
            score -= 10.0
        elif severity == "CRITICAL":
            score -= 25.0

    return max(0.0, min(100.0, score))


# ── 数据库访问 ───────────────────────────────────────────────────────────────


def _date_to_ns(date_str: str) -> int:
    """将 YYYY-MM-DD 日期字符串转为当天 00:00:00 的纳秒时间戳（北京时区）。

    naive timestamp 依赖宿主 TZ：Linux/UTC 宿主上日界偏移 8h，日报归属错日。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ

    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    return int(dt.timestamp() * 1_000_000_000)


def _format_ts_ns(ts_ns: int) -> str:
    """将纳秒时间戳格式化为可读时间字符串（北京时区，与 _date_to_ns 同口径）。"""
    if not ts_ns:
        return ""
    from my_trader_pkg.common.tz_utils import CN_TZ

    return datetime.fromtimestamp(ts_ns / 1e9, tz=CN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _metrics_health_score(m: dict) -> float:
    """从日度指标行计算健康度评分（满分100，ERROR扣10，CRITICAL扣25，WARN扣2）。"""
    score = 100.0
    score -= m.get("critical_count", 0) * 25.0
    score -= m.get("error_count", 0) * 10.0
    score -= m.get("warn_count", 0) * 2.0
    return max(0.0, min(100.0, score))


def _query_events_for_date(db_path: Path, target_date: str) -> list[dict]:
    """查询指定日期的审计事件（基于 ts_ns 范围过滤）。"""
    if not db_path.exists():
        return []

    try:
        start_ns = _date_to_ns(target_date)
        end_ns = start_ns + 86400 * 1_000_000_000
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        cursor = conn.execute(
            """
            SELECT seq, ts_ns, process, trace_id, category, event, severity, payload, created_at_ms
            FROM audit_events
            WHERE ts_ns >= ? AND ts_ns < ?
            ORDER BY ts_ns
            """,
            (start_ns, end_ns),
        )
        rows = [dict(row) for row in cursor.fetchall()]
        conn.close()
        return rows
    except (sqlite3.OperationalError, sqlite3.DatabaseError):
        return []


def _query_events_in_range(db_path: Path, start_date: str, end_date: str) -> list[dict]:
    """查询日期范围内的审计事件（基于 ts_ns 范围过滤）。"""
    if not db_path.exists():
        return []

    try:
        start_ns = _date_to_ns(start_date)
        end_ns = _date_to_ns(end_date)
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        cursor = conn.execute(
            """
            SELECT seq, ts_ns, process, trace_id, category, event, severity, payload, created_at_ms
            FROM audit_events
            WHERE ts_ns >= ? AND ts_ns < ?
            ORDER BY ts_ns
            """,
            (start_ns, end_ns),
        )
        rows = [dict(row) for row in cursor.fetchall()]
        conn.close()
        return rows
    except (sqlite3.OperationalError, sqlite3.DatabaseError):
        return []


def _query_daily_metrics(db_path: Path, start_date: str, end_date: str) -> list[dict]:
    """查询日期范围内的日度指标（对齐 v17 schema）。"""
    if not db_path.exists():
        return []

    try:
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        cursor = conn.execute(
            """
            SELECT trade_date, category, event_count, warn_count,
                   error_count, critical_count, cancel_rate, slippage_ewma_bps,
                   reconcile_mismatch_count, guard_breach_count, updated_at_ms
            FROM audit_daily_metrics
            WHERE trade_date >= ? AND trade_date <= ?
            ORDER BY trade_date
            """,
            (start_date, end_date),
        )
        rows = [dict(row) for row in cursor.fetchall()]
        conn.close()
        return rows
    except (sqlite3.OperationalError, sqlite3.DatabaseError):
        return []


# ── 日报生成器 ───────────────────────────────────────────────────────────────


class DailyReportGenerator:
    """审计日报生成器。"""

    def __init__(self, db_path: Path, output_dir: Path) -> None:
        self._db_path = Path(db_path)
        self._output_dir = Path(output_dir)

    def generate(self, date_str: str | None = None) -> Path:
        """生成日报，返回输出文件路径。"""
        if date_str is None:
            date_str = cn_trading_day().strftime("%Y-%m-%d")

        # 确保输出目录存在
        month_dir = self._output_dir / date_str[:7]  # YYYY-MM
        month_dir.mkdir(parents=True, exist_ok=True)

        day_part = date_str[8:]  # DD
        output_path = month_dir / f"daily_audit_{day_part}.md"

        # 查询数据
        events = _query_events_for_date(self._db_path, date_str)

        # 生成报告
        content = self._render_report(date_str, events)
        output_path.write_text(content, encoding="utf-8")
        return output_path

    def _render_report(self, date_str: str, events: list[dict]) -> str:
        """渲染日报 Markdown。"""
        lines: list[str] = []
        lines.append(f"# 审计日报 {date_str}")
        lines.append("")
        lines.append("---")
        lines.append("")

        if not events:
            lines.append("> 当日无数据")
            lines.append("")
            return "\n".join(lines)

        # 概览
        lines.append("## 概览")
        lines.append("")
        lines.append("| 指标 | 数值 |")
        lines.append("|------|------|")
        lines.append(f"| 总事件数 | {len(events)} |")

        guard_triggers = _count_guard_triggers(events)
        reconcile_diffs = _count_reconcile_diffs(events)
        health_score = _compute_health_score(events)

        lines.append(f"| Guard 触发 | {guard_triggers} |")
        lines.append(f"| 对账差异 | {reconcile_diffs} |")
        lines.append(f"| 健康度 | {_health_score_color(health_score)} {health_score:.1f} |")
        lines.append("")

        # 事件类别分布
        lines.append("## 事件类别分布")
        lines.append("")
        category_dist = _group_by_category(events)
        lines.append("| 类别 | 数量 |")
        lines.append("|------|------|")
        for cat, count in sorted(category_dist.items()):
            lines.append(f"| {cat} | {count} |")
        lines.append("")

        # 严重程度分布
        lines.append("## 严重程度分布")
        lines.append("")
        severity_dist = _group_by_severity(events)
        lines.append("| 严重程度 | 数量 |")
        lines.append("|----------|------|")
        for sev, count in sorted(severity_dist.items()):
            lines.append(f"| {sev} | {count} |")
        lines.append("")

        # 异常事件
        anomalies = _get_anomaly_events(events)
        lines.append("## 异常事件")
        lines.append("")
        if anomalies:
            lines.append("| 时间 | 类别 | 事件 | 严重程度 |")
            lines.append("|------|------|------|----------|")
            for ev in anomalies:
                created_at = _format_ts_ns(ev.get("ts_ns", 0))
                category = ev.get("category", "")
                event_name = ev.get("event", "")
                severity = ev.get("severity", "")
                lines.append(f"| {created_at} | {category} | {event_name} | {severity} |")
        else:
            lines.append("> 无异常事件")
        lines.append("")

        lines.append("---")
        lines.append("")
        lines.append(f"*报告生成时间: {now_cn().strftime('%Y-%m-%d %H:%M:%S')}*")
        lines.append("")

        return "\n".join(lines)


# ── 周报生成器 ───────────────────────────────────────────────────────────────


class WeeklyReportGenerator:
    """审计周报生成器。"""

    def __init__(self, db_path: Path, output_dir: Path) -> None:
        self._db_path = Path(db_path)
        self._output_dir = Path(output_dir)

    def generate(self, week_str: str) -> Path:
        """生成周报，返回输出文件路径。

        Args:
            week_str: ISO 周格式，如 "2026-W30"
        """
        # 验证格式
        if not self._validate_week_format(week_str):
            raise ValueError(f"无效的周格式: {week_str}，期望格式如 2026-W30")

        year, week_num = self._parse_week(week_str)

        # 计算本周日期范围（周一到周日）
        monday = self._iso_week_to_monday(year, week_num)
        sunday = monday + timedelta(days=6)
        next_monday = monday + timedelta(days=7)

        # 上周范围
        prev_monday = monday - timedelta(days=7)

        # 确保输出目录存在
        self._output_dir.mkdir(parents=True, exist_ok=True)
        output_path = self._output_dir / f"week-{week_num}.md"

        # 查询数据
        this_week_events = _query_events_in_range(
            self._db_path,
            monday.strftime("%Y-%m-%d"),
            next_monday.strftime("%Y-%m-%d"),
        )
        prev_week_events = _query_events_in_range(
            self._db_path,
            prev_monday.strftime("%Y-%m-%d"),
            monday.strftime("%Y-%m-%d"),
        )

        # 查询 metrics
        this_week_metrics = _query_daily_metrics(
            self._db_path,
            monday.strftime("%Y-%m-%d"),
            sunday.strftime("%Y-%m-%d"),
        )

        content = self._render_report(
            week_str,
            this_week_events,
            prev_week_events,
            this_week_metrics,
            monday,
            sunday,
        )
        output_path.write_text(content, encoding="utf-8")
        return output_path

    def _validate_week_format(self, week_str: str) -> bool:
        """验证周格式 YYYY-Wnn。"""
        return bool(re.match(r"^\d{4}-W\d{1,2}$", week_str))

    def _parse_week(self, week_str: str) -> tuple[int, int]:
        """解析周字符串。"""
        parts = week_str.split("-W")
        return int(parts[0]), int(parts[1])

    def _iso_week_to_monday(self, year: int, week: int) -> date:
        """将 ISO 年+周号转为该周周一日期。"""
        # Jan 4 is always in ISO week 1
        jan4 = date(year, 1, 4)
        # Monday of week 1
        week1_monday = jan4 - timedelta(days=jan4.weekday())
        return week1_monday + timedelta(weeks=week - 1)

    def _render_report(
        self,
        week_str: str,
        this_events: list[dict],
        prev_events: list[dict],
        this_metrics: list[dict],
        monday: date,
        sunday: date,
    ) -> str:
        """渲染周报 Markdown。"""
        lines: list[str] = []
        lines.append(f"# 审计周报 {week_str}")
        lines.append("")
        lines.append(f"> 周期: {monday.strftime('%Y-%m-%d')} ~ {sunday.strftime('%Y-%m-%d')}")
        lines.append("")
        lines.append("---")
        lines.append("")

        if not this_events and not this_metrics:
            lines.append("> 本周无数据")
            lines.append("")
            return "\n".join(lines)

        # 记分卡
        lines.append("## 记分卡")
        lines.append("")
        lines.append("| 指标 | 本周 | 上周 | 变化 |")
        lines.append("|------|------|------|------|")

        this_total = len(this_events)
        prev_total = len(prev_events)
        diff_total = this_total - prev_total
        lines.append(f"| 总事件数 | {this_total} | {prev_total} | {diff_total:+d} |")

        this_guards = _count_guard_triggers(this_events)
        prev_guards = _count_guard_triggers(prev_events)
        diff_guards = this_guards - prev_guards
        lines.append(f"| Guard 触发 | {this_guards} | {prev_guards} | {diff_guards:+d} |")

        this_recon = _count_reconcile_diffs(this_events)
        prev_recon = _count_reconcile_diffs(prev_events)
        diff_recon = this_recon - prev_recon
        lines.append(f"| 对账差异 | {this_recon} | {prev_recon} | {diff_recon:+d} |")

        this_anomalies = len(_get_anomaly_events(this_events))
        prev_anomalies = len(_get_anomaly_events(prev_events))
        diff_anomalies = this_anomalies - prev_anomalies
        lines.append(f"| 异常事件 | {this_anomalies} | {prev_anomalies} | {diff_anomalies:+d} |")

        this_health = _compute_health_score(this_events)
        prev_health = _compute_health_score(prev_events)
        lines.append(
            f"| 健康度 | {_health_score_color(this_health)} {this_health:.1f} "
            f"| {_health_score_color(prev_health)} {prev_health:.1f} | - |"
        )
        lines.append("")

        # 周对比
        lines.append("## 周对比分析")
        lines.append("")
        lines.append(f"- **本周**事件量: {this_total}，**上周**事件量: {prev_total}")
        if this_total > prev_total:
            lines.append(f"- 事件量增加 {this_total - prev_total} 条")
        elif this_total < prev_total:
            lines.append(f"- 事件量减少 {prev_total - this_total} 条")
        else:
            lines.append("- 事件量持平")
        lines.append("")

        # 类别分布
        if this_events:
            lines.append("## 事件类别分布")
            lines.append("")
            category_dist = _group_by_category(this_events)
            lines.append("| 类别 | 数量 |")
            lines.append("|------|------|")
            for cat, count in sorted(category_dist.items()):
                lines.append(f"| {cat} | {count} |")
            lines.append("")

        lines.append("---")
        lines.append("")
        lines.append(f"*报告生成时间: {now_cn().strftime('%Y-%m-%d %H:%M:%S')}*")
        lines.append("")

        return "\n".join(lines)


# ── 月报生成器 ───────────────────────────────────────────────────────────────


class MonthlyReportGenerator:
    """审计月报生成器。"""

    def __init__(self, db_path: Path, output_dir: Path) -> None:
        self._db_path = Path(db_path)
        self._output_dir = Path(output_dir)

    def generate(self, month_str: str | None = None) -> Path:
        """生成月报，返回输出文件路径。

        Args:
            month_str: 月份格式 "YYYY-MM"
        """
        if month_str is None:
            month_str = cn_trading_day().strftime("%Y-%m")

        # 验证格式
        if not self._validate_month_format(month_str):
            raise ValueError(f"无效的月份格式: {month_str}，期望格式如 2026-07")

        year, month = self._parse_month(month_str)

        # 确保输出目录存在
        self._output_dir.mkdir(parents=True, exist_ok=True)
        output_path = self._output_dir / f"{month_str}-monthly.md"

        # 计算月份范围
        start_date = f"{month_str}-01"
        end_date = f"{year + 1}-01-01" if month == 12 else f"{year}-{month + 1:02d}-01"

        # 查询数据
        events = _query_events_in_range(self._db_path, start_date, end_date)
        metrics = _query_daily_metrics(self._db_path, start_date, f"{year}-{month:02d}-31")

        content = self._render_report(month_str, events, metrics)
        output_path.write_text(content, encoding="utf-8")
        return output_path

    def _validate_month_format(self, month_str: str) -> bool:
        """验证月份格式 YYYY-MM。"""
        return bool(re.match(r"^\d{4}-\d{2}$", month_str))

    def _parse_month(self, month_str: str) -> tuple[int, int]:
        """解析月份字符串。"""
        parts = month_str.split("-")
        return int(parts[0]), int(parts[1])

    def _render_report(self, month_str: str, events: list[dict], metrics: list[dict]) -> str:
        """渲染月报 Markdown。"""
        lines: list[str] = []
        lines.append(f"# 审计月报 {month_str}")
        lines.append("")
        lines.append("---")
        lines.append("")

        if not events and not metrics:
            lines.append("> 本月无数据")
            lines.append("")
            return "\n".join(lines)

        # 概览
        lines.append("## 月度概览")
        lines.append("")
        lines.append("| 指标 | 数值 |")
        lines.append("|------|------|")
        lines.append(f"| 总事件数 | {len(events)} |")
        lines.append(f"| Guard 触发 | {_count_guard_triggers(events)} |")
        lines.append(f"| 对账差异 | {_count_reconcile_diffs(events)} |")
        lines.append(f"| 异常事件 | {len(_get_anomaly_events(events))} |")
        lines.append("")

        # 健康度评分
        lines.append("## 健康度评分")
        lines.append("")
        if metrics:
            scores = [_metrics_health_score(m) for m in metrics]
            avg_health = sum(scores) / len(scores)
            lines.append("| 指标 | 数值 |")
            lines.append("|------|------|")
            lines.append(f"| 平均健康度 | {_health_score_color(avg_health)} {avg_health:.1f} |")
            lines.append(f"| 统计天数 | {len(metrics)} |")
            min_health = min(scores)
            max_health = max(scores)
            lines.append(f"| 最低健康度 | {min_health:.1f} |")
            lines.append(f"| 最高健康度 | {max_health:.1f} |")
        else:
            health = _compute_health_score(events)
            lines.append(f"- 综合健康度: {_health_score_color(health)} {health:.1f}")
        lines.append("")

        # 每日健康度趋势
        if metrics:
            lines.append("### 每日趋势")
            lines.append("")
            lines.append("| 日期 | 事件数 | 健康度 |")
            lines.append("|------|--------|--------|")
            for m in metrics:
                score = _metrics_health_score(m)
                color = _health_score_color(score)
                lines.append(
                    f"| {m['trade_date']} | {m.get('event_count', 0)} | {color} {score:.1f} |"
                )
            lines.append("")

        # 合规清单
        lines.append("## 合规清单")
        lines.append("")

        critical_events = [ev for ev in events if ev.get("severity") == "CRITICAL"]
        critical_handled = len(critical_events) == 0
        lines.append(
            f"- [{'✅' if critical_handled else '⚠️'}] CRITICAL 事件处理: "
            f"{'无 CRITICAL 事件' if critical_handled else f'{len(critical_events)} 个待处理'}"
        )

        if metrics:
            scores = [_metrics_health_score(m) for m in metrics]
            avg_health = sum(scores) / len(scores)
            health_ok = avg_health >= 80
        else:
            avg_health = _compute_health_score(events)
            health_ok = avg_health >= 80
        lines.append(
            f"- [{'✅' if health_ok else '⚠️'}] 健康度达标: "
            f"{'达标' if health_ok else '未达标'} ({avg_health:.1f}/80.0)"
        )

        guard_count = _count_guard_triggers(events)
        guard_ok = guard_count == 0
        lines.append(
            f"- [{'✅' if guard_ok else '⚠️'}] 风控触发: "
            f"{'无触发' if guard_ok else f'{guard_count} 次触发'}"
        )

        recon_count = _count_reconcile_diffs(events)
        recon_ok = recon_count == 0
        lines.append(
            f"- [{'✅' if recon_ok else '⚠️'}] 对账差异: "
            f"{'无差异' if recon_ok else f'{recon_count} 次差异'}"
        )
        lines.append("")

        # 严重程度分布
        if events:
            lines.append("## 严重程度分布")
            lines.append("")
            severity_dist = _group_by_severity(events)
            lines.append("| 严重程度 | 数量 |")
            lines.append("|----------|------|")
            for sev, count in sorted(severity_dist.items()):
                lines.append(f"| {sev} | {count} |")
            lines.append("")

        lines.append("---")
        lines.append("")
        lines.append(f"*报告生成时间: {now_cn().strftime('%Y-%m-%d %H:%M:%S')}*")
        lines.append("")

        return "\n".join(lines)


# ── CLI 入口 ─────────────────────────────────────────────────────────────────


def main() -> None:
    """CLI 入口。"""
    parser = argparse.ArgumentParser(description="审计报告生成器")
    subparsers = parser.add_subparsers(dest="report_type", help="报告类型")

    # 通用参数
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--db", type=Path, default=Path("data/audit.db"), help="数据库路径")
    common.add_argument("--output", type=Path, default=Path("reports"), help="输出目录")

    # 日报
    daily_parser = subparsers.add_parser("daily", parents=[common], help="生成日报")
    daily_parser.add_argument("--date", type=str, default=None, help="日期 YYYY-MM-DD")

    # 周报
    weekly_parser = subparsers.add_parser("weekly", parents=[common], help="生成周报")
    weekly_parser.add_argument("--week", type=str, required=True, help="周 YYYY-Wnn")

    # 月报
    monthly_parser = subparsers.add_parser("monthly", parents=[common], help="生成月报")
    monthly_parser.add_argument("--month", type=str, default=None, help="月份 YYYY-MM")

    args = parser.parse_args()

    if args.report_type == "daily":
        gen_d = DailyReportGenerator(db_path=args.db, output_dir=args.output)
        path = gen_d.generate(args.date)
        print(f"日报已生成: {path}")
    elif args.report_type == "weekly":
        gen_w = WeeklyReportGenerator(db_path=args.db, output_dir=args.output)
        path = gen_w.generate(args.week)
        print(f"周报已生成: {path}")
    elif args.report_type == "monthly":
        gen_m = MonthlyReportGenerator(db_path=args.db, output_dir=args.output)
        path = gen_m.generate(args.month)
        print(f"月报已生成: {path}")
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
