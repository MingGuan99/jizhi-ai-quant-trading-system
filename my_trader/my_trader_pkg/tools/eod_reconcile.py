"""日终对账工具 — 收盘后全量订单状态对账.

由 本机进程 timer (hx-eod-reconcile.timer) 在交易日 15:10 自动触发，
也可手动执行：python -m my_trader_pkg.tools.eod_reconcile

功能：
1. 读取当日 ``DailyTradeJournal`` 中累积的全量本地交易流水（默认按 CN 当日过滤）
2. 自动加载开盘持仓基线（若存在），启用绝对持仓对账
3. **自动发现**当日柜台成交/持仓 dump 与本地 NAV/PnL dump（由 HFT Engine
   ``eod_dump_loop`` 落盘到 ``eod.report_dir``），做柜台交叉验证；显式 CLI
   参数优先于自动发现
4. 通过 ``EodReconciler`` 生成对账 Markdown 报告
5. 把报告落到 ``_EOD_REPORT_DIR``，并把摘要打到 stdout / 日志

用法::

    # 本机进程 timer / 计划任务自动触发（自动发现当日 dump + 当日过滤）
    python -m my_trader_pkg.tools.eod_reconcile

    # 手动注入柜台数据做交叉验证（覆盖自动发现）
    python -m my_trader_pkg.tools.eod_reconcile --counterparty-trades trades.json
    python -m my_trader_pkg.tools.eod_reconcile --counterparty-positions positions.json

    # 指定对账日期（默认 Asia/Shanghai 当日）/ 或显式全历史
    python -m my_trader_pkg.tools.eod_reconcile --date 20260710
    python -m my_trader_pkg.tools.eod_reconcile --all-history

    # 打印报告到 stdout（不落盘）
    python -m my_trader_pkg.tools.eod_reconcile --stdout

历史踩坑：
- 旧版本曾 ``from persistence import PersistenceManager`` 调一个不存在的类，
  导致 本机进程 timer 每天 15:10 都报 ImportError 静默失败，日终对账实际
  从未跑过——任何柜台/本地不一致都不会被发现.
  （PR #274），被 PR #613 误删 → 本机进程 自动路径「六/七、柜台交叉验证」恒跳过。
  现改在本文件 ``main()`` 内实现（单一权威源）：跨平台（Windows MiniQMT 计划
  任务不走 .sh 也生效）且可被 pytest 锁死防再回归.
- audit/#275 P0-8: ``reload_from_db()`` 不传 ``trade_date`` 会把 SQLite 全部
  历史成交压回内存 → 柜台交叉验证 check 5-8 永远假红。现默认按 CN 当日过滤.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any, cast

_project_root = Path(__file__).resolve().parents[2]
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from my_trader_pkg.common.tz_utils import CN_TZ, now_cn

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("eod_reconcile")


def _default_trade_date() -> str:
    """默认对账日 = Asia/Shanghai 当日, ``YYYY-MM-DD``.

    A 股交易日按 CN 民用日界切日, 不能用服务器本地 TZ / UTC —— 与
    ``eod_dump._resolve_date_str`` / ``DailyTradeJournal._trade_date_window_ns``
    同一口径 (audit/#275 L-2).
    """
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().strftime("%Y-%m-%d")


def run_reconcile(
    counterparty_trades: list[dict[str, Any]] | None = None,
    counterparty_positions: dict[str, dict[str, Any]] | None = None,
    opening_baseline: dict[str, dict[str, Any]] | None = None,
    local_nav: float | None = None,
    local_pnl: float | None = None,
    counterparty_asset: dict[str, Any] | None = None,
    counterparty_pnl: dict[str, Any] | None = None,
    stdout: bool = False,
    trade_date: str | None = "AUTO",
    snapshot_notes: list[str] | None = None,
) -> dict[str, object]:
    """生成对账报告并保存.

    Args:
        counterparty_trades: 柜台侧的成交流水列表
        counterparty_positions: 柜台侧的持仓数据
        opening_baseline: 开盘持仓基线（若为 None 则自动从磁盘加载）
        stdout: True 时把报告同时打印到 stdout
        trade_date: ``YYYY-MM-DD``。``"AUTO"``（默认）= Asia/Shanghai 当日;
            ``None`` = 显式全历史（向后兼容, 多日 journal 下柜台交叉验证
            会假红, 仅排障用）。

    Returns:
        ``{summary, report_path}`` 摘要
    """
    from my_trader_pkg.reconciliation.eod_reconciliation import EodReconciler, get_daily_journal

    # audit/#275 P0-8: 默认按 CN 当日过滤 reload —— 否则 journal DB 里的
    # 历史 N 天成交全部压回内存, 与「仅当日」的柜台 dump 交叉验证必假红
    # (本地笔数/量=全历史 vs 柜台=当日), 真实漂移被 CRITICAL 噪声淹没。
    if trade_date == "AUTO":
        trade_date = _default_trade_date()

    journal = get_daily_journal()
    restored = journal.reload_from_db(trade_date=trade_date)
    if restored > 0:
        logger.info(
            "从 SQLite 恢复了 %d 笔成交记录 (trade_date=%s)",
            restored,
            trade_date or "全历史",
        )

    reconciler = EodReconciler(journal)
    # F-05 (2026-09-15 审计): 报告日与公司行为过滤日同源 —— 不声明时 reconciler
    # 回退 CN 当日; ``--date`` 回补历史日须显式声明, 否则会把**当日**公司行为的
    # 数量变动叠加到历史日的期望持仓上（反向错配, 同样产生假红）。
    reconciler.set_reconcile_date(trade_date)

    if counterparty_trades is not None:
        reconciler.set_counterparty_trades(counterparty_trades)
        logger.info("已注入柜台成交数据: %d 笔", len(counterparty_trades))

    if counterparty_positions is not None:
        reconciler.set_counterparty_positions(counterparty_positions)
        logger.info("已注入柜台持仓数据: %d 个标的", len(counterparty_positions))

    # BUG-XTA-106 (XTA round1 审计 2026-08-19): 柜台资产注入 —— 此前
    # set_counterparty_asset 生产零调用，_add_asset_check 恒跳过，可用/冻结
    # 资金从未与柜台对账。dump 侧由 engine_assembly 收盘窗口
    # eod_dump.dump_counterparty_asset() 产出。
    if counterparty_asset is not None:
        reconciler.set_counterparty_asset(counterparty_asset)
        logger.info(
            "已注入柜台资产: total_asset=%.2f",
            float(counterparty_asset.get("total_asset", 0.0) or 0.0),
        )

    if opening_baseline is not None:
        reconciler.set_opening_positions(opening_baseline)
        logger.info("已注入开盘持仓基线: %d 个标的", len(opening_baseline))
    else:
        # 基线文件名按对账日定位（trade_date=None 全历史模式退回当日基线）
        _baseline_ds = trade_date.replace("-", "") if trade_date else None
        loaded = reconciler.load_opening_baseline(date_str=_baseline_ds)
        if loaded:
            logger.info("已自动加载开盘持仓基线: %d 个标的", len(loaded))
        else:
            _alert_opening_baseline_missing()

    # C-4 §1/§6: 注入本地 NAV 与当日盈亏（从 eod_local_nav_pnl_YYYYMMDD.json dump 读取）
    if local_nav is not None:
        reconciler.set_local_nav(local_nav)
        # 注: %-格式化不支持 ",", "%,.2f" 会抛 ValueError 被 logging 吞掉 → 日志丢失
        # (自动发现接通后该行每交易日必走, 审计 PR #1902 P2 顺手修复)。
        logger.info("已注入本地 NAV: %.2f", local_nav)
    if local_pnl is not None:
        reconciler.set_local_pnl(local_pnl)
        logger.info("已注入本地当日盈亏: %.2f", local_pnl)

    # DQ-XTA-12 (2026-08-19): 柜台盈亏注入 —— 此前 set_counterparty_pnl
    # 生产零调用, _add_pnl_check 恒跳过。dump 侧 eod_dump.dump_counterparty_pnl
    # 产出 (自算当日盈亏为主 + 柜台字段对照, 见方案 §7.1-③), 此处接线。
    if counterparty_pnl is not None:
        reconciler.set_counterparty_pnl(counterparty_pnl)
        logger.info(
            "已注入柜台盈亏: total_pnl=%.2f float_pnl=%.2f",
            float(counterparty_pnl.get("total_pnl", 0.0) or 0.0),
            float(counterparty_pnl.get("float_pnl", 0.0) or 0.0),
        )

    report = reconciler.generate_report()
    if snapshot_notes:
        report += "\n\n" + "\n".join(snapshot_notes) + "\n"

    # P0-9: 失败检测 + 告警接入
    failures = reconciler.get_check_failures()
    critical_failures = [f for f in failures if f.get("level") == "critical"]
    has_critical_drift = bool(critical_failures)

    if has_critical_drift:
        from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

        # N-5: title 不含项数，避免项数变化绕过 (category,title) 5min dedup 刷屏
        title = "EOD 对账漂移告警"
        message = f"检测到 {len(critical_failures)} 项 CRITICAL 漂移:\n"
        message += "\n".join(f"- {f['description']}" for f in critical_failures)
        try:
            _send_alert(
                title=title,
                message=message,
                level="critical",
                category="eod_reconcile",
            )
        except Exception as e:
            # N-6: 告警通道全不可达时落地 fallback 文件，不静默丢失
            # Arch-01 P0-02: MT_EOD_REPORT_DIR 已注册到 schema (eod.report_dir),
            # 复用 _dump_dir() 走 ConfigManager 统一收敛 (与写侧 eod_dump_loop 同源).
            report_dir = _dump_dir()
            ts = now_cn().strftime("%Y%m%d_%H%M%S")
            fallback_path = report_dir / f"eod_alert_failed_{ts}.txt"
            try:
                fallback_path.write_text(
                    f"告警发送失败: {e}\n\n{message}",
                    encoding="utf-8",
                )
                logger.error("告警通道不可达, 已落地 fallback: %s", fallback_path)
            except Exception as fe:
                logger.error("fallback 文件写入失败: %s", fe)

    if stdout:
        print(report)

    report_path = reconciler.save_report(report)
    summary = journal.get_summary()
    logger.info(
        "EOD 对账完成: 成交=%d 标的=%d 报告=%s",
        summary.get("trade_count", 0),
        summary.get("instrument_count", 0),
        report_path,
    )
    return {
        "summary": summary,
        "report_path": report_path,
        "report": report,
        "has_critical_drift": has_critical_drift,
        "failures": failures,
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="日终对账 — 收盘后全量订单状态对账",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--counterparty-trades",
        type=Path,
        default=None,
        metavar="PATH",
        help="柜台成交流水 JSON 文件路径",
    )
    parser.add_argument(
        "--counterparty-positions",
        type=Path,
        default=None,
        metavar="PATH",
        help="柜台持仓数据 JSON 文件路径",
    )
    parser.add_argument(
        "--opening-baseline",
        type=Path,
        default=None,
        metavar="PATH",
        help="开盘持仓基线 JSON 文件路径（默认自动从 logs/ 加载当日基线）",
    )
    parser.add_argument(
        "--local-nav-pnl",
        type=Path,
        default=None,
        metavar="PATH",
        help="本地 NAV/盈亏 JSON 文件路径（由 eod_dump.dump_local_nav_pnl 产出）",
    )
    parser.add_argument(
        "--counterparty-asset",
        type=Path,
        default=None,
        metavar="PATH",
        help="柜台资产 JSON 文件路径（由 eod_dump.dump_counterparty_asset 产出）",
    )
    parser.add_argument(
        "--counterparty-pnl",
        type=Path,
        default=None,
        metavar="PATH",
        help="柜台盈亏 JSON 文件路径（由 eod_dump.dump_counterparty_pnl 产出）",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        metavar="YYYYMMDD",
        help="对账日期（默认 Asia/Shanghai 当日）；同时决定 journal 过滤日与自动发现的 dump 文件名",
    )
    parser.add_argument(
        "--all-history",
        action="store_true",
        help="不按日期过滤 journal（排障用；多日历史下柜台交叉验证会假红）",
    )
    parser.add_argument(
        "--no-auto-discover",
        action="store_true",
        help="禁用当日柜台/NAV dump 文件自动发现（只用显式 CLI 参数）",
    )
    parser.add_argument(
        "--stdout",
        action="store_true",
        help="同时将报告打印到 stdout",
    )
    parser.add_argument(
        "--ack",
        type=str,
        default=None,
        metavar="YYYYMMDD",
        help="人工 ACK 指定交易日的 EOD critical 漂移（复盘处置后解除次日实盘启动阻断）",
    )
    parser.add_argument(
        "--by",
        type=str,
        default="manual",
        metavar="NAME",
        help="ACK 操作人（写入 ack 文件 acked_by 字段）",
    )
    return parser.parse_args()


def _load_json(path: Path, label: str) -> Any:
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        logger.error("%s 文件不存在: %s", label, path)
        sys.exit(2)
    except json.JSONDecodeError as e:
        logger.error("%s JSON 解析失败: %s, err=%s", label, path, e)
        sys.exit(2)


def _dump_dir() -> Path:
    """柜台/NAV dump 所在目录 —— 与写侧 ``engine_assembly.eod_dump_loop`` 同源:
    ``configs.eod.report_dir``（env ``MT_EOD_REPORT_DIR``）。解析失败必须拒绝，
    不得把生产写入静默落到当前工作目录。"""
    from my_trader_pkg.reconciliation.eod_reconciliation import _get_report_dir

    return Path(_get_report_dir())


def _alert_opening_baseline_missing() -> None:
    """R10-A-2（2026-09-22 第十轮复核）：开盘持仓基线缺失补主动告警。

    基线是「开盘基线+日内净变动=柜台持仓」绝对持仓核对的锚；缺失时该核对
    静默退化为方向冲突检查，此前仅 reconciler 内部 INFO 日志，运维不可见
    （对照：柜台五类 dump 缺失已有 send_alert, R2F-405）。告警通道故障不得
    影响对账主链路（与 dump 缺失告警同语义：try/except 吞掉）。
    """
    logger.warning("开盘持仓基线缺失（绝对持仓核对将退化为方向检查）")
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

        _send_alert(
            title="EOD 开盘持仓基线缺失",
            message="当日开盘持仓基线未找到（绝对持仓核对退化为方向检查，对账覆盖面坍缩）",
            # 24h 审计清偿（2026-09-22）：本任务唯一自动触发时刻是 15:25（调度槽），
            # 晚于告警时段窗（ALERT_SESSION_WINDOWS 止于 15:05）—— level=warning 会被
            # AlertNotifier「非交易时段静默」整条吞掉（不推渠道、不落 fallback），告警
            # 在其唯一路径上不可达。critical 不受时段静默（与本文件 :192 漂移告警同级）。
            level="critical",
            category="eod",
        )
    except Exception:
        logger.debug("基线缺失 send_alert 失败 (non-fatal)", exc_info=True)


def _auto_discover_dump(args: argparse.Namespace, ds: str) -> tuple[dict[str, Any], dict[str, str]]:
    """S-011: 自动发现当日 dump 文件, 填充未显式给出的 CLI 参数（原地改 args）.

    HFT Engine ``eod_dump_loop`` 在收盘窗口把柜台成交/持仓与本地 NAV/PnL 落盘到
    ``eod.report_dir``；本函数让 本机进程 timer / Windows 计划任务的**无参调用**
    也能拿到柜台交叉验证（六/七节）与 NAV/PnL 对账（八/九节）。

    - 显式 CLI 参数优先（不覆盖）。
    - 文件缺失只 WARN + 跳过对应章节（与 PR #274 的 shell 版语义一致），不失败。
      移到 Python 后跨平台生效且被 pytest 锁死。
    """
    import hashlib
    from datetime import datetime

    snapshots: dict[str, Any] = {}
    capture_times: dict[str, str] = {}

    def read_snapshot(path: Path, kind: str) -> Any:
        try:
            meta_path = path.with_suffix(".meta.json")
            first = meta_path.read_bytes()
            data = path.read_bytes()
            second = meta_path.read_bytes()
            meta = json.loads(first)
            captured = datetime.fromisoformat(meta["snapshot_ts_iso"])
            if (
                first != second
                or meta.get("date") != ds
                or meta.get("source") != f"xtquant.query_counterparty_{kind}"
                or meta.get("query_status") != "SUCCESS"
                or meta.get("data_sha256") != hashlib.sha256(data).hexdigest()
                or captured.tzinfo is None
                or captured.astimezone(CN_TZ).strftime("%Y%m%d") != ds
            ):
                raise ValueError("元数据、捕获日期或数据摘要不匹配")
            payload = json.loads(data)
            expected = list if kind == "trades" else dict
            if not isinstance(payload, expected):
                raise ValueError("数据结构错误")
            capture_times[f"counterparty_{kind}"] = meta["snapshot_ts_iso"]
            return payload
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise RuntimeError(f"柜台快照不确定: {path.name}") from exc

    d = _dump_dir()
    for attr, fname, section in (
        ("counterparty_trades", f"eod_counterparty_trades_{ds}.json", "六、柜台交叉验证"),
        (
            "counterparty_positions",
            f"eod_counterparty_positions_{ds}.json",
            "七、柜台持仓交叉验证",
        ),
        ("local_nav_pnl", f"eod_local_nav_pnl_{ds}.json", "NAV/盈亏对账"),
        (
            "counterparty_asset",
            f"eod_counterparty_asset_{ds}.json",
            "资产总值对账",
        ),
        (
            "counterparty_pnl",
            f"eod_counterparty_pnl_{ds}.json",
            "柜台盈亏对账",
        ),
    ):
        # DQ-XTA-12 追修 (2026-08-19): 缺省 None —— 调用方传入的 Namespace 可能
        # 不含新增参数 (SimpleNamespace 测试替身 / 旧调用方), 无默认值 getattr
        # 会 AttributeError 整链炸断; 缺属性等价于未显式给出。
        if getattr(args, attr, None) is not None:
            continue  # 显式参数优先
        path = d / fname
        kind = {"counterparty_trades": "trades", "counterparty_positions": "positions"}.get(attr)
        available = path.is_file()
        if kind is not None and (available or path.with_suffix(".meta.json").is_file()):
            snapshots[attr] = read_snapshot(path, kind)
            available = True
        if available:
            setattr(args, attr, path)
            logger.info("已自动发现当日 dump: %s", path)
        else:
            logger.warning("未发现当日 dump %s（%s 将跳过）", path, section)
            # R2F-405（2026-08-17）：缺失仍 WARN + 跳节 + exit 0（防「柜台失败
            # ≠无成交」被误报成对账红），但补主动告警——连续 N 天柜台查询
            # 失败时「本地日志和自己比」的假健康必须运维可见（引擎侧 eod_dump
            # 失败只记引擎进程日志，本工具进程汇聚不到）。告警通道故障不得
            # 影响对账主链路（suppress）。
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

                _send_alert(
                    title=f"EOD 对账覆盖缺失: {section}",
                    message=f"当日 dump 未发现: {path}（{section} 将跳过，对账覆盖面坍缩）",
                    # 同上（2026-09-22）：任务在 15:25 跑，warning 必被非交易时段
                    # 静默吞掉 —— 升 critical 保必达。
                    level="critical",
                    category="eod",
                )
            except Exception:
                logger.debug("dump 缺失 send_alert 失败 (non-fatal)", exc_info=True)
    return snapshots, capture_times


def main() -> None:
    args = _parse_args()

    # DQ-XTC-039（2026-08-19）: ACK 模式 —— 复盘处置后解除指定交易日的
    # 实盘启动阻断（eod_drift_gate.acknowledge_drift 落 ack 文件）。
    if args.ack:
        from my_trader_pkg.reconciliation.eod_drift_gate import acknowledge_drift

        ack = acknowledge_drift(args.ack.replace("-", ""), acked_by=args.by)
        logger.info("EOD 漂移 ACK 已落盘: %s (by=%s)", ack, args.by)
        return

    # 对账日: 默认 Asia/Shanghai 当日; --date 显式指定。ds=YYYYMMDD(dump 文件名),
    # trade_date=YYYY-MM-DD(journal 过滤), 必须同源否则两侧错日。
    if args.date is not None:
        ds = args.date.replace("-", "")
        from datetime import datetime as _dt

        try:
            _dt.strptime(ds, "%Y%m%d").replace(tzinfo=CN_TZ)
        except ValueError:
            logger.error("--date 格式无效 (期望 YYYYMMDD): %r", args.date)
            sys.exit(2)
    else:
        ds = _default_trade_date().replace("-", "")
    trade_date: str | None = f"{ds[:4]}-{ds[4:6]}-{ds[6:8]}"
    if args.all_history:
        trade_date = None

    snapshots: dict[str, Any] = {}
    capture_times: dict[str, str] = {}
    if not args.no_auto_discover:
        try:
            snapshots, capture_times = _auto_discover_dump(args, ds)
        except RuntimeError as exc:
            logger.error("本次柜台快照不确定: %s", exc)
            sys.exit(2)
    snapshot_notes: list[str] = []
    for attr in ("counterparty_trades", "counterparty_positions"):
        path = getattr(args, attr, None)
        if path is None:
            continue
        captured = capture_times.get(attr)
        if captured is None:
            # 显式历史输入不要求新元数据，仅展示其原捕获时间，不将它升级为本次查询。
            try:
                from datetime import datetime

                meta = json.loads(Path(path).with_suffix(".meta.json").read_bytes())
                declared = (
                    meta.get("snapshot_ts_iso")
                    if isinstance(meta, dict) and meta.get("query_status") != "UNKNOWN"
                    else None
                )
                captured = (
                    declared
                    if isinstance(declared, str)
                    and datetime.fromisoformat(declared).tzinfo is not None
                    else None
                )
            except (OSError, ValueError):
                captured = None
        snapshot_notes.append(
            f"柜台快照 {attr} 捕获时间：{captured or '未提供'}；"
            "本报告判定该捕获快照漂移，不证明最新查询尝试成功。"
        )

    counterparty_trades = None
    counterparty_positions = None
    opening_baseline = None
    local_nav = None
    local_pnl = None
    counterparty_asset: dict[str, Any] | None = None

    if args.counterparty_trades is not None:
        data = (
            snapshots["counterparty_trades"]
            if "counterparty_trades" in snapshots
            else _load_json(args.counterparty_trades, "柜台成交数据")
        )
        if isinstance(data, list):
            counterparty_trades = data
        else:
            logger.error("柜台成交数据应为 JSON 数组")
            sys.exit(2)

    if args.counterparty_positions is not None:
        data = (
            snapshots["counterparty_positions"]
            if "counterparty_positions" in snapshots
            else _load_json(args.counterparty_positions, "柜台持仓数据")
        )
        if isinstance(data, dict):
            counterparty_positions = data
        else:
            logger.error("柜台持仓数据应为 JSON 对象")
            sys.exit(2)

    if args.opening_baseline is not None:
        data = _load_json(args.opening_baseline, "开盘持仓基线")
        if isinstance(data, dict):
            positions = data.get("positions", data)
            opening_baseline = positions
        else:
            logger.error("开盘持仓基线格式无效")
            sys.exit(2)

    if args.local_nav_pnl is not None:
        data = _load_json(args.local_nav_pnl, "本地 NAV/盈亏")
        if isinstance(data, dict):
            nav_val = data.get("nav")
            local_nav = float(nav_val) if nav_val is not None else None
            pnl_val = data.get("total_pnl")
            local_pnl = float(pnl_val) if pnl_val is not None else None
            logger.info(
                "已从 %s 读取本地 NAV/PnL: nav=%s total_pnl=%s",
                args.local_nav_pnl,
                local_nav,
                local_pnl,
            )
        else:
            logger.error("本地 NAV/盈亏 格式无效（应为 JSON 对象）")
            sys.exit(2)

    if args.counterparty_asset is not None:
        data = _load_json(args.counterparty_asset, "柜台资产")
        if isinstance(data, dict):
            counterparty_asset = data
        else:
            logger.error("柜台资产格式无效（应为 JSON 对象）")
            sys.exit(2)

    counterparty_pnl: dict[str, Any] | None = None
    if args.counterparty_pnl is not None:
        data = _load_json(args.counterparty_pnl, "柜台盈亏")
        if isinstance(data, dict):
            counterparty_pnl = data
        else:
            logger.error("柜台盈亏格式无效（应为 JSON 对象）")
            sys.exit(2)

    logger.info("=== 日终对账开始 (trade_date=%s) ===", trade_date or "全历史")
    try:
        result = run_reconcile(
            counterparty_trades=counterparty_trades,
            counterparty_positions=counterparty_positions,
            opening_baseline=opening_baseline,
            local_nav=local_nav,
            local_pnl=local_pnl,
            counterparty_asset=counterparty_asset,
            counterparty_pnl=counterparty_pnl,
            stdout=args.stdout,
            trade_date=trade_date,
            snapshot_notes=snapshot_notes,
        )
    except Exception as exc:
        logger.exception("日终对账失败: %s", exc)
        sys.exit(1)
    logger.info("=== 日终对账结束 ===")

    # DQ-XTC-039（2026-08-19）: 落盘漂移状态供引擎启动闸消费（原子写）。
    from my_trader_pkg.reconciliation.eod_drift_gate import write_drift_status

    _failures = cast(list[dict[str, Any]], result.get("failures") or [])
    _critical_n = sum(1 for f in _failures if f.get("level") == "critical")
    _status = write_drift_status(
        trade_date=ds,
        has_critical_drift=bool(result.get("has_critical_drift")),
        critical_count=_critical_n,
        report_path=str(result.get("report_path") or ""),
    )
    logger.info(
        "EOD 漂移状态已落盘: %s (critical=%s)",
        _status,
        bool(result.get("has_critical_drift")),
    )
    if result.get("has_critical_drift"):
        logger.warning("EOD 对账存在 CRITICAL 漂移，exit 1")
        sys.exit(1)


if __name__ == "__main__":
    main()
