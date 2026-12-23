"""采集数据质量门禁 (采集 SPEC §14.3 落地形态) —— 源健康度达标率 + 水位新鲜度.

静态度量 (幂等键档位/接线率) 已入 quality_ratchet; 本脚本补**运行时数据面**:
- 达标率: 先按近期交易日、发行形态和任务合同列出应采来源，再核槽、调用与实际入库。
  自然日任务继续计入休市日，日历不可证时阻断。
- 新鲜度: watermark_date 型活跃源水位距今天数 > 4 → FAIL (日历日口径,
  长假由 4 天窗吸收; 周更源 ths_concept 不在此列); 季度披露源
  (fund_hold/gdhs) 预算非常数 —— 按「下一报告期法定保守可得日 + 截止后
  吸收窗」随水位报告期动态推导 (fetchers_c5.quarterly_watermark_budget),
  新报告期截止日前水位停在上一报告期末属节奏内;
- 断供豁免: ``configs/intel_outage_allowlist.toml`` 登记的 (source_id × 日期窗)
  断供期, 达标率与新鲜度双双剔除并打 [EXEMPT] 留痕(不静默放行); 窗口外 fail
  照拦 —— 独立健康检查明确区分已登记断供, 也不吞窗外的真实质量失败。
执行面: 本 CLI 证明指定数据目标的运行健康，不证明代码合同。
local_gate 的硬门禁项 intel-data-quality 只实跑本检查器及源注册表的离线合同测试，
其 PASS 不代表生产达标率、水位或业务准入已通过。生产运维检查须先从当前已安装
profile/STATE 解析权威目标，再显式传入 --data-dir；未实跑记 NOT_VERIFIED，业务保持
DRAIN，不得用默认 legacy 库的结果代表生产健康。未显式指定目标时，即使 worktree
内存在 ``data/intel/intel.sqlite``，也必须 SKIP，不能把旧快照判成生产停滞。
旧最小化归档无 documents 表时继续核已观测记录。
独立 CLI 在 worktree/PR 环境
无 data/intel/intel.sqlite 时，若仓库内有 7 日内、明确声明生产库只读实跑
且 `[OK]` 的信息采集专项审计证据，则独立 CLI 复用该证据并返回 0；否则
[SKIP] 退出 3(exit 3 契约=G-13 自declared SKIP)。显式 `--data-dir`、
`MT_INTEL_DATA_DIR` 和 L3 运行始终要求真实数据库，主树/实机机械强制。

用法: python scripts/check_intel_data_quality.py [--data-dir PATH] [--outage-allowlist PATH]
"""

from __future__ import annotations

import argparse
import datetime
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import tomllib
from pathlib import Path


_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO))
_SCRIPTS = Path(__file__).resolve().parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn

from git_bin import run_git  # noqa: E402 —— git 解析唯一权威源(绝对路径, 禁裸名起进程)

_OK_FLOOR = 0.70  # 达标率下限 (标定域; 修订走脚本常量 + 单测同步)
_STALE_DAYS = 4  # 水位新鲜度上限 (日历日; **日频源**口径)
#: 全链停摆阈值 (日历日, 相对**最近交易日**而非自然日): SPEC §14.3「停摆检测:
#: 最新业务日距墙钟 >3 天 FAIL」。2026-10-05 评估 P0-3 修：旧实现用
#: ``> _STALE_DAYS + 1``（=5 天）+ ``cn_trading_day()``（名为交易日实为**自然日**）
#: ⇒ 长假期间（10-01~10-05 全非交易日，窗口最新业务日 09-30）会误红；
#: 且长假刚好把 5 天阈值「蒙对」，掩盖了真实判据与 SPEC 的 1 天偏差。
_STALE_ANCHOR_DAYS = 3
#: 分频新鲜度预算 (2026-10-02 L3 清绿批): sources_catalog 的 frequency 是唯一权威,
#: 新鲜度上限须按发布节奏放大 —— weekly 源 (fund_hold/gdhs/ths_concept) 的水位
#: 本就该以周/季节奏推进, 按 4 天日频口径判会把「节奏内正常」误判为停滞
#: (实测: fund_hold/gdhs 季度数据水位 2026-06-30 距今 92 天被日频口径误报)。
#: ondemand (irm_full/xtquant_market) 无固定节奏, 水位新鲜度不设限 (健康度面仍管)。
#: 季度披露源 (fund_hold/gdhs) 预算**不固定常数** —— 旧值 100 是 2026-10-02 按
#: 「92 天季窗 + 8 天吸收窗」的临时标定, 2026-10-09 即在 Q2→Q3 窗口第 101 天误红
#: (Q3 法定截止 10-31; fetcher 按保守可得日设计, 截止日前不取新期 ⇒ 真实窗口
#: 123+吸收窗)。改由「水位所在报告期 → 下一报告期法定截止日」动态推导, 权威实现
#: 为 ``my_trader_pkg.intel.fetchers_c5.quarterly_watermark_budget``; 截止 +吸收窗
#: 后水位仍不推进即真停滞 (整期失败/批次漏跑), 照红。
_STALE_QUARTERLY_SOURCES: frozenset[str] = frozenset({"fund_hold", "gdhs"})
_STALE_BUDGET: dict[str, int | None] = {
    "afterclose": _STALE_DAYS,
    "preopen": _STALE_DAYS,
    "preauction": _STALE_DAYS,
    "weekly": 14,  # 周频节奏 ×2 + 假期吸收窗
    "ondemand": None,  # 无节奏, 不按水位年龄拦
}
_STALE_DEFAULT = _STALE_DAYS  # 未知频率回退日频口径 (fail-closed 紧口径)
_WINDOW_DAYS = 5  # 达标率窗口（连续交易日，含无记录日）
_RECENT_POOL = 20  # 候选锚点池 (DISTINCT biz_date 拉取上限, 过滤非交易日后取窗口)
_DEFAULT_ALLOWLIST = _REPO / "configs" / "intel_outage_allowlist.toml"
_AUDIT_EVIDENCE_MAX_AGE_DAYS = 7
#: 频率 → 批次 映射：**批次生效时刻的唯一权威是** ``source_registry.BATCH_WINDOWS``，
#: 本表只做「频率→批次」对应，时刻字面量一律从权威表读，禁止二次抄写。
#: 供 ``_freshness_anchor`` 判定「该频率当日数据是否已到期」。
_FRESHNESS_BATCH_BY_FREQUENCY: dict[str, str] = {
    "preopen": "preopen",
    "preauction": "preauction",
    "afterclose": "afterclose",
    "weekly": "afterclose",
}
#: 批次生效时刻之后的**写库宽限**：生效时刻只是该批窗口的右端，采集与落库还有尾延迟
#: （``BATCH_WINDOWS`` 注记实测 afterclose max=2270.2s≈37.9min）—— 取 45 分钟缓冲，
#: 避免「批次刚生效、水位还没写进来」的窄假红窗。
_BATCH_WRITE_GRACE = datetime.timedelta(minutes=45)
_LOG = logging.getLogger(__name__)


def _reference_trading_day(wall_day: datetime.date) -> datetime.date:
    """墙钟锚 → **最近已收盘交易日**（交易日 → 自身；非交易日/长假 → 上一交易日）.

    2026-10-05 评估 P0-3：旧实现直接把 ``cn_trading_day()``（自然日）当基准，
    与「窗口最新业务日」在长假期间相差整个假期 ⇒ 「全链停摆」误判（实测
    10-05 当天 source_health 有 45 条记录、采集链在跑，却被判停摆 5 天）。

    **交易日必须落到自身**（2026-10-05 独立审计 B1 修正）：
    ``previous_trading_day``（``market/trading_session.py:624``）是**严格早于**
    的镜像函数 —— 交易日当天会被跳过一个交易日，使停摆判据系统性放宽一天
    （实测 ``previous_trading_day(2026-10-09)=10-08``；每周约一次「当天未采集」
    被放过）。故先判 ``is_trading_day``，仅非交易日才回退。

    日历不可用 / 越界时**回退自然日**（fail-soft：退回旧行为而非抛异常，
    停摆判据仍由 ``_STALE_ANCHOR_DAYS`` 把关）。
    """
    try:
        from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

        if is_trading_day(wall_day):
            return wall_day
        return previous_trading_day(wall_day)
    except Exception as exc:  # noqa: BLE001 — 日历越界/降级不得让门禁自身崩
        print(f"[WARN] 交易日历不可用, 停摆锚回退自然日 {wall_day}: {exc!r}")
        return wall_day


def _batch_ready_at(day: datetime.date, batch: str) -> datetime.datetime | None:
    """该批在 ``day`` 的**数据到期时刻** = 批次生效时刻 + 写库宽限（CN_TZ）。

    生效时刻的唯一权威是 ``source_registry.BATCH_WINDOWS``；权威表不可读 / 批次未知
    → 返回 ``None``（调用方退回旧口径：不静默放宽，也不让门禁自身崩）。
    """
    try:
        from my_trader_pkg.common.tz_utils import CN_TZ
        from my_trader_pkg.intel.source_registry import BATCH_WINDOWS

        hh, mm = str(BATCH_WINDOWS[batch][1]).split(":")
        naive = datetime.datetime.combine(day, datetime.time(int(hh), int(mm)))
        return naive.replace(tzinfo=CN_TZ) + _BATCH_WRITE_GRACE
    except Exception:  # noqa: BLE001 — 权威表不可读不得让门禁自身崩, 退回旧口径
        return None


def _freshness_anchor(
    wall_day: datetime.date, frequency: str, now: datetime.datetime | None = None
) -> datetime.date:
    """新鲜度锚 = 最近一个「该频率当日数据**已到期**」的交易日。

    与 :func:`_reference_trading_day`（**停摆判据**用；交易日 → 自身）**有意分离**：
    交易日当天在该频率批次到期之前，当日水位**尚不该产生** ⇒ 锚回退上一交易日。
    否则长假后第一个交易日盘前必然把「上一交易日的正常水位」误判陈旧 ——
    2026-10-08 实测（国庆长假后首个交易日 04:00）：afterclose 源水位停在上一交易日
    09-30，旧锚取当日 10-08 算出日历 age=8 > 预算 4 误红；而当日 afterclose 批
    15:45 才生效，此刻 09-30 本就是最新可得水位。

    **不是**回退 2026-10-05 审计 B1 的严格口径：B1 针对的是 ``previous_trading_day``
    对**任何**交易日都早退（数据已到期也退，系统性放过「当天未采集」）；本函数只在
    数据结构性未到期时退，到期时刻**之后**锚仍是当日 ⇒ B1 场景不受影响。
    """
    ref = _reference_trading_day(wall_day)
    if ref != wall_day:
        return ref  # 非交易日 / 长假：锚已是最近（上一）交易日
    batch = _FRESHNESS_BATCH_BY_FREQUENCY.get(frequency)
    if batch is None:
        return ref
    ready_at = _batch_ready_at(wall_day, batch)
    if ready_at is None:
        return ref
    import my_trader_pkg.common.tz_utils as tz_utils

    cur = now if now is not None else tz_utils.now_cn()
    if cur.tzinfo is None:
        cur = cur.replace(tzinfo=ready_at.tzinfo)
    if cur < ready_at:
        try:
            from my_trader_pkg.market.trading_session import previous_trading_day

            return previous_trading_day(wall_day)
        except Exception:  # noqa: BLE001 — 日历不可用退回旧口径(不静默放宽)
            return ref
    return ref


def _recent_audit_evidence() -> tuple[Path, str] | None:
    """Return a recent, machine-checkable production audit result.

    Worktrees intentionally do not carry the production SQLite file.  The
    information-collection readiness audit does, however, record a read-only
    run of the same checker.  A local fast gate may use that result for a
    short window; L3 and explicitly selected data directories remain
    database-only (see ``main``).
    """
    override = os.environ.get("MT_INTEL_DATA_QUALITY_AUDIT_EVIDENCE", "").strip()
    candidates = (
        [Path(override)]
        if override
        else sorted(
            (_REPO / "docs" / "audit-archive").glob("**/readiness_rerun/g1_g2_g3_g7_g9.md"),
            reverse=True,
        )
    )
    today = _project_now_cn().date()
    for path in candidates:
        try:
            if override:
                text = path.read_text(encoding="utf-8")
            else:
                # Read the trusted base ref rather than the PR/worktree copy.
                # Otherwise a PR could add a fresh-looking [OK] report and
                # bypass this hard gate.
                rel = path.relative_to(_REPO.parent).as_posix()
                # 走 git_bin.run_git(绝对二进制) 而非裸 ``["git", ...]``：
                # ① 裸名起进程正是 bandit B607(SAST 基线漂移红)的靶心；
                # ② PATH 被 PortableGit 前置时裸 git 会静默丢弃 ref 更新
                #    (见 scripts/git_bin.py 头注，2026-09-18 实证)。
                rc, out, _err = run_git(
                    "-C", str(_REPO.parent), "show", f"origin/master:{rel}", timeout=10
                )
                if rc != 0:
                    continue
                text = out
        except (OSError, UnicodeError, subprocess.SubprocessError):
            _LOG.debug("忽略不可读的数据质量审计证据: %s", path, exc_info=True)
            continue
        # Require the exact production-data assertion, rather than trusting a
        # generic PASS heading or an unrelated audit document.
        if not all(
            marker in text
            for marker in (
                "source_health 达标率",
                "生产库只读",
                "**[OK] 达标率/水位新鲜度通过**",
            )
        ):
            continue
        match = re.search(r"^date:\s*(\d{8})\s*$", text, re.MULTILINE)
        if match is None:
            continue
        try:
            audit_date = datetime.datetime.strptime(match.group(1), "%Y%m%d").date()
        except ValueError:
            _LOG.debug("忽略日期格式无效的数据质量审计证据: %s", path, exc_info=True)
            continue
        age = (today - audit_date).days
        if 0 <= age <= _AUDIT_EVIDENCE_MAX_AGE_DAYS:
            window = re.search(r"窗口\s+(\d{4}-\d{2}-\d{2}~(?:\d{4}-)?\d{2}-\d{2})", text)
            return path, window.group(1) if window else "未记录"
    return None


def _load_outage_allowlist(path: Path) -> tuple[list[dict], list[str]]:
    """读断供登记表 -> (有效条目, 告警行).

    表文件不存在 = 无豁免(静默, 登记表可选); 存在但解析失败/条目缺字段 =
    同样无豁免 + WARN 留痕 —— fail-closed: 登记表坏了不能静默放行.
    """
    if not path.exists():
        return [], []
    warns: list[str] = []
    entries: list[dict] = []
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as e:
        return [], [f"断供登记表解析失败({path.name}): {e!r} —— 本轮不豁免任何源"]
    for i, ent in enumerate(raw.get("outages", [])):
        if not all(k in ent for k in ("source_id", "start", "end")):
            warns.append(f"断供登记表第 {i + 1} 条缺 source_id/start/end, 已忽略: {ent!r}")
            continue
        entries.append(ent)
    return entries, warns


def _outage_covered(entries: list[dict], source_id: str, biz_date: str) -> dict | None:
    """biz_date(YYYY-MM-DD, 字典序=时间序)落在某条断供窗(含端点)内则返回该条目."""
    for ent in entries:
        if ent["source_id"] == source_id and ent["start"] <= biz_date <= ent["end"]:
            return ent
    return None


def _is_trading_day_safe(biz_date: str) -> bool:
    """交易日判定(唯一权威 trading_session); 任何异常按交易日计 —— 宁可多拦不放松."""
    try:
        from my_trader_pkg.market.trading_session import is_trading_day

        return bool(is_trading_day(datetime.datetime.fromisoformat(biz_date)))
    except (AttributeError, ImportError, OSError, TypeError, ValueError, RuntimeError):
        return True


def _calendar_coverage(
    conn: sqlite3.Connection,
    args: argparse.Namespace,
    data_dir: Path,
    days: list[str],
    now: datetime.datetime,
    sources: dict,
    outages: list[dict],
) -> tuple[dict[str, dict[str, list[int]]], list[str]]:
    from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT, SlotLedger
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.intel.source_quality_calendar import (
        documents_ingested_by_day,
        expected_source_days,
        registered_slot_facts,
    )

    manifest = tomllib.loads((_REPO / "configs/scheduled_tasks.toml").read_text(encoding="utf-8"))
    gov_manifest = tomllib.loads(
        (_REPO / "configs/gov_watch_sites.toml").read_text(encoding="utf-8")
    )
    gov_sites = frozenset(site["site_id"] for site in gov_manifest["site"])
    state = Path(args.schedule_state) if args.schedule_state else None
    if state is None and data_dir.parent.name.lower() == "data":
        candidate = data_dir.parent.parent
        if (candidate / REGISTRATION_RECEIPT).is_file():
            state = candidate
    ledger = state / "data/project_schedule.sqlite" if state else None
    registered = None
    if state:
        from scripts.project_scheduler import load_registered_tasks

        registration = json.loads((state / REGISTRATION_RECEIPT).read_text(encoding="utf-8"))
        registered = load_registered_tasks(_REPO, state, registration)
        if not registration.get("dispatcher_enabled", True):
            registered = {}
    installed_at = datetime.datetime.fromisoformat(args.installed_at) if args.installed_at else None
    if installed_at and installed_at.tzinfo is None:
        installed_at = installed_at.replace(tzinfo=CN_TZ)
    if installed_at:
        installed_at = installed_at.astimezone(CN_TZ)
    expectations = expected_source_days(
        days,
        now,
        sources,
        manifest["tasks"],
        edition=args.edition,
        registered=registered,
        installed_at=installed_at,
        gov_sites=gov_sites,
    )
    ingested = documents_ingested_by_day(conn, datetime.date.fromisoformat(days[-1]), now.date())
    health = {
        (r["biz_date"], r["source_id"], r["run_kind"]): r
        for r in conn.execute(
            "SELECT * FROM source_health WHERE biz_date >= ? AND biz_date <= ?",
            (days[-1], now.date().isoformat()),
        )
    }
    waters = {r[0]: r[1] for r in conn.execute("SELECT source, last_date FROM watermarks")}
    runtime_blocks = dict(
        conn.execute("SELECT source_id,since FROM source_status WHERE status='degraded'")
    )
    tasks = tuple(sorted({r.task for r in expectations}))
    slot_days = {}
    by_day: dict[str, dict[str, list[int]]] = {}
    fails = []
    for item in expectations:
        day, sid, kind, task = item.day, item.source, item.run_kind, item.task
        if item.state not in {"due", "blocked"}:
            label = {
                "disabled": "主动禁用",
                "non_trading": "非交易日",
                "not_due": "未到窗",
                "off_schedule": "非应跑槽",
                "before_installation": "安装前",
            }[item.state]
            print(f"[INFO] {day} {sid} {label}")
            continue
        if _outage_covered(outages, sid, day):
            continue
        slot_label, invocation = "槽账本未提供", None
        if ledger and ledger.is_file():
            if day not in slot_days:
                slot_days[day] = SlotLedger.day_rows_read_only(
                    ledger, tasks, datetime.date.fromisoformat(day)
                )
            slot_label, invocation = registered_slot_facts(
                ledger,
                task,
                day,
                slot_days[day],
                data_dir / f"heartbeat/{kind}.json",
            )
        row = health.get((day, sid, kind))
        called = row is not None and row["note"] != "degraded_skip"
        loaded = ingested.get((day, sid), 0)
        if sid == "lhb_postmove" and called:
            loaded = row["n_rows"] or 0
        observed = f"采集 {int(called)} 次、当日入库 {loaded} 条、{slot_label}"
        water = waters.get(sources[sid].watermark_key) or "无"
        if invocation:
            observed += f"、已关联批调用 {invocation}"
        blocked = item.state == "blocked" or (row is not None and row["note"] == "degraded_skip")
        if blocked or (not called and sid in runtime_blocks and runtime_blocks[sid] <= day):
            reason = "应跑来源被阻断"
        elif not called:
            reason = "应跑来源缺失"
        elif not row["ok"]:
            reason = f"采集失败 ({row['note']})"
        elif row["silent_empty"]:
            reason = "零行覆盖未证"
        else:
            reason = "采集成功"
        passed = reason == "采集成功"
        by_day.setdefault(day, {}).setdefault(sid, []).append(int(passed))
        description = f"{day} {sid} {reason}，批次 {kind}、{observed}、水位 {water}"
        if not passed:
            print(f"[WARN] {description}")
            if reason == "应跑来源被阻断":
                fails.append(description)
        else:
            print(f"[INFO] {description}")
    return by_day, fails


def main(argv: list[str] | None = None) -> int:
    # 真实豁免原因可能含 GBK 无法表示的字符；管道输出固定 UTF-8，保留完整诊断。
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(encoding="utf-8", errors="strict")

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--data-dir",
        default="",
        help="intel 数据目录（必须显式传入，或设置 MT_INTEL_DATA_DIR）",
    )
    parser.add_argument(
        "--outage-allowlist",
        default="",
        help="断供登记表路径 (默认 configs/intel_outage_allowlist.toml)",
    )
    parser.add_argument("--edition", choices=("standard", "dev"), default="standard")
    parser.add_argument("--schedule-state", default="", help="调度登记与槽账本的 STATE 根")
    parser.add_argument(
        "--installed-at", default="", help="安装完成时间 ISO 8601，默认按北京时间解析"
    )
    args = parser.parse_args(argv)

    raw = args.data_dir or os.environ.get("MT_INTEL_DATA_DIR", "")
    explicit_target = bool(raw.strip())
    if not explicit_target:
        # 生产库必须由安装 profile/STATE 显式绑定。worktree 内的 legacy
        # ``data/intel`` 可能是迁移前快照，读取它会把旧水位误报成生产停滞。
        # 这里先允许近期、机器可核验的专项审计证据作为本地门禁的只读替代；
        # 没有证据就返回 NOT_VERIFIED，绝不猜路径。
        if os.environ.get("GATE_IGNORE_L3_RUNNING") != "1":
            evidence = _recent_audit_evidence()
            if evidence is not None:
                path, window = evidence
                print(
                    "[OK] intel-data-quality: 使用近期信息采集专项审计证据 "
                    f"({path.name}, 生产库只读, 窗口 {window})"
                )
                return 0
        print(
            "[SKIP] intel-data-quality: 未显式指定生产数据目录 "
            "(--data-dir/MT_INTEL_DATA_DIR)，生产健康未经验证"
        )
        return 3
    data_dir = Path(raw)
    db = data_dir / "intel.sqlite"
    if not db.exists():
        print("[SKIP] intel-data-quality: 指定数据目录无 intel.sqlite，数据面未经验证")
        return 3

    outages, allowlist_warns = _load_outage_allowlist(
        Path(args.outage_allowlist) if args.outage_allowlist else _DEFAULT_ALLOWLIST
    )

    from my_trader_pkg.intel.source_registry import SOURCES

    data_uri = db.resolve().as_uri() + "?mode=ro"
    print(f"[INFO] 数据健康检查只读目标: {db.resolve()}")
    conn = sqlite3.connect(data_uri, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        has_documents = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='documents'"
            ).fetchone()
            is not None
        )
        recent = [
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT biz_date FROM source_health ORDER BY biz_date DESC LIMIT ?",
                (_RECENT_POOL,),
            )
        ]
    finally:
        conn.close()
    if not recent and not has_documents:
        print("[SKIP] intel-data-quality: source_health 无记录 (冷启动库)")
        return 3

    non_trading = [d for d in recent if not _is_trading_day_safe(d)]
    observed_days = [d for d in recent if d not in non_trading][:_WINDOW_DAYS]
    days = observed_days
    now = _project_now_cn()
    if has_documents:
        from my_trader_pkg.intel.source_quality_calendar import trading_window

        try:
            days = trading_window(now, _WINDOW_DAYS)
        except ValueError as exc:
            print(f"[FAIL] intel-data-quality: {exc}")
            return 1
    if non_trading:
        print(f"[INFO] 非交易日记录排除出窗口: {', '.join(non_trading)}")
    if not days:
        print("[SKIP] intel-data-quality: source_health 无交易日记录 (仅非交易日采集)")
        return 3
    for w in allowlist_warns:
        print(f"[WARN] {w}")

    day_set = set(days)
    conn = sqlite3.connect(data_uri, uri=True)
    conn.row_factory = sqlite3.Row
    fails: list[str] = []
    exempt_notes: dict[str, int] = {}
    # 债-35 (2026-09-14): 旧实现只以 source_health 自身最新日作基准(自引用) ——
    # 采集全链停跑时窗口与基准日一起冻结, 达标率+新鲜度双 PASS 恒绿。补独立
    # 墙钟交易日锚: 窗口最新记录日距墙钟交易日超过阈值 → 全链停滞 FAIL。
    # 模块限定访问（风格统一）。2026-09-29 独立审计更正：本 import 在 main() 体内，
    # 每次调用都从 sys.modules 的同一模块对象取属性 —— 体内 from-import 同样可被
    # monkeypatch 到达，两种写法等价（revert 实验双 venv × 双形态 4 组合用例全绿）。
    # 「from-import 绑定一次、此后补丁不可达」的缝只存在于**模块顶层** from-import
    # （import 时早于用例 patch 完成绑定）；#6551 的原机制叙述对体内 import 不成立。
    import my_trader_pkg.common.tz_utils as tz_utils

    wall_today = tz_utils.cn_trading_day()
    # 基准 = **墙钟侧的最近交易日**（长假顺延），不是自然日（见 _reference_trading_day）
    ref_day = _reference_trading_day(wall_today)
    # 冷启动/单日库(无历史可判停跑)不触发; 窗口交易日数 ≥2(曾正常多日采集)
    # 且最近业务日距墙钟最近交易日超阈值才判全链停滞(否则现有单日豁免/达标率测试会被误判)。
    if len(observed_days) >= 2 and (
        (ref_day - (_d0 := datetime.date.fromisoformat(observed_days[0]))).days > _STALE_ANCHOR_DAYS
    ):
        fails.append(
            f"采集全链停滞: source_health 窗口最新记录日 {observed_days[0]} 距墙钟最近交易日 "
            f"{ref_day} {(ref_day - _d0).days} 天(>{_STALE_ANCHOR_DAYS})"
        )
    try:
        # ① 达标率 (近 5 个有记录交易日; 断供豁免 run 剔除出分子分母)
        try:
            rows = conn.execute(
                # R2 伴随 (与 store 三查询同口径): 排除 backfill 行 —— 研究回补
                # 失败不得计入生产达标率分母 (A-F2)
                # 2026-10-02 L3 清绿批: 与 store.py 健康面同口径排除 **backfill + gap**
                # —— gap 行是 gap_probe 的空洞**告警观测**（「source_health 记红」,
                # gap_probe.py §docstring），不是采集 run；把它计进达标率会把
                # 「探测到空洞」误读成「采集失败」（实测 em_724/sina_roll/xinhua_roll
                # 每日 preopen ok=1 + gap ok=0 并存 ⇒ 达标率被腰斩到 50-67%）。
                "SELECT biz_date, source_id, ok FROM source_health WHERE biz_date >= ? "
                "AND (run_kind IS NULL OR run_kind NOT IN ('backfill','gap'))",
                (days[-1],),
            ).fetchall()
        except sqlite3.OperationalError:
            rows = (
                conn.execute(  # 旧 schema 无 run_kind 列: 维持原口径 (与 replay_backtest 同款回退)
                    "SELECT biz_date, source_id, ok FROM source_health WHERE biz_date >= ?",
                    (days[-1],),
                ).fetchall()
            )
        agg: dict[str, list[int]] = {}
        by_day: dict[str, dict[str, list[int]]] = {}
        for r in rows:
            if r["biz_date"] not in day_set:
                continue  # 窗口锚日之间的非交易日记录
            # 红牌/退役源是注册表明确声明的降级面，不应把已接受的上游故障
            # 混入 active 源达标率。未知 source_id 仍按历史数据照常计入，避免
            # 旧库在注册表扩展期间静默改变判定口径。
            spec = SOURCES.get(r["source_id"])
            if spec is not None and spec.status != "active":
                continue
            ent = _outage_covered(outages, r["source_id"], r["biz_date"])
            if ent is not None:
                key = f"{r['source_id']}|断供 {ent['start']}~{ent['end']} ({ent.get('reason', '')})"
                exempt_notes[key] = exempt_notes.get(key, 0) + 1
                continue
            agg.setdefault(r["source_id"], []).append(int(r["ok"]))
            by_day.setdefault(r["biz_date"], {}).setdefault(r["source_id"], []).append(int(r["ok"]))
        if has_documents:
            try:
                expected, coverage_fails = _calendar_coverage(
                    conn, args, data_dir, days, now, SOURCES, outages
                )
            except (OSError, sqlite3.Error, ValueError) as exc:
                print(f"[FAIL] intel-data-quality: 无法核对日历分母或登记: {exc}")
                return 1
            if not expected:
                print("[SKIP] intel-data-quality: 当前观察窗口没有已到窗的配置采集源")
                return 3
            fails.extend(coverage_fails)
            agg = {}
            by_day = expected
            for by_source in expected.values():
                for sid, outcomes in by_source.items():
                    agg.setdefault(sid, []).extend(outcomes)
        for sid, oks in sorted(agg.items()):
            ratio = sum(oks) / max(1, len(oks))
            if ratio < _OK_FLOOR:
                fails.append(f"达标率: {sid} ok={ratio:.0%} (<{_OK_FLOOR:.0%})")
        # ①-b 按日聚合 ok 源占比 (SPEC §14.3 原文「按日聚合 ok 源占比 ≥70%」)
        # 2026-10-05 评估 P0-3 补判据: 旧实现只有①（跨窗口按源比值）—— 它抓**单源慢性退化**
        # 更紧, 却对「同一天多源同时故障」不敏感（按源口径每源各 4/5=80% 可全绿而当日
        # 仅 65% 源正常）。两条口径**非包含关系**, 故按 SPEC 原文**并集**执行（只增不减）。
        # 同源当日多 run：全 ok 才算该源当日 ok（与①的逐 run 比值互补）。
        for day, per_src in sorted(by_day.items()):
            ok_srcs = sum(1 for oks in per_src.values() if all(oks))
            total_srcs = len(per_src)
            day_ratio = ok_srcs / max(1, total_srcs)
            if total_srcs and day_ratio < _OK_FLOOR:
                bad = sorted(s for s, oks in per_src.items() if not all(oks))
                fails.append(
                    f"按日达标率: {day} ok 源 {ok_srcs}/{total_srcs} = {day_ratio:.0%} "
                    f"(<{_OK_FLOOR:.0%}; 失败源 {len(bad)}: {', '.join(bad[:8])})"
                )
        # ② 水位新鲜度 (watermark_date 型活跃源; 断供登记源跳过)
        # 2026-10-05 评估 P0-3 修：基准由 ``max(days)``（窗口内最新业务日, 自引用）
        # 改为**墙钟侧最近交易日** —— 旧口径下窗口末日即基准, 长假后水位即使停在
        # 窗口末日也会算出 age=0 静默 PASS（实测 watermarks 已到 10-05 而基准 09-30,
        # age 为负）。分频预算语义不变。
        for sid, spec in SOURCES.items():
            if spec.status != "active" or spec.incremental != "watermark_date":
                continue
            if "intel_events" not in spec.channels:
                continue
            # 锚 = 「该频率当日数据**已到期**」的最近交易日（见 _freshness_anchor）。
            # 锚依赖 spec.frequency ⇒ 必须 per-source 计算，不得提到循环外。豁免查询与
            # age 计算同源用锚，不得用 ref_day（墙钟最近交易日）：afterclose 未到期时
            # 锚回退上一交易日而 ref_day 仍是当日，断供窗口末日 == 锚 会因 ref_day 落在
            # 窗口外漏豁免（2026-10-16 jgdy_detail 10-15→10-16 实证）。
            anchor = _freshness_anchor(wall_today, spec.frequency)
            ent = _outage_covered(outages, sid, anchor.isoformat())
            if ent is not None:
                key = (
                    f"{sid}|新鲜度豁免 (断供 {ent['start']}~{ent['end']}, {ent.get('reason', '')})"
                )
                exempt_notes[key] = exempt_notes.get(key, 0)
                continue
            row = conn.execute(
                "SELECT last_date FROM watermarks WHERE source=?", (spec.watermark_key,)
            ).fetchone()
            if row is None:
                continue  # 从未跑过 (如 irm_full 尚未注册任务) 不在此拦, 健康度面管
            # 分频预算 (2026-10-02): 频率是发布节奏的唯一权威, 新鲜度随频放大;
            # ondemand 无节奏不拦 (「从未跑过」分支已在上, 这里是跑过但节奏自由)。
            budget: int | None
            if sid in _STALE_QUARTERLY_SOURCES:
                # 季度披露源: 预算随水位报告期动态推导 (= 下一报告期法定截止日
                # − 水位期 + 吸收窗, 见模块常量注释); 坏水位(非标准季度末) fail-loud。
                try:
                    from my_trader_pkg.intel.fetchers_c5 import (  # noqa: PLC0415
                        quarterly_watermark_budget,
                    )

                    budget = quarterly_watermark_budget(
                        datetime.date.fromisoformat(row["last_date"])
                    )
                except ValueError:
                    fails.append(
                        f"新鲜度: {sid} 水位 {row['last_date']} 非标准报告期末, "
                        "无法按季度披露日历核对"
                    )
                    continue
            else:
                budget = _STALE_BUDGET.get(spec.frequency, _STALE_DEFAULT)
            if budget is None:
                continue
            # age 复用循环头算好的 anchor（与豁免查询同源），不再二次计算。
            age = (anchor - datetime.date.fromisoformat(row["last_date"])).days
            if age > budget:
                if sid in _STALE_QUARTERLY_SOURCES:
                    basis = "季度披露口径=下一报告期法定截止日+吸收窗"
                else:
                    basis = f"frequency={spec.frequency}"
                fails.append(
                    f"新鲜度: {sid} 水位 {row['last_date']} 距 {anchor.isoformat()} {age} 天 "
                    f"(>{budget}; {basis})"
                )
    finally:
        conn.close()

    for note, n in exempt_notes.items():
        suffix = f" 剔除 {n} run" if n else ""
        print(f"[EXEMPT] {note}{suffix}")
    if fails:
        print(f"[FAIL] intel-data-quality: {len(fails)} 项数据质量违规:")
        for f in fails:
            print(f"  · {f}")
        return 1
    print(f"[OK] intel-data-quality: 达标率/水位新鲜度通过 (窗口 {days[-1]}~{days[0]})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
