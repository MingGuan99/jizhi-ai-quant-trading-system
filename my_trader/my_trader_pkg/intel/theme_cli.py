"""题材库运维 CLI (SPEC §13.1, G3) — 状态转移/别名/关系/周度 diff/休眠扫描.

命令:
- status --theme-id X --to dormant|archived|active|candidate [--reason R]
- alias add --alias A --theme-id X [--exact 1|0] [--source manual]
- relation add --left A --right B --kind upstream|downstream|overlap|cluster-of [--weight 1.0]
                 (权重须有限: NaN/±inf 拒绝, 不落库不留痕; 审计 2026-09-13 · D-5①)
- diff            周度知识库 diff: 与上次基线对比 (themes/members/aliases/relations)
- dormant-scan    休眠扫描 (SPEC §8.2): 连续 N 交易日强度低于截面 20 分位;
                  --apply 才落状态转移 (默认只列候选, 人工确认终审)
- dormant-report  周度休眠候选报告 (只列候选, 永不落状态转移); 返回 JSON+Markdown
                  落 <intel_data_dir>/reports/, 调度挂 weekly_validate 批
- backfill-lineage 存量截面血缘回填 (WO-33): 按 snapshot_at 时点分类 scheduled /
                  backfill / rebuild; 默认 dry-run, --apply 落行, 已有行跳过, --force 覆盖
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import sys
from datetime import date
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.theme_cli")

_STATUSES = ("candidate", "observed", "active", "dormant", "archived")
_KINDS = ("upstream", "downstream", "overlap", "cluster-of")


def set_status(st: IntelStore, theme_id: str, status: str, reason: str = "") -> str:
    if status not in _STATUSES:
        return f"非法状态: {status} (合法: {_STATUSES})"
    res = st.set_theme_status(theme_id, status, reason)
    if res is False:
        return f"主题不存在: {theme_id}"
    if isinstance(res, str):
        # R2-B4 (B4-F5): 转移表拒绝 (如 archived→active 复活) 须失败可见
        return f"[REFUSE] {theme_id}: {res}"
    st.log_theme_audit(theme_id, "status_change", f"→{status} ({reason})", "theme_cli")
    return f"{theme_id} → {status}"


def _snapshot_digest(st: IntelStore) -> dict[str, Any]:
    """当前库快照摘要 (diff 基线)."""
    return {
        "themes": sorted(
            (t["theme_id"], t["name"], t["status"], t["category"]) for t in st.get_themes()
        ),
        "members": sorted(
            (m["theme_id"], m["code"], m["relevance"])
            for t in st.get_themes()
            for m in st.theme_members(t["theme_id"])
        ),
        "aliases": sorted((a["alias"], a["theme_id"], a["exact"]) for a in st.list_aliases()),
        "relations": sorted(
            (r["left_theme"], r["right_theme"], r["kind"]) for r in st.list_relations()
        ),
    }


def diff(st: IntelStore, cfg: IntelConfig, d: date | None = None) -> str:
    """与上次基线对比, 产出 diff 报告 + 新基线落盘. 返回报告文本.

    基线读取容错 (24h 审计 20260825): 半写/损坏基线不得让 diff 崩掉 ——
    按「无可用基线」处理并如实留痕; 落盘一律原子写 (tmp+replace)。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.source_registry import business_day

    d = business_day(d)
    cfg.knowledge_dir.mkdir(parents=True, exist_ok=True)
    baseline_path = cfg.knowledge_dir / f"diff_baseline_{d.strftime('%Y%m%d')}.json"
    prev_paths = sorted(cfg.knowledge_dir.glob("diff_baseline_*.json"))
    current = _snapshot_digest(st)
    if not prev_paths:
        atomic_write_json(baseline_path, current)
        return "首次 diff: 无历史基线, 已落盘当前快照为基线"
    try:
        prev = json.loads(prev_paths[-1].read_text(encoding="utf-8"))
        if not isinstance(prev, dict):
            raise ValueError("基线不是 JSON 对象")
    except (OSError, ValueError) as e:
        # 损坏基线 (半写残留) → 当作无基线, 以当前快照重建, 报告如实留痕
        atomic_write_json(baseline_path, current)
        return f"基线 {prev_paths[-1].name} 损坏 ({e}), 已以当前快照重建基线"
    lines = [f"# 知识库 diff 报告 {d.isoformat()} (基线 {prev_paths[-1].name})"]
    for key, label in (
        ("themes", "题材"),
        ("members", "成分"),
        ("aliases", "别名"),
        ("relations", "关系"),
    ):
        before = {(json.dumps(x, ensure_ascii=False, allow_nan=False)) for x in prev.get(key, [])}
        after = {(json.dumps(x, ensure_ascii=False, allow_nan=False)) for x in current.get(key, [])}
        added = sorted(after - before)
        removed = sorted(before - after)
        lines.append(f"\n## {label}: +{len(added)} / -{len(removed)}")
        for a in added[:20]:
            lines.append(f"+ {a}")
        for r in removed[:20]:
            lines.append(f"- {r}")
    # 新基线以当日落盘 (只增不删旧基线, 供跨周比对)
    atomic_write_json(baseline_path, current)
    report = cfg.knowledge_dir / f"kb_diff_{d.strftime('%Y%m%d')}.md"
    text = "\n".join(lines)
    report.parent.mkdir(parents=True, exist_ok=True)
    tmp = report.with_name(f"{report.name}.tmp.{os.getpid()}")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(report)
    return text


def _sa_event_since(st: IntelStore, theme_id: str, since_date: str) -> bool:
    """窗口内该题材有无 S/A 级事件 (pool_entries.event_grade, SPEC §8.2).

    口径: 事件级分级 (入池打分), 非题材日频强度分级 —— composite 持续低于
    截面分位的题材其强度 grade 恒为 C, 用强度序列查不到「事件未冷却」信号.
    """
    row = st._conn.execute(
        "SELECT COUNT(*) c FROM pool_entries WHERE theme_id=? "
        "AND event_grade IN ('S','A') AND last_renewed_at>=?",
        (theme_id, since_date),
    ).fetchone()
    return int(row["c"]) > 0


def _scan_dormant(st: IntelStore, cfg: IntelConfig) -> dict[str, Any]:
    """休眠扫描判定（纯读）—— ``dormant_candidates`` 与周报共用唯一口径.

    2026-11-23 (#11085): 原判定体内联在 ``dormant_candidates``，周报若另抄一份
    分位/事件/血缘逻辑就会形成第二套判据；此处抽出，文本输出与周报只做格式化。
    返回 ``n_days/pctile/active_n/young/blocked_skipped/candidates/
    latest_intensity_date``；候选元素为 ``(theme_id, name, last_composite)``。
    """
    n_days = cfg.dormant_days_threshold
    pctile = cfg.dormant_pctile_threshold
    themes = st.get_themes(status="active")
    found: list[tuple[str, str, float]] = []
    young = 0
    blocked_skipped = 0
    latest_intensity_date = ""
    for t in themes:
        raw_series = st.intensity_series(t["theme_id"], limit=n_days)
        # 多日聚合血缘 (WO-33 下游接线): 补算/重建截面不参与休眠决策, 逐日排除
        # 并计数; 排除后不足 n_days 按「历史不足」处理 (不静默, 结果里带出)。
        series = [row for row in raw_series if row.get("promotion_eligible", True)]
        blocked_skipped += len(raw_series) - len(series)
        if len(series) < n_days:
            young += 1
            continue
        if series[0]["date"] > latest_intensity_date:
            latest_intensity_date = str(series[0]["date"])
        # 截面分位: 每个历史日 vs 同日全部题材 composite (≤ p20 阈值即弱日)
        low = True
        last_comp = 0.0
        for row in series[:n_days]:
            same_day = [
                r["composite"]
                for r in st._conn.execute(
                    "SELECT composite FROM theme_intensity WHERE date=?", (row["date"],)
                ).fetchall()
            ]
            if not same_day:
                low = False
                break
            thr = sorted(same_day)[max(0, min(len(same_day) - 1, int(len(same_day) * pctile)))]
            if row["composite"] <= thr:
                last_comp = row["composite"]
            else:
                low = False
                break
        # SPEC §8.2 双条件之二: 期间有 S/A 级事件 → 事件未冷却, 不休眠
        # (状态机 dormant→active 由 S/A 事件唤醒; 正向休眠须事件缺位)
        if low and _sa_event_since(st, t["theme_id"], series[-1]["date"]):
            low = False
        if low:
            found.append((t["theme_id"], t["name"], last_comp))
    return {
        "n_days": n_days,
        "pctile": pctile,
        "active_n": len(themes),
        "young": young,
        "blocked_skipped": blocked_skipped,
        "candidates": found,
        "latest_intensity_date": latest_intensity_date,
    }


def dormant_candidates(st: IntelStore, cfg: IntelConfig, *, apply: bool = False) -> str:
    """休眠扫描 (SPEC §8.2): 活跃题材近 N 日强度全部低于截面 20 分位且
    期间无 S/A 级事件 → 候选休眠. 历史不足 N 日只提示 (诚实不编造).

    ``--apply`` 的计数口径 (审计 2026-09-12 · TH-B2-02): 报出的是**实际转移成功数**
    而非候选数; 转移被转移闸拒绝 / 主题不存在时逐条 WARNING 留痕并在输出中列出
    —— 原实现丢弃 ``set_status`` 返回值, 失败静默且计数虚高。
    """
    scan = _scan_dormant(st, cfg)
    n_days = int(scan["n_days"])
    pctile = float(scan["pctile"])
    young = int(scan["young"])
    blocked_skipped = int(scan["blocked_skipped"])
    found: list[tuple[str, str, float]] = scan["candidates"]
    blocked_note = f" [跳过补算/重建截面: {blocked_skipped} 个]" if blocked_skipped else ""
    if not found:
        base = f"休眠扫描: 无候选 (近 {n_days} 日强度持续低于截面 {pctile:.0%} 的活跃题材: 0)"
        if young:
            base += f" [历史不足 {n_days} 日未扫描: {young} 个]"
        return base + blocked_note
    failed: list[tuple[str, str]] = []
    if apply:
        for tid, _name, _c in found:
            msg = set_status(st, tid, "dormant", "dormant-scan 自动标记")
            # 失败可见 (审计 2026-09-12 · TH-B2-02): 转移闸拒绝 / 主题不存在时
            # set_status 返回错误串且不写 audit —— 丢弃返回值 = 失败静默 + 计数虚高
            if msg.startswith(("[REFUSE]", "非法", "主题不存在")):
                failed.append((tid, msg))
                logger.warning("dormant-scan 转移失败 %s: %s", tid, msg)
    applied = len(found) - len(failed)
    verb = "已标记" if apply else "候选 (加 --apply 落转移, 建议人工终审)"
    names = ", ".join(f"{tid}({name})" for tid, name, _ in found)
    out = f"休眠扫描: {verb} {applied if apply else len(found)} 个: {names}"
    if failed:
        out += " [失败 {} 个: {}]".format(
            len(failed), ", ".join(f"{tid}({msg})" for tid, msg in failed)
        )
    if young:
        out += f" [历史不足 {n_days} 日未扫描: {young} 个]"
    return out + blocked_note


def write_dormant_report(st: IntelStore, cfg: IntelConfig, d: date | None = None) -> dict[str, Any]:
    """写周度休眠候选报告（只列候选，永不落状态转移）.

    SPEC §8.2 要求「自动标记 → 人工确认」；自动 ``--apply`` 会越过人工终审，
    故周度调度入口只产出 JSON+Markdown 报告，``applied`` 恒为 0。调度挂在
    ``run_batch --batch weekly_validate``（周五 16:00，standard 任务），
    报告日期取业务日，强度数据截至最新可用截面（``intensity_through`` 显式标注，
    避免把周四截面误读成周五收盘数据）。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.source_registry import business_day

    bd = business_day(d)
    scan = _scan_dormant(st, cfg)
    candidates = [
        {"theme_id": tid, "name": name, "last_composite": round(float(comp), 4)}
        for tid, name, comp in scan["candidates"]
    ]
    payload = {
        "date": bd.isoformat(),
        "generated_at": now_cn().isoformat(timespec="seconds"),
        "policy": {
            "days": scan["n_days"],
            "pctile": scan["pctile"],
            "apply": False,
            "note": "只列候选，不自动转移；人工终审后执行 theme_cli status --to dormant",
        },
        "active_themes": scan["active_n"],
        "young": scan["young"],
        "blocked_skipped": scan["blocked_skipped"],
        "intensity_through": scan["latest_intensity_date"],
        "candidate_count": len(candidates),
        "candidates": candidates,
        "applied": 0,
    }
    cfg.ensure_dirs()
    stem = f"theme_dormant_candidates_{bd.strftime('%Y%m%d')}"
    json_path = cfg.report_dir / f"{stem}.json"
    md_path = cfg.report_dir / f"{stem}.md"
    atomic_write_json(json_path, payload)
    atomic_write_text(md_path, _dormant_report_markdown(payload))
    return {
        "ok": True,
        "json": str(json_path),
        "md": str(md_path),
        "candidate_count": len(candidates),
        "active_themes": scan["active_n"],
        "young": scan["young"],
        "intensity_through": scan["latest_intensity_date"],
    }


def _dormant_report_markdown(payload: dict[str, Any]) -> str:
    lines = [
        f"# 题材休眠候选周报 {payload['date']}",
        "",
        f"- 扫描口径: active 题材; 连续 {payload['policy']['days']} 交易日 composite "
        f"不高于同日截面 {payload['policy']['pctile']:.0%} 分位; 期间无 S/A 级事件",
        f"- 扫描面: {payload['active_themes']} 个 active 题材; "
        f"历史不足 {payload['young']} 个; 跳过补算/重建截面 {payload['blocked_skipped']} 个",
        f"- 强度数据截至: {payload['intensity_through'] or '(无可用截面)'}",
        f"- 候选: {payload['candidate_count']}",
        "- 处置: **只列候选，不自动转移**；人工终审后执行 "
        "`python -m my_trader_pkg.intel.theme_cli status --theme-id <id> --to dormant --reason <原因>`",
        "",
        "| theme_id | 题材 | 最后 composite |",
        "| :--- | :--- | ---: |",
    ]
    for c in payload["candidates"]:
        lines.append(f"| {c['theme_id']} | {c['name']} | {c['last_composite']} |")
    if not payload["candidates"]:
        lines.append("| (无候选) | | |")
    lines.append("")
    return "\n".join(lines)


def backfill_lineage(
    st: IntelStore, *, writer: str, apply: bool = False, force: bool = False
) -> str:
    """按 snapshot_at 时点回填存量截面血缘 (WO-33; 默认 dry-run).

    判据见 theme_intensity_lineage.classify_legacy: 业务日次日 06:00(+08) 前落库记
    scheduled, 之后单快照记 backfill、同日多快照记 rebuild。逐日输出
    date | run_kind | last_snapshot | n | 状态; 已有行默认跳过, --force 才覆盖。
    dry-run 只读 (不写血缘行; 仍会跑 IntelStore 幂等 ensure_schema/PRAGMA)。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.theme_intensity_lineage import classify_legacy

    rows = st._conn.execute(
        "SELECT date, COUNT(*) AS n, COUNT(DISTINCT snapshot_at) AS snaps, "
        "MAX(snapshot_at) AS last_snapshot FROM theme_intensity "
        "GROUP BY date ORDER BY date"
    ).fetchall()
    written_at = now_cn().isoformat()
    lines = ["date | run_kind | last_snapshot | n | 状态"]
    written = exists_n = pending = 0
    for row in rows:
        day = str(row["date"])
        last_snapshot = str(row["last_snapshot"])
        verdict = classify_legacy(day, last_snapshot, int(row["snaps"]))
        exists = st.intensity_lineage(day) is not None
        if exists and not force:
            action = "已存在"
            exists_n += 1
        elif not apply:
            action = "将写入"
            pending += 1
        else:
            st.upsert_intensity_lineage(
                day,
                written_at=written_at,
                writer=writer,
                overwrite=True,
                **verdict,
            )
            action = "已覆盖" if exists else "已写入"
            written += 1
        lines.append(
            f"{day} | {verdict['run_kind']} | {last_snapshot} | {int(row['n'])} | {action}"
        )
    if apply:
        st._conn.commit()
    lines.append(
        f"合计 {len(rows)} 日 ({'apply' if apply else 'dry-run'}): "
        f"写入 {written} / 已存在 {exists_n} / 待写入 {pending}"
    )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 题材库运维 (G3)")
    parser.add_argument("--data-dir", default="")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_status = sub.add_parser("status")
    p_status.add_argument("--theme-id", required=True)
    p_status.add_argument("--to", required=True)
    p_status.add_argument("--reason", default="")
    p_alias = sub.add_parser("alias")
    p_alias.add_argument("action", choices=("add",))
    p_alias.add_argument("--alias", required=True)
    p_alias.add_argument("--theme-id", required=True)
    p_alias.add_argument("--exact", type=int, default=1)
    p_alias.add_argument("--source", default="manual")
    p_rel = sub.add_parser("relation")
    p_rel.add_argument("action", choices=("add",))
    p_rel.add_argument("--left", required=True)
    p_rel.add_argument("--right", required=True)
    p_rel.add_argument("--kind", required=True, choices=_KINDS)
    p_rel.add_argument("--weight", type=float, default=1.0)
    p_rel.add_argument("--note", default="")
    sub.add_parser("diff")
    p_forms = sub.add_parser("check-forms")
    p_forms.add_argument("--limit", type=int, default=5)
    p_scan = sub.add_parser("dormant-scan")
    p_scan.add_argument("--apply", action="store_true")
    p_report = sub.add_parser("dormant-report")
    p_report.add_argument("--date", default="", help="报告业务日 YYYY-MM-DD (缺省北京今日)")
    p_lineage = sub.add_parser("backfill-lineage")
    p_lineage.add_argument("--db", default="", help="库路径 (缺省取 IntelConfig 的库)")
    p_lineage.add_argument("--apply", action="store_true", help="落库; 缺省 dry-run")
    p_lineage.add_argument("--writer", default="legacy-backfill-20261120")
    p_lineage.add_argument("--force", action="store_true", help="覆盖已有血缘行")
    args = parser.parse_args(argv)
    if args.data_dir:
        # 进程级 env 覆盖只对本次 main 生效 (env_utils 权威源, 禁 os.environ 直写)
        from my_trader_pkg.env_utils import scoped_env

        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _main_body(args)
    return _main_body(args)


def _main_body(args: argparse.Namespace) -> int:
    if args.cmd == "backfill-lineage":
        cfg = IntelConfig.from_env()
        st = IntelStore(args.db or cfg.db_path)
        try:
            print(backfill_lineage(st, writer=args.writer, apply=args.apply, force=args.force))
        finally:
            st.close()
        return 0
    cfg = IntelConfig.from_env()
    st = IntelStore(cfg.db_path)

    def _theme_exists(tid: str) -> bool:
        # R2-B4 (B4-F9): alias/relation 无外键, 打错 id 即孤儿行且「已登记」假成功
        return (
            st._conn.execute("SELECT 1 FROM themes WHERE theme_id=?", (tid,)).fetchone() is not None
        )

    try:
        if args.cmd == "status":
            msg = set_status(st, args.theme_id, args.to, args.reason)
            print(msg)
            return 1 if msg.startswith(("[REFUSE]", "非法", "主题不存在")) else 0
        elif args.cmd == "alias":
            if not _theme_exists(args.theme_id):
                print(f"[REFUSE] 主题不存在: {args.theme_id} (别名拒绝孤儿登记)")
                return 1
            # 审计 2026-09-13 · D-5②: --exact 只接受 0|1 (与本文件 docstring 的
            # 「[--exact 1|0]」声明一致)。落库走 int(bool(exact)) 归一, 原实现在
            # --exact 2|7 时打印/审计记原始 int 而库内恒 1 —— 留痕与落库不一致,
            # 审计面不可信。拒绝越界值 (而非静默归一): 与同分支 [REFUSE] 同口径,
            # 拒绝即不落库、不留痕、退出码 1。
            if args.exact not in (0, 1):
                print(f"[REFUSE] --exact 只接受 0|1: {args.exact}")
                return 1
            # 同型核查 (D-5 附带): 库内别名经 upsert_alias 去空白后落盘, 打印/审计
            # 若沿用原始入参, 带空白别名会出现「留痕里的名字在库里查不到」——
            # 与 ② 同类 (留痕≠落库)。此处一次性取落库形态供二者共用。
            alias = str(args.alias).strip()
            # 审计 2026-09-13 · TH2-R-01: upsert_alias 返回「是否真的写入」
            # (False = 来源闸保留既有登记 / 别名为空或纯空白)。原实现丢弃返回值,
            # 于是拒绝时仍打印「已登记」、退出码 0、并向 theme_audit 写入一条
            # **未发生**的登记 (假证据)。与同文件 status 分支「拒绝即 return 1
            # 且不留痕」同口径; 与 R2-B4(B4-F9)「不许假成功」同类。
            if not st.upsert_alias(alias, args.theme_id, args.source, bool(args.exact)):
                print(
                    f"[REFUSE] 别名未写入: {alias} → {args.theme_id} "
                    "(来源闸保留既有登记, 或别名为空/纯空白)"
                )
                return 1
            st.log_theme_audit(
                args.theme_id, "alias_add", f"{alias} (exact={args.exact})", "theme_cli"
            )
            print(f"别名已登记: {alias} → {args.theme_id} (exact={args.exact})")
        elif args.cmd == "relation":
            missing = [t for t in (args.left, args.right) if not _theme_exists(t)]
            if missing:
                print(f"[REFUSE] 主题不存在: {missing} (关系拒绝孤儿登记)")
                return 1
            # 审计 2026-09-13 · D-5①: --weight 必须有限 (NaN/±inf 拒绝)。
            # 原实现照单落库: SQLite 把 NaN 存成 NULL → NOT NULL 违约在
            # INSERT OR REPLACE 下降级为 DEFAULT 1.0, 而 CLI 仍 rc=0 + 打印
            # 「关系已登记」+ 写审计 (权重 1.0 的假成功, 实测坐实); inf 则原样
            # 落库污染下游权重运算。与同文件 alias 分支「拒绝即 return 1 且
            # 不留痕」同口径。
            if not math.isfinite(args.weight):
                print(f"[REFUSE] 权重非有限: {args.weight} (拒绝落库与留痕)")
                return 1
            st.upsert_relation(args.left, args.right, args.kind, args.weight, args.note)
            st.log_theme_audit(
                args.left, "relation_add", f"--{args.kind}--> {args.right}", "theme_cli"
            )
            print(f"关系已登记: {args.left} --{args.kind}--> {args.right}")
        elif args.cmd == "diff":
            print(diff(st, cfg))
        elif args.cmd == "check-forms":
            # TH2-E-01 数据面残留检测器: 同题材同归一码并存裸码与带后缀两种形态,
            # 消费侧归一后涨停家数双计。**判据只读, 不修复** (修复走独立修复脚本)。
            # 有对 → 退出码 1, 使批次/门禁可直接接线; 干净 → 0。
            # 注: 本子命令与同文件其他子命令同口径经 IntelStore 开库 (会跑幂等
            # ensure_schema/PRAGMA)。若需对活库严格零写入扫描, 批侧应改用
            # scan_member_code_forms(裸 mode=ro 连接) 直调。
            res = st.check_member_code_forms(limit=args.limit)
            if res["ok"]:
                print("[OK] 题材成员无双形态行 (同题材同归一码仅单一形态)")
                return 0
            print(
                f"[ALERT] 题材成员双形态行: {res['pairs']} 对 / 波及 {res['themes_n']} 题材 "
                "—— 同题材同归一码并存裸码与带后缀两种形态, 消费侧 (themes_of "
                "归一) 视二者为同一只股票, 涨停家数双计并可跨越五态阈值; "
                "DDL 契约为带后缀 (zygc 纪律), 裸码行属违约写入"
            )
            for s in res["samples"]:
                print(f"  - {s['theme_id']}: {s['bare_code']} 形态={s['forms']}")
            print(f"  波及题材全量: {', '.join(res['themes'])}")
            return 1
        elif args.cmd == "dormant-report":
            report_day = None
            if args.date:
                try:
                    report_day = date.fromisoformat(args.date)
                except ValueError:
                    print(f"[REFUSE] --date 须为 YYYY-MM-DD: {args.date}")
                    return 1
            res = write_dormant_report(st, cfg, report_day)
            print(
                f"休眠候选周报: {res['candidate_count']} 个候选 "
                f"(active {res['active_themes']} / 历史不足 {res['young']} / 只列不转移)"
            )
            print(f"  {res['md']}")
            print(f"  {res['json']}")
            return 0
        else:
            print(dormant_candidates(st, cfg, apply=args.apply))
        return 0
    finally:
        st.close()


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["set_status", "diff", "dormant_candidates", "write_dormant_report"]
