"""新题材观察池 + 转正 (1C-⑧ 双轨的 Python 侧, SPEC G1 SQLite 版).

双轨分工 (P1 复用复审裁决): 知识库直查 80% = 纯 Python 热路径 (chain_map);
**新题材草案轨 = DSH-goal 会话驱动** (提议→zygc 校验→web-search 取证→
观察池→人工审核转正). 本模块为 DSH-goal 提供 CLI 接口 (经 bash 工具
调用), DSH 侧负责多步取证与审核, 本模块只做确定性落盘/转正.

题材库 SQLite 权威 (2026-08-24): 观察池 = themes.status='observed',
转正 = status→'active' + 全局版本 minor +0.1 + promote_report 留痕.
无 JSON 文件, 无过渡期.

命令:
- add:     新题材草案写入观察池 (themes.status='observed')
- list:    列观察池待转正条目
- promote: 转正 (结构闸 + 状态转移 + 版本 +0.1 + 报告)
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.store import IntelStore

# theme_members 的数值列 (落库口径 = 有限值或 NULL)
_NONFINITE_FIELDS = ("business_pct", "liquidity", "elasticity")


def _nonfinite_nodes(nodes: list[Any]) -> list[str]:
    """列出含非有限数值 (inf/nan) 的节点字段 (审计 R3-B-04, 2026-09-14).

    CLI ``--nodes`` 经 ``json.loads`` 会吃下 Python 扩展字面量 ``Infinity``/``NaN``
    —— 它们不是合法 JSON, 故调用方常误以为进不来。原实现 rc=0 **静默落库**
    ``business_pct=inf / weight=inf``, 随后 ``snapshot_chain_map`` 的
    ``json.dumps(allow_nan=False)`` 抛 ``ValueError``, 而该抛点沿 ``run_batch``
    的 try/finally (**无 except**) 逃逸 ⇒ 心跳写点不可达。入口级拒绝, 不靠自觉。
    """
    bad: list[str] = []
    for n in nodes:
        if not isinstance(n, dict):
            continue
        for field in _NONFINITE_FIELDS:
            v = n.get(field)
            if isinstance(v, float) and not math.isfinite(v):
                bad.append(f"{n.get('code') or '?'}.{field}={v!r}")
    return bad


def add_theme(
    st: IntelStore,
    theme_id: str,
    name: str,
    keywords: list[str],
    nodes: list[dict[str, Any]],
    note: str = "",
    *,
    source: str = "obs_pool",
) -> int:
    """写入/更新观察池条目 (同 id 覆盖修订, 支持 DSH-goal 迭代). 返回观察池条数.

    R2-B4 (B4-F6): 已存在且状态非 observed/candidate 的题材拒绝覆写 ——
    upsert_theme 会把 status 强写回 observed、tier 重置 B、keywords 全覆盖,
    active→observed 是 SPEC §8.1.2 之外的非法转移 (DSH-goal 撞名即触发)。

    非有限值入口闸 (审计 R3-B-04, 2026-09-14): 见 ``_nonfinite_nodes`` ——
    拒绝须发生在**任何写入之前**, 故先于下面的状态闸执行。
    """
    bad = _nonfinite_nodes(nodes)
    if bad:
        raise ValueError(
            f"[REFUSE] --nodes 含非有限数值: {bad} —— 数值列只收有限值或 NULL "
            "(inf 落库会在 snapshot_chain_map 的 allow_nan=False 处抛错并吞掉心跳; R3-B-04)"
        )
    row = st._conn.execute("SELECT status FROM themes WHERE theme_id=?", (theme_id,)).fetchone()
    if row is not None and str(row["status"] or "") not in ("observed", "candidate", ""):
        raise ValueError(
            f"[REFUSE] theme_id={theme_id} 已存在且状态为 {row['status']} —— "
            "观察池草案不得覆写 active/dormant/archived 题材 (状态降级/keywords "
            "覆盖风险); 换 theme_id 或先走状态机裁决"
        )
    st.upsert_theme(
        theme_id,
        name,
        keywords=keywords,
        status="observed",
        status_reason="观察池草案",
        description=note,
        source=source,
    )
    for n in nodes:
        st.upsert_member(theme_id, n)
    st.log_theme_audit(theme_id, "obs_add", f"nodes={len(nodes)}", source)
    return len(st.observed_themes())


def list_themes(st: IntelStore) -> list[dict[str, Any]]:
    return st.observed_themes()


def promote(st: IntelStore, cfg: IntelConfig, theme_ids: list[str] | None = None) -> str:
    """转正: 观察池条目 status→active, 全局版本 minor 序号 +1 (v1→v1.1→…→v1.10), 保留报告.

    校验: 每条目 keywords 非空 且 节点结构闸 (≥1 核心节点; nodes≥3 与
    verified≥80% 属 SPEC §8.1.2 完整闸 —— R2-B4 (B4-F7) 补 nodes≥3,
    verified 字段 schema 未落暂以核心节点双闸代替; zygc 校验与 web-search
    取证在 DSH 侧完成, 本层只做结构闸).
    """
    obs = st.observed_themes()
    if not obs:
        return "观察池为空, 无待转正条目"
    targets = [t for t in obs if not theme_ids or t["theme_id"] in theme_ids]
    if not targets:
        return f"指定主题不在观察池: {theme_ids}"
    bad = [
        t.get("theme_id")
        for t in targets
        if not t.get("keywords")
        or len(t.get("nodes", [])) < 3
        or not any(n.get("relevance") == "核心" for n in t.get("nodes", []))
    ]
    if bad:
        return f"结构校验未过 (需 keywords、≥3 节点且 ≥1 核心节点): {bad}"
    ok, _ = st.promote_observed([t["theme_id"] for t in targets])
    ver = st.bump_kb_version()
    for tid in ok:
        st.log_theme_audit(tid, "promote", f"kb→{ver}", "obs_pool")
    from my_trader_pkg.common.tz_utils import now_cn

    report = cfg.knowledge_dir / "promote_report.txt"
    lines = [
        f"# 题材转正报告 {now_cn().date().isoformat()}",
        f"转正 {len(ok)} 条: {ok}",
        f"知识库版本 → {ver}",
    ]
    # 原子落盘 (tmp+replace): 半写报告会被读侧当「没有报告」(24h 审计 20260825)
    report.parent.mkdir(parents=True, exist_ok=True)
    tmp = report.with_name(f"{report.name}.tmp.{os.getpid()}")
    tmp.write_text("\n".join(lines), encoding="utf-8")
    tmp.replace(report)
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 新题材观察池 (DSH-goal 接口, SQLite)")
    parser.add_argument(
        "--data-dir", default="", help="数据目录 (默认 env MT_INTEL_DATA_DIR 或 data/intel)"
    )
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_add = sub.add_parser("add")
    p_add.add_argument("--theme-id", required=True)
    p_add.add_argument("--name", required=True)
    p_add.add_argument("--keywords", required=True, help="逗号分隔")
    p_add.add_argument("--nodes", required=True, help="JSON 数组 (chain_node 结构)")
    p_add.add_argument("--note", default="")
    sub.add_parser("list")
    p_promote = sub.add_parser("promote")
    p_promote.add_argument("--theme-ids", default="", help="逗号分隔; 空=全部")
    args = parser.parse_args(argv)
    if args.data_dir:
        # 进程级 env 覆盖只对本次 main 生效 (env_utils 权威源, 禁 os.environ 直写)
        from my_trader_pkg.env_utils import scoped_env

        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _main_body(args)
    return _main_body(args)


def _main_body(args: argparse.Namespace) -> int:
    cfg = IntelConfig.from_env()
    st = IntelStore(cfg.db_path)
    try:
        if args.cmd == "add":
            # CLI 是 DSH-goal agent 传参面 (B3 审计): 非法输入须友好拒绝,
            # 裸 traceback 会污染 agent 工作流
            try:
                nodes = json.loads(args.nodes)
            except ValueError:
                print(f"[REFUSE] --nodes 非法 JSON: {args.nodes[:80]}")
                return 1
            if not isinstance(nodes, list) or not all(isinstance(n, dict) for n in nodes):
                print("[REFUSE] --nodes 须为节点对象数组 [{code, relevance, ...}]")
                return 1
            try:
                n = add_theme(
                    st,
                    args.theme_id,
                    args.name,
                    [k.strip() for k in args.keywords.split(",") if k.strip()],
                    nodes,
                    note=args.note,
                )
            except ValueError as e:
                print(str(e))
                return 1
            print(f"观察池已写入 {n} 条 (theme_id={args.theme_id})")
            return 0
        if args.cmd == "list":
            themes = list_themes(st)
            for t in themes:
                print(
                    f"- {t['theme_id']} {t['name']} 节点 {len(t.get('nodes', []))} "
                    f"提议 {t.get('proposed_at')}"
                )
            if not themes:
                print("(观察池为空)")
            return 0
        print(promote(st, cfg, [x.strip() for x in args.theme_ids.split(",") if x.strip()] or None))
        return 0
    finally:
        st.close()


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["add_theme", "list_themes", "promote"]
