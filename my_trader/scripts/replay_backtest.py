"""历史日回放复盘 (模拟真实操作) — 盘中批次链回放版.

模拟语义 = 「若当时真实跑日内批链」:
- preopen    07:30  盘前批 (政策新闻 + T+0 公告);
- preauction 09:15  竞价前增量批 (金十快讯 + 政策新闻通道);
- afterclose 15:45  盘后批 (公告 + 纪要);
- 各批次的批次数据窗口过滤由批函数内置 (time_axis.filter_by_window, 生产与
  回放统一生效), 回放只负责传当日生产源失败集 (degraded_sources, 降级复现);
- 快照以 afterclose 批快照为「当日池」口径 (snapshot_pool 语义不变) →
  day+1 行情表现;
- 周一: 盘后批消费**周五盘后~周末**新闻 (巨潮/快讯按周末窗口回溯, run_afterclose
  内部语义) → 周一开盘竞价 (9:25 撮合价) 表现 —— 精确模拟「周末新闻→周一开盘」;
- 快讯源: 财联社历史按日不可完整回溯 → 用公告+研报+调研为主,
  快讯部分按周末窗口 (3 天) 回溯当日可得集合并标注口径.

独立数据目录, 不污染生产库; 纯规则版 (LLM 关).

用法: python scripts/replay_backtest.py --days 20260817,20260818
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import sqlite3
import sys
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
_REPLAY_ROOT = _ROOT / "data" / "intel_replay"
# 生产库: 只读查询 source_health (回放数据绝不回写生产库, 一律落 data/intel_replay)
_PROD_INTEL_DB = _ROOT / "data" / "intel" / "intel.sqlite"


def _batch_module():
    """惰性加载批处理模块 (run_preopen/run_preauction/run_afterclose 在此).

    延迟重依赖导入 (run_batch → llm/requests 链), 保持脚本 import 轻量;
    测试可 patch 本引用换替身 (scripts.replay_backtest 命名空间内引用).
    """
    from my_trader_pkg.intel import run_batch

    return run_batch


def _prod_degraded(day: _dt.date, *, prod_db: Path | None = None) -> set[str]:
    """复现当日生产源失败集: 生产库 source_health 中 ok=0 的 source_id.

    只读查询生产库 (getattr 守卫: 旧库/并行集成未落盘无该方法时返回空集);
    生产库不存在 / 打开失败 / 查询失败 → 空集 + 降级日志, 不炸回放链.
    """
    db = _PROD_INTEL_DB if prod_db is None else prod_db
    if not db.exists():
        print(f"  [降级] 生产库不存在 ({db}), 源失败集按空集复现")
        return set()
    # 只读 URI 连接 (P2-2 审计收口): 不触发 IntelStore 构造的 schema 迁移,
    # 回放绝不回写生产库 (SPEC 原则 9).
    conn = None
    try:
        conn = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
        try:
            cur = conn.execute(
                # R2 伴随 (与 store 三查询同口径): 排除 backfill 行 —— 回补失败
                # 不是当日生产失败, 复现为跳过会让回放比生产更笨; NULL 行保留
                # 2026-10-06 普查 C-① 口径对齐: 一并排除 run_kind='gap' —— 空洞
                # 探测 (gap_probe) 是**内容覆盖空洞**不是源故障, store 的
                # failed_source_window 与达标率聚合均已排除 backfill+gap;
                # 回放侧不排则把 gap 行当真失败复现 (生产只读实测 62 条 gap 行,
                # 2026-09-08~10-06, 涉 em_724/xinhua_roll/sina_roll/jin10/gov_flash,
                # 如 09-08 当日 ok=0 行全部来自 gap ⇒ 排后为空集)。
                "SELECT source_id FROM source_health WHERE biz_date=? AND ok=0 "
                "AND (run_kind IS NULL OR run_kind NOT IN ('backfill','gap'))",
                (day.isoformat(),),
            )
        except sqlite3.OperationalError:
            cur = conn.execute(  # 旧 schema 无 run_kind 列: 维持原口径
                "SELECT source_id FROM source_health WHERE biz_date=? AND ok=0",
                (day.isoformat(),),
            )
        out = {str(r[0]) for r in cur.fetchall()}
        # R2 伴随 (B1 移交): 红牌持续区间 —— v1.4 裁决「跳过期间该源不产生
        # 健康行」, 仅按 ok=0 行复现会漏红牌源 (回放重抓 = 比生产更聪明,
        # 违反 §10.3 降级复现)。source_status 为当前态: since <= 当日的降级源
        # 按跳过复现 (历史复位痕迹不可重建, 已知边界)
        try:
            cur2 = conn.execute(
                "SELECT source_id, since FROM source_status WHERE status='degraded'"
            )
            for sid, since in cur2.fetchall():
                if str(since or "")[:10] <= day.isoformat():
                    out.add(str(sid))
        except Exception as e:
            # 旧库无 source_status 表: 维持纯健康行口径 (同款降级留痕, 勿静默 pass)
            print(
                f"  [降级] source_status 降级区间读取失败 ({type(e).__name__} {e}), 维持纯健康行口径"
            )
        return out
    except Exception as e:
        print(f"  [降级] 生产源失败集读取失败 ({type(e).__name__} {e}), 按空集复现")
        return set()
    finally:
        if conn is not None:
            conn.close()


def _restore_upstream_receipt(st: IntelStore, production_db: Path, previous_day: _dt.date) -> None:
    """为盘前批恢复上一交易日的实际盘后必需源收据，沿用批入口自身的校验。"""
    from my_trader_pkg.intel.store import read_only_rows

    try:
        rows = read_only_rows(
            production_db,
            "SELECT ok,n_rows,watermark,note FROM source_health "
            "WHERE biz_date=? AND run_kind='afterclose' AND source_id='cninfo'",
            (previous_day.isoformat(),),
        )
    except sqlite3.Error as exc:
        print(f"  [降级] 上一交易日盘后收据不可读 ({previous_day}): {exc}")
        return
    for row in rows:
        st.record_source_health(
            "cninfo",
            "afterclose",
            previous_day,
            row["ok"] == 1,
            n_rows=row["n_rows"],
            watermark=str(row["watermark"] or ""),
            note=str(row["note"] or ""),
        )


def _restore_predecessor_pool(
    st: IntelStore, production_db: Path, previous_day: _dt.date, day: _dt.date
) -> dict[str, Any] | None:
    """盘前仅继承届时已能读取的上一交易日盘后正式封存。"""
    from my_trader_pkg.common.tz_utils import parse_iso_cn
    from my_trader_pkg.intel.store import (
        read_only_rows,
        read_pool_snapshot_payloads,
        snapshot_payload_hash,
    )
    from my_trader_pkg.intel.time_axis import effective_time, window_bounds

    as_of = effective_time("afterclose")
    _, effective_at = window_bounds("afterclose", previous_day)
    _, cutoff = window_bounds("preopen", day)
    previous_iso = previous_day.isoformat()
    try:
        rows = read_only_rows(
            production_db,
            "SELECT biz_date,as_of,snapshot_id,created_at,row_count,payload_hash "
            "FROM snapshot_seals WHERE kind='pool' AND biz_date=? AND as_of=? "
            "AND state='sealed' AND provenance='sealed'",
            (previous_iso, as_of),
        )
        if not rows:
            return None
        seal = dict(rows[0])
        raw_stamp = seal["created_at"]
        created = (
            parse_iso_cn(raw_stamp) if isinstance(raw_stamp, str) and len(raw_stamp) > 10 else None
        )
        if (
            created is None
            or not effective_at <= created <= cutoff
            or seal["snapshot_id"] != f"pool:{previous_iso}:{as_of}"
        ):
            return None
        payloads = read_pool_snapshot_payloads(production_db, previous_day, as_of=as_of)
        if (
            len(payloads) != seal["row_count"]
            or snapshot_payload_hash(payloads) != seal["payload_hash"]
        ):
            return None
        for payload in payloads:
            entered = parse_iso_cn(payload.get("entered_at"))
            renewed = parse_iso_cn(payload.get("last_renewed_at"))
            if (
                entered is None
                or renewed is None
                or not entered <= renewed <= created
                or payload.get("exited_at") is not None
                or not payload.get("code")
                or not payload.get("event_key")
            ):
                return None
        st.seed_replay_pool_entries(payloads)
        return seal
    except (sqlite3.Error, ValueError, TypeError, AttributeError) as exc:
        print(f"  [降级] 前驱池封存不可用 ({previous_iso} {as_of}): {exc}")
        return None


def _read_replay_cooldowns(production_db: Path, day: _dt.date) -> list[sqlite3.Row] | None:
    """只读生产冷却台账，区分合法空台账和不可得。"""
    from my_trader_pkg.intel.store import read_only_rows

    try:
        return read_only_rows(
            production_db,
            "SELECT code,theme_id,exit_reason,exited_at,reenterable_at FROM pool_reentry_log",
        )
    except (sqlite3.Error, OSError) as exc:
        print(f"  [降级] 历史冷却台账不可读 ({day}): {exc}")
        return None


def _restore_replay_cooldowns(
    st: IntelStore, pending: list[sqlite3.Row], cutoff: _dt.datetime, theme_ids: set[str]
) -> tuple[list[sqlite3.Row], bool]:
    """按主池本批可查询的题材和截止时刻恢复冷却。"""
    from my_trader_pkg.common.tz_utils import parse_iso_cn

    remaining: list[sqlite3.Row] = []
    complete = True
    for row in pending:
        # 主池再入闸读通配空主题与 ChainMap 命中主题。专用泳道可能与真实题材同名。
        if row["theme_id"] and row["theme_id"] not in theme_ids:
            remaining.append(row)
            continue
        raw_exit, raw_until = row["exited_at"], row["reenterable_at"]
        exited, until = parse_iso_cn(raw_exit), parse_iso_cn(raw_until)
        if until is not None and until <= cutoff:
            continue
        if exited is not None and exited > cutoff:
            remaining.append(row)
            continue
        if (
            exited is None
            or until is None
            or (len(raw_exit) <= 10 and exited.date() == cutoff.date())
            or not row["code"]
        ):
            complete = False
            continue
        st.record_reentry(
            row["code"],
            row["theme_id"],
            row["exit_reason"],
            exited.date().isoformat() if len(raw_exit) <= 10 else exited.isoformat(),
            until.date().isoformat() if len(raw_until) <= 10 else until.isoformat(),
        )
    return remaining, complete


@dataclass(frozen=True)
class _ReplayAttemptDb:
    path: Path
    identity: os.stat_result
    production_db: Path

    @classmethod
    def create(cls, path: Path, production_db: Path) -> _ReplayAttemptDb:
        path = path.parent.resolve(strict=True) / path.name
        production_db = production_db.resolve()
        if path in (production_db, _PROD_INTEL_DB.resolve()):
            raise ValueError("题材替换拒绝生产库或其同文件别名")
        # 排他创建取得本次文件身份；同名旧库及已有软链无法沿用。
        with path.open("xb") as stream:
            target = cls(path, os.fstat(stream.fileno()), production_db)
        target.require_path(path)
        return target

    def require_path(self, path: Path) -> None:
        if path.resolve(strict=True) != self.path:
            raise ValueError("题材替换只允许本次回放尝试库")
        current = path.stat()
        for protected in (self.production_db, _PROD_INTEL_DB):
            if protected.is_file() and os.path.samestat(current, protected.stat()):
                raise ValueError("题材替换拒绝生产库或其同文件别名")
        if not os.path.samestat(current, self.identity) or current.st_nlink != 1:
            raise ValueError("题材替换拒绝身份变化或有硬链接的回放尝试库")


def _replace_replay_themes(
    st: IntelStore, snapshot: dict[str, Any] | None, target: _ReplayAttemptDb
) -> None:
    """原子切换本次尝试的题材派生输入，保持题材下线和成员撤销。"""
    main_path = next(row[2] for row in st._conn.execute("PRAGMA database_list") if row[1] == "main")
    target.require_path(Path(main_path))
    if st._conn.in_transaction:
        raise RuntimeError("回放题材替换需要独占事务边界")
    with st._immediate_tx():
        st._conn.execute("DELETE FROM theme_members")
        st._conn.execute("DELETE FROM themes")
        if snapshot is None:
            return
        for theme in snapshot["themes"]:
            theme_id = theme["theme_id"]
            st.upsert_theme(
                theme_id,
                str(theme.get("name") or theme_id),
                keywords=theme.get("keywords"),
                category=str(theme.get("category") or "常驻"),
                tier=theme["tier"],
                source="replay_snapshot",
            )
            for member in snapshot["members"][theme_id]:
                st.upsert_member(theme_id, member)


def _run_replay_batches(
    cfg: IntelConfig,
    st: IntelStore,
    day: _dt.date,
    production_db: Path,
    degraded: set[str],
    target: _ReplayAttemptDb,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, str] | None], bool]:
    from my_trader_pkg.intel.chain_map import ChainMap
    from my_trader_pkg.intel.run_batch_doc_pipeline import _ATTR_ENGINES
    from my_trader_pkg.intel.theme_db import load_chain_map_snapshot
    from my_trader_pkg.intel.time_axis import window_bounds

    run_batch = _batch_module()
    # 网络环境与生产对齐 (2026-09-11): socket 默认超时 30s —— akshare 内部
    # requests 不带 timeout 且无法注入。回放直接调批函数绕过 run_batch.main
    # 的 _prepare_network_env, 缺这层兜底时无超时调用可无限挂起 (池序列重建
    # 1800s 超时的第二形态: 实测单个代理请求可挂 4 分钟且 CPU 零增量)。
    run_batch._prepare_network_env()
    batches: tuple[tuple[str, Any, dict[str, Any]], ...] = (
        ("preopen", run_batch.run_preopen, {}),
        ("preauction", run_batch.run_preauction, {}),
        # 纪要 watch 目录是生产人工投喂渠道, 回放不消费 (保持旧版语义)
        ("afterclose", run_batch.run_afterclose, {"include_minutes": False}),
    )
    chain: dict[str, dict[str, Any]] = {}
    theme_inputs: dict[str, dict[str, str] | None] = {}
    previous_snapshot: dict[str, Any] | None = None
    pending_cooldowns = _read_replay_cooldowns(production_db, day)
    cooldown_complete = pending_cooldowns is not None
    for name, fn, extra in batches:
        try:
            _, cutoff = window_bounds(name, day)
            snapshot = load_chain_map_snapshot(production_db, day, cutoff=cutoff)
            theme_inputs[name] = (
                {"day": snapshot["day"], "created_at": snapshot["created_at"]}
                if snapshot is not None
                else None
            )
            if snapshot != previous_snapshot:
                _replace_replay_themes(st, snapshot, target)
                _ATTR_ENGINES.pop(id(st), None)
                previous_snapshot = snapshot
            if pending_cooldowns:
                theme_ids = (
                    {theme["theme_id"] for theme in snapshot["themes"]} if snapshot else set()
                )
                pending_cooldowns, stage_complete = _restore_replay_cooldowns(
                    st, pending_cooldowns, cutoff, theme_ids
                )
                cooldown_complete = cooldown_complete and stage_complete
            if name == "afterclose":
                # 显式链图使历史空库不会触发生产入口的当前知识种子自愈。
                extra = {**extra, "chainmap": ChainMap.from_store(st)}
            with st.replay_pool_decision_at(cutoff):
                r = fn(
                    cfg,
                    store=st,
                    today=day,
                    live=True,
                    llm_enabled=False,
                    degraded_sources=degraded,
                    **extra,
                )
            chain[name] = {**r.stats, "ok": r.ok is True, "degraded": r.degraded}
            if not r.ok:
                chain[name]["error"] = r.message
        except Exception as e:
            chain[name] = {"ok": False, "error": f"{type(e).__name__} {e}"}
            print(f"  [{name}] 批次回放失败 (降级继续): {type(e).__name__} {e}")
    return chain, theme_inputs, cooldown_complete


def run_day(
    day: _dt.date, *, replay_root: Path | None = None, prod_db: Path | None = None
) -> dict[str, Any]:
    """用独立尝试重放三批，成功时只消费本次盘后批封存的当日池。"""
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.pool_series import APPROXIMATE_REPLAY_SOURCE, TRUE_POOL_SOURCE
    from my_trader_pkg.intel.run_batch_doc_pipeline import _ATTR_ENGINES
    from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.universe import run_universe
    from my_trader_pkg.market.trading_session import (
        is_trading_day_strict,
        next_trading_day,
        previous_trading_day,
    )

    if prod_db is not None and not prod_db.is_file():
        raise FileNotFoundError(f"生产决策库缺失: {prod_db}")
    replay_home = _REPLAY_ROOT if replay_root is None else replay_root
    production_db = _PROD_INTEL_DB if prod_db is None else prod_db
    degraded = _prod_degraded(day) if prod_db is None else _prod_degraded(day, prod_db=prod_db)
    attempt_id = uuid4().hex
    attempt_home = replay_home / day.strftime("%Y%m%d") / attempt_id
    attempt_home.mkdir(parents=True)
    cfg = IntelConfig(data_dir=attempt_home.resolve(strict=True))
    cfg.ensure_dirs()
    target = _ReplayAttemptDb.create(cfg.db_path, production_db)
    previous_day = previous_trading_day(day)
    uni_ok = False
    try:
        uni = run_universe(cfg, today=previous_day)
        uni_ok = bool(uni.get("ok"))
    except Exception as e:
        print(f"  可投域重建失败 ({type(e).__name__}), 准入层当日降级")
    target.require_path(target.path)
    st = IntelStore(target.path)
    try:
        predecessor_pool = None
        if is_trading_day_strict(previous_day):
            predecessor_pool = _restore_predecessor_pool(st, production_db, previous_day, day)
            _restore_upstream_receipt(st, production_db, previous_day)
        chain, theme_inputs, cooldown_complete = _run_replay_batches(
            cfg, st, day, production_db, degraded, target
        )
        chain_ok = all(batch["ok"] for batch in chain.values())
        payloads = (
            st.snapshot_payloads(day, as_of=BATCH_EFFECTIVE["afterclose"]) if chain_ok else []
        )
    finally:
        _ATTR_ENGINES.pop(id(st), None)
        st.close()
    approximate_reasons = []
    if not all(theme_inputs.values()):
        approximate_reasons.append("missing_theme_snapshot")
    if predecessor_pool is None:
        approximate_reasons.append("missing_predecessor_pool")
    if not cooldown_complete:
        approximate_reasons.append("missing_cooldown_state")
    source = None
    if payloads:
        source = APPROXIMATE_REPLAY_SOURCE if approximate_reasons else TRUE_POOL_SOURCE
    st_stats = chain["afterclose"]
    candidate = next_trading_day(day)
    next_day = candidate if is_trading_day_strict(candidate) else None
    rets, opens = _next_performance(payloads, next_day) if payloads and next_day else ([], [])
    mean = round(sum(rets) / len(rets), 2) if rets else None
    up = sum(1 for x in rets if x > 0)
    open_mean = round(sum(opens) / len(opens), 2) if opens else None
    return {
        "day": day.isoformat(),
        "attempt_id": attempt_id,
        "pool_source": source,
        "theme_inputs": theme_inputs,
        "predecessor_pool": predecessor_pool,
        "approximate_reasons": approximate_reasons,
        "next_trading_day": next_day.isoformat() if next_day else None,
        "pool_n": len(payloads),
        "with_ret": len(rets),
        "mean_next_day_pct": mean,
        "up_count": up,
        "open_mean_next_day_pct": open_mean,
        "docs_seen": st_stats.get("docs_seen", 0),
        "docs_new": st_stats.get("docs_new", 0),
        "added": st_stats.get("added", 0),
        **chain,
        "universe_gate": uni_ok,
        "gate_rejected": st_stats.get("gate_rejected", 0),
        "cooldown_rejected": st_stats.get("cooldown_rejected", 0),
        # 口径标注 (采集 SPEC §10.3): 回放 = 重跑口径, 不宣称复现当年实际收集态
        "degraded_sources": sorted(degraded),
        "caliber_note": (
            "回放=重跑口径 (ingested_at=重跑时刻); 源失败集按生产健康度复现 "
            f"{len(degraded)} 源 (无健康度记录按重抓成功); date-only 文档按天级兜底; LLM 关"
        ),
    }


def _next_performance(
    payloads: list[dict[str, Any]], next_day: _dt.date
) -> tuple[list[float], list[float]]:
    """仅查询已确认下一交易日的收盘与开盘，缺当日价格保持空缺。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.daily_market_data import read_daily_frames

    symbols = [
        symbol
        for payload in payloads
        if (symbol := route_plain_to_xt_symbol(str(payload.get("code") or "")))
    ]
    if not symbols:
        return [], []
    try:
        from xtquant import xtdata

    except Exception as e:
        print(f"  [降级] 行情接口不可用 ({type(e).__name__} {e}), 收益口径为空")
        return [], []
    next_day_str = next_day.strftime("%Y%m%d")
    # 次日 1d 批量补数 (2026-09-11 池序列超时治理第二形态): 旧版在票循环内
    # 逐票 xtdata.download_history_data —— 官方文档明确「同步执行, 补充数据
    # 完成后返回」, 单票即一次阻塞终端往返; 池成分 150~200 票 (实测 36 票
    # >15 分钟) 直接吃掉池序列重建 1800s 子进程预算。改为**一次**
    # download_history_data2 全量补 (复用 market_data_sync._download 的
    # faulthandler 硬限 + XP-018「禁 for/while 分批串行调用」纪律),
    # 票循环内只做本地读取。
    try:
        from my_trader_pkg.intel.market_data_sync import _download

        _download(xtdata, symbols, period="1d", start=next_day_str, end=next_day_str, timeout_s=300)
    except Exception as e:
        # 补数失败只降级收益口径 (收益/开盘表现按本地已落数据), 不炸回放
        print(f"  [降级] 次日 1d 批量补数失败 ({type(e).__name__} {e}), 开盘表现按本地数据")
    rets: list[float] = []
    opens: list[float] = []
    read_errors = 0
    for symbol in symbols:
        try:
            frame = read_daily_frames(
                xtdata,
                ["open", "close", "preClose"],
                [symbol],
                period="1d",
                start_time=next_day_str,
                end_time=next_day_str,
                fill_data=False,
            ).get(symbol)
            if frame is None:
                continue
            # 日线权威入口已用 UTC 毫秒归一索引；查询边界、SDK 原始索引均不能证明行身份。
            target_rows = frame.loc[frame.index == next_day_str]
            if len(target_rows) != 1:
                continue
            row = target_rows.iloc[0]
            prev = float(row["preClose"])
        except Exception as e:
            read_errors += 1
            if read_errors == 1:
                print(f"  次日行情读取失败示例 ({symbol}): {type(e).__name__}")
            continue
        if not isfinite(prev) or prev <= 0:
            continue
        for column, values in (("close", rets), ("open", opens)):
            try:
                price = float(row[column])
            except (KeyError, TypeError, ValueError) as exc:
                read_errors += 1
                if read_errors == 1:
                    print(f"  次日行情字段不可用示例 ({symbol} {column}): {type(exc).__name__}")
                continue
            if isfinite(price) and price > 0:
                values.append(round((price / prev - 1.0) * 100.0, 2))
    return rets, opens


def _seed_pool_series_recorded(day: _dt.date) -> dict[str, Any]:
    """R1 录播种子 (Agent SPEC §13.5, #16 分阶段): 生产 pool_admission_log
    当日 admitted → pool_series (= rebuild_pool_series.rebuild_admission).
    录播连续覆盖 ≥20 交易日前为过渡期 (默认 rules), recorded 供对照/先行积累."""
    from scripts.rebuild_pool_series import rebuild_admission

    return rebuild_admission(
        day,
        prod_db=_ROOT / "data" / "intel" / "intel.sqlite",
        series_db=_ROOT / "data" / "intel_replay" / "pool_series.sqlite",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 历史日回放复盘 (盘中批次链)")
    parser.add_argument("--days", required=True, help="逗号分隔 YYYYMMDD")
    parser.add_argument(
        "--decision-source",
        choices=("rules", "recorded", "recompute"),
        default="rules",
        help=(
            "决策来源三态 (Agent SPEC §13.5/#16 分阶段): rules=R0 规则重建(默认,"
            "过渡期口径) | recorded=R1 录播(生产 admission 留痕, 层A同口径) | "
            "recompute=R2 LLM重算(未开放, 输入未积累)"
        ),
    )
    args = parser.parse_args(argv)
    days = [_dt.datetime.strptime(d, "%Y%m%d").date() for d in args.days.split(",") if d]
    results = []
    for d in days:
        print(f"\n=== 回放 {d} (盘中批链 preopen→preauction→afterclose → 下一交易日表现) ===")
        try:
            if args.decision_source == "recompute":
                print("  [skip] R2 LLM 重算未开放 (输入未积累, SPEC §13.5)")
                continue
            res = run_day(d)
            res["decision_source"] = args.decision_source
            if args.decision_source == "recorded":
                res["recorded_seed"] = _seed_pool_series_recorded(d)
        except Exception as e:
            print(f"  回放失败: {type(e).__name__} {e}")
            continue
        results.append(res)
        print(
            f"  池 {res['pool_n']} 只 (有行情 {res['with_ret']}) | "
            f"次日均值 {res['mean_next_day_pct']}% | 上涨 {res['up_count']} | "
            f"文档 {res['docs_seen']} 新 {res['docs_new']} 入池 {res['added']}"
        )
        for name in ("preopen", "preauction", "afterclose"):
            if res[name].get("ok") is False:
                print(f"    [{name}] 批失败: {res[name].get('error')}")
    out_path = _REPLAY_ROOT / "replay_report.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps(results, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    print(f"\n回放报告: {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
