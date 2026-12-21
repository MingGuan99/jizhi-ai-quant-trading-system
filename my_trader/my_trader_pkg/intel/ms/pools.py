"""中短线池池管理 (SPEC 20260909 §7.3): run_ms_scan 日频初筛批 (P1 骨架).

- ms.scan (primary): 盘后可投域 → 涨停序列构建 (board_series) → 涨停溢价
  三指标 (premium) → 情绪环境闸 (sentiment_gate) → ms_board_series 落库 +
  引擎 A 连板五维评分 + 空间赔率 (ms.scoring) → ms_scores 落库 +
  ms_primary_YYYYMMDD.json (payload_hash 幂等重跑哈希一致); 纯机械无 LLM.
- ms.watch / ms.core: P3/P4/P5 专属 (DSH 快评/双签/周度重评), 本模块仅提供
  文件路径 helper, 不预支其批实现.
- 池治理留痕: 入池/淘汰全量写 pool_admission_log (pool_layer=ms_scan),
  淘汰留痕率 ≥80% (父 SPEC §8.3 纪律, 镜像 lt/mt 写法).

权威口径收敛 (禁另写同语义双实现):
- 涨停价/分档复用 ``momentum_entry`` (board_series 内部已单一接明);
- 涨停溢价三指标 / 情绪环境闸为 ms.premium / ms.sentiment_gate 纯函数权威,
  本模块只做 IO 装配 (读库/读文件/落盘), 不改口径.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import time as _time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.market_data.pack import canonical_sha256
from my_trader_pkg.intel.market_data_sync import feed_freshness
from my_trader_pkg.intel.ms import board_series, premium, sentiment_gate
from my_trader_pkg.intel.ms.board_envelope import publish_board_artifact
from my_trader_pkg.intel.ms.exits_gates import batch_evidence_loaders
from my_trader_pkg.intel.ms.quality import build_ms_quality, upstream_gap_note
from my_trader_pkg.intel.ms.market_input import (
    MarketInputPackError,
    pack_board_loader,
    pack_factor_loader,
    validate_ms_market_input_pack,
)
from my_trader_pkg.intel.ms.snapshot_gate import (
    snapshot_consumption_block,
    snapshot_lineage,
)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.ms.pools")

# 池文件层受控枚举: primary (ms.scan 引擎 A 日文件) / trend (引擎 B 周文件);
# watch/core 常驻 SQLite 条目 (P2+ 消费), 传入即 ValueError
_FOLDER_DAY_LAYERS = ("primary", "trend")  # 日文件层 (C-11 退役旧别名后仅此两档)


def payload_hash(entries: list[Any]) -> str:
    """池文件 entries 的载荷哈希 (幂等重跑一致): 仅业务载荷, 不含运行期时间戳.

    与 mt.pools.payload_hash 同语义 (归一排序 JSON 键); 各泳道自持一份是既定
    惯例 (mt 自持 / lt 不用), 非双实现. 自持豁免登记: 股票池跨泳道口径对照表_20260913.md 口径 9 (C-06 登档).
    """
    canon = json.dumps(entries, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def ms_pool_file_path(cfg: Any, pool_id: str, biz_date: _dt.date) -> Path:
    """权威池名 → ms 产物文件路径 (UI/批共用, 禁散落拼路径).

    只接受 ``"ms.scan"`` (文件层 primary) 与 ``"trend"`` (引擎 B 周文件);
    watch/core 无日文件 (SQLite 常驻条目), 其余传入即 ValueError (P2+ 消费).

    **2026-09-13 消兼容层 (架构收敛 C-11)**: 退役旧别名 ``"scan"`` / ``"primary"``
    —— 生产调用方仅 pools_ui 一处传 ``"primary"`` (已迁移 ``"ms.scan"``), 同型先例 =
    st 2026-09-12 退役同款别名 (只接受 ``"st.scan"``, 钉子改钉「拒绝」).
    """
    if str(pool_id) == "ms.scan":
        layer = "primary"
    elif str(pool_id) == "trend":
        layer = "trend"
    else:
        raise ValueError(f"ms 文件层非法: {pool_id!r}（只接受 'ms.scan' / 'trend'）")
    return cfg.ms_dir / f"ms_{layer}_{biz_date.strftime('%Y%m%d')}.json"


def _env_file_path(cfg: Any, biz_date: _dt.date) -> Path:
    return cfg.ms_dir / f"ms_env_{biz_date.strftime('%Y%m%d')}.json"


def read_prev_env(cfg: Any, before: _dt.date) -> dict[str, Any] | None | Unknown:
    """读 ``before`` 前一交易日 (交易日历) 的 ms_env 文件 (prev_promotion_rate 用).

    审计 MS-02 (2026-11-24): 旧实现 glob「<before 最近一份」, ms_scan 缺跑时把十几个
    交易日前的晋级率当昨日 (11-20 读到 11-04)。现只认 ``previous_trading_day(before)``
    当日文件: 缺失 → ``None`` (前值缺日, 不桥接更早文件); 读失败/损坏 → ``Unknown``.
    消费侧 (情绪闸 ``prev_promotion_rate``) 两者都走 fail-closed 保守分支。
    """
    best = _env_file_path(cfg, previous_trading_day(before))
    if not best.is_file():
        return None
    try:
        return json.loads(best.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("ms_env 前值读取失败 (读值未知) %s: %r", best.name, e)
        return Unknown("prev ms_env unreadable")


# 大文件棘轮拆分 (2026-09-14): 回建批搬至 ms.backfill, 宿主保留再导出
# (既有调用面 ms_pools.run_ms_board_backfill 不受影响, 同 market_loader 先例).
from my_trader_pkg.intel.ms.backfill import run_ms_board_backfill
from my_trader_pkg.intel.ms.market_loader import (
    _daily_board_context,
    _default_board_loader,
    _hist_dates_before,
    _seg_boundary_day as _seg_boundary_day,
    _seg_covered_days as _seg_covered_days,
)


def run_ms_scan(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    board_loader: Callable[..., tuple[dict[str, list[board_series.BoardRow]], str]] | None = None,
    fast_exits_runner: Callable[..., dict[str, Any]] | None = None,
    market_input_pack: Any = None,
    require_market_input_pack: bool = False,
    allow_backfill_snapshot: bool = False,
) -> dict[str, Any]:
    """ms_scan 批 (SPEC §7.3): 可投域 → 涨停序列 → 溢价三指标 + 情绪闸 →
    ms_board_series + 引擎 A 连板五维评分 + 空间赔率 → ms.scan 文件.

    today=None 取最近可投域快照日; board_loader(cfg, codes, *, biz_date) →
    (rows_by_code, 末根日) (测试注入点; 默认走 board_series + xtdata). 引擎 A
    评分 (P2): 涨停候选 × 全市场横截面因子 → 五维评分 + 分型 (board_leader/
    trend_surge) + 连板型空间赔率 (H_path 历史库未积累 → 赔率 None, 只出 watch
    不出 core, 诚实降级) → ms_scores 落盘. 批尾调用三快闸机械扫描 (SPEC §8.3/
    §15-3, 2026-09-13 F-02① 接线): 只留痕 pool_admission_log (pool_layer=ms_exit)
    不改池成员, ``fast_exits_runner`` 为测试注入点 (默认 ``ms.exits.run_ms_fast_exits``),
    收盘序列复用批内 rows_by_code (零新增取数), 扫描异常不冒泡 (主批照常).
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.ebb.day_flag import is_ebb_day
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.thermometer import read_thermo

    own = store is None
    st = store or IntelStore(cfg.db_path)
    started = _time.perf_counter()
    try:
        # 数据日钉定 = 刚收盘交易日 D (now_cn), 非「最新可投域快照日」。后者
        # 16:10 universe 批落盘后指向次日 D+1 (未来日, 无涨停序列数据), 据其定
        # biz_date 会静默空跑 (时间序耦合 = 架构腐败)。ms 日频「今日复盘、次日
        # 配置」: 数据日=D (universe_D 昨 16:10 已落, thermo_D/ebb_D 当日落),
        # 与 mt_scan 沿用 universe_dates(limit=1) (目标日=D+1 因子用最新数据)
        # 语义不同, 故此处不拷贝 mt 口径 (架构收敛: 拒绝不适配的日期口径)。
        # 业务日走**唯一生成者**（SPEC §8.1 `batch_key_source`；本议题 R1）：日历日口径；
        # 交易日语义只在写闸，**不得**混进 key。
        biz_date = business_day(today, now=None if today is not None else now_cn())
        pack_evidence: dict[str, Any] = {}
        if require_market_input_pack:
            try:
                pack_evidence = validate_ms_market_input_pack(market_input_pack, biz_date)
            except MarketInputPackError as exc:
                # P1 required pack 闸必须早于 universe/board/factor 读取，确保失败不
                # 触发任何 ms_* replace 或空池覆盖；调用方只会写失败心跳。
                return {
                    "ok": False,
                    "degraded": True,
                    "message": f"ms_scan 行情 pack 拒绝: {exc} (保留旧结论不撤回)",
                    "stats": {
                        "market_input_pack": "blocked",
                        "market_input_pack_error": str(exc),
                        "elapsed_s": round(_time.perf_counter() - started, 3),
                    },
                }
        # 收盘/交易日闸 (债-22, 2026-09-14): ms 日频产物是「该业务日盘后信号」
        # (ms_env / ms_scores / ms_primary), 盘中/非交易日落盘 = 生成盘后结论
        # (2026-09-09 实证 mt_primary 13:25 盘中落盘; ms 同型缺口)。仅对
        # **today=None 自动路径** (生产调度 16:25 / 盘中重跑) 生效: 交易日且
        # 已收盘才可落盘; 显式 today (--date 回放/补跑/测试) 视为调用方人工
        # 确认, 跳过收盘闸 (回放历史日不受墙钟约束)。交易日判定走日历
        # (调休补交易周六仍须落行), 禁 weekday 近似。
        if today is None:
            from my_trader_pkg.market.trading_session import is_trading_day

            _now = now_cn()
            _closed = biz_date < _now.date() or (
                biz_date == _now.date() and _now.time().replace(tzinfo=None) >= _dt.time(15)
            )
            _trading_day = is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10)))
            if not (_trading_day and _closed):
                return {
                    "ok": False,
                    "degraded": True,
                    "message": (
                        f"目标交易日 {biz_date.isoformat()} "
                        + ("非交易日" if not _trading_day else "尚未收盘")
                        + ", 禁止生成盘后信号 (保留当日旧结论不撤回)"
                    ),
                    "stats": {},
                }
        rows = st.universe_rows(biz_date)
        if not rows:
            # 无可投域快照 ≠ 当日无涨停结论: 不撤回当日已有数据 (快照恢复后
            # 重跑会原子替换); 24h 审计 20260910 P2-1 修复 (原实现先删后报,
            # 重跑遇快照缺失即清空当日评分).
            return {
                "ok": False,
                "degraded": True,
                "message": f"无可投域快照 ({biz_date.isoformat()}), ms_scan 拒绝空跑",
                "stats": {},
            }
        # A1-02: 回补/不可执行快照不得进入日常产出链 (历史重建显式豁免)。
        snapshot_metadata = None
        _read_snapshot_meta = getattr(st, "universe_snapshot_metadata", None)
        if callable(_read_snapshot_meta):
            snapshot_metadata = _read_snapshot_meta(biz_date)
        snapshot_lineage_meta = snapshot_lineage(snapshot_metadata)
        if not allow_backfill_snapshot:
            blocked = snapshot_consumption_block(snapshot_metadata)
            if blocked is not None:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": (
                        f"快照为回补/不可执行 ({blocked}), 日常批拒绝消费 "
                        f"({biz_date.isoformat()}); 保留当日旧结论不撤回 "
                        "(历史重建须显式 allow_backfill_snapshot=True)"
                    ),
                    "stats": {
                        "snapshot_lineage": snapshot_lineage_meta,
                        "preserve_previous": True,
                    },
                }
        investable = [r for r in rows if r.get("in_investable")]
        codes = [str(r["code"]) for r in investable]
        file_source = None
        from my_trader_pkg.intel.market_data import MarketInputPack

        if isinstance(market_input_pack, MarketInputPack):
            from functools import partial

            from my_trader_pkg.intel.pool_file_inputs import PoolFileInputs

            try:
                file_source = PoolFileInputs(market_input_pack, "ms_scan", codes, biz_date)
            except (OSError, TypeError, ValueError, KeyError) as exc:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": f"行情文件输入失败，保留旧结论: {exc}",
                    "stats": {"preserve_previous": True},
                }
            board_loader = pack_board_loader(market_input_pack, file_source=file_source)
        loader = board_loader
        if loader is None and market_input_pack is not None:
            loader = pack_board_loader(market_input_pack)
        if require_market_input_pack and loader is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "ms_scan 行情 pack 未提供 stock_daily board_loader (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": pack_evidence,
                    "market_input_pack_error": "board_loader_missing",
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        loader = loader or _default_board_loader
        rows_by_code, last_bar_day = loader(cfg, codes, biz_date)
        # 新鲜度判据 (2026-09-12 换, 规则 pool_write_retract_guard §2.6 同型收尾):
        # 有效数据日 = 各码末根日期**众数** + 覆盖率比例下限, 禁 ``max`` 极值代理。
        # 装载器返回的 ``last_bar_day`` 是全码 max —— 个别码有当日 bar 即恒 ≥ 业务日
        # (2026-09-10 实证: 5219 码中 4633 止于 09-04、仅 8 码有当日 bar, max 仍等于
        # 业务日 → 闸放行 → 按「今日无涨停」重算当日分, 正是本闸要防的语义)。
        # 判据值随结果落 stats (含降级分支): 「闸放行了」不可从结果反推 (台账 2026-09-11)。
        day_counts = Counter(
            hist[-1].biz_date.replace("-", "") for hist in rows_by_code.values() if hist
        )
        stamp = biz_date.strftime("%Y%m%d")
        # 判据唯一实现 ``market_data_sync.feed_freshness`` (2026-09-13 收编): 原内联
        # ``feed_day != stamp or ratio < FEED_COVERAGE_MIN`` 与新上的 ms_trend 入口闸
        # 同语义 —— 权威常量早已单源, 判据本身也必须单源, 否则就是「同语义双实现」。
        fresh = feed_freshness(day_counts, stamp, expected_n=len(set(codes)))
        feed_stats = {
            "feed_day": fresh["feed_day"],
            "fresh_n": fresh["fresh_n"],
            "coverage_n": fresh["sample_n"],
            "coverage_ratio": fresh["coverage"],
            "last_bar_day": last_bar_day,
        }
        if not fresh["ok"]:
            # 行情数据面未就绪 (xtdata 全失败返回空 或 大面积陈旧; 样本 0 亦判不 ok):
            # 当日涨停结论不可得, 不得把「无数据」当「无涨停」撤回当日旧分.
            return {
                "ok": False,
                "degraded": True,
                "message": (
                    f"{fresh['message']} ({biz_date.isoformat()}), ms_scan 保留当日旧数据不撤回"
                ),
                "stats": {
                    "investable_n": len(codes),
                    **feed_stats,
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }

        ctx = _daily_board_context(rows_by_code, biz_date)
        ind = premium.premium_indicators(
            prev_limit_codes=ctx["prev_limit_codes"],
            prev_close=ctx["prev_close"],
            today_close=ctx["today_close"],
            today_limit_codes=ctx["today_limit_codes"],
        )

        # 情绪环境闸同源输入: 温度计四段 × ebb 退潮日旗 × 溢价三指标
        thermo_stage: str | None = None
        t = read_thermo(cfg, biz_date)
        if t:
            thermo_stage = t.get("stage")
        ebb, _flag = is_ebb_day(cfg, biz_date)
        prev = read_prev_env(cfg, biz_date)
        prev_promo = (
            prev.get("promotion_rate") if prev is not None and not is_unknown(prev) else None
        )
        env_stage, env_coeff = sentiment_gate.classify_env(
            thermo_stage=thermo_stage,
            ebb=ebb,
            avg_premium=ind.get("avg_premium"),
            relay_rate=ind.get("relay_rate"),
            promotion_rate=ind.get("promotion_rate"),
            prev_promotion_rate=prev_promo,
            strong_pct=float(cfg.ms_premium_strong_pct),
            starter_pct=float(cfg.ms_premium_starter_pct),
            relay_strong_pct=float(cfg.ms_relay_strong_pct),
            coeffs=sentiment_gate.coeffs_from_cfg(cfg),
        )

        # 涨停梯队落库 (仅当日涨停码; 盘中封单字段 P1 恒 None, 诚实降级; theme_id
        # 由题材库映射填充, 无映射诚实空串)
        from my_trader_pkg.intel.ms.catalyst import (
            _default_ms_factor_loader,
            build_theme_context,
            pack_coverage_gate,
            refresh_ms_signals,
        )
        from my_trader_pkg.intel.ms.lhb_late import lhb_day_quality
        from my_trader_pkg.intel.pool_file_inputs import OPTIONAL_FILE_DIMENSIONS as _OPT_DIMS
        from my_trader_pkg.intel.ms.event import (
            event_candidate_codes,
            run_event_stage,
            score_event_candidates,
        )
        from my_trader_pkg.intel.ms.scoring import (
            DIMS,
            board_run_gain_pct,
            board_space_odds,
            five_dim_score,
            watch_gate,
        )
        from my_trader_pkg.intel.ms.transfer import (
            monitor_tags,
            read_transfer_monitor,
            run_ms_transfer_suggest,
            write_transfer_monitor,
        )

        theme_ctx = build_theme_context(st, as_of=biz_date)
        theme_of = theme_ctx["theme_of"]
        themes_of = theme_ctx["themes_of"]
        # H_path 题材级别空间板高 (§6.3, 2026-09-11 P4 接线): 近 60 日历史序列
        # (严格早于 biz_date, 不含当日 —— 当日序列尚在写盘且候选自身当日涨停不
        # 得自指) + 题材级别映射 → 级别 p50; 样本 <20 → 该级别 None (只出 watch
        # 不出 core). 2026-09-11 审计: 原实现 limit=60 在落当日序列之前读, 首跑
        # 不含当日、重跑含当日挤掉最旧日 → 首跑≠重跑; 现读 61 日再滤 d<biz_date
        # 截 60, 首跑/重跑窗口恒一致 (确定性).
        hist_dates = _hist_dates_before(st.ms_board_series_dates(limit=61), biz_date)
        hist_board = {d: st.ms_board_series_rows(d) for d in hist_dates}
        h_path_by_level = board_series.h_path_stats(
            hist_board, theme_level_of=theme_ctx["level_of"]
        )
        today_rows = sorted(
            ctx["today_rows"],
            key=lambda r: (-r.board_count, -(r.amount if r.amount is not None else 0.0), r.code),
        )
        # §14.1 候选集封单/首封快照: 复用既有东财涨停池 (fetch_zt_lhb → zt_pool,
        # 已含 首次封板时间/炸板次数/封板资金/换手率) 回填 ms_board_series 预留列.
        # 与 §14.1「不新增第三方依赖」不冲突 —— zt_pool 是既有采集非新增; 缺席
        # 诚实 None (涨停质量软因子退化为 1d 可得字段, 只排序不升门槛).
        zt_by_code = {
            r["code"]: r
            for r in (
                file_source.limit_events(biz_date)
                if file_source is not None
                else st.zt_pool_rows(biz_date)
            )
        }
        board_rows = [
            {
                "code": row.code,
                "is_limit_up": True,
                "board_count": row.board_count,
                "limit_pct": row.limit_pct,
                "turnover": (zt_by_code.get(row.code) or {}).get("turnover"),
                "amount": row.amount,
                "first_seal": (zt_by_code.get(row.code) or {}).get("first_seal"),
                "break_times": (zt_by_code.get(row.code) or {}).get("break_times"),
                "seal_amount": (zt_by_code.get(row.code) or {}).get("seal_amount"),
                "theme_id": theme_of.get(row.code, ""),
                # 涨停行的 high 也落盘 (2026-09-11 审计 B3 配套): 炸板率判定
                # 需要区分「0 炸板」与「high 数据缺席」—— 全行 high 缺席时
                # 快环诚实报 None, 不把数据缺位伪装成 0% 健康读数。
                "payload": {"high": row.high},
            }
            for row in today_rows
        ] + [
            # 炸板行 (2026-09-10 补缺 §8.4): 盘中触及涨停未封住 —— 1d high 可得,
            # 不编造盘中字段; 不入评分, 供高位股炸板率读数 (无此行则分母不可算)
            {
                "code": row.code,
                "is_limit_up": False,
                "board_count": 0,
                "limit_pct": row.limit_pct,
                "amount": row.amount,
                "theme_id": theme_of.get(row.code, ""),
                "payload": {
                    "touched_limit": True,
                    "high": row.high,
                    "prev_board_count": ctx["prev_board_by_code"].get(row.code),
                },
            }
            for row in ctx["today_break_rows"]
        ]

        # 板块共振数 (引擎 A 龙头辨识维输入): 同题材当日涨停家数
        limit_codes = {row.code for row in today_rows}
        board_counts = {row.code: row.board_count for row in today_rows}
        resonance: dict[str, int] = {}
        for code in limit_codes:
            tid = theme_of.get(code)
            if tid:
                resonance[code] = sum(1 for c2 in limit_codes if tid in (themes_of.get(c2) or []))

        # 引擎 A 连板五维评分 (P2) + 引擎 C 事件候选评分 (2026-09-10 补缺 §5.3):
        # 共享同一次全市场取数 (横截面分位口径唯一权威), 事件码由人工立项指定
        # 判型 (forced_path=event_pulse), 不参与连板/趋势推断.
        event_codes = [c for c in event_candidate_codes(st, biz_date=biz_date) if c in codes]
        event_set = set(event_codes)
        # 引擎 A 板候选排除事件码 (2026-09-11 审计 A3): 同日同码既涨停又有人工事件
        # 假设时, forced_path 会把 board 行的 path_type 写成 event_pulse (双路径
        # 重复留痕, 且板型假设审批当日取不到板型评分行 → 恒判陈旧); 事件码的
        # 评分/留痕只由引擎 C (score_event_candidates) 承载.
        board_codes = [row.code for row in today_rows if row.code not in event_set]
        candidates = board_codes + event_codes
        factor_loader = (
            partial(_default_ms_factor_loader, data_source=file_source)
            if file_source is not None
            else (pack_factor_loader(market_input_pack) if market_input_pack is not None else None)
        )
        if require_market_input_pack and factor_loader is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "ms_scan 行情 pack 未提供 factor_loader (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": pack_evidence,
                    "market_input_pack_error": "factor_loader_missing",
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        factor_loader = factor_loader or _default_ms_factor_loader
        loader_kwargs: dict[str, Any] = {
            "biz_date": biz_date,
            "board_counts": board_counts,
            "resonance": resonance,
            "forced_path": {c: "event_pulse" for c in event_codes},
        }
        loader_out = (
            factor_loader(cfg, st, codes, candidates, **loader_kwargs) if candidates else {}
        )
        packs = loader_out.get("packs") or {}
        industry_map_ctx = loader_out.get("industry_map") or {}
        # 取数覆盖率撤回守卫在排雷判定之后统一执行 (见下方 pack_coverage_gate):
        # 全失败与部分失败超阈值同判据 (审计 F-06, 2026-09-12 —— 原实现只拦
        # 「板候选全无 pack」, 30% 缺失时仍全量替换, 缺失码当日旧分被误撤回)。

        # 排雷否决闸 ①—④ 装配触点 (SPEC §6.1; 2026-09-11 轨道 C):
        # 判定原语由 #5065 在 ``ms/review.py`` 落地 (landmine_verdicts /
        # landmine_payload_fields / landmine_admission_row), 其提交明确「调度/
        # 装配触点另行协调」—— 本节即该触点: ms_scan 逐候选判定 → 命中不评分/
        # 不入池, payload 写 landmine_hit 三键 (SPEC §6.1 留痕形态) + 台账
        # rejected 主因码 (候选不静默消失)。成本纪律: 只对候选集 (~10²) 判定,
        # 绝不全可投域 (5000+) 逐码 check_entry。
        from my_trader_pkg.intel.ms.review import (
            landmine_admission_row,
            landmine_payload_fields,
            landmine_verdicts,
        )

        landmine = landmine_verdicts(cfg, st, biz_date, candidates, xtdata=file_source, packs=packs)
        landmine_hits = {c: v for c, v in landmine.items() if v.get("hit")}

        # 取数覆盖率撤回守卫 (审计 F-06, 2026-09-12): 与引擎 B (``run_ms_trend``)
        # 同一权威闸同语义 —— 候选取数**部分**失败超阈值即整批不替换 (旧实现只拦
        # 「板候选全无 pack」, 30% 缺失时仍全量替换 → 缺失码当日旧分被当「当日无
        # 评分」撤回; 权威 pool_write_retract_guard.md: 取数失败 vs 当日确实无结果
        # 不可区分时不得撤回)。分母剔除排雷命中码: 其一票否决不评分
        # (``missing=["landmine"]``), 无 pack 不属取数失败。
        need_pack = [c for c in candidates if c not in landmine_hits]
        cov = pack_coverage_gate(need_pack, packs)
        if not cov["ok"]:
            return {
                "ok": False,
                "degraded": True,
                "message": (
                    f"{cov['message']} ({biz_date.isoformat()}), ms_scan 保留当日旧数据不撤回"
                ),
                "stats": {
                    "investable_n": len(codes),
                    "limit_n": len(board_codes),
                    # 判据值可核 (权威 pool_write_retract_guard.md §2.6): 取数失败总数
                    # + 两形态分解 (无 pack 键 / 有键但数据面空), 禁从结果反推
                    "missing_pack_n": cov["missing_n"],
                    "missing_pack_ratio": cov["ratio"],
                    "pack_key_missing_n": cov["pack_key_missing_n"],
                    "pack_no_data_n": cov["no_data_n"],
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                    "market_input_pack": pack_evidence,
                },
            }
        if cov["missing_n"]:
            # 阈值内少量失败不静默 (失败码另有 admission no_factor_pack 留痕);
            # 两形态分列, 便于区分「键缺失」与「取数返回空」
            logger.warning(
                "ms_scan 部分取数失败: %d/%d 只 (无pack %d + 数据面空 %d), 照常替换",
                cov["missing_n"],
                len(need_pack),
                cov["pack_key_missing_n"],
                cov["no_data_n"],
            )

        entries: list[dict[str, Any]] = []
        scored_rows: list[dict[str, Any]] = []
        admission: list[tuple[str, str, str, str, str, str]] = []
        scan_id = uuid.uuid4().hex  # 本轮标识: 准入载荷 + 重跑撤回留痕的原轮次 (MS-05)
        board_tag = {"engine": "board", "scan_id": scan_id}
        for row in today_rows:
            if row.code in event_set:
                # 事件码不写板型行: 评分/留痕归引擎 C (2026-09-11 审计 A3)
                continue
            if row.code in landmine_hits:
                # 排雷一票否决: 不评分 (total 恒 None)、不进扫描池准入; 但保留
                # 评分行 + 条目 + 台账三处留痕, 供 DSH/审计追溯命中原因 (§6.1).
                verdict = landmine_hits[row.code]
                scored_rows.append(
                    {
                        "code": row.code,
                        "path_type": "",
                        "dims": {},
                        "total_score": None,
                        "upside_u": None,
                        "downside_d": None,
                        "odds_ratio": None,
                        "env_coeff": env_coeff,
                        "payload": {
                            **landmine_payload_fields(verdict),
                            "missing": ["landmine"],
                            "board_count": row.board_count,
                            "theme_id": theme_of.get(row.code, ""),
                            "board_count_note": "排雷否决: 不评分",
                        },
                    }
                )
                entries.append(
                    {
                        "code": row.code,
                        # 审计 2026-09-13 · TH2-D-06: 产物 entry 必须携带 theme_id,
                        # 否则 UI 题材集中度恒 "无 theme_id" 不可用 (同批 ms_scores
                        # 已在用同一 theme_of, 不新造第二套归属逻辑)
                        "theme_id": theme_of.get(row.code, ""),
                        "reviews": {
                            "ms_landmine": {
                                "reasons": list(verdict.get("reasons") or ()),
                                "evidence": [dict(e) for e in (verdict.get("evidence") or ())],
                                "degraded": bool(verdict.get("degraded")),
                            }
                        },
                        "final": {
                            "admitted": False,
                            "needs_review": True,
                            "notes": "排雷否决闸命中 (§6.1 一票否决): "
                            + ", ".join(verdict.get("reasons") or ()),
                        },
                    }
                )
                row_adm = landmine_admission_row(biz_date, row.code, verdict)
                if row_adm is not None:
                    admission.append(row_adm)
                continue
            pack = packs.get(row.code)
            total: float | None = None
            path_type = ""
            missing: list[str] = []
            odds_ratio: float | None = None
            if pack is not None:
                dims = pack.get("dims") or {}
                path_type = str(pack.get("path_type") or "")
                scored_dims, total, missing = five_dim_score(cfg, dims, path_type)
                if total is not None:
                    # 连板型空间赔率 (§6.3): H_path = 该票题材级别的 p50 (历史
                    # 龙头板高分位; 样本 <20 → None 只出 watch, 诚实降级)
                    row_theme = theme_of.get(row.code, "")
                    row_level = theme_ctx["level_of"].get(row_theme) or ""
                    odds = board_space_odds(
                        r=row.limit_pct,
                        h_now=row.board_count,
                        h_path=(h_path_by_level.get(row_level) or {}).get("p50"),
                        # §6.3 高位接盘折减: 已实现涨幅 = 本轮连板累计涨幅
                        # (1d 可得机械口径; 2026-09-11 审计: 该参数无调用方传参
                        # 恒 0, 条款实际未生效)
                        already_gained_pct=board_run_gain_pct(row.limit_pct, row.board_count),
                        lambda_=float(cfg.ms_board_lambda),
                        downside_pessimistic=float(cfg.ms_board_downside_pessimistic),
                    )
                    odds_ratio = odds.get("odds_ratio")
                    dims_up: dict[str, float | None] = {k: v for k, v in scored_dims.items()}
                    scored_rows.append(
                        {
                            "code": row.code,
                            "path_type": path_type,
                            "dims": dims_up,
                            "total_score": total,
                            "upside_u": odds.get("upside_u"),
                            "downside_d": odds.get("downside_d"),
                            "odds_ratio": odds_ratio,
                            "env_coeff": env_coeff,
                            "payload": {
                                "dims": {dim: scored_dims.get(dim) for dim in DIMS},
                                "missing": missing,
                                "board_count": row.board_count,
                                "resonance": resonance.get(row.code),
                                "theme_id": theme_of.get(row.code, ""),
                                "factors": pack.get("factors") or {},
                                "env_stage": env_stage,
                                # 排雷三键恒在 (SPEC §6.1 留痕形态; 未命中写 0,
                                # 消费侧 review/cli 按固定键读不缺键)
                                **landmine_payload_fields(landmine.get(row.code)),
                            },
                        }
                    )
            ok, reason = watch_gate(cfg, total)
            admitted = ok
            entry: dict[str, Any] = {
                "code": row.code,
                # 审计 2026-09-13 · TH2-D-06: 同落点 1 (ms_scores 已带, entry 曾漏)
                "theme_id": theme_of.get(row.code, ""),
                "reviews": {
                    "ms_scan": {
                        "board_count": row.board_count,
                        "limit_pct": row.limit_pct,
                        "is_limit_up": row.is_limit_up,
                        "score": total,
                        "path_type": path_type,
                        "missing": missing,
                    }
                },
                "final": {
                    "admitted": admitted,
                    "needs_review": total is None or not admitted,
                    "notes": (
                        ""
                        if admitted
                        else (
                            f"五维评分未达 watch 门槛: {reason}"
                            if total is not None
                            else "评分缺失 (insufficient_factors)"
                        )
                    ),
                },
            }
            entries.append(entry)
            admission.append(
                (
                    biz_date.isoformat(),
                    "ms_scan",
                    row.code,
                    "admitted" if admitted else "rejected",
                    reason if not admitted else "board_candidate",
                    # engine 归因 (2026-09-13 审计 F-07): 三引擎同写 pool_layer=
                    # "ms_scan" 而自然键不含 engine 维 —— 同码同决策后写覆盖先写后
                    # 靠本键归因 (裁决见 store.log_admissions docstring)。
                    json.dumps(
                        {"board_count": row.board_count, "score": total, **board_tag},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            )
        # 板序列、评分和准入台账同事务提交；前置闸口失败不写半批；返回值是本批落库行。
        batch_rows = st.ms_publish_batch(
            biz_date,
            board_rows=board_rows,
            score_rows=scored_rows,
            admission_rows=admission,
            scan_id=scan_id,
        )
        # A2-04: 674 (ms_publish_batch) 已提交、880 (publish_board_artifact) 尚未
        # 发布之间的非关键步骤一律降级留痕, 不抛异常、不阻断 artifact 发布; 关键
        # 发布本身 (publish_board_artifact / env 原子写) 仍按原语义失败上浮。
        post_publish_degraded: list[str] = []

        def _degrade(step: str, exc: BaseException) -> None:
            note = f"{step}降级: {str(exc)[:80]}"
            post_publish_degraded.append(note)
            logger.warning("ms_scan %s (降级留痕, 不阻断发布): %s", step, str(exc)[:120])

        # 引擎 C 事件候选评分 (§5.3), 含排雷/取数失败留痕与 A2-04 降级 (event 模块).
        event_out = run_event_stage(
            cfg=cfg,
            st=st,
            biz_date=biz_date,
            event_codes=event_codes,
            packs=packs,
            landmine_hits=landmine_hits,
            codes=codes,
            degrade=_degrade,
        )

        # 启动信号四型 (§7.2), 重算/落盘下沉 catalyst (失败不阻断日批).
        signal_n = refresh_ms_signals(cfg, st, biz_date, file_source)

        cfg.ms_dir.mkdir(parents=True, exist_ok=True)
        # 反身性快环 (§8.4, 2026-09-10 补缺): 高标分位/晋级率三连降/溢价转负/
        # 总龙首阴 → 衰竭读数, 内嵌 ms_scan 随 env 落盘 (慢环由周批 ms_review 装配)
        from my_trader_pkg.intel.ms.reflexivity import run_ms_reflexivity

        # A2-03: 用本轮已提交 board 行, 不读可能仍是上一代的 store 指针。
        reflex: dict[str, Any] | None
        try:
            reflex = run_ms_reflexivity(
                cfg,
                st,
                biz_date,
                avg_premium=ind.get("avg_premium"),
                board_rows=batch_rows["board_rows"],
            )
        except Exception as e:  # A2-04: 降级留痕, 不阻断 env/artifact 发布
            _degrade("反身性快环", e)
            reflex = None
        reflexivity_payload: dict[str, Any] = {}
        if reflex is not None:
            reflexivity_payload = {
                "fast_exhausted": reflex["fast_exhausted"],
                "action": reflex["action"],
                "signals": reflex["quick"]["signals"],
                "high_board_pctile": reflex["quick"]["high_board_pctile"],
                "promotion_3down": reflex["quick"]["promotion_3down"],
                "prev_day_gap": reflex["quick"]["prev_day_gap"],
            }
        env_payload: dict[str, Any] = {
            "date": biz_date.isoformat(),
            "relay_rate": ind.get("relay_rate"),
            "promotion_rate": ind.get("promotion_rate"),
            "avg_premium": ind.get("avg_premium"),
            "median_premium": ind.get("median_premium"),
            "divergence": ind.get("divergence"),
            "samples": ind.get("samples"),
            "thermo_stage": thermo_stage,
            "ebb": ebb,
            "env_stage": env_stage,
            "env_coeff": env_coeff,
            # 空 dict = 快环不可用 (读侧 read_latest_quick / exits 按 invalid 处理),
            # 不用半填结构冒充有效读数。
            "reflexivity": reflexivity_payload,
        }
        atomic_write_json(_env_file_path(cfg, biz_date), env_payload)

        # 跨泳道移交监控 (§8.5, 2026-09-10 补缺): mt/lt.watch 短窗加速 (连续涨停 /
        # RPS60 跃升) → 监控提示落盘 + 当日条目打标 (只打标, 不加分、不改池成员;
        # 同 §14-4 精神). 提示装配非关键路径: 失败不阻断日批, 退回上一份落盘.
        transfer: dict[str, Any] | None = None
        try:
            transfer = (
                run_ms_transfer_suggest(cfg, st, biz_date, rps_loader=file_source.rps60)
                if file_source is not None
                else run_ms_transfer_suggest(cfg, st, biz_date)
            )
            write_transfer_monitor(cfg, transfer)
        except Exception as e:
            logger.warning("跨泳道移交提示装配失败 (不阻断日批): %s", str(e)[:120])
            try:
                transfer = read_transfer_monitor(cfg, biz_date)
            except Exception as fallback_exc:  # A2-04: 回退读也失败 → 降级留痕
                _degrade("移交提示回退读", fallback_exc)
                transfer = None
        try:
            tags = monitor_tags(transfer)
        except Exception as e:  # A2-04: 打标失败不阻断发布
            _degrade("移交打标", e)
            tags = {}
        if tags:
            entries_by_code = {str(e["code"]): e for e in entries}
            for code in sorted(tags):
                existing = entries_by_code.get(code)
                if existing is not None:
                    existing["reviews"]["ms_transfer"] = tags[code]
                    continue
                entries.append(
                    {
                        "code": code,
                        # 审计 2026-09-13 · TH2-D-06: 同落点 1/2 (移交打标条目)
                        "theme_id": theme_of.get(code, ""),
                        "reviews": {"ms_transfer": tags[code]},
                        "final": {
                            "admitted": False,
                            "needs_review": True,
                            "notes": (
                                "跨泳道移交监控 (§8.5): 只打标不改评分, "
                                "核心池归属不自动变更 (人工复核后走审批留痕)"
                            ),
                        },
                    }
                )

        pool_path = ms_pool_file_path(cfg, "ms.scan", biz_date)
        try:
            lhb_quality = lhb_day_quality(st, cfg, biz_date)
        except Exception as e:  # A2-04: 龙虎榜质量读失败 → 空质量 + 降级留痕
            _degrade("龙虎榜质量", e)
            lhb_quality = {}
        quality = build_ms_quality(
            file_source_present=file_source is not None,
            optional_dims=_OPT_DIMS["ms_scan"],
            lhb_quality=lhb_quality,
            scan_id=scan_id,
            # 文档缺席 vs 「当日真无涨停」: 与 bc scan_helpers 同口径
            # (zt_expected=bool(1d 涨停行), zt_document_missing=zt_expected and not 文档行)。
            # 零涨停日 today_rows 为空且 zt_by_code 为空 → 不可判文档缺席, 不得误降级。
            zt_pool_present=bool(zt_by_code) or not today_rows,
            industry_status=industry_map_ctx,
        )
        if post_publish_degraded:
            # A2-04: 后发布降级进 artifact 的 upstream_gaps (artifact 随 **quality 落盘)
            quality["upstream_gaps"] = [
                *(quality.get("upstream_gaps") or []),
                *post_publish_degraded,
            ]
            quality["post_publish_degraded"] = list(post_publish_degraded)
        gap_note = upstream_gap_note(quality)
        try:
            entries_payload_hash = payload_hash(entries)
        except Exception as e:  # A2-04: 哈希不可算 → 空串 + 降级留痕 (不阻断发布)
            _degrade("载荷哈希", e)
            entries_payload_hash = ""
        artifact = {
            "date": biz_date.isoformat(),
            "snapshot_id": "close",  # pool_contract C1: S4 收盘快照
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {
                "engine": "ms.board_series",
                "llm_enabled": False,
                "shadow": True,
            },
            "env": env_payload,
            "degraded": quality["degraded"],
            **quality,
            "market_input_pack": pack_evidence or None,
            "payload_hash": entries_payload_hash,
            "entries": entries,
        }
        # 同代 envelope 使用本事务的板侧行，发布顺序见 board_envelope。
        publisher = getattr(st, "ms_publish_generation", None)
        if publisher is not None:
            publish_board_artifact(
                pool_path,
                artifact,
                biz_date,
                st,
                publisher,
                board_rows=batch_rows["board_rows"],
                score_rows=batch_rows["score_rows"],
            )
        else:
            atomic_write_json(pool_path, artifact)

        # 三快闸机械触发 + pool_admission_log 留痕 (SPEC §8.3/§15-3; 2026-09-13 接线
        # 收口 F-02①: 原实现仅测试调用、生产无调用方 → ms_exit 层永久无数据)。
        # 形态镜像 st 泳道 (st_scan 批尾调 scan_and_apply_exits): 只留痕不改池成员。
        # SM-1 (2026-12-01): 收盘序列与当日 bar 证据面 (末根日期/交易所前收/权威跌停)
        # 同源回放批内 rows_by_code (零新增取数) —— 陈旧/除权码不伪造 board_fail。
        price_loader, bar_loader = batch_evidence_loaders(rows_by_code)

        runner = fast_exits_runner
        if runner is None:
            from my_trader_pkg.intel.ms.exits import run_ms_fast_exits

            runner = run_ms_fast_exits
        try:
            exit_out = runner(
                cfg, st, biz_date, price_loader=price_loader, today_bar_loader=bar_loader
            )
        except Exception as e:  # 留痕批异常不冒泡 (主批照常落盘)
            exit_out = {
                "ok": False,
                "degraded": True,
                "skipped": False,
                "message": f"三快闸扫描异常 (不动作): {str(e)[:80]}",
                "stats": {},
            }
            logger.warning("ms_scan 三快闸扫描异常 (不动作, 主批照常): %s", str(e)[:120])
        exit_stats = exit_out.get("stats") or {}
        # 退出扫描未完成时把原因上浮到批 message (失败可见, 不留白)
        exit_note = (
            ""
            if exit_out.get("ok")
            else f" [{str(exit_out.get('message') or '三快闸未完成')[:80]}]"
        )

        n_limit = len(today_rows)
        n_admitted = sum(1 for e in entries if e["final"]["admitted"])
        # 监控打标条目只有 ms_transfer 复核段 (无 ms_scan 段): 计数按段取用,
        # 不得裸取 e["reviews"]["ms_scan"] (跨泳道移交候选今日未涨停时必崩).
        n_scored = sum(
            1 for e in entries if (e["reviews"].get("ms_scan") or {}).get("score") is not None
        )
        try:
            content_sha256 = canonical_sha256(artifact)
        except Exception as e:  # A2-04: 摘要不可算 → 空串 + stats 降级留痕
            _degrade("产物摘要", e)
            content_sha256 = ""
        return {
            "ok": True,
            "degraded": quality["degraded"],
            "message": (
                f"ms_scan 完成: 可投域 {len(codes)} 只, 涨停 {n_limit} 只 "
                f"({len(ctx['prev_limit_codes'])} 只昨日涨停对照), 五维评分 {n_scored} 只, "
                f"初筛入围 {n_admitted} 只, 事件候选评分 {event_out.get('scored_n', 0)} 只, "
                f"排雷否决 {len(landmine_hits)} 只, "
                f"启动信号 {signal_n} 条, "
                f"三快闸留痕 {int(exit_stats.get('written_n') or 0)} 行 "
                f"(主体 {int(exit_stats.get('subjects_n') or 0)} 只){exit_note}, "
                f"情绪桩 {env_stage} (系数 {env_coeff}) → {pool_path} "
                f"(引擎 A 连板评分, 影子观察期仅落盘不部署){gap_note}"
            ),
            "stats": {
                "investable_n": len(codes),
                "limit_n": n_limit,
                "prev_limit_n": len(ctx["prev_limit_codes"]),
                "scored_n": n_scored,
                "admitted_n": n_admitted,
                "event_candidate_n": event_out.get("event_n", 0),
                "event_scored_n": event_out.get("scored_n", 0),
                "signal_n": signal_n,
                "event_outside_investable_n": int(event_out.get("outside_n", 0)),
                "landmine_n": len(landmine_hits),
                # 三快闸接线留痕 (F-02①, 2026-09-13): 主批产物不受扫描结果影响,
                # 失败/降级在此可观测 (留痕行数 = 写进 pool_admission_log 的 ms_exit 行)
                "fast_exit_written_n": int(exit_stats.get("written_n") or 0),
                "fast_exit_subjects_n": int(exit_stats.get("subjects_n") or 0),
                "fast_exit_hits_n": int(exit_stats.get("hits_n") or 0),
                "fast_exit_ok": bool(exit_out.get("ok")),
                "fast_exit_degraded": bool(exit_out.get("degraded")),
                # 覆盖率留痕 (审计 F-06, 2026-09-12; 判据值可核 §2.6): 与 run_ms_trend
                # 同键位, 阈值内少量取数失败照常替换但可观测 (失败码另有 admission 留痕)
                "missing_pack_n": cov["missing_n"],
                "missing_pack_ratio": cov["ratio"],
                "pack_key_missing_n": cov["pack_key_missing_n"],
                "pack_no_data_n": cov["no_data_n"],
                "market_input_pack": pack_evidence,
                "pool_scan_output": {"content_sha256": content_sha256},
                "post_publish_degraded": list(post_publish_degraded),
                **quality,
                "rerun_retracted": batch_rows["rerun_retracted"],
                "samples": ind.get("samples"),
                "relay_rate": ind.get("relay_rate"),
                "promotion_rate": ind.get("promotion_rate"),
                "avg_premium": ind.get("avg_premium"),
                "env_stage": env_stage,
                "env_coeff": env_coeff,
                **feed_stats,
                "elapsed_s": round(_time.perf_counter() - started, 3),
                "path": str(pool_path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "ms_pool_file_path",
    "payload_hash",
    "read_prev_env",
    "run_ms_board_backfill",
    "run_ms_scan",
]
