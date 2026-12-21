"""bc 泳道日批 (SPEC 20260912 §5.1/§6/§7): ``run_bc_scan`` P1 骨架 + P3 退出扫描。

批序（16:35，与 st_scan 16:30 / ms_scan 16:25 错峰）：
可投域 → 当日 zt_pool 行 × 1d 自算复检 → **复用 st 五档**（环境层唯一权威）叠加
bc 周历/双冰点/失灵熔断/底部信号 → 辨识度六因子 + 副属性六加分 + 六形态 →
总分装配与两轨判定 → bc_env / bc_factors_daily / bc_hypotheses 落库 +
pool_admission_log 留痕 + ``bc_primary_YYYYMMDD.json``（payload_hash 幂等）。

三条纪律：
1. **环境层零复制**：五档取 ``st_env`` 行（bc 不自算、不自造阶段命名，§6.4）；
2. **撤回守卫**（规则 ``pool_write_retract_guard.md``）：数据源不可用（无可投域
   快照 / 行情不新鲜 / 覆盖低于硬线 / 缺 st_env 档位）时**不重写**已落库的评分、
   假设与日文件，仅在当日尚无日文件时落一份显式降级标记；
3. **环境闸为零则不出清单**：退潮档（系数 0）或熔断 degraded → 当日不产生任何
   ``admitted`` 条目（只观察、不输出），但环境行与因子明细照常落库供 PIT 复盘。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
import sqlite3
import time as _time
import uuid
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import disclosure as bcdis
from my_trader_pkg.intel.bc import env as bcenv
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc import factors as bcf
from my_trader_pkg.intel.bc import hypotheses as bch
from my_trader_pkg.intel.bc import params as bcparams
from my_trader_pkg.intel.bc import patterns as bcpat
from my_trader_pkg.intel.bc import scan_helpers as _scan_helpers
from my_trader_pkg.intel.bc import scoring as bcsc
from my_trader_pkg.intel.bc import seats as bcseats
from my_trader_pkg.intel.bc import share_evidence as _bcev
from my_trader_pkg.intel.bc import theme as bctheme

# 五闸价格类扫描已原样搬迁到 ``bc.hypotheses``（2026-09-13 纯搬迁）；此处再导入保持调用面
from my_trader_pkg.intel.bc.hypotheses import _scan_exit_gates
from my_trader_pkg.intel.bc.market_input import (
    BcMarketInputPackError,
    HistoricalLimitPool,
    historical_limit_notes,
    pack_market_loader,
    previous_limit_known,
    validate_bc_market_input_pack,
)
from my_trader_pkg.intel.bc.market_loader import _default_market_loader
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market.trading_session import is_trading_day, previous_trading_day

logger = logging.getLogger("intel.bc.pools")

_FILE_LAYERS = ("primary",)
#: 环境历史回看行数：熔断窗口是「最近 ``env_fusing_window`` 个冰点信号」而非自然行；
#: 按实测密度（约 5.66 交易日/信号）攒满 12 信号约需 68 个交易日，旧 24 行截断恒 insufficient（P1-1）。
_ENV_HISTORY_LIMIT = 200


def payload_hash(entries: list[Any]) -> str:
    """池文件 entries 的载荷哈希（幂等重跑一致）：仅业务载荷，不含运行期时间戳。

    与 st/ms/lt 同语义（归一排序 JSON 键）；各泳道自持一份是既定惯例，非双实现。
    """
    canon = json.dumps(entries, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def bc_pool_file_path(cfg: Any, pool_id: str, biz_date: _dt.date) -> Path:
    """权威池名 ``"bc.scan"`` → 产物文件路径（UI/批共用，禁散落拼路径）。"""
    if str(pool_id) != "bc.scan":
        raise ValueError(f"bc 文件层非法: {pool_id!r}（只接受 'bc.scan'）")
    layer = str(_FILE_LAYERS[0])
    return cfg.bc_dir / f"bc_{layer}_{biz_date.strftime('%Y%m%d')}.json"


@_scan_helpers.bc_scan_publication  # 同库 bc 发布互斥 + 归档失败显式结果 (RD-11(b))
def run_bc_scan(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    market_loader: Callable[..., dict[str, Any]] | None = None,
    params: bcparams.BcParams | None = None,
    market_input_pack: Any = None,
    require_market_input_pack: bool = False,
    historical_limit_pool: HistoricalLimitPool | None = None,
) -> dict[str, Any]:
    """bc_scan 批：环境闸 → 因子/形态 → 评分/两轨 → 落库 + 日文件 + 五闸退出扫描。

    ``store=None`` 取 ``IntelStore(cfg.db_path)``；``market_loader`` 为测试注入点
    （默认 ``bc.market_loader._default_market_loader``）；``params`` 缺省读
    ``configs/bc_params.toml``（缺失即抛 ``BcParamsError``，fail-closed）。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.market_data.caller import (
        read_scheduled_bc_environment_approval,
        scheduled_input_now,
        scheduled_invocation_identity,
    )
    from my_trader_pkg.intel.st.env import read_close_environment_proof
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.thermometer import read_thermo

    p = params or bcparams.load_bc_params()
    own = store is None
    db_path = Path(cfg.db_path)
    st = store or IntelStore(db_path)
    started = _time.perf_counter()
    try:
        now = now_cn()
        # 业务日走**唯一生成者**（SPEC §8.1 `batch_key_source`；本议题 R1）：日历日口径。
        # 交易日语义只在写闸（is_trading_day），**不得**混进 key。
        biz_date = business_day(today, now=now)
        pack_evidence: dict[str, Any] = {}
        if require_market_input_pack:
            try:
                pack_evidence = validate_bc_market_input_pack(market_input_pack, biz_date)
            except BcMarketInputPackError as exc:
                # required pack 闸必须早于 universe/行情读取，确保失败不触发
                # bc_env/factors/hypotheses/pool 文件任何写入，旧池保持不变。
                return {
                    "ok": False,
                    "degraded": True,
                    "message": f"bc_scan 行情 pack 拒绝: {exc} (保留旧结论不撤回)",
                    "stats": {
                        "market_input_pack": "blocked",
                        "market_input_pack_error": str(exc),
                        "elapsed_s": round(_time.perf_counter() - started, 3),
                    },
                }
        closed = biz_date < now.date() or (
            biz_date == now.date() and now.time().replace(tzinfo=None) >= _dt.time(15)
        )
        trading_day = is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10)))
        env_writable = trading_day and closed
        pool_path = bc_pool_file_path(cfg, "bc.scan", biz_date)
        rows = st.universe_rows(biz_date)
        data_notes: list[str] = []
        hard_notes: list[str] = []

        def _note(msg: str, *, hard: bool = False) -> None:
            data_notes.append(msg)
            if hard:
                hard_notes.append(msg)

        if not rows:
            _note(f"无可投域快照: {biz_date}", hard=True)
        if not closed:
            _note("目标交易日尚未收盘，禁止生成盘后清单", hard=True)
        investable = sorted({str(r["code"]) for r in rows if r.get("in_investable")})
        # 环境档：**复用 st_env 当日行**（bc 不自算五档，§6.4）
        st_env_row = st.st_env_by_date(biz_date.isoformat())
        environment_proof = None
        if any(scheduled_invocation_identity()):
            try:
                checked_at = scheduled_input_now("bc_scan")
                approved = read_scheduled_bc_environment_approval(biz_date, checked_at)
                environment_proof = read_close_environment_proof(
                    cfg.st_dir, biz_date, checked_at, st_env_row
                )
                if environment_proof != approved:
                    raise ValueError("实际读取的 ST 环境已换版，与本次批准证明不符")
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": f"bc_scan ST 环境拒绝: {exc} (保留旧结论不撤回)",
                    "stats": {
                        "st_environment_error": str(exc),
                        "market_input_pack": pack_evidence,
                        "elapsed_s": round(_time.perf_counter() - started, 3),
                    },
                }
        # 历史沙箱复制了环境账，按封存输入重算，不能继承原库的待发身份。
        quarantined: dict[str, str] = {}
        if (
            env_writable
            and historical_limit_pool is None
            and (
                recovered := _scan_helpers.resume_bc_scan_publication(
                    st, pool_path, biz_date, db_path=db_path, quarantined=quarantined
                )
            )
        ):
            return recovered
        stage = str((st_env_row or {}).get("stage") or "")
        st_env_degraded = bool(((st_env_row or {}).get("payload") or {}).get("degraded"))
        if st_env_degraded:
            _note("当日 st_env 已降级：兜底档位不可作为有效环境，须先重跑 st_scan", hard=True)
        if not stage:
            _note(f"当日 st_env 档位缺失（{biz_date}）：bc 环境层无权威输入", hard=True)
        prev_bd = previous_trading_day(biz_date)
        # 行业唯一口径 = 行情包申万一级（R1）：文档只给成员与盘中字段，行业一律不取。
        zt_today = bctheme.drop_document_industry(st.zt_pool_rows(biz_date))
        prev_zt_today = bctheme.drop_document_industry(st.zt_pool_rows(prev_bd))
        zt_docs_today = zt_today
        limit_history = {}
        if historical_limit_pool is not None:
            if market_input_pack is not None or require_market_input_pack or biz_date >= now.date():
                raise ValueError("历史涨停池仅允许显式历史回补消费")
            zt_today, today_proof = historical_limit_pool.select(biz_date, investable, zt_today)
            prev_zt_today, prev_proof = historical_limit_pool.select(
                prev_bd, investable, prev_zt_today
            )
            limit_history = {"today": today_proof, "previous": prev_proof}
        upstream: dict[str, Any] = {
            "biz_date": biz_date.isoformat(),
            "prev_biz_date": prev_bd.isoformat(),
            "zt_pool_today": bool(zt_today),
            "zt_pool_prev": bool(prev_zt_today),
        }
        if environment_proof is not None:
            upstream["st_environment"] = environment_proof
        if limit_history:
            upstream["limit_pool"] = limit_history
        market_codes = sorted(
            set(investable)
            | ({str(r["code"]) for r in zt_today} if market_input_pack is None else set())
        )
        loader = market_loader
        if loader is None and market_input_pack is not None:
            loader = pack_market_loader(market_input_pack)
        if require_market_input_pack and loader is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "bc_scan 行情 pack 未提供 market_loader (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": pack_evidence,
                    "market_input_pack_error": "market_loader_missing",
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        loader = loader or _default_market_loader
        loader_error: Exception | None = None
        try:
            market = (loader(cfg, market_codes, biz_date) or {}) if rows and closed else {}
        except Exception as e:
            logger.warning("bc_scan 行情读取失败，发布降级标记: %r", e)
            market, loader_error = {}, e
            _note("行情读取失败", hard=True)
        if require_market_input_pack and not (rows and closed):
            # 无可投域快照或未收盘时 market 恒为空，若继续走下方绑定检查会误报
            # 「financial,limit_pool 未绑定」，把排障引向错误方向（审计 20261120 H7）。
            return {
                "ok": False,
                "degraded": True,
                "message": "bc_scan 前置未就绪: " + "; ".join(hard_notes) + " (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": pack_evidence,
                    "market_input_pack_error": "precondition_unready",
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        if require_market_input_pack:
            # 装载异常与真缺绑定分开报（2026-11-25）：异常不得再伪装成「数据集未绑定」。
            failure = _scan_helpers.pack_market_failure(market, loader_error)
            if failure is not None:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": failure[1] + " (保留旧结论不撤回)",
                    "stats": {
                        "market_input_pack": pack_evidence,
                        "market_input_pack_error": failure[0],
                        "elapsed_s": round(_time.perf_counter() - started, 3),
                    },
                }
            if "jgjj_by_code" not in market and isinstance(market.get("financial"), dict):
                market["jgjj_by_code"] = market["financial"]
            limit_rows = market.get("limit_pool_rows", market.get("limit_pool"))
            if isinstance(limit_rows, list):
                zt_today = [dict(row) for row in limit_rows if isinstance(row, dict)]
        if "limit_pool_prev_rows" in market:
            prev_zt_today = market["limit_pool_prev_rows"]
        # 行情包可替换扫描行，但不能把权威文档断供顶包成「就绪」（2026-12-02 假绿）。
        upstream["zt_pool_effective_today"] = bool(zt_today)
        upstream["zt_pool_effective_prev"] = bool(prev_zt_today)
        universe = bctheme.universe_industry(market.get("industry_sw1"), biz_date.isoformat())
        for reason, hard in bctheme.universe_notes(universe):  # R2：整体不可用才整批降级
            _note(reason, hard=hard)
        source_gate = scan_source_gate(
            market,
            biz_date,
            investable,
            st_env_row,
            zt_today,
            require_upstream=p.require_upstream,
            zt_documents=zt_today if limit_history else zt_docs_today,
            historical_limit_unavailable=limit_history.get("today", {}).get("state")
            == "unavailable",
        )
        upstream["zt_pool_doc_n"] = source_gate["zt_document_n"]
        upstream["zt_pool_doc_missing"] = source_gate["zt_document_missing"]
        upstream["zt_pool_doc_row_conflict"] = source_gate["zt_document_row_conflict"]
        feed_day = source_gate["feed_day"]
        market_fresh = source_gate["market_fresh"]
        closes_today = source_gate["closes_today"]
        bars_by_code: dict[str, list[bcbars.Bar]] = market.get("bars_by_code") or {}
        if not market_fresh or not closes_today:
            _note(f"当日行情缺失或日期不匹配 (1d 有效数据日 {feed_day or '无'})", hard=True)
        n_cov = source_gate["n_cov"]
        cov_pct = source_gate["cov_pct"]
        cov_hard_fail = source_gate["cov_hard_fail"]
        if cov_hard_fail:
            _note(
                f"可投域当日 1d 覆盖 {cov_pct:.1f}% < 硬线 {_COV_HARD_PCT:g}% "
                f"(覆盖 {n_cov}/{len(investable)}), 判定数据源不可用",
                hard=True,
            )
        index_note = str(market.get("index_note") or "")
        if index_note:
            _note(f"指数读数不可用/陈旧（{index_note}）：底部信号与 §6.4 交叉验证降级")
        feed_cov_n = int(market.get("feed_cov_n") or 0)
        feed_total_n = int(market.get("feed_total_n") or 0)
        if feed_total_n and feed_cov_n < feed_total_n:
            _note(f"数据面有效数据日覆盖 {feed_cov_n}/{feed_total_n}（众数外的少数码止于旧日）")
        unusable_bars_n = int(market.get("bars_unusable_n") or 0)
        if unusable_bars_n:
            _note(
                f"行情 bar 缺 open/low/volume 补取 {unusable_bars_n} 根 → 该标的当日"
                "判据不可算（不伪造；形态/均线类判据随之降级）"
            )
        # 当日涨停池是严格档硬输入，前一日缺失只降级。区分源不可用与真实零涨停。
        zt_expected_from_1d = source_gate["zt_expected_from_1d"]
        zt_upstream_failed = source_gate["zt_upstream_failed"]
        upstream["zt_expected_from_1d"] = zt_expected_from_1d
        upstream["failed"] = bool(zt_upstream_failed)
        if limit_history:
            daily_n = len(market.get("limit_up_codes_1d") or ())
            limit_history["today"]["independent_daily_rows_n"] = daily_n
            for reason, hard in historical_limit_notes(upstream, independent_daily_n=daily_n):
                _note(reason, hard=hard)
        elif zt_upstream_failed:
            _note(_scan_helpers.zt_upstream_gap_note(biz_date, market, source_gate), hard=True)
        elif not zt_today:
            # 1d 复算亦无涨停 ⇒ 零涨停日，与上游断供区分（不虚标降级）
            _note(f"当日涨停池文档为空: {biz_date}（1d 复算亦无涨停，按零涨停日处理）")
        prev_known = previous_limit_known(market, prev_zt_today, prev_bd, limit_history)
        upstream["zt_pool_prev_known"] = prev_known  # A-05：降级类别判据（自愈窗口内缺口）
        # 题材首日只与同口径（同一份映射）的前一日行业集合比较（C-02）；不可判为 None。
        prev_industries = bctheme.prev_industry_set(
            prev_zt_today, universe, prev_known=prev_known, **bctheme.listing_window(market, p)
        )
        if not limit_history and not prev_known:
            _note(f"前一交易日涨停池文档缺失: {prev_bd}（断板回踩题材归属降级）", hard=True)

        # ---- 环境闸（复用 st 五档 + bc 扩展） ----
        # 幂等: 历史排除当日及以后的行 (重跑不重算当日档, SPEC §16); BC-04: 只认以前一交易日
        # 结尾的连续历史, 停摆缺口后冰点次日比/冰点计数/熔断窗口重置并留痕。
        prev_env_rows, env_gap, prev_fusing, fusing_gap = bcenv.env_history_with_fusing(
            st.bc_env_recent(_ENV_HISTORY_LIMIT), biz_date, previous_trading_day, p
        )
        if env_gap:
            _note(env_gap)
        stages_history = [str(r.get("stage") or "") for r in prev_env_rows[-6:]]
        if stage:
            stages_history.append(stage)
        board_amount_topn = 0.0
        market_amount = 0.0
        for code, amount in (market.get("amounts_today") or {}).items():
            if not isinstance(amount, (int, float)) or not math.isfinite(amount):
                continue
            market_amount += float(amount)
            if int((market.get("boards_today") or {}).get(code) or 0) >= 2:
                board_amount_topn += float(amount)
        # 熔断信号 = 全部连续历史（不截断；evaluate_fusing 内部先滤 None 再取末窗，P1-1）。
        fusing_ratios = _fusing_ratios_from_history(prev_env_rows)
        # 当日「冰点次日上涨占比」= 新的熔断信号样本（仅当**前一交易日**为冰点才有意义）
        today_ratio = (
            _up_ratio(closes_today, market.get("closes_prev") or {})
            if len(stages_history) >= 2 and stages_history[-2] == bcenv.STAGE_ICE
            else None
        )
        if today_ratio is not None:
            fusing_ratios = [*fusing_ratios, today_ratio]
        thermo_stage = ""
        t = read_thermo(cfg, biz_date)
        if t:
            thermo_stage = str(t.get("stage") or "")
        env_row = bcenv.build_env(
            biz_date,
            p,
            # 缺档不得回落 STAGE_ICE（冰点=最高档 1.0）；未知档经 stage_coeff 落 0（P3-10）。
            stage=stage or "unknown",
            stages_history=stages_history,
            fusing_ratios=fusing_ratios,
            prev_fusing_state=prev_fusing,
            index_bars=market.get("index_bars") or [],
            board_amount_topn=board_amount_topn or None,
            market_amount=market_amount or None,
            thermo_stage=thermo_stage,
            fusing_history_gap=fusing_gap,
        )
        env_row["payload"] = {
            "notes": env_row["notes"],
            "fusing_detail": env_row["fusing_detail"],
            "bottom_notes": env_row["bottom_notes"],
            "ice_next_up_ratio": today_ratio,
            "hard_notes": hard_notes,
            "data_notes": data_notes,
            "scan_id": uuid.uuid4().hex,
            "cov_pct": round(cov_pct, 2),
            "feed_day": feed_day,
            "env_history_gap": env_gap,
        }
        env_coeff = float(env_row["env_coeff"])
        allow_new, gate_reason = bcexits.env_allows_new(
            p, stage=env_row["stage"], fusing_state=str(env_row["fusing_state"])
        )
        if not allow_new:
            _note(f"环境闸关闭新仓：{gate_reason}")

        scan_id = str(env_row["payload"]["scan_id"])
        # 撤回需新证据；放宽档以降级标记保留可算结果（pool_write_retract_guard）。
        market_unavailable = source_gate["market_unavailable"]
        upstream_ready = source_gate["upstream_ready"]
        # 行情类失败优先（其诊断信息更基础）；上游闸只在行情面健康时才改变终态理由。
        upstream_block = source_gate["upstream_block"]
        if market_unavailable or upstream_block:
            # 上游未就绪**不落「空结论」标记文件**（数据源失败 ≠ 空结论，规则
            # pool_write_retract_guard §0）：该日自然缺席，``bc_review`` 回溯到上一交易日，
            # 而不是读到一份 entries=[] 的伪清单。行情不可用仍按原行为落标记（UI 需感知故障日）。
            if env_writable and not pool_path.exists() and not upstream_block:
                cfg.bc_dir.mkdir(parents=True, exist_ok=True)
                atomic_write_json(
                    pool_path,
                    {
                        "date": biz_date.isoformat(),
                        "snapshot_id": "close",  # pool_contract C1
                        "degraded": True,
                        "scan_id": scan_id,
                        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                        "meta": {"engine": "bc.scoring", "llm_enabled": False, "shadow": True},
                        "env": env_row,
                        "payload_hash": payload_hash([]),
                        "entries": [],
                        "retract_guard": "market_unavailable",
                    },
                )
            why = "；".join(hard_notes) or "原因未留痕"
            retract_reason = "upstream_not_ready" if upstream_block else "market_unavailable"
            gap_kind = source_gate["zt_gap_kind"]
            headline = (
                f"bc_scan 上游未就绪 (1d 复算涨停 {len(market.get('limit_up_codes_1d') or ())} 只，"
                f"当日涨停池{gap_kind}; {why})"
                if upstream_block
                else (
                    f"bc_scan 数据源不可用 (可投域 {len(investable)} 只, 当日 1d 覆盖 "
                    f"{n_cov} 只, 有效数据日 {feed_day or '无'}; {why})"
                )
            )
            return {
                "ok": False,
                "degraded": True,
                "message": (
                    f"{headline}, 保留当日旧数据不撤回 (因子/假设/日文件均未重写"
                    + (
                        "；严格档 require_upstream=true，上游就绪后重跑即原子替换)"
                        if upstream_block
                        else ")"
                    )
                ),
                "stats": {
                    "investable_n": len(investable),
                    "bar_coverage_n": n_cov,
                    "bar_coverage_pct": round(cov_pct, 2),
                    "feed_day": feed_day,
                    "stage": env_row["stage"],
                    "env_coeff": env_coeff,
                    "fusing_state": env_row["fusing_state"],
                    "fusing_evaluable": env_row["fusing_evaluable"],
                    "admitted_n": 0,
                    "retract_guard": retract_reason,
                    "upstream": upstream,
                    "upstream_ready": upstream_ready,
                    "require_upstream": bool(p.require_upstream),
                    "market_input_pack": pack_evidence,
                    "path": str(pool_path),
                    "timings": market.get("timings"),  # C-11 装载分段计时（秒）
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }

        # ---- 全市场分位底座（辨识度/副属性用；不跨缺口拼接） ----
        amounts_universe = [
            float(b.amount)
            for bars in bars_by_code.values()
            for b in bars[-1:]
            if b.amount is not None and math.isfinite(b.amount)
        ]
        closes_universe = [
            float(b.close) for bars in bars_by_code.values() for b in bars[-1:] if b.valid
        ]
        ret60 = {
            c: v
            for c, v in (market.get("ret60_by_code") or {}).items()
            if isinstance(v, (int, float)) and math.isfinite(v)
        }
        ret60_universe = list(ret60.values())
        # 超跌 = 「60 日跌幅分位 > 80%」⇒ 必须对**跌幅**（−收益率）取分位；直接对收益率取
        # 分位会把「涨得最多的前 20%」判成超跌（2026-09-13 深检实测方向相反）。
        neg_ret60_universe = [-v for v in ret60_universe]
        float_mv = market.get("float_mv_by_code") or {}
        list_days = market.get("list_days_ago") or {}
        top_table, top_note = top_turnover_table_pit_gated(cfg, biz_date)
        if top_note:
            _note(top_note)
        # BC-N08：股本/市值逐票证据 + 聚合计数；整面未取数必须降级（真实空域不降级）。
        share_ev, share_note, share_hard = _bcev.collect_with_note(
            market, investable=investable, closes_today=closes_today
        )
        if share_note:
            _note(share_note, hard=share_hard)
        zt_by_code = {str(r["code"]): r for r in zt_today}
        # 送转预期三腿（§6.2/§5.4）：每股公积金（loader 财务面）+ 小市值（流通市值门槛，
        # 参数表第 28 项）+ 披露前 3~5 日窗口（周批刷新的缓存，缺失即置 0 不伪造）
        jgjj_by_code = market.get("jgjj_by_code") or {}
        if not jgjj_by_code:  # financial 为 bc 的 optional（UP-02）：缺失只让送转加分置 0
            _note("财务面缺失：送转加分置 0")
        if iso_note := _scan_helpers.financial_isolation_note(market):
            _note(iso_note)
        disclosure_cal, disclosure_note = _scan_helpers.disclosure_calendar_gated(cfg, biz_date)
        if disclosure_note:
            _note(disclosure_note)
        equity_codes, equity_failed = _equity_event_codes(
            st, biz_date, window_days=int(p.bonus_equity_window_days)
        )
        if equity_failed:  # C-09：读取失败不是无事件
            _note("股权事件读取失败：股权加分置缺读数")
        boards_today = market.get("boards_today") or {}
        boards_prev = market.get("boards_prev") or {}
        limit_up_codes = set(market.get("limit_up_codes_1d") or ())
        if historical_limit_pool is not None:
            limit_up_codes.update(historical_limit_pool.sealed_event_codes(biz_date))
        market_max_board = max((int(boards_today.get(c) or 0) for c in closes_today), default=0)
        st_active = {str(e["code"]) for e in st.st_pool_entries(active_only=True)}
        st_active_fp = bcenv.st_active_fingerprint(st_active)  # v1.18：yield_to_st 的实时依赖
        # 辨识度「席位溢价」因子（§6.1，权重 0.16）读**上一交易日**龙虎榜：席位维度已由
        # 「滚动活跃席位名册」口径接管（`seat_roster` 三态），机构专用席位降为回落口径；
        # 名册「活跃 → 知名」升级需 `stock_lhb_yybph_em` 质量分历史，无历史不代理伪造（B11 纪律）。
        lhb_inst_net_by_code: dict[str, float] = {}
        lhb_seats_by_code: dict[str, list[Any]] = {}
        for row in st.lhb_rows(prev_bd):
            code_key = str(row["code"])
            net = row.get("机构买入净额")
            if isinstance(net, (int, float)) and math.isfinite(float(net)):
                lhb_inst_net_by_code[code_key] = float(net)
            seats_prev = row.get("营业部席位")
            if isinstance(seats_prev, list) and seats_prev:
                lhb_seats_by_code[code_key] = seats_prev
        # 知名席位名册（§6.1 营业部口径，2026-09-13 方案）：由 bc_validate 周批构建的
        # **滚动活跃名册**（近 20 交易日出现 ≥3 次的营业部，排除机构/北向结构类席位）；
        # 名册缺失/未建成 → 回落到机构专用口径（`institution`），不把 fallback 冒充名册
        seat_roster = bcseats.load_roster(cfg)
        if seat_roster is not None and seat_roster.as_of > biz_date.isoformat():
            # PIT 闸（审计 S2-3）：``--date`` 补算历史日时读到的是**当前**名册缓存，其中
            # 含业务日之后才观察到的席位 ⇒ 直接用会前视（可翻转辨识度分）。as_of 是 ISO
            # 日期串，同日可用、更晚即弃用（弃用后回落机构口径，不冒充名册）。
            _note(
                f"席位名册 as_of={seat_roster.as_of} 晚于业务日 {biz_date}（--date 补算历史日）："
                "本批不使用该名册（防前视），席位因子回落机构专用口径"
            )
            seat_roster = None
        elif seat_roster is None:
            _note("席位名册缓存缺失（bc_validate 未构建）：席位因子回落机构专用口径")
        elif seat_roster.as_of:
            # 消费侧新鲜度闸 (2026-09-15 增量审计 IA-2): 新鲜度此前只建在刷新侧
            # (bc_validate _roster_stale 7 天阈值), 刷新批停跑/「席位数据不足不写缓存」
            # 时旧名册被日批无限期静默消费。两级判据:
            # ① 超刷新周期 (7 自然日): note 留痕 (慢变量仍可用, 但滞后可见);
            # ② 超名册自身窗口 (window_days 交易日 ≈ ×1.4 自然日, 20→28): 名册内容
            #    已完全落在「近 N 交易日」语义之外 —— 回落机构口径, 不冒充名册。
            try:
                _roster_age = (biz_date - _dt.date.fromisoformat(seat_roster.as_of)).days
            except ValueError:
                # 畸形 as_of (仅手工损坏缓存可达): fail-open 留痕, 不静默绕过两级闸
                _note(
                    f"席位名册 as_of 非法格式 ({seat_roster.as_of!r})：新鲜度闸不可判, 按名册口径"
                )
                _roster_age = -1
            if _roster_age >= max(28, int(seat_roster.window_days * 1.4)):
                _note(
                    f"席位名册严重陈旧 (as_of={seat_roster.as_of} 距业务日 {_roster_age} 天 ≥ "
                    f"名册窗口 {seat_roster.window_days} 交易日)：席位因子回落机构专用口径"
                )
                seat_roster = None
            elif _roster_age > 7:
                _note(
                    f"席位名册滞后 {_roster_age} 天 (as_of={seat_roster.as_of}, 超刷新周期 7 天)"
                    "：仍按名册口径, 滞后留痕"
                )
        # 人气榜截面（§6.1 辨识度第六因子，权重 0.20）：**只认当日**截面。
        # 榜单接口无日期参数（SPEC §5.4 实测结论），而 afterclose 采集批 15:45 早于
        # 本批 16:35 → 当日截面在扫描时点已可得；当日无截面（源降级/批失败）→ 因子
        # 全体取中性（§6.9-27），**不回溯陈旧截面冒充当日**（排位是快变量）。
        popularity_rank_by_code, popularity_n, popularity_err = _load_popularity_ranks(st, biz_date)
        if popularity_err:
            _note(popularity_err)
        elif not popularity_n:
            _note(
                f"当日人气榜截面缺失: {biz_date}（人气因子置中性 {p.popularity_neutral_value}，不虚报）"
            )
        staged: list[dict[str, Any]] = []
        # §6.3 用昨收连板高度排序，比较域含完整当日涨停池及断板候选。
        # 断板票在当日池缺席时用昨日题材归属；可投域外的龙头也应占位。
        # 并列同高均属第一档，`industry_leaders` 另按代码唯一化。
        prev_zt_by_code = {str(r["code"]): r for r in prev_zt_today}
        broken_codes = {
            c for c in investable if int(boards_prev.get(c) or 0) >= 2 and c not in limit_up_codes
        }

        def _industry_of(c: str) -> str:
            """题材归属：口径家 ``bc.theme.industry_with_source``（同口径三级），此处只绑参数。"""
            return bctheme.industry_of(c, zt_by_code, prev_zt_by_code, universe)

        _unranked = [c for c in broken_codes if not _industry_of(c)]
        if _unranked:
            _note(
                f"断板候选无题材归属 {len(_unranked)} 只（昨日涨停池 {prev_bd} 缺失或无该码）："
                "本批不判其板块龙头（不静默）"
            )
        rank_domain = set(zt_by_code) | broken_codes
        prev_height = {c: int(boards_prev.get(c) or 0) for c in rank_domain}
        # 位次计算口径家 = ``bc.theme.theme_rank_map``（v1.19 抽取，回放侧复用同一实现）
        theme_rank_by_code = bctheme.theme_rank_map(rank_domain, prev_height, _industry_of)
        # 题材内龙头 (对标龙头): 同行业连板最高者, 并列取代码升序 (稳定/幂等)。
        # 供 bc_hypotheses.leader_code —— 逻辑闸「对标龙头断板」判据的唯一输入
        # (2026-09-13 深检: 该字段此前恒空串, 判据不可达)。
        # 域 = 可投域 ∩ 当日 zt_pool（**只挑当前仍在连板的**：断板票不应成为「对标龙头」，
        # 故其域与本函数上方的位次域刻意不同）。
        rank_board_by_code = {
            c: max((b.board_count for b in (bars_by_code.get(c) or [])[-10:]), default=0)
            for c in investable
        }
        board_by_code = rank_board_by_code
        industry_codes: dict[str, list[str]] = {}
        for c in investable:
            ind = _industry_of(c) if c in zt_by_code else ""
            if ind:
                industry_codes.setdefault(ind, []).append(c)
        industry_leaders: dict[str, str] = {}
        for ind, codes in industry_codes.items():
            best = max(codes, key=lambda c: (board_by_code.get(c, 0), c))
            if board_by_code.get(best, 0) >= 1:
                industry_leaders[ind] = best

        # ---- 候选评估：涨停 / 断板 / 形态命中（低吸族）三源并集 ----
        for code in investable:
            bars = bars_by_code.get(code) or []
            if not bars or not bars[-1].valid:
                continue
            board_count = int(boards_today.get(code) or 0)
            prev_board = int(boards_prev.get(code) or 0)
            zt_row = zt_by_code.get(code) or {}
            # 题材归属同口径三级（今/昨涨停行 → 包内映射），来源随条目留痕（R1）
            industry, industry_source = bctheme.industry_with_source(
                code, zt_by_code, prev_zt_by_code, universe
            )
            broken_board = code in broken_codes  # 与排名域同源（禁同语义双实现）
            is_board = code in limit_up_codes or board_count >= 1
            in_zt_rows = code in zt_by_code or code in prev_zt_by_code  # 映射不判题材活跃
            theme_alive = (in_zt_rows and bool(industry)) or bool(
                zt_row and (not limit_history or zt_row.get("provider") != "local_1d")
            )
            close = bars[-1].close
            amount = bars[-1].amount
            recog, recog_detail = bcf.recognizability(
                p,
                board_count=board_count,
                market_max_board=market_max_board,
                amount=amount,
                universe_amounts=amounts_universe,
                close=close,
                universe_closes=closes_universe,
                bars=bars,
                # 席位溢价（§6.1）三态口径（优先级：名册 → 机构 → 无数据）：
                seat_hit=_seat_hit(
                    seat_roster,
                    lhb_seats_by_code.get(code),
                    lhb_inst_net_by_code.get(code, 0.0),
                ),
                # 人气榜排位（§6.1）：在榜码传真实名次（榜内前 top_n 名 → 1.0）；
                # **榜外码传 None → 中性**（榜内前 N 名归一的口径下，榜外排位不可测，
                # 编造一个「窗口后一位」名次等于代理伪造，§3.4-B11 明令禁止）。
                popularity_rank=popularity_rank_by_code.get(code),
                popularity_universe=(popularity_n or None),
            )
            bonus, bonus_detail = bcf.bonus_attrs(
                p,
                bars=bars,
                close=close,
                list_days_ago=list_days.get(code),
                drawdown_pct_rank=(
                    None
                    if ret60.get(code) is None
                    else bcbars.pct_rank(-ret60[code], neg_ret60_universe)
                ),
                jgjj=jgjj_by_code.get(code),
                small_cap=(
                    None
                    if float_mv.get(code) is None
                    else float(float_mv[code]) / 1e8 <= float(p.bonus_small_cap_yi)
                ),
                sr_window=bcdis.in_sr_window(
                    disclosure_cal, code, biz_date, max_days=int(p.bonus_sr_window_days)
                ),
                equity_event=None if equity_failed else code in equity_codes,
            )
            idx = bars.index(bars[-1])
            prev_one_word_streak = 0
            for back in range(idx - 1, -1, -1):
                if not bars[back].one_word:
                    break
                prev_one_word_streak += 1
            share_readout, top_readout = _bcev.candidate_readouts(
                market, code, close=close, top_table=top_table, p=p
            )
            top_value = top_readout["value"]
            pats = bcpat.evaluate_patterns(
                p,
                bars=bars,
                stage=str(env_row["stage"]),
                theme_alive=theme_alive,
                theme_rank=theme_rank_by_code.get(code),
                board_count_10d=sum(1 for b in bars[-10:] if b.board_count >= 1),
                broken_board=broken_board,
                prev_one_word_streak=prev_one_word_streak,
                amount=amount,
                top_turnover_value=top_value,
                prev_break_times=(
                    int(zt_row["break_times"])
                    if isinstance(zt_row.get("break_times"), int)
                    else None
                ),
                recognizable=recog > 0,
                closed_board=code in limit_up_codes,
            )
            # 席位口径覆盖纯函数的默认标注（名册/机构/无数据三态 + 名册指纹）
            recog_detail["seat_source"] = _seat_source(
                seat_roster, lhb_seats_by_code.get(code), lhb_inst_net_by_code.get(code, 0.0)
            )
            if seat_roster is not None:
                recog_detail["roster_as_of"] = seat_roster.as_of
                recog_detail["roster_size"] = seat_roster.size
                matched = bcseats.roster_hits(seat_roster, lhb_seats_by_code.get(code) or [])
                if matched:
                    recog_detail["seat_matched"] = matched[:3]
            if not (pats["hits"] or is_board or broken_board):
                continue  # 三源都不命中 → 不进当日候选（不写噪声留痕）
            # 只有「确认系数恰为 0」才短路为 0；其余（含 NaN 等非有限输入）一律走
            # ``final_score`` 的有限性校验，不让 ``> 0`` 把 NaN 静默吞成 0（2026-12-02 P3-12）。
            total = (
                0.0
                if env_coeff == 0.0
                else bcsc.final_score(
                    p,
                    env_coeff=env_coeff,
                    recog_score=recog,
                    bonus_score=bonus,
                    pattern_score=float(pats["score"]),
                )
            )
            staged.append(
                {
                    "code": code,
                    "bars": bars,
                    "board_count": board_count,
                    "prev_board": prev_board,
                    "industry": industry,
                    "industry_source": industry_source,
                    "is_board": is_board,
                    "broken_board": broken_board,
                    "recog": recog,
                    "recog_detail": recog_detail,
                    "bonus": bonus,
                    "bonus_detail": bonus_detail,
                    "patterns": pats,
                    "total": total,
                    "float_mv": float_mv.get(code),
                    **_bcev.row_fields(share_readout, top_readout),
                }
            )
        top_ev = _bcev.top_turnover_aggregate(s["top_turnover"] for s in staged)
        if top_note := _bcev.top_turnover_note(top_ev):
            _note(top_note)
        entries, admission, factor_rows, hyp_rows = build_bc_rows(
            staged,
            biz_date=biz_date,
            prev_industries=prev_industries,
            p=p,
            env_row=env_row,
            allow_new=allow_new,
            env_coeff=env_coeff,
            industry_leaders=industry_leaders,
            st_active=st_active,
        )
        # R2：单票缺行业只进 input_gaps；题材维必需候选缺口超阈值才算核心输入缺失。
        industry_missing_n, industry_missing_ratio, gap_notes, input_gaps = (
            bctheme.industry_gap_report(
                entries, staged, universe, prev_industries, p.industry_missing_max_ratio
            )
        )
        for reason, hard in gap_notes:
            _note(reason, hard=hard)
        # 降级状态同时落库和规范文件，供复盘统计与心跳诊断。
        env_row["payload"]["degraded"] = bool(hard_notes)
        env_row["payload"]["degrade_reasons"] = list(hard_notes)
        env_row["payload"]["upstream"] = upstream
        env_row["payload"]["st_active"] = st_active_fp
        document = {
            "date": biz_date.isoformat(),
            "snapshot_id": "close",  # pool_contract C1: S4 收盘快照
            "degraded": bool(hard_notes),
            "degrade_reasons": list(hard_notes),
            "industry_missing_n": industry_missing_n,
            "industry_missing_ratio": round(industry_missing_ratio, 4),
            "input_gaps": input_gaps,
            "upstream": upstream,
            "scan_id": scan_id,
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {"engine": "bc.scoring", "llm_enabled": False, "shadow": True},
            "env": env_row,
            "payload_hash": payload_hash(entries),
            "entries": entries,
        }
        # BC-N05: 撤回前置「同码完整覆盖」证明 —— 末根为业务日且 OHLC 可判读才算本轮覆盖；
        # 缺 bars / 末根无效 / 停牌旧根无覆盖证明，该码旧准入与 open 假设必须保旧（数据源
        # 失败 ≠ 空结论，见 pool_write_retract_guard）；完整覆盖下本轮结论仍照常撤回。
        bd_key = biz_date.strftime("%Y%m%d")
        covered_codes: set[str] = set()
        for code in investable:
            bars = bars_by_code.get(code) or []
            if bars and bars[-1].valid and str(bars[-1].biz_date).replace("-", "") == bd_key:
                covered_codes.add(code)
        with _scan_helpers.publish_bc_scan(
            st, pool_path, document, db_path=db_path, bind_environment=env_writable, owns_store=own
        ) as published_env:
            st.log_admissions(admission)
            # BC-05/BC-N05 同日撤回旧准入和假设，先于本轮环境行以便读取旧身份。
            retracted = bch.retract_rerun_leftovers(
                st,
                biz_date=biz_date,
                admission=admission,
                hyp_rows=hyp_rows,
                scan_id=scan_id,
                investable=investable,
                covered_codes=covered_codes,
            )
            if env_writable:
                st.bc_env_upsert(
                    biz_date,
                    stage=str(env_row["stage"]),
                    env_coeff=env_coeff,
                    weekday_adjust=float(env_row["weekday_adjust"]),
                    ice_streak=int(env_row["ice_streak"]),
                    bottom_signal_score=float(env_row["bottom_signal_score"]),
                    overload_index=env_row["overload_index"],
                    fusing_state=str(env_row["fusing_state"]),
                    thermo_stage=str(env_row["thermo_stage"]),
                    payload=published_env,
                )
            st.bc_factors_replace(biz_date, factor_rows)
            bch.register(st, hyp_rows)
            falsify_report = bch.apply_falsify(
                st, p=p, biz_date=biz_date, bars_by_code=bars_by_code
            )
            exit_rows = bch.falsify_exit_rows(biz_date, falsify_report)
            if exit_rows:
                st.log_admissions(exit_rows)
            exit_scan = _scan_exit_gates(
                st,
                p=p,
                biz_date=biz_date,
                bars_by_code=bars_by_code,
                float_mv=float_mv,
                top_table=top_table,
                overload_index=env_row["overload_index"],
                prev_bd=prev_bd,
            )
            if exit_scan:
                st.log_admissions(exit_scan)
        core, core_report = bcsc.select_core(entries, p)
        n_admitted = sum(1 for e in entries if e["final"]["admitted"])
        unverifiable_n = sum(1 for r in factor_rows if r["payload"]["unverifiable"])
        return {
            # 与 st 泳道同口径（``st/pools.py`` 末段 ``"ok": bool(rows) and closed``）：
            # ``ok`` 表达「本批跑没跑成」，``degraded`` 表达「跑成了但关键输入缺失」。
            # 二者不再互斥 —— 否则 zt 缺失时只能二选一，透明性丢掉一半。
            "ok": bool(rows) and closed,
            "degraded": bool(hard_notes),
            "message": (
                f"bc_scan 完成: 可投域 {len(investable)} 只 (当日 1d 覆盖 {n_cov} 只, "
                f"有效数据日 {feed_day or '无'}), 环境档 {env_row['stage']} "
                f"(系数 {env_coeff}, 冰点连击 {env_row['ice_streak']}, "
                f"熔断 {env_row['fusing_state']}), 候选 {len(staged)} 只, 入池 {n_admitted} 只, "
                f"核心 {len(core)} 只 → {pool_path}"
                + (f"；环境闸关闭新仓（{gate_reason}）" if not allow_new else "")
                # 降级时把原因写进 message（心跳正文即运维首看处，不必翻产物 JSON）
                + (f"；降级: {'；'.join(hard_notes)}" if hard_notes else "")
            ),
            "stats": {
                "investable_n": len(investable),
                "bar_coverage_n": n_cov,
                "bar_coverage_pct": round(cov_pct, 2),
                "feed_day": feed_day,
                "stage": env_row["stage"],
                "stage_source": "st_env",
                "env_coeff": env_coeff,
                "weekday_adjust": env_row["weekday_adjust"],
                "ice_streak": env_row["ice_streak"],
                "bottom_signal_score": env_row["bottom_signal_score"],
                "overload_index": env_row["overload_index"],
                "fusing_state": env_row["fusing_state"],
                # C-05 残留：熔断样本不足时 state 只是沿用旧值；可判定标志必须进结果与心跳，
                # 否则下游把 insufficient 读成 normal（本键由 run_batch 心跳白名单透传）。
                "fusing_evaluable": env_row["fusing_evaluable"],
                "fusing_history_gap": fusing_gap,
                "allow_new": allow_new,
                "candidates_n": len(staged),
                "admitted_n": n_admitted,
                "industry_missing_n": industry_missing_n,
                "industry_missing_ratio": round(industry_missing_ratio, 4),
                "input_gaps": input_gaps,
                "core_n": len(core),
                "core_shortfall": core_report["shortfall"],
                "hypotheses_n": len(hyp_rows),
                "factors_n": len(factor_rows),
                "unverifiable_pattern_n": unverifiable_n,
                "falsified_n": falsify_report["falsified_n"],
                "rerun_retracted": retracted,  # BC-05 同日重跑撤回留痕
                "exit_gate_n": len(exit_scan),
                "top_turnover_cache": bool(top_table),
                **_bcev.stats_fields(share_ev, top_ev),
                "bars_unusable_n": unusable_bars_n,
                "popularity_n": popularity_n,
                "popularity_as_of": biz_date.isoformat() if popularity_n else "",
                **quarantined,
                "zt_source": "zt_pool" if source_gate["zt_document_n"] else "missing",
                "zt_effective_source": "zt_pool" if zt_today else "missing",
                "zt_prev_source": "zt_pool" if prev_zt_today else "missing",
                "upstream": upstream,
                "upstream_ready": upstream_ready,
                "require_upstream": bool(p.require_upstream),
                "market_input_pack": pack_evidence,
                "financial": market.get("financial_evidence"),
                "degrade_reasons": list(hard_notes),
                "degrade_kind": _scan_helpers.scan_degrade_kind(hard_notes, upstream),
                "path": str(pool_path),
                "timings": market.get("timings"),  # C-11 装载分段计时（秒）
                "elapsed_s": round(_time.perf_counter() - started, 3),
            },
        }
    finally:
        if own:
            st.close()


# 大文件棘轮拆分 (2026-09-15): 判据/留痕辅助纯函数搬至 bc.scan_helpers, 宿主保留
# 同名再导出 (既有 bc_pools._median(...) 等调用面与 patch 目标不变, 同 ms.backfill /
# st.market_loader 先例). F401 已全局豁免。
# 2026-11-06: build_bc_rows 同迁 scan_helpers（宿主再导出它与 _REASON_ENV_GATE_CLOSED）。
from my_trader_pkg.intel.bc.scan_helpers import (
    TOP_TURNOVER_CACHE,
    _COV_HARD_PCT,
    _equity_event_codes,
    _fusing_ratios_from_history,
    _gain_pct as _gain_pct,
    _load_popularity_ranks,
    _median as _median,
    _node_date as _node_date,
    _notes_for as _notes_for,
    _seat_hit,
    _seat_source,
    _up_ratio,
    build_bc_rows,
    load_top_turnover_cache,
    scan_source_gate,
    top_turnover_table_pit_gated,
)

_REASON_ENV_GATE_CLOSED = _scan_helpers.REASON_ENV_GATE_CLOSED

__all__ = [
    "TOP_TURNOVER_CACHE",
    "bc_pool_file_path",
    "load_top_turnover_cache",
    "payload_hash",
    "run_bc_scan",
]
