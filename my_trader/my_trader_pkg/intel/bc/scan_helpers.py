"""bc 泳道日批判据与留痕辅助纯函数 (2026-09-15 自 ``bc/pools.py`` 拆出).

质量棘轮 ``python_large_files`` 清偿: 本模块承接 ``run_bc_scan`` 的非主体辅助 ——
席位三态判据/留痕、股权事件码、人气榜截面、当日涨幅/中位数、兑现节点日、题材首日、
notes 渲染。宿主保留同名再导出, 既有 ``bc_pools._median(...)`` 等调用面不变。

后续批次 (2026-09-16 / 11-06): 再外迁作顶校准缓存读取 (``TOP_TURNOVER_CACHE`` /
``load_top_turnover_cache``)、当日上涨占比 (``_up_ratio``)、产物行装配 (``build_bc_rows``)
与环境闸 reason 常量；判定式逐字相同, 宿主同名再导出, 既有导入面不变。

第四批 (2026-12-04 调度域合集): 作顶校准 / 披露日历缓存读取移至 ``bc.scan_calibration``,
本模块同名再导出；``_fusing_ratios_from_history`` 自宿主迁入。

冗余清理 (2026-11-24 BC-14): ``_node_date`` 委托 ``trading_session.next_trading_day``;
席位名册可判条件收敛为 ``_applicable_roster`` 供判据/留痕共用 (行为保持)。
"""

from __future__ import annotations

import datetime as _dt
import functools
import json
import logging
import math
import re
import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from typing import Any, Callable, Concatenate, ParamSpec

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import disclosure as bcdis
from my_trader_pkg.intel.bc import env as bcenv
from my_trader_pkg.intel.bc import hypotheses as bch
from my_trader_pkg.intel.bc import scoring as bcsc
from my_trader_pkg.intel.bc import seats as bcseats
from my_trader_pkg.intel.bc import share_evidence as _bcev
from my_trader_pkg.intel.bc import theme as bctheme
from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.intel.bc.scan_calibration import (  # 校准/日历缓存读取外迁，同名再导出
    CACHE_CONSUMER_STALE_DAYS as CACHE_CONSUMER_STALE_DAYS,
    TOP_TURNOVER_CACHE as TOP_TURNOVER_CACHE,
    disclosure_calendar_gated as disclosure_calendar_gated,
    load_top_turnover_cache as load_top_turnover_cache,
    top_turnover_table_pit_gated as top_turnover_table_pit_gated,
)
from my_trader_pkg.intel.pool_snapshot_immutability import (
    CloseScanArchiveError,
    CloseScanPublication,
    begin_close_scan_publication as begin_close_scan_publication,
    close_scan_archive_dir,
    close_scan_archive_guard,
)
from my_trader_pkg.common.stats import median_sorted
from my_trader_pkg.intel.store import EQUITY_EVENT_KINDS
from my_trader_pkg.market.trading_session import next_trading_day, previous_trading_day

# 日志名沿用宿主 ``intel.bc.pools``：日志渠道不因拆分改道。
logger = logging.getLogger("intel.bc.pools")

_P = ParamSpec("_P")

#: 池层覆盖硬线（低于该线判「数据源不可用」并入撤回守卫）；与数据层就绪线
#: `market_data_sync.FEED_COVERAGE_MIN` 不同层不同分母，池层不复制其阈值。
_COV_HARD_PCT = 50.0


def scan_source_gate(
    market: dict[str, Any],
    biz_date: _dt.date,
    investable: list[str],
    st_env_row: dict[str, Any] | None,
    zt_today: list[dict[str, Any]],
    *,
    require_upstream: bool,
    zt_documents: list[dict[str, Any]] | None = None,
    historical_limit_unavailable: bool = False,
) -> dict[str, Any]:
    """BC 原数据拒写判据；扫描写方与只读派发探针共用同一硬线。

    自 ``bc/pools.py`` 外置，宿主保留同名再导出。

    ``zt_today`` 是实际参与扫描的行（可能被行情包替换）；``zt_documents`` 是权威
    ``zt_pool`` 文档，生产扫描必须显式传，防止包有行就把文档断供误判为就绪。
    """
    feed_day = str(market.get("feed_day") or "") or str(market.get("last_bar_day") or "")
    market_fresh = feed_day == biz_date.strftime("%Y%m%d")
    closes_today = {
        c: v
        for c, v in (market.get("closes_today") or {}).items()
        if isinstance(v, (int, float)) and math.isfinite(v) and v > 0
    }
    n_cov = len(set(investable) & closes_today.keys())
    cov_pct = (n_cov / len(investable) * 100.0) if investable else 100.0
    cov_hard_fail = cov_pct < _COV_HARD_PCT
    stage = str((st_env_row or {}).get("stage") or "")
    st_env_degraded = bool(((st_env_row or {}).get("payload") or {}).get("degraded"))
    zt_expected = bool(market.get("limit_up_codes_1d"))
    authoritative_zt = zt_today if zt_documents is None else zt_documents
    zt_document_n = len(authoritative_zt)
    zt_document_missing = bool(zt_expected and not authoritative_zt)
    # 权威文档非空、但行情包有效行与 1d 复算均 0：不是零涨停日，是上游/装载不一致。
    zt_document_row_conflict = bool(zt_document_n and not zt_today and not zt_expected)
    zt_upstream_failed = (
        historical_limit_unavailable
        or zt_document_missing
        or zt_document_row_conflict
        or (zt_expected and not zt_today)
    )
    market_unavailable = (
        not market_fresh or not closes_today or cov_hard_fail or not stage or st_env_degraded
    )
    return {
        "feed_day": feed_day,
        "market_fresh": market_fresh,
        "closes_today": closes_today,
        "n_cov": n_cov,
        "cov_pct": cov_pct,
        "cov_hard_fail": cov_hard_fail,
        "zt_expected_from_1d": zt_expected,
        "zt_document_n": zt_document_n,
        "zt_document_missing": zt_document_missing,
        "zt_document_row_conflict": zt_document_row_conflict,
        "zt_gap_kind": "文档 0 条" if zt_document_missing else "有效扫描行 0 条",
        "zt_upstream_failed": zt_upstream_failed,
        "market_unavailable": bool(market_unavailable),
        "upstream_ready": not zt_upstream_failed,
        "upstream_block": bool(require_upstream and zt_upstream_failed and not market_unavailable),
    }


def zt_upstream_gap_note(biz_date: _dt.date, market: dict[str, Any], gate: dict[str, Any]) -> str:
    """上游断供留痕：区分「权威文档 0 条」与「文档有、有效扫描行为 0 条」。

    2026-12-02 审计：原实现对任何 ``zt_upstream_failed`` 都写「文档 0 条」，在
    「文档非空、行情包有效行为空」时谎报。放本模块同 `bc_scan_publication` 之理，
    避免宿主 ``bc/pools.py`` 越 ``python_large_files`` 线。
    """
    n_1d = len(market.get("limit_up_codes_1d") or ())
    if gate["zt_document_missing"]:
        return (
            f"当日涨停池文档缺失: {biz_date}（1d 复算涨停 {n_1d} 只但文档 0 条 ⇒ "
            "判定上游断供；辨识度炸板因子 + 题材归属降级）"
        )
    return (
        f"当日涨停池有效行为空: {biz_date}（权威文档 {gate['zt_document_n']} 条、1d 复算涨停 "
        f"{n_1d} 只但有效扫描行 0 条 ⇒ 判定上游/装载不一致；辨识度炸板因子 + 题材归属降级）"
    )


#: 扫描降级类别（冰川池审计 A-05，按 R3 建议裁决（已由用户采纳））：只有「上游暂未就绪」
#: 的降级值得同日重试槽重跑；其余降级对同一行情包重跑结论不变，记确定性降级、不重试。
DEGRADE_TRANSIENT_UPSTREAM = "transient_upstream"
DEGRADE_DETERMINISTIC = "deterministic"
DEGRADE_KINDS = frozenset({DEGRADE_TRANSIENT_UPSTREAM, DEGRADE_DETERMINISTIC})


def scan_degrade_kind(hard_notes: list[str], upstream: Any) -> str | None:
    """已发布扫描的降级类别；未降级返回 ``None``。``upstream`` 即扫描文档的同名留痕。

    可重试只认「上游涨停池稍后可就绪」的事实（补采后对同一行情包重跑即可恢复）：

    - 当日权威涨停池文档 0 条而 1d 复算有涨停（``zt_pool_doc_missing``：afterclose 迟到或被杀）；
    - 前一交易日涨停池缺口（``zt_pool_prev_known is False``）：前一交易日恒落在
      ``zt_pool_refresh`` 的 ``today-cn-heal1`` 自愈回看窗口（近 5 个交易日，
      ``run_batch._HEAL_LOOKBACK_TRADING_DAYS``）内，自愈补采后重跑可补上（审计 F6）。

    行情包装载不一致、行业/股本面缺口等对同一行情包重跑结论不变，一律确定性降级；两类并存
    时按可重试：重跑至少能补上涨停池维。历史回补走封存名单（``upstream["limit_pool"]`` 为
    封存证明），不存在「稍后就绪」，恒为确定性降级。旧文档无 ``zt_pool_prev_known`` 键时按
    前一日已知处理（不凭缺键猜可重试）；留痕不是映射时同样按确定性降级（fail-closed）。
    """
    if not hard_notes:
        return None
    upstream = upstream if isinstance(upstream, Mapping) else {}
    if upstream.get("limit_pool"):
        return DEGRADE_DETERMINISTIC
    if upstream.get("zt_pool_doc_missing") is True or upstream.get("zt_pool_prev_known") is False:
        return DEGRADE_TRANSIENT_UPSTREAM
    return DEGRADE_DETERMINISTIC


def bc_scan_publication(
    func: Callable[Concatenate[Any, _P], dict[str, Any]],
) -> Callable[Concatenate[Any, _P], dict[str, Any]]:
    """``run_bc_scan`` 发布外壳 (RD-11(b), 2026-11-24 审计补)。

    ① 同库 bc 收盘发布互斥 (镜像 ``st.pool_artifacts.st_scan_publication_lock``): 同日两次
    bc 并发时, 「暂存旧版 → 写库 → 认领归档槽 → 替换日文件」整段串行, 不在读旧字节与
    替换之间丢版本; ② 归档失败经 ``close_scan_archive_guard`` 转成显式失败结果
    (``stats.reason=close_scan_archive_failed``), 心跳/告警可直接消费。
    放在本模块是为宿主 ``bc/pools.py`` 不越 ``python_large_files`` 线。
    """
    guarded = close_scan_archive_guard(func)

    @functools.wraps(func)
    def wrapper(cfg: Any, *args: _P.args, **kwargs: _P.kwargs) -> dict[str, Any]:
        db_path = Path(cfg.db_path).resolve()
        with exclusive_file_lock(db_path.with_name(f".{db_path.name}.bc-scan.lock")):
            return guarded(cfg, *args, **kwargs)

    return wrapper


#: bc_scan 经行情 pack 时必须由 loader 绑定的数据集 → 可接受的输出键。只列 registry
#: required 中由 loader 承载的项；financial 是 optional（UP-02/BC-01），缺失只让送转加分置 0。
PACK_BOUND_DATASETS: dict[str, tuple[str, ...]] = {"limit_pool": ("limit_pool", "limit_pool_rows")}


def pack_market_failure(
    market: dict[str, Any], loader_error: BaseException | None
) -> tuple[str, str] | None:
    """pack 模式的装载判据 → ``(错误码, message)``；可继续时返回 None。

    loader 抛错时 market 恒为空，若再走绑定检查会把真实异常（日线覆盖失效、财务/涨停
    原件校验失败等）误报成「required 数据集未绑定」——2026-11-19 现场即此误导形态。
    """
    if loader_error is not None:
        detail = f"{type(loader_error).__name__}: {loader_error}"
        return (
            f"market_loader_failed:{type(loader_error).__name__}",
            f"bc_scan 行情 pack 装载失败: {detail}",
        )
    unbound = [
        name for name, keys in PACK_BOUND_DATASETS.items() if not any(k in market for k in keys)
    ]
    if unbound:
        joined = ",".join(unbound)
        return (
            f"required_dataset_unbound:{joined}",
            f"bc_scan required 数据集未绑定到行情 loader: {joined}",
        )
    return None


def float_mv_missing_note(float_mv: dict[str, Any], closes_today: dict[str, Any]) -> str:
    """流通市值面整体缺失的留痕文案；有读数或无当日收盘时返回空串。

    行情 pack 的 ``instrument_detail`` 不带 ``FloatVolume``（2026-11-24 正式包实证），
    pack 装载下流通市值恒空：作顶闸、作顶分档桶与小市值送转腿全部不可判。原先无任何
    留痕，产物看起来与「判定未命中」同形（2026-11-25 沙箱端到端复现）。
    """
    if float_mv or not closes_today:
        return ""
    return (
        f"流通市值面整体缺失（当日收盘 {len(closes_today)} 只、流通股本 0 只）："
        "作顶闸与小市值送转腿不判定（降级）"
    )


def _up_ratio(closes_today: dict[str, float], closes_prev: dict[str, float]) -> float | None:
    """当日上涨家数占比（冰点信号的成功判据输入；样本 < 2 → None）。"""
    pairs = [
        (closes_today[c], closes_prev[c])
        for c in closes_today.keys() & closes_prev.keys()
        if closes_prev[c] > 0
    ]
    if len(pairs) < 2:
        return None
    up = sum(1 for today, prev in pairs if today > prev)
    return up / len(pairs)


def _applicable_roster(
    roster: bcseats.Roster | None, seats: list[Any] | None
) -> bcseats.Roster | None:
    """名册口径可判时返回名册（已建非空且该票有席位读数），否则 None。

    判据（``_seat_hit``）与留痕（``_seat_source``）共用同一条件（2026-11-24 审计 BC-14
    收敛两处手抄的同一布尔式，防两处漂移后「判了名册、留痕却写 institution」）。
    """
    return roster if roster is not None and roster.seats and seats else None


def _seat_hit(roster: bcseats.Roster | None, seats: list[Any] | None, inst_net: float) -> bool:
    """席位溢价三态判据（名册优先 → 机构 fallback）。"""
    applicable = _applicable_roster(roster, seats)
    if applicable is not None:
        return bool(bcseats.roster_hits(applicable, seats or []))
    return float(inst_net) > 0.0


def _seat_source(roster: bcseats.Roster | None, seats: list[Any] | None, inst_net: float) -> str:
    """席位口径留痕（机械可判读）：``roster``（名册已建且该股有席位数据）/
    ``institution``（按机构专用口径取值）/ ``inactive``（无法判定）。

    三态**不由名册可用性单独决定**，两个反例都可达：① 名册**可用**但该票无席位行
    （``seats`` 空，如只落机构字段的标的）而机构净买额 > 0 → ``institution``
    （机构口径照样取值）；② 名册**缺失/被 PIT 闸弃用**但该票**有**席位读数、机构净买额
    ≤ 0 → ``inactive``（无名册则席位读数不可判、机构口径又不成立 → 如实标无法判定，
    不拿无名册的席位读数硬算）。
    """
    if _applicable_roster(roster, seats) is not None:
        return "roster"
    if float(inst_net) > 0.0:
        return "institution"
    return "inactive"


def _equity_event_codes(
    store: Any, biz_date: _dt.date, *, window_days: int
) -> tuple[set[str], bool]:
    """近 ``window_days`` 日「股权变动」类公告命中的码（§6.2 股权加分腿）。

    口径 = 受控枚举增持（利好）/ 减持（利空），唯一源 ``store.EQUITY_EVENT_KINDS``；读走
    ``documents_by_event_kinds``，行解析同调 ``bcdis.equity_event_codes_from_rows``（唯一实现）。
    返回 ``(命中码, failed)``：读取失败时调用方须置 ``equity_event=None``，不得当「无事件」（C-09）。
    """
    start = (biz_date - _dt.timedelta(days=max(1, int(window_days)))).isoformat()
    end = biz_date.isoformat()
    hits: set[str] = set()
    failed = False
    for direction, kinds in EQUITY_EVENT_KINDS:
        try:
            rows = store.documents_by_event_kinds(direction, kinds, start, end)
        except Exception as e:  # 读取失败留痕，不静默当「无事件」
            logger.warning("股权事件读取失败 direction=%s: %r", direction, e)
            failed = True
            continue
        hits |= bcdis.equity_event_codes_from_rows(rows)
    return hits, failed


def _load_popularity_ranks(store: Any, biz_date: _dt.date) -> tuple[dict[str, int], int, str]:
    """当日人气榜截面 → ``({code: rank}, 榜单条数, 读取失败注记)``（§6.1 人气因子输入）。

    **只认当日** ``publish_date``：榜单接口无日期参数、无历史截面（SPEC §5.4），
    而 afterclose 采集批（15:45）早于本批（16:35），故当日截面在扫描时点可得；
    当日无截面（源降级/批失败）→ 返回空，调用方按缺读数取中性（§6.9-27）。

    「当日无截面」与「读取抛错」**分开留痕**（第三返回值）：前者是源侧事实、
    后者是本侧故障，混为一句会掩盖故障（pool_write_retract_guard 同纪律：
    数据源失败 ≠ 空结论）。读取失败只降级不炸批（人气的定位是可选加分输入）。
    """
    try:
        rows = store.hot_rank_rows(biz_date)
    except (AttributeError, TypeError, NameError):
        # **编程错误不降级**（替身/真身缺访问器、签名漂移）：吞掉会让「没接线」与「源失败」
        # 在测试里同形 —— 2026-09-13 实证：宽 except 曾把缺方法吞成降级路径，改动域测试全绿
        # 而接线零覆盖（见 .trae/rules/pitfall_ledger.md 同日条目）。
        raise
    except Exception as e:  # 数据面失败 → 降级为中性并显式留痕，不炸批
        logger.warning("人气榜截面读取失败 %s: %r", biz_date, e)
        return {}, 0, f"人气榜截面读取失败（{type(e).__name__}）：人气因子置中性，不虚报"
    ranks: dict[str, int] = {}
    for row in rows:
        code = str(row.get("code") or "")
        rank = row.get("rank")
        if not code or not isinstance(rank, int) or rank < 1:
            continue
        ranks[code] = int(rank)
    return ranks, len(ranks), ""


def _fusing_ratios_from_history(prev_env_rows: list[dict[str, Any]]) -> list[float | None]:
    """从**全部**连续环境历史提取熔断信号（不做自然行截断；``evaluate_fusing`` 内部先滤 None 再取末窗）。"""
    return [(r.get("payload") or {}).get("ice_next_up_ratio") for r in prev_env_rows]


def _median(values: list[float]) -> float | None:
    # 算法体收敛 common/stats.median_sorted (RD-607, 2026-09-22); 本函数保留
    # bc 扫描侧边界契约: 自过滤非有限值 + 原始输入 (调用方不预排序), 空集 → None。
    vals = sorted(v for v in values if isinstance(v, (int, float)) and math.isfinite(float(v)))
    return median_sorted(vals)


def _as_iso_day(raw: str) -> str:
    """业务日归一为 ISO（``YYYYMMDD`` 与 ``YYYY-MM-DD`` 两种既有输入都接受）。"""
    text = str(raw or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    return text


def _gain_pct(bars: list[bcbars.Bar]) -> float | None:
    """当日涨幅（相对前收；用于轨 1「涨幅 >7% 标 unbuyable」，§6.3）。

    BC-V2-07：前一根必须是**紧邻交易日**且前收有限正数，涨幅才可证实；否则返回
    ``None``。不可证实与「涨幅 0/未触上限」必须能区分，调用方不得把 ``None``
    当作未触上限而开放观察轨。
    """
    if len(bars) < 2:
        return None
    today, prev = bars[-1], bars[-2]
    if not today.valid or not prev.valid:
        return None
    if not bcbars._sessions_adjacent(_as_iso_day(prev.biz_date), _as_iso_day(today.biz_date)):
        return None
    prev_close = float(prev.close)
    if not math.isfinite(prev_close) or prev_close <= 0:
        return None
    gain = float(today.close) / prev_close - 1.0
    return gain if math.isfinite(gain) else None


def _node_date(biz_date: _dt.date) -> str:
    """兑现节点 = 入池次一交易日（隔日纪律默认 T+1 了结，§1.5 持有期口径）。

    下一交易日委托唯一权威 ``trading_session.next_trading_day``（债-09 收敛；2026-11-24
    审计 BC-14 删去本模块手写的第二份「逐日问 is_trading_day」循环）。2026 全年逐日对拍
    仅一天不同：旧循环 10 个自然日窗口被春节（2026-02-14~02-23）耗尽后退化为「自然日
    +1」，把 02-13 的节点落到周六 02-14；权威实现给 02-24。日历不可用时权威实现按工作日
    近似，同样不再把周五节点落到周末。
    """
    return next_trading_day(biz_date).isoformat()


def _is_theme_first_day(
    industry: str, prev_industries: frozenset[str] | set[str] | None
) -> bool | None:
    """题材首日判定（§6.3 两轨）：当日该行业有涨停且前一交易日无同行业涨停。

    纯函数：``prev_industries`` 必须与 ``industry`` 同一口径（R1：行情包申万一级），由
    调用方按同一来源装配，本函数不读 store。行业为空或前一日集合不可判 → ``None``
    （不可判 ≠ 非首日，工单 C-03；调用方不得折回 ``False``）。前一日有涨停行缺行业
    （``missing_n``）且本行业不在已知集合里时同样不可判：缺的那几只可能正是同行业。
    """
    if not industry or prev_industries is None:
        return None
    if industry in prev_industries:
        return False
    return None if getattr(prev_industries, "missing_n", 0) else True


def _reviewable_unverifiable(unverifiable: list[str], p: BcParams) -> list[str]:
    """计入 needs_review 的不可判形态（C-07，按 R 建议裁决，已由用户采纳）：无分时数据时尾盘反包恒不可判，不计入。"""
    if p.pat_intraday_available:
        return list(unverifiable)
    return [key for key in unverifiable if key != "tail_reversal"]


def _notes_for(item: dict[str, Any], track_reason: str, env_row: dict[str, Any]) -> str:
    parts: list[str] = []
    if track_reason == bcsc.REASON_OBSERVE:
        parts.append("轨 2 观察（题材首日非一字，仓位系数 ×0.5）")
    elif track_reason == bcsc.REASON_UNBUYABLE:
        parts.append("轨 1 不买（一字或首日涨幅过大）")
    elif track_reason == bcsc.REASON_THEME_UNVERIFIABLE:
        parts.append("题材首日不可判（行业或前一日同口径行业缺失），涨停票不准入待复核")
    elif track_reason == bcsc.REASON_RECEDE:
        parts.append("退潮档不出清单")
    if item["patterns"]["unverifiable"]:
        parts.append("尾盘反包不可判（无分时）")
    if env_row["fusing_state"] == bcenv.FUSING_DEGRADED:
        parts.append("熔断 degraded：只观察不输出")
    return "；".join(parts)


#: 环境闸（退潮/熔断）关闭新仓时的受控留痕 reason
REASON_ENV_GATE_CLOSED = "env_gate_closed"

#: admission 行：biz_date / source / code / status / reason / detail_json
AdmissionRow = tuple[str, str, str, str, str, str]


def build_bc_rows(
    staged: list[dict[str, Any]],
    *,
    biz_date: _dt.date,
    prev_industries: frozenset[str] | None,
    p: BcParams,
    env_row: dict[str, Any],
    allow_new: bool,
    env_coeff: float,
    industry_leaders: dict[str, str],
    st_active: set[str],
) -> tuple[list[dict[str, Any]], list[AdmissionRow], list[dict[str, Any]], list[dict[str, Any]]]:
    """两轨判定 → entries / admission / factor_rows / hyp_rows（逐字自宿主迁移）。

    ``prev_industries`` 是与条目行业同口径的前一交易日涨停行业集合（``None`` = 不可判），
    由装配层按同一份行情包映射给出（C-02）；题材首日规则只约束当日涨停票（C-03）。
    """
    recog_median_all = _median([s["recog"] for s in staged])

    # ---- 两轨判定 + entries + 留痕 ----
    entries: list[dict[str, Any]] = []
    admission: list[AdmissionRow] = []
    factor_rows: list[dict[str, Any]] = []
    hyp_rows: list[dict[str, Any]] = []
    for item in staged:
        code = str(item["code"])
        industry = str(item["industry"])
        limit_up = bool(item["is_board"])
        first_day = bctheme.theme_first_day(industry, prev_industries, limit_up=limit_up)
        track, track_reason = bcsc.resolve_track(
            p,
            theme_first_day=first_day,
            one_word=bool(item["bars"][-1].one_word),
            gain_pct=_gain_pct(item["bars"]),
            stage=str(env_row["stage"]),
            recog_score=float(item["recog"]),
            recog_median=recog_median_all,
            limit_up=limit_up,
        )
        play_type = bcsc.classify_play_type(
            item["patterns"]["hits"],
            is_board_candidate=bool(item["is_board"]),
            broken_board=bool(item["broken_board"]),
        )
        # 形态判定态（v1.17）：与 play_type 正交；`low_suck` 兼「真·低吸命中」与「零形态兜底」，
        # 只读 play_type 分不开（退潮档 `evaluable=[]` 另列 `all_unverifiable`，**非**「无形态」）。
        # `.get` 取键 = 装配层不因上游结构微调而崩；缺键语义「不掌握可评估面」→ 退化按命中二态判。
        pattern_state = bcsc.pattern_state_of(
            item["patterns"]["hits"], evaluable=item["patterns"].get("evaluable")
        )
        confidence, position_coeff = bcsc.sizing_for_track(p, track)
        # 受控 reason 枚举：闸因必须可机械判读（原来闸关闭一律落 not_selected，
        # 与「未入选」混淆 —— 2026-09-13 深检：留痕语义不精确）
        gate_closed = (not allow_new) or env_coeff <= 0
        admitted = bool(allow_new and track_reason not in bcsc.NON_ADMIT_REASONS and env_coeff > 0)
        if gate_closed:
            reason = REASON_ENV_GATE_CLOSED
        elif track_reason:
            reason = track_reason
        else:
            reason = "pattern_or_board" if admitted else "not_selected"
        yield_to_st = bool(p.yield_to_st) and code in st_active
        if yield_to_st:
            admitted = False
            reason = "yield_to_st"
        # BC-N08：股本/市值未取到或作顶值不可算属于「输入缺失」而非「未命中」，
        # 逐票证据随行落库；缺失行沿用既有 needs_review 语义（不自动准入）。
        share_evidence = item.get("share_capital")
        if not isinstance(share_evidence, dict):
            share_evidence = {}
        top_evidence = item.get("top_turnover")
        if not isinstance(top_evidence, dict):
            top_evidence = {}
        share_unready = share_evidence.get("status") not in (None, _bcev.SHARE_READY)
        entries.append(
            {
                "code": code,
                "reviews": {
                    "bc_scan": {
                        "score": item["total"],
                        "recog_score": item["recog"],
                        "bonus_score": item["bonus"],
                        "pattern_score": item["patterns"]["score"],
                        "pattern_hits": item["patterns"]["hits"],
                        "pattern_unverifiable": item["patterns"]["unverifiable"],
                        "play_type": play_type,
                        "pattern_state": pattern_state,
                        "track": track,
                        "board_count": item["board_count"],
                        "industry": industry,
                        # 行业来源（R1 同口径三级：zt_today / zt_prev / universe_map；空 = 缺口）
                        "industry_source": str(item.get("industry_source") or ""),
                        # 题材首日三态：True/False/None（None = 当日涨停票不可判，C-03）
                        "theme_first_day": first_day,
                        "missing": sorted(
                            set(item["recog_detail"]["missing"])
                            | set(item["bonus_detail"]["missing"])
                        ),
                        "share_capital": share_evidence,
                        "top_turnover": top_evidence,
                    }
                },
                "final": {
                    "admitted": admitted,
                    # needs_review 只看**核心**缺项与观察轨：可选加分项（送转/股权等
                    # 财务面缺读）缺失只进 missing 留痕，不刷 review 噪声（§5.4 降级置 0 不阻塞）
                    "needs_review": bool(item["recog_detail"]["missing"])
                    or bool(_reviewable_unverifiable(item["patterns"]["unverifiable"], p))
                    or track_reason == bcsc.REASON_OBSERVE
                    or share_unready,
                    "score": item["total"],
                    "track": track,
                    "play_type": play_type,
                    # 形态判定态（v1.17）：权威产物内与 play_type 并列，
                    # `low_suck + pattern_state=="none"` = 当日无形态（兜底族），
                    # `low_suck + pattern_state=="hit"` = 真·低吸形态命中。
                    "pattern_state": pattern_state,
                    "yield_to_st": yield_to_st,
                    # 仓位契约落产物（§6.3）：轨 2 观察档 = low / ×0.5，轨 1 = normal / 1.0。
                    # 研究域至仿真域可机械判读；**禁接生产仓位控制路径**（§13-3）。
                    "confidence": confidence,
                    "position_coeff": position_coeff,
                    "notes": _notes_for(item, track_reason, env_row),
                },
            }
        )
        admission.append(
            (
                biz_date.isoformat(),
                "bc_scan",
                code,
                "admitted" if admitted else "rejected",
                reason,
                json.dumps(
                    {
                        "score": item["total"],
                        "play_type": play_type,
                        "pattern_state": pattern_state,
                        "track": track,
                        "board_count": item["board_count"],
                    },
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            )
        )
        factor_rows.append(
            {
                "ts_code": code,
                "recog_score": item["recog"],
                "recog_detail": item["recog_detail"],
                "bonus_score": item["bonus"],
                "bonus_detail": item["bonus_detail"],
                "pattern_hits": item["patterns"]["hits"],
                "total_score": item["total"],
                "env_coeff": env_coeff,
                "final_score": item["total"],
                "track": track,
                "admitted": admitted,
                "payload": {
                    "unverifiable": item["patterns"]["unverifiable"],
                    "broken_board": item["broken_board"],
                    "yield_to_st": yield_to_st,
                    # 战法分型入因子行 payload —— bc_validate 的 cohort_by_play_type
                    # 切段消费本键 (2026-09-12 24h 审计: 原 payload 不含 play_type,
                    # 分型 cohort 恒落空串 "" 键, SPEC §10.1 切段静默丢失)
                    "play_type": play_type,
                    # 形态判定态（v1.17）入 payload —— bc_validate 的
                    # cohort_by_play_and_state 切段消费本键，用于把
                    # `low_suck` 段拆成「真·低吸」与「零命中兜底」两条读数
                    # （不新增 play_type 枚举值即可机械判读）
                    "pattern_state": pattern_state,
                    # BC-N08：逐票股本/作顶读数证据随因子行落库，研究/复盘可直接判读
                    "share_capital": share_evidence,
                    "top_turnover": top_evidence,
                },
            }
        )
        if admitted or track == bcsc.TRACK_OBSERVE:
            # 对标龙头 = 同题材连板最高者; 自身即龙头或无同题材标的 → 空串
            # (逻辑闸的「龙头断板」判据随之不适用, 属语义决策而非接线缺口)
            leader = industry_leaders.get(industry, "")
            leader_code = leader if leader and leader != code else ""
            hyp_rows.append(
                bch.build_hypothesis_row(
                    p,
                    biz_date=biz_date,
                    code=code,
                    name="",
                    play_type=play_type,
                    driver=industry or "题材待定",
                    node=_node_date(biz_date),
                    falsify=bch.default_falsify(play_type, leader_code or None),
                    entry_price=item["bars"][-1].close,
                    leader_code=leader_code,
                )
            )
    return entries, admission, factor_rows, hyp_rows


def financial_isolation_note(market: dict[str, Any]) -> str:
    """财务单票隔离（BC-11/LM-05）在 bc 的留痕文案；无隔离返回空串。"""
    evidence = market.get("financial_evidence")
    isolation = evidence.get("isolation") if isinstance(evidence, dict) else None
    if isinstance(evidence, dict) and isinstance(isolation, dict) and isolation.get("isolated_n"):
        return str(evidence.get("note") or "")
    return ""


PUBLICATION_KEY = "close_scan_publication"


def _digest(raw: bytes | None) -> str | None:
    return None if raw is None else sha256(raw).hexdigest()


def _read_if_present(path: Path) -> bytes | None:
    # 不存在是确认事实，直接在盘判定；在盘读不回（占用/权限/IO）仍向上抛，不折叠成空值。
    if not path.is_file():
        return None
    return path.read_bytes()


def _pending_path(canonical: Path, scan_id: Any) -> Path:
    if not isinstance(scan_id, str) or re.fullmatch(r"[0-9a-f]{32}", scan_id) is None:
        raise ValueError("冰川发布身份非法")
    # 待发原件不是归档版本，且命名不进入规范日文件的匹配范围。
    return canonical.with_name(f".{canonical.stem}.pending-{scan_id}")


class ScanPublicationRejected(CloseScanArchiveError):
    """待发原件与库内提交身份永久对不上（字节被改 / 规范文件已换版），重试不会成。"""


#: 被拒待发件的移入目录名（与规范文件同泳道目录）
SCAN_RECOVERY_DIR = "close_scan_recovery"


def _quarantine_pending(canonical: Path, pending: Path) -> Path | None:
    """无法按提交身份补发的旧待发件移入恢复目录（保留可查，不删）。"""
    if not pending.is_file():
        return None
    target_dir = canonical.parent / SCAN_RECOVERY_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / pending.name.lstrip(".")
    return pending.replace(target)


def _discard_pending(pending: Path) -> None:
    try:
        pending.unlink(missing_ok=True)
    except OSError:
        logger.warning("冰川待发布原件清理失败: %s", pending, exc_info=True)


def stage_scan_document(archive: CloseScanPublication, document: dict[str, Any]) -> dict[str, Any]:
    """先暂存确切字节，返回与环境行同事务写入的发布身份。"""
    canonical = archive.canonical
    pending = _pending_path(canonical, document["scan_id"])
    raw = json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8")
    try:
        atomic_write_file(pending, lambda tmp: tmp.write_bytes(raw), durable=True, overwrite=False)
    except OSError as exc:
        raise CloseScanArchiveError(
            "冰川待发布版本暂存失败", canonical=canonical, stage="begin"
        ) from exc
    return {"sha256": _digest(raw), "previous_sha256": _digest(archive.previous)}


def scan_publication_issue(
    raw: bytes | None,
    document: dict[str, Any] | None,
    env_payload: Any,
) -> str | None:
    """核同次扫描及原件字节，旧记录沿用已有 scan_id 证明。"""
    if not isinstance(env_payload, dict):
        return "close_scan_identity_invalid"
    scan_id = env_payload.get("scan_id")
    publication = env_payload.get(PUBLICATION_KEY)
    if publication is None and not scan_id:
        return None
    if document is None or not scan_id or document.get("scan_id") != scan_id:
        return (
            "close_scan_publication_pending"
            if publication is not None
            else "close_scan_identity_mismatch"
        )
    if publication is not None and (
        not isinstance(publication, dict) or publication.get("sha256") != _digest(raw)
    ):
        return "close_scan_digest_mismatch"
    return None


def finish_scan_publication(
    canonical: Path,
    env_payload: dict[str, Any],
    *,
    archive: CloseScanPublication | None = None,
    document: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """仅按已提交的身份补发；规范文件另有版本时拒绝覆盖。"""
    receipt = env_payload.get(PUBLICATION_KEY)
    if receipt is None:
        return None

    def failed(reason: str, *, permanent: bool = False) -> CloseScanArchiveError:
        kind = ScanPublicationRejected if permanent else CloseScanArchiveError
        return kind(reason, canonical=canonical, stage="publish")

    try:
        scan_id = env_payload["scan_id"]
        pending = _pending_path(canonical, scan_id)
        raw: bytes | None = None

        def read_staged() -> tuple[bytes, dict[str, Any]]:
            staged = pending.read_bytes()
            if _digest(staged) != receipt["sha256"]:  # 损坏/被改：永久失败
                raise failed("冰川待发布原件未通过提交身份校验", permanent=True)
            decoded = json.loads(staged)
            if not isinstance(decoded, dict) or scan_publication_issue(
                staged, decoded, env_payload
            ):
                raise failed("冰川待发布原件未通过提交身份校验", permanent=True)
            return staged, decoded

        if archive is None:
            canonical_digest = _digest(_read_if_present(canonical))
            if canonical_digest is not None and canonical_digest == receipt["sha256"]:
                _discard_pending(pending)
                return None
            if canonical_digest != receipt["previous_sha256"]:
                raise failed("冰川规范文件已变更，拒绝按待发布身份覆盖", permanent=True)
            raw, document = read_staged()
        if document is None:
            raise failed("冰川发布缺少本轮产物")
        selected = archive or begin_close_scan_publication(canonical)
        try:
            if _digest(selected.previous) != receipt["previous_sha256"]:
                raise failed("冰川规范文件在补发期间发生变更")
            if archive is None and selected.previous is not None:
                pattern = f"{canonical.stem}__r*.json"
                archived = close_scan_archive_dir(canonical).glob(pattern)
                if any(_read_if_present(slot) == selected.previous for slot in archived):
                    selected.discard()  # 之前已归档相同原件，只补文件切换。

            def write_verified(path: Path, _doc: Any) -> None:
                # 首次发布时由原归档守卫先保全旧件，再读取并校验待发原件。
                sealed = raw if raw is not None else read_staged()[0]
                atomic_write_file(path, lambda tmp: tmp.write_bytes(sealed), durable=True)

            selected.replace(canonical, document, write=write_verified)
        finally:
            selected.discard()
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise failed("冰川规范文件尚未切换，保留数据库绑定的待发布版本") from exc
    _discard_pending(pending)
    return document


def _committed_environment(store: Any, db_path: Path, day: _dt.date) -> dict[str, Any] | None:
    from my_trader_pkg.intel.store import IntelStore, read_bc_env_by_date

    row = (
        read_bc_env_by_date(db_path, day)
        if isinstance(store, IntelStore)
        else store.bc_env_by_date(day)
    )
    env = (row or {}).get("payload")
    return env if isinstance(env, dict) else None


def resume_bc_scan_publication(
    store: Any,
    canonical: Path,
    day: _dt.date,
    *,
    db_path: Path,
    quarantined: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """收盘写锁内补发已提交的同日原件，跳过重新计算和重复留痕。

    ``quarantined`` 出参：待发件被移入恢复目录时写 ``close_scan_quarantined_path``。
    """
    env = _committed_environment(store, db_path, day)
    if env is None:
        return None
    try:
        document = finish_scan_publication(canonical, env)
    except CloseScanArchiveError as exc:
        # C-10（按 R 建议裁决，已由用户采纳）：身份永久对不上或待发件已丢失时重试补不出来，
        # 反复抛错会卡死当日扫描；旧待发件移入恢复目录留证并转正常重算。暂时性写盘失败照旧上抛。
        try:
            pending = _pending_path(canonical, env.get("scan_id"))
            if not isinstance(exc, ScanPublicationRejected) and pending.is_file():
                raise
            moved = _quarantine_pending(canonical, pending)
        except (OSError, ValueError) as err:  # 恢复动作本身失败：按发布失败降级，不崩批
            raise CloseScanArchiveError(
                "冰川待发件移入恢复目录失败", canonical=canonical, stage="publish"
            ) from err
        if moved is None:
            logger.warning("冰川待发件已丢失，无可补发，转入正常重算: %s", exc)
        else:
            logger.warning("冰川待发件无法补发，已移入 %s 并转入正常重算: %s", moved, exc)
            if quarantined is not None:
                quarantined["close_scan_quarantined_path"] = str(moved)
        document = None  # 无可补发：落到下方「无原件」分支，转正常重算
    if document is None:
        return None
    return {
        "ok": True,
        "degraded": bool(document["degraded"]),
        "message": f"bc_scan 已补发 {day} 原件（扫描 {document['scan_id']}）→ {canonical}",
        "stats": {
            "path": str(canonical),
            "recovered_scan_id": document["scan_id"],
            "degrade_reasons": document["degrade_reasons"],
            # A-05（审计 F6）：补发原件同样带降级类别，与首次发布同一判据（同一份原件留痕）
            "degrade_kind": scan_degrade_kind(document["degrade_reasons"], document["upstream"]),
            "upstream": document["upstream"],
        },
    }


@contextmanager
def publish_bc_scan(
    store: Any,
    canonical: Path,
    document: dict[str, Any],
    *,
    db_path: Path,
    bind_environment: bool,
    owns_store: bool,
) -> Iterator[dict[str, Any]]:
    """在批次业务写入提交后，使用绑定的原件替换日文件。"""
    archive = begin_close_scan_publication(canonical)
    try:
        env_payload = document["env"]["payload"]
        pending = None
        day = _dt.date.fromisoformat(document["date"])
        if bind_environment:
            pending = _pending_path(canonical, document["scan_id"])
            env_payload = {**env_payload, PUBLICATION_KEY: stage_scan_document(archive, document)}
        body_complete = False
        try:
            with store.publication_transaction():
                yield env_payload
                body_complete = True
        except BaseException:
            if pending is not None:
                if not body_complete:
                    _discard_pending(pending)
                elif owns_store:  # 本批的连接将关闭，不能再提交这次写入。
                    try:
                        committed = _committed_environment(store, db_path, day)
                    except (OSError, sqlite3.Error):
                        logger.warning(
                            "待发冰川原件的提交身份未知，保留 %s", pending, exc_info=True
                        )
                    else:
                        if (committed or {}).get("scan_id") != document["scan_id"]:
                            _discard_pending(pending)
            raise
        if pending is None:
            archive.replace(canonical, document)
        else:
            committed = _committed_environment(store, db_path, day)
            if (
                committed is None
                or committed.get("scan_id") != document["scan_id"]
                or committed.get(PUBLICATION_KEY) != env_payload[PUBLICATION_KEY]
            ):
                raise CloseScanArchiveError(
                    "冰川数据库发布身份未提交，保留待发原件",
                    canonical=canonical,
                    stage="publish",
                )
            finish_scan_publication(canonical, committed, archive=archive, document=document)
    finally:
        archive.discard()
