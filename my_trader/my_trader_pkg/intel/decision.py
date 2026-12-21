"""D1/D2/D3 dry-run 决策骨架 (P4 核心 / v7 §5 信号层).

两代并存裁决 (2026-09-13, 架构收敛 SPEC 20260913 C-01): 老漏斗链与五泳道
(lt/mt/ms/st/bc) **并行不替代** —— 本链维持运营 (当前唯一活跃池成员册);
转替代的量化门槛 = 连续 4 周新泳道各层成员册非空且老链对应层停止消费
(满足后须再行裁决, 不自动退役)。档案:
docs/architecture_decisions/archive/20260913-pool-two-gen-coexistence.md。

当前 = **观察模式信号层**: 作战卡生成 + D1 fire 判定, 信号落盘不产生
任何订单 (dry-run 门控; D2/D3 依赖 D1 与盘中实时数据, 先落 D1 骨架).

- 输入: 人工部署池 (chain.deployed, status=active) 或降级
  短线细分池 admitted 条目 (intel.horizon_pools 产出) 或降级
  高级池 admitted 条目 (intel.high_pool 产出) 或降级
  auction_watch_YYYYMMDD_HHMM.json 版本化链 (preopen 07:30 / preauction
  09:15 生成; D1 候选域按 as-of 取, 见 time_axis.get_watch_asof) + 竞价快照
  Parquet (auction worker 9:15-9:26 落盘);
- 候选域解析: 仅MISSING按deployed → 短线池 → high_pool → auction_watch择源；
  有效空/降级/非法/不可读/过期终止。native和watch沿业务日09:25 cutoff；
  deployed当前视图明确不支持历史as-of，pending不消费。
- D1 判定 (v7 §5.1 简化 + R2/R9/R11 分档): 竞价涨幅窗口分档 ——
  主题连板档 (昨日涨停 + S/A 级) ∈ [-3%, 12%], 普通档 ∈ [2%, 7%];
  昨日涨停非主题档高开 >7% 拒 (R9); 退潮分歧日只放行主题连板档且
  仓位钳 3% (R11); + 竞价尾段量比 ≥1.5 + 未触发 P1 骗炮 (尾段 7 秒
  无 ≥0.5pp 下跳) → fire 信号 (signal_only);
- 输出: data/intel/signals/d1_YYYYMMDD.json (每标的判定明细 + 理由),
  供复盘与 P5 模拟盘纸面成交消费.

盲区诚实标注: G 档完整五维 (竞价量比基准表/P 模式全型/盘口倾斜) 依赖
auction 快照字段实测 (K1 探针), 当前用可得字段的子集判定, 判定字段
在输出中显式标注.
"""

from __future__ import annotations

import datetime as _dt
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.env_utils import scoped_env
from my_trader_pkg.intel.pool_read_contract import PoolReadResult, PoolReadStatus
from my_trader_pkg.intel.source_registry import business_day

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("intel.decision")

# ---- st 族规则集显式化 (pool_contract.md §4 C5/C8, 2026-09-14) ----
# 以下 D1 竞价分档/拒单常量属于 **st 连板族规则集** (R2/R9/R11), 本次只做
# 归属声明 + 命名显式化, **行为零变化**。迁移目标 = configs/st_params.toml
# [auction] (初值=现值已在该表登记, 交叉钉见 test_pool_params_contract_20260914
# 与 test_intel_d1_st_rule_explicit_20260914); D1 自身 = 消费端合并口径 (C8),
# 不替任何泳道做组合构造。旧名 (无 _ST_D1_ 前缀) 已删除, 防双份并存。
# 分档依据 (2026-08-21 R2/R9 裁决, 收盘 Top200 实证):
# 收盘 Top200 中 gap∈[2,7] 仅 11%, 而主题连板龙头 (康希诺 开盘 +8.74%
# 收盘 +20%) 被 7% 上限错杀 → 昨日涨停 + S/A 级 = 主题连板家族, 放宽窗口;
# R9: 昨日涨停但无主题背书 + 高开>7% → 拒 (昨日涨停股今日平均 -0.23%
# 中位 -1.63% 实证, 高开追买非主题连板整体亏)。
_ST_D1_BAND_LO_PCT, _ST_D1_BAND_HI_PCT = 2.0, 7.0
_ST_D1_WINDOW_THEME = (-3.0, 12.0)
_ST_D1_WINDOW_STD = (_ST_D1_BAND_LO_PCT, _ST_D1_BAND_HI_PCT)
_ST_D1_R9_HIGH_OPEN_PCT = _ST_D1_BAND_HI_PCT  # R9: 昨日涨停非主题档高开上限 (>) 拒
# R11: 退潮分歧日主链 D1 最低限度仓位 —— 只放行主题连板档, 仓位钳 3%
# (分歧日主链让位 → 全天 0 成交, [2,7] 窗口主链票无人认领的代价实证)。
_ST_D1_EBB_CAP_PCT = 3.0
# ---- D1 通用参数 (非 st 族竞价规则, 不迁移) ----
_D1_VOL_RATIO = 1.5
_P4_TAIL_SEC = 7  # P4 尾段砸价观察窗
_P4_DROP_PP = 0.5


def _limit_pct_for(code: str) -> float:
    """按代码段近似涨跌幅档 (薄转发 → ``momentum_entry.limit_pct_for`` 唯一权威).

    原为本模块第二份实现 (只覆盖 20cm/30cm/10cm 三档, 无名称不可识别风险警示
    档), 与权威的裸 BJ 段判定 (43/83/87/88/920 前缀, B6 审计 2026-08-28) 存在
    漂移 —— 保留本函数仅为兼容既有调用点, 实现一律转发 (禁同语义双实现,
    `authority_sources.md`)。
    """
    from my_trader_pkg.intel.momentum_entry import limit_pct_for

    return limit_pct_for(code, "")


def _prev_limit(xtdata: Any, code: str, decision_day: _dt.date | None = None) -> bool | None:
    """昨日是否涨停 (近似: 昨收/前收 ≥ 档位-0.3pp). 数据缺失返 None 不阻断.

    decision_day (20261003 审计 F-07): 可注入决策日 —— ``--date`` 历史重跑时
    「昨日」锚与行情读取上界都以 D 为准 (D 之后到墙钟昨日的未来行情不再
    进入); 缺省 None = 墙钟口径 (live 零变化)。
    """
    if xtdata is None:
        return None
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    sym = route_plain_to_xt_symbol(code)
    if not sym:
        return None
    try:
        # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
        # 本处仅传 1 码 ⇒ 并集=自身日历 ⇒ 与 True 逐字节等价。显式 False = 防御形态漂移 + 口径统一。
        # F-07 (20261003): end_time 上界 = 决策日当日 (D 日读含 D 当日, D 之后
        # 行情不进帧; [start,end] 闭区间, 1d bar 时间戳按交易日当日, D 日 bar 被
        # _prev_day_row 的 d<D 锚过滤排除, 结果与全史读取一致)。缺省 None = "" 全史
        # (live 零变化)。
        end_time = decision_day.strftime("%Y%m%d") if decision_day is not None else ""
        raw = xtdata.get_market_data_ex(
            [], [sym], period="1d", start_time="", end_time=end_time, fill_data=False
        )
        f = raw.get(sym)
        if f is None or len(f) < 2:
            return None
        # R2-B6 (B6-01): 「昨日」锚日期感知 —— 盘中 1d 末根是今日部分 bar
        # (pool_chain 同源用法实证), 原 iloc[-1] 在盘后跑批实为「今日涨幅
        # 近涨停」冒充昨日家族; 统一取末根日期 < 今日 的最后一行为昨日
        yrow, pc = _prev_day_row(f, decision_day=decision_day)
        if yrow is None or pc <= 0:
            return None
        y_close = yrow
        return (y_close / pc - 1.0) * 100.0 >= _limit_pct_for(sym) * 100 - 0.3
    except Exception as e:
        logger.debug("昨日涨停判定失败 (%s), 按非连板: %r", sym, e)
        return None


def _prev_day_row(f: Any, decision_day: _dt.date | None = None) -> tuple[float | None, float]:
    """R2-B6 (B6-01): 日期感知的「昨日」行 —— 返回 (昨收, 昨基准价).

    盘中 1d 末根 = 今日部分 bar (preClose 指向昨收), 盘后跑批末根即昨日;
    两种形态统一为「末根日期 < 今日 的最后一行 = 昨日」, 基准价优先该行
    preClose、回退其前一收。形态不可判时退化为 iloc[-1] (盘后语义)。
    decision_day (20261003 审计 F-07): 可注入决策日 —— 历史重跑时「今日」
    锚 = 决策日 D 而非墙钟今天 (hist 末根 = D-1, D 之后的未来行情不再冒充
    「昨日」); 缺省 None = 墙钟口径 (live 零变化)。
    """
    import math as _math

    from my_trader_pkg.common.tz_utils import now_cn

    today = decision_day if decision_day is not None else business_day(now=now_cn())
    try:
        if "time" in getattr(f, "columns", []):
            import pandas as _pd

            from my_trader_pkg.common.tz_utils import CN_TZ

            # R2-B6 (盲审D#1): xtdata time 列为 UTC 毫秒 (xtdata_history.py:36
            # 权威) —— unit="s" 会全量 NaT → 日期感知分支生产不可达; 毫秒解析
            # 后换算 CN 墙钟再取日期
            dates = (
                _pd.to_datetime(f["time"], unit="ms", errors="coerce", utc=True)
                .dt.tz_convert(CN_TZ)
                .dt.date
            )
            hist = f[  # R2-B8 (盲审F2-N8): NaT 显式滤除 (比较抛 TypeError 被静默吞)
                [d is not None and not _pd.isna(d) and d < today for d in dates]
            ]
            if len(hist) >= 1:
                yrow = hist.iloc[-1]
                y_close = float(yrow["close"])
                pc = float(yrow.get("preClose") or 0.0)
                if not (_math.isfinite(pc) and pc > 0) and len(hist) >= 2:
                    pc = float(hist.iloc[-2]["close"])
                return y_close, pc
        elif decision_day is not None:
            # 部分 xtdata 形态把交易日放在 DatetimeIndex 而不是 ``time`` 列。
            # 历史重放仍须按 D-1 取昨收；索引无法解析时 fail-closed，不能用
            # ``iloc[-1]`` 把 D 之后的未来行情冒充昨日。
            import pandas as _pd

            from my_trader_pkg.common.tz_utils import CN_TZ

            parsed = _pd.to_datetime(getattr(f, "index", []), errors="coerce", utc=True)
            dates = parsed.tz_convert(CN_TZ).date
            hist = f[[d is not None and not _pd.isna(d) and d < today for d in dates]]
            if len(hist) >= 1:
                yrow = hist.iloc[-1]
                y_close = float(yrow["close"])
                pc = float(yrow.get("preClose") or 0.0)
                if not (_math.isfinite(pc) and pc > 0) and len(hist) >= 2:
                    pc = float(hist.iloc[-2]["close"])
                return y_close, pc
            return None, 0.0
    except Exception as e:
        # R2-B6 (棘轮): 日期解析失败退化为 iloc[-1] 盘后语义 (留痕不静默)
        logger.debug("昨日行日期解析失败, 退化末根: %r", e)
        if decision_day is not None:
            return None, 0.0
    if decision_day is not None:
        return None, 0.0
    last = f.iloc[-1]
    y_close = float(last["close"])
    pc = float(last.get("preClose") or 0.0)
    if not (_math.isfinite(pc) and pc > 0) and len(f) >= 2:
        pc = float(f.iloc[-2]["close"])
    return y_close, pc


def load_deployed_pool_candidates(
    data_dir: Path, d: _dt.date, *, archive_cfg: IntelConfig | None = None
) -> PoolReadResult:
    """读取部署池当前视图，D1 正式消费时先留存实际选中的版本。"""
    if archive_cfg is None:
        from my_trader_pkg.intel.pool_universe_provider import load_universe

        result = load_universe(
            "deployed", d, data_dir=data_dir, as_of=None, selection="current_view"
        )
    else:
        from my_trader_pkg.intel.pools_ui import read_deployed_for_d1

        result = read_deployed_for_d1(d, cfg=archive_cfg)
    logger.info(
        "D1 池读取 source=%s status=%s snapshot=%s raw=%s selected=%s note=%s",
        result.request.source,
        result.status.value,
        result.provenance.get("snapshot_id"),
        result.raw_count,
        result.selected_count,
        result.note,
    )
    return result


def _pool_candidates(result: PoolReadResult) -> list[dict[str, Any]]:
    """已明确选中的有效来源才作D1字段投影；列表不参与择源。"""
    return [
        {
            "code": record.code,
            "grade": record.grade,
            "source": record.source,
            "position_cap": record.position_cap,
            "pool_snapshot_id": result.provenance["snapshot_id"],
            "pool_payload_hash": result.provenance["payload_hash"],
        }
        for record in result.records
    ]


def _mark_deployed_consumed(cfg: Any, today: _dt.date, result: PoolReadResult) -> None:
    from my_trader_pkg.intel.pools_ui import mark_d1_consumed

    try:
        mark_d1_consumed(
            today,
            cfg=cfg,
            expected=(result.provenance["snapshot_id"], result.provenance["payload_hash"]),
        )
    except Exception:
        logger.warning("标记 deployed d1_consumed 失败", exc_info=True)


def load_short_pool_candidates(
    data_dir: Path, d: _dt.date, *, as_of: _dt.datetime
) -> PoolReadResult:
    """按显式 canonical/as_of 请求读取；源故障不冒充有效空结论。"""
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    result = load_universe("horizon_short", d, data_dir=data_dir, as_of=as_of, selection="as_of")
    logger.info(
        "D1 池读取 source=%s status=%s snapshot=%s raw=%s selected=%s note=%s",
        result.request.source,
        result.status.value,
        result.provenance.get("snapshot_id"),
        result.raw_count,
        result.selected_count,
        result.note,
    )
    return result


def load_high_pool_candidates(
    data_dir: Path, d: _dt.date, *, as_of: _dt.datetime
) -> PoolReadResult:
    """按显式 canonical/as_of 请求读取；源故障不冒充有效空结论。"""
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    result = load_universe("high_pool", d, data_dir=data_dir, as_of=as_of, selection="as_of")
    logger.info(
        "D1 池读取 source=%s status=%s snapshot=%s raw=%s selected=%s note=%s",
        result.request.source,
        result.status.value,
        result.provenance.get("snapshot_id"),
        result.raw_count,
        result.selected_count,
        result.note,
    )
    return result


def load_auction_snapshots(data_dir: Path, d: _dt.date) -> list[dict[str, Any]]:
    """读竞价快照 Parquet → dict 列表; 缺失返回 [].

    24h 审计 R5: 读失败原只 logger.warning (pythonw 下 stderr 被吞 → 静默),
    现同时追加 traceback 到 logs/d1_error.log (与 main 崩溃落盘同路径),
    且 decide_d1 对「文件存在但读不出」给 read_error 注记, 不再与
    「当日无快照」混为同一种静默空。
    """
    import pandas as pd

    path = data_dir / "auction" / f"{d.strftime('%Y%m%d')}.parquet"
    if not path.exists():
        return []
    try:
        df = pd.read_parquet(path)
    except Exception:
        logger.warning("竞价快照 parquet 读取失败: %s", path, exc_info=True)
        _append_error_trail(f"竞价快照 parquet 读取失败: {path}")
        return []
    return df.to_dict("records")


def _append_error_trail(msg: str) -> None:
    """pythonw 计划任务下 stderr 被吞 —— 错误必须自落文件 (与 main 崩溃落盘同路径)。"""
    import traceback

    err_path = runtime_log_dir(root=Path(__file__).resolve().parents[2]) / "d1_error.log"
    try:
        err_path.parent.mkdir(parents=True, exist_ok=True)
        with err_path.open("a", encoding="utf-8") as f:
            f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} {msg} ---\n")
            f.write(traceback.format_exc())
    except OSError:
        logger.error("D1 错误留痕写入失败", exc_info=True)


_D1_ASOF_MOMENT = _dt.time(9, 25, 0)  # R3-31: D1 决策时点 (watch as-of 上界)
_SNAPSHOT_WAIT_DEADLINE = _dt.time(9, 27, 0)
_SNAPSHOT_WAIT_POLL_S = 1.0


def _wait_for_auction_snapshots(
    data_dir: Path,
    d: _dt.date,
    *,
    now_fn: Any = None,
    deadline: _dt.time = _SNAPSHOT_WAIT_DEADLINE,
    poll_s: float = _SNAPSHOT_WAIT_POLL_S,
) -> list[dict[str, Any]]:
    """XP-028 (24h 审计 P1-3): 有界等待竞价快照 parquet 出现.

    快照 worker 在 09:26 循环退出后才一次性落盘 parquet, 而 D1 是 09:25 起
    四段链的链尾, 全链典型 09:25:35-59 跑完 → 早于文件出现时刻, LLM 越快
    越稳定踩空 (当日 D1 信号空产且无心跳)。等待至 deadline (09:27) 或文件
    出现; 非当日/已过 deadline 立即返回 [] (盘后人工重跑不停摆)。

    同型 BC-02/03 (股票池全链路审计 2026-11-24): 默认时钟原为宿主本地裸
    ``datetime.now`` —— 宿主美东时北京 09:25 被读成前一日 21:25, 「非当日」恒真,
    有界等待永不发生。现默认 ``tz_utils.now_cn``, 注入值经 ``as_cn`` 归一到北京。
    """
    import time as _time

    from my_trader_pkg.common import tz_utils

    _raw_now_fn = now_fn or tz_utils.now_cn

    def _now_fn() -> _dt.datetime:
        return _project_as_cn(_raw_now_fn())

    _now = _now_fn()
    if _now.date() != d or _now.time() >= deadline:
        return []
    while True:
        rows = load_auction_snapshots(data_dir, d)
        if rows:
            logger.info("竞价快照经有界等待后可用 (%d 行)", len(rows))
            return rows
        _t = _now_fn()
        if _t.date() != d or _t.time() >= deadline:
            return []
        _time.sleep(poll_s)


def _latest_price_for(rows: list[dict[str, Any]], code: str) -> float | None:
    for r in reversed(rows):
        if r.get("code") == code and r.get("last_price") is not None:
            return float(r["last_price"])
    return None


def _snap_prev_close(rows: list[dict[str, Any]], code: str) -> float | None:
    """快照 last_close 字段直取昨收 (tick 自带, 免再查日线;
    2026-08-20 K1 探针实证字段可用后新增的优先路径)."""
    for r in reversed(rows):
        if r.get("code") == code and r.get("last_close") is not None:
            v = float(r["last_close"])
            return v if v > 0 else None
    return None


def _prev_close(xtdata: Any, code: str, decision_day: _dt.date | None = None) -> float | None:
    """决策日口径昨收 (快照 last_close 缺失时的回退路径).

    decision_day (20261003 审计 F-07): 可注入决策日 —— ``--date`` 历史重跑
    时「昨日」锚取 D-1 且行情读取上界为 D 当日 (D 之后行情不进); 缺省
    None = 墙钟口径 (live 零变化)。同 _prev_limit。
    """
    if xtdata is None:
        return None
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    sym = route_plain_to_xt_symbol(code)
    if not sym:
        return None
    try:
        # fill_data=False（2026-10-02 真机实测收窄）：xtdata 填充**只发生在多码调用**（按码集合并集日历）；
        # 本处仅传 1 码 ⇒ 并集=自身日历 ⇒ 与 True 逐字节等价。显式 False = 防御形态漂移 + 口径统一。
        # F-07 (20261003): end_time 上界 = 决策日当日 (同 _prev_limit 语义)。
        end_time = decision_day.strftime("%Y%m%d") if decision_day is not None else ""
        df = xtdata.get_market_data_ex(
            [], [sym], period="1d", start_time="", end_time=end_time, fill_data=False
        )
        f = df.get(sym)
        if f is None or f.empty:
            return None
        # R2-B6 (B6-01): 昘日锚日期感知 (同 _prev_limit) —— 盘中末根是今日
        # 部分 bar 时 iloc[-2] 是昨日, 盘后末根即昨时时取末根
        yrow, _pc = _prev_day_row(f, decision_day=decision_day)
        return None if yrow is None else yrow
    except Exception:
        return None


def decide_d1(
    cfg: Any,
    *,
    today: _dt.date | None = None,
    xtdata: Any = None,
    as_of: _dt.datetime | None = None,
) -> dict[str, Any]:
    """D1 dry-run 信号判定. 返回 {date, signals[], skipped[]}."""
    from my_trader_pkg.common.tz_utils import now_cn

    today = business_day(today, now=None if today is not None else now_cn())
    cfg.ensure_dirs()
    # 只有明确MISSING才按既有优先级择下一来源；有效空/降级/非法均终止。
    now = now_cn()
    watch_cutoff = _dt.datetime.combine(today, _D1_ASOF_MOMENT, tzinfo=CN_TZ)
    if as_of is not None:
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("as_of 必须带时区")
        cutoff = as_of.astimezone(CN_TZ)
        if cutoff.date() != today or cutoff > now:
            raise ValueError("as_of 必须属于决策日且不得晚于当前时间")
    elif today == now.date():
        cutoff = now
    else:
        cutoff = watch_cutoff
    cutoff = min(cutoff, _dt.datetime.combine(today, _dt.time(9, 29), tzinfo=CN_TZ))
    pool_reads = []
    for candidate_source, read in (
        ("deployed", lambda: load_deployed_pool_candidates(cfg.data_dir, today, archive_cfg=cfg)),
        ("horizon_short", lambda: load_short_pool_candidates(cfg.data_dir, today, as_of=cutoff)),
        ("high_pool", lambda: load_high_pool_candidates(cfg.data_dir, today, as_of=cutoff)),
    ):
        result = read()
        pool_reads.append(
            {
                "source": candidate_source,
                "status": result.status.value,
                "requested_as_of": result.request.as_of.isoformat()
                if result.request.as_of
                else None,
                "provenance": result.provenance,
                "note": result.note,
            }
        )
        if result.status == PoolReadStatus.MISSING:
            continue
        if result.status == PoolReadStatus.VALID_NONEMPTY:
            entries = _pool_candidates(result)
            break
        return {
            "date": today.isoformat(),
            "signals": [],
            "skipped": [],
            "candidate_source": candidate_source,
            "pool_read_status": result.status.value,
            "pool_reads": pool_reads,
            "decision_as_of": cutoff.isoformat(),
            "note": "pool_valid_empty"
            if result.status == PoolReadStatus.VALID_EMPTY
            else "pool_read_rejected",
        }
    else:
        # as-of 快照链 (采集 SPEC §12.3): 取 available_at ≤ 决策时点的最新
        # 版本; 无历史诚实报缺失 (no_watch_list), 禁静默回退旧路径.
        from my_trader_pkg.intel.time_axis import get_agent_decision_asof

        # R3-31 修复 (2026-09-13, 三轮审计 S1): 原调 latest_watch —— 按「当日
        # as_of 最大」取值且签名不接受参考时刻, 与本节声明的「available_at ≤
        # 决策时点」不符: 历史日重跑/盘中重放时当日更晚版本已落盘, D1 会读到
        # 09:25 决策时点尚不存在的清单 (前视)。参照时刻取**该 biz_date 的 D1
        # 决策时点** (_D1_ASOF_MOMENT), 而非墙钟 now_cn() —— 采集 SPEC §12.3
        # 要求「回测与实盘同一取数函数、同一窗口语义（数据当时的形态可重建）」,
        # 用墙钟会让同一历史日因重跑时刻不同而取到不同截面。
        try:
            watch = get_agent_decision_asof(cfg, today, "auction_watch", min(watch_cutoff, cutoff))
        except Exception:
            logger.warning("auction_watch SQLite 封存读取失败", exc_info=True)
            return {
                "date": today.isoformat(),
                "signals": [],
                "skipped": [],
                "note": "auction_watch_read_error",
            }
        if watch is None:
            return {
                "date": today.isoformat(),
                "signals": [],
                "skipped": [],
                "note": "no_watch_list",
            }
        # 运行时只读 SQLite 封存 payload；JSON 仅为发布投影，不参与决策。
        # 形状校验必须显式查 "entries" 在位：`.get("entries", [])` 的默认值
        # 会把"缺键"伪装成"空列表合法"，随后 `watch["entries"]` 直接 KeyError
        # 打穿本应优雅降级（note=auction_watch_read_error）的路径。
        if (
            not isinstance(watch, dict)
            or "entries" not in watch
            or not isinstance(watch["entries"], list)
        ):
            logger.warning("auction_watch SQLite 封存 payload 形状非法")
            return {
                "date": today.isoformat(),
                "signals": [],
                "skipped": [],
                "note": "auction_watch_read_error",
            }
        entries = watch["entries"]
        candidate_source = "auction_watch"
    rows = load_auction_snapshots(cfg.data_dir, today)
    if not rows:
        # XP-028: 链尾可能早于快照落盘时刻 (见 _wait_for_auction_snapshots)
        rows = _wait_for_auction_snapshots(cfg.data_dir, today)
    if not rows:
        # 24h 审计 R5: 区分「当日无快照」与「快照文件在但读失败」——
        # 后者是数据链路事故, 注记必须显式留痕 (下游/复盘可见), 不得静默混同。
        snap_path = cfg.data_dir / "auction" / f"{today.strftime('%Y%m%d')}.parquet"
        note = "auction_snapshots_read_error" if snap_path.exists() else "no_auction_snapshots"
        if candidate_source == "deployed":
            _mark_deployed_consumed(cfg, today, result)
        return {
            "date": today.isoformat(),
            "signals": [],
            "skipped": [],
            "note": note,
            "candidate_source": candidate_source,
        }
    # 调用方传入 None 表示只用快照, 不在 Linux/CI 强绑 xtquant.xtdata
    xt = xtdata
    # R11 (2026-08-21): 退潮分歧日主链 D1 最低限度仓位 —— 只放行主题连板
    # 档 (消息面 S/A 级 + 昨日涨停), 其余跳过, 放行仓位钳 3%。
    ebb_day = False
    try:
        from my_trader_pkg.intel.ebb import day_flag as _ebb_day_flag

        ebb_day = _ebb_day_flag.is_ebb_day(cfg, today)[0]
    except Exception:
        ebb_day = False
    # 可投性统一闸 + ADV 参与度容量模型 (股票池建设 SPEC 20260824 §7.2/§10.3):
    # 候选域逐条预检 (与上游各层同源), adv 读可投域快照, 快照缺失回退 6%.
    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
    from my_trader_pkg.intel import capacity as cap_mod
    from my_trader_pkg.intel import tradability
    from my_trader_pkg.intel.store import IntelStore

    with IntelStore(cfg.db_path) as st_gate:
        adv_map: dict[str, float | None] = {}
        if st_gate.universe_snapshot_exists(today):
            adv_map = {r["code"]: r.get("adv_20d") for r in st_gate.universe_rows(today)}
        admission_rows: list[tuple[str, str, str, str, str, str]] = []
        signals: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []
        for e in entries:
            code = e.get("code")
            if not code:
                continue
            verdict_gate = tradability.check_entry(cfg, str(code), today, store=st_gate)
            if verdict_gate.banned:
                reason = (verdict_gate.reasons or ("banned",))[0]
                skipped.append({"code": code, "reason": f"可投性闸: {reason}"})
                admission_rows.append(
                    (today.isoformat(), "d1", str(code), "rejected", reason, "{}")
                )
                continue
            last = _latest_price_for(rows, code)
            prev = _snap_prev_close(rows, code)
            if prev is None:
                # F-07 (20261003): 决策日穿透 —— --date 历史重跑时昨收锚取
                # D-1 且行情上界 D 当日 (原墙钟锚会取到 D 之后的未来行情)。
                prev = _prev_close(xt, code, decision_day=today)
            import math as _math

            if (
                last is None
                or prev is None
                or prev == 0
                or not _math.isfinite(last)
                or not _math.isfinite(prev)
            ):
                # R2-B6 (B6-11): NaN 单条脏价原直通 pct → save_signals 的
                # allow_nan=False 在落盘处炸整批 (当日信号全损); 按 行情缺失 跳过
                skipped.append({"code": code, "reason": "行情缺失"})
                continue
            pct = (last / prev - 1.0) * 100.0
            # R2 窗口分档: 昨日涨停 + S/A 级 = 主题连板家族 → 宽窗口 [-3,12];
            # 其余维持普通档 [2,7]。prev_limit 缺失 (None) 保守按非主题档。
            # F-07 (20261003): 决策日穿透 (同 _prev_close)。
            prev_limit = _prev_limit(xt, code, decision_day=today)
            theme_tier = bool(prev_limit) and str(e.get("grade") or "").upper() in ("S", "A")
            lo, hi = _ST_D1_WINDOW_THEME if theme_tier else _ST_D1_WINDOW_STD
            if ebb_day and not theme_tier:
                admission_rows.append(
                    (today.isoformat(), "d1", str(code), "rejected", "ebb_day", "{}")
                )
                skipped.append(
                    {
                        "code": code,
                        "pct": round(pct, 2),
                        "reasons": ["ebb 日最低仓位口径: 仅主题连板档放行 (R11)"],
                    }
                )
                continue
            code_rows = [r for r in rows if r.get("code") == code and r.get("last_price")]
            # P1/P4 尾段检查: 最后 7 秒内 ≥0.5pp 下跳 → 拒
            tail_drop = False
            if len(code_rows) >= 2:
                tail = code_rows[-3:]
                for j in range(len(tail) - 1):
                    drop_pp = (
                        (float(tail[j + 1]["last_price"]) - float(tail[j]["last_price"]))
                        / prev
                        * 100.0
                    )
                    if drop_pp <= -_P4_DROP_PP:
                        tail_drop = True
            # 竞价量比: 快照 amount 累计 vs 昨日全天金额的尾段代理 (缺基准表时
            # 用 amount>0 的弱条件 + 显式标注)
            amt = code_rows[-1].get("amount") if code_rows else None
            vol_ratio_ok = amt is not None and float(amt) > 0
            reasons = []
            if not (lo <= pct <= hi):
                reasons.append(
                    f"竞价涨幅 {pct:+.2f}% 出界 [{lo:g},{hi:g}] "
                    f"({'主题连板档' if theme_tier else '普通档'})"
                )
            if prev_limit and not theme_tier and pct > _ST_D1_R9_HIGH_OPEN_PCT:
                reasons.append("昨日涨停非主题档高开>7% (R9 高开兑现防护)")
            if tail_drop:
                reasons.append("尾段砸价 (P1/P4)")
            if not vol_ratio_ok:
                reasons.append("竞价成交额缺失/为 0 (量比基准表待 K1)")
            if reasons:
                code_reason = (
                    "no_quote"
                    if any("行情缺失" in r for r in reasons)
                    else "ebb_day"
                    if any("ebb 日" in r for r in reasons)
                    else "tail_drop"
                    if any("尾段" in r for r in reasons)
                    else "vol_ratio"
                    if any("成交额" in r for r in reasons)
                    else "window"
                )
                admission_rows.append(
                    (today.isoformat(), "d1", str(code), "rejected", code_reason, "{}")
                )
                skipped.append(
                    {
                        "code": code,
                        "pct": round(pct, 2),
                        "prev_limit": prev_limit,
                        "window": [lo, hi],
                        "reasons": reasons,
                    }
                )
                continue
            pos_cap = e.get("position_cap", "")
            cap_label, cap_src = cap_mod.position_cap_label(
                adv_map.get(str(code)),
                PAPER_SIM_INITIAL_CASH,
                cfg,
                cap_mod.parse_cap_pct(pos_cap),
            )
            pos_cap = cap_label
            if ebb_day:
                pos_cap = f"{_ST_D1_EBB_CAP_PCT:g}%"  # R11 分歧日最低限度仓位钳制
            admission_rows.append((today.isoformat(), "d1", str(code), "admitted", "", "{}"))
            signals.append(
                {
                    "code": code,
                    "grade": e.get("grade"),
                    "source": e.get("source"),
                    "pct": round(pct, 2),
                    "prev_limit": prev_limit,
                    "window": [lo, hi],
                    "position_cap": pos_cap,
                    "cap_source": cap_src,
                    "limit_hint": f"min(prev*1.02, prev*1.05)={round(prev * 1.02, 2)}",
                    "fire_time": "9:24:57 (dry-run, signal_only)",
                    "field_note": "量比用弱条件代理; G 档完整五维待 K1 实测回填",
                }
            )
        st_gate.log_admissions(admission_rows)
    from my_trader_pkg.intel.decision_meta import decision_meta

    out = {
        "date": today.isoformat(),
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "meta": decision_meta(engine="rules", llm_enabled=False),
        "signals": signals,
        "skipped": skipped,
        "candidate_source": candidate_source,
        "pool_reads": pool_reads,
        "decision_as_of": cutoff.isoformat(),
        "ebb_day": ebb_day,
    }
    if candidate_source != "auction_watch":
        out["pool_read_status"] = result.status.value
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.signals_schema import save_signals

    out_dir = cfg.data_dir / "signals"
    out_dir.mkdir(parents=True, exist_ok=True)
    save_signals(out_dir / f"d1_{today.strftime('%Y%m%d')}.json", out)
    # 心跳 (watchdog 日更批同款: date 校验)
    # F-13 (20261003 审计 B03): --date 非当日 (历史回放) 不覆写运营心跳 ——
    # 单键心跳 heartbeat/d1.json 是 watchdog「当日已跑」观测面, 被旧日 replay
    # 轮覆写会让「最新 d1 状态」变成历史日; 信号文件按日分名不冲突, 照落。
    # live (决策日 = 墙钟日) 行为不变, 照常写。
    if today == business_day(now=now_cn()):
        receipt: dict[str, str] = {
            "candidate_source": candidate_source,
            "decision_as_of": cutoff.isoformat(),
        }
        if "pool_read_status" in out:
            pool_read_status = out["pool_read_status"]
            if not isinstance(pool_read_status, str):
                raise TypeError("pool_read_status 必须为字符串")
            receipt["pool_read_status"] = pool_read_status
        write_heartbeat(
            "d1",
            data_dir=cfg.data_dir,
            date=today,
            ok=True,
            status="OK",
            signals=len(signals),
            **receipt,
        )
    if candidate_source == "deployed":
        _mark_deployed_consumed(cfg, today, result)
    logger.info(
        "D1 dry-run: %d 信号 / %d 跳过 → %s",
        len(signals),
        len(skipped),
        out_dir / f"d1_{today.strftime('%Y%m%d')}.json",
    )
    return out


__all__ = [
    "decide_d1",
    "load_auction_snapshots",
    "load_deployed_pool_candidates",
    "load_high_pool_candidates",
    "load_short_pool_candidates",
]


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="intel D1 dry-run 决策")
    parser.add_argument("--date", default="", help="YYYYMMDD")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # PYTHONUTF8 是**进程级口径覆盖**, 权威入口 = env_utils.scoped_env
    # (.trae/rules/authority_sources.md §环境变量): 退出即还原。原
    # os.environ.setdefault 只在缺失时写入却**永不还原** —— 测试/宿主在 pytest
    # 长驻进程内直调 main() 会把 UTF-8 模式永久留在宿主 env, 而宿主解释器启动
    # 早于本行、locale 仍是 cp936 ⇒ 后续 subprocess.run(..., text=True) 由父进程
    # 按 GBK 解子进程 UTF-8 输出 ⇒ reader 线程 UnicodeDecodeError ⇒
    # result.stderr=None（2026-09-30 S16 定位: pytest-5p 分片顺序/批量态假红触发源）。
    with scoped_env("PYTHONUTF8", "1"):
        try:
            from my_trader_pkg.intel.config import IntelConfig

            cfg = IntelConfig.from_env()
            from my_trader_pkg.common.tz_utils import now_cn as _now_cn

            today = (
                _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
                if args.date
                else _now_cn().date()
            )
            # 24h 审计追修 (2026-08-23): #3896 为 Linux 兼容把 xtdata 回退拿掉后,
            # Windows 计划任务下快照缺 last_close 的票一律按「行情缺失」跳过,
            # D1 信号面变小。xtquant 可导入 (Windows 真机) 时恢复传入;
            # 导入失败 (Linux/CI) 保持 None —— decide_d1 维持「只用快照」保守口径。
            try:
                from xtquant import xtdata as _xtdata
            except Exception:  # pragma: no cover - Linux/CI 无 xtquant 真包
                _xtdata = None
            out = decide_d1(cfg, today=today, xtdata=_xtdata)
        except Exception:
            # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件
            # (2026-08-20 首跑事故: 静默失败无从排障)
            import traceback

            err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
            try:
                err_dir.mkdir(parents=True, exist_ok=True)
                with (err_dir / "d1_error.log").open("a", encoding="utf-8") as f:
                    # tz= 关键字形式 (naive_datetime 债务纪律: 显式时区)
                    f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                    f.write(traceback.format_exc())
            except OSError:
                logger.error("D1 崩溃日志写入失败", exc_info=True)
            return 1
        if out.get("note") in ("pool_valid_empty", "pool_read_rejected"):
            from my_trader_pkg.intel.heartbeat import write_heartbeat
            from my_trader_pkg.intel.signals_schema import save_signals

            rejected = out["note"] == "pool_read_rejected"
            if not rejected:
                save_signals(cfg.data_dir / "signals" / f"d1_{today:%Y%m%d}.json", out)
            if today == _now_cn().date():
                write_heartbeat(
                    "d1",
                    data_dir=cfg.data_dir,
                    date=today,
                    ok=not rejected,
                    status="FAIL" if rejected else "OK",
                    note=out["note"],
                    candidate_source=out["candidate_source"],
                    pool_read_status=out["pool_read_status"],
                    decision_as_of=out["decision_as_of"],
                )
            if rejected:
                return 1
        elif out.get("note") in (
            "no_watch_list",
            "auction_watch_read_error",
            "no_auction_snapshots",
            "auction_snapshots_read_error",
        ):
            from my_trader_pkg.intel.heartbeat import write_heartbeat

            if today == _now_cn().date():
                write_heartbeat(
                    "d1",
                    data_dir=cfg.data_dir,
                    date=today,
                    ok=False,
                    status="FAIL",
                    note=out["note"],
                )
            return 1
        logger.info(
            "D1 dry-run 完成: %d 信号 (%s)", len(out.get("signals", [])), out.get("note", "")
        )
        return 0


if __name__ == "__main__":
    import sys as _sys

    _sys.exit(main())
