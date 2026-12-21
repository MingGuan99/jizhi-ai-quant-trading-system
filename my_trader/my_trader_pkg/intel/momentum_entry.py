"""09:31 动能确认买入层 D1.5 (2026-08-21 R4, 收盘 Top200 全时段回放实证).

背景: 全时段回放 (不限时点, 9:30→14:55 共 16 时点) 证明盘中任何时点
追涨 Top-N 平均收益均 <=0 (9:35 前 50 追入 -1.72% 胜率 42%), 而
「消息面主题池 + 09:31 现价涨幅 >= 5% 未封板即买」组合回测 4 只
(康希诺/沃森生物/华大智造/近岸蛋白) 平均 +5.66% 胜率 75% (对照全买
主题池 10 只 +1.21%/40%)。⚠ 该回测为**单日 4 只样本**且卖出锚定
**当日收盘**, 与生产执行层 (次日 09:35 卖出) 口径不一致, 且未计费用/
滑点/涨跌停可成交性 —— **仅作方向性参考, 禁止当标定结论** (口径修正见
docs/动能确认股票池_v2建设方案_SPEC_20260911.md §2.2 D-5)。买点锚定
09:31 —— 不是 9:25 竞价 (开盘涨幅排名与收盘 Spearman 仅 0.22)、也不是
9:35 (追入已晚)。

候选域: 初级池活跃条目 (pool_entries exited_at is null) + 昨日涨停
家族 (全市场昨日涨停, 1d 行情批量判)。触发: 现价涨幅 >= d15_pct_min
且未封板 (价未贴涨停价/卖一未空)。硬排除: ST/含「退」/新股首日/
一字封死。触发后买入价 = 现价限价单 (不追封板价)。

dry-run: 信号落盘 data/intel/signals/d15_YYYYMMDD.json + 心跳,
不产生任何订单 (signal_only)。全部阈值为单日样本初值, 须 20+ 交易日
重标 (与 gain_14d 过热阈值同纪律)。用法:
python -m my_trader_pkg.intel.momentum_entry [--date YYYYMMDD] [--replay-0931]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import logging
import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common import tz_utils
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.env_utils import scoped_env
from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.momentum_entry")

_NO_NEW_AFTER = _dt.time(9, 35)  # R4 买入窗口截止 (此后追高统计上亏)
_D15_ENTRY_AT = _dt.time(9, 31)  # 买点锚定 09:31 (与回放 09:31 bar 同口径)
_TICK_BATCH = 500
_REPLAY_BAR = "093100"  # 回放口径: 09:31 bar (open=竞价开盘价, close=09:31 价)


def _limit_price(prev_close: float, limit_pct: float) -> float:
    """涨跌停价近似: prev_close*(1+pct) 四舍五入到分."""
    from decimal import ROUND_HALF_UP, Decimal

    d = Decimal(str(prev_close)) * (Decimal("1") + Decimal(str(limit_pct)))
    return float(d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _limit_down_price(prev_close: float, limit_pct: float) -> float:
    """跌停价: prev_close*(1-pct) 四舍五入到分 (盘中温度计 E5 权威口径)."""
    from decimal import ROUND_HALF_UP, Decimal

    d = Decimal(str(prev_close)) * (Decimal("1") - Decimal(str(limit_pct)))
    return float(d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _limit_pct_for(code: str, name: str = "", as_of: _dt.date | None = None) -> float:
    """涨跌幅档位**薄转发** → ``adapters.common.a_share_market_rules`` 唯一权威。

    本模块原自持一份档位实现 (「名称带 ST → 一律 0.05」), 与权威表两处硬分叉:
    ① 创业板 (30x) / 科创板 (68x) / 北交所 ST 被压到 5% (权威表: 20%/20%/30%,
    风险警示不改变 20cm/30cm 档); ② 主板 ST 新规 (2026-07-06 起 5%→10%) 未跟进
    —— 两者都朝「把 +5%~+10% 的普通上涨日伪造成涨停」失真 (2026-09-11 审计实测:
    回建表 300/301/688 前缀 5% 档 7,147 行 / 57 码, 其中 3,662 行被标
    ``is_limit_up=1``)。权威表本就正确实现分板块 ST 档, 研究侧此前不知道它存在。

    ``as_of`` = 该 bar 归属交易日 (PIT 历史回算/回放须显式传; None = 现行档位)。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import (
        is_st_by_name,
        limit_coefficient,
    )

    return float(limit_coefficient(code, is_st=is_st_by_name(name), as_of=as_of))


def _suffix(plain: str) -> str | None:
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    return route_plain_to_xt_symbol(plain)


@dataclass(frozen=True)
class FireVerdict:
    """动能触发判定结果 (``momentum_fired`` 的返回值)。"""

    fired: bool
    reason: str  # "" | "below_pct_min" | "limit_sealed"
    pct: float  # 现价涨幅 % (调用方展示/落盘用)
    limit: float  # 涨停价 (同口径派生)


def momentum_fired(
    *,
    price: float,
    prev_close: float,
    pct_min: float,
    code: str,
    name: str = "",
    tick: dict[str, Any] | None = None,
) -> FireVerdict:
    """「现价涨幅 ≥ pct_min 且未封板可买」动能触发谓词 —— 唯一权威实现。

    策略库 SPEC §6.2-3 (方向 A, S3): d1.5 信号层 (``decide_d15``) 与 mc 系列
    池快照 (``pool_chain.snapshot_series``) 共用本谓词 —— 「09:31 涨幅≥5%
    未封板」同口径实现只剩本模块一处, 信号层保持唯一独立观测点。
    排除原因 ∈ {"below_pct_min", "limit_sealed"}; 一字封死 (贴涨停价且卖一
    无量) 保守视为不可买; ``tick=None`` 跳过卖一检查 (回放口径无五档)。
    价格有效性 (isfinite / >0) 由调用方前置判定 (口径与迁移前一致)。
    """
    pct = (price / prev_close - 1.0) * 100.0
    limit = _limit_price(prev_close, _limit_pct_for(code, name))
    if pct < pct_min:
        return FireVerdict(False, "below_pct_min", pct, limit)
    buyable = price < limit - 0.005
    if buyable and tick is not None:
        try:
            ask_vols = tick.get("askVol") or []
            if sum(float(v) for v in ask_vols) <= 0:
                buyable = False
        except (TypeError, ValueError) as e:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 解析失败保守按可买
            logger.debug("卖一档解析失败, 保守按可买: %r", e)
    if not buyable:
        return FireVerdict(False, "limit_sealed", pct, limit)
    return FireVerdict(True, "", pct, limit)


def _load_primary_codes(db_path: Any) -> dict[str, dict[str, Any]]:
    """初级池活跃条目: {6位码: {name, grade, reason_summary}}."""
    from my_trader_pkg.intel.store import read_only_rows

    return {
        str(r[0]): {
            "name": str(r[1] or ""),
            "grade": str(r[2] or ""),
            "reason": str(r[3] or ""),
        }
        for r in read_only_rows(
            db_path,
            "select code, name, event_grade, reason_summary from pool_entries "
            "where exited_at is null",
        )
    }


def _prev_limit_frame(f: Any, sym: str) -> bool:
    """单标的昨日涨停判定 (日期感知昨日锚). 数据缺失/异常返 False (不置位)."""
    try:
        if f is None or len(f) < 2:
            return False
        # R2-B6 (B6-01): 盘中 1d 末根是今日部分 bar —— 原 iloc[-1] 实测的是
        # 「今日现价 vs 昨收」, 冒充昨日涨停家族 (D1.5 语义被偷换); 与
        # decision._prev_day_row 统一日期感知昨日锚
        from my_trader_pkg.intel.decision import _prev_day_row

        y_close, pc = _prev_day_row(f)
        if y_close is None:
            return False
        if not math.isfinite(pc) or pc <= 0:
            return False
        pct = (y_close / pc - 1.0) * 100.0
        # 按代码段分档 (档位唯一权威 = adapters.common.a_share_market_rules):
        # 20cm/30cm 档涨停阈值 20/30%, 9.5% 硬阈值会把涨 10-20% 未涨停的
        # 20cm 票误判为「昨日涨停」家族 (审计 2026-08-21); 此处无名称无日期,
        # 落板块基础档 (风险警示档漏判方向诚实; 候选域后续硬排除 ST)。
        return pct >= _limit_pct_for(sym, "") * 100.0 - 0.3
    except Exception as e:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后按非连板
        logger.debug("昨日涨停单标判定失败, 按非连板: %r", e)
        return False


def _prev_limit_map(xtdata: Any, full_codes: list[str]) -> dict[str, bool]:
    """批量判昨日涨停: {full_code: bool} (1d 末两根). 缺数据不置位."""
    out: dict[str, bool] = {}
    if xtdata is None or not full_codes:
        return out
    try:
        raw = read_daily_frames(xtdata, [], full_codes, period="1d", start_time="", end_time="")
    except Exception:
        logger.warning("1d 批量查询失败 (昨日涨停家族置空)", exc_info=True)
        return out
    for sym, f in (raw or {}).items():
        if _prev_limit_frame(f, sym):
            out[sym] = True
    return out


def decide_d15(
    cfg: Any,
    today: _dt.date | None = None,
    xtdata: Any = None,
    *,
    replay: bool = False,
    now_fn: Any = None,
    sleep_fn: Any = None,
) -> dict[str, Any]:
    """D1.5 dry-run 信号判定. 返回 {date, signals[], skipped 计数, note}."""
    today = business_day(today)
    cfg.ensure_dirs()
    stamp = today.strftime("%Y%m%d")
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt

    from my_trader_pkg.intel.auction_rank import _tick_fresh
    from my_trader_pkg.intel.tradability import is_banned_name, is_new_listing

    def _skip(reason: str) -> dict[str, Any]:
        note = {"date": today.isoformat(), "reason": reason, "signals": []}
        skip_dir = cfg.data_dir / "signals"
        skip_dir.mkdir(parents=True, exist_ok=True)
        # R2-B6 (B6-13): 原子写 (原裸 write_text, 同文件 d15 主链走 save_signals
        # 原子链) + 心跳留痕 (区分「合理 skip」与「事故未跑」的告警面)
        from my_trader_pkg.common.atomic_io import atomic_write_json
        from my_trader_pkg.intel.heartbeat import write_heartbeat

        atomic_write_json(skip_dir / f"d15_skip_{stamp}.json", note)
        write_heartbeat(
            "d15", data_dir=cfg.data_dir, date=today, ok=True, note=f"skip:{reason}"
        )  # R2-B6 (盲审D#4): key 对齐 watchdog 监控面, 合理 skip 不再触发误报
        logger.warning("D1.5 跳过: %s", reason)
        return {"date": today.isoformat(), "signals": [], "note": reason}

    if not replay:
        if not _tick_fresh(xtdata, today):
            return _skip("stale_tick_not_trading_day")
        # 同型 BC-02/03 (股票池全链路审计 2026-11-24): 原默认宿主本地裸
        # ``datetime.now`` 且 aware 值直接剥 tz —— 宿主美东时北京 09:31 被读成
        # 前一日 20:31 恒判超窗 skip。现默认北京时钟, 归一后剥 tz 保持 naive 北京墙钟。
        now = _project_as_cn((now_fn or tz_utils.now_cn)()).replace(tzinfo=None)
        if now.time() > _NO_NEW_AFTER:
            return _skip(f"超出买入窗口 09:35 (追高统计上亏, 现 {now:%H:%M})")
        # 买点锚定 09:31: 竞价管线 bat 顺序执行 (D1.5 在链尾), 上游 LLM 耗时
        # 短时可能 09:30 前就到达本层 —— 早于 09:31 直接读 tick 得到的是
        # 竞价/开盘瞬间价, 与回放实证的 09:31 bar 口径错位。等待到 09:31:02
        # 再读 tick (与 09:35 晚退守卫对称; 审计 2026-08-21 修复)。
        entry_at = _dt.datetime.combine(now.date(), _D15_ENTRY_AT)
        if now < entry_at:
            wait_s = (entry_at - now).total_seconds() + 2.0
            logger.info("D1.5 等待 09:31 买点锚定: %.0fs", wait_s)
            (sleep_fn or time.sleep)(wait_s)

    # ---- 候选域: 初级池活跃 + 昨日涨停家族 ----
    primary = _load_primary_codes(cfg.db_path)
    sector_codes = []
    try:
        sector_codes = list(xtdata.get_stock_list_in_sector("沪深A股"))
    except Exception:
        logger.warning("沪深A股列表获取失败", exc_info=True)
    prev_lim = _prev_limit_map(xtdata, sector_codes)
    family = {sym: {"grade": "", "reason": "昨日涨停家族"} for sym, v in prev_lim.items() if v}
    for plain, info in primary.items():
        full = _suffix(plain)
        if full:
            family.setdefault(full, {"grade": info["grade"], "reason": info["reason"]})
    candidates: dict[str, dict[str, Any]] = {}
    for sym, info in family.items():
        name = (primary.get(sym.split(".")[0]) or {}).get("name", "")
        if not name:
            try:
                det = xtdata.get_instrument_detail(sym) or {}
                name = str(det.get("InstrumentName") or "").strip()
            except Exception:
                name = ""
        candidates[sym] = {**info, "name": name}

    # ---- 触发价 (回放: 09:31 bar; 实盘: 当前 tick) ----
    prices: dict[str, dict[str, Any]] = {}
    codes = sorted(candidates)
    read_at: _dt.datetime | None = None  # R3-15: 实际读价时刻锚点 (live 分支赋值)
    if replay:
        from my_trader_pkg.intel.market_data_sync import read_local_frames

        # 触发价口径: 填充柱让「窗口根数不足 (len<2) 即跳过」失效, 并把 09:30
        # 平价平移假根当 09:31 触发价 ⇒ 回放态显式关填充。
        # data_dir 走唯一权威候选链且显式传入（xtquant_datadir.md §5 / P-20260925-10：
        # 隐式默认值需活连接，终端离线即抛 ⇒ 触发价静默读空）。
        part = read_local_frames(
            xtdata,
            codes,
            period="1m",
            start_time=stamp + "093000",
            end_time=stamp + "093200",
            fields=["close", "preClose"],
            batch=_TICK_BATCH,
        )
        for sym, f in part.items():
            if f is None or len(f) < 2:
                continue
            row = f[f.index == stamp + _REPLAY_BAR]
            if row.empty:
                continue
            pc = float(f["preClose"].iloc[0] or 0.0)
            if not math.isfinite(pc) or pc <= 0:
                continue
            prices[sym] = {"price": float(row["close"].iloc[0]), "prev_close": pc}
    else:
        # R3-15 修复 (2026-09-14, 三轮审计 S2): 09:35 截止守卫原只在**进程起点**
        # 校验一次 —— 重活后候选域重读(5400 码 1d 全史 + 逐候选 detail)可把实际
        # 读价时刻拖过 09:35, 原实现仍照常落盘并自称「09:31 live」(实证 09-11
        # 产物 11:29 落盘、价格=11:29 价, 该票 09:31 仅 +3.62% 本不该 fire)。
        # 在**读价时刻**以新鲜钟复核, 超窗诚实 skip, 不产伪 09:31 信号。
        read_at = _project_as_cn((now_fn or tz_utils.now_cn)()).replace(tzinfo=None)
        if read_at.time() > _NO_NEW_AFTER:
            return _skip(f"读价时刻超出买入窗口 09:35 (现 {read_at:%H:%M}), 放弃 09:31 锚点")
        for i in range(0, len(codes), _TICK_BATCH):
            ticks = xtdata.get_full_tick(codes[i : i + _TICK_BATCH]) or {}
            for sym, tk in ticks.items():
                if not isinstance(tk, dict):
                    continue
                last = float(tk.get("lastPrice") or 0.0)
                lc = float(tk.get("lastClose") or 0.0)
                # NaN 守卫: NaN <= 0 为 False 会溜过比较, 须显式 isfinite
                # (防 Decimal('nan') 在 _limit_price 量化时抛 InvalidOperation)
                if not (math.isfinite(last) and math.isfinite(lc)) or last <= 0 or lc <= 0:
                    continue
                prices[sym] = {"price": last, "prev_close": lc, "tick": tk}

    signals: list[dict[str, Any]] = []
    counts = {
        "below_pct_min": 0,
        "limit_sealed": 0,
        "banned_name": 0,
        "new_listing": 0,
        "no_quote": 0,
    }
    for sym in codes:
        info = candidates[sym]
        name = info["name"]
        if is_banned_name(sym, xtdata):
            counts["banned_name"] += 1
            continue
        if is_new_listing(sym, today, xtdata):
            counts["new_listing"] += 1
            continue
        q = prices.get(sym)
        if q is None:
            counts["no_quote"] += 1
            continue
        # 触发谓词唯一权威 (S3 方向 A): 与 mc 系列池快照同口径, 平行实现已删
        verdict = momentum_fired(
            price=q["price"],
            prev_close=q["prev_close"],
            pct_min=cfg.d15_pct_min,
            code=sym,
            name=name,
            tick=q.get("tick"),
        )
        if not verdict.fired:
            counts[verdict.reason] += 1
            continue
        in_pool = sym.split(".")[0] in primary
        cap = cfg.d15_pool_cap_pct if in_pool else cfg.d15_chaser_cap_pct
        signals.append(
            {
                "code": sym,
                "name": name,
                "pct": round(verdict.pct, 2),
                "price": q["price"],
                "prev_close": q["prev_close"],
                "source": "primary_pool" if in_pool else "prev_limit_family",
                "grade": info.get("grade", ""),
                "position_cap": f"{cap:g}%",
                "fire_time": "09:31 动能确认 (dry-run, signal_only)",
                "theme_hint": str(info.get("reason", ""))[:60],
            }
        )

    out_dir = cfg.data_dir / "signals"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = {
        "date": today.isoformat(),
        "mode": "replay_0931" if replay else "live",
        "candidates_n": len(candidates),
        "signals": signals,
        "excluded": counts,
        # R3-15: 实际读价/落盘时刻锚点 —— 消费方与复盘可据此识别「自称 09:31 但
        # 实为盘中读价」的伪信号 (原产物 fire_time 是常量字面量, 无任何时刻留痕)。
        "read_at": read_at.isoformat(timespec="seconds") if read_at else None,
        "note": "",
    }
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.signals_schema import save_signals
    from my_trader_pkg.intel.source_registry import batch_key_fields

    save_signals(out_dir / f"d15_{stamp}.json", out)
    # replay 轮不覆写运营心跳/批键（20261003 审计 F-13）—— heartbeat/d15.json
    # 是单键运营观测面 (watchdog/批对账), --date 旧日 replay 覆写会把「最新
    # d15 状态」变成历史日; 信号文件按日分名不冲突, 照落。live 轮照常写。
    # 20261004 24h 审计: 守卫补日期判据（对齐 decision.py F-13 形态）——
    # 旧守卫只看 --replay-0931 标志, `--date 旧日` 不带 replay 仍会覆写心跳。
    # 从权威模块动态读取时钟，避免本模块懒加载时恰逢测试/编排器临时替换
    # ``tz_utils.now_cn`` 而把旧函数对象永久绑定，导致后续 live 轮误判为历史日。
    if not replay and today == business_day(now=tz_utils.now_cn()):
        write_heartbeat(
            "d15",
            data_dir=cfg.data_dir,
            date=today,
            mode=out["mode"],
            signals=len(signals),
            candidates_n=len(candidates),
            # auction 五段链的批级写点 = 链尾主写（dependson-nonrunbatch 报告 T3）：
            # 链槽 = auction（S2「竞价池自己的 rank/intel 入口」，SPEC §2:53 写权列）。
            # **不含 _skip 分支**（skip ≠ 链完成，不落批键）。
            **batch_key_fields("auction_pipeline", cfg.data_dir, today=today),
        )
    logger.info("D1.5 dry-run: %d 信号 / 候选 %d (剔除 %s)", len(signals), len(candidates), counts)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel D1.5 09:31 动能确认买入层")
    parser.add_argument("--date", default="", help="YYYYMMDD")
    parser.add_argument("--replay-0931", action="store_true", help="用本地 1m 回放 09:31 时点")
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
            today = (
                _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
                if args.date
                else business_day()
            )
            out = decide_d15(cfg, today=today, replay=args.replay_0931)
        except Exception:
            # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件
            import traceback

            err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
            try:
                err_dir.mkdir(parents=True, exist_ok=True)
                with (err_dir / "d15_error.log").open("a", encoding="utf-8") as f:
                    f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                    f.write(traceback.format_exc())
            except OSError:
                logger.error("D1.5 崩溃日志写入失败", exc_info=True)
            return 1
        logger.info(
            "D1.5 dry-run 完成: %d 信号 (%s)", len(out.get("signals", [])), out.get("note", "")
        )
        return 0


# 公共别名 (2026-08-22): 涨跌停价/分档判定是跨模块复用的权威口径
# (intel.momentum_confirm 的系列池快照按它判「未封板」), 对外用公共名。
limit_price = _limit_price
limit_down_price = _limit_down_price
limit_pct_for = _limit_pct_for

__all__ = [
    "FireVerdict",
    "decide_d15",
    "limit_down_price",
    "limit_pct_for",
    "limit_price",
    "main",
    "momentum_fired",
]


if __name__ == "__main__":
    import sys as _sys

    _sys.exit(main())
