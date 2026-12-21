"""竞价后规则过滤 — 中级池生成 (9:25 撮合后触发, 9:27 前落盘; 用户裁决 2026-08-20).

两代并存裁决 (2026-09-13, 架构收敛 SPEC 20260913 C-01): 老漏斗链与五泳道
(lt/mt/ms/st/bc) **并行不替代** —— 本链维持运营 (当前唯一活跃池成员册);
转替代的量化门槛 = 连续 4 周新泳道各层成员册非空且老链对应层停止消费
(满足后须再行裁决, 不自动退役)。档案:
docs/architecture_decisions/archive/20260913-pool-two-gen-coexistence.md。

管线 (完全替代 07:30 DSH 中级池, 高级池见 high_pool.py 七角色极简快审):

1. 竞价有成交的全部 A 股按开盘涨幅 (open/lastClose-1) 排名, 取前 200 候选
   (2026-08-21 用户裁决: 100 → 200);
2. 消息面匹配窗口 = 昨日收盘后 → 今日开盘前:
   - 公告/新闻: documents.symbols 索引命中 (publish_date ∈ {昨日, 今日});
   - 美股映射: 初级池内 reason_summary 带「海外映射」的活跃条目 (overnight
     批已消费 us_watch 昨夜异动映射入池, 此处直接复用, 零重算);
3. 中级池 = (初级池全量, 豁免开盘涨幅排名约束 2026-08-21 R1) ∪
   (竞价前200 ∩ 消息面命中): 初级池标的已过信息源洗礼, 无条件保留
   (不查窗口公告/新闻, 不查开盘排名); 非初级池标的须消息面命中
   (R3 口径: 利好方向且非噪音) 否则剔除;
4. 硬排除: 可投性统一闸 (tradability.check_entry, 股票池建设 SPEC 20260824
   §7.2): 黑名单/合规限制名单/可投域快照 (ST/退市/新股时长/停牌/流动性) ——
   2026-08-24 起 ST 类与含「退」字标的、新股首日判定迁移至
   my_trader_pkg/intel/tradability.py 权威单实现 (禁双实现), 排除对候选域
   与初级池豁免通道一律生效;
5. 落盘 data/intel/mid_pool/mid_pool_YYYYMMDD.json (mode=auction_rule)
   + 心跳 heartbeat/auction_rank.json + 准入留痕 pool_admission_log.

dry-run: 规则层只读行情与本地库, 不产生任何订单. 用法:
python -m my_trader_pkg.intel.auction_rank [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import re
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.common import tz_utils
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import tick_beijing_day
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.auction_rank")

_RANK_CANDIDATES = 200  # 涨幅榜候选域 (2026-08-21 用户裁决: 100 → 200)
# 初级池标的豁免开盘涨幅排名约束 (2026-08-21 R1 裁决): 不再按排名剔除
# 初级池标的 —— 主题股开盘排名天然失真 (收盘 Top200 中 81.5% 开盘涨幅
# <=2% 实证), 初级池活跃条目无条件进候选 (ST/退/新股硬排除不变)。
_TICK_BATCH = 500
_SETTLE_AT = _dt.time(9, 25, 3)  # 9:25 撮合结算时刻 (+3s 行情同步余量)
_SETTLE_WAIT_MAX = 30.0  # 等待上限 (防挂死)
# 交易日内陈旧 tick 的有界重验 (BC-N06b)：只在撮合窗口内重探，越窗不再追写竞价结论
_STALE_REPROBE_TRIES = 3
_STALE_REPROBE_GAP_SEC = 5.0
_STALE_REPROBE_UNTIL = _dt.time(9, 26, 30)
_GAIN_WINDOW_DAYS = 14  # 中期涨幅观察窗 (交易日)
# 过热阈值 (2026-08-21 标定, 过去 5 交易日 70 只高开[2%,20%]样本):
# gain_14d 分桶盘中均收益: 0-10% +1.16% (胜率 62%) / 10-20% +0.06% /
# 20-30% +0.25% (胜率 47%) / 30-40% -3.17% (胜率 38%) / 40-60% -3.92%
# (胜率 14%) —— 均值拐点在 30%; 阈值扫描 t=30% 上方 n=16 盘中 -3.36%
# 胜率 25% vs 下方 +0.26%, 分离最清晰。取 30% (非 20%: 20-30% 桶单独
# 均值仍非负, 硬降档会误伤边际正样本)。样本仅 5 日且碰美股科技逆风周
# (效应被放大), 待 20+ 交易日积累后 P2 复核重标。
_OVERHEAT_GAIN_14D = 0.30

# 消息面命中口径 (2026-08-21 R3 裁决): 只认利好方向且非噪音的条目。
# 8 月下旬半年报季实证: 窗口内公告大半是「半年度报告/董事会决议/章程修订」
# 类噪音, 靠「股票交易异常波动公告」入池的票当日平均回落; 真正催化
# (如「破伤风疫苗获注册证书」) 价值被噪音稀释。
# 实现口径: direction=利好 且 event_kind != '噪音' 且标题非噪音 (rules.is_noise,
# 与 L0 落库同口径 + 局部补充模式) —— 不做 event_kind 白名单: LLM 分类
# event_kind 为自由文本 (≤6字), 白名单会把「重大合同」类自由分类利好与
# news 通道「快讯」类一并误杀 (审计 2026-08-21 纠正, 口径文档见 workflow.md R3)。
# 补充模式: 「股票交易异常波动公告」裸标题 (L0 只挡带「无应披露/不存在」
# 后缀的形态), R3 实证此类公告入池的票当日平均回落。
_NOISE_TITLE_EXTRA = re.compile(r"股票交易异常波动")


def is_noise_doc(kind: str, title: str) -> bool:
    """窗口文档噪音判定 (E1/E2 共用单一权威, 禁各通道复制口径).

    三层: event_kind='噪音' (落库口径) 或标题命中 rules.is_noise (L0 同口径)
    或「异常波动公告」补充模式 (_NOISE_TITLE_EXTRA, L0 只挡带后缀形态).
    """
    from my_trader_pkg.intel.rules import is_noise

    title_s = str(title or "")
    return (
        str(kind or "") == "噪音" or is_noise(title_s) or bool(_NOISE_TITLE_EXTRA.search(title_s))
    )


def _wait_auction_settle(now_fn: Any = None) -> None:
    """北京 9:20-9:25 触发时等到撮合结算后 (防读到虚拟撮合价); 其他时段不阻塞.

    BC-03 (股票池全链路审计 2026-11-24): 默认时钟原为宿主本地裸 ``datetime.now``,
    宿主时区美东时北京 09:20 被读成前一日 20:20, 等待分支永不触发。现默认
    ``tz_utils.now_cn`` (唯一北京时钟), 注入值经 ``as_cn`` 归一后按北京墙钟判定。
    """
    import time

    # 调用时经模块属性取钟 (不在导入期绑定函数对象), patch tz_utils.now_cn 生效。
    now_fn = now_fn or tz_utils.now_cn
    deadline_cap = _SETTLE_WAIT_MAX
    waited = 0.0
    while True:
        now = _project_as_cn(now_fn())
        t = now.time()
        if not (_dt.time(9, 20) <= t < _SETTLE_AT):
            return
        gap = (
            _dt.datetime.combine(now.date(), _SETTLE_AT, tzinfo=now.tzinfo) - now
        ).total_seconds()
        if gap <= 0 or waited >= deadline_cap:
            return
        time.sleep(min(gap, 1.0))
        waited += 1.0


def _tick_fresh(xtdata: Any, today: _dt.date, probe_sym: str = "000001.SZ") -> bool:
    """**数据陈旧**探针 (职责收窄, 假日判定不在这里).

    优先按 SDK 的 UTC 毫秒时间戳判断北京时间业务日。行情未推进时拒绝产出。
    2026-10-06 普查 #4 形态 B 收口: 本函数修前被当「节假日守卫」用 (以行情可得性
    反推假日); 假日判定已改由调用点的**日历闸** ``trading_day_gate.intraday_skip_reason``
    (权威 ``trading_session.is_trading_day``) 表达, 本探针保留并收窄为
    「交易日内数据陈旧」。两者**并存不替换**: 去掉本探针, 「假日不推 tick」与
    「交易日上游没推 tick」就不可分。
    """
    try:
        tick = (xtdata.get_full_tick([probe_sym]) or {}).get(probe_sym)
        if not isinstance(tick, dict):
            return False
        # 判定口径收敛到 tz_utils.tick_beijing_day（epoch 毫秒 + CN_TZ 优先；
        # SDK 的 timetag 文本按宿主时区生成，海外主机可比北京时间早一天）。
        return tick_beijing_day(tick) == today
    except Exception as e:
        logger.warning("探针行情读取或时间解析异常，按陈旧行情处理: %r", e)
        return False


def _tick_read_date(xtdata: Any, probe_sym: str = "000001.SZ") -> str:
    """探针 tick 的行情日期 (YYYYMMDD)；读不到返回空串。仅作失败终态的取证字段。"""
    read_date = ""
    tick: Any = None
    try:
        tick = (xtdata.get_full_tick([probe_sym]) or {}).get(probe_sym)
    except Exception as e:
        logger.warning("探针 tick 读取日期失败: %r", e)
    if isinstance(tick, dict):
        read_date = str(tick.get("timetag") or "")[:8]
    return read_date


def fetch_open_rank(
    xtdata: Any = None,
    *,
    sector: str = "沪深A股",
    batch: int = _TICK_BATCH,
) -> list[dict[str, Any]]:
    """竞价有成交标的按开盘涨幅降序排名 (2026-08-20 本机实证全市场 0.3s).

    返回 [{code, pct, open, prev_close, volume, amount}], pct 单位 %.
    竞价无成交/无开盘价/无昨收的标的不参与排名 (无法定价).
    """
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    codes = list(xtdata.get_stock_list_in_sector(sector))
    rows: list[dict[str, Any]] = []
    for i in range(0, len(codes), batch):
        ticks = xtdata.get_full_tick(codes[i : i + batch])
        for sym, tk in (ticks or {}).items():
            if not isinstance(tk, dict):
                continue
            vol = float(tk.get("volume") or 0.0)
            op = float(tk.get("open") or 0.0)
            lc = float(tk.get("lastClose") or 0.0)
            if vol <= 0 or op <= 0 or lc <= 0:
                continue
            rows.append(
                {
                    "code": sym,
                    "pct": (op / lc - 1.0) * 100.0,
                    "open": op,
                    "prev_close": lc,
                    "volume": vol,
                    "amount": float(tk.get("amount") or 0.0),
                }
            )
    rows.sort(key=lambda r: -r["pct"])
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    return rows


def _window_docs(
    db_path: Any, dates: tuple[str, str], *, before: str | None = None
) -> dict[str, list[dict[str, str]]]:
    """窗口内公告/新闻按标的代码建索引: {code: [{source,title,publish_date}]}.

    只收 direction=利好 且非噪音的条目 (2026-08-21 R3: 噪音/利空/中性
    不算消息面命中; 半年报季防污染)。噪音判定 = event_kind='噪音' (落库
    口径) 或标题命中 rules.is_noise (L0 同口径) 或「异常波动公告」补充
    模式 (L0 只挡带「无应披露/不存在」后缀的形态)。

    ``before`` 给定时追加 PIT 上界 ``published_at <= before`` (ISO 字典序):
    回测/校准在**盘后重放**, 若不加时刻上界会把 T 日 09:25 决策点之后发布的
    文档当命中 (前视, R3-09); 实盘 09:25 运行时时钟天然截断, 可不传。
    空 ``published_at`` (仅 publish_date 兜底) 视为未知时刻, 保守保留。
    """
    from my_trader_pkg.intel.store import read_only_rows

    sql = (
        "select source, title, publish_date, symbols, event_kind from documents "
        "where publish_date in (?, ?) and source in ('announcement', 'news') "
        "and direction='利好'"
    )
    params: list[str] = list(dates)
    if before:
        sql += " and (published_at = '' or published_at <= ?)"
        params.append(before)
    out: dict[str, list[dict[str, str]]] = {}
    rows = read_only_rows(db_path, sql, tuple(params))
    for source, title, pdate, symbols_json, kind in rows:
        title_s = str(title or "")
        if is_noise_doc(str(kind or ""), title_s):
            continue
        try:
            syms = json.loads(symbols_json or "[]")
        except (TypeError, ValueError) as e:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 脏行跳过但留痕。
            logger.debug("documents 行 symbols_json 解析失败, 跳过: %r", e)
            continue
        for code in syms:
            code = str(code)
            bucket = out.setdefault(code, [])
            if len(bucket) < 8:  # 单标的证据截断, 防产物膨胀
                bucket.append(
                    {
                        "source": str(source),
                        "title": str(title)[:80],
                        "publish_date": str(pdate),
                    }
                )
    return out


def _us_map_codes(db_path: Any) -> set[str]:
    """昨夜美股映射已入池的活跃标的 (overnight 批消费 us_watch 的产物)."""
    from my_trader_pkg.intel.store import read_only_rows

    return {
        str(r[0])
        for r in read_only_rows(
            db_path,
            "select distinct code from pool_entries "
            "where exited_at is null and reason_summary like '%海外映射%'",
        )
    }


_PRIMARY_SNAPSHOT_FIELDS = (
    "code",
    "name",
    "theme_id",
    "pool_tag",
    "relevance",
    "event_grade",
    "composite",
    "magnitude",
    "reason_summary",
    "source_count",
    "freshness",
    "entered_at",
    "last_renewed_at",
)


def export_primary_pool_snapshot(cfg: IntelConfig, today: _dt.date) -> Path:
    """信息采集初级池当日只读投影 JSON (用户裁决 2026-08-26).

    本文件是 **intel 主链投影** (落盘 ``data/intel/primary_pool/``):
    权威仍是 ``intel.sqlite pool_entries``; 本文件仅为检索/回放便利的
    链尾导出 (与 mid_pool 同时刻生成), **禁止任何代码反读该文件当数据源**。
    债-05 消歧: 与 ebb 自产 ``ebb/ebb_primary_pool_*.json``、mc
    ``momentum_confirm/pools/primary_*.json`` 是三份同名产物, 本文件名保留
    (主链投影), 读代码按目录区分, 禁跨链读。
    """
    from my_trader_pkg.intel.store import read_only_rows

    rows = [
        dict(zip(_PRIMARY_SNAPSHOT_FIELDS, r, strict=True))
        for r in read_only_rows(
            cfg.db_path,
            "select code,name,theme_id,pool_tag,relevance,event_grade,composite,"
            "magnitude,reason_summary,source_count,freshness,entered_at,last_renewed_at "
            "from pool_entries where exited_at is null",
        )
    ]
    # 等级值域 S/A/B/C, 字典序会排出 S,C,B,A —— 须显式序 S>A>B>C, 未知排尾。
    _grade_order = {"S": 0, "A": 1, "B": 2, "C": 3}
    rows.sort(
        key=lambda r: (
            _grade_order.get(str(r["event_grade"] or ""), 4),
            -float(r["composite"] or 0.0),
        )
    )
    by_grade: dict[str, int] = {}
    for r in rows:
        g = str(r["event_grade"] or "?")
        by_grade[g] = by_grade.get(g, 0) + 1
    payload = {
        "date": today.isoformat(),
        "as_of": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(timespec="seconds"),
        "source": "intel.sqlite/pool_entries (权威; 本文件为只读投影)",
        "active_n": len(rows),
        "by_grade": by_grade,
        "entries": rows,
    }
    out_dir = cfg.data_dir / "primary_pool"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"intel_primary_pool_{today.strftime('%Y%m%d')}.json"
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(path, payload)
    logger.info("初级池只读投影落盘: %s (active=%d, by_grade=%s)", path, len(rows), by_grade)
    return path


def _primary_pool(db_path: Any) -> dict[str, dict[str, Any]]:
    """初级池活跃条目: {code: {grade, composite, name, reason_summary, relevance}}.

    HHP-02（20261203 主链审计）：初级池对该标的的**事件结论**必须随中级池条目
    下传，否则高级池 A1 纯度快审只能看到当日窗口公告，会把初级池 A/B 级成员按
    「无公告/仅回购」误杀（12-02 实测 10/30 个初级池成员被拒、0 准入）。
    """
    from my_trader_pkg.intel.store import read_only_rows

    out: dict[str, dict[str, Any]] = {}
    for code, name, grade, comp, reason, relevance in read_only_rows(
        db_path,
        "select code, name, event_grade, composite, reason_summary, relevance "
        "from pool_entries where exited_at is null",
    ):
        code = str(code)
        prev = out.get(code)
        if prev is None or float(comp or 0) > float(prev["composite"] or 0):
            out[code] = {
                "grade": str(grade),
                "composite": float(comp or 0),
                "name": str(name or ""),
                "reason_summary": str(reason or ""),
                "relevance": str(relevance or ""),
            }
    return out


def _code_plain(code: str) -> str:
    return code.split(".")[0]


def _primary_event_text(pool_info: dict[str, Any] | None) -> str:
    """HHP-02：初级池事件结论 → 高级池 A1 证据包文本。

    高级池 A1 纯度快审只能看到当日窗口公告；初级池对同一标的事件结论（如并购/海外
    映射/回购）若不下传，会被 A1 按「无公告」误杀（12-02 实证 10/30 初级池成员被拒）。
    """
    if not pool_info:
        return ""
    reason = str(pool_info.get("reason_summary") or "").strip()
    if not reason:
        return ""
    relevance = str(pool_info.get("relevance") or "").strip()
    return f"{reason}（relevance={relevance}）" if relevance else reason


def fetch_gain_window(
    codes: list[str],
    today: _dt.date,
    xtdata: Any = None,
    *,
    days: int = _GAIN_WINDOW_DAYS,
) -> dict[str, float | None]:
    """近 N 交易日累计涨幅 (close[-1]/close[-N-1]-1, 截至昨日收盘).

    2026-08-21 用户裁决补盲: 极简快审无 K 线上下文, 高位标的利好
    兑现风险不可见 (赛意信息 14 日 +24% 高开兑现收跌)。批量单次
    get_market_data_ex (本地库为主), 缺数据记 None 不阻断。
    """
    if not codes:
        return {}
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    start = (today - _dt.timedelta(days=days * 2 + 10)).strftime("%Y%m%d")
    end = (today - _dt.timedelta(days=1)).strftime("%Y%m%d")
    out: dict[str, float | None] = {c: None for c in codes}
    try:
        # 累计涨幅口径: 填充柱把停牌/缺口日填成平价假 bar (close=前收), 窗内停牌
        # 被算成 0% 收益且 base/last 取到合成尾 ⇒ 显式关填充。
        data = xtdata.get_market_data_ex(
            [], list(codes), period="1d", start_time=start, end_time=end, fill_data=False
        )
    except Exception:
        return out
    for code in codes:
        df = (data or {}).get(code)
        if df is None or len(df) < days + 1:
            continue
        closes = df["close"].tolist()
        base = float(closes[-(days + 1)])
        last = float(closes[-1])
        # R2-B5 (B5a-F5): fill/除权缺口的 NaN 尾值直通 → context 增幅 nan →
        # atomic_write_json(allow_nan=False) 抛 ValueError 炸整链 (中级池缺位
        # → 下游全空); nan 增幅按缺数据跳过
        import math as _math

        if not (_math.isfinite(base) and _math.isfinite(last)) or base <= 0:
            continue
        out[code] = last / base - 1.0
    return out


def us_overnight_context(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    db_path: Any = None,
    watch_path: Any = None,
) -> dict[str, Any]:
    """隔夜美股双向映射上下文 (利空证伪 2026-08-21 补盲 + 利好顺风 R8).

    08-20 实证: 美股科技连跌两夜 (AMD -3.71%/博通 -4.61%/西部数据
    -6.8%) 已以 direction=利空 落 documents, 但竞价管线只消费正向
    映射 → 科技候选高位利好照发。本函数从利空海外映射文档反推
    down_themes (us_watch 名单×文档内涨跌幅), 供候选题材逆风标记。

    08-21 R8 实证: 主线 mRNA 疫苗链由 Moderna +170% (8/19) 隔夜引爆,
    8/20 A股 mRNA 链集体 20cm 涨停 —— 暴涨方向映射是盲区 (此前只做
    利空证伪)。同口径新增 up_themes (利好文档×涨跌幅≥阈值), 供候选
    题材顺风标记。
    """
    db = db_path or cfg.db_path
    wp = watch_path or (cfg.data_dir / "knowledge" / "us_watch.json")
    ctx: dict[str, Any] = {
        "us_overnight_negative": False,
        "down_themes": [],
        "down_names": [],
        "us_overnight_positive": False,
        "up_themes": [],
        "up_names": [],
    }
    try:
        watch = json.loads(Path(wp).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ctx
    threshold = float(watch.get("threshold_pct") or 3.0)
    from my_trader_pkg.intel.store import read_only_rows

    since = (today - _dt.timedelta(days=1)).isoformat()
    rows = read_only_rows(
        db,
        "select content, direction from documents where event_kind='海外映射' "
        "and publish_date >= ?",
        (since,),
    )
    neg_blob = "\n".join(str(r[0] or "") for r in rows if r[1] == "利空")
    pos_blob = "\n".join(str(r[0] or "") for r in rows if r[1] == "利好")
    down_themes: set[str] = set()
    down_names: list[str] = []
    up_themes: list[str] = []
    up_names: list[str] = []
    for w in watch.get("watchlist", []):
        name = str(w.get("name") or "").strip()
        if not name:
            continue
        themes = [str(t) for t in w.get("themes", [])]
        if name in neg_blob:
            m = re.search(re.escape(name) + r"\s*([-+]?\d+(?:\.\d+)?)%", neg_blob)
            if m and float(m.group(1)) <= -threshold:
                down_themes.update(themes)
                down_names.append(f"{name} {float(m.group(1)):+.2f}%")
        if name in pos_blob:
            m = re.search(re.escape(name) + r"\s*([-+]?\d+(?:\.\d+)?)%", pos_blob)
            if m and float(m.group(1)) >= threshold:
                for t in themes:
                    if t not in up_themes:
                        up_themes.append(t)
                up_names.append(f"{name} {float(m.group(1)):+.2f}%")
    if down_themes:
        ctx["us_overnight_negative"] = True
        ctx["down_themes"] = sorted(down_themes)
        ctx["down_names"] = down_names[:6]
    if up_themes:
        ctx["us_overnight_positive"] = True
        ctx["up_themes"] = up_themes
        ctx["up_names"] = up_names[:6]
    return ctx


def attach_context(
    entries: list[dict[str, Any]],
    today: _dt.date,
    *,
    xtdata: Any = None,
    cfg: IntelConfig | None = None,
    us_ctx: dict[str, Any] | None = None,
    themes_of: Any = None,
) -> None:
    """入池条目挂 context 信号 (中期涨幅/隔夜美股逆风/题材逆风/题材顺风 R8).

    - gain_14d: 近 14 交易日累计涨幅 (截至昨收), 缺数据 None;
    - overheat_14d: gain_14d > 阈值 (高位利好兑现风险);
    - us_overnight_negative: 隔夜美股关注名单破位下跌 (市场级);
    - theme_headwind: 标的题材 ∩ 隔夜下跌题材非空 (逆风标记);
    - theme_tailwind: 标的题材 ∩ 隔夜暴涨题材非空 (顺风标记, R8)。
    themes_of: code → theme_id 列表回调 (chain_map 反查, 可注入)。
    """
    codes = [e["code"] for e in entries]
    gains = fetch_gain_window(codes, today, xtdata)
    ctx_us = us_ctx or (us_overnight_context(cfg, today) if cfg is not None else {})
    down_themes = set(ctx_us.get("down_themes") or [])
    up_themes = set(ctx_us.get("up_themes") or [])
    for e in entries:
        g = gains.get(e["code"])
        my_themes = set(themes_of(e["code"])) if themes_of else set()
        e["context"] = {
            "gain_14d": round(g, 4) if g is not None else None,
            "overheat_14d": bool(g is not None and g > _OVERHEAT_GAIN_14D),
            "us_overnight_negative": bool(ctx_us.get("us_overnight_negative")),
            "us_down_names": ctx_us.get("down_names", []),
            "theme_headwind": bool(my_themes & down_themes),
            # R8 (2026-08-21): 隔夜美股同题材暴涨 → 题材顺风标记 (mRNA
            # 链实证: Moderna +170% 隔夜引爆 A股 集体 20cm 涨停)
            "us_overnight_positive": bool(ctx_us.get("us_overnight_positive")),
            "us_up_names": ctx_us.get("up_names", []),
            "theme_tailwind": bool(my_themes & up_themes),
        }


def build_mid_pool(
    cfg: IntelConfig,
    ranked: list[dict[str, Any]],
    today: _dt.date,
    *,
    db_path: Any = None,
    gate_fn: Any = None,
    store: Any = None,
) -> dict[str, Any]:
    """规则过滤: 竞价前200 候选 + 初级池全量 → 可投性闸 → 中级池.

    中级池 = (初级池全量) ∪ (竞价前200 ∩ 消息面命中)。
    初级池标的已过消息面洗礼 (信息源生成), **豁免开盘涨幅排名约束**
    (2026-08-21 R1 裁决: 收盘 Top200 中 81.5% 开盘涨幅<=2%, 主题股开盘
    排名天然失真 —— 近岸蛋白 开盘 -2.11% 排名 3000+ 收盘 +20% 实证);
    非初级池标的须窗口内公告/新闻/美股映射命中 (R3 口径: 利好方向且
    非噪音), 无消息面剔除。可投性统一闸 (tradability.check_entry) 对
    候选域与初级池豁免通道一律生效 (股票池建设 SPEC 20260824 §7.2),
    淘汰全部落 pool_admission_log 留痕 (SPEC §9.1)。
    """
    db = db_path or cfg.db_path
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.tradability import check_entry

    own_store = store is None
    st = store or IntelStore(db)
    try:
        if gate_fn is None:
            gate_fn = lambda c: check_entry(cfg, _code_plain(c), today, store=st)
        # 消息面窗口起点 = 上一交易日 (B5 审计 + 债-09 收敛): 自然日 -1 在周一
        # 取到周日, 上周五 15:00 后的公告/新闻全部落窗外被 no_intel 剔除;
        # 现经 previous_trading_day 交易日历回退 (含法定节假日)
        yesterday_d = previous_trading_day(today)
        yesterday = yesterday_d.isoformat()
        # F-08 (20261003 审计, R3-09 生产侧残留): _window_docs 显式传 before=
        # 当日 09:25 (E1 通道 p3a_backtest 同形态)。实盘 09:25 运行时时钟
        # 天然截断、行为不变; 盘后/跨日重跑时排除 09:25 之后发布的文档,
        # 使消息面命中集与下方 payload 自称的证据窗 until 09:25 一致
        # (修复前: 10:30/14:00 文档可入命中而 payload 声明 until 09:25, 前视)。
        docs_idx = _window_docs(
            db, (yesterday, today.isoformat()), before=f"{today.isoformat()}T09:25:00"
        )
        us_codes = _us_map_codes(db)
        primary = _primary_pool(db)

        entries: list[dict[str, Any]] = []
        added: set[str] = set()
        excluded_counts: dict[str, int] = {"no_intel": 0, "primary_no_quote": 0}
        admission_rows: list[tuple[str, str, str, str, str, str]] = []
        biz_date = today.isoformat()

        def _reject(code: str, reason: str) -> None:
            excluded_counts[reason] = excluded_counts.get(reason, 0) + 1
            admission_rows.append((biz_date, "mid", _code_plain(code), "rejected", reason, "{}"))

        def _append_entry(r: dict[str, Any], pool_info: dict[str, Any] | None) -> None:
            """组条目并入池 (证据面: 窗口公告/新闻/美股映射)."""
            code = _code_plain(r["code"])
            hits = docs_idx.get(code, [])
            announcements = [d for d in hits if d["source"] == "announcement"]
            news = [d for d in hits if d["source"] == "news"]
            us_hit = code in us_codes
            # 初级池命中 → 无条件保留 (已过消息面洗礼, 不查窗口公告/新闻);
            # 非初级池 → 须窗口内消息面命中, 否则剔除 (2026-08-21 用户裁决)
            if pool_info is None and not announcements and not news and not us_hit:
                _reject(code, "no_intel")
                return
            entries.append(
                {
                    "code": r["code"],
                    "name": (pool_info or {}).get("name", ""),
                    "rank": r["rank"],
                    "pct": round(r["pct"], 2),
                    "open": r["open"],
                    "prev_close": r["prev_close"],
                    "in_primary_pool": pool_info is not None,
                    "primary_grade": (pool_info or {}).get("grade"),
                    "primary_composite": (pool_info or {}).get("composite"),
                    # HHP-02: 初级池事件结论随条目下传（高级池 A1 纯度快审的必备证据）
                    "primary_event": _primary_event_text(pool_info),
                    "evidence": {
                        "announcements": announcements,
                        "news": news[:5],
                        "us_map": us_hit,
                    },
                }
            )
            added.add(code)
            admission_rows.append((biz_date, "mid", code, "admitted", "", "{}"))

        candidates = ranked[:_RANK_CANDIDATES]
        for r in candidates:
            verdict = gate_fn(r["code"])
            if verdict.banned:
                _reject(r["code"], (verdict.reasons or ("banned",))[0])
                continue
            _append_entry(r, primary.get(_code_plain(r["code"])))
        # R1: 初级池标的豁免开盘涨幅排名 —— 排在候选域之外的初级池活跃条目
        # 也无条件入池 (可投性闸不变), 防主题股因低开/平开被候选域丢弃。
        rank_by_plain = {_code_plain(r["code"]): r for r in ranked}
        for code_plain, pool_info in primary.items():
            if code_plain in added:
                continue
            row = rank_by_plain.get(code_plain)
            if row is None:
                _reject(code_plain, "primary_no_quote")
                continue
            verdict = gate_fn(row["code"])
            if verdict.banned:
                _reject(code_plain, (verdict.reasons or ("banned",))[0])
                continue
            _append_entry(row, pool_info)
        st.log_admissions(admission_rows)
        from my_trader_pkg.intel.decision_meta import decision_meta

        return {
            "date": today.isoformat(),
            "mode": "auction_rule",
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": decision_meta(engine="rules", llm_enabled=False),
            "window": {"since": f"{yesterday} 15:00", "until": f"{today.isoformat()} 09:25"},
            "rank_total": len(ranked),
            "candidates_n": len(candidates),
            "entries": entries,
            "excluded": excluded_counts,
        }
    finally:
        if own_store:
            st.close()


def run_auction_rank(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    now_fn: Any = None,
    sleep_fn: Any = None,
) -> dict[str, Any]:
    """端到端: 等结算 → 拉排名 → 规则过滤 → 落盘 + 心跳. 返回 mid_pool dict.

    **两道独立守卫, 并存不替换** (2026-10-06 普查 #4 形态 B):
    ① 日历闸 ``intraday_skip_reason`` (权威 ``trading_session.is_trading_day``) =
       假日判定 (非交易日不存在「当日竞价截面」);
    ② ``_tick_fresh`` 陈旧探针 = 交易日内**行情未推进** (上游延迟/断流)。
    """
    if xtdata is None:
        from xtquant import xtdata as _xt

        xtdata = _xt
    import time as _time_mod

    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason

    # 日历闸 (2026-10-06 普查 #4 形态 B, 与下面的陈旧探针**并存不替换**):
    # `_tick_fresh` 修前自述是「节假日守卫」(见其 docstring) —— 等于**用行情可得性
    # 替代日历判定**。假日判定改由日历权威表达 (intraday_skip_reason →
    # trading_session.is_trading_day, 与 trading_day_gate 同源, 无第二套日历);
    # `_tick_fresh` **保留**为「数据陈旧」探针。两者职责不同, 混用必让其一失效:
    # 陈旧探针无法表达「今天是假日」(只反映行情有没有推进), 日历无法表达「交易日
    # 上游行情源没推 tick」(那种情况下只有探针能兜住)。
    # 闸置于**结算等待之前**: 非交易日不空等 09:25、不建目录、不写任何产物。
    _td_reason = intraday_skip_reason(today)
    if _td_reason:
        out_dir = cfg.data_dir / "mid_pool"
        out_dir.mkdir(parents=True, exist_ok=True)
        skip: dict[str, Any] = {
            "date": today.isoformat(),
            "reason": "non_trading_day",
            "detail": _td_reason,
        }
        atomic_write_json(out_dir / f"skip_{today.strftime('%Y%m%d')}.json", skip)
        logger.warning("非交易日, 中级池跳过 (skipped=non_trading_day): %s", _td_reason)
        # 与陈旧探针 skip 路径同款写心跳 —— 假日「跑过并判定不适用」不得被 watchdog
        # 读成「当日未运行」(法定假常落工作日)。
        write_heartbeat(
            "auction_rank",
            data_dir=cfg.data_dir,
            date=today,
            ok=True,
            note="non_trading_day",
        )
        return {"date": today.isoformat(), "mode": "auction_rule", "entries": [], "note": "skipped"}

    t0 = _time_mod.perf_counter()
    _wait_auction_settle(now_fn)
    out_dir = cfg.data_dir / "mid_pool"
    out_dir.mkdir(parents=True, exist_ok=True)

    # BC-N06b：能走到这里说明日历闸已确认今天是交易日。交易日内探针 tick 不是今日行情
    # = 行情源故障 (延迟 / 断流)，不是「休市」。窗口内有界重验，仍陈旧则记失败终态
    # (心跳 ok=False)，不得给成功心跳；越过窗口不再追写竞价结论。
    _sleep = sleep_fn or _time_mod.sleep
    # AUC-03（20261203 主链审计）：重验窗口常量 _STALE_REPROBE_UNTIL 是**北京时间**
    # 墙钟，旧实现用 ``_dt.datetime.now``（宿主本地裸钟）直接比较 —— 海外宿主
    # （如 America/New_York，北京 09:25=宿主 20:25）恒判「已过窗口」，有界重验
    # （_STALE_REPROBE_TRIES）形同死代码，一次瞬时陈旧 tick 即当日硬失败。
    # 统一经 now_cn / as_cn 归一到北京时间再比钟面（与 _wait_auction_settle 同源）。
    _clock = now_fn or tz_utils.now_cn
    _reprobes = 0
    while not _tick_fresh(xtdata, today):
        if (
            _reprobes >= _STALE_REPROBE_TRIES
            or _project_as_cn(_clock()).time() >= _STALE_REPROBE_UNTIL
        ):
            read_date = _tick_read_date(xtdata)
            skip = {
                "date": today.isoformat(),
                "reason": "stale_tick_trading_day",
                "tick_read_date": read_date,
                "reprobes": _reprobes,
            }
            atomic_write_json(out_dir / f"skip_{today.strftime('%Y%m%d')}.json", skip)
            logger.error(
                "交易日 %s 探针 tick 非今日行情 (读到 %s), 中级池未产出: %s", today, read_date, skip
            )
            write_heartbeat(
                "auction_rank",
                data_dir=cfg.data_dir,
                date=today,
                ok=False,
                degraded=True,
                note="stale_tick_trading_day",
                target_date=today.isoformat(),
                tick_read_date=read_date,
                reprobes=_reprobes,
                retry_window_until=f"{today.isoformat()} {_STALE_REPROBE_UNTIL:%H:%M:%S}",
            )
            return {
                "date": today.isoformat(),
                "mode": "auction_rule",
                "entries": [],
                "note": "stale_tick_trading_day",
                "ok": False,
            }
        _reprobes += 1
        _sleep(_STALE_REPROBE_GAP_SEC)
    ranked = fetch_open_rank(xtdata)
    # 竞价 open_rank 快照落盘 (2026-12-10): 供 st 泳道 S9 开盘建议与 gap 标定消费。
    # 只新增产物、不改任何判定: 写失败不得影响中级池主链 (best-effort + 留痕)。
    try:
        _snap_dir = out_dir.parent / "auction"
        _snap_dir.mkdir(parents=True, exist_ok=True)
        atomic_write_json(
            _snap_dir / f"open_rank_{today.strftime('%Y%m%d')}.json",
            {"date": today.isoformat(), "rows": ranked},
        )
    except (OSError, TypeError, ValueError) as exc:  # 快照非承重, 失败留痕不炸主链
        logger.warning("竞价 open_rank 快照落盘失败 (不影响中级池): %s", exc)
    result = build_mid_pool(cfg, ranked, today)
    # AUC-02（20261203 主链审计）：rank_total = 竞价面交付行数，是「今天是否交付了
    # 竞价截面」的唯一现存读数。旧实现零行仍写无 ok 字段的成功心跳且 rc=0 ——
    # watchdog 判绿、下游 high_pool 只看到 no_mid_pool 失败形态但 pipeline 继续按
    # rc=0 收工，当日七池静默全空。零行 = 上游未交付，按失败终态（心跳 ok=False +
    # rc=1）收口，不得冒充「有效空结论」。
    if int(result.get("rank_total") or 0) <= 0:
        skip = {
            "date": today.isoformat(),
            "reason": "zero_rank_total",
            "rank_total": int(result.get("rank_total") or 0),
        }
        atomic_write_json(out_dir / f"skip_{today.strftime('%Y%m%d')}.json", skip)
        logger.error("交易日 %s 竞价面零行交付, 中级池未产出: %s", today, skip)
        write_heartbeat(
            "auction_rank",
            data_dir=cfg.data_dir,
            date=today,
            ok=False,
            degraded=True,
            note="zero_rank_total",
            entries_n=len(result.get("entries") or []),
            rank_total=0,
        )
        return {
            "date": today.isoformat(),
            "mode": "auction_rule",
            "entries": [],
            "note": "zero_rank_total",
            "ok": False,
        }
    # context 三信号 (中期涨幅/隔夜美股逆风/题材逆风, 2026-08-21 补盲)
    from my_trader_pkg.intel.chain_map import ChainMap

    cm = ChainMap.load(cfg.db_path)
    attach_context(
        result["entries"],
        today,
        xtdata=xtdata,
        us_ctx=us_overnight_context(cfg, today),
        themes_of=lambda c: [n.theme_id for n in cm.match_code(c)],
    )
    path = out_dir / f"mid_pool_{today.strftime('%Y%m%d')}.json"
    # F-11 (20261003 审计) / pool_contract.md §1 C1: 当日权威 mid_pool 不可变 ——
    # 有效快照落盘后同日重跑一律落 __rNNN 归档槽不覆写; 失败形态 (空池) 首跑
    # 不占权威槽, 留给健康重跑接管 (high_pool C1 防御的同族补齐)。
    from my_trader_pkg.intel.pool_snapshot_immutability import (
        next_snapshot_path,
        snapshot_conclusion_valid,
    )

    # R2-B5 (B5a-F12): SLO 口径 (调度矩阵: 撮合 09:25 → 中级池 ≤09:27)。
    # AUC-11（20261203 主链审计）：旧实现写盘后才补 elapsed_ms/deadline_hit，
    # 权威产物里永远没有这两个字段；改为落盘前赋值，SLO 事实随产物持久化。
    # 时刻口径与重验窗口同一 _clock（生产 now_cn，测试可注入），不直取宿主钟。
    _now_cn = _project_as_cn(_clock())
    result["elapsed_ms"] = int((_time_mod.perf_counter() - t0) * 1000)
    result["deadline_hit"] = _now_cn >= _dt.datetime.combine(
        today, _dt.time(9, 27), tzinfo=_now_cn.tzinfo
    )

    # 同池同日的选槽与落盘共用一把锁，防止并发写者同时接管空缺或无效槽。
    with exclusive_file_lock(path.with_suffix(".lock")):
        slot = next_snapshot_path(path, conclusion_valid=snapshot_conclusion_valid(result))
        atomic_write_json(slot, result)
    if slot != path:
        logger.warning("中级池当日权威文件保持不可变 (C1), 本轮落归档槽: %s", slot.name)

    # 初级池只读投影 (辅助产物): 失败只告警, 不拖垮中级池主链
    # (窄异常元组, 不用裸 noqa —— 本文件 python_noqa 棘轮天花板为 0)
    try:
        export_primary_pool_snapshot(cfg, today)
    except (sqlite3.Error, OSError, ValueError) as exc:
        logger.warning("初级池投影导出失败 (不影响中级池): %s", exc)
    write_heartbeat(
        "auction_rank",
        data_dir=cfg.data_dir,
        date=today,
        entries_n=len(result["entries"]),
        rank_total=result["rank_total"],
        # R2-B5 (B5a-F12): 落盘时限 SLO 度量 (中级池 ≤09:27, 调度矩阵) ——
        # 对齐 high_pool 心跳字段, 慢路径突破时限须可见 (原只能靠日志时间戳考古)
        elapsed_ms=result.get("elapsed_ms"),
        deadline_hit=result.get("deadline_hit", False),
    )
    logger.info(
        "中级池(规则版)落盘: %s (候选 %d → 入池 %d, 剔除 %s)",
        slot,
        result["candidates_n"],
        len(result["entries"]),
        result["excluded"],
    )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="竞价后中级池规则过滤")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        result = run_auction_rank(cfg, today)
    except Exception:
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件,
        # 否则链头静默失败无从排障 (2026-08-21 审计: 下游 decision 同款防御,
        # 链头两段此前缺失)
        import traceback

        err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
        try:
            err_dir.mkdir(parents=True, exist_ok=True)
            with (err_dir / "auction_rank_error.log").open("a", encoding="utf-8") as f:
                f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                f.write(traceback.format_exc())
        except OSError:
            logger.error("auction_rank 崩溃日志写入失败", exc_info=True)
        return 1
    if result.get("note") in {"stale_tick_trading_day", "zero_rank_total"}:
        logger.error("交易日行情未交付, 未产出中级池 (退出码 1, 待重试): %s", result.get("note"))
        return 1
    logger.info("完成: 入池 %d 只", len(result["entries"]))
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())


# 公共别名 (2026-08-22): tick_fresh 已被 intel 下游模块复用, 以私有名跨模块
# import 违反封装纪律且重命名即静默断链 —— 对外用公共名, 实现仍在原处唯一。
# 2026-08-24: is_banned_name / is_new_listing 已迁移至 intel.tradability
# (股票池建设 SPEC §7.2 权威单实现), 下游一律改从 tradability import.
tick_fresh = _tick_fresh

__all__ = [
    "build_mid_pool",
    "fetch_open_rank",
    "run_auction_rank",
    "tick_fresh",
]
