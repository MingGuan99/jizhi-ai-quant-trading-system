"""THS(同花顺) 分类采集 — v11 §2.6 落地 (2026-08-19).

数据源 (akshare 1.18.64 本机实证):
- ``stock_board_concept_name_ths``   概念列表 375 个 (全量, 周更语义)
- ``stock_board_concept_summary_ths`` 概念汇总 50 条 (驱动事件/龙头股/成分数)
- ``stock_board_industry_summary_ths`` 行业汇总 90 条 (涨跌幅/净流入/领涨股)

工程纪律 (与 knowledge fetcher 同款, 见 v11 §2.6):
- 懒 import akshare (较重, 仅在真被调时加载);
- 重试 ≤2; 失败抛异常由 run_batch 降级 (不炸批);
- akshare 内部 requests 不带 timeout 且无法注入 → 挂死防线由批处理入口
  ``run_batch._prepare_network_env`` 的 socket 默认超时兜底 (本模块不越权改
  全局 socket 状态); 代理 env 清理同在批处理入口统一处理.
- 无控制台批环境 (run_hidden.vbs → pythonw.exe) sys.stdout/stderr=None,
  akshare THS 系接口内部 tqdm 进度条默认写 sys.stdout 即崩 → ``_call``
  统一 ``_headless_stdio_guard`` 守卫 (2026-09-07 双通道首战失败实证;
  行情端 ths_fetch 与数据中心备源 ths_flow_fetch 共用本咽喉点).

行级解析契约 (行情端, 2026-10-15 扩面 —— 清偿 ``upstream_parse_zero_guard.md``
登记的 ``_row_float`` 同族残留; 与 ``ths_flow_fetch`` 数据中心面同口径):
- **行业汇总必需单元格** = 板块名 + 涨跌幅 + 净流入 + 上涨家数 + 下跌家数;
  任一无效 (缺列/缺值/空名或纯空白/不可解析文本/非有限 NaN·±Inf) → 该行
  **剔除并计入 ``bad``**, 不再降 0.0 保留成「合法行情行」—— 旧 ``_row_float``
  使异常零与真实零在落库、``theme_intensity._ths_board`` 选源、z-score 截面
  逐层不可区分, 并让坏值优先源以 (0,0) 抢占合法备源。
- **净流入带 ``%`` = 可见单位错配** → 拒绝 (资金额不可能取百分数); 涨跌幅列
  允许尾缀 ``%``。真实零 (``0``/``"0"``/``"0.00"``) 与合法负净流入照常保留。
- 上涨/下跌家数须为**整数**计数 (非整数 = 不可解析为家数)。
- 计数与原因经 ``IndustryRows`` 返回封装交 ``run_batch._collect_ths`` 写批次
  stats 与 ``ths_concept`` 健康 note; 「原始有行但全部无效」由 ``raw_rows>0 且
  valid=0`` 与真实空批 ``raw_rows=0`` 区分。
- 上游整体非 DataFrame (None/字符串/dict) 属**接口层失败**: 抛错交调用方既有
  诚实降级, 不自吞成「合法空批」。
- 展示字段 (领涨股) 允许空, 不作行级失效判据; 概念汇总的 ``成分股数量`` 缺测仍
  按 ``_safe_int`` 落 0 (该字段不参与板块选源/强度判定, 不在本规则面)。
"""

from __future__ import annotations

import logging
import math
import time
from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.intel.headless_stdio import headless_stdio_guard
from typing import Any, TypeVar, cast

logger = logging.getLogger("intel.ths_fetch")

_RETRIES = 4
"""重试次数上限 (指数退避 1+2+4+8s ≈ 15s 窗口)。

2026-08-26 实证: 旧值 2 (3s 窗) 扛不住 THS 侧分钟级瞬断 —— afterclose 单次
瞬时失败会让周更源的达标率在 5 日窗内持续红 (intel-data-quality 门禁)。
加宽到 15s 窗; 更长阻塞由次日批的周更重试语义自愈 (无红牌死循环)。"""


def _load_akshare() -> Any:
    import akshare as ak

    return ak


# P1 (24h 审计 20260908): 实现上收公共件 intel/headless_stdio (权威源唯一) ——
# 进程级守卫 ensure_headless_stdio 已由 run_batch.main 统一接线, 本窗口级
# 守卫保留给单次外部调用边界 (语义: 退出恢复原状)。
_headless_stdio_guard = headless_stdio_guard


def _call(fn_name: str, **kwargs: Any) -> Any:
    """带重试的 akshare 调用 (akshare 内部阻塞无法真正超时, 重试兜底)."""
    ak = _load_akshare()
    # I-P2-12 收敛: 委托 RetryPolicy 权威件 (base=1s, factor=2, 共 _RETRIES+1 次尝试)
    policy = RetryPolicy(
        max_attempts=_RETRIES + 1, base_delay=1.0, backoff_factor=2.0, jitter=False
    )
    last_err: Exception | None = None
    failed = 0
    while True:
        try:
            with _headless_stdio_guard():
                return getattr(ak, fn_name)(**kwargs)
        except Exception as e:
            last_err = e
            failed += 1
            logger.warning("akshare %s 第 %d 次失败: %s", fn_name, failed, e)
            if failed >= policy.max_attempts:
                raise RuntimeError(f"akshare {fn_name} 连续失败: {last_err}") from last_err
            time.sleep(policy.delay_for_attempt(failed))


def fetch_concept_list() -> list[tuple[str, str]]:
    """概念列表 [(code, name)] — 全量 375 个, 周更."""
    df = _call("stock_board_concept_name_ths")
    return [(str(r["code"]), str(r["name"])) for _, r in df.iterrows()]


def fetch_concept_summary() -> ParseRows:
    """概念汇总 [(name, driver_event, leader, member_count)] — 驱动事件=题材语义.

    同名概念在同一次抓取内的重复按 :func:`collapse_duplicate_keys` 处理。
    """
    df = _call("stock_board_concept_summary_ths")
    out: list[tuple[str, str, str, int]] = []
    items = list(df.iterrows())
    for _, r in items:
        mc = r.get("成分股数量")
        out.append(
            (
                str(r.get("概念名称") or ""),
                str(r.get("驱动事件") or ""),
                str(r.get("龙头股") or ""),
                _safe_int(mc),
            )
        )
    return collapse_duplicate_keys(ParseRows(out, 0, len(items)))


def _safe_int(v: Any) -> int:
    """NaN/Inf 防护 (24h 审计 F2): pandas 缺测列产出 float('nan'),
    isinstance 通过后 int(nan) 抛 ValueError → 当日汇总整体丢弃."""
    return int(v) if isinstance(v, (int, float)) and math.isfinite(v) else 0


class ParseRows(list):
    """行集 + 上游解析质检计数 (``bad`` / ``raw_rows`` / ``bad_reasons``).

    ``bad``: 无效行数 (空名/缺列/坏值/非有限/单位错配); ``raw_rows``: 上游
    DataFrame 原始行数; ``bad_reasons``: 坏行原因 → 条数 (诊断用, 可空)。
    list 子类保持既有调用面 (len/迭代/落库) 不变 —— 采集层
    (``run_batch._collect_ths``) 读计数写批次 stats 与健康 note, 使
    「fetch 成功但数据无效」在健康面可见 (UF-3 口径)。

    **权威定义点在本模块**: 行情端行集 (``IndustryRows``) 与数据中心备源
    (``ths_flow_fetch.FlowRows``) 共用这一份计数语义, 备源只保留命名子类 ——
    禁止第二份同语义容器实现。
    """

    def __init__(
        self,
        rows: list[Any],
        bad: int,
        raw_rows: int,
        bad_reasons: dict[str, int] | None = None,
    ) -> None:
        super().__init__(rows)
        self.bad = int(bad)
        self.raw_rows = int(raw_rows)
        self.bad_reasons = dict(bad_reasons or {})


class IndustryRows(ParseRows):
    """行情端行业汇总行集 [(board, chg, net_inflow, up, down, leader)]."""


#: 同一次抓取内同主键重复的两类原因码（并入 ``bad_reasons``）。
DUPLICATE_REASON = "duplicate"
DUPLICATE_CONFLICT_REASON = "duplicate_conflict"

_RowsT = TypeVar("_RowsT", bound=ParseRows)


def collapse_duplicate_keys(rows: _RowsT) -> _RowsT:
    """同一次抓取内按主键（首列板块/概念名）处理重复行 —— 解析层唯一处理点（UP-N13）。

    2026-11-27 实证：同花顺数据中心概念资金流返回 387 行、386 个不同名称
    （「食品安全」两行同值）。落库是 ``INSERT OR REPLACE`` 会折叠成一行，而采集侧
    保留两行，二者必然不等，题材来源收据以 ``collector_payload_mismatch`` 拒发。

    - 重复且各列完全相同：折叠为一行（保留首次出现的位置），多余行计 ``duplicate``；
    - 重复但值不同：该主键**整体剔除**（所有副本都不交付），计 ``duplicate_conflict``
      —— 无从判断哪一行可信，不挑「后者胜」，也不填零；下游按行缺席走既有回退。

    返回同类型行集；``bad`` 累加被移除的行数，使 ``raw_rows == len + bad`` 仍成立。
    落库与题材来源 collected 必须使用本函数返回的同一个对象，禁止两边各自处理。
    """
    groups: dict[Any, list[Any]] = {}
    order: list[Any] = []
    for row in rows:
        key = row[0]
        if key not in groups:
            groups[key] = []
            order.append(key)
        groups[key].append(row)
    kept: list[Any] = []
    duplicate = conflict = 0
    for key in order:
        copies = groups[key]
        if all(tuple(copy) == tuple(copies[0]) for copy in copies[1:]):
            kept.append(copies[0])
            duplicate += len(copies) - 1
        else:
            conflict += len(copies)
    reasons = dict(rows.bad_reasons)
    if duplicate:
        reasons[DUPLICATE_REASON] = reasons.get(DUPLICATE_REASON, 0) + duplicate
    if conflict:
        reasons[DUPLICATE_CONFLICT_REASON] = reasons.get(DUPLICATE_CONFLICT_REASON, 0) + conflict
    return type(rows)(kept, rows.bad + duplicate + conflict, rows.raw_rows, reasons)


def duplicate_conflict_count(rows: Any) -> int:
    """行集里因同键异值被整体剔除的行数（非解析层行集返回 0）。"""
    reasons = getattr(rows, "bad_reasons", None) or {}
    return int(reasons.get(DUPLICATE_CONFLICT_REASON, 0) or 0)


def _parse_cell(v: Any, *, percent_ok: bool) -> float | None:
    """单元格解析; 不可解析/非有限/单位错配 → None (行级失效信号).

    ``percent_ok``: 涨跌幅列允许尾缀 % (同花顺口径 "4.36%"); **净额列带 %
    是可见单位错配** (资金额不可能取百分数) —— 拒绝而非 rstrip 后冒充数值
    (审计 A04: "1.5%" 曾被当 1.5 亿合法落库)。千分位逗号照旧剔除。
    权威定义点在本模块 (行情端与备源 ``ths_flow_fetch`` 共用一份, 备源按名导入)。
    """
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    if s.endswith("%"):
        if not percent_ok:
            return None
        s = s[:-1]
    s = s.replace(",", "")
    f: float | None
    try:
        f = float(s)
    except ValueError:
        # 解析失败**只置状态**, 由下面单一出口统一返回 None —— 与棘轮
        # ``code_debt_fail_open_returns`` 判据(except 处理器顶层 ``return`` 空值
        # 字面量)区分: 本处 None 是**行级失效信号**, 由消费侧取证剔行, 不是
        # 把「读失败」折叠成确定空值继续传播。零行为重构, 同族先例见
        # 2026-09-30 L3 清绿批 source_registry.py (基线未动)。
        f = None
    if f is None or not math.isfinite(f):
        return None
    return f


def _row_name(r: Any, key: str) -> str:
    """板块/行业名单元格 → 去空白字符串; 缺列/None/非有限 → "" (行级失效).

    非有限标量 (NaN) 若照 ``str(v or "")`` 走会得到字面 ``"nan"`` —— 一个看起来
    合法的板块名 (旧口径会把它当有效行落库)。本函数按无效处理。
    """
    v = r.get(key)
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return ""
    return str(v).strip()


def _industry_bad_reason(
    *,
    name: str,
    chg: float | None,
    net: float | None,
    up: float | None,
    down: float | None,
) -> str:
    """行业汇总**首个**失效字段 (与 ``_convert_industry`` 的判据同序同源).

    返回 "" = 该行全部必需单元格有效。原因标签进 ``bad_reasons`` 与健康 note,
    使「坏行 + 原因」在批次事实中可见 (不止一个计数)。
    """
    if not name:
        return "empty_board"
    if chg is None:
        return "bad_chg"
    if net is None:
        return "bad_net_inflow"
    if up is None or not float(up).is_integer():
        return "bad_up_count"
    if down is None or not float(down).is_integer():
        return "bad_down_count"
    return ""


def _convert_industry(df: Any) -> IndustryRows:
    """行情端行业汇总 df → IndustryRows[(板块, 涨跌幅%, 净流入亿, 涨家数, 跌家数, 领涨股)].

    只对**行级**坏值容错 (见 ``_industry_bad_reason`` 与 ``bad``); 上游整体不是
    DataFrame (None/字符串/dict) 由 ``df.iterrows()`` 抛错上浮 —— 属接口层失败,
    不得自吞成「合法空批」(与 UF-7 同口径)。
    """
    out: list[tuple[str, float, float, int, int, str]] = []
    bad = 0
    reasons: dict[str, int] = {}
    items = list(df.iterrows())
    for _, r in items:
        name = _row_name(r, "板块")
        chg = _parse_cell(r.get("涨跌幅"), percent_ok=True)
        net = _parse_cell(r.get("净流入"), percent_ok=False)
        up = _parse_cell(r.get("上涨家数"), percent_ok=False)
        down = _parse_cell(r.get("下跌家数"), percent_ok=False)
        reason = _industry_bad_reason(name=name, chg=chg, net=net, up=up, down=down)
        if reason:
            bad += 1
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        # reason == "" ⟺ 上面五个判据全部通过 (判据唯一源在 _industry_bad_reason)
        out.append(
            (
                name,
                cast(float, chg),
                cast(float, net),
                int(cast(float, up)),
                int(cast(float, down)),
                str(r.get("领涨股") or ""),
            )
        )
    return collapse_duplicate_keys(IndustryRows(out, bad, len(items), reasons))


def fetch_industry_summary() -> IndustryRows:
    """行业汇总 [(board, chg, net_inflow, up_count, down_count, leader)] (行级容错).

    无效行剔除并计入 ``bad``/``bad_reasons`` (口径见模块 docstring); 真实零与
    合法负净流入照常保留。返回 ``IndustryRows`` 是 list 子类, 既有消费面
    (落库/``ebb.rank_scan.fetch_strong_boards`` 迭代) 不变。
    """
    return _convert_industry(_call("stock_board_industry_summary_ths"))


__all__ = [
    "DUPLICATE_CONFLICT_REASON",
    "DUPLICATE_REASON",
    "IndustryRows",
    "ParseRows",
    "collapse_duplicate_keys",
    "duplicate_conflict_count",
    "fetch_concept_list",
    "fetch_concept_summary",
    "fetch_industry_summary",
]
