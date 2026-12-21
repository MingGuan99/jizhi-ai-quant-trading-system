"""同花顺数据中心资金流通道 (行业/概念) —— THS 行情端 (ths_fetch) 的备源.

主源 ths_fetch 走 q.10jqka.com.cn 行情页; 本通道走 data.10jqka.com.cn
数据中心 (akshare ``stock_fund_flow_industry`` / ``stock_fund_flow_concept``,
文档标题「同花顺-数据中心-资金流向」)。2026-08-27~09-04 行情端断供实证
(DNS 抖动/反爬) 时数据中心通道独立可用 —— 双通道独立域名独立故障面;
板块口径同为同花顺分类, 消费侧 (theme_intensity._ths_board) 行情端优先、
本通道填缺, 来源写 meta (board_source=ths_flow)。仅当日截面无历史
(注册表 backfill=L3); 净额与行情端同为亿元量级 (同花顺口径)。

行级解析契约 (2026-09-28 上游数据异常传播专项审计修复, UF-1/UF-2):
- 任一必需单元格无效 (缺列/空名/不可解析/非有限/**净额带 % 的可见单位错配**)
  → 该行**剔除并计入 bad**, 不再降 0.0 保留行 —— 旧口径使异常零与真实零在
  ths_flow_summary 落库与强度消费全链不可区分 (SPEC 20260928 A01-A13 基线红证)。
- 剔除行的消费侧走既有诚实降级: 板块行缺席 → 三源回退 / ths_unmapped 标记。
- 真实零 (0 / "0" / "0.00") 与负净流出**合法保留** (C01 反证不误伤)。
- 非有限 (NaN/±Inf) 一律无效: inf 落库曾使强度批 ``statistics.pstdev`` 崩溃
  (基线 A02 AttributeError), NaN 落 NULL 后被 ``_best_board`` 的 ``or 0.0``
  静默消费 —— 两路都在解析层截断。
- 上游整体非 DataFrame (None/字符串/dict) 属**接口层失败**, 抛错交由调用方记
  降级 (UF-7), 不冒充「合法空批」—— 后者只由真 DataFrame 0 行产生。
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.intel.ths_fetch import (
    ParseRows,
    _call,
    _parse_cell,
    collapse_duplicate_keys,
)

logger = logging.getLogger("intel.ths_flow_fetch")

__all__ = ["FlowRows", "fetch_industry_flow", "fetch_concept_flow"]


class FlowRows(ParseRows):
    """资金流行集 + 解析质检计数 (bad/raw_rows/bad_reasons)。

    ``bad``: 无效行数 (空名/缺列/坏值/非有限/净额带 %); ``raw_rows``: 上游
    DataFrame 原始行数。list 子类保持既有调用面 (len/迭代/落库) 不变,
    采集层 (run_batch._collect_ths) 读计数写健康 note 与批次 stats ——
    「fetch 成功但数据无效」从此在健康面可见 (UF-3)。

    计数语义与单元格解析的权威定义点在 ``ths_fetch`` (``ParseRows`` /
    ``_parse_cell``) —— 本模块按名复用, 不自持第二份同语义实现
    (2026-10-15 行情端扩面时收敛; 本模块行为逐字不变)。
    """


def _convert(df: Any) -> FlowRows:
    """数据中心资金流 df → FlowRows[(板块名, 涨跌幅%, 净额亿)] (行级容错).

    只对**行级**坏值容错 (见 ``_parse_cell`` 与 ``bad``)。**上游整体不是
    DataFrame** (None/字符串/dict 等 —— 接口或包装层未按契约返回) 一律抛错、
    不得自吞 (UF-7, 2026-09-29 合并后独立审计): 原 ``except AttributeError:
    return FlowRows([], 0, 0)`` 把「上游返回垃圾」洗成「干净空批」, 采集层据此
    记 ``ok=1 / note='' / n_rows=0`` —— 与合法空批 (EXPECTED_EMPTY) 在全部健康
    观测面逐字相同; 而修复前该 AttributeError 会冒泡到 ``_collect_ths`` 的
    ``except`` 记 ok=0 + WARNING (降级可见)。抛错即复用调用方既有诚实降级。
    """
    out: list[tuple[str, float, float]] = []
    bad = 0
    items = list(df.iterrows())
    for _, r in items:
        name = str(r.get("行业") or "").strip()
        if not name:
            bad += 1
            continue
        chg = _parse_cell(r.get("行业-涨跌幅"), percent_ok=True)
        net = _parse_cell(r.get("净额"), percent_ok=False)
        if chg is None or net is None:
            bad += 1
            continue
        out.append((name, chg, net))
    # 同名板块同次重复：解析层唯一处理点（UP-N13，2026-11-27 概念资金流「食品安全」两行）。
    return collapse_duplicate_keys(FlowRows(out, bad, len(items)))


def fetch_industry_flow() -> FlowRows:
    """同花顺数据中心-行业资金流 → FlowRows[(行业名, 涨跌幅, 净额), ...]."""
    return _convert(_call("stock_fund_flow_industry", symbol="即时"))


def fetch_concept_flow() -> FlowRows:
    """同花顺数据中心-概念资金流 → FlowRows[(概念名, 涨跌幅, 净额), ...]."""
    return _convert(_call("stock_fund_flow_concept", symbol="即时"))
