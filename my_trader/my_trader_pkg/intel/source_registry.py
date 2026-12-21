"""intel 采集源注册表 —— 源清单唯一权威, 消费方一律从这里派生.

定位
====
采集层 SPEC 把散落在 run_batch / 注册脚本 / 健康度三处的源清单收敛为**单一权威代码常量**
(不是数据库表): 新增 / 停用 / 降级源**一律先改** ``sources_catalog.SOURCES``
(源清单目录, 2026-09-14 因本文件触及棘轮 1000 行上限而按契约/实例/工具三层拆出);
本模块保留检索 / 重试 / 落库白名单等工具函数并从该目录派生, 对外仍是同一份清单 ——
``SOURCES`` / ``AUTHORITY_BY_VENDOR`` 在本模块**原样再导出**, 既有 import 路径全兼容。

纪律
====
- 本模块只含纯数据与轻量工具: 禁止 import akshare / numpy / 链内重模块,
  保证健康度巡检等消费方可以零依赖 import.
- 禁止 import news_impact: 来源权威表 (AUTHORITY_BY_VENDOR) 已从
  news_impact._AUTHORITY_BY_SOURCE 上移到这里, 消费方改由本模块引用.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from my_trader_pkg.common.retry import RetryPolicy
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, TypeVar

# 零依赖叶子模块（stdlib only），符合本模块「健康度巡检可零依赖 import」纪律。
# 用**模块级**引用而非 from-import：既让 `tz_utils.cn_trading_day` 的 patch 生效，
# 也让 `tz_utils.now_cn` 的 patch 生效（cn_trading_day 内部查模块全局）。
from my_trader_pkg.common import tz_utils


logger = logging.getLogger("intel.source_registry")


# 类型/受控枚举已拆至 source_spec (2026-09-14 越 1000 行棘轮上限, 契约层与实例层分离); 此处原样再导出, 既有 import 路径全兼容。
from my_trader_pkg.intel.source_spec import (
    BACKFILL_LEVELS,
    CATEGORIES,
    CHANNELS,
    DOC_TYPES,
    FREQUENCIES,
    INCREMENTAL_MODES,
    RETRY_POLICIES,
    STATUSES,
    SourceSpec,
)

# 源清单与权威度表已拆至 sources_catalog (2026-09-14 棘轮 1000 行上限); 此处原样再导出, 既有 import 路径全兼容。
# URL → source_id 唯一权威表与纯函数 (2026-10-06 决策 1) 同处该目录, 一并再导出:
# 消费方 (run_batch / live_scan) 只 import 本模块, 不再各自持有 if/elif 推导。
from my_trader_pkg.intel.sources_catalog import (
    AUTHORITY_BY_VENDOR,
    SOURCES,
    URL_HOST_SID,
    URL_SCHEME_SID,
    sid_from_url,
)

# 2026-11-20: 原先在此**又定义一份** RETRY_POLICIES/STATUSES 字面量 (与 source_spec
# 双份维护, 新增受控值只改 source_spec 会被本文件的旧字面量静默否决) ⇒ 改为纯再导出,
# 受控枚举单一权威回到 source_spec (模块注释本来就宣称「原样再导出」)。


# ---- 批次数据窗口 (SPEC §9.6: batch -> (window_start 参照批次, window_end 生效时刻)) ----

# ---- 批次数据窗口 (SPEC §9.6: batch -> (window_start 参照批次, window_end 生效时刻)) ----
BATCH_WINDOWS: dict[str, tuple[str, str]] = {
    # 2026-10-05 六缺口②(V2) 修：preopen 触发 07:30 → **07:00**。
    # 依据：扩容 SPEC V2 要求「23:00–07:00 发布的政务/央媒通稿次日 **07:15 前**入库」，
    # 而旧 07:30 批的入库落在 07:31（生产实测超时样例全为 pub=06:5x → ing=07:31）——
    # 机器 06:05/06:35/07:05 均在运行（gov_watch 心跳三次成功）⇒ 不是关机问题，是排程晚。
    # 07:00 起跑留 ~12 分钟缓冲，且与 gov_watch 的 :05/:35 节拍错峰（06:35 → 07:00 preopen
    # → 07:05 下一个 gov_watch 拍；07:00 与 07:30 同为 5/30 倍数 ⇒ 周期任务共跑集合不变）。
    # 证据强度（独立审计 B3 更正）：preopen 在 `elapsed_s.jsonl` 中**仅 n=1** 样本，
    # 实测 158.5s（2026-10-05 07:30:00→07:32:39）⇒ 07:00 起跑约 07:02:39 入库 ≤ 07:15。
    # ⚠ 同账本 `afterclose` max=2270.2s(37.9min)、`gov_watch` max=1436.9s(23.9min) ⇒
    # 15 分钟余量**无上界保证**；preopen 的 `timeout_s/grace_s` 在 TOML 中仍为 UNKNOWN。
    # 残余不达标面：窗口右端 = 触发时刻（左开右闭 (昨15:45, 07:00]）⇒ 07:00–07:15 之间
    # 发布的内容结构上不可能 07:15 前入库，须等 preauction 09:15。
    "preopen": ("afterclose", "07:00"),
    "preauction": ("preopen", "09:15"),
    "live": ("live", "00:00"),  # 逐 run 滚动, 00:00 表示上一 live run 时刻
    "afterclose": ("preauction", "15:45"),
}

# ---- 批次生效时刻 (快照 as_of 用; 由 BATCH_WINDOWS 派生, live 无静态时刻) ----
BATCH_EFFECTIVE: dict[str, str] = {
    batch: end for batch, (_ref, end) in BATCH_WINDOWS.items() if batch != "live"
}


# ==== 业务批 key 唯一生成者 (SPEC §8.1 `batch_key_source`; 2026-09-30 立) ====
#
# 背景：M0 审计发现六泳道各自在批入口里自造业务日（`today or now_cn().date()` /
# `today or cn_trading_day()`），**没有唯一生成者** ⇒ SPEC §8.1 要求 pin=batch 的
# 任务声明 `batch_key_source`，而在此之前该字段无从填写（本议题 R1）。
#
# 本生成者只做**组装**：日期从**外部显式传入**（时钟口径或数据口径由调用方决定），
# 时段槽与批名由本表/调用方给出 ⇒ 不存在「不按每次启动时间各造 ID」的自造路径。

#: `batch_key_source` 字段的取值 = 本生成者的**可 import 路径**。
#: 有钉：该字符串必须能 import 出同一个函数（防 TOML 里写一个悬空标识）。
BATCH_KEY_SOURCE = "my_trader_pkg.intel.source_registry.resolve_batch_key"

#: 无时段语义的批（逐 run / 事件驱动 / 上游数据采集 / 校验复盘）的槽位名。
RUN_SLOT = "run"

#: 合法槽位 = pool_contract S0–S4 的 5 个 ``snapshot_id`` + RUN_SLOT。
#: 裁决（2026-09-30 用户「以乙为准」）：slot 词汇取**乙**而非甲 —— 甲的
#: `BATCH_WINDOWS`/`BATCH_EFFECTIVE` 是**调度 / as_of**轴（仍被 run_batch/time_axis 消费，
#: 未被替换），乙 S0–S4 是**快照**轴（已落进产物 `snapshot_id`）。二者是两个轴，不是同一物。
#: 未知槽在生成点即拒（fail-closed）。
BATCH_SLOTS: tuple[str, ...] = ("overnight", "preauction", "auction", "open", "close", RUN_SLOT)

#: 批名 → 乙时段快照槽（``snapshot_id``）。来源 = pool_contract SPEC §2 表（逐条注释行号），
#: 其中 st/ms/bc/lt/mt_scan→`close`、st_core→`overnight` 另由**产物 snapshot_id** 印证
#: （st/pools.py、ms/pools.py、bc/pools.py、lt/pools.py、mt/pools.py、st/portfolio.py）。
#: **未点名的批（上游数据采集 / 校验 / 复盘等非快照批）回落 RUN_SLOT** —— 是正确分类，
#: 不是缺口（它们本就不产出 `snapshot_id`）。
BATCH_SNAPSHOT_SLOT: dict[str, str] = {
    # S0 隔夜书（SPEC §2:51）
    "st_core": "overnight",
    "bc_review": "overnight",
    # S1 盘前更新（SPEC §2:52）
    "preopen": "preauction",
    "gate0910": "preauction",
    "auction": "preauction",
    "preauction": "preauction",
    # S2 竞价校验（SPEC §2:53）
    "auction_full": "auction",
    "call_auction": "auction",
    # S2 竞价校验之「竞价池自己的 rank/intel 入口」（SPEC §2:53 写权列：
    # 「竞价池自己的 rank/intel 入口可**新增**当刻候选」）—— auction_rank→…→momentum_entry
    # 五段链的批级槽；链尾 momentum_entry 的批键写点即本批（裁决 2026-10-01）。
    "auction_pipeline": "auction",
    # S3 开盘确认（SPEC §2:54）
    "mc_series": "open",
    "ebb": "open",
    # S4 复盘（SPEC §2:55 + 产物 snapshot_id="close"）
    "afterclose": "close",
    "market_data_sync": "close",
    "st_scan": "close",
    "ms_scan": "close",
    "bc_scan": "close",
    # 深度研究观察批读当日 bc.scan 产物 + 收盘池/行情快照, 同属 S4 复盘槽。
    "bc_research": "close",
    "lt_scan": "close",
    "mt_scan": "close",
    "pool_series": "close",
    "market_state": "close",
    "intensity": "close",
}

#: 批 → 上游批清单（`(上游批名, 期望业务日关系)`）。**唯一生成者 authority 的读取/对齐侧多上游**
#: （拦截面 A 的输入）。来源 = TOML `depends_on`（证据报告 reports/dependson-*-20260930.md），
#: 期望业务日关系由**排程时刻机械推导**（产出者 at <= 消费方 at ⇒ same；否则 prev）。
#: ⚠ **机械推导只看排程时刻、不看频率**（20261003 审计 F-22 修正）：「周批产出 ×
#: 月/季批消费」的边按频率修正为 `prev` —— `lt_review`/`lt_promote`（月批，每月 1 日）、
#: `lt_core`（季批，1/4/7/10 月 2 日）← `lt_scan`（周五 17:05 周批，仅周五产出）；
#: `mt_review`/`mt_core`（月批）← `mt_scan`（周五 17:25 周批）。排程事实见
#: `scripts/register_intel_scheduled_tasks.py` 的 `_WEEKLY_BATCHES` 与
#: `_MONTHLY/_QUARTERLY_BATCHES`：schtasks MONTHLY/QUARTERLY 的 DAY 与星期无关，
#: 跑日非周五时周批上游最后记录必为上一周五，`same` 期望会恒发「业务日滞后」假告警
#: （实测 2026-2027 的 24 个月度跑日 21 个必触发，证据见审计树 D10-1 探针）。
#:
#: ⚠ **链式上游（无单一批键心跳）已排除登记**：`mc_series`/`mc_report` ← `mc_pipeline`
#: （rollup 字段集被钉子钉死、无 batch_key）；`paper_portfolio` ← `auction_pipeline`
#: （五段链 5 个心跳键）。读它们会恒得 no_record（假信号），故不读 —— 拦截面 A 对这些边
#: 不做告警，待链式「单一写点」设计（登记项）。
#: **未列出的批 = 无已声明上游** ⇒ `upstreams` 记空数组（诚实，非缺读）。
BATCH_UPSTREAMS: dict[str, tuple[tuple[str, str], ...]] = {
    "attribution_reconcile": (("afterclose", "same"), ("reconcile", "same")),
    "bc_scan": (
        ("afterclose", "same"),
        ("st_scan", "same"),
        ("thermometer", "same"),
        ("universe", "same"),
    ),
    # 龙虎榜席位仅用于独立的可选名册刷新，读取业务日前的历史；不构成当日硬前置。
    "bc_validate": (("bc_scan", "same"), ("universe", "same")),
    # 研究批写侧依赖当日 bc.scan 产物（初筛/环境台账）与可投域; 不依赖 bc_review。
    "bc_research": (("bc_scan", "same"), ("universe", "same")),
    # 盘前复核 08:20 依赖盘前池刷新同日终态心跳（机械门控，不要求 ok=True）。
    "bc_review": (("preopen_pool_refresh", "same"),),
    "cohort": (("reconcile", "same"),),
    "intensity": (("afterclose", "same"), ("universe", "same")),
    "lt_core": (("lt_scan", "prev"), ("market_data_sync", "same"), ("universe", "same")),
    "lt_promote": (("lt_scan", "prev"),),
    "lt_review": (("lt_scan", "prev"),),
    "lt_scan": (("market_data_sync", "same"), ("universe", "same")),
    "market_state": (
        ("afterclose", "same"),
        ("market_data_sync", "same"),
        ("ms_scan", "same"),
        ("st_scan", "same"),
        ("thermometer", "same"),
    ),
    "mc_report": (("mc_series", "same"),),
    "ms_scan": (("afterclose", "same"), ("thermometer", "same"), ("universe", "same")),
    "ms_trend": (("universe", "same"),),
    "mt_catalyst": (("afterclose", "same"), ("market_data_sync", "same"), ("mt_scan", "prev")),
    "mt_core": (("market_data_sync", "same"), ("mt_scan", "prev")),
    "mt_review": (("mt_scan", "prev"),),
    "mt_scan": (("afterclose", "same"), ("market_data_sync", "same"), ("universe", "same")),
    "paper_lt": (("lt_core", "prev"),),
    "pool_series": (("afterclose", "same"), ("universe", "same")),
    "preauction": (("universe", "prev"),),
    "preopen": (
        ("afterclose", "prev"),
        ("cohort", "prev"),
        ("intensity", "prev"),
        ("reconcile", "prev"),
        ("universe", "prev"),
    ),
    # 盘前池刷新 07:20 重跑 D=上一交易日的 lane scan，读上一交易日可投域/温度计。
    "preopen_pool_refresh": (("universe", "prev"), ("thermometer", "prev")),
    "st_core": (("preopen_pool_refresh", "same"), ("st_scan", "prev")),
    "st_review": (("st_scan", "same"),),
    "st_scan": (("afterclose", "same"), ("thermometer", "same"), ("universe", "same")),
    "thermometer": (("market_data_sync", "same"),),
    "universe": (("market_data_sync", "same"),),
}

#: 「月/季批 ← 周批上游」频率错配边全集（20261003 审计 F-22 修复面）。这 5 条边
#: `expected_day="prev"` 的语义是「上一**产出窗**（周批 = 最近一个周五）」而非「上一
#: 交易日」，是唯一能判定「上游是否错过产出窗」的 prev 边（拦截面 A 第四真信号，
#: 见 :func:`batch_key_fields`）；其余 prev 边（`preopen` / `preauction` / `st_core` /
#: `paper_lt` / `mt_catalyst`）维持既有行为 —— 跨日读到 `other_day` 属设计内，不告警。
#: 本表与 :data:`BATCH_UPSTREAMS` 中的边一一对应（防拼写漂移的钉子在
#: tests/test_intel_batch_key_source.py 的 F-22 测试组）。
_WEEKLY_UPSTREAM_PREV_EDGES: frozenset[tuple[str, str]] = frozenset(
    {
        ("lt_review", "lt_scan"),
        ("lt_promote", "lt_scan"),
        ("lt_core", "lt_scan"),
        ("mt_review", "mt_scan"),
        ("mt_core", "mt_scan"),
    }
)


def _latest_weekly_upstream_day(day: date) -> date:
    """``<= day`` 的最近一个周五 —— 周批上游（`lt_scan` 17:05 / `mt_scan` 17:25）
    在 ``day`` 时刻**本应已有**的最新记录日，即其滞后判定的期望锚点。

    纯日历运算、不引入交易日历（与 :func:`business_day`「交易日语义只留在写闸」
    同纪律）：schtasks 周五排程不识节假日、写侧终态心跳无条件落盘，故「最近周五
    应有记录」是排程事实；该窗确未产出时由 `no_record` / `ok=False` / 本滞后分支
    三条真信号路径共同兜住，无一静默。
    """
    return day - timedelta(days=(day.weekday() - 4) % 7)


def batch_snapshot_slot(batch: str) -> str:
    """批名 → 乙时段快照槽；未点名回落 `RUN_SLOT`。

    这是「裁决落定后」实现的槽映射（前身 `slot_for_batch` 因两套词汇表冲突而删除）。
    只做**确定性查表**，不猜、不按排程时刻推断 —— 依据只有 SPEC §2 点名 + 产物 `snapshot_id`。
    """
    return BATCH_SNAPSHOT_SLOT.get(batch, RUN_SLOT)


def business_day(today: date | None = None, *, now: datetime | None = None) -> date:
    """业务日（批 key 的**日期部分**）唯一生成者 —— 取**日历日**，不做交易日历解析。

    ⚠ 与 :func:`my_trader_pkg.common.tz_utils.cn_trading_day` 的关系：那个函数**名字**
    叫「交易日」，实现就是「今天」（``return now_cn().date()``）—— 是命名误导。本函数是它
    面向「批 key」的**语义正名**，并作为唯一生成者，终结各泳道自造（M0 审计：6 处）。

    **为什么 key 用日历日、而不用「解析后的上一交易日」**（2026-09-30 裁决）：
    写闸 ``is_trading_day(biz_date)`` 是**拿 biz_date 去问日历**的。若 key 已被解析成
    上一交易日，则假日跑时 ``is_trading_day`` 恒真、``closed`` 恒真 ⇒ **写闸由假变真**，
    假日跑会覆写上一交易日已定稿的 env/池行（用的是假日时点输入）。故**交易日语义只留在
    闸里，不进 key**；`biz_date` 保持日历日。

    ``today`` 为调用方显式覆写（测试/历史回放注入）；``now`` 允许调用方复用同一次时钟
    读数，避免同一函数内两次取钟跨零点。
    """
    if today is not None:
        return today
    if now is not None:
        return tz_utils.as_cn(now).date()
    # 经 tz_utils 取值（而非直接 now_cn()）：与既有半冻结钟/测试钩子单源，
    # `MT_TEST_NOW_CN`、`tz_utils.now_cn` 与 `tz_utils.cn_trading_day` 三种 patch 都生效。
    return tz_utils.cn_trading_day()


@dataclass(frozen=True)
class BatchKey:
    """一个批的**业务 key**：日历日 + 时段槽 + 泳道批名（+ 日期来源维）。

    ``key`` 是跨泳道/跨产物对齐用的规范字符串；消费方**不得**自己拼同义串。

    ``source``（2026-09-30 独立核验后加）区分日期**来源口径**：``"clock"`` = 生成者按
    CN 时钟取日历日；``"data"`` = 调用方把数据里读到的日期显式传入（mt：写入侧
    ``next_trading_day`` 预生成的「次日」，债-F01）。两者**同形不同义**，跨泳道对齐时
    必须用 ``source`` 判别，不能只看 ``key`` 字符串。字段不进 ``key``（key 保持
    ``YYYYMMDD:<slot>:<batch>`` 的稳定形态；实践中两种口径的日期通常已不同）。
    """

    batch: str
    biz_date: date
    slot: str
    source: str = "clock"

    @property
    def key(self) -> str:
        """规范字符串 ``YYYYMMDD:<slot>:<batch>``（唯一写法）。"""
        return f"{self.biz_date:%Y%m%d}:{self.slot}:{self.batch}"


# 心跳目录/子目录名的**单一权威家**是 ``intel.heartbeat``（写侧所有者）；
# 此处再导出只为既有 import 路径兼容，**不再**自定义第二份常量。
# （E402 在仓库 ruff 配置全局 ignore —— 此处无需 noqa 标记。）
from my_trader_pkg.intel.heartbeat import HEARTBEAT_SUBDIR, heartbeat_dir


def parse_batch_key(text: Any) -> BatchKey | None:
    """解析规范批键 ``YYYYMMDD:<slot>:<batch>``；**非法形态返回 ``None``**（不抛）。

    与 :attr:`BatchKey.key` 互逆**（限键串承载的三项：batch / biz_date / slot）**：
    ``source`` 维不进键串（见 :class:`BatchKey` 说明），故解析结果固定 ``source="recorded"``
    —— 跨口径对齐时**不得**把解析结果当「时钟口径」用。
    槽位必须 ∈ :data:`BATCH_SLOTS`，日期必须 8 位且真实存在
    —— 宁可返回 ``None`` 让消费方看见「读不出已提交批次」，也不要猜一个键。
    """
    if not isinstance(text, str):  # 非 str 也走「返回 None 不抛」的对外承诺
        return None
    parts = text.split(":")
    if len(parts) != 3:
        return None
    raw_date, slot, batch = parts
    # `isascii()` 收紧：`isdigit()` 会接受全角/阿拉伯-印度数字（会把损坏日期"修好"成合法键）。
    if (
        len(raw_date) != 8
        or not raw_date.isascii()
        or not raw_date.isdigit()
        or slot not in BATCH_SLOTS
        or not batch
        or batch.strip() != batch  # 纯空白 / 尾随换行不得进批名
    ):
        return None
    # except 内只置失效标志、统一走函数出口返回 —— 「非法形态返回 None」的对外
    # 承诺不变，失败路径与正常路径同屏（也避免 except 顶层 return 空值的
    # fail-open 形态：code_debt_fail_open_returns 只认 handler 顶层字面量返回）。
    biz: date | None = None
    try:
        biz = date(int(raw_date[:4]), int(raw_date[4:6]), int(raw_date[6:]))
    except ValueError:
        biz = None
    if biz is None:
        return None
    return BatchKey(batch=batch, biz_date=biz, slot=slot, source="recorded")


def read_recorded_heartbeat(data_dir: Path | str | None, batch: str) -> dict[str, Any] | None:
    """读某批**最后一次落盘**的心跳载荷；读不出**一律 ``None``**（不抛、不猜）。

    ⚠ **语义边界（必读）**：心跳是**终态覆盖写**（``write_heartbeat`` 原子替换），
    没有 run 计数、没有水位、没有「已提交」标记 ⇒ 本函数拿到的是
    「**该批最后一次运行留下的记录**」，**不是**「上游已提交批次」的保证。
    与 SPEC §8.1「缺上游已提交批次不静默取最新输入」的**拦截面**不是一回事
    （拦截面属行为变更，需域裁决 + 真实周期验证后另行立项）。

    ``data_dir=None`` 与写侧同款：回退 ``heartbeat._default_data_dir()``（读写对称）。
    """
    # 「读不出一律 None」承诺不变；except 内只置状态、统一走函数出口（失败路径
    # 与正常路径同屏，也避免 fail-open 计数形态）。
    payload: dict[str, Any] | None = None
    try:
        # 目录解析也在 try 内（独立复核 V4）：`heartbeat_dir(None/非路径)` 的 TypeError
        # 必须与 json 读取同层被吸收，否则「读侧不抛」的承诺在非路径 data_dir 上失效。
        path = heartbeat_dir(data_dir) / f"{batch}.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        payload = None
    return payload if isinstance(payload, dict) else None


def read_recorded_batch_key(data_dir: Path | str | None, batch: str) -> BatchKey | None:
    """读某批**最后记录**的批键（= 心跳载荷里的 ``batch_key``）；读不出返回 ``None``。"""
    payload = read_recorded_heartbeat(data_dir, batch)
    if payload is None:
        return None
    raw = payload.get("batch_key")
    if not isinstance(raw, str):
        return None
    return parse_batch_key(raw)


def batch_key_fields(
    batch: str, data_dir: Path | str | None = None, *, today: date | None = None
) -> dict[str, Any]:
    """批业务键的**写入侧字段**（含上游记录观测）—— 各批入口的**一行收口**。

    这是**唯一实现**。生产调用方包括 `run_batch._write_heartbeat` 与非 `run_batch` 入口
    （`auction` / `auction_full` / `call_auction` / `live` / `thermo_intra` /
    `mc_series` / `mc_report`），以及 paper 主跑和 auction 链尾主写。
    paper 恢复批明确不写；mc_pipeline 链及 ebb 入口仍按既有登记边界处理。

    ``today`` 透传批入口已经确定的语义日（含历史补算），缺省保留时钟口径；
    心跳写入时刻仍由写侧记录，不拿写入时刻替代业务日。

    产出：
    - ``batch_key``：规范键 ``YYYYMMDD:<slot>:<batch>``（**不含启动时刻**）；
    - ``batch_key_source``：唯一生成者标识（= TOML `batch_key_source` 的取值）；
    - ``upstreams``：**多上游观测数组**（按 :data:`BATCH_UPSTREAMS`），每项 =
      ``{batch, relation ∈ {same_day, other_day, no_record}, expected_day ∈ {same, prev},
      ok, degraded, date, ts}`` —— **纯观测**，不是 epoch 对齐判定。

    ⚠ **拦截面 A（仅告警，不拦截，2026-10-01 裁决落地）**：上游**未提交**时本函数记
    ``logger.warning`` —— 四种**真信号**：① ``no_record``（上游从未落盘）；② ``ok=False``
    （上游最后一次运行失败）；③ 期望同业务日却读到上一业务日（``expected=same`` 且
    ``relation=other_day``）；④ 「月/季批 ← 周批」prev 边的**产出窗滞后**（20261003 审计
    F-22 修复的对偶面：周批上游错过最近一个周五产出窗，如心跳停在两周前 —— ``prev``
    期望去掉的是跨频正常态的假告警，不是放弃滞后检测，真信号不丢）。**去噪**：期望
    `prev` 的跨日边（如 `preopen` 07:30 读昨日 afterclose）读到 `other_day` 是**设计内**，
    不告警；`prev` 期望读到 `same` 更不告警；④ 之外的 prev 边（`preopen` / `preauction` /
    `st_core` / `paper_lt` / `mt_catalyst`）维持既有行为，不新增滞后告警。

    ⚠ **绝不改退出码（观测纪律）**：本函数整体被 try/except 包裹，任何异常一律吞掉并
    返回 ``{}``（心跳照常写、只是不带观测字段）。这是接进**无 try/except 的钱侧入口**
    （如 `fullmarket_auction_snapshot` 的 `main` 会把异常变成 rc=2）的先决条件 ——
    观测字段永远不允许成为退出码漂移的来源。
    """
    # 观测字段绝不改退出码：except 内只留痕，观测统一走函数出口返回 ——
    # 「任何异常吞掉返回 {}」承诺不变（失败路径与正常路径同屏，也避免 fail-open 计数形态）。
    fields: dict[str, Any] = {}
    try:
        # 时段槽已裁决（2026-09-30 用户「以乙为准」）：按批名查 BATCH_SNAPSHOT_SLOT，
        # 未点名回落 RUN_SLOT —— 确定性查表，非 V6 批评的「静默忽略形参」假层。
        key = resolve_batch_key(batch, slot=batch_snapshot_slot(batch), today=today)
        upstreams: list[dict[str, Any]] = []
        for upstream_batch, expected_day in BATCH_UPSTREAMS.get(batch, ()):
            payload = read_recorded_heartbeat(data_dir, upstream_batch) or {}
            # 一次原子快照内取键与健康状态，避免并发替换把两轮记录拼接。
            raw_key = payload.get("batch_key")
            upstream_key = parse_batch_key(raw_key) if isinstance(raw_key, str) else None
            rel = upstream_recorded_day_relation(key, upstream_key)["relation"]
            upstreams.append(
                {
                    "batch": upstream_batch,
                    "relation": rel,
                    "expected_day": expected_day,
                    "ok": payload.get("ok"),
                    "degraded": payload.get("degraded"),
                    "date": payload.get("date"),
                    "ts": payload.get("ts"),
                }
            )
            # 拦截面 A：只对**真信号**告警（不拦截、不改退出码）。
            if rel == "no_record":
                logger.warning(
                    "批键观测[拦截面A]: 批 %s 的上游 %s 无任何落盘记录（可能从未运行）",
                    batch,
                    upstream_batch,
                )
            elif payload.get("ok") is False:
                logger.warning(
                    "批键观测[拦截面A]: 批 %s 的上游 %s 最后一次运行失败: %s",
                    batch,
                    upstream_batch,
                    payload.get("message"),
                )
            elif expected_day == "same" and rel == "other_day":
                logger.warning(
                    "批键观测[拦截面A]: 批 %s 的上游 %s 业务日滞后（期望同业务日，实际为上一业务日）",
                    batch,
                    upstream_batch,
                )
            elif (
                expected_day == "prev"
                and rel == "other_day"
                and (batch, upstream_batch) in _WEEKLY_UPSTREAM_PREV_EDGES
            ):
                # F-22 修复的对偶面：prev 期望去掉的是「跨频正常态」（月/季批跑日读
                # 上周五记录）的假告警，不是放弃滞后检测 —— 周批上游错过「最近一个
                # 周五产出窗」仍是真信号。期望锚点只判「上游是否早于最近周五」，
                # 上游更新（同周五当日已产出/未来日）一概不在此告警（未来日另见
                # F-32 登记，不在本面处理）。
                due = _latest_weekly_upstream_day(key.biz_date)
                if upstream_key is not None and upstream_key.biz_date < due:
                    logger.warning(
                        "批键观测[拦截面A]: 批 %s 的上游 %s 业务日滞后"
                        "（期望最近周批产出窗 %s，实际为 %s）",
                        batch,
                        upstream_batch,
                        due.isoformat(),
                        upstream_key.biz_date.isoformat(),
                    )
        fields = {
            "batch_key": key.key,
            "batch_key_source": BATCH_KEY_SOURCE,
            "upstreams": upstreams,
        }
    except Exception as e:
        logger.debug("批键观测字段装配失败（non-fatal，返回 {}）: %s", e)
    return fields


def upstream_recorded_day_relation(expected: BatchKey, upstream: BatchKey | None) -> dict[str, Any]:
    """**上游最后记录的业务日**与下游期望业务日的关系 —— **纯观测，不是 epoch 对齐判定**。

    ``relation``：``same_day`` / ``other_day`` / ``no_record``（上游无任何记录）。

    ⚠ **命名刻意避开 "aligned/mismatch"**（2026-09-30 独立核验 P2-2/P2-3/P3-4）：
    旧命名会被读成「上游**已提交批次**与本批 epoch 对齐」，事实只是
    「某批**最后一次运行**的记录，其业务日是否与本批同日」。三处差别：
    ① 不看上游成败（心跳里的 `ok/degraded` 由调用方另取）；② 同日多次运行同键不可区分（无水位）；
    ③ **不比对时段快照** —— 真正的 epoch 消费在 ``pool_universe_provider`` 的同日池文件
    （且 ``lt_core`` 有跨日有效期语义）⇒ **不得**据此判「epoch 对不对」。

    业务日相同**不代表**输入正确；不同**也不代表**异常（``preopen`` 窗口的设计内参照
    就是**昨天**的 afterclose，见 :data:`BATCH_WINDOWS`）。
    """
    expected_date = expected.biz_date.isoformat()
    if upstream is None:
        return {
            "relation": "no_record",
            "expected_date": expected_date,
            "expected_batch": expected.batch,
            "upstream_batch_key": None,
        }
    return {
        "relation": "same_day" if upstream.biz_date == expected.biz_date else "other_day",
        "expected_date": expected_date,
        "expected_batch": expected.batch,
        "upstream_batch_key": upstream.key,
        "upstream_date": upstream.biz_date.isoformat(),
        "upstream_batch": upstream.batch,
        "upstream_slot": upstream.slot,
    }


def resolve_batch_key(
    batch: str,
    *,
    slot: str,
    biz_date: date | None = None,
    today: date | None = None,
    now: datetime | None = None,
) -> BatchKey:
    """``(批名, 业务日, 时段槽) -> BatchKey`` —— SPEC §8.1 要求的**唯一生成者**。

    日期来源由调用方显式决定，两种口径都在用，**不得隐式混用**：

    - **时钟口径**（st/bc/ms/lt 批入口）：不传 ``biz_date``，由 :func:`business_day`
      取日历日；测试/回放可传 ``today``。结果 ``source="clock"``。
    - **数据口径**（mt：写入侧 ``next_trading_day`` 预生成的「次日」，见其 债-F01 注记）：
      调用方把数据里读到的日期**显式**传进来（``biz_date=dates[-1]``），
      本函数不猜、不覆盖。结果 ``source="data"``。

    ``slot`` 是**必填**关键字参数（2026-09-30 独立核验后收紧）：原先默认 ``RUN_SLOT``
    会让「忘了给时段」这件错事产出**合法但语义错**的 key —— 与「未知槽 fail-closed」的
    严格姿态自相矛盾。取值限于 :data:`BATCH_SLOTS`（= pool_contract S0–S4 的
    `overnight`/`preauction`/`auction`/`open`/`close` + `run`，**乙词汇**，2026-09-30
    裁决「以乙为准」），未知槽抛 ``ValueError``。
    """
    if not batch:
        raise ValueError("batch 不得为空")
    if slot not in BATCH_SLOTS:
        raise ValueError(f"未知批时段槽 {slot!r}; 合法值 = {BATCH_SLOTS}")
    resolved = biz_date or business_day(today, now=now)
    return BatchKey(
        batch=batch,
        biz_date=resolved,
        slot=slot,
        source="data" if biz_date is not None else "clock",
    )


def source_of(source_id: str) -> SourceSpec:
    """按 source_id 取注册项; 未知名抛 KeyError."""
    return SOURCES[source_id]


def active_sources() -> list[SourceSpec]:
    """全部 active 源 (注册顺序)."""
    return [spec for spec in SOURCES.values() if spec.status == "active"]


def in_shadow(source_id: str, today: date, extra_shadow: Iterable[str] = ()) -> bool:
    """源是否处于 shadow 观察期 (§14.1): 注册表 shadow_until 未到期, 或在
    运行时名单 (env 注入, 如新源上线前观察)。期内只记健康度不进下游。"""
    if source_id in set(extra_shadow):
        return True
    spec = SOURCES.get(source_id)
    if spec is not None and spec.shadow_until:
        return today.isoformat() <= spec.shadow_until
    return False


def authority_for(vendor: str, default: float) -> float:
    """来源名 → 权威分 (子串包含匹配, 与 news_impact 原口径一致:
    「财联社电报」命中「财联社」); 未知名返回 default."""
    v = (vendor or "").strip()
    for name, score in AUTHORITY_BY_VENDOR.items():
        if name in v:
            return score
    return default


_T = TypeVar("_T")


def retry_call(spec: SourceSpec, fn: Callable[[], _T]) -> _T:
    """按 spec.retry 策略调用无参函数 fn.

    - none: 直接调用一次, 失败原样抛出.
    - fixed3: 固定 1s 间隔, 最多 3 次; 全部失败后原样抛出最后一次异常.
    - polite: 指数退避 0.5s*2^n + ±30% 抖动, 最多 5 次; 404 也退避;
      全部失败后原样抛出最后一次异常.
    """
    if spec.retry == "none":
        return fn()
    if spec.retry == "fixed3":
        policy = RetryPolicy(max_attempts=3, base_delay=1.0, backoff_factor=1.0, jitter=False)
    elif spec.retry == "polite":
        policy = RetryPolicy(max_attempts=5, base_delay=0.5, backoff_factor=2.0, jitter=True)
    else:
        raise ValueError(f"未知 retry 策略: {spec.retry!r} (受控枚举 {sorted(RETRY_POLICIES)})")
    # 债-07/I-P1-01 收敛: 委托 RetryPolicy 权威件 (指数+抖动+max 语义同源);
    # 抖动口径按权威件 [0.5x,1.0x] (原自建 ±30% 双向), 防风暴方向一致
    failed = 0
    while True:
        try:
            return fn()
        except Exception:
            failed += 1
            if failed >= policy.max_attempts:
                raise  # 重试耗尽: 原样抛出 (保留原异常对象与 traceback)
            time.sleep(policy.delay_for_attempt(failed))


def extra_json_for(spec: SourceSpec, extra: dict | None) -> dict:
    """extra 白名单落库 (采集 SPEC §8.3): 只收注册表 extra_fields 声明键,
    doc_type 走独立列不重复收; 无命中返回 {} (防膨胀).
    """
    if not extra or not spec.extra_fields:
        return {}
    return {k: extra[k] for k in spec.extra_fields if k in extra and k != "doc_type"}


def is_retired(source_id: str) -> bool:
    """source_id 对应源是否已退役 (status=retired); 未知 id 抛 KeyError."""
    return source_of(source_id).status == "retired"


__all__ = [
    "SourceSpec",
    "in_shadow",
    "CATEGORIES",
    "CHANNELS",
    "FREQUENCIES",
    "INCREMENTAL_MODES",
    "BACKFILL_LEVELS",
    "DOC_TYPES",
    "RETRY_POLICIES",
    "STATUSES",
    "SOURCES",
    "AUTHORITY_BY_VENDOR",
    "URL_SCHEME_SID",
    "URL_HOST_SID",
    "sid_from_url",
    "BATCH_WINDOWS",
    "BATCH_EFFECTIVE",
    "BATCH_KEY_SOURCE",
    "BATCH_SLOTS",
    "BATCH_SNAPSHOT_SLOT",
    "BATCH_UPSTREAMS",
    "RUN_SLOT",
    "BatchKey",
    "business_day",
    "resolve_batch_key",
    "HEARTBEAT_SUBDIR",
    "parse_batch_key",
    "read_recorded_batch_key",
    "read_recorded_heartbeat",
    "batch_key_fields",
    "batch_snapshot_slot",
    "upstream_recorded_day_relation",
    "heartbeat_dir",
    "source_of",
    "active_sources",
    "authority_for",
    "retry_call",
    "extra_json_for",
    "is_retired",
]
