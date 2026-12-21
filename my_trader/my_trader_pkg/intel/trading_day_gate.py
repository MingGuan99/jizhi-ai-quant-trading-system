"""批级 / 源级交易日闸 (2026-10-06 普查 #2/#3, 严重度 高: 数据正确性).

## 问题 (只读复核见 PR 描述)

1. **批入口无交易日闸**: ``schtasks`` 的 intel 批一律注册 ``days=MON..FRI``,
   周中法定节假日照触发脚本。``run_batch`` 各批只在**批内**各自补闸 (十处以上
   分散实现), 新批/漏补即静默照跑: 2026-10-01/02/05 (国庆休市) ``afterclose``
   / ``preopen`` / ``preauction`` / ``irm_full`` 全量运行并落库。
2. **无日期参数源跨日盖章**: ``hot_rank`` / ``lhb_yybph`` / ``pbc_omo`` 三类接口
   **无日期参数** (注册表已声明 ``backfill=L3`` = 仅当日截面、历史不可回溯), 但
   fetcher 把**传入业务日**写进 ``url`` ⇒ 同一份截面在长假每一天都生成新的
   ``doc_id``, 被盖上 10-01 / 10-02 / 10-05 的新日期 = 伪造 PIT 截面序列。
   实证 (生产库只读): ``lhb_yybph`` 10-01=815 / 10-02=796 / 10-05=719 行标题
   100% 命中 09-30; ``pbc_omo`` 同一份「公开市场业务交易公告 [2026]第192号」
   被盖章 09-30/10-01/10-02/10-05 四行。

## 判据 (为什么停这些、不停那些)

**A 类「交易日截面批」→ 停**: 产出主键是业务日, 且该产出的**定义**就是该交易日
行情派生的截面/状态/信号 (非交易日不存在该截面); 输入全部来自按交易日刻度的
本地行情/池数据, 无任何「非交易日仍在变化」的外部通道 ⇒ 停跑既无假数据也不丢
真实更新。

**B 类「非交易日仍产真实更新」→ 照跑**: 外部新闻/公告/外盘/人工投喂通道
(假日照发)。一刀切停批会真丢数据 (实证: 10-01 ``gov_flash`` 1,661 行、
``jin10`` 1,555 行均为假日真新闻)。

**C 类「只读 / 巡检 / 治理 / 报告 / 回补」→ 照跑**: 聚合既有历史或只写报告/
心跳/安全侧除名, 非交易日跑只空转、不产生假日截面。

**D 类「无日期窗口的全量重扫」→ 停**: 每次运行重扫全量且 ``doc_id`` 幂等,
非交易日新增≈0 ⇒ 停跑零丢失, 纯省上游往返与 raw 磁盘 (实证: ``irm_full``
10-01 拉 105,679 行 / 归档 88 MB → 新增 documents 4 行; 10-02 拉 104,455 行
→ 新增 0 行)。

**L3 截面源闸**: 判据 = 注册表 ``backfill == "L3"``**且**该源位于 afterclose
取数循环内**且**接口无日期参数 (截面恒为「当前时点」)。非交易日无当日截面 ⇒
不得盖章。未分类即由 ``tests/test_intel_trading_day_gate_20261006.py`` 红
(见 ``CROSS_SECTION_EXEMPT``)。

## 权威来源 (不新造日历)

交易日判定**唯一权威** = :func:`my_trader_pkg.market.trading_session.is_trading_day`
(与 ``theme_intensity`` / ``_collect_ths`` / ``market_data_sync._gate_date`` 同源),
本模块只做**策略判定**, 不含任何日历算术。降级口径沿用采集面既有约定
**fail-open** (日历不可用 ⇒ 照跑, 不因日历故障停掉全部采集); 越界降级另由
``trading_session.calendar_degraded_for`` 显式打标并 warning 留痕。
"""

from __future__ import annotations

import datetime as _dt
import logging
from datetime import date
from typing import Final, Literal

logger = logging.getLogger("intel.trading_day_gate")

BatchPolicy = Literal["run", "skip", "defer"]

POLICY_RUN: Final[BatchPolicy] = "run"
POLICY_SKIP: Final[BatchPolicy] = "skip"
#: 批内已有**正确**的非交易日自闸 (ok=True + 显式 ``skipped`` 标记 + 零假日截面):
#: 入口闸**不介入** —— 抢跑会降低留痕颗粒度 (批内消息带链切片/覆盖率/数据来源日
#: 等细节) 并改变已裁决的 CLI 行为, 属**降级**而非修复。
POLICY_DEFER: Final[BatchPolicy] = "defer"

#: 闸的判定日 (批开始时的业务日) 的盘中午间锚点 —— 与仓内 `is_trading_day`
#: 调用点同款 (取 12:00 而非 00:00, 避免跨日界语义歧义)。
_GATE_HOUR: Final[int] = 12

# ---- 批级策略表 (A/B/C/D 四类判据见模块 docstring) --------------------------
#: 批名 → (策略, 判据留痕)。**批面 = ``run_batch._BATCHES``**: 本闸的唯一调用点是
#: ``run_batch.main`` 的 ``td_gate.batch_skip_reason(args.batch, ...)``, 而
#: ``args.batch`` 取值域就是该批表 ⇒ 本表只登记**会经批入口**的批名。**完整性由
#: tests 机械钉住**: 批面内任一未登记批即红 (`unclassified_batches`), 防「新增批
#: 未分类即静默照跑」。同域但**独立入口**的批任务另见 `NON_ENTRY_BATCHES` ——
#: 2026-10-06 生产实测 ``unclassified_batches(('universe','preopen','live',
#: 'afterclose'))`` 返回 ``('live',)``: 原口径只钉 ``_BATCHES``, 而 `live` 是独立
#: 入口的采集批 ⇒ "48 批全覆盖" 的说法漏 1 批、且该批实际 fail-open。
BATCH_POLICY: Final[dict[str, tuple[BatchPolicy, str]]] = {
    # ---- B 类: 外部新闻/公告/政策通道 (假日照发, 停=真丢数据) ----
    "afterclose": (POLICY_RUN, "B: 公告+纪要+政策新闻外部通道 (假日照发)"),
    "preopen": (POLICY_RUN, "B: 央媒/快讯/公告补采外部通道 (假日照发)"),
    "preauction": (POLICY_RUN, "B: 金十快讯滚动流 (假日照发; 衰减已由债-24 按交易日结算)"),
    "gov_watch": (POLICY_RUN, "B: 政务官网巡检 30min 节拍 (假日通稿照发)"),
    # ---- C 类: 只读 / 巡检 / 治理 / 报告 / 安全侧 ----
    "validate": (POLICY_RUN, "C: 只读池增益验证报告"),
    "calibrate": (POLICY_RUN, "C: 只读权重/阈值标定报告"),
    "weekly_validate": (POLICY_RUN, "C: 只读周度验证报告"),
    "cohort": (POLICY_RUN, "C: 只读淘汰 cohort 统计"),
    "layer_validate": (POLICY_RUN, "C: 只读分层验证周报"),
    "attribution_reconcile": (POLICY_RUN, "C: 只读归因对账/缺口探测/事件标定"),
    "census": (POLICY_RUN, "C: 只读现役策略普查 (不改 registry)"),
    "promotion_feed": (POLICY_RUN, "C: 只读晋级喂数评估 (只评估不晋级)"),
    "gate0910": (POLICY_RUN, "C: 安全侧 09:10 利空除名闸 (只减不增; 假日空转)"),
    "st_backfill": (
        POLICY_RUN,
        "C: 手工/研究语义, 不注册调度; 历史日拒收, 回补走 intel/st/historical_backfill",
    ),
    "overnight": (POLICY_RUN, "C: Phase 2 桩 (仅写心跳)"),
    # 泳道复核/验证/月度评审: 聚合既有历史样本, 样本不足诚实降级; 停跑会让
    # 「报告断档」被误读成「无样本」, 故照跑。
    "lt_sector": (POLICY_RUN, "C: 长线赛道评级 (季度种子 + 既有题材面)"),
    "lt_review": (POLICY_RUN, "C: 长线到期复核 (读既有假设, 非当日截面)"),
    "lt_core": (POLICY_RUN, "C: 长线核心池建议报告"),
    "lt_validate": (POLICY_RUN, "C: 长线分层验证周报"),
    "lt_promote": (POLICY_RUN, "C: 长线月度晋级建议 (只出建议, 人工双签)"),
    "mt_review": (POLICY_RUN, "C: 中线到期复核报告"),
    "mt_core": (POLICY_RUN, "C: 中线核心池重评建议"),
    "mt_validate": (POLICY_RUN, "C: 中线验证周报"),
    "ms_review": (POLICY_RUN, "C: 中短线五维快评报告"),
    "ms_validate": (POLICY_RUN, "C: 中短线验证周报"),
    "st_review": (POLICY_RUN, "C: 短线深度研究报告"),
    "st_core": (POLICY_RUN, "C: 短线盘前作战清单 (读既有 st_env, 非当日截面)"),
    "st_validate": (POLICY_RUN, "C: 短线验证周报"),
    "bc_validate": (POLICY_RUN, "C: 爱在冰川验证周报"),
    "bc_review": (POLICY_RUN, "C: 爱在冰川盘前复核 (自带非交易日早退留痕)"),
    "bc_research": (POLICY_RUN, "C: 爱在冰川深度研究 (自带非交易日早退留痕)"),
    # 盘前池刷新读 D 日已封存行情包重跑既有 lane scan，非当日外部截面 ⇒ C 类照跑。
    "preopen_pool_refresh": (
        POLICY_RUN,
        "C: 盘前池刷新读 D 日已封存产物重跑既有 lane scan (非当日外部截面, 自带严格交易日历 fail-closed)",
    ),
    "st_monthly_review": (POLICY_RUN, "C: 短线月度晋审批报告"),
    "ms_monthly_review": (POLICY_RUN, "C: 中短线月度晋审批报告"),
    "bc_monthly_review": (POLICY_RUN, "C: 爱在冰川月度晋审批报告"),
    # ---- A 类: 交易日截面批 (非交易日不存在该截面) ----
    # 停跑依据统一为: **假日跑产生假截面 (或假日无输入的空转) + 当前信号形态为
    # 「无闸」或「假红」**。批内已有正确自闸者不在此列 (见下方 POLICY_DEFER 段)。
    "universe": (POLICY_SKIP, "A: 可投域快照 = 当日收盘行情派生 (假日实测 ok=False 假红)"),
    "thermometer": (
        POLICY_SKIP,
        "A: 温度计读数 = 当日 1d 收盘截面 (假日实测 ok=False/degraded 假红)",
    ),
    "ms_scan": (POLICY_SKIP, "A: 中短线盘后信号 (批内已自带闸但记 ok=False 假红)"),
    "ms_trend": (POLICY_SKIP, "A: 中短线趋势初筛 (依赖当日可投域)"),
    "st_scan": (POLICY_SKIP, "A: 短线涨停生态评分 (批内已自带闸但记 ok=False 假红)"),
    "bc_scan": (POLICY_SKIP, "A: 爱在冰川初筛 (批内已自带闸但记 ok=False 假红)"),
    "lt_scan": (POLICY_SKIP, "A: 长线初筛 (依赖当日可投域)"),
    "mt_scan": (POLICY_SKIP, "A: 中线初筛 (依赖当日行情数据面)"),
    "mt_catalyst": (POLICY_SKIP, "A: 催化剂信号日批 (信号日=交易日; 假日重派生同一集合)"),
    "reconcile": (POLICY_SKIP, "A: 当日成交核对 (假日实测 degraded=True 假红, 行情不可得)"),
    # ---- D 类: 无日期窗口的全量重扫 ----
    "irm_full": (POLICY_SKIP, "D: 全市场全量重扫 (幂等 doc_id; 非交易日新增≈0, 停跑零丢失)"),
    # ---- 批内已有正确自闸 (入口闸不介入, 只登记以免被误判为漏分类) ----
    "intensity": (
        POLICY_DEFER,
        "批内闸已正确: ok=True + skipped=non_trading_day + chain_map 切片不落 (含数据源日留痕)",
    ),
    "market_state": (POLICY_DEFER, "批内闸已正确: 非交易日跳过 + 明示 schtasks 周中假期照触发"),
    "market_data_sync": (POLICY_DEFER, "批内闸已正确: _gate_date 判非交易日 + ok=True 留痕"),
    "pool_series": (POLICY_DEFER, "批内闸已正确: _is_business_day 判非业务日 + ok=True 留痕"),
}

# ---- 批面外: 同域但**不经批入口**的采集批任务 (具名 + 机械可证) ---------------
#: 批名 → (若经批入口应得的策略, 判据留痕)。**不塞进 ``BATCH_POLICY``**: 那会给
#: 一张永不生效的判定表 (无调用点), 也让「批面无未登记批」这条判据的边界变模糊 ——
#: 正确做法是**说明它不在批面内**, 并让该判据只在批面内成立。
#:
#: 登记口径 (每条必须两条都**机械可证**, 由完整性钉逐条复算, 任一漂移即红):
#:   ① ``configs/scheduled_tasks.toml`` 的运行合同 ``runtime.entry``
#:      ≠ ``my_trader_pkg.intel.run_batch`` (入口自证: 命令行不是 ``run_batch
#:      --batch <name>`` ⇒ 批入口闸不可达);
#:   ② 批名 ∉ ``run_batch._BATCHES``。
#: 两条一旦不再成立 ⇒ 该批**已进批面**, 必须移入 ``BATCH_POLICY`` 重新归类。
#: **批面外全清单三态** (2026-10-06 补, 防「同一类缺口下一轮普查再报一次」): 本表
#: (已登记) ∪ ``NON_ENTRY_EXEMPT`` (无需登记, 逐条判据) ∪ ``NON_ENTRY_PENDING``
#: (待裁决, 逐条判据) = ``configs/scheduled_tasks.toml`` 里**全部** ``intel_tasks/``
#: 命名空间、``runtime.entry`` ≠ 批入口的任务。候选集由 TOML 现算 (不存第二份清单),
#: 三表并起来漏一个即由完备性钉红 ⇒ 新增同类独立入口不可能静默。
#: **2026-10-06 本轮收口**: 原 9 项待裁决 (形态 A 3 / B 4 / C 2) 全部处置后移入本表
#: ⇒ 三态现为 已登记 13 / 无需登记 27 / 待裁决 0 = TOML 批面外全集 40 (与普查枚举一致;
#: 2026-11-29 MS-06b 补登 ms_lhb_recheck / ms_lhb_recheck_nextday 两条独立入口)。
#: 策略一律 ``POLICY_RUN`` (照跑, 不得被闸拦): 这些任务自带**更细的时段自闸**
#: (盘中扫描按交易时段), 入口抢跑只会把「自有自闸 + 心跳留痕」换成粗糙的入口跳过。
NON_ENTRY_BATCHES: Final[dict[str, tuple[BatchPolicy, str]]] = {
    # B/C 类同判据: 持续盘中扫描 (外部快讯滚动流), 非「该交易日截面」批; 非交易日
    # 无信息时段 ⇒ 任务自退空转, 不产生假日截面, 停跑亦无意义。
    "live": (
        POLICY_RUN,
        "B/C: 持续盘中快讯扫描 (外部通道), 非当日截面批; 独立入口 `pythonw -m "
        "my_trader_pkg.intel.live_scan` (注册器 _AUX_BATS 注释明示「非 run_batch 任务」; "
        "TOML tasks.mynautilustrader_intel_live.runtime.entry = my_trader_pkg.intel.live_scan) "
        "⇒ 不经批入口; 非交易日由 live_scan.main 的 in_info_session/should_scan → "
        "in_trading_session (与 trading_session.is_trading_day 同源权威) 自闸 + 落 skip 心跳",
    ),
    # A 类语义 (产物 = 当日**盘中**行情派生截面) + **自带正确自闸** ⇒ 按 ``POLICY_DEFER``
    # 判据「入口闸不介入」; 它在批面外 ⇒ 登记策略取 ``POLICY_RUN`` (与 ``live`` 同款)。
    # 形态与 `live` 同类 (独立入口 + 自带时段自闸), 2026-10-06 Lead 裁决「修类而非个例」
    # 一并登记 —— 否则下一轮普查会把同一个类再报一次。
    "thermo_intra": (
        POLICY_RUN,
        "A(自带正确自闸): 盘中温度计战术层分钟快照 = 当日盘中行情派生截面 (非交易日不存在"
        "该截面), 但任务自带**同源单源日历**自闸 ⇒ 入口抢跑只会把「自带自闸 + skip 心跳」"
        "换成粗糙的入口跳过 (见 POLICY_DEFER 判据); 独立入口 `pythonw -m "
        "my_trader_pkg.intel.thermo_intraday` (注册器 _AUX_BATS 自述「非交易时段脚本内部"
        "自退; 与 live 同款 bat + wscript 包装」= scripts/register_intel_scheduled_tasks.py"
        ":288-289, 注册块同 :798-799; TOML tasks.mynautilustrader_intel_thermo_intra"
        ".runtime.entry = my_trader_pkg.intel.thermo_intraday = configs/scheduled_tasks.toml"
        ":343) ⇒ 不经批入口; 非交易日由 thermo_intraday.main 的 is_trading_day(now) "
        "(thermo_intraday.py:813-817, 权威 = my_trader_pkg.market.trading_session, "
        "与 trading_day_gate 同源, 非第二套日历逻辑) 自退 + 落 heartbeat/thermo_intra.json "
        "的 skip 心跳",
    ),
    # ---- 2026-10-06 形态 A (入口零守卫) 修复后登记 -----------------------------
    # 修前实证 (生产数据目录**只读**盘点, 非交易日分区): auction/ 20261001/1002/1005/1006
    # 四枚 Parquet 的 tick_timetag 全为 20260930 (= 节前最后交易日的陈旧行情) ⇒
    # 「假日日期 + 陈旧行情」污染回测资产 (retention.py 明示 auction/ 与 auction_full/
    # 是「竞价行情逐日积累的历史资产」, 禁删 ⇒ 污染不可逆, 只能停止继续写入)。
    # 修法: 入口**写盘前**接 `intraday_skip_reason` (权威 trading_session.is_trading_day,
    # 与 trading_day_gate 同源), 非交易日不采集不落盘 + 留痕带 `non_trading_day`。
    # 修后形态与 live / thermo_intra 同款 (自带正确自闸 + skip 留痕) ⇒ 入口闸不介入。
    "auction": (
        POLICY_RUN,
        "A(本轮补内部自闸): 9:15-9:26 每 3s 竞价快照落 Parquet (scripts/"
        "auction_snapshot_worker.py `run_worker` 采样段与 Parquet 落盘段); 独立入口 "
        '`"{root}\\scripts\\auction_snapshot_worker.py"` (注册器 _AUX_BATS, '
        "scripts/register_intel_scheduled_tasks.py:256; TOML "
        "tasks.mynautilustrader_intel_auction.runtime.entry) ⇒ 不经批入口; 修前零守卫 "
        "(全文件无 is_trading_day/trading_session 命中), 修后在采样前接 "
        "intraday_skip_reason ⇒ 非交易日不采集不落盘 + heartbeat/auction.json 带 "
        "skipped=non_trading_day (与 run_batch 入口闸同词)",
    ),
    "auction_full": (
        POLICY_RUN,
        "A(本轮补内部自闸): 09:25 全市场 (≈5215 只) 竞价快照落 Parquet (scripts/"
        "fullmarket_auction_snapshot.py `run_snapshot` 落盘段); 独立入口 "
        '`"{root}\\scripts\\fullmarket_auction_snapshot.py"` (注册器 '
        "scripts/register_fullmarket_auction_task.py:45-46; TOML "
        "tasks.mynautilustrader_auction_full.runtime.entry) ⇒ 不经批入口; 修前零守卫 "
        "(假日除 20261001/1002/1005/1006 外, 20260906 周日亦有分区); 修后非交易日 "
        "不触 xtquant、不落盘 + heartbeat/auction_full.json 带 "
        "skipped=non_trading_day",
    ),
    "ebb_minute_loop": (
        POLICY_RUN,
        "A(本轮补内部自闸): 9:31-9:35 逐分钟初级池 + 中级池 + 纸面成交报告 "
        "(my_trader_pkg/intel/ebb/minute_loop.py `run_minute_loop` → "
        "ebb_primary_pool_<d>_<minute>.json / minute_loop_<d>.json / "
        "minute_loop_report_<d>.md); 独立入口 `-m my_trader_pkg.intel.ebb.minute_loop` "
        "(scripts/register_ebb_tasks.py:86-89; TOML "
        "tasks.mynautilustrader_ebb_minute_loop.runtime.entry) ⇒ 不经批入口; 修前零守卫 "
        "(ebb_pipeline 的 tick_fresh 探针只护 rank_scan, minute_loop 直调 "
        "fetch_0935_rank/build_primary_pool 绕过该守卫 —— 假日实证 20 枚 "
        "ebb_primary_pool_* 落盘), 修后非交易日不落任何产物 + minute_loop_skip_<d>.json "
        "带 non_trading_day",
    ),
    # ---- 2026-10-06 形态 B (守卫 = 行情陈旧探针) 升级后登记 ---------------------
    # 四项的修前守卫都**自述**为「节假日守卫」(见各条引文) ⇒ 是**替代**了日历判定。
    # 按 Lead 裁决「并存不替换」: 日历闸 (假日判定) 由 intraday_skip_reason 补上,
    # `tick_fresh` **保留**为「数据陈旧」探针 —— 两者职责不同 (假日无当日截面
    # vs 交易日行情延迟/源未推), 混用会让其中一个失效 (假日靠行情可得性反推,
    # 上游一挂就把交易日误判休市; 反之陈旧探针无法表达「今天是假日」)。
    "auction_pipeline": (
        POLICY_RUN,
        "B(本轮补日历闸): 竞价池链 5 段单链 (my_trader_pkg/intel/auction_pipeline.py, "
        "首段 auction_rank.main → run_auction_rank 的 `_tick_fresh` 探针自退, "
        "auction_rank.py 该探针 docstring 原文「节假日守卫: 探针 tick timetag 日期非今日 → "
        "陈旧行情 (休市), 拒绝产出」= **替代**了假日判定); 独立入口 "
        "`-m my_trader_pkg.intel.auction_pipeline` (注册器 _AUCTION_PIPELINE_BAT, "
        "scripts/register_intel_scheduled_tasks.py:404-407; TOML "
        "tasks.mynautilustrader_intel_auction_pipeline.runtime.entry) ⇒ 不经批入口; "
        "修后在 _tick_fresh 之前接日历闸 (note=non_trading_day 留痕), 探针保留",
    ),
    "call_auction": (
        POLICY_RUN,
        "B(本轮补日历闸): 集合竞价三级池 (my_trader_pkg/intel/call_auction_pool.py "
        "`run_call_auction_pipeline` 的 `_tick_fresh` 自退, 该处 docstring 原文"
        "「节假日 (探针 tick 非今日) 诚实跳过」+ 注册器自述「休市探针自退写 skip 心跳 "
        "(与 live/thermo_intra 同款内部自停语义)」(register_intel_scheduled_tasks.py:"
        "293-296) = **替代**了假日判定); 独立入口 "
        "`-m my_trader_pkg.intel.call_auction_pool` (同上 :296) ⇒ 不经批入口; "
        "修后在探针之前接日历闸 (reason=non_trading_day 写 skip 标记 + 心跳), 探针保留",
    ),
    "ebb_pipeline": (
        POLICY_RUN,
        "B(本轮补日历闸): ebb 初级池→D2→快速过滤→对比单链 "
        "(my_trader_pkg/intel/ebb_pipeline.py; 首段 rank_scan.main → run_rank_scan 的 "
        "rank_scan 模块 docstring 第 2 条原文「节假日守卫: 复用 auction_rank._tick_fresh "
        "探针 (tick timetag 非今日 = 休市/陈旧行情, 拒绝产出)」= **替代**了假日判定); "
        "独立入口 `-m my_trader_pkg.intel.ebb_pipeline` (scripts/register_ebb_tasks.py:"
        "75; TOML tasks.mynautilustrader_ebb_pipeline.runtime.entry) ⇒ 不经批入口; "
        "修后在探针之前 (replay_0935=False 的正常路径) 接日历闸, 探针保留",
    ),
    "mc_series": (
        POLICY_RUN,
        "B(本轮补日历闸): MC 五窗系列池快照 "
        "(my_trader_pkg/intel/momentum_confirm/series_worker.py; 模块 docstring 原文"
        "「非交易日/行情陈旧自退」, 实现是 auction_rank.tick_fresh 探针重试 3 次后写 "
        "note=stale_tick_not_trading_day = **替代**了假日判定); 独立入口 "
        "`-m my_trader_pkg.intel.momentum_confirm.series_worker` "
        "(scripts/register_momentum_confirm_tasks.py:86-89; TOML "
        "tasks.mynautilustrader_mc_series.runtime.entry) ⇒ 不经批入口; 修后在探针重试"
        "循环之前接日历闸 (note=non_trading_day 写 series_summary + 心跳), 探针保留",
    ),
    # ---- 2026-10-06 形态 C (同形同源) 登记 --------------------------------------
    # 与 live / thermo_intra **完全同形同源** (独立入口 + trading_session.is_trading_day
    # 自闸), 差别只在产物语义 ⇒ 按「修类不修个例」一并登记, 否则下一轮普查会把同一类
    # 缺口再报一次。
    "mc_pipeline": (
        POLICY_RUN,
        "C(同形同源, 自带正确自闸): MC 池链 primary→intermediate→advanced "
        "(my_trader_pkg/intel/momentum_confirm/pool_chain.py `_chain` 首行闸 "
        "`_is_trading_day(today)` → pool_chain.py:896-904 内 "
        "`trading_session.is_trading_day` (与 trading_day_gate 同源, 非第二套日历), "
        "非交易日写 mc_chain 心跳 note=not_trading_day 后 rc=0); 独立入口 "
        "`-m my_trader_pkg.intel.momentum_confirm.pool_chain chain` "
        "(scripts/register_momentum_confirm_tasks.py:78; TOML "
        "tasks.mynautilustrader_mc_pipeline.runtime.entry) ⇒ 不经批入口",
    ),
    "mc_launch": (
        POLICY_RUN,
        "C(同形同源, 自带正确自闸): MC 五户泳道拉起器非交易日拒拉 "
        "(my_trader_pkg/intel/momentum_confirm/launcher.py `launch_accounts` "
        "`is_trading_day(now)` → reason=weekend, 及 main 的 "
        "`is_trading_day(combine(today, 09:30))` → reason=not_trading_day; "
        "两处权威均为 my_trader_pkg.market.trading_session, launcher.py:59 模块级 import); "
        "独立入口 `-m my_trader_pkg.intel.momentum_confirm.launcher` "
        "(scripts/register_momentum_confirm_tasks.py:83; TOML "
        "tasks.mynautilustrader_mc_launch.runtime.entry) ⇒ 不经批入口",
    ),
    # ---- 2026-11-29: MS-06b 龙虎榜晚到重评 (同域独立入口 + 自带时段/交易日自闸) ----
    # 两任务共用模块入口 `-m my_trader_pkg.intel.ms.lhb_recheck` (以 --mode 区分), 均不经
    # 批入口; 在产出当日 ms 新代或旁路收据之前已先过自有闸 ⇒ 入口闸抢跑只会把
    # 「自有自闸 + 心跳留痕」降级成粗糙的入口跳过。
    "ms_lhb_recheck": (
        POLICY_RUN,
        "C(自带正确自闸, 2026-11-29 补登): 中短线龙虎榜晚到当日有界重评 "
        "(my_trader_pkg/intel/ms/lhb_recheck.py; run_lhb_recheck 首段 "
        "_same_day_window_open(current, day) 判 17:35–23:00 窗口, 窗口外 "
        "RESULT_WINDOW_CLOSED 早退且不发起爬取 — lhb_recheck.py:471-480); 独立入口 "
        "`-m my_trader_pkg.intel.ms.lhb_recheck --mode same-day` (TOML "
        "tasks.mynautilustrader_intel_ms_lhb_recheck.runtime.entry) ⇒ 不经批入口",
    ),
    "ms_lhb_recheck_nextday": (
        POLICY_RUN,
        "C(自带正确自闸, 2026-11-29 补登): 上一交易日批次日盘前只读补评 "
        "(my_trader_pkg/intel/ms/lhb_recheck_nextday.py; run_lhb_recheck_nextday 首段 "
        "_is_trading_day(run_day) 判交易日, 非交易日 RESULT_NON_TRADING_DAY 早退 — "
        "lhb_recheck_nextday.py:89-96, 日历权威 my_trader_pkg.market.trading_session, "
        "与 trading_day_gate 同源非第二套); 独立入口 "
        "`-m my_trader_pkg.intel.ms.lhb_recheck --mode next-day` (TOML "
        "tasks.mynautilustrader_intel_ms_lhb_recheck_nextday.runtime.entry) ⇒ 不经批入口",
    ),
    "theme_radar": (
        POLICY_RUN,
        "C(自带正确自闸, 2026-12-09 补登): 7×24 分钟级新题材雷达 "
        "(my_trader_pkg/intel/theme_radar.py; 每源独立节流 + 进程级单飞锁 + "
        "heartbeat/theme_radar.json); 独立入口 `-m my_trader_pkg.intel.theme_radar --once` "
        "(TOML tasks.mynautilustrader_intel_theme_radar.runtime.entry) ⇒ 不经批入口; "
        "产物为新增 observed 题材，非「该交易日截面」，无假日截面语义",
    ),
}

# ---- 批面外: 无需登记 (非采集批; 逐条判据, 由完备性钉机械强制覆盖) -----------
#: 批名 (``intel_tasks/*.bat`` 落点派生的 slug) → 「无需登记」判据。收录判据: 该任务是
#: intel 采集调度命名空间 (``intel_tasks/``) 的**独立入口** (``runtime.entry`` ≠ 批入口),
#: 但**不是采集批** —— 不取数、不落采集库, 或其产物不是「该交易日截面」(看护 / 执行 /
#: 运维 / 门禁 / 观测 / 报告 / 回测) ⇒ 交易日闸对它既无判据也无意义 (不存在「假日照跑
#: 会产假日截面 / 会丢真实更新」这条轴)。
#: **不并入 ``NON_ENTRY_PENDING``**: 本表是**已判定不该登记**, 那张表是**尚未裁决** ——
#: 混一表会让下轮普查把「待裁决」误读成「已判定无需登记」。
#:
#: **边界 (有意不纳入 ``batch_policy`` / ``unclassified_batches`` —— 勿当成遗漏)**:
#: 本表键与 ``NON_ENTRY_PENDING`` 一样, 是 TOML 里 **bat 落点派生的 slug**, 而
#: ``batch_policy`` / ``unclassified_batches`` 的输入**只有批入口能收到的批名**
#: (``run_batch --batch <name>`` 的 ``<name>``, 即 ``run_batch._BATCHES`` 的键域)。
#: 两类名字**互不相交** ⇒ 把本表塞进 ``batch_policy`` 只会得到一张**无调用点、
#: 永不生效**的判定表, 并让「批面无未登记批」这条判据的边界变得模糊。
#: 「批面外全清单三态」的完备性由 ``tests/test_intel_trading_day_gate_20261006.py``
#: 的 ``_non_entry_slug_surface`` (TOML 现算) 机械钉住, 与本表的「不参与批面判定」并存。
#: 本表与 ``NON_ENTRY_PENDING`` 只服务**清单完备性钉**。
NON_ENTRY_EXEMPT: Final[dict[str, str]] = {
    # 看护 / 巡检: 只读既有产物 (心跳 / 任务态 / 资金指标) 告警或判活重启, 不取数不落库。
    "watchdog": "看护: intel 批探停滞 watcher, 只读 heartbeat/<batch>.json 判龄",
    "task_sentinel": "巡检: 任务级健康哨兵, 只读 LastTaskResult / 错过运行 / 当日未运行",
    "mc_watchdog": "看护: MC 泳道判活 + 重启 (判据见 momentum_confirm/watchdog.py)",
    "paper_watchdog": "看护: paper 泳道判活 + 窗口内重启",
    "fund_health_watchdog": "巡检: 9100 五族资金/对账指标增量 → 告警 (唯一活消费者)",
    # 2026-11-20 补登 (#10908 新增后未归类, 完备性钉红): 只读探针 + 心跳, 不取数不落库。
    "miniqmt_tz_guard_daychange": "巡检: MiniQMT 行情服务只读探针 + 心跳 (北京 13:00, dev 版)",
    "miniqmt_tz_guard_preopen": "巡检: MiniQMT 行情服务只读探针 + 心跳 (北京 09:00, dev 版)",
    # 执行 / 运维: 下单、拉起、停止或库维护, 不是采集面。
    "paper_portfolio": "执行: paper 仿真组合主跑 (消费当日池撮合, 非采集)",
    "paper_lt": "执行: 长线池 paper 泳道主跑 (--pool-source lt_core)",
    "paper_eod_recover": "执行: paper EOD 带外恢复 (兜日报, 不恢复交易)",
    "paper_eod_recover_lt": "执行: 长线池 EOD 带外恢复",
    "ebb_stop": "运维: ebb.launcher --stop (停既有实例)",
    "mc_collect": "运维: momentum_confirm.launcher --stop (停既有实例)",
    "state_db_maintenance": "运维: 主库 backup→purge→vacuum→integrity 外置维护",
    "eod_reconcile": "对账: 日终全量订单/持仓对账工具 (读 journal + dump, 非采集)",
    "mc_evidence": "归档: MC 订单链证据只读复制归档 (--alert-on-fail)",
    # 门禁 / 观测 / 研究 / 报告: 产物不是采集截面, 也不进采集库。
    "slow_interval_check": "门禁: slow 批轮转声明静态检查 (check_slow_batch_intervals --strict)",
    "quote_latency": "观测: 推送模式行情延迟探针 (落 JSONL + 汇总 JSON, 非采集入库)",
    "consistency": "报告: 一致性度量周批 (读既有产物出度量, 无当日采集截面)",
    "preopen_brief": "报告: 盘前简报读取既有投研证据，独立入口判交易日并仅归档报告与模型费用",
    # 漏采与时效校准日报 (SPEC 20261015, 每日 17:20): gap_probe --calib-daily 只读
    # intel.sqlite 出三份 md —— 不取数、不入库、产物是「信息采集事实的对账报告」
    # 而非交易日截面 ⇒ 日历闸对它无判据 (非交易日出报正是设计意图: 信息日语义)。
    "calib_report": "报告: 漏采与时效校准三日报 (gap_probe --calib-daily, 只读出 md)",
    # RAG 知识库摄取 (2026-10-15 Windows 侧接线): 入口 my_trader_pkg.knowledge.cli ingest
    # —— 摄取对象是研报/公告知识库 (落本地 qdrant + 去重水位), **不写 intel.sqlite
    # 采集面**, 也不产交易日截面; 研究侧资产, 与交易日历无关 (注册器
    # register_knowledge_ingest_task.py 独立入口) ⇒ 无需登记日历闸。
    # 2026-10-15 清偿存量红: 该任务登记 TOML 时漏了本表, 使清单完备性钉
    # (test_non_entry_surface_is_fully_classified, 候选集由 TOML 现算) 在 master 持续红。
    "knowledge_ingest": "研究: RAG 知识库摄取 (research/announcement → 本地向量库, 非采集面)",
    # SAST 基线漂移核对值守 (master #7923, 工作日 18:10): 入口
    # scripts/sast_drift_triage.py 只做「全树复扫 vs 基线差集 + git 归属」的**本仓治理**
    # 核对 (产物落规范根 .gate-master/), 不取数、不入采集库、不产交易日截面 ⇒
    # 日历闸无判据。2026-10-15 清偿存量红: 该任务登记 TOML 时漏了本表, 使清单完备性钉
    # (候选集由 TOML 现算) 在 master 持续红 (本次实测 `{'sast_drift_triage'} == set()`)。
    "sast_drift_triage": "门禁: SAST 基线漂移核对值守 (本仓治理核对, 非采集面)",
    "judge_weekly": "报告: LLM-as-judge 周评 (周日, 读既有产物)",
    "mc_report": "报告: 动能确认收盘日报 (合并池/系列/账本, 不取数)",
    "ebb_reconcile": "报告: ebb 收盘对账与日报 (读 data/intel/ebb/ 既有产物)",
    "call_auction_p3a": "回测: P3 验证标定期周度回测, 报告落 reports/ 不入库",
}

# ---- 批面外: 待裁决 (采集/池/信号面独立入口, 本轮已清空) --------------------
#: 批名 → 「待裁决」判据: **是**当日采集 / 池 / 信号截面的独立入口 (「非交易日该不该跑」
#: 有真实语义), 但**尚未裁决**如何归类。**本表 2026-10-06 已清空**: 原先 9 项
#: (形态 A 零守卫 3 项 / 形态 B 探针守卫 4 项 / 形态 C 同形同源 2 项) 经 Lead 裁决
#: 全部处置完毕并移入 ``NON_ENTRY_BATCHES`` (A/B 两项在入口**写盘前**补了日历闸)。
#: 保留空表而非删表: 三态完备性钉 (`test_non_entry_surface_is_fully_classified`)
#: 要求「TOML 现算候选集 == 已登记 ∪ 无需登记 ∪ 待裁决」, 删表后新出现的独立入口
#: 只会红在「未归类」上而丢掉**待裁决**这一档语义; 空表让下一轮普查能把新发现
#: 直接登记为「待裁决」而不必改判据结构 (表态: 表空 = 当前零待裁决, 非无人维护)。
#:
#: **边界 (与 ``NON_ENTRY_EXEMPT`` 同款, 有意不纳入 ``batch_policy`` /
#: ``unclassified_batches``)**: 本表键是 ``scheduled_tasks.toml`` 里 **bat 落点派生的
#: slug**, **不是批入口能收到的批名** (批入口只认 ``run_batch --batch <name>`` 的 argv)
#: ⇒ 塞进 ``BATCH_POLICY`` 只会得到一张**永不生效**的判定表, 还会让「批面无未登记批」
#: 这条判据的边界变模糊 (那里的「已登记」必须仍只指批面上能收到的批名)。
#: 故本表**只**服务清单完备性钉, 不参与 ``batch_policy`` —— 这不是遗漏, 是边界。
NON_ENTRY_PENDING: Final[dict[str, str]] = {}

# ---- L3 无日期参数截面源 (跨日盖章闸) --------------------------------------
#: source_id → 判据留痕。**必须同时满足**: 注册表 ``backfill == "L3"``
#: (仅当日截面、历史不可回溯) + 位于 afterclose 取数循环内 + 接口无日期参数。
CROSS_SECTION_SOURCES: Final[dict[str, str]] = {
    "hot_rank": "东财人气榜 getAllCurrentList 无日期参数, 截面恒为当前时点",
    "lhb_yybph": "东财营业部质量排行 stock_lhb_yybph_em 无日期参数 (仅 symbol 窗口默认「近一月」)",
    "pbc_omo": "央行公开市场公告列表滚动页无日期锚点, fetcher 回落把传入业务日钉成 publish_date",
}

#: 注册表 L3 但**有意不闸**的例外 —— 每条必须给判据, 否则 tests 红。
CROSS_SECTION_EXEMPT: Final[dict[str, str]] = {
    "minutes": "人工投喂 inbox 扫描 (非上游取数), publish_date 来自纪要本身",
    "ths_concept": "板块成分词典 (非当日截面): 现网 `_collect_ths` 明确「概念词典与新闻摘要仍正常维护」",
    "ths_flow": "已在 `_collect_ths` 内按 is_trading_day 跳过行情截面 (同判据, 不重复接线)",
    "disclosure_calendar": "快照日语义 (docstring) + 窗口/报告期切换属新信息; 且 doc_type='calendar' 全仓零消费者",
    "overseas_us": "内容按**美股**交易日更新, A 股休市期间美股照开 ⇒ 停跑会真丢隔夜数据",
    "sina_roll": "滚动新闻流 (标题/正文自带真实发布日), 非截面",
    "cls": "已退役 (status=retired), 不在取数循环内",
    # 2026-11-20: 千股千评（ts_comment）虽 backfill=L3, 但接口**有** TRADE_DATE 等值过滤,
    # fetcher 逐行校验 TRADE_DATE == 请求日; 采集日恒为「上一已结束交易日」
    # (run_batch._ended_trading_day), 非交易日取到的仍是该交易日同一截面 ——
    # raw 行日期为真实交易日、水位不推进假日 ⇒ 不存在「把当前截面盖成假日」的
    # 跨日伪造, 故不纳入 CROSS_SECTION_SOURCES（不满足该表「接口无日期参数」前置）。
    "ts_comment": (
        "接口有 TRADE_DATE 等值过滤并逐行校验请求日; 采集日恒为上一已结束交易日, "
        "非交易日只是重取同一交易日截面, raw 日/水位均为真实交易日 ⇒ 无跨日盖章"
    ),
}


def is_trading_day_for_gate(day: date) -> bool:
    """闸用交易日判定 —— 委托权威 ``market.trading_session.is_trading_day``.

    fail-open 口径与采集面既有闸一致 (日历不可用 ⇒ 照跑); 越界降级另经
    ``calendar_degraded_for`` 打标 + warning, 使「闸在降级态下失效」可见。
    """
    from my_trader_pkg.market.trading_session import calendar_degraded_for, is_trading_day

    if calendar_degraded_for(day):
        logger.warning(
            "交易日闸处于日历越界降级态 (day=%s): is_trading_day 按 fail-open 判交易日, "
            "闸不生效 —— 请升级 exchange_calendars 日历覆盖期",
            day,
        )
    return bool(is_trading_day(_dt.datetime.combine(day, _dt.time(_GATE_HOUR))))


def intraday_skip_reason(day: date) -> str:
    """**批面外独立入口**的日历闸判据 (2026-10-06 普查 #4, 形态 A/B 收口)。

    与 :func:`batch_skip_reason` 的**分工**(勿混用): 那个读**批策略表**
    (``BATCH_POLICY``, A/B/C/D 分类) 决定停不停, 只服务**批入口**; 本函数只回答
    「该业务日是不是交易日」(权威同 :func:`is_trading_day_for_gate`, 无第二套日历),
    供不经批入口、也不进批策略表的独立采集入口直接接线 —— 竞价快照 worker /
    全市场竞价快照 / ebb 逐分钟滚动 / 竞价池链 / 集合竞价三级池 / ebb 初级池 /
    MC 五窗系列。

    非交易日 ⇒ 返回留痕原因 (**带既有判据词** ``non_trading_day`` 与 ``skipped=``
    前缀, 与 ``run_batch`` 入口闸同词, 下游判读不需要新增词汇表); 交易日 ⇒ ``""``。
    """
    if is_trading_day_for_gate(day):
        return ""
    return f"非交易日 (skipped=non_trading_day): {day.isoformat()} (trading_session.is_trading_day)"


def batch_policy(batch: str) -> tuple[BatchPolicy, str]:
    """批名 → (策略, 判据)。

    批面内 (``BATCH_POLICY``) 批与批面外 (``NON_ENTRY_BATCHES``) 采集批都返回其
    登记策略 (后者一律 ``run`` ⇒ 不会被闸拦); **真正未登记**的批 fail-open 照跑
    并 warning (可见)。
    """
    got = BATCH_POLICY.get(batch)
    if got is None:
        got = NON_ENTRY_BATCHES.get(batch)
    if got is None:
        logger.warning(
            "交易日闸未登记批 %s: 按 fail-open 照跑 (须补 BATCH_POLICY 并过完整性钉)", batch
        )
        return POLICY_RUN, "未登记批 (fail-open)"
    return got


def unclassified_batches(batches: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """返回**未登记**的批名 (供完整性钉: 必须为空元组)。

    「已登记」= 在 ``BATCH_POLICY`` (经批入口) 或 ``NON_ENTRY_BATCHES`` (同域独立
    入口, 具名且机械可证) 内。判据的边界就是**采集批面** (批入口批 ∪ 批面外采集批);
    未登记批在批入口 fail-open 照跑 (仅 warning) ⇒ 本函数必须返回空, 否则「未登记
    即静默照跑」不可见。

    **边界 (勿误读为遗漏)**: ``NON_ENTRY_EXEMPT`` / ``NON_ENTRY_PENDING`` **有意**
    不并入本判据 —— 它们的键是 TOML **bat 落点的 slug**, 不是批入口能收到的批名,
    入了本判据只会造出永不触发的判定; 那两表的完备性另由
    ``_non_entry_slug_surface`` (TOML 现算) 钉住。详见两表头的「边界」注释。
    """
    return tuple(b for b in batches if b not in BATCH_POLICY and b not in NON_ENTRY_BATCHES)


def batch_skip_reason(batch: str, day: date) -> str:
    """非交易日 + 该批策略为 ``skip`` ⇒ 返回留痕原因; 否则返回 ``""`` (放行)。"""
    policy, why = batch_policy(batch)
    if policy != POLICY_SKIP:
        return ""
    if is_trading_day_for_gate(day):
        return ""
    return f"{why}; day={day.isoformat()} 非交易日 (trading_session.is_trading_day)"


def cross_section_skip_reason(source_id: str, day: date) -> str:
    """L3 无日期参数截面源在非交易日 ⇒ 返回留痕原因; 否则返回 ``""`` (放行)。

    非交易日**不存在**「当日截面」, 而该类接口恒返回「当前时点」截面 ⇒ 盖章即
    伪造 PIT 截面序列 (与 ``run_batch`` 回放链 L3 门同判据, 只是那条只覆盖
    ``replay=True``)。
    """
    why = CROSS_SECTION_SOURCES.get(source_id)
    if why is None:
        return ""
    if is_trading_day_for_gate(day):
        return ""
    return (
        f"非交易日无当日截面, L3 无日期参数源不得跨日盖章 ({why}); "
        f"day={day.isoformat()} (trading_session.is_trading_day)"
    )


__all__ = [
    "BATCH_POLICY",
    "CROSS_SECTION_EXEMPT",
    "CROSS_SECTION_SOURCES",
    "NON_ENTRY_BATCHES",
    "NON_ENTRY_EXEMPT",
    "NON_ENTRY_PENDING",
    "POLICY_DEFER",
    "POLICY_RUN",
    "POLICY_SKIP",
    "BatchPolicy",
    "batch_policy",
    "batch_skip_reason",
    "cross_section_skip_reason",
    "intraday_skip_reason",
    "is_trading_day_for_gate",
    "unclassified_batches",
]
