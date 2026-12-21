"""intel 采集源**清单目录** (2026-09-14 从 source_registry 拆出).

为什么拆
========
``source_registry.py`` 恰在质量棘轮 1000 行上限 (防固化 SPEC §2.4: >1000 行才计数,
新大文件零豁免) —— 再登记任何一条源都会越线阻断合并。故按**契约 / 实例 / 工具**三层
分离: 类型与受控枚举在 ``source_spec`` (契约), 源清单与权威度表在本模块 (实例),
检索与工具函数留 ``source_registry`` (工具)。

**唯一权威关系不变**: ``source_registry`` 仍 import 本模块并**原样再导出**
(``SOURCES`` / ``AUTHORITY_BY_VENDOR`` 的导入路径全部保持兼容), 消费方与测试无需改 import。
本模块只含纯数据与构建工具: 禁止 import akshare/numpy/链内重模块 (零依赖 import 纪律同源)。
"""

from __future__ import annotations

from urllib.parse import urlparse

from my_trader_pkg.intel.source_spec import SourceSpec


def _registry(*specs: SourceSpec) -> dict[str, SourceSpec]:
    """由 SourceSpec 序列构建注册表: 键 = source_id, 重复 id 直接报错."""
    out: dict[str, SourceSpec] = {}
    for spec in specs:
        if spec.source_id in out:
            raise ValueError(f"source_id 重复登记: {spec.source_id!r}")
        out[spec.source_id] = spec
    return out


# ---- 源清单 (51 项全量登记 = 48 active + 1 degraded + 1 retired; 钉子 tests/test_intel_source_registry.py 同口径) ----
# 另 1 项 `blocked_on_upstream`（north_summary: 北向净买额上游停披）不计入上式,
# 语义见 source_spec.STATUSES 与 docs/信息采集建设方案_SPEC_20260825.md §8.5 ----
# 2026-11-20: north_top10 经东财数据中心 RPT_MUTUAL_TOP10DEAL 复活（成交金额口径）,
# status 由 blocked_on_upstream 改回 active, active 计数 43 → 44。
# 2026-11-20 +1: lhb_postmove 龙虎榜后验涨幅（数据面表型, 只落专用表）—— 44 → 45。
# 2026-11-20 +1: ts_comment 千股千评全市场情绪截面（东财 datacenter, 数据面 raw-only,
# 见 SPEC §8.7 与 intel/fetchers_tscomment.py）—— 45 → 46。
# 2026-11-25 +2: investing_cn 英为财情欧美要闻 / overseas_media_cn 欧美媒体中文网(代理)
# （live 附加腿, 见 intel/fetchers_western.py）—— 46 → 48。
# 两态口径 (2026-10-06 普查 C-③ 留痕, 禁「凑一致」互改): 本表 ``status`` 是**声明/能力态**
# (``hot_rank`` 包装器成功率实测极低 ⇒ degraded, ``active_sources()`` 据此排除), 与运行时
# ``source_status`` 表(降级状态机**落地态**, 2026-10-05 只读实测 0 行 = 自动降级从未触发)是**两面**。
SOURCES: dict[str, SourceSpec] = _registry(
    SourceSpec(
        source_id="cninfo",
        name="巨潮公告",
        category="公告",
        channels=("intel_events", "knowledge_rag"),
        primary="knowledge.ingestion.fetchers.cninfo:CninfoAnnouncementFetcher",
        backup="knowledge.ingestion.fetchers.akshare_source:AkshareAnnouncementFetcher",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.85,
        doc_type="announcement",
        watermark_key="announcement",
        extra_fields=("announcement_type", "pdf_url"),
        retry="polite",
        status="active",
        note="全市场按 seDate 区间增量",
    ),
    SourceSpec(
        source_id="research",
        name="东财研报",
        category="研报",
        channels=("knowledge_rag", "intel_events"),
        primary="knowledge.ingestion.fetchers.eastmoney:EastmoneyResearchFetcher",
        backup="knowledge.ingestion.fetchers.akshare_source:AkshareResearchFetcher",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L2",
        authority=0.8,
        doc_type="research",
        watermark_key="research",
        extra_fields=("rating", "industry", "pdf_url"),
        retry="polite",
        status="active",
        note=(
            "intel 事件链仅白名单(评级上调/首覆/目标价上调≥20%)，RAG 轨全量。"
            "2026-11-23 回补接线: backfill 调 fetch_research(since, day=until) 取"
            "东财 beginTime/endTime 全窗口并校验覆盖收据, Document 转 raw 时保留 doc_id。"
        ),
    ),
    SourceSpec(
        source_id="zt_pool",
        name="涨停池",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_phase2:fetch_zt_lhb",
        backup="xtquant 1d 自建",
        frequency="afterclose",
        incremental="watermark_date",
        # 2026-09-13 由 L1 改判 L2: 能力面实测 —— stock_zt_pool_em 可达深度 ~3 周
        # （探针: 08-24 起可取、08-21 及更早一律空表），"全量可回溯" 的旧声明与
        # 能力面不符。回补入口带深度闸（见 backfill._fetch_raw 的 zt_pool 分支）。
        backfill="L2",
        authority=0.7,
        doc_type="zt_pool",
        watermark_key="zt_lhb",
        extra_fields=(
            "industry",
            "炸板次数",
            "封板资金",
            "名称",
            "连板数",
            "首次封板时间",
            "换手率",
            "流通市值",
        ),
        retry="fixed3",
        status="active",
        note="zt_pool_em 按日可回溯",
    ),
    SourceSpec(
        source_id="lhb",
        name="龙虎榜",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_phase2:fetch_zt_lhb",
        # 备源（2026-11-29 用户裁决）：主源 lhb 腿空/异常时降级到 AKShare 新浪每日详情；
        # 主源成功不调用。缺字段（净买额/机构买卖/席位）显式 None，不接券商终端通道。
        backup="intel.fetchers_lhb_backup:fetch_lhb_backup_day",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="lhb",
        watermark_key="zt_lhb",
        extra_fields=(
            "上榜原因",
            "名称",
            "龙虎榜净买额",
            "换手率",
            "流通市值",
            "机构买入净额",
            "买方机构数",
            "卖方机构数",
            # 营业部席位明细（§14-2 缺口补齐 2026-09-13）：按 |净买额| 前 N 只补采，
            # 元素形如 {"营业部", "买入金额", "卖出金额", "净额"}；未补采到的行无该键
            "营业部席位",
            # 备源专用元数据（2026-11-29）：只有备源行携带；主源行无这些键。
            # 市场总成交额 = 全市场成交额(元)，备源唯一可得的量额字段，不是龙虎榜席位成交额。
            "市场总成交额",
            "source_used",
            "backup_reason",
            "degraded_fields",
        ),
        retry="fixed3",
        status="active",
        note="成功空表不重试，连接异常独立重试。**职责边界（2026-11-20）**：本源只管"
        "「当日榜单」字段（上榜原因/净买额/机构买卖/营业部席位），上榜之后的 D1/D2/D5/D10/"
        "D20/D30 后验涨幅由独立源 lhb_postmove 负责（按 (biz_date, code) 关联），本源"
        "不取后验字段、也不改道去取 —— 两条链路字段零重叠，不构成同语义双实现。"
        "**备源口径（2026-11-29 用户裁决）**：主源（东财 stock_lhb_detail_em）空/异常时降级到"
        " AKShare 新浪每日详情（stock_lhb_detail_daily_sina），主源成功不调用；备源只有"
        "code/上榜原因/全市场成交额，净买额/机构买卖/席位一律显式 None + degraded_fields，"
        "不写 0、不冒充；两源皆空保持 not_collected；不接券商终端/交易通道取龙虎榜（通道边界"
        " 2026-11-09 裁决不修订）",
    ),
    SourceSpec(
        source_id="lhb_postmove",
        name="龙虎榜后验涨幅",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_lhb_postmove:fetch_lhb_postmove",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        # L1: 东财 datacenter 按 TRADE_DATE 过滤可直取任意历史交易日 (实测 2004 起
        # 271,518 行), 逐交易日重抓即回补; 见 backfill._fetch_raw 的 lhb_postmove 分支。
        backfill="L1",
        authority=0.7,
        doc_type="lhb_postmove",
        watermark_key="lhb_postmove",
        # 落 **专用表 lhb_postmove**（store.upsert_lhb_postmove），不经 documents.extra：
        # 后验窗口逐日到期，同一行 D_N 会持续从 NULL 变实值，必须 UPSERT 刷新；documents
        # 是 INSERT OR IGNORE（首写即冻结），承载不了。本清单登记 raw extra 的面板字段
        # 契约（钉子 tests/test_intel_lhb_postmove.py 按此对齐），供未来若有文档侧消费复用。
        extra_fields=(
            "上榜原因",
            "名称",
            "行ID",
            "上榜日涨跌幅",
            "收盘价",
            "后验窗口状态",
            "未到期窗口",
            "缺失窗口",
            "D1_CLOSE_ADJCHRATE",
            "D2_CLOSE_ADJCHRATE",
            "D5_CLOSE_ADJCHRATE",
            "D10_CLOSE_ADJCHRATE",
            "D20_CLOSE_ADJCHRATE",
            "D30_CLOSE_ADJCHRATE",
        ),
        retry="fixed3",
        status="active",
        note="**职责（2026-11-20，方案 A：独立源）**：只取「上榜之后」的后验涨幅 —— 东财"
        "数据中心 RPT_DAILYBILLBOARD_DETAILSNEW（实测 271,518 行/2004 起/38 列）的 "
        "D1/D2/D5/D10/D20/D30 收盘后验涨跌幅，单位一律 **百分比数值**（原值直存不换算，"
        "e.g. -5.66210046 = -5.66%），另取上榜日涨跌幅/收盘价/上榜原因作关联锚点。"
        "**分工**：当日榜单（上榜原因/净买额/机构买卖/营业部席位）唯一权威 = 兄弟源 lhb"
        "（fetch_zt_lhb），本源**一条当日榜单字段都不取**，故不是同语义双实现；两者按 "
        "(biz_date, code) 关联（同日同码可有多条上榜原因，关联时按需聚合）。"
        "**落点**：专用表 lhb_postmove（PK=(biz_date,code,reason,trade_id)，UPSERT 刷新），"
        "不写 documents、不进事件/池管线（数据面源）。"
        "**空值语义**：窗口未到期 → NULL 且标 pending（合法）；已到期上游无值 → NULL 且标 "
        "missing（真缺测，实测 2026-11-12 000635 英力特 D1..D30 全空即此形），两者不混。",
    ),
    SourceSpec(
        source_id="lhb_yybph",
        name="龙虎榜营业部质量排行",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_phase2:fetch_lhb_yybph",
        backup="",
        frequency="afterclose",
        incremental="snapshot_full",
        backfill="L3",
        authority=0.6,
        doc_type="lhb_yybph",
        watermark_key="lhb_yybph",
        extra_fields=(
            "上榜后1天-买入次数",
            "上榜后1天-平均涨幅",
            "上榜后1天-上涨概率",
            "上榜后2天-买入次数",
            "上榜后2天-平均涨幅",
            "上榜后2天-上涨概率",
            "上榜后3天-买入次数",
            "上榜后3天-平均涨幅",
            "上榜后3天-上涨概率",
            "上榜后5天-买入次数",
            "上榜后5天-平均涨幅",
            "上榜后5天-上涨概率",
            "上榜后10天-买入次数",
            "上榜后10天-平均涨幅",
            "上榜后10天-上涨概率",
        ),
        retry="polite",
        status="active",
        note="stock_lhb_yybph_em 无日期参数仅当日截面 (近一月快照, 2026-09-14 探针实证) → L3; "
        "bc 名册「活跃→知名」升级数据面, 只落盘不消费",
    ),
    SourceSpec(
        source_id="jgdy",
        name="机构调研",
        category="互动",
        channels=("intel_events",),
        primary="intel.fetchers_phase2:fetch_jgdy",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="jgdy",
        watermark_key="jgdy",
        extra_fields=("机构数", "调研次数", "机构类型"),
        retry="fixed3",
        status="active",
        note=(
            "统计表；明细另见 jgdy_detail。2026-11-23 回补接线: fetcher 新增 until"
            "窗口模式 (公告日下界 since-1 一次拉全, 再按接待日期闭区间过滤)。"
        ),
    ),
    SourceSpec(
        source_id="jgdy_detail",
        name="调研明细",
        category="互动",
        channels=("intel_events",),
        primary="intel.fetchers_c3:fetch_jgdy_detail",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="jgdy",
        watermark_key="jgdy_detail",
        extra_fields=("问题", "回答", "参会机构"),
        retry="fixed3",
        status="active",
        note=(
            "按统计表命中标的拉明细，机构数≥5 门槛。2026-11-23 回补接线: 统计代码与"
            "明细行都按接待日期闭区间 [since, until] 过滤, 不把未来接待混入历史日。"
        ),
    ),
    SourceSpec(
        source_id="minutes",
        name="调研纪要",
        category="互动",
        channels=("intel_events",),
        primary="intel.ingest_minutes:iter_minute_documents",
        backup="",
        frequency="afterclose",
        incremental="scan_dir",
        backfill="L3",
        authority=0.8,
        doc_type="minutes",
        watermark_key="minutes",
        extra_fields=(),
        retry="none",
        status="active",
        note="人工投喂 inbox/minutes",
    ),
    SourceSpec(
        source_id="irm",
        name="互动易",
        category="互动",
        channels=("intel_events",),
        primary="intel.fetchers_phase2:fetch_irm",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L2",
        authority=0.7,
        doc_type="irm",
        watermark_key="irm",
        # 2026-10-15: 回答身份/版本与时间口径落 extra (问题编号=问题身份;
        # 回答版本=回答内容哈希, 内容实质修订才换版本; 回答ID/问题时间/
        # 更新时间=追溯字段, 不参与身份判据、不作 PIT 用途)
        extra_fields=("问题编号", "回答ID", "回答版本", "问题时间", "更新时间"),
        retry="none",
        status="active",
        note="核心节点 ~54-120 只；全量另见 irm_full",
    ),
    SourceSpec(
        source_id="irm_full",
        name="互动易全量",
        category="互动",
        channels=("intel_events",),
        primary="intel.fetchers_c3:fetch_irm_full",
        backup="",
        frequency="ondemand",
        incremental="watermark_date",
        backfill="L2",
        authority=0.7,
        doc_type="irm",
        watermark_key="irm_full",
        # 与 irm 同一回答身份/版本契约 (两入口契约一致, 见 fetch_irm docstring)
        extra_fields=("问题编号", "回答ID", "回答版本", "问题时间", "更新时间"),
        retry="fixed3",
        status="active",
        note=(
            "全市场清单逐股，独立盘后任务，限速分批。2026-11-23 回补接线: 仅支持单日"
            "(since==until), 全市场实测约 3.7h; 文档可得日钉在目标日, 且"
            "max(提问时间,更新时间)<=until 的未来回答被排除。"
        ),
    ),
    SourceSpec(
        source_id="ths_concept",
        name="THS概念/行业",
        category="分类",
        channels=("theme_support",),
        primary="intel.ths_fetch:fetch_concept_list/summary/industry",
        backup="巨潮官方行业分类",
        frequency="weekly",
        incremental="snapshot_full",
        backfill="L3",
        authority=0.7,
        doc_type="ths_concept",
        watermark_key="ths_concept",
        extra_fields=("driver_event", "leader"),
        retry="fixed3",
        status="active",
        note="概念列表周更REPLACE；summary 休眠待题材库 G1 接线。"
        "2026-09-13 档位校正 L1→L3: 三个 fetcher (fetch_concept_list/summary/industry)"
        "均零日期参数、只给当日截面 —— 与 hot_rank/ths_flow 同形, 不具备 L1"
        "「按任意历史日期重抓重建」的能力 (SPEC §10.1 定义); 回放链已按 L3 跳过"
        "（_collect_ths replay 守卫）",
    ),
    SourceSpec(
        source_id="ths_flow",
        name="同花顺数据中心资金流",
        category="行情",
        channels=("theme_support",),
        primary="intel.ths_flow_fetch:fetch_industry_flow/concept_flow",
        backup="无独立备源 (与 ths_concept 行情端互为双通道)",
        frequency="afterclose",
        incremental="snapshot_full",
        backfill="L3",
        authority=0.7,
        doc_type="ths_flow",
        watermark_key="ths_flow",
        extra_fields=("kind",),
        retry="fixed3",
        status="active",
        note="2026-09-05 双源裁决: 行情端 (q.10jqka) 断供时数据中心端 (data.10jqka) 填缺, 仅当日截面无历史",
    ),
    SourceSpec(
        source_id="hot_rank",
        name="东财个股人气榜",
        category="盘面",
        channels=("theme_support",),
        primary="intel.hot_rank_fetch:fetch_hot_rank",
        backup="",
        frequency="afterclose",
        incremental="snapshot_full",
        backfill="L3",
        authority=0.7,
        doc_type="hot_rank",
        watermark_key="hot_rank",
        extra_fields=("rank", "observed_at"),
        retry="none",
        status="degraded",  # 声明/能力态 (非运行时 source_status 表; 依据见 note) —— 勿为「凑一致」改动
        note=(
            "bc 泳道新增源 (SPEC 20260912 §14-3 裁决接入 / §5.5 注册要求): 东财股吧人气榜"
            "当日截面前 100 名 (akshare stock_hot_rank_em, 榜单接口 getAllCurrentList 无"
            "日期参数 → 仅当日截面)。2026-09-12 本机实测: 榜单接口本身可达 (经代理 HTTP "
            "200/0.77s), 但 akshare 包装器第二步 push2 补价被服务端掐断 (abrupt close, "
            "代理与直连皆然) → 包装器成功率极低 (实测 1/7 次), 故 status 取 degraded "
            "(可用但不健康; 采集照跑留痕, 断供期登记见 intel_outage_allowlist.toml)。"
            "历史: 全市场截面无日期参数不可回补 (L3; 单股日频名次 stock_hot_rank_detail_em "
            "实测 366 行 1 年可得, 逐股重建全市场截面本次不建) → 回放期 bc 人气因子按 "
            "§3.4-B11/§6.9-27 置中性 0.5, 禁代理伪造。retry=none: 内层 ths_fetch._call "
            "已 4 次退避重试, 外层 retry_call 再套会重试放大 (迟到 3 倍窗口)"
        ),
    ),
    SourceSpec(
        source_id="ths_flash",
        name="同花顺7x24",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_ths_flash",
        backup="intel.fetchers_gov:_fetch_ths_akshare",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L2",
        authority=0.7,
        doc_type="flash",
        watermark_key="gov_flash",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "ctime 游标分页；实测跨天深度 ≈30 天 (page150 仍有效, page151+ 空, "
            "≈15,000 条; 数值权威 = fetchers_gov.THS_FLASH_REACH_DAYS; 旧注 20 天偏低)；"
            "经 gov_flash 四路合并采集，不独立记账；R2-B2: per-page 吞异常, 外层重试不可达 "
            "(首页失败上抛走 gov_flash 备源), 档降为 none (诚实化)"
        ),
    ),
    SourceSpec(
        source_id="jin10",
        name="金十快讯",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_jin10:fetch_flash",
        backup="",
        frequency="preauction",
        incremental="watermark_cursor",
        backfill="L2",
        authority=0.8,
        doc_type="flash",
        watermark_key="jin10",
        extra_fields=("important",),
        retry="none",
        status="active",
        note="max_time 翻页≤120；R2-B2: per-page 吞异常 break, 外层重试不可达, 档降为 none (诚实化)。2026-09-13 量化可达深度: 实测 ~38 页/日 ⇒ ≈3 天 (2 天前整日可取, 4 天前 75 页即断), 超界由 run_preauction 门拦 (fetchers_jin10.REACH_DAYS), 回补入口同口径拒收",
    ),
    SourceSpec(
        source_id="sina",
        name="新浪快讯",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_gov_flash",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        # 2026-11-23 回补档校正 L2→L3: 本源是 gov_flash 的新浪腿
        # (akshare stock_info_global_sina 仅最新滚动 20 条, 无日期/游标参数),
        # 不具备任何历史窗口; 独立回补会与聚合链重复采集且无法重抓历史。
        backfill="L3",
        authority=0.7,
        doc_type="flash",
        watermark_key="gov_flash",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "经 gov_flash 四路合并采集，不独立记账。2026-11-23 回补档校正 L2→L3: "
            "新浪腿 (stock_info_global_sina) 只返回最新滚动条目, 无 since/日期参数, "
            "历史窗口不可重抓; 历史快讯已由 ths_flash / wscn / jin10 各自 L2 回补承担, "
            "本 id 只作实时合并腿归属。"
        ),
    ),
    SourceSpec(
        source_id="wscn",
        name="华尔街见闻",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_wscn_flash",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L2",
        authority=0.8,
        doc_type="flash",
        watermark_key="gov_flash",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "lives 快照 (limit 30/次)；实测 cursor 可回溯 ≈5.5 个月 = 165 天 "
            "(2026-06-10 有 30 条、2026-05-10 为 0; 数值权威 = "
            "fetchers_gov.WSCN_REACH_DAYS) —— 不是「无历史」, 但深度只够 L2；"
            "**2026-11-23 回补接线**: cursor 是秒级 epoch 游标, 可直接跳到目标日末再"
            "逐页向前翻 (backfill._fetch_raw 的 wscn 分支); 未触底/坏条目会进 notes 染红。"
            "经 gov_flash 四路合并采集，不独立记账"
        ),
    ),
    SourceSpec(
        source_id="cctv",
        name="新闻联播",
        category="政策",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_cctv",
        backup="",
        frequency="preopen",
        incremental="watermark_date",
        backfill="L1",
        authority=1.0,
        doc_type="policy",
        watermark_key="gov_cctv",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "akshare news_cctv(date) 历史可回溯；实测下限 ≈2016 (档位常量 "
            "2016-01-01 = fetchers_gov.CCTV_REACH_FLOOR; 2016-11-10 取到 14 条, "
            "2015-11-10 为 0)"
        ),
    ),
    SourceSpec(
        source_id="cctv_roll",
        name="央视网滚动快讯",
        category="政策",
        channels=("intel_events",),
        primary="intel.fetchers_cctv_roll:fetch_cctv_roll",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L2",
        authority=1.0,
        doc_type="flash",
        watermark_key="cctv_roll",
        extra_fields=(),
        retry="none",
        status="active",
        shadow_until="2026-09-11",
        note=(
            "央视网 CMS 数据接口滚动流 (80 条/页, focus_date 秒级发布时间); "
            "权威媒体双通道之一 (与 xinhua_roll 并列); 2026-09-12 接入, "
            "实测数据已验证 (真实要闻 + 秒级时间) 故不设观察期。"
            "**2026-11-23 回补接线**: 分页从最新页向历史翻, 实测可达 ≈4 天 "
            "(page1→11-22 20:58, page4→11-20 19:30, page7 余 20 条, page8+ 404; "
            "数值权威 = fetchers_cctv_roll.CCTV_ROLL_REACH_DAYS); 历史 until 先遇到"
            "大量未来条目仍继续翻, 未触达窗口下界时进 notes 染红。"
        ),
    ),
    # 2026-10-06 普查 #9 决策 1+3 (独立审计裁决 (b)/(a)+(b), 同批):
    # 本 source_id 的实际采集面是 ``fetch_gov_flash`` 把 **同花顺 + 新浪 + 金十 + wscn**
    # 四路合并进来的**财经快讯聚合** (金十另有 ``jin10://`` scheme 特判 ⇒ 实际落在
    # 本 source_id 下的是 THS/新浪/wscn 三路)。原 ``name="部委快讯"`` 与采集面不符。
    # ⚠ **真正的部委源尚未接入**: 部委官网走的是另一条链 (gov_watch →
    # ``site_id`` → gov_ncac / gov_central 等独立 source_id), 与本 source_id 无关;
    # 生产库实测本 source_id 下 58,991 行**无一行来自部委官网** (只读抽验 2026-10-06:
    # ``sina://`` 31,300 ｜ ``news.10jqka.com.cn`` 16,186 ｜ ``wallstreetcn.com`` 11,505,
    # 其余 host 0 行)。
    # ⚠ ``authority`` **0.9 → 0.7** (2026-10-06 决策 3 裁决 (a)+(b), 同批落地):
    # ① 0.9 对入池/打分/排序**零影响**已复算证实 —— ``events.authority=0.9`` 全库
    #    **0 行**; 近 7 日 documents 里 0.9 只剩 ``pbc_omo`` 7 行 (其 spec 本就 0.9),
    #    本 source_id 的 0.9 **全部是历史行** (6,868 行, 最后出现在 2026-09-08 那周)。
    # ② 0.9 是「``authority_for`` 未命中厂商表」时的**兜底值**, 而本通道 80.5% 的腿
    #    在 ``AUTHORITY_BY_VENDOR`` 里本就是 0.7 (同花顺/新浪 0.7、华尔街见闻 0.8)
    #    ⇒ 兜底取 0.7 与主导腿自洽, 不以商业聚合商冒充部委权威。
    # ③ 决策 1 落地后, 已按 URL 归属的行自然取各自 spec 权威 (0.7/0.7/0.8); 本值
    #    只管**残余桶** (URL 判不出的聚合残留)。
    # ⚠ **混口径如实登记, 禁 UPDATE 活库**: 历史 6,868 行仍留 0.9 (``documents.authority``
    #    是写入时刻快照, 不回溯); 将来若采集器不再写 ``author``, 本值才重新有行为面,
    #    届时须重跑 A 级 (``classify_priority`` ≥0.5 = H) 分布核查。
    # ⚠ **真部委源接入须另建独立 source_id**, 不得把本值改回 0.9。
    # ⚠ ``doc_type`` = ``flash`` (原 ``policy``): 本通道 42,781/58,991 行的 authority
    #    已按厂商表落 0.7 (= 快讯聚合腿), 且同族 ``sina``/``ths_flash``/``wscn`` 三源
    #    spec 全是 ``flash``; 原 ``policy`` 与 ``run_batch`` 硬编码 ``flash`` 的**分裂**
    #    (policy 52,494 + flash 6,497) 正是决策 1 要消掉的双实现分歧。取值语义未变
    #    (仍是 ``DOC_TYPES`` 受控枚举内), 入池判据 (``news_impact_min`` / ``impact.score``)
    #    不读 ``doc_type`` ⇒ 不改变入池行为。
    SourceSpec(
        source_id="gov_flash",
        name="财经快讯聚合(同花顺/新浪/华尔街见闻)",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_gov_flash",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        # 2026-11-23 回补档校正 L2→L3: 本 id 是 URL 判不出归属的**残余聚合桶**,
        # 没有独立采集面/历史身份; 历史快讯由各腿 (ths_flash/wscn/jin10) 回补,
        # 残余桶无法按历史日重抓 (实时合并现场才能判定归属)。
        backfill="L3",
        authority=0.7,
        doc_type="flash",
        watermark_key="gov_flash",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "THS直连+新浪+金十+wscn 四路；按 URL scheme/host 精确归属后本 id 为**残余聚合桶**"
            "(判不出 URL 的合并残留)，归属表见 URL_SCHEME_SID/URL_HOST_SID + sid_from_url；"
            "authority 0.9→0.7 (2026-10-06 决策 3：兜底与主导腿自洽；历史 6,868 行留 0.9 为混口径, "
            "禁 UPDATE 活库; 真部委源须另建独立 source_id, 不得改回 0.9)；"
            "R2-B2: fetcher 家族吞异常返回空, 外层重试不可达 —— 实际防线是 THS→akshare 备源切换, "
            "声明档降为 none (诚实化)。"
            "**2026-11-23 回补档校正 L2→L3**: 残余桶没有独立采集面与历史身份, 无法按历史日"
            "重抓; 历史快讯回补由 ths_flash / wscn / jin10 三腿各自承担。"
        ),
    ),
    SourceSpec(
        source_id="gov_ncac",
        name="国家版权局政策",
        category="政策",
        channels=("intel_events",),
        primary="intel.gov_watch:fetch_site (gov_ncac)",
        backup="",
        frequency="preopen",
        incremental="snapshot_full",
        backfill="L2",
        authority=1.0,
        doc_type="policy",
        watermark_key="gov_ncac",
        extra_fields=(),
        retry="fixed3",
        status="active",
        shadow_until="2026-09-11",
        note="gov-watch 框架首批站点: 通知公告栏目+PDF 原件落盘 (SPEC 信息源扩容 §7.1, D5 authority=1.0)。"
        "2026-09-13 档位校正 L1→L2: fetch_site 只对**单个列表页**做一次 GET (无翻页) 且丢弃"
        "早于 until-30d 的条目 (gov_watch.py 注释「防首次上线全历史翻页」), 传历史 until 拿不到"
        "任意历史日的完整面 ⇒ 属「深度/覆盖受限」而非「可按任意历史日期重抓重建」。"
        "2026-11-23 回补接线: 以 today 做近窗重扫后按发布日过滤 (30 天深度闸), 列表页未覆盖"
        "窗口起点时返红, 不冒充完整回补。",
    ),
    SourceSpec(
        source_id="gov_central",
        name="中国政府网政策",
        category="政策",
        channels=("intel_events",),
        primary="intel.gov_watch:fetch_site (gov_central)",
        backup="",
        frequency="preopen",
        incremental="snapshot_full",
        backfill="L2",
        authority=1.0,
        doc_type="policy",
        watermark_key="gov_central",
        extra_fields=(),
        retry="fixed3",
        status="active",
        shadow_until="2026-09-11",
        note="gov-watch 框架首批站点: 政策文件库 (SPEC 信息源扩容 §7.1, D5 authority=1.0)。"
        "2026-09-13 档位校正 L1→L2: 同 gov_ncac —— 单列表页单次 GET + 丢弃早于 until-30d 条目,"
        "不具备按任意历史日期重抓的能力 (至多「深度受限」)。"
        "2026-11-23 回补接线: 近窗重扫 (30 天深度闸) + 发布日过滤; 本站有分页 API"
        " (20 页×10 条), 覆盖仍受列表深度限制, 未命中窗口时返红。",
    ),
    SourceSpec(
        source_id="gov_ndrc",
        name="国家发展改革委政策",
        category="政策",
        channels=("intel_events",),
        primary="intel.gov_watch:fetch_site (gov_ndrc)",
        backup="",
        frequency="preopen",
        incremental="snapshot_full",
        backfill="L2",
        authority=1.0,
        doc_type="policy",
        watermark_key="gov_ndrc",
        extra_fields=(),
        retry="fixed3",
        status="active",
        note="gov-watch 框架 2026-10-16 扩源站点: 通知公告栏目 (SPEC 漏采/时效校准 §7.1/§8)。"
        "**走通用路径** (非 gov_ncac/gov_central 专门分支): 列表页按 link_pattern 提取条目 + 详情页"
        "通用正文提取 + 详情页元数据发布日期。2026-10-16 真机实测: 列表页 200/提取 25 条; "
        "详情页正文 651/1218 字符 (非空); fetch_site 端到端产出文档 1 篇 (publish_date=2026-09-21)。"
        "无 shadow 观察期: 通用路径已由实测证据背书, 且 shadow 期只会把新源挡在"
        "**漏采率分母之外** (与本次扩源目标相反)。时延预算: 首轮全量遍历 25 条 ≈ 3s×20 (详情礼貌间隔) "
        "≈ 60s, 次轮起 known_urls 差分后仅新条目。"
        "档位 L2: 同 gov_ncac/gov_central —— 单列表页单次 GET + 丢弃早于 until-30d 条目, "
        "不具备按任意历史日期重抓的能力 (至多「深度受限」)。"
        "2026-11-23 回补接线: 近窗重扫 (30 天深度闸) + 发布日过滤, 列表页未覆盖窗口时返红。",
    ),
    SourceSpec(
        source_id="gov_mof",
        name="财政部政策发布",
        category="政策",
        channels=("intel_events",),
        primary="intel.gov_watch:fetch_site (gov_mof)",
        backup="",
        frequency="preopen",
        incremental="snapshot_full",
        backfill="L2",
        authority=1.0,
        doc_type="policy",
        watermark_key="gov_mof",
        extra_fields=(),
        retry="fixed3",
        status="active",
        note="gov-watch 框架 2026-10-16 扩源站点: 政策发布栏目 (SPEC 漏采/时效校准 §7.1/§8)。"
        "**走通用路径**; 该栏目正文页多为财政部分站**跨子域绝对 URL** (jkw/jrs/gks/szs/kjs…mof.gov.cn), "
        "link_pattern 已按文章页形态收窄。2026-10-16 真机实测: 列表页 200/提取 25 条; "
        "详情页正文 507/2002 字符 (非空); fetch_site 端到端产出文档 2 篇 "
        "(publish_date=2026-10-15 / 2026-09-29, 均在 30 天窗内)。"
        "无 shadow 观察期 (理由同 gov_ndrc)。fetch_site 的 ok=False 来自单条详情页 403 "
        "(yss.mof.gov.cn 子站), 属单请求降级 —— 同轮其余条目照常入库, 由 source_health 如实反映。"
        "档位 L2: 同 gov_ncac/gov_central。"
        "2026-11-23 回补接线: 近窗重扫 (30 天深度闸) + 发布日过滤, 列表页未覆盖窗口时返红。",
    ),
    SourceSpec(
        source_id="xinhua_roll",
        name="新华社电稿",
        category="政策",
        channels=("intel_events",),
        primary="intel.fetchers_xinhua:fetch_xinhua_roll",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        # 2026-11-23 回补档校正 L2→L3: 只有 www.news.cn 首页一次 HTML 抓取,
        # 无翻页/游标/日期寻址; until 只是事后上界过滤, 传历史日拿不到历史页。
        backfill="L3",
        authority=0.95,
        doc_type="flash",
        watermark_key="xinhua_roll",
        extra_fields=(),
        retry="none",
        status="active",
        shadow_until="2026-09-11",
        note=(
            "www.news.cn 首页要闻独立记账 (2026-09-12 换源: 原 qc.wa.news.cn 滚动"
            "节点证书 mismatch 且内容停更于 2021-07-23); 首发通道 T0 "
            "(SPEC 信息源扩容 §7.2, D5 authority=0.95)。"
            "2026-11-23 回补档校正 L2→L3: 首页单次 HTML 抓取无翻页/游标/日期参数, "
            "历史日无法重抓; 历史电稿不从本源回补 (需要时另觅日期寻址源)。"
        ),
    ),
    SourceSpec(
        source_id="cs_news",
        name="中国证券报",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_cs:fetch_cs_news",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L2",
        authority=0.85,
        doc_type="flash",  # 受控枚举无 news, 同 xinhua_roll/cctv_roll 媒体流先例
        watermark_key="cs_news",
        # origin=署名来源 (新华社/中证金牛座/中国证券报微信公众号…), sub_nm=站方栏目
        # (财经要闻/公号精选…): 只留痕不参与判定 —— 用于事后量化「中证报原创 vs 转载」
        # 与栏目分布, 供是否启用 origin 级权威度分层的裁决取证。
        extra_fields=("origin", "sub_nm"),
        retry="none",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "四大证券报之一 (2026-09-14 接入, SPEC §7 A 线·首批)。数据面 = 站方 mi4rss 结构化 JS "
            "(剥前缀即 JSON)。**档位 L2**: 滚动窗口 1000 条上限, 实测日期覆盖 52 日而非任意历史。"
            "详见 fetchers_cs 模块 docstring 与 docs/情报源扩容评估_四大证券报_20260914.md。"
        ),
    ),
    SourceSpec(
        source_id="stcn_news",
        name="证券时报",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_stcn:fetch_stcn_news",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L1",
        authority=0.85,
        doc_type="flash",  # 受控枚举无 news, 同 xinhua_roll/cs_news 媒体流先例
        watermark_key="stcn_news",
        # extra 留空: 文章 URL 不含版次 (正文页才有「A001版」标记), 逐条抓正文去补一次
        # 版次属空转护栏, 故不留字段 (2026-09-14 自审撤销)。
        extra_fields=(),
        retry="none",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "四大证券报之一 (2026-09-14 接入, SPEC §7 A 线·第二批)。数据面 = 电子报日期化版面 "
            "node_A001.html (免鉴权; 站方 /api/news/list 是 PHP var_dump 签名串, 与 cls 退役同型, "
            "弃用该路)。**档位 L1**: 实测 21/23 采样日可重抓(2 例为端午休刊), 下限 ≈2008-05。"
            "按标题特征排除公告类(93% 是信息披露版), 过滤件与 zqrb_news 共用 epaper_common。"
            "详见 fetchers_stcn 模块 docstring。"
        ),
    ),
    SourceSpec(
        source_id="zqrb_news",
        name="证券日报",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_zqrb:fetch_zqrb_news",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L1",
        authority=0.85,
        doc_type="flash",  # 受控枚举无 news, 同 xinhua_roll/cs_news/stcn_news 媒体流先例
        watermark_key="zqrb_news",
        # extra 留空: 各 node 页顶部都带「第A1版 头 版」导航, 按版名判归属会全错,
        # 故不做版次归属, 不留空转字段。
        extra_fields=(),
        retry="none",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "四大证券报之一 (2026-09-14 接入, SPEC §7 A 线·**第三批**)。数据面 = 电子报日期化版面 "
            "node_1.htm (免鉴权; node_1 是当日超集, 单次 1 请求即得全量)。**档位 L1**: 覆盖画像 "
            "253 工作日样本命中 229 (90.5%), 边界干净单调 (2019-09~12 全 404 / 2020-01 起全命中), "
            "12 例未命中全部是节假日休刊 ⇒ 零真洞, 下限 2020-01-02。按标题特征排除公告类"
            "(88–89% 是信息披露版), 过滤件共用 epaper_common。详见 fetchers_zqrb docstring。"
        ),
    ),
    SourceSpec(
        # 2026-11-25 接入: 欧美要闻中文通道 (欧美消息常领先国内二手聚合, 隔夜尤甚)。
        source_id="investing_cn",
        name="英为财情欧美要闻",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_western:fetch_investing_cn",
        backup="",
        frequency="live",
        incremental="watermark_cursor",
        backfill="L3",
        authority=0.75,
        doc_type="flash",  # 受控枚举无 news, 同 xinhua_roll/cs_news 媒体流先例
        watermark_key="investing_cn",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "Investing.com 官方中文站公开 RSS (免鉴权), 5 个重要频道 (要闻头条/宏观/经济指标/"
            "外汇/大宗) 各最新 10 条合并去重; pubDate 为 UTC 秒级 ⇒ 换算北京时间即分钟级 PIT。"
            "经 live_scan 生产入口注入的附加腿采集 (07:00-23:00, 1-3 分钟节拍), 独立健康度与"
            "水位。**档位 L3**: 每频道只给最新 10 条, 无分页/日期参数, 历史不可重抓。"
            "频道取舍、未接候选与失败契约见 fetchers_western docstring 与 docs/信息采集_欧美中文要闻源接入_SPEC_20261125.md。"
        ),
    ),
    SourceSpec(
        # 2026-11-25 同批 (用户裁决: 境内不可直连的欧美媒体中文网走本机代理)。
        source_id="overseas_media_cn",
        name="欧美媒体中文网(代理)",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_western:fetch_overseas_media",
        backup="",
        frequency="live",
        incremental="watermark_cursor",
        backfill="L3",
        authority=0.75,
        doc_type="flash",
        watermark_key="overseas_media_cn",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "德国之声经济频道 / 纽约时报中文网 / BBC 中文 / 法广中文公开 RSS, 经本机代理取数 "
            "(env MT_INTEL_OVERSEAS_PROXY, 缺省 http://127.0.0.1:7897 本机 Clash; 设 direct 直连)。"
            "综合频道按标题财经相关度过滤 (简繁两写), 只收近 2 天条目; 时间秒级带时区 ⇒ 分钟级 PIT。"
            "经 live_scan 生产入口附加腿采集, 独立健康度与水位; 代理不可用即整路记红。"
            "**档位 L3**: RSS 只给最新条目, 无分页/日期参数。详见 fetchers_western docstring。"
        ),
    ),
    SourceSpec(
        source_id="cninfo_rating",
        name="巨潮投资评级",
        category="研报",
        channels=("intel_events",),
        primary="intel.fetchers_c5:fetch_cninfo_rating",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.85,
        doc_type="research",
        watermark_key="cninfo_rating",
        extra_fields=(
            "评级",
            "评级变化",
            "前一次评级",
            "是否首次评级",
            "研究机构",
            "目标价下限",
            "目标价上限",
        ),
        retry="none",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "持仓/预期面首批 (2026-09-14 裁决接入; 评估 docs/情报源扩容评估_持仓预期面_20260914.md)。"
            "巨潮官方 webapi 按**发布日期逐日可重抓** (实测 2015-01-05 取 903 行 / 2026-09-11 取 120 行) ⇒ L1。"
            "喂 lt「研报关注度」(Position 输入) 与估值分位的一致预期口径 (现为「收盘÷已披露 EPS」价格代理)。"
            "与 research 分工: 本源是**逐日评级事件面**(评级变化/首覆/目标价), 不回写 research 通道, 幂等键独立。"
            "PIT: publish_date = 巨潮发布日期 (真实公告日) ⇒ 回放可重建。"
            "retry=none: 逐自然日循环, 单日失败由窗口回看 + 幂等 doc_id 自补。"
            "依赖风险: 巨潮需 py_mini_racer 算 Accept-Enckey (akshare 维护), 与 cls 签名族同型; 算法变更即 wrapper 失效, "
            "届时以真探针复测判退役/换道。"
        ),
    ),
    SourceSpec(
        source_id="fund_hold",
        name="机构持仓",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_c5:fetch_fund_hold",
        backup="",
        frequency="weekly",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="market",
        watermark_key="fund_hold",
        extra_fields=(
            "kind",
            "报告期",
            "持有家数",
            "持股总数",
            "持股市值",
            "占流通股比例",
            "占总股本比例",
            "变动方向",
            "变动比例",
        ),
        retry="fixed3",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "持仓/预期面次批 (2026-09-14 裁决**六类全接**: 基金/QFII/社保/券商/保险/信托)。"
            "东财 dataapi.zlsj **按报告期可重抓** (实测 2026 中报 9,143 行六类 / 2016-03-31 报告期 2,467 行) ⇒ L1。"
            "喂 lt Position「机构持仓分位」(§14-4 的恒 None 缺口) 与 crowding_reverse (现走 _mark_unknown)。"
            "**直连端点而非 akshare 包装器**: stock_report_fund_hold 按位置重命名列, 实测列名/列值错位 ⇒ 按字段名取值免疫。"
            "PIT: 响应不含公告日 ⇒ publish_date = **保守可得日**(法定披露截止: 季报 4-30/10-31、中报 8-31、年报次年 4-30), "
            "报告期入 extra; 用截止日 = 防前视 + 重抓不漂移。**回放期不产数据**(可得日早于回放窗口 ⇒ 窗口过滤丢弃), "
            "属预期非伪造 PIT (不写假日期)。"
        ),
    ),
    SourceSpec(
        source_id="margin_detail",
        name="两融明细(个股)",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_c5:fetch_margin_detail",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.8,
        doc_type="market",
        watermark_key="margin_detail",
        extra_fields=(
            "交易所",
            "融资余额",
            "融资买入额",
            "融资偿还额",
            "融券余量",
            "融券卖出量",
            "融券偿还量",
            "融券余额",
            "融资融券余额",
        ),
        retry="none",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "持仓/预期面第三源 (2026-09-14 裁决接入)。沪深交易所两融明细, **按交易日逐日可重抓** "
            "(实测 2026-09-11 取 4,105 行 = 沪 2,000 + 深 2,105; 2020/2015/2012 均可, 2010 空) ⇒ L1 (≥13 年)。"
            "既有 margin 仅市场级汇总, 本源是其**个股级扩展**。**只落盘不消费**: mt SPEC §14.4 原「个股融资不接入、"
            "禁止当作因子」已由用户 2026-09-14 裁决解禁, 但 mt 因子接线与 Flow 维权重重定另行立项 ⇒ 先建数据面 "
            "(与 lhb_yybph「只落盘不消费」同型)。单位: 金额列交易所返回**元**落库保持元, "
            "融券余量/融券卖出量/融券偿还量为**股** (U3, UC-AUDIT-05 收口); 消费侧自行归一, 防重灌。"
            "retry=none: 逐交易日循环, 单日/单腿失败由窗口回看 + 幂等 doc_id 自补。"
        ),
    ),
    SourceSpec(
        source_id="north_summary",
        name="北向成交总额(沪深港通)",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_north:fetch_north_daily_summary",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        # 2026-11-23 回补档校正 L2→L3: `stock_hsgt_fund_flow_summary_em()` 无日期
        # 参数, 只返回当日快照; 传历史日只会得到空集, 不具备按历史日重抓能力。
        backfill="L3",
        authority=0.7,
        doc_type="market",
        watermark_key="north_summary",
        extra_fields=("日期", "通道", "成交总额"),
        retry="none",
        status="blocked_on_upstream",
        note=(
            "R5-14 (2026-09-20 裁决接入): 北向公开维度之一。2024-08 信披改革后个股持股/净买入"
            "永久不可得（intel/config.py:213 口径），本源仅采**成交类**公开字段（沪/深通道成交总额），"
            "为市宽/环境判定补资金面维度。**只落盘不消费**（与 margin_detail 同型，消费接线另行立项）。"
            "**口径放宽（2026-11-20 用户裁决）**：akshare 1.18.64 真实输出（东财 RPT_MUTUAL_QUOTA"
            " 配额表，实测 4 行/13 列）**没有**「成交金额/成交总额」列 ⇒ 金额列优先级改为"
            "「成交金额 → 成交总额 → 成交净买额 → 净买额」；两条路径都把金额统一到**元**"
            "（成交口径上游即元；净买额族上游是**万元** —— akshare stock_hsgt_em.py:88 对原始"
            " netBuyAmt 做了 /10000，故 ×1e4 折算），并在 raw 行 caliber 与"
            " source_health.caliber 双面留痕（turnover / net_buy_amount），下游可区分。"
            "**只取北向行**：资金方向=南向的港股通行一律剔除（禁南向冒充北向）。"
            "两者都缺 ⇒ 整源失败（不以净流入/资金余额顶替）；净买额列对北向行**全零** ⇒ 亦失败"
            "（2024-08-19 起日终净买卖停止披露、上游以 0 占位，2026-11-20 实测北向 3 列金额恒 0.0）"
            "—— 不许静默补 0。"
            "**2026-11-20 主控裁决: status 改 blocked_on_upstream**（不是 retired：退役属不可逆的"
            "用户级裁决，上游不可用是可逆技术状态）。该源当前**唯一有意义的金额字段自 2024-08-19 起"
            "停止披露**（上证发〔2024〕106 号，深交所同步；证据 docs/research/"
            "中线池研究_牛股实证_20260908.md:82、docs/中线股票池建设方案_SPEC_20260908.md:153、"
            "docs/中短线股票池建设方案_SPEC_20260909.md:200），故已移出 run_batch 取数循环与"
            " _DATA_PLANE_SOURCES（不再每日产生失败噪声）。失败原因码 **upstream_net_buy_discontinued**"
            " + since=2024-08-19 已落进 NorthFetcherError（→ source_health.note，仅失败侧）。"
            "**恢复条件 = 上游恢复披露 或 换到有真实成交类金额的源**；届时净买额/成交两条路径与"
            " caliber 留痕可直接启用，无需改契约。"
            "2026-10-05 评估 P0-2 补接线: 此前 status=active + fetcher 落地却**全仓零调用方**"
            "（documents/source_health/watermarks 三面零行），现经 run_batch `_run_phase2_sources`"
            " 的 `_DATA_PLANE_SOURCES` 档接入（**健康度 + 水位**; 本表不在"
            " `raw_archive.ARCHIVE_SOURCES` 白名单 ⇒ raw 只在批内传递、**不落盘**; 不写 documents）。"
            "2026-11-23 回补档校正 L2→L3: 回补入口 (backfill._BACKFILL_FETCHERS) 不登记本源 —— "
            "该 fetcher 调用的 `stock_hsgt_fund_flow_summary_em()` 无日期参数, 传历史日拿不到"
            "历史快照, 不存在可按日重抓的窗口; 实时采集面与 blocked_on_upstream 状态不变。"
        ),
    ),
    SourceSpec(
        source_id="north_top10",
        name="北向十大成交活跃股(成交金额口径)",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_north:fetch_north_top10",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L2",
        authority=0.7,
        doc_type="market",
        watermark_key="north_top10",
        extra_fields=(
            "trade_date",
            "code",
            "name",
            "market",
            "mutual_type",
            "rank",
            "deal_amt",
            "buy_amt",
            "sell_amt",
            "net_buy_amt",
            "net_buy_unavailable_reason",
            "buy_sell_unavailable_reason",
            "close_price",
            "change_rate",
            "turnoverrate",
            "mutual_ratio",
            "caliber",
        ),
        retry="none",
        status="active",
        note=(
            "R5-14 (2026-09-20 裁决接入): 北向公开维度之二（交易所每日公布的十大成交活跃股）。"
            "**2026-11-20 复活（口径改为成交金额）**: PR #10977 依据「akshare 1.18.64 无"
            " stock_hsgt_top10_em」判 blocked_on_upstream；新证据是**东方财富数据中心"
            " RPT_MUTUAL_TOP10DEAL 仍在每日公布本源**（datacenter-web.eastmoney.com/api/data/v1/get，"
            "reportName=RPT_MUTUAL_TOP10DEAL）。2026-11-20 实测 2026-11-10/11-12/11-20 各 40 行"
            " = 4 类 × 10 只（MUTUAL_TYPE 001=沪股通、003=深股通、002/004=港股通/南向），北向"
            " 20 行/日、DEAL_AMT 20/20 齐全；历史 2018-01-02、2020-01-02、2025-06-10 同样可重抓"
            " ⇒ 至少 8 年可回溯（档位仍保守登记 L2，未做全历史覆盖探针）。"
            "**口径 = 成交金额**: raw 落 deal_amt（= DEAL_AMT 北向通道成交金额，元；**不是**"
            " DEAL_AMOUNT 该股全市场成交额）、rank、mutual_type + market（沪股通/深股通）、"
            " close_price/change_rate/turnoverrate/mutual_ratio（后三者为百分数，不除 100），并带"
            " caliber=turnover（经 _raws_caliber → source_health.caliber 同步留痕）。"
            "**净买额上游不披露**: 北向 NET_BUY_AMT 自 2024-08-19 起停披、上游北向行恒为 null"
            "（同日南向行有真实值）⇒ raw 落 net_buy_amt=None + net_buy_unavailable_reason="
            "「upstream_net_buy_discontinued since=2024-08-19」，**严禁填 0**；BUY_AMT/SELL_AMT"
            " 同为 null，另带 buy_sell_unavailable_reason。"
            "**诚实失败不变量**: 接口不可达（传输层 3 次指数退避后仍失败）/ success=false / 当日"
            " 0 行 / 行数≠20（沪 10 + 深 10，名次 1..10 无跳号重号）/ 必需字段失效 / 全零金额 ⇒ 抛"
            " NorthFetcherError（reason= 原因码，进 source_health.note），绝不返回空列表冒充成功；"
            "只有单市场 10 行 ⇒ **整日失败**（不落 partial 行：半日截面不得以完整交易日语义进"
            "水位与回补窗口）。"
            "**数据面档**: run_batch _DATA_PLANE_SOURCES + std_entries（健康度 + 水位；raw 只在"
            "批内传递、不写 documents）—— 标题含公司名，进 rules._KIND_RULES 子串匹配会伪造事件"
            "（2026-09-14 margin_detail「电投产融→扩产投产」同型）。"
            "**2026-11-23 回补接线**: backfill._BACKFILL_DATA_PLANE_FETCHERS 已登记 —— 按交易日"
            "重抓 raw 后落 `raw_archive.ARCHIVE_SOURCES` 归档并记 backfill 健康度，仍**不写"
            " documents**（保数据面口径）；空窗有交易日却 0 条会染红，不冒充完整。"
            "retry=none: fetcher 内部按"
            "单请求 3 次退避，源级 fixed3 会重抓整窗造成 9 倍请求放大。"
            "QMT（MiniQMT xtdata northfinancechange1d / BigQMT DataPort）仍无个股级榜单接口，"
            "不得用通道聚合资金流或十大股东榜冒充；本条是**新增数据通道**，不推翻 QMT 侦察结论。"
        ),
    ),
    SourceSpec(
        source_id="ts_comment",
        name="千股千评(全市场情绪截面)",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_tscomment:fetch_ts_comment",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        # L3 依据（2026-11-20 实测）: 同一 reportName 按 2026-11-19 / 11-18 / 11-13 /
        # 10-30 等历史日过滤一律 success=false code=9201「返回数据为空」; 不加日期过滤取
        # 整表时 count=5206 且全部行 TRADE_DATE 都是最新日 ⇒ 上游只保留最新一日快照,
        # 历史不可重抓。错过即永久缺失 ⇒ raw 必须归档（与「可再生源不归档」不冲突）。
        backfill="L3",
        authority=0.7,
        doc_type="market",
        watermark_key="ts_comment",
        extra_fields=(
            "综合得分(分)",
            "市场排名(名)",
            "排名变化(名次)",
            "关注指数(指数点)",
            "机构参与度(比例0-1)",
            "控盘类型(码)",
            "主力净流入(元)",
            "主力买入占比(比例0-1)",
        ),
        # 单页退避在 fetcher 内（common.retry.RetryPolicy, 3 次）; 批次层不重试整源,
        # 防 11 页快照被外层再放大 5 倍（retry=polite 的最坏路径）。
        retry="none",
        status="active",
        note=(
            "2026-11-20 接入: 东方财富数据中心 RPT_DMSK_TS_STOCKNEW（千股千评），"
            "datacenter-web 直连、全市场每日一行一股的**现成情绪面**。口径与字段见 "
            "docs/信息采集建设方案_SPEC_20260825.md §8.7 与 intel/fetchers_tscomment.py 模块 docstring; "
            "字段落 raw 行 fields，键 = 「中文名(单位)」，**不填 0**。"
            "实测（2026-11-20）: 5,206 行 / 5,206 个不同代码 / 11 页（pageSize=500）; "
            "综合得分 42.50–88.11 / 关注指数 58.0–96.0 / 机构参与度 0.0198–0.7364（比例 0–1，"
            "页面 ×100 显示百分比）/ 市场排名 1–5224; 控盘类型 0/1/2/3 分别对拍 "
            "RPT_DMSK_TS_STOCKEVALUATE.PARTICIPATE_TYPE_CN = 不控盘/轻度/中度/完全; "
            "RATIO=超大单买入占比+大单买入占比（全 5,206 行复算误差 1.1e-16）; "
            "RATIO_3DAYS=RATIO 近 3 日均值（39 日历史复算精确相等）; RATIO_50DAYS 上游值（历史不足 50 日, 未复算）。"
            "**更新节奏与取日**: 同族 RPT_CUSTOM_STOCK_SHARES_A_THOUSAND_COMMENTS 的 "
            "REPORT_NAME=STOCK_MARKET_FOCUS 对 000001 记 UPDATE_DATE=2026-11-20 16:30:00, "
            "盘后批 15:45 起跑 ⇒ 只能取**上一已结束交易日**快照（与两融同款 _ended_trading_day）; "
            "水位推进到实际采集日（T-1），不谎报 T。"
            "**与既有源的关系**: 与 cninfo_rating（评级事件）/ margin_detail（个股两融）/ "
            "north_summary（北向金额）语义不同, 不重叠; 同族 RPT_DMSK_TS_STOCKEVALUATE 是单股"
            "历史接口, 本源不做按股循环/历史回补。"
            "**数据面 raw-only**: 登记 _DATA_PLANE_SOURCES（只记健康度+水位, 不进事件/池管线; "
            "标题含公司名, 进 rules._KIND_RULES 会伪造事件, 见该集合注释）; 因 L3 不可再生, "
            "同时登记 raw_archive.ARCHIVE_SOURCES 按日归档（约 5,206 行/日）。"
            "**失败面**: 0 行 / <4000 行 / success=false / 页数或条数漂移 / 重复代码 / "
            "TRADE_DATE 不符 / 期望字段整列缺失 ⇒ 抛 TsCommentFetcherError, 批次记 ok=0、"
            "水位不推进, 绝不交半份或补 0。"
        ),
    ),
    SourceSpec(
        source_id="gdhs",
        name="股东户数",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_c5:fetch_gdhs",
        backup="",
        frequency="weekly",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="market",
        watermark_key="gdhs",
        extra_fields=(
            "报告期",
            "股东户数",
            "上期户数",
            "户数增减",
            "户数增减比例",
            "户均持股市值",
        ),
        retry="fixed3",
        status="active",
        shadow_until="2026-09-16",
        note=(
            "持仓/预期面第四源 (2026-09-14 裁决接入)。东财股东户数, **按报告期可重抓** "
            "(实测 2026-06-30 报告期 5,403 行 / 2016-03-31 报告期 2,516 行) ⇒ L1 (≥10 年)。"
            "**只落盘不消费**: mt SPEC §14.4 原「股东户数不接入、禁止当作因子」已由用户 2026-09-14 裁决解禁, "
            "消费侧接线另行立项 (与 margin_detail 同批)。"
            "PIT: publish_date = 东财「公告日期」= **真实公告日** (实测 2026 中报 2026-08-31) ⇒ 回放可重建; "
            "缺公告日行回落保守可得日。"
        ),
    ),
    SourceSpec(
        source_id="overseas_us",
        name="美股行情",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_phase2:fetch_overseas_us",
        backup="akshare 新浪指数",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L3",
        authority=0.7,
        doc_type="market",
        watermark_key="overseas_us",
        extra_fields=("movers",),
        retry="none",
        status="active",
        note="腾讯 qt.gtimg.cn GBK 30只/批 + us_watch 映射 (afterclose 采集, 次日盘前消费)。"
        "2026-09-13 档位校正 L1→L3: fetcher 的 `since` 形参**函数体零引用**(只出现在签名), 数据 ="
        "指数最新一行 + 实时报价, publish_date = `day or cn_trading_day()` ⇒ 无任何按历史日期取数的"
        "能力, 回放实抓会把「当日实时值」以回放日戳落库 (与 hot_rank 同型); `_run_phase2_sources`"
        " 的内联块已按 L3 守卫跳过 (2026-09-13 审计 P1 同族补口)。数据面取舍: 回放库因此**不再有**"
        "海外映射 documents/题材入池 (`_process_overseas` 消费面) —— 属固有差异而非静默缺失,"
        "留痕 = 健康行 ok=0 + 本注",
    ),
    SourceSpec(
        source_id="restricted_release",
        name="解禁日历",
        category="日历",
        channels=("intel_events",),
        primary="intel.fetchers_c3:fetch_restricted_release",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="calendar",
        watermark_key="restricted_release",
        extra_fields=("解禁数量", "限售股类型", "解禁类别", "占总股本比例", "占解禁前流通市值比例"),
        retry="fixed3",
        status="active",
        note="akshare 解禁汇总按日，喂 landmine 证据；限售股类型/解禁类别 2026-11-22 补齐",
    ),
    SourceSpec(
        source_id="xtquant_market",
        name="行情/财务底座",
        category="行情",
        channels=("market_data",),
        primary="xtquant:xtdata (全市场清单/1d/1m/财务8表, QMT 按需下载)",
        backup="",
        frequency="ondemand",
        incremental="snapshot_full",
        backfill="L1",
        authority=1.0,
        doc_type="market",
        watermark_key="xtquant_market",
        extra_fields=(),
        retry="none",
        status="active",
        note="可投域/题材强度的市场数据底座 (股票池 SPEC L0 供给); 回补走 backfill_intel_market_data",
    ),
    SourceSpec(
        source_id="forecast",
        name="业绩预告/快报",
        category="公告",
        channels=("intel_events",),
        primary="intel.fetchers_c4:fetch_forecast",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.8,
        doc_type="announcement",
        watermark_key="forecast",
        extra_fields=("报表类型", "预告类型", "变动幅度"),
        retry="polite",
        status="active",
        note="东财 datacenter 直连按 NOTICE_DATE 窗口增量; akshare yjyg/yjkb 包装器已坏弃用",
    ),
    SourceSpec(
        source_id="margin",
        name="两融余额",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_c4:fetch_margin",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.8,
        doc_type="market",
        watermark_key="margin",
        extra_fields=("沪融资余额", "沪融券余额", "深融资余额", "深融券余额"),
        retry="polite",
        status="active",
        note="沪深两市市场级汇总 (沪元→亿归一), 不落 per-stock",
    ),
    SourceSpec(
        source_id="etf_share",
        name="ETF份额",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_c4:fetch_etf_share",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L2",
        authority=0.7,
        doc_type="market",
        watermark_key="etf_share",
        extra_fields=("沪份额合计", "深份额合计"),
        retry="polite",
        status="active",
        note="上交所按日可回溯含环比; 深交所仅当日快照; 市场级汇总",
    ),
    SourceSpec(
        source_id="block_trade",
        name="大宗交易",
        category="盘面",
        channels=("intel_events",),
        primary="intel.fetchers_c4:fetch_block_trade",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L1",
        authority=0.7,
        doc_type="market",
        watermark_key="block_trade",
        extra_fields=("折溢率", "成交额", "买方营业部", "卖方营业部"),
        retry="none",
        status="active",
        note="akshare stock_dzjy_mrmx 按日全市场明细, per-stock",
    ),
    SourceSpec(
        source_id="sina_roll",
        name="新浪滚动新闻",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_sina_roll",
        backup="",
        frequency="preopen",
        incremental="snapshot_full",
        backfill="L3",
        authority=0.7,
        doc_type="flash",
        watermark_key="sina_roll",
        extra_fields=(),
        retry="none",
        status="active",
        note="feed.mix.sina.com.cn 财经 lid=2515 滚动 1-2 页; 无游标无回溯, 独立记账",
    ),
    SourceSpec(
        source_id="em_724",
        name="东财7x24快讯",
        category="快讯",
        channels=("intel_events",),
        primary="intel.fetchers_gov:fetch_em_flash",
        backup="",
        frequency="preopen",
        incremental="snapshot_full",
        backfill="L2",
        authority=0.7,
        doc_type="flash",
        watermark_key="em_724",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "np-weblist getFastNewsList realSort 游标翻页可回溯(无跨日游标存储, 独立记账); "
            "雪球 livenews 匿名400证伪不落地。2026-11-23 回补重定向: 历史回补改走专用 "
            "L1 源 em_724_l1 (按业务日 sortEnd 直跳), 本源 snapshot_full 无跨日游标, "
            "不能把当日实时窗口冒充历史日。"
        ),
    ),
    SourceSpec(
        # 2026-11-20 接线: 东财 7×24 **按业务日历史**回补 (L1, 2018 起可寻址)。
        # 为什么不复用 em_724: 后者 incremental=snapshot_full 且无跨日游标, 混用会
        # 改幂等键语义 (同 lhb 注记的教训); 本 id 专供 backfill 入口逐日重抓。
        # channels 为空: **不进实时采集执行面/派发**, 只经 intel.backfill 按日回补
        # 落 documents —— 若填 intel_events 会被「活跃源必须出现在 run_batch/
        # live_scan 代码面」的接线闸判为死接线, 而本源的定位本来就不是实时链。
        source_id="em_724_l1",
        name="东财7x24快讯(历史回补)",
        category="快讯",
        channels=(),
        primary="intel.fetchers_em724:fetch_em_flash_day",
        backup="",
        frequency="ondemand",
        incremental="snapshot_full",
        backfill="L1",
        authority=0.7,
        doc_type="flash",
        watermark_key="em_724_l1",
        extra_fields=(),
        retry="none",
        status="active",
        note=(
            "L1 按业务日全量: np-weblist getFastNewsList, sortEnd=目标日 23:59:59 "
            "(epoch 微秒) 直跳后按 realSort 回翻到当日 00:00 (fetchers_em724)。"
            "2026-11-20 实测单日 5–9 请求 / 0.66–1.21 s; 4 抽样日条数 2023-11-10=540 / "
            "2024-11-11=461 / 2025-11-10=570 / 2026-06-10=801; showTime 为秒级真实发布"
            "时间 ⇒ 分钟级 PIT。深度: 2018 起可寻址但稀疏 (复测 2018-01-10=3 / "
            "2018-03-09=0 / 2018-11-09=3 条), 2019 起 200+/日 (2019-12-10=198); 2017 "
            "稀疏、2013 空 ⇒ 回补入口按 fetchers_em724.EM724_REACH_FLOOR 设闸。"
            "幂等 URL=finance.eastmoney.com/a/{code}.html; 与实时链 em_724 分源记账。"
        ),
    ),
    SourceSpec(
        source_id="disclosure_calendar",
        name="财报预约披露",
        category="日历",
        channels=("intel_events",),
        primary="intel.fetchers_c4:fetch_disclosure_calendar",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L3",
        authority=0.7,
        doc_type="calendar",
        watermark_key="disclosure_calendar",
        extra_fields=("披露时间", "报告期"),
        retry="fixed3",
        status="active",
        note="预约披露时间表 PIT 快照 (未来 30 日窗口, cap 500); period 候选降级",
    ),
    SourceSpec(
        source_id="pbc_omo",
        name="央行公开市场操作",
        category="政策",
        channels=("intel_events",),
        primary="intel.fetchers_c4:fetch_pbc_omo",
        backup="",
        frequency="afterclose",
        incremental="watermark_date",
        backfill="L3",
        authority=0.9,
        doc_type="policy",
        watermark_key="pbc_omo",
        extra_fields=(),
        retry="polite",
        status="active",
        note="pbc.gov.cn 公告列表页 (近 7 日窗口, 列表级不抓正文)",
    ),
    SourceSpec(
        source_id="cls",
        name="财联社快讯",
        category="快讯",
        channels=(),
        primary="",
        backup="",
        frequency="preopen",
        incremental="watermark_cursor",
        backfill="L3",
        authority=0.85,
        doc_type="flash",
        watermark_key="cls",
        extra_fields=(),
        retry="none",
        status="retired",
        retired_at="2026-08-18",
        note=(
            "双通道失效(直连404+akshare404)；2026-08-26 再探证伪: v1/roll 签名算法已升级 "
            "(md5 排序拼接三变体+urlencode 全 10012), nodeapi GET/POST 均 404 —— 维持退役"
        ),
    ),
)

# ---- 来源权威度 (自 news_impact._AUTHORITY_BY_SOURCE 上移, 逐字复制) ----
AUTHORITY_BY_VENDOR: dict[str, float] = {
    "新闻联播": 1.0,
    "新华社": 1.0,
    "人民日报": 1.0,
    "央视": 1.0,
    "央广": 1.0,
    "财联社": 0.85,
    # 四大证券报同档 0.85 (2026-09-14 补 证券日报: 原表只到三家, 与本批
    # zqrb_news 接入同批补齐 —— 缺键会让 authority_for 走 spec.authority 兜底,
    # 结果虽同为 0.85, 但「表里没有」会让人误判该报未纳权威体系)。
    "证券时报": 0.85,
    "中国证券报": 0.85,
    "上海证券报": 0.85,
    "证券日报": 0.85,
    "上证报": 0.85,
    "中证报": 0.85,
    "同花顺": 0.7,
    "新浪": 0.7,
    "腾讯": 0.7,
    "网易": 0.7,
    "东方财富": 0.7,
    "金十": 0.8,
    "华尔街见闻": 0.8,
    # 2026-11-25 investing_cn 同批: Investing.com 中文站 (欧美原稿中译), 介于聚合商 0.7
    # 与金十/华尔街见闻 0.8 之间 —— 一手为外媒原稿, 但经站方编译, 不按原媒体权威计。
    "英为财情": 0.75,
}

# ==== URL → source_id 唯一权威表 (2026-10-06 普查 #9 裁决 (b), 决策 1) ====
#
# 为什么需要本表
# ==============
# 生产库实测 ``documents.source_id='gov_flash'`` **58,991 行零残留**地落在三个
# **非部委** host 上 (只读抽验 2026-10-06) —— ``sina://`` 31,300 ｜
# ``news.10jqka.com.cn`` 16,186 ｜ ``wallstreetcn.com`` 11,505, 其余 host **0 行**。
# 即：``gov_flash`` 从来不是「部委快讯」, 而是 ``fetch_gov_flash`` 四路合并后的
# **残余聚合桶**; 而两条采集链此前各自用 if/elif 硬编码推导, 推出来的结果**互不相同**
# (``run_batch`` 只认 cctv/jin10, ``live_scan`` 另认 xinhua) ⇒ 同一 raw 走两条链
# 得到不同 ``source_id`` / ``doc_type``。本表把推导收敛成**单一权威**, 两条链只调
# :func:`sid_from_url`, 自己不再持有任何映射。
#
# 纪律 (必读, 改本表前先看)
# ========================
# 1. **``gov_flash`` 保留为残余桶, 不新增 ``unknown`` 源**: 未命中任何一条 = 真
#    无法判别的聚合残留 ⇒ 落在 gov_flash (其 spec 已如实声明为聚合通道)。
# 2. **本表全部条目必须指向** :data:`SOURCES` **里已登记的 source_id**
#    (钉子 tests/test_intel_sid_from_url_20261006.py; 防悬空 id 静默落残余桶)。
# 3. **本表是纯数据 + 纯函数, 零外部依赖** (同本模块零依赖 import 纪律)。
# 4. **绝不在** ``run_batch.py`` / ``live_scan.py`` **里写字面量源 id**: 棘轮
#    ``quality_ratchet.measure_intel_health_unwired`` 按「字面量 ``"<sid>"`` 是否
#    出现在那两个文件」判接线, 而 ``tests/test_intel_collection_closure.py`` 对
#    ``{"sina","ths_flash","wscn"}`` 走**精确等值**断言 ⇒ 把那三个 id 写进执行面
#    会立即红。映射放本表、经 :func:`sid_from_url` **间接**调用即两全。
#
# 与 store.py ``_LEGACY_URL_SID`` 的关系: 后者只服务
# ``backfill_document_meta`` 的 ``source_id=''`` 历史残留行 (纯一次性回填),
# 覆盖 scheme 更宽但**不区分 host** (结构上无法区分, 见该处注释)。两表有交集,
# 但**判据面不同**, 不是同语义双实现: 本表管「**新写入归属**」, 那张管「存量回填」。

#: URL **scheme** → source_id。``xinhua`` 一并与 ``xinhua_roll`` 绑定 (live_scan 原
#: 分支只认 ``xinhua://`` 前缀, 行为等价); ``sina`` / ``ths`` / ``wscn`` 是采集侧
#: 合成的稳定键 (fetchers_gov / fetchers_ths), 不依赖上游自报字段。
URL_SCHEME_SID: dict[str, str] = {
    "sina": "sina",
    "ths": "ths_flash",
    "wscn": "wscn",
    "xinhua": "xinhua_roll",
    "cctv": "cctv",
    "jin10": "jin10",
}

#: URL **host** 后缀 → source_id。比较用 ``urlparse(url).hostname`` **小写**后
#: 做「等于或 ``.`` 子域」匹配 (即 ``news.10jqka.com.cn`` 命中
#: ``news.10jqka.com.cn`` 本身与其任意子域, 但**不**命中 ``xnews.10jqka.com.cn``
#: 这类前缀粘连)。**不用子串匹配** —— 旧实现 ``"news.cn" in url`` 会把
#: ``news.cnstock.com`` 之类的也吞进来。
URL_HOST_SID: dict[str, str] = {
    # 同花顺 7x24 (ths_flash): https://news.10jqka.com.cn/…
    "news.10jqka.com.cn": "ths_flash",
    # 华尔街见闻 (wscn): https://wallstreetcn.com/… / https://api-one.wallstcn.com/…
    "wallstreetcn.com": "wscn",
    # 新华社电稿 (xinhua_roll): https://www.news.cn/…
    "news.cn": "xinhua_roll",
}


def _host_matches(host: str, suffix: str) -> bool:
    """``host`` 是否等于 ``suffix`` 或其子域 (点分标签边界, 非裸子串)。"""
    return host == suffix or host.endswith("." + suffix)


def sid_from_url(url: str) -> str:
    """``url`` → source_id —— **URL 归属的唯一权威**, 未命中返回 ``""``。

    ``""`` 的语义是「本表判不出」, **不是**「残余桶」: 由调用方自行决定残余归属
    (采集链两条分支的既有裁决 = ``gov_flash`` 聚合桶), 本函数不替调用方兜底 ——
    否则 ``run_batch._doc_source_meta`` 那种「判不出 ⇒ "" 丢给旧 source 标签」的
    消费者会被静默改成 gov_flash。

    判据顺序 (先 scheme 后 host): scheme 是**采集侧自己合成**的稳定键, 可信度高于
    任何自报字段; host 是上游给的, 只在 scheme 判不出时才用。
    """
    u = str(url or "").strip()
    if not u:
        return ""
    scheme, sep, _rest = u.partition("://")
    if sep:
        sid = URL_SCHEME_SID.get(scheme.lower(), "")
        if sid:
            return sid
    # 无 scheme 的裸串交给 urlparse: 它按相对 URL 解析, netloc 落在第一个 "/" 前,
    # 故 "news.10jqka.com.cn/x" 同样取到 host (不必手工补 "//")。
    host = (urlparse(u).hostname or "").lower()
    if not host:
        return ""
    for suffix, sid in URL_HOST_SID.items():
        if _host_matches(host, suffix):
            return sid
    return ""


__all__ = [
    "SOURCES",
    "AUTHORITY_BY_VENDOR",
    "URL_SCHEME_SID",
    "URL_HOST_SID",
    "sid_from_url",
]
