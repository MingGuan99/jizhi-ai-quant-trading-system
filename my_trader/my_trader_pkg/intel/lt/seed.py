"""长线池首批候选种子 (SPEC 20260908 §11.2, 研究归档三).

2026-09-08 用户裁决 (§14-3): 首批候选直接进 lt.watch **仅观察不部署**
(observe_only=true); EPS 三情景留空 (待深度研究人工录入, 禁止自动预测);
每标的必带 thesis/catalysts/falsify (逻辑假设登记制 §8.4). 种子幂等
(hypothesis_id 按 code 派生, 重跑覆盖不重复).

研究样例免责: 本表为研究样例, 全部须经可投域硬闸 + 深度研究复核后才有
配置资格, 不构成投资建议; 「未核实」项 (研究归档三汇总) 复核前不得晋级.
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

logger = logging.getLogger("intel.lt.seed")

# (code, name, sector_id, thesis, catalysts, falsify)
WATCH_SEED: tuple[tuple[Any, ...], ...] = (
    # ---- 进攻核心: 人形机器人 ----
    (
        "601689",
        "拓普集团",
        "humanoid-robot",
        "直线/旋转执行器国内份额领先 (执行器 50-70% 份额集中拓普/三花口径), 特斯拉 Optimus 量产爬坡带动第二成长曲线",
        ("特斯拉 Optimus 零件采购指引 9 月提至 1000 台/周", "2027-2028 百万台远期预期"),
        ("机器人量产爬坡不及预期", "机器人收入占比低致估值先行"),
    ),
    (
        "002050",
        "三花智控",
        "humanoid-robot",
        "执行器+液冷双卡位, 人形机器人执行器核心供应商候选",
        ("执行器国产稀缺环节放量", "Optimus 供应商链确认"),
        ("订单预期反复高波动", "主业汽零周期波动"),
    ),
    (
        "688017",
        "绿的谐波",
        "humanoid-robot",
        "谐波减速器国产龙头, 人形机器人关节核心零部件",
        ("机器人量产带来谐波减速器量价齐升",),
        ("量产爬坡不及预期", "价格竞争加剧"),
    ),
    (
        "003021",
        "兆威机电",
        "humanoid-robot",
        "灵巧手微型传动系统卡位, 人形机器人手部环节稀缺标的",
        ("灵巧手方案定型与放量",),
        ("灵巧手技术路线未定型", "客户认证节奏"),
    ),
    # ---- 进攻核心: AI 算力与国产链 ----
    (
        "002463",
        "沪电股份",
        "ai-compute",
        "AI 服务器高端 PCB 核心供应商, 2025 年胜宏同类逻辑 (AI PCB 高多层/HDI 量价齐升)",
        ("800G/1.6T 交换机 PCB 放量", "AI 服务器出货上修"),
        ("客户集中度高", "3.2T 迭代空档"),
    ),
    (
        "002837",
        "英维克",
        "ai-compute",
        "数据中心液冷全链条 (字节 2026 全量液冷 1.5GW 口径), 国产算力基建直接受益",
        ("国产 AIDC 液冷渗透率上行", "字节/运营商 capex 兑现"),
        ("液冷价格竞争", "capex 节奏波动"),
    ),
    (
        "300442",
        "润泽科技",
        "ai-compute",
        "算力 IDC 运营, AI 算力租赁需求爆发受益",
        ("算力租赁价格与上架率", "AIDC 扩容"),
        ("重资产负债", "电价/能耗政策"),
    ),
    (
        "688041",
        "海光信息",
        "ai-compute",
        "国产 CPU/DCU 双线, 国产 AI 芯片份额破 41% 三强之一",
        ("国产算力从 0 到 1 加速", "信创+智算双轮"),
        ("先进制程代工受限", "竞争加剧"),
    ),
    (
        "600183",
        "生益科技",
        "ai-compute",
        "覆铜板龙头, AI 服务器高速 CCL 升级直接受益",
        ("高速覆铜板量价齐升", "AI 材料国产替代"),
        ("原材料铜箔涨价", "行业扩产过剩"),
    ),
    # ---- 进攻核心: AI 应用与端侧 ----
    (
        "002241",
        "歌尔股份",
        "ai-application",
        "AI 眼镜代工龙头 (2026H1 全球出货 870 万台 +322%), 端侧硬件核心受益",
        ("AI 眼镜出货上修 (Meta 2000 万副目标)", "国产四家进全球前十"),
        ("高通芯片涨价挤压中价位", "竞争格局未固化"),
    ),
    (
        "002273",
        "水晶光电",
        "ai-application",
        "光波导/光学元件, AI 眼镜光学核心环节",
        ("光波导方案渗透率上行",),
        ("技术路线切换", "客户集中"),
    ),
    (
        "688111",
        "金山办公",
        "ai-application",
        "办公 Agent 收入兑现 (WPS 365 +60.84% 连续六季超 60%), Agent 商业模式重估",
        ("Agent 订阅收入占比上行", "企业级 AI 智能体市场 449 亿→3320 亿 (2029)"),
        ("Agent 收入占比仍低", "估值不便宜"),
    ),
    (
        "300170",
        "汉得信息",
        "ai-application",
        "企业 Agent 交付, AI 业务收入近 3 倍增长",
        ("企业 Agent 订单落地",),
        ("交付毛利率", "竞争加剧"),
    ),
    # ---- 进攻核心: 创新药出海与合成生物 ----
    (
        "600276",
        "恒瑞医药",
        "innovative-drug",
        "BD 出海龙头 (与 BMS 152 亿美元合作), 减重药瑞普泊肽 III 期减重 19.2% + ADC 管线",
        ("BD 首付+里程碑到账", "9 月医保国谈", "减重药放量"),
        ("研发失败", "美国生物安全法案类政策风险"),
    ),
    (
        "688506",
        "百利天恒",
        "innovative-drug",
        "双抗 ADC, 84 亿美元 BMS BD 先例 (发行价 24.7→最高 414 元) 的管线重估逻辑",
        ("ADC 里程碑兑现",),
        ("单一管线依赖", "BD 审美疲劳"),
    ),
    (
        "002422",
        "科伦药业",
        "innovative-drug",
        "科伦博泰 ADC 平台出海, 大输液基本盘+创新药第二曲线",
        ("ADC BD 落地", "国谈品种放量"),
        ("集采压力", "研发进展"),
    ),
    (
        "688065",
        "凯赛生物",
        "innovative-drug",
        "合成生物主业最纯 (2026H1 净利 +20.75% 兑现度最高), CBAM 碳关税+生物制造入十五五",
        ("生物基材料放量", "碳关税落地"),
        ("氨基酸价格战", "产能爬坡"),
    ),
    # ---- 确定性配置: 半导体设备材料 ----
    (
        "002371",
        "北方华创",
        "semi-equipment",
        "刻蚀/薄膜平台化龙头, 存储扩产最确定的国产设备增量 (长存订单 2026 预计超 80 亿口径)",
        ("长鑫+长存 10-12 万片/月扩产", "国产化率 26%→43%"),
        ("市值近 5000 亿估值偏高", "出口管制升级"),
    ),
    (
        "688012",
        "中微公司",
        "semi-equipment",
        "刻蚀设备国产替代核心, 存储/先进制程双线受益",
        ("招标量 +35% 兑现", "先进制程验证突破"),
        ("估值偏高", "地缘政策"),
    ),
    (
        "688072",
        "拓荆科技",
        "semi-equipment",
        "薄膜沉积设备国产替代, 存储扩产直接受益",
        ("存储设备采购落地",),
        ("客户集中", "研发不及预期"),
    ),
    (
        "688008",
        "澜起科技",
        "semi-equipment",
        "内存接口芯片龙头, 存储超级周期 (HBM/企业级 SSD) 共振",
        ("DDR5/HBM 渗透率上行", "存储涨价链"),
        ("存储周期回落", "竞争"),
    ),
    # ---- 确定性配置: 出海链 ----
    (
        "600089",
        "特变电工",
        "export-chain",
        "变压器出海最强景气 (2026H1 出口 +26.78%, 美国交付周期 160 周+), Q1 国际订单 6.21 亿美元 +30%",
        ("海外订单排至 2028 年", "AI 数据中心+电网改造三重需求"),
        ("关税/地缘", "汇率"),
    ),
    (
        "688676",
        "金盘科技",
        "export-chain",
        "干式变压器+数据中心配套, 出海景气弹性标的",
        ("数据中心干变订单", "海外产能落地"),
        ("出口认证节奏", "竞争"),
    ),
    (
        "600031",
        "三一重工",
        "export-chain",
        "工程机械出海 (出口 +20.8%) + 电动化最强单品 (电动装载机)",
        ("电动化渗透率上行", "海外本地化"),
        ("海外需求周期回落", "汇率"),
    ),
    (
        "000333",
        "美的集团",
        "export-chain",
        "白电出海稳健 (H1 出口 718.9 亿美元), 欧洲热浪带动空调出口 +43.2%",
        ("对欧盟空调/移动空调高增",),
        ("消费需求回落", "关税"),
    ),
    # ---- 确定性配置: 农业生物育种 ----
    (
        "002385",
        "大北农",
        "agriculture",
        "转基因性状端龙头 (丰脉性状占过审品种 60%+), 渗透率 4-7% 对标美国 5 年到 70-90%",
        ("2026 推广面积破 8000 万亩", "73 品种过审初审"),
        ("粮价下行", "推广不及预期"),
    ),
    (
        "000998",
        "隆平高科",
        "agriculture",
        "品种端龙头 (19 个审定品种双品类领先), 种业整合受益",
        ("转基因商业化区域扩至 13 省",),
        ("巴西业务受极端天气冲击", "整合进度"),
    ),
    (
        "002041",
        "登海种业",
        "agriculture",
        "玉米品种龙头, 转基因玉米推广直接受益",
        ("春耕面积指引 (2027)",),
        ("天气/粮价", "品种竞争"),
    ),
    (
        "600313",
        "农发种业",
        "agriculture",
        "种业央企平台, 种业振兴+整合受益",
        ("央企整合预期",),
        ("业绩兑现弱", "政策节奏"),
    ),
    # ---- 事件弹性: 商业航天 ----
    (
        "600118",
        "中国卫星",
        "commercial-space",
        "微小卫星总装 (GW 星座超 60% 任务口径), 星座批次化部署直接受益",
        ("2026 发射卫星超 500 颗", "组网进度"),
        ("发射能力瓶颈", "国企平台弹性有限"),
    ),
    (
        "300762",
        "上海瀚讯",
        "commercial-space",
        "千帆星座载荷, 卫星互联网批次部署受益",
        ("千帆组网加速",),
        ("订单节奏不透明",),
    ),
    (
        "001270",
        "铖昌科技",
        "commercial-space",
        "星载 T/R 芯片, 星座放量核心器件",
        ("星载芯片订单落地",),
        ("军品+民品节奏波动",),
    ),
    # ---- 事件弹性: 固态电池 ----
    (
        "300750",
        "宁德时代",
        "solid-state-battery",
        "硫化物全固态 2027 小批量/2028 量产, 2026 规划 10GWh 全固态产线; 电池代际切换最大 beta",
        ("2027 小批量验证", "半固态装车 Q4"),
        ("全固态成本为铁锂 3-5 倍", "时间表跳票"),
    ),
    (
        "300450",
        "先导智能",
        "solid-state-battery",
        "全固态整线设备唯一方案商 (市占率 70%+ 口径), 设备先行兑现",
        ("全固态产线设备订单",),
        ("设备订单周期波动", "客户资本开支"),
    ),
    (
        "603200",
        "上海洗霸",
        "solid-state-battery",
        "氧化物电解质吨级量产 (2025 年内 +251% 已炒过一轮, 赔率依赖回撤)",
        ("电解质吨级订单",),
        ("估值起点偏高", "技术路线竞争"),
    ),
    # ---- 事件弹性: 军工新域新质 ----
    (
        "688297",
        "中无人机",
        "mil-new",
        "翼龙系列无人装备 (2025 营收 +340% 扭亏), 军贸打开第二成长曲线",
        ("军贸订单", "十五五装备放量"),
        ("订单节奏不透明", "军品压价"),
    ),
    (
        "002389",
        "航天彩虹",
        "mil-new",
        "彩虹系列无人机+中东军贸, 无人装备核心受益",
        ("军贸大单落地",),
        ("交付节奏", "汇率"),
    ),
    (
        "002414",
        "高德红外",
        "mil-new",
        "红外/制导 (2025 年获 6.85 亿外贸合同), 弹药消耗逻辑",
        ("外贸合同持续", "合同负债增长"),
        ("军品价格谈判", "民品拖累"),
    ),
    # ---- 事件弹性: 核聚变与核电 ----
    (
        "601985",
        "中国核电",
        "fusion-nuclear",
        "核电运营 (十五五首批 8 台核准, 2027 投产高峰), 订单能见度 10 年+分红属性",
        ("机组投产高峰 2027", "后续核准节奏"),
        ("核准节奏波动", "电价政策"),
    ),
    (
        "600363",
        "联创光电",
        "fusion-nuclear",
        "聚变磁体, 2026H2 聚变招标密集释放直接受益",
        ("BEST/环流招标落地",),
        ("聚变纯概念炒作", "市值小波动剧烈"),
    ),
    (
        "688776",
        "国光电气",
        "fusion-nuclear",
        "真空室/偏滤器, 聚变装置核心部件",
        ("聚变招标落地",),
        ("兑现周期长", "主题退潮"),
    ),
    (
        "688122",
        "西部超导",
        "fusion-nuclear",
        "低温超导线材 (聚变+核磁共振双需求)",
        ("聚变线材订单", "高温超导突破"),
        ("估值偏高", "订单节奏"),
    ),
    # ---- 观察: 低空经济 ----
    (
        "002085",
        "万丰奥威",
        "low-altitude",
        "通航整机+钻石飞机, 低空政策框架全面落位后的适航证节奏恢复逻辑",
        ("eVTOL 适航证获批恢复", "通航订单"),
        ("监管节奏不可控", "2024 爆炒透支"),
    ),
    (
        "001696",
        "宗申动力",
        "low-altitude",
        "航空活塞动力, 低空飞行器动力系统卡位",
        ("eVTOL 动力配套",),
        ("适航进度", "主业摩托周期"),
    ),
    (
        "688631",
        "莱斯信息",
        "low-altitude",
        "低空空管系统, 低空基建先行环节",
        ("空管系统招标", "示范区落地"),
        ("订单落地节奏", "主题退潮"),
    ),
    # ---- 观察: 数据要素 ----
    (
        "300212",
        "易华录",
        "data-elements",
        "数据湖运营, 数据要素价值释放年+入表→ABS 闭环",
        ("地方授权运营落地", "数据资产化"),
        ("数据收入占比极低", "重资产包袱"),
    ),
    (
        "000032",
        "深桑达A",
        "data-elements",
        "中国电子数据平台, 公共数据运营稀缺国资标的",
        ("授权运营协议", "数据产品分成"),
        ("商业模式早期", "政策节奏"),
    ),
    (
        "002368",
        "太极股份",
        "data-elements",
        "政务 IT/云, 数据要素平台建设+运营转型",
        ("政务云+数据运营",),
        ("转型兑现慢", "应收压力"),
    ),
)


def _require_str_seq(code: str, field: str, value: Any) -> None:
    """催化/证伪必须是字符串元组或列表：单个字符串会被 ``list()`` 拆成逐字列表。"""
    if isinstance(value, (str, bytes)) or not isinstance(value, (tuple, list)):
        raise TypeError(f"种子 {code} 的 {field} 须为字符串序列，实际 {type(value).__name__}")
    if not all(isinstance(item, str) for item in value):
        raise TypeError(f"种子 {code} 的 {field} 含非字符串元素")


def watch_seed_rows() -> list[dict[str, Any]]:
    """种子 → lt_pool 条目载荷 (observe_only=true, EPS 情景留空待深度研究)."""
    out: list[dict[str, Any]] = []
    for code, name, sector_id, thesis, catalysts, falsify in WATCH_SEED:
        _require_str_seq(code, "catalysts", catalysts)
        _require_str_seq(code, "falsify", falsify)
        out.append(
            {
                "code": code,
                "name": name,
                "sector_id": sector_id,
                "thesis": thesis,
                "catalysts": list(catalysts),
                "falsify": list(falsify),
            }
        )
    return out


def seed_watch(cfg: Any, *, store: Any = None, today: _dt.date | None = None) -> dict[str, Any]:
    """首批候选种子入 lt.watch (§11.2, 用户裁决: 仅观察不部署)。幂等:
    已存在的假设/条目跳过, 不覆盖人工修订。EPS 三情景留空待深度研究.

    **人工退出决定不得被本批复活** (2026-09-09 #4910 独立审计 P1):
    原实现只看 active 条目, 已退出者走 ``lt_pool_upsert`` —— 而它是
    INSERT OR REPLACE 且硬写 exited_at/exit_reason=NULL, 于是重跑一次种子批
    就把「逻辑破坏」退出的标的静静复活并抹除退出留痕, 既违反本
    docstring 的「不覆盖人工修订」, 也绕过 §8.2 的 60 交易日冷却。
    同理, 冷却期内的标的一律不入 (与 run_lt_core 同口径)。

    2026-11-29 ARC-02b：从 ``lt/pools.py`` 下沉（棘轮 python_large_files 瘦身），
    ``pools.seed_watch`` 经壳再导出保持导入面不变。
    """
    # 再入主题常量唯一权威仍在 pools；延迟导入避免 seed ↔ pools 模块级循环。
    from my_trader_pkg.intel.lt.pools import REENTRY_THEME
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.source_registry import business_day

    # 业务日走**唯一生成者**（SPEC §8.1 `batch_key_source`；本议题 R1）。
    biz_date = business_day(today)
    next_review = (biz_date + _dt.timedelta(days=30)).isoformat()
    own = store is None
    st = store or IntelStore(cfg.db_path)
    created = 0
    skipped = 0
    exit_respected = 0
    cooldown_blocked = 0
    try:
        all_watch = st.lt_pool_entries(layer="watch", active_only=False)
        by_code: dict[str, list[dict[str, Any]]] = {}
        for e in all_watch:
            by_code.setdefault(e["code"], []).append(e)
        for row in watch_seed_rows():
            code = row["code"]
            hid = f"lt-{code}-20260908"
            exists = st.lt_hypothesis_get(hid) is not None
            entries = by_code.get(code) or []
            active = [e for e in entries if not e.get("exited_at")]
            # 活跃条目无论挂在哪个假设下都必须跳过: 条目身份由 code+layer 唯一,
            # lt_pool_upsert 是整行替换 —— 只判种子假设在册会把人工/晋级建的活跃
            # 条目整行覆盖 (假设改指种子、next_review 与 payload 的晋级/复核/审批
            # 一并丢失)。2026-12-09 长线池专项审计 L-02。
            if active:
                skipped += 1
                continue
            if any(e.get("exited_at") for e in entries):
                exit_respected += 1
                logger.info("lt.watch 种子跳过 %s: 已人工退出, 不复活 (留痕保留)", code)
                continue
            if st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat(), as_of=biz_date):
                cooldown_blocked += 1
                logger.info("lt.watch 种子跳过 %s: 再入冷却期内", code)
                continue
            if not exists:
                st.lt_hypothesis_upsert(
                    hid,
                    code,
                    row["thesis"],
                    catalysts=row["catalysts"],
                    falsify=row["falsify"],
                    eps_bull=None,
                    eps_neutral=None,
                    eps_bear=None,
                    pe_target=None,
                    pe_bear=None,
                )
            st.lt_pool_upsert(
                code,
                "watch",
                hypothesis_id=hid,
                next_review=next_review,
                payload={
                    "observe_only": True,
                    "seeded_from": "SPEC 20260908 §11.2",
                    "name": row["name"],
                    "sector_id": row["sector_id"],
                },
            )
            st.log_admissions(
                [
                    (
                        biz_date.isoformat(),
                        "lt_watch",
                        code,
                        "admitted",
                        "seed_observe_only",
                        json.dumps({"observe_only": True}, ensure_ascii=False, allow_nan=False),
                    )
                ]
            )
            created += 1
        return {
            "ok": True,
            "degraded": False,
            "message": (
                f"lt.watch 首批候选种子: 新入 {created} 只, 已存在跳过 {skipped} 只, "
                f"尊重人工退出 {exit_respected} 只, 冷却拦截 {cooldown_blocked} 只 "
                f"(仅观察不部署)"
            ),
            "stats": {
                "created": created,
                "skipped": skipped,
                "exit_respected": exit_respected,
                "cooldown_blocked": cooldown_blocked,
            },
        }
    finally:
        if own:
            st.close()


__all__ = ["WATCH_SEED", "seed_watch", "watch_seed_rows"]
