"""intel 批处理 Windows 计划任务注册 (六批次日循环挂自动档).

生成 scripts/intel_tasks/*.bat (清代理 + PYTHONPATH + 显式 venv 解释器)
并 schtasks 注册:
- afterclose 15:45 / preopen 07:00 / gate0910 09:10 / preauction 09:15
  (竞价前增量: 金十快讯) / reconcile 15:35
- live 每 1 分钟 / auction 09:14 —— 与批次任务同款 .bat 包装。
  8-20 事故复盘: 这些任务曾以裸 pythonw 命令注册 (无 PYTHONPATH 且
  模块依赖不在基础解释器), 全线 exit 1 —— 竞价快照/D1 信号断档一天;
  现统一经 bat 包装 (env 齐全) + wscript 隐藏窗口。
- D1 不再独立注册 (2026-08-21): 并入 auction_pipeline bat 链尾
  (auction_rank → high_pool → horizon_pools → decision), 链式顺序保证
  D1 读到细分三池 (时钟对齐不可靠); unregister 仍删旧 d1 任务。
- call_auction 09:25 (SPEC 20260907 P2 调度集成): 集合竞价三级池
  (初级=竞价涨幅+可投性闸 → 中级=情报验证 → 高级=DSH agent 双维过滤),
  与 auction_pipeline 并行互不替代; 休市探针自退写 skip 心跳。
- paper_portfolio 09:30 (P4 执行层 paper 仿真组合, 消费当日高级池 admitted
  ——经统一池接口 pool_universe_provider, 不读短线池; 盘中运行至 15:05
  runner 内部时钟自停, 盈亏落盘 data/intel/paper_portfolio/)。

三件套纪律 (background_jobs.md):
- 批进程本身 = 短命进程 (supervisor 语义由 schtasks 失败重试承担);
- 心跳文件由 run_batch 写 data/intel/heartbeat/<batch>.json;
- 探停滞 watcher = scripts/intel_batch_watchdog.py (另注册每 30 分钟任务).

用法: python scripts/register_intel_scheduled_tasks.py [--unregister | --verify]
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

try:
    from _task_register_guard import ensure_primary_tree, warn_if_trigger_passed
except ModuleNotFoundError:
    # 测试以包上下文 (import scripts.register_intel_scheduled_tasks) 加载时,
    # 脚本目录不在 sys.path → 补插脚本目录重试 (生产直跑路径不受影响)
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from _task_register_guard import ensure_primary_tree, warn_if_trigger_passed

# bat 落点解析单源（R9-A-1）。放在 _task_register_guard 的 sys.path 兜底之后：
# 直跑时脚本自身目录天然在 sys.path；以包上下文加载时上一段已补插脚本目录。
from register_common import bat_dir, log_root, windows_registration_task_name, write_task_file

# Windows 上「无控制台宿主启动控制台程序」必须带 CREATE_NO_WINDOW（否则弹出可见控制台窗口）:
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
# bat 落点改道（R9-A-1）：安装态下 _ROOT 在 Program Files 里**只读**，写 bat 必然失败。
# 走 register_common.bat_dir()（缺省 = _ROOT/scripts/intel_tasks，开发机行为不变；
# 客户机由 MT_TASK_BAT_DIR 指到可写用户目录）。_VBS 只读执行、不写，故无需改道。
_TASKS_DIR = bat_dir(_ROOT)
_VBS = _ROOT / "scripts" / "run_hidden.vbs"


def _batch_times() -> dict[str, str]:
    """批次时间表: 采集批从源注册表 BATCH_EFFECTIVE 派生 (单一权威,
    采集 SPEC §12.1); 非采集批 (闸门/对账/强度/可投域) 与互动易全量批
    本地维护 —— 本模块是 `_BATCHES` 的唯一赋值点, 禁止再出现第二处
    `_BATCHES =` 字面量赋值遮蔽派生值 (#4075 合并后审计修复)."""
    from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE

    times = dict(BATCH_EFFECTIVE)
    times["gate0910"] = "09:10"
    times["reconcile"] = "15:35"
    times["irm_full"] = "16:05"  # 盘后独立任务 (afterclose 主批之外, 不挤占 15:45 窗口)
    # 题材日频强度快照 (题材库 SPEC G2): 排 afterclose **完成之后**读当日 THS 汇总。
    # 2026-09-14 修: 原 15:50 —— 盘后批 15:45 起跑、实测正常日 15:56~15:58 完成
    # (2026-09-11 异常日 17:29), 故 15:50 读的是当日空汇总, trend/fund_flow 两维
    # 对全部题材恒 0 (审计 R3-A-01, 连续 18 个交易日静默)。SPEC §13.3 明写
    # 「强度批晚于 afterclose 主批」⇒ 本次是校正排程落入设计意图。
    # 17:50 取在实测最坏完成时刻 (17:29) 之后; 与 17:35/17:45/17:55 三个周五
    # 验证批错峰 (lt/mt/st_validate), 非周五该槽位为空。
    times["intensity"] = "17:50"
    # 中线池启动信号日批 (SPEC 20260908 §7.3, P3): 盘后空档 15:55 (避开
    # irm_full 16:05 / intensity 17:50), 读当日 lhb/行情/财务增量
    times["mt_catalyst"] = "15:55"
    # 股票池建设 SPEC 20260824: 可投域快照批 (afterclose 之后, 生成次日可投域)
    times["universe"] = "16:10"
    # 温度计 v2 日频读数 (施工总表 P4.6 机械半边): universe 之后读本地 1d
    times["thermometer"] = "16:15"
    # 中短线池初筛日批 (SPEC 20260909 §7.3, P1 数据面): 排 thermometer 之后
    # (16:25, 读当日 thermo_D 供情绪闸) / pool_series 之前 (16:35)。须晚于
    # thermometer 16:15 —— run_ms_scan 数据日钉定 now_cn()=当日, 溢价三指标
    # + 情绪闸读 thermo_D/ebb_D (当日盘后落); 不再依赖 universe 批 16:10 的
    # 「最新快照日」(16:10 后指向 D+1 未来日, 已从 run_ms_scan 拆除, 防时间序耦合)
    times["ms_scan"] = "16:25"
    # 短线池初筛日批 (SPEC 20260909 v1.1 §7.3, P1 数据面): 独立槽位 16:30 ——
    # §14-9 已裁决 2026-09-10: 两泳道并存 (ms 泳道完整落地, ms_scan 16:25 保留;
    # st 接管注销建议作废), 与 ms_scan 错峰 5 分钟; 数据日钉定
    # now_cn()=当日, 读当日 zt_pool 文档 (afterclose 15:45 主批) + thermo_D
    # (16:15) 交叉验证 + universe_D (16:10)
    times["st_scan"] = "16:30"
    # 市场状态自适应系统日频批 (MSAS SPEC 20260910 §12 M1): 排 st_scan 16:30
    # / pool_series 16:35 / attribution_reconcile 16:40 之后 —— 聚合当日全部
    # 盘后产物 (thermo/ms/st); 周五 16:45 与 promotion_feed 并存 (独立批互不
    # 依赖, watchdog 各立条目)。影子期只落盘+注记, 零行为消费
    times["market_state"] = "16:45"
    # 盘后行情增量同步 (C-B01-1, 2026-09-11): 15:40 主 (当日 1d bar 就绪时刻
    # 实测 > 15:39, 主跑可能未就绪) + 16:05 重试 (显式 retry 块见 register()).
    # intel 数据面共享基础设施: 供 universe 16:10 / thermometer 16:15 / ms_scan
    # 16:25 / st_scan 16:30 消费到当日行情; 单独立项非 st 专属.
    times["market_data_sync"] = "15:40"
    # 池序列重建 (回测总装 SPEC Z-6): 盘后各批之后 (避开周五 cohort 16:20 /
    # layer_validate 16:30 窗口), 当日 pool_series 供给校准闭环与晋级喂数
    times["pool_series"] = "16:35"
    # 短线池深度研究批 (SPEC 20260909 v1.1 §7.3/§14-6): DSH 六维快审。
    # 20261118: ST 主槽输出 19:05:59 后，复核槽 19:07 启动，保留 1 分钟交接。
    times["st_review"] = "19:07"
    # 中短线池深度复核 (2026-12-15 用户裁决): 初筛池每日盘后出结果后，当日 19:15
    # 复核初筛已准入候选并自动二签入观察池，不再等周五周批。
    times["ms_review"] = "19:15"
    # 短线池盘前作战清单 (P5, 次日 08:30 盘前批): 不消费当日竞价 (§1.1 v1.1
    # 时点修正), 读昨日盘后 st.env/watch
    times["st_core"] = "08:30"
    # 盘前股票池刷新 (PR-2, 2026-12-09): 交易日 07:20 重跑 D=上一交易日的
    # st→bc→ms lane scan (周一追加 lt/mt 周频池), 复用各 lane 写闸/归档/新
    # generation; 早于 bc_review 08:20 / st_core 08:30, 供其机械门控等待终态。
    times["preopen_pool_refresh"] = "07:20"
    # 归因对账+缺口探测+事件研究标定+黄金源周报 (信息源扩容 SPEC
    # §8.3/§8.4/§9.5): 分析批 (写 source_health/标定/复核队列, 补跑
    # 需幂等), 排 pool_series 之后 (避开周五 promotion_feed 16:45)
    times["attribution_reconcile"] = "16:40"
    # 爱在冰川池初筛日批 (SPEC 20260912 §7, P1): 16:35 槽位 —— 错峰 st_scan
    # 16:30 / ms_scan 16:25, 与既有 pool_series 16:35 同分钟 (SPEC §7 规定槽位;
    # 两批皆盘后只读批, bc_scan 读 zt_pool/行情/thermo 快照, 不写 pool_series
    # 产物, 互不依赖 —— 同分钟不构成取数互踩, 不改时刻)
    times["bc_scan"] = "16:35"
    # 爱在冰川深度研究观察批 (SPEC 20261130 §8.8): 17:40 主批 —— 晚于 bc_validate
    # 周五 17:10 槽位, 早于 19:10 重试; 读当日 bc.scan (16:35) 产物做研究/双签
    times["bc_research"] = "17:40"
    # 爱在冰川池盘前作战清单 (SPEC 20260912 §7, P4): 交易日 08:20 盘前批,
    # 读昨日盘后 bc_primary/bc_env (与 st_core 08:30 错峰 10 分钟)
    times["bc_review"] = "08:20"
    # 打板泳道初筛日批 (SPEC 20261218 §8, §14-8 裁决): 16:55 —— 晚于 bc_scan 16:35
    # (借其盘后行情包) 与涨停池 16:50 兜底, 错开 market_state 16:45
    times["lu_scan"] = "16:55"
    # 长线股票池 (SPEC 20260908): 初筛周批周五盘后单独注册 (见
    # _WEEKLY_BATCHES.lt_scan, 不入日批); 月度/季度批见 _MONTHLY/_QUARTERLY
    return times


_BATCHES = _batch_times()


def _pythonw() -> str:
    """同口径委托 register_common.pythonw (AR-02/R11 收敛单源; 事故史见该处)."""
    from register_common import pythonw

    return pythonw()


# 周五盘后周批 (股票池建设 SPEC 20260824 §9/§11): cohort 淘汰统计 + 分层验证周报
# + 晋级喂数评估 (回测总装 SPEC Z-4: 读 pool_backtest 归因喂 evaluate_promotion)
_WEEKLY_BATCHES = {
    "cohort": "16:20",
    "layer_validate": "16:30",
    "promotion_feed": "16:45",
    "census": "16:50",
    "lt_scan": "17:05",  # 长线池初筛 (SPEC 20260908 §7.3)
    # 爱在冰川池验证周批 (SPEC 20260912 §7, P2): 17:10 槽位 —— 错峰 lt_scan
    # 17:05 与 17:05 call_auction_p3a 起跑窗, 排在 mt_scan 17:25 之前;
    # 消费当日 bc_scan (16:35) 已落的 bc_primary/bc_env 台账
    "bc_validate": "17:10",
    "mt_scan": "17:25",  # 中线池初筛 (SPEC 20260908 §7.3; 排在 lt_scan 后避开周批冲突)
    # 长线池验证周批 (长线 SPEC §10.1 / REQ-L-038): 排在 lt_scan 17:05 之后消费
    # 当日 lt_scores/pool_admission_log, 17:35 为既有周批空闲槽位 (mt_scan 17:25 /
    # mt_validate 17:45 / st_validate 17:55, 17:35 无既有批), 错峰防心跳与取数互踩
    "lt_validate": "17:35",
    # 中线池验证周批 (SPEC 20260908 §10.1, P5): 17:45 避开 17:05/17:25 周批与
    # 17:05 call_auction_p3a (17:35 已归长线池 lt_validate, 取 17:45 留足余量)
    "mt_validate": "17:45",
    # 中短线池周批 (SPEC 20260909 §7.3): 引擎 B 趋势 / 验证, 排周五盘后
    # 18:55 起 (避开月度 mt_review 18:35 / mt_core 18:45 窗口), 依赖当日
    # ms_scan (16:25) 已落 ms_board_series/ms_scores。ms_review 已改为每日
    # 19:15 (工作日常驻) 并移入 _BATCHES, 不再列此处。
    "ms_trend": "18:55",
    "ms_validate": "19:35",
    # 短线池验证周批 (SPEC 20260909 v1.1 §10.1/§14-6, P5): 17:55 避开
    # mt_validate 17:45 与既有周五窗口
    "st_validate": "17:55",
    # 三池月批交易日历锚定 (2026-12-12 用户批准): 原「每月 1 日」改为「每月最后一个交易周的
    # 周五」。schtasks 只能按自然日/星期触发, 故改每周五触发, 批内由
    # intel/pool_cadence.anchored_handler 判是否本月锚定日, 否则空跑留痕; 锚定日顺延/漏跑
    # 由宿主日批补跑 (mt_catalyst / lt_scan)。时点沿用原月批槽位 (与上列周五批无同刻冲突)。
    "lt_review": "18:05",
    "mt_review": "18:35",
    "mt_core": "18:45",
    "lt_promote": "19:05",
    "ms_monthly_review": "20:05",
    # st/bc 月评 (2026-12-20 J-11): 由「每月 1 日」迁到同一月末交易周周五锚定, 补跑宿主为
    # st_scan / bc_scan; 时点沿用原月批槽位 (与 ms_review 19:15 / ms_validate 19:35 错峰 ≥10min)。
    "st_monthly_review": "19:25",
    "bc_monthly_review": "19:45",
    # lt 季度批「三大一小」(2026-12-12 P1): 原 1/4/7/10 月 2 日改为 5/9/11 月首个完整交易周的
    # 周五 + 2 月首个周五; 同样改每周五触发 + 批内锚定闸 (intel/pool_cadence BATCH_KINDS)。
    "lt_sector": "18:15",
    "lt_core": "18:25",
}

# 月度/季度批: schtasks MONTHLY 语义 (日 1 = 每月 1 日; 季度 = 1/4/7/10 月 2 日)。
# ms/mt/lt 三池月批 (lt_review/mt_review/mt_core/lt_promote/ms_monthly_review) 已于
# 2026-12-12、st/bc 月评已于 2026-12-20 (J-11) 改为周五触发 + 批内锚定闸, 见 _WEEKLY_BATCHES
# 末段; 本表暂空, 注册/注销循环保留 (重注册时按 /f 覆盖为周五触发, 注销循环兜底旧名)。
_MONTHLY_BATCHES: dict[str, str] = {}
# 季批: lt_sector / lt_core 已于 2026-12-12 改周五触发 + 批内「三大一小」锚定闸 (见
# _WEEKLY_BATCHES 末段), 本表暂空; 注册/注销循环保留, 将来再有季批时复用。
_QUARTERLY_BATCHES: dict[str, str] = {}
_QUARTERLY_MONTHS = "JAN,APR,JUL,OCT"

# 行情输入批次的唯一调度参数形状。producer 在任务进程外发布固定 pack 和
# canonical SHA256；bat 只读这两个环境变量，不猜路径、不生成状态。变量缺失或
# 路径不存在时，bat 在启动 run_batch 前返回 BLOCKED(rc=2)。
_MARKET_INPUT_LANE_BATCHES = frozenset({"universe", "st_scan", "thermometer"})
# bc_validate 经 preflight 取包（BC-12）；集合与 caller.PACK_BATCHES 由测试钉成相等，
# bat 是否走 preflight 仍只由 caller.SCHEDULED_INPUT_BATCHES 决定。
_MARKET_INPUT_PACK_BATCHES = frozenset(
    {"lt_scan", "lt_core", "mt_scan", "ms_scan", "bc_scan", "bc_validate", "lu_scan"}
)


def _bat_header() -> str:
    """公共 bat 头单源 (AR-02/R11): register_common.bat_head —— 修一处坑传导全部批。"""
    from register_common import bat_head

    head = bat_head(_ROOT)
    # 数据采集与 paper 排程永不继承宿主的真实下单许可。
    head += (
        'set "MT_LIVE_TRADING_ALLOW="\r\n'
        'set "XTQUANT_ALLOW_LIVE_TRADING=0"\r\n'
        'set "CTP_ALLOW_LIVE_TRADING=0"\r\n'
        'set "XTQUANT_TRADER_ENABLED=0"\r\n'
        'set "CTP_TRADER_ENABLED=0"\r\n'
    )
    return head


#: paper bat 的 extra 块会逐行 `set NAME=0` 压三条门控闸；公共头里的同名带引号
#: 设置行必须对该批剔除，否则同一开关出现两条 set —— 既有契约测试只认「唯一一条
#: 独立 set 行」，重复行会让 paper 红线检查判红（2026-10-29 实证）。
_PAPER_GATE_DUPLICATE_MARKERS = (
    "XTQUANT_ALLOW_LIVE_TRADING=0",
    "CTP_ALLOW_LIVE_TRADING=0",
)


def _header_without_paper_gate_duplicates() -> str:
    """公共头去掉与 paper extra 重复的门控闸行（保留其余全部行与行尾）。"""
    head = _bat_header()
    kept = [
        line
        for line in head.splitlines(keepends=True)
        if not any(marker in line for marker in _PAPER_GATE_DUPLICATE_MARKERS)
    ]
    return "".join(kept)


def _render(template: str, params: dict, *, header: str | None = None) -> str:
    """bat = 公共头 + 模板体 (模板体只留批自身命令与批注)。"""
    values = {"market_input_preflight": "", "market_input_args": "", **params}
    return (header if header is not None else _bat_header()) + (template % values)


_BAT_TEMPLATE = """@echo off
rem intel %(batch)s 批 (自动生成, 勿手改; 重新生成: register_intel_scheduled_tasks.py)
%(market_input_preflight)s"%(pyw)s" -m my_trader_pkg.intel.run_batch --batch %(batch)s %(extra)s %(market_input_args)s
"""


def _render_scheduled_batch(batch: str, *, root: str, pyw: str, extra: str = "") -> str:
    """调度输入经唯一 caller 固定；题材使用专属两源收据而非行情 pack。"""
    from my_trader_pkg.intel.market_data.caller import SCHEDULED_INPUT_BATCHES

    if batch not in SCHEDULED_INPUT_BATCHES:
        return _render(_BAT_TEMPLATE, {"batch": batch, "root": root, "pyw": pyw, "extra": extra})
    receipt = str(log_root(_ROOT) / "logs" / "market-input-preflight" / f"{batch}.json")
    return _bat_header() + (
        f'"{pyw}" "{root}\\scripts\\market_input_preflight.py" --batch {batch} '
        '--state-dir "%MT_LAKEHOUSE_DAILY_STATE_DIR%" '
        "--business-day today-cn --cutoff-id afterclose "
        f'--receipt "{receipt}" --execute\r\n'
        "exit /b %errorlevel%\r\n"
    )


# 09:14-09:15 高并发窗 (mc 五引擎 + hft 引擎齐拉起) 解释器级早死两晨实证
# (2026-08-25/26: preauction 0xC000026B / auction 0x40010004, 无 python
# traceback, 09:25 后任务全正常) —— 对这两任务加「失败 45s 后重试一次」兜底。
# 45s 后已出并发窗; ping 延时而非 timeout (headless wscript 下 timeout 会因
# stdin 重定向报错, ping 恒稳)。
# 2026-08-27 修复: 判定禁用 `if errorlevel 1` —— cmd 按有符号比较, 0xC000026B
# (-1073741205) 恒不命中, #4361 兜底对该故障形态完全失效 (本机实测复现);
# 改用 `if not "%errorlevel%"=="0"` 捕获一切非零退出码 (正负皆中)。
_RETRY_ONCE_BATCHES = frozenset({"preauction"})
_RETRY_ONCE_AUX = frozenset({"auction"})


def _wrap_retry_once(bat_text: str) -> str:
    """把 bat 末行命令包成「失败 45s 重试一次」块 (幂等: 已包则原样返回)."""
    if 'if not "%errorlevel%"=="0" (' in bat_text:
        return bat_text
    lines = bat_text.rstrip("\n").splitlines()
    run = lines[-1].strip()
    # Windows 生成物使用 ``pythonw``，Linux 回归测试使用 ``python``；两者
    # 都是合法的解释器命令，校验共同的 ``python`` 前缀即可。
    assert "python" in run, f"bat 末行应为 Python 命令行: {run!r}"
    block = (
        f"{lines[-1]}\n"
        'if not "%errorlevel%"=="0" (\n'
        "    rem 09:14-09:15 并发窗解释器级早死 (0xC000026B 负退出码, 2026-08-25/26 实证), 45s 后重试一次\n"
        "    ping -n 46 127.0.0.1 >nul\n"
        f"    {run}\n"
        ")"
    )
    lines[-1] = block
    return "\n".join(lines) + "\n"


# 非 run_batch 任务 (live/auction/paper_portfolio/watchdog): 与批次 bat 同款 env 头, 仅命令行不同。
# {root} 占位符供脚本路径类命令展开 (8-20 事故根因即缺 PYTHONPATH/env 头)。
_AUX_BATS = {
    "preopen_brief": "-m my_trader_pkg.intel.preopen_brief.job --scheduled",
    "live": "-m my_trader_pkg.intel.live_scan",
    # 题材雷达 (2026-12-09): 每 1 分钟多源概念检测 + 即时入池/成员; 7×24。
    "theme_radar": "-m my_trader_pkg.intel.theme_radar --once",
    "auction": '"{root}\\scripts\\auction_snapshot_worker.py"',
    # P4 执行层 (2026-08-21): 高级池/短线池 admitted × 7 策略 paper 仿真
    # 组合, xtquant 真行情 + paper 撮合, 盘中运行至 15:05 自停 (runner 内部时钟)
    "paper_portfolio": '"{root}\\my_trader_pkg\\run_paper_portfolio.py"',
    # 长线池 paper 泳道 (REQ-L-018, 2026-09-11): 同 runner 换 lt_core 批准源,
    # 1000 万基准 (cfg.lt_paper_cash) + 独立 journal/状态库; lt.core 首批成员
    # (季度批 10-02) 之前恒诚实空池 (no_universe 快速退出, 不空转)
    "paper_lt": '"{root}\\my_trader_pkg\\run_paper_portfolio.py" --pool-source lt_core',
    # EOD 带外恢复 (2026-09-15 paper 审计 A-2③): runner 被硬杀 (taskkill/树杀类,
    # 09-10/09-15 实证) 后 15:05 自停路径整体没跑 → 「journal 有成交、日报全缺」。
    # 只在「日报缺 ∧ 单飞锁无活持有者 ∧ 心跳非新鲜 running ∧ journal 当日有成交」
    # 时按 journal 兜底口径诚实回填, 其余情形幂等空转 (每进程一条泳道)。
    "paper_eod_recover": '"{root}\\my_trader_pkg\\run_paper_portfolio.py" --recover-eod',
    "paper_eod_recover_lt": (
        '"{root}\\my_trader_pkg\\run_paper_portfolio.py" --recover-eod --pool-source lt_core'
    ),
    # paper 泳道存活性 watchdog (2026-09-16): runner 被带外硬杀后当日**不再交易**
    # —— EOD 恢复只兜日报、不恢复交易, 窗口内死亡到 15:20 之间静默罢工数小时
    # (09-14 / 09-15 各两次实测)。每 5 分钟探活, 判死即按注册任务重启 (有界)+告警。
    # 判活/重启口径见 my_trader_pkg/paper_watchdog.py: 与 mc 泳道 watchdog 同款,
    # 但重启入口复用本注册器写下的 bat, 不另起第二条会漂移的启动路径。
    "paper_watchdog": "-m my_trader_pkg.paper_watchdog",
    # 探停滞 watcher 需 import my_trader_pkg —— 裸 pythonw 直挂无 PYTHONPATH
    # 必崩 (2026-08-31 实证: 8-30 重注册覆盖 /tr 后 9:07/9:37 两轮全 exit 1,
    # 探停滞链失明 17h), 与 live 同款走 bat env 头
    "watchdog": '"{root}\\scripts\\intel_batch_watchdog.py"',
    # 资金链路健康 watchdog (ED-A09, 2026-09-22 登记): 9100 五族资金/对账指标
    # 增量检测 → alert_notifier, 是这五族指标的**唯一活消费者** (SPEC 20260916
    # §11.4 D-1)。--once 单次语义配合 schtasks minute/5 触发 (增量基线持久于
    # logs/fund_health_watchdog_state.json, 长驻轮询留给人工诊断); 同样
    # import my_trader_pkg —— 必须走 bat env 头, 勿裸 pythonw 直挂。
    "fund_health_watchdog": '"{root}\\scripts\\fund_health_watchdog.py" --once',
    # 盘中温度计战术层 (SPEC 20260907): 每 5 分钟快照, 非交易时段脚本内部自退
    "thermo_intra": "-m my_trader_pkg.intel.thermo_intraday",
    # 集合竞价池 P3 验证标定期周度回测 (SPEC v1.2 §11.3): 周五盘后重跑
    # P3-a + P3-c, 报告落 reports/ 不入库, 心跳 sample_days 供终判观察
    "call_auction_p3a": "-m my_trader_pkg.intel.call_auction_p3a_backtest --with-volume-ratio",
    # 集合竞价三级池 (SPEC 20260907 P2 调度集成): 09:25 与 auction_pipeline
    # 并行触发 (互不替代), 墙钟预算 120s, 高级池 ≤09:27:30 落盘; 休市
    # 探针自退写 skip 心跳 (与 live/thermo_intra 同款内部自停语义)
    "call_auction": "-m my_trader_pkg.intel.call_auction_pool",
    # st 开盘建议 (S9, 2026-12-10): 读 09:25 落盘的竞价 open_rank 快照, 算
    # gap1_est 并写 sidecar; 只产建议, 不改 st.core 清单与任何执行语义。
    "st_gap_advice": "-m my_trader_pkg.intel.st.gap_advice",
    # 政务官网巡检独立批 (2026-09-12 拆自 live 轮内, 用户裁决 A 方案):
    # 原在 live_scan 里 minute%30==0 触发、串行阻塞 S 级快讯轮 1-5 分钟/次
    # (生产实测 3.7h 仅完成 4 轮 + 触发漂移静默跳过 13:00/13:30)。
    # 拆出后 schtasks 每 30 分钟 (/st 00:05 → :05/:35, 避开 preopen 07:00
    # 腿的并发 gov 抓取); 走 run_batch 批入口的 run_gov_watch 窄路径 (只做
    # 巡检 + 落库 + 归因, 不落 preopen 的衰减结算/出池/快照/晨报);
    # 心跳按批名落 data/intel/heartbeat/gov_watch.json (watchdog 已登记)。
    "gov_watch": "-m my_trader_pkg.intel.run_batch --batch gov_watch --live",
    # 漏采与时效校准日报 (信息采集校准报表调度 SPEC 20261015): gap_probe 四模式
    # (--gaps/--golden/--expected/--calibration) 同属一个互斥组 ⇒ 三份报表只能人工
    # 分三次跑、产物不成日均。本任务走**合并入口** --calib-daily (同一业务日跑齐
    # 黄金源对账/应采清单/漏采时效校准三份, 任一份失败 rc=1 非零不静默)。
    # 非 run_batch 批 ⇒ 只读报表 CLI, 无心跳文件 (观测面 = 退出码 + 三份产物 mtime
    # + 哨兵表「当日未运行」; 哨兵档位见 task_health_sentinel._TIER_A)。
    "calib_report": "-m my_trader_pkg.intel.gap_probe --calib-daily",
    # 龙虎榜 15:45 过早的后置补采 (WO-31, 2026-11-20): 走**既有单源窄入口**
    # run_batch --backfill-source lhb (只补该源, 不重跑整批 afterclose)。
    # --backfill-day today-cn 是本次为静态 argv 增的相对日别名 (归一化见
    # run_batch._resolve_backfill_day); --batch 仍必填 (parser 契约), 传该源的
    # 归属批 afterclose: 回补分支在批分派之前短路, 不触发 afterclose 任何业务段,
    # 心跳另写 heartbeat/backfill_lhb.json (不覆盖 afterclose 心跳)。
    # LHB-R1 (2026-11-27): 改用 today-cn-heal1 —— 当日腿先跑, 预算够再补近 5 个交易日
    # 最早 1 个缺口日 (见 run_batch._run_lhb_backfill_with_heal); 与清单 argv 同值。
    "lhb_refresh": (
        "-m my_trader_pkg.intel.run_batch --batch afterclose"
        " --backfill-source lhb --backfill-day today-cn-heal1"
    ),
    # 涨停池独立补采 (冰川池审计 B-02, 2026-12-03 用户裁决 R14): 同一单源窄入口,
    # today-cn-heal1 已放开到 zt_pool (见 run_batch._run_zt_pool_backfill_with_heal);
    # 心跳另写 heartbeat/backfill_zt_pool.json; 与清单 argv 同值。
    "zt_pool_refresh": (
        "-m my_trader_pkg.intel.run_batch --batch afterclose"
        " --backfill-source zt_pool --backfill-day today-cn-heal1"
    ),
    # 人气榜独立快批 (冰川池审计 B-02 步骤 3, 2026-12-04; R14): 同一 run_batch 入口的
    # --snapshot-source hot_rank 窄分支 (当日已采即跳过); 心跳另写
    # heartbeat/snapshot_hot_rank.json; 与清单 argv 同值。
    "hot_rank_refresh": "-m my_trader_pkg.intel.run_batch --batch afterclose --snapshot-source hot_rank",
    # MS-06b 龙虎榜晚到重评 (2026-11-29 用户裁决, 两次追加授权): 同一条窄入口按
    # --mode 分派。窗口/尝试上限/幂等判据全在模块内, 计划任务不 sleep 轮询:
    # 当日腿 17:35–23:00 每 30 分钟 (每轮至多一次有界补采, 拿到榜单才重跑 ms_scan);
    # 次日腿交易日 08:50/09:20 对上一交易日批只读补评 (历史发布件不可改写, 只写旁路收据)。
    "ms_lhb_recheck": "-m my_trader_pkg.intel.ms.lhb_recheck --mode same-day",
    "ms_lhb_recheck_nextday": "-m my_trader_pkg.intel.ms.lhb_recheck --mode next-day",
}

# ``fund_health_watchdog`` predates the ``intel_`` auxiliary-task namespace and
# is part of the public Windows task contract. Keep its historical task name
# in one place so registration and unregistration cannot drift apart.
_AUX_TASK_NAME_OVERRIDES = {
    "fund_health_watchdog": "mynautilustrader_fund_health_watchdog",
}


def _aux_task_name(aux_name: str) -> str:
    """Return the scheduled-task name for an auxiliary batch.

    ``paper_*`` 的真实注册名是 ``mynautilustrader_<aux_name>``（``register()`` 的
    ``/tn`` 字面量，如 ``mynautilustrader_paper_lt``）；旧实现再拼一层 ``paper_``
    会得到 ``mynautilustrader_paper_paper_lt``，使 ``unregister()`` 的 aux 推导
    漏删 paper 三任务（幽灵任务）。此处按登记名对齐，与 register() 的 /tn 一致。
    """
    override = _AUX_TASK_NAME_OVERRIDES.get(aux_name)
    if override is not None:
        return override
    if aux_name.startswith("paper_"):
        return f"mynautilustrader_{aux_name}"
    return f"mynautilustrader_intel_{aux_name}"


_AUX_BAT_TEMPLATE = """@echo off
rem intel %(name)s 任务 (自动生成, 勿手改; 重新生成: register_intel_scheduled_tasks.py)
%(extra)s
"%(pyw)s" %(cmd)s%(stderr)s
"""

# 资金链路健康 watchdog 计划任务 (ED-A09, 2026-09-22): 五族 xttrader_* 资金/
# 对账指标增量的唯一活消费者, 此前 TOML/哨兵/注册器三处登记全缺 = 消费者休眠
# (告警指标接线 SPEC 20260916 §11.4 D-1 裁决: 登记)。bat 名与 _AUX_BATS 键
# 推导一致 (intel_<name>.bat); 实机 schtasks 注册由 owner 部署时跑本注册器。
_FUND_HEALTH_TASK = _aux_task_name("fund_health_watchdog")
_FUND_HEALTH_BAT = "intel_fund_health_watchdog.bat"
_FUND_HEALTH_INTERVAL_MIN = 5

# paper runner 互斥闸认三条实盘门控 (任一 strict-one == "1" 即拒启).
# .env setdefault 会把主树实盘开关灌进进程, bat 必须三条都显式压 0,
# 且每条独立成行 (与 pythonw 同行拼接会把整行当 set 变量值).
_PAPER_LIVE_GATE_ENVS = (
    "XTQUANT_ALLOW_LIVE_TRADING",
    "MT_LIVE_TRADING_ALLOW",
    "CTP_ALLOW_LIVE_TRADING",
)

# 诊断性 stderr 落盘的任务 (2026-09-16): 这些任务跑在 pythonw (无控制台), bat 又
# 无重定向 —— 进程内 traceback 尚有 run_paper_portfolio.__main__ 兜底写
# paper_*_error.log, 但**原生层**只写 stderr: 09-15 两次 NT Rust 核心
# (nautilus_trader/common/component.pyd) 的 panic abort (c0000409) 事后只能靠
# WER ReportArchive 反查模块名与异常码, panic 正文与触发栈全丢。mc 泳道 watchdog
# 的 bat 早有同款重定向 (register_momentum_confirm_tasks 侧), 此处补齐。
_STDERR_LOG_TASKS = frozenset(
    {
        "paper_portfolio",
        "paper_lt",
        "paper_eod_recover",
        "paper_eod_recover_lt",
        "paper_watchdog",
    }
)


def _paper_live_gate_bat_extra() -> str:
    """paper bat 的 extra 块: 三条实盘门控各一行 set …=0."""
    return "\n".join(f"set {name}=0" for name in _PAPER_LIVE_GATE_ENVS)


def _stderr_log_path(name: str, logroot: str) -> str:
    return f"{logroot}\\logs\\{name}_stderr.log"


def _stderr_extra_line(name: str, logroot: str) -> str:
    """stderr 落盘目录预建行 (空字符串 = 该任务不重定向).

    必须先建目录: cmd 的重定向在目标目录不存在时**整条命令行拒绝执行**
    (报「系统找不到指定的路径」), 加个日志反而把任务搞挂 —— 不可省。
    """
    if name not in _STDERR_LOG_TASKS:
        return ""
    return f'if not exist "{logroot}\\logs" mkdir "{logroot}\\logs"'


def _stderr_suffix(name: str, logroot: str) -> str:
    """命令行尾部的 stderr 重定向 (空字符串 = 该任务不重定向)."""
    if name not in _STDERR_LOG_TASKS:
        return ""
    return f' 2>>"{_stderr_log_path(name, logroot)}"'


# 竞价管线 (2026-08-21 用户裁决四段链): 09:25 撮合后 中级池(规则, ≤09:27)
# → 高级池(七角色极简快审, ≤09:28) → horizon 细分三池(三角色并行, ≤09:29:30)
# → D1 决策 (消费短线池优先) → D1.5 09:31 动能确认买入层 (R4, 开盘后
# 1-2 分钟触发; 内部有 09:35 买入窗口守卫, 晚点自退) → 策略 09:30-09:32
# 下单窗口。完全替代 07:30 DSH 中级池 (已停跑)。
# 20261004 用户裁决「双编排一步收敛」(F-33/F-34 消亡): bat 不再五段直跑,
# 改单入口调模块 —— 五段顺序/前段失败断链/rc 首非零段透传语义由
# my_trader_pkg/intel/auction_pipeline.py 承载 (顺序断链钉:
# (register_common.pythonw, env 头经 _render → bat_head 不变), %* 透传
# bat 参数 (如手工补跑 --date YYYYMMDD), exit /b 透传模块退出码。
_AUCTION_PIPELINE_BAT = """@echo off
rem intel 竞价管线 (自动生成, 勿手改; 重新生成: register_intel_scheduled_tasks.py)
rem 单入口调模块: 五段顺序/断链/rc 语义由 my_trader_pkg/intel/auction_pipeline.py 承载
"%(pyw)s" -m my_trader_pkg.intel.auction_pipeline %%*
exit /b %%errorlevel%%
"""


def _write_bat_atomic(bat: Path, text: str) -> None:
    """注册原子写与事务快照统一交给 register_common 唯一写口。"""
    write_task_file(bat, text, encoding="gbk", errors="replace")


def write_bats() -> None:
    _TASKS_DIR.mkdir(parents=True, exist_ok=True)
    root = str(_ROOT).replace("/", "\\")
    # 日志根与代码根分离（R9-A-1）：安装态代码根只读（perMachine/Program Files），
    # mkdir 与 2>> 重定向必落可写状态根；缺省时两者同值 ⇒ 开发机逐字节不变。
    logroot = str(log_root(_ROOT)).replace("/", "\\")
    pyw = _pythonw().replace("/", "\\")
    for batch in _BATCHES:
        extra = "--live" if batch in ("afterclose", "preopen", "preauction", "irm_full") else ""
        if batch == "afterclose":
            extra += " --skip-maintenance"
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        text = _render_scheduled_batch(batch, root=root, pyw=pyw, extra=extra)
        if batch in _RETRY_ONCE_BATCHES:
            text = _wrap_retry_once(text)
        _write_bat_atomic(bat, text)
        print(f"写 bat: {bat}")
    for batch in _WEEKLY_BATCHES:
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        _write_bat_atomic(bat, _render_scheduled_batch(batch, root=root, pyw=pyw))
        print(f"写 bat: {bat}")
    # 长线/中线池月度/季度批 bat (run_batch --batch lt_*/mt_*; 调度按月注册)
    # ARC-02b（2026-11-29）：必须走 _render_scheduled_batch —— 统一 caller 的
    # SCHEDULED_INPUT_BATCHES 决定是否生成 preflight 取包命令；直接套 _BAT_TEMPLATE
    # 会让季度批 lt_core 绕过 preflight（拿不到行情包）。
    for batch in (*_MONTHLY_BATCHES, *_QUARTERLY_BATCHES):
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        _write_bat_atomic(bat, _render_scheduled_batch(batch, root=root, pyw=pyw))
        print(f"写 bat: {bat}")
    for name, cmd in _AUX_BATS.items():
        bat = _TASKS_DIR / f"intel_{name}.bat"
        # paper 红线: .env 任一 *_ALLOW_LIVE_TRADING=1 都会触发 runner
        # 启动互斥闸拒启 (load_env_file setdefault 读入). 三条闸都显式压 0
        # (strict-one 只认 "1"); 其他任务不加此块。
        # stderr 重定向只加在 paper 泳道 (见 _STDERR_LOG_TASKS): 全量 aux 任务都加
        # 会平白多出十几个日志文件, 而对纯 stderr 静默的批次没有诊断收益。
        lines = [
            _paper_live_gate_bat_extra() if name in ("paper_portfolio", "paper_lt") else "",
            'set "XTQUANT_DATA_ENABLED=1"' if name in ("paper_portfolio", "paper_lt") else "",
            'set "XTQUANT_ONLY=1"' if name in ("paper_portfolio", "paper_lt") else "",
            "",
            _stderr_extra_line(name, logroot),
        ]
        text = _render(
            _AUX_BAT_TEMPLATE,
            {
                "name": name,
                "root": root,
                "pyw": pyw,
                "cmd": cmd.format(root=root),
                "extra": "\n".join(line for line in lines if line),
                "stderr": _stderr_suffix(name, logroot),
            },
            header=(
                _header_without_paper_gate_duplicates()
                if name in ("paper_portfolio", "paper_lt")
                else None
            ),
        )
        if name in _RETRY_ONCE_AUX:
            text = _wrap_retry_once(text)
        _write_bat_atomic(bat, text)
        print(f"写 bat: {bat}")
    pipeline_bat = _TASKS_DIR / "intel_auction_pipeline.bat"
    _write_bat_atomic(pipeline_bat, _render(_AUCTION_PIPELINE_BAT, {"root": root, "pyw": pyw}))
    print(f"写 bat: {pipeline_bat}")
    # 同日财务组件续办 bat：复用主批入口，只加 --market-component financial；
    # 独立任务名/独立 action，避免与 16:05 整批重试混用。
    fin_bat = _TASKS_DIR / "intel_market_data_financial_resume.bat"
    _write_bat_atomic(
        fin_bat,
        _render(
            _BAT_TEMPLATE,
            {
                "batch": "market_data_sync",
                "root": root,
                "pyw": pyw,
                "extra": "--market-component financial",
            },
        ),
    )
    print(f"写 bat: {fin_bat}")
    # weekly_validate 批 bat (周五 16:00 独立注册, 不入 _BATCHES 注册循环)
    wv_bat = _TASKS_DIR / "intel_weekly_validate.bat"
    _write_bat_atomic(
        wv_bat,
        _render(_BAT_TEMPLATE, {"batch": "weekly_validate", "root": root, "pyw": pyw, "extra": ""}),
    )
    print(f"写 bat: {wv_bat}")
    # 任务级哨兵也必须走同一运行态 env 头；裸 pythonw 会把心跳、台账和
    # watchdog 日志写回只读代码根。该 bat 不加入 _AUX_BATS，避免改变
    # 任务名推导，仅由 register() 的固定任务块引用。
    sentinel_bat = _TASKS_DIR / "intel_task_sentinel.bat"
    _write_bat_atomic(
        sentinel_bat,
        _render(
            _AUX_BAT_TEMPLATE,
            {
                "name": "task_sentinel",
                "root": root,
                "pyw": pyw,
                "cmd": f'"{root}\\scripts\\task_health_sentinel.py"',
                "extra": "",
                "stderr": "",
            },
        ),
    )
    print(f"写 bat: {sentinel_bat}")


_SCHTASKS_TIMEOUT = 30  # schtasks 服务卡死时防注册器无限期挂住 (与 momentum 注册器同标准)


class _SchtasksResult:
    returncode: int
    stdout: str
    stderr: str

    def __init__(self, returncode: int, stdout: str = "", stderr: str = "") -> None:
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


def _schtasks(cmd: list[str]) -> _SchtasksResult:
    """执行 schtasks 并结构化返回 (输出按 GBK 解码).

    中文 Windows 的 schtasks 输出是 **GBK**，而本仓 intel 任务的 bat 头与门禁
    流程普遍设 ``PYTHONUTF8=1`` —— 此时 ``text=True`` 走 UTF-8 解码，遇 GBK 字节
    会在 subprocess 的 reader 线程抛 ``UnicodeDecodeError``（异常在子线程里，主线程
    只看到 ``stdout`` 落空），调用方于是把「解码炸了」读成「任务不存在」。
    2026-09-16 实证：四个 paper 任务已正确注册，``--verify`` 却四项全判 FAIL
    （输出里还可见 reader 线程 traceback）。故显式钉 ``encoding="gbk"`` +
    ``errors="replace"`` —— 与 momentum_confirm/ebb launcher、paper_watchdog
    ``_relaunch`` 同款口径（该家族已修过 tasklist 侧的同型坑）。
    """
    from register_common import action_only_command

    try:
        with action_only_command(cmd) as command:
            r = subprocess.run(
                command,
                capture_output=True,
                text=True,
                encoding="gbk",
                errors="replace",
                timeout=_SCHTASKS_TIMEOUT,  # nosec B607 —— schtasks 固定 argv、shell=False，cmd 由本模块常量拼装（Windows 系统命令）
            )
        return _SchtasksResult(r.returncode, r.stdout or "", r.stderr or "")
    except (subprocess.TimeoutExpired, OSError, ValueError) as e:
        # ValueError 兜住解码类异常: 宁可按「本次查询失败」结构化返回, 不让它
        # 从 reader 线程逃逸成 stdout 空串 (那才是上面那个假红的形态)。
        return _SchtasksResult(1, stderr=f"schtasks 调用失败: {type(e).__name__}: {e}")


_DEPLOYMENT_TASKS = (
    "mynautilustrader_paper_portfolio",
    "mynautilustrader_paper_lt",
    "mynautilustrader_paper_eod_recover",
    "mynautilustrader_paper_eod_recover_lt",
    "mynautilustrader_paper_watchdog",
)

_PAPER_EOD_TASK_SPECS = (
    ("mynautilustrader_paper_eod_recover", "intel_paper_eod_recover.bat", "15:20"),
    ("mynautilustrader_paper_eod_recover_lt", "intel_paper_eod_recover_lt.bat", "15:21"),
)


def paper_eod_task_specs() -> tuple[tuple[str, str, str], ...]:
    """返回 EOD 带外恢复任务的 (任务名, bat, 时间) 单一清单。"""
    return _PAPER_EOD_TASK_SPECS


def registered_task_bats() -> tuple[tuple[str, Path], ...]:
    """``register()`` 将创建的任务 → 其动作引用的 bat 路径（注册前缺失检查单源）。

    2026-11-20 1.0.42 事故：``intel_lhb_refresh`` 已进 TOML/注册代码，但注册事务
    在写 bat 之前就被围栏中止 ⇒ 任务没有 bat，注册清单 68 vs TOML 69 ⇒
    ``project_scheduler.load_registered_tasks`` 抛 ``ValueError``、派发器启动即退。
    原来的 ``register()`` 只按 schtasks 返回码累加 rc：**bat 不存在也能注册成功**
    （动作指向空气），属于「装完看起来成功、实际全链瘫痪」。

    本清单与 ``register()`` 的任务块逐项对应（批次/周批/月批/季批/辅助任务/重试/
    续办/哨兵/派发管线）；注册前用它逐条核 bat 落盘，缺任一即 rc≠0 并点名任务与
    期望路径，不再静默漏注册。
    """
    specs: list[tuple[str, Path]] = []

    def add(task: str, bat_name: str) -> None:
        specs.append((task, _TASKS_DIR / bat_name))

    for batch in (*_BATCHES, *_WEEKLY_BATCHES, *_MONTHLY_BATCHES, *_QUARTERLY_BATCHES):
        add(f"mynautilustrader_intel_{batch}", f"intel_{batch}.bat")
    for aux_name in _AUX_BATS:
        add(_aux_task_name(aux_name), f"intel_{aux_name}.bat")
    add("mynautilustrader_intel_auction_pipeline", "intel_auction_pipeline.bat")
    add("mynautilustrader_task_sentinel", "intel_task_sentinel.bat")
    add(
        "mynautilustrader_intel_market_data_sync_retry",
        "intel_market_data_sync.bat",
    )
    add(
        "mynautilustrader_intel_market_data_financial_resume",
        "intel_market_data_financial_resume.bat",
    )
    add("mynautilustrader_intel_bc_scan_retry", "intel_bc_scan.bat")
    add("mynautilustrader_intel_bc_research_retry", "intel_bc_research.bat")
    add("mynautilustrader_intel_bc_research_late", "intel_bc_research.bat")
    add("mynautilustrader_intel_weekly_validate", "intel_weekly_validate.bat")
    # 按任务名去重（同一 bat 可被多个触发点复用，例如 *_retry）；顺序保持确定性。
    deduped: dict[str, Path] = {}
    for task, bat in specs:
        deduped.setdefault(task, bat)
    return tuple(deduped.items())


def missing_registered_bats() -> list[tuple[str, Path]]:
    """返回「任务动作会引用、但文件不存在」的 (任务名, 期望 bat 路径)。"""
    return [(task, bat) for task, bat in registered_task_bats() if not bat.is_file()]


def verify_registration() -> int:
    """只读核验 paper 部署三落点，避免“代码已合并、生产未生效”。

    核对顺序固定为：生成 bat、注册表定义、Windows 计划任务。任何一层缺失
    都返回 1，并列出缺口；该命令不会创建/删除任务，适合合并后和换机后复核。
    """
    missing: list[str] = []
    paper_names = (
        "paper_portfolio",
        "paper_lt",
        "paper_eod_recover",
        "paper_eod_recover_lt",
        "paper_watchdog",
    )
    for name in paper_names:
        bat = _TASKS_DIR / f"intel_{name}.bat"
        if not bat.is_file():
            missing.append(f"bat:{bat}")

    scheduled = _ROOT / "configs" / "scheduled_tasks.toml"
    registry = _ROOT / "docs" / "计划任务注册表_20260827.md"
    for path in (scheduled, registry):
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            missing.append(f"file:{path} ({type(exc).__name__})")
        else:
            for name in paper_names:
                marker = f"mynautilustrader_{name}"
                if marker not in text:
                    missing.append(f"registry:{path}:{marker}")

    for task in _DEPLOYMENT_TASKS:
        result = _schtasks(["schtasks", "/query", "/tn", task, "/fo", "LIST", "/v"])
        if result.returncode != 0:
            missing.append(f"schtasks:{task}")
        else:
            expected_bat = f"intel_{task.removeprefix('mynautilustrader_')}.bat"
            if expected_bat.lower() not in result.stdout.lower():
                missing.append(f"schtasks-target:{task}:{expected_bat}")

    if missing:
        for item in missing:
            print(f"[FAIL] deployment verification: {item}")
        return 1
    print("[OK] deployment verification: bat + registry + schtasks 三落点齐全")
    return 0


def register() -> int:
    ensure_primary_tree(_ROOT)
    write_bats()
    missing_bats = missing_registered_bats()
    if missing_bats:
        # 缺 bat 时 schtasks 仍会 rc=0（动作只是指向不存在的文件），这正是 1.0.42
        # 「注册成功但任务全链不跑」的静默形态。故在**创建任何任务之前**失败，点名
        # 任务名与期望路径；不继续注册半个动作集。
        print(
            "[FAIL] 注册前检查：以下任务的 bat 不存在，拒绝注册"
            "（注册成功也只会指向空气，任务永不产出）：",
            file=sys.stderr,
        )
        for task, bat in missing_bats:
            print(f"  [FAIL] {task} → 期望 bat: {bat}", file=sys.stderr)
        return 1
    rc = 0
    for batch, time_str in _BATCHES.items():
        task = f"mynautilustrader_intel_{batch}"
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        warn_if_trigger_passed(time_str)
        # wscript 隐藏包装: schtasks 直跑 .bat 会开可见 cmd 窗口(与 python 解释器
        # 同因); run_hidden.vbs 为 GUI 子系统, sh.Run(..., 0, True) 隐藏+等结束+透传码。
        cmd = [
            "schtasks",
            "/create",
            "/f",
            "/tn",
            task,
            "/tr",
            f'"wscript.exe" "{_VBS}" "{bat}"',
            "/sc",
            "weekly",
            "/d",
            "MON,TUE,WED,THU,FRI",
            "/st",
            time_str,
        ]
        r = _schtasks(cmd)
        if r.returncode != 0:
            print(f"[FAIL] {task}: {r.stderr.strip() or r.stdout.strip()}")
            rc = 1
        else:
            print(f"[OK] {task} → {time_str} 工作日 (wscript 隐藏: {bat})")
    for batch, time_str in _WEEKLY_BATCHES.items():
        task = f"mynautilustrader_intel_{batch}"
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        warn_if_trigger_passed(time_str)
        cmd = [
            "schtasks",
            "/create",
            "/f",
            "/tn",
            task,
            "/tr",
            f'"wscript.exe" "{_VBS}" "{bat}"',
            "/sc",
            "weekly",
            "/d",
            "FRI",
            "/st",
            time_str,
        ]
        r = _schtasks(cmd)
        if r.returncode != 0:
            print(f"[FAIL] {task}: {r.stderr.strip() or r.stdout.strip()}")
            rc = 1
        else:
            print(f"[OK] {task} → 周五 {time_str} (wscript 隐藏: {bat})")
    # 月度批 (_MONTHLY_BATCHES): 每月 1 日盘后, 现暂空。锚定月批 (lt_review / mt_review /
    # mt_core / lt_promote / ms/st/bc_monthly_review) 已改周五触发, 不在此表
    for batch, time_str in _MONTHLY_BATCHES.items():
        task = f"mynautilustrader_intel_{batch}"
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        cmd = [
            "schtasks",
            "/create",
            "/f",
            "/tn",
            task,
            "/tr",
            f'"wscript.exe" "{_VBS}" "{bat}"',
            "/sc",
            "monthly",
            "/d",
            "1",
            "/st",
            time_str,
        ]
        r = _schtasks(cmd)
        if r.returncode != 0:
            print(f"[FAIL] {task}: {r.stderr.strip() or r.stdout.strip()}")
            rc = 1
        else:
            print(f"[OK] {task} → 每月 1 日 {time_str} (wscript 隐藏: {bat})")
    # 长线池季度批 (SPEC 20260908 §7.3): 1/4/7/10 月 2 日盘后 (赛道评级/核心重组)
    for batch, time_str in _QUARTERLY_BATCHES.items():
        task = f"mynautilustrader_intel_{batch}"
        bat = _TASKS_DIR / f"intel_{batch}.bat"
        cmd = [
            "schtasks",
            "/create",
            "/f",
            "/tn",
            task,
            "/tr",
            f'"wscript.exe" "{_VBS}" "{bat}"',
            "/sc",
            "monthly",
            "/m",
            _QUARTERLY_MONTHS,
            "/d",
            "2",
            "/st",
            time_str,
        ]
        r = _schtasks(cmd)
        if r.returncode != 0:
            print(f"[FAIL] {task}: {r.stderr.strip() or r.stdout.strip()}")
            rc = 1
        else:
            print(f"[OK] {task} → 每季度 (1/4/7/10 月 2 日) {time_str} (wscript 隐藏: {bat})")
    # watcher: 每 30 分钟全批心跳探停滞 (bat + wscript 包装, 与 live 同构;
    # 裸 pythonw 直挂无 PYTHONPATH, import my_trader_pkg 必崩 —— 2026-08-31 实证)
    watcher = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_watchdog",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_watchdog.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "30",
    ]
    r = _schtasks(watcher)
    if r.returncode != 0:
        print(f"[FAIL] watchdog: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_watchdog → 每 30 分钟")
    # 任务级哨兵: 每 5 分钟全任务退出码/错过运行/当日未运行即时发现 +
    # 分级自动重跑 (2026-08-27 用户裁决)。它读写统一运行态状态根、日志与
    # 心跳，必须与其他 standard 任务一样经过 bat + bootstrap env 头。
    sentinel = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_task_sentinel",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_task_sentinel.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "5",
        # F4（审计 #10883）：哨兵要读提权进程写的注册收据/派发账本，受限令牌会
        # PermissionError ⇒ 必须最高可用令牌。该任务是清单里唯一 dispatch=false
        # 的任务（无派发器），register_common.action_only_command 会保留其原生触发器。
        "/rl",
        "HIGHEST",
    ]
    r = _schtasks(sentinel)
    if r.returncode != 0:
        print(f"[FAIL] task_sentinel: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_task_sentinel → 每 5 分钟")
    # live_scan: 盘中每 1 分钟 (S 级实时通道; 非交易时段脚本内部自退)
    # 注: live/auction 任务一律 bat + wscript 包装 (与批次任务同构):
    # env 头 (PYTHONPATH/清代理) 在 bat 内, 裸 pythonw 注册曾致全线 exit 1。
    live = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_live",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_live.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "1",
    ]
    r = _schtasks(live)
    if r.returncode != 0:
        print(f"[FAIL] live: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_live → 每 1 分钟 (盘中快讯 S 级)")
    # theme_radar: 每 1 分钟 (2026-12-09): 多源概念检测 + 即时入池/成员; 7×24。
    theme_radar = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_theme_radar",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_theme_radar.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "1",
    ]
    r = _schtasks(theme_radar)
    if r.returncode != 0:
        print(f"[FAIL] theme_radar: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_theme_radar → 每 1 分钟 (实时新增题材)")
    # thermo_intra: 盘中每 5 分钟 (盘中温度计战术层 SPEC 20260907; 非交易
    # 时段脚本内部自退; 与 live 同款 bat + wscript 包装)
    thermo_intra = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_thermo_intra",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_thermo_intra.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "5",
    ]
    r = _schtasks(thermo_intra)
    if r.returncode != 0:
        print(f"[FAIL] thermo_intra: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_thermo_intra → 每 5 分钟 (盘中温度计战术层)")
    # gov_watch: 政务官网巡检独立批 (2026-09-12 拆自 live 轮内) —— 每 30 分钟,
    # /st 00:05 错峰 (:05/:35, 避开 preopen 07:00 腿并发 gov 抓取)
    gov_watch = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_gov_watch",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_gov_watch.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "30",
        "/st",
        "00:05",
    ]
    r = _schtasks(gov_watch)
    if r.returncode != 0:
        print(f"[FAIL] gov_watch: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_gov_watch → 每 30 分钟 :05/:35 (政务官网巡检独立批)")
    # calib_report: 漏采与时效校准日报 (信息采集校准报表调度 SPEC 20261015) —— 每日
    # 17:20 一次性, 一次跑齐三份报表 (gap_probe --calib-daily: 黄金源对账/应采清单/
    # 漏采时效校准, 同一业务日)。/sc daily 而非 weekly: 报表读「信息采集事实」,
    # 周末/节假日同样有快讯入库 ⇒ 非交易日照跑 (TOML calendar_policy=natural_day)。
    # 17:20 为日循环空槽 (晚于当日采集链与盘后批簇、早于 18:00 起的 L3/论文批;
    # 周五与 bc_validate 17:10 / mt_scan 17:25 各错峰 5 分钟), 冲突核查见 SPEC §3。
    warn_if_trigger_passed("17:20")
    calib_report = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_calib_report",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_calib_report.bat"}"',
        "/sc",
        "daily",
        "/st",
        "17:20",
    ]
    r = _schtasks(calib_report)
    if r.returncode != 0:
        print(f"[FAIL] calib_report: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_calib_report → 每日 17:20 (漏采与时效校准三日报)")
    # lhb_refresh: 龙虎榜 15:45 过早的后置补采 (WO-31, 2026-11-20) —— 工作日 17:20,
    # 走**既有单源窄入口** run_batch --backfill-source lhb --backfill-day today-cn。
    # 17:20 与 calib_report 同槽并列 (后者 dev-only 只读报表, 两者无共享产物/端口/
    # 单飞锁)。刻意不做 bounded 补跑: 本任务存在的理由就是 afterclose 失败或迟到,
    # 错过 17:20 只该人工补, 不该由调度器把补采再拖进 18:04 的窗口。
    warn_if_trigger_passed("17:20")
    lhb_refresh = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_lhb_refresh",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_lhb_refresh.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "17:20",
    ]
    r = _schtasks(lhb_refresh)
    if r.returncode != 0:
        print(f"[FAIL] lhb_refresh: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_lhb_refresh → 工作日 17:20 (龙虎榜后置补采)")
    # zt_pool_refresh: 涨停池独立补采 (冰川池审计 B-02, 2026-12-03 用户裁决 R14) ——
    # 工作日 15:50 起每 15 分钟、/du 00:31 ⇒ 15:50/16:05/16:20; 17:20 专用自愈槽只在
    # 清单 additional_schedules 声明 —— _schtasks 经 action_only_command 只注册动作,
    # 槽位真值是清单 (北京时间派发器解释), 这里的触发参数仅与同文件其他任务形态对齐。
    warn_if_trigger_passed("15:50")
    zt_pool_refresh = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_zt_pool_refresh",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_zt_pool_refresh.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "15:50",
        "/ri",
        "15",
        "/du",
        "00:31",
    ]
    r = _schtasks(zt_pool_refresh)
    if r.returncode != 0:
        print(f"[FAIL] zt_pool_refresh: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_zt_pool_refresh → 工作日 15:50/16:05/16:20 + 17:20 自愈")
    # hot_rank_refresh: 人气榜独立快批 (冰川池审计 B-02 步骤 3, 2026-12-04; R14) —— 工作日
    # 15:50 起每 15 分钟、/du 00:31 ⇒ 15:50/16:05/16:20; 槽位真值是清单 (北京时间派发器解释)。
    warn_if_trigger_passed("15:50")
    hot_rank_refresh = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_hot_rank_refresh",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_hot_rank_refresh.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "15:50",
        "/ri",
        "15",
        "/du",
        "00:31",
    ]
    r = _schtasks(hot_rank_refresh)
    if r.returncode != 0:
        print(f"[FAIL] hot_rank_refresh: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print(
            "[OK] mynautilustrader_intel_hot_rank_refresh → 工作日 15:50/16:05/16:20 (人气榜快批)"
        )
    # MS-06b 当日重评 (2026-11-29 用户裁决): 17:35 起每 30 分钟、最晚 23:05 一次
    # (/du 05:31 ⇒ 17:35/18:05/.../23:05; 23:05 由模块判 window_closed, 不发起爬取)。
    # 计划任务只负责节拍, 窗口/尝试上限/幂等全部在 my_trader_pkg.intel.ms.lhb_recheck。
    warn_if_trigger_passed("17:35")
    ms_lhb_recheck = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_ms_lhb_recheck",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_ms_lhb_recheck.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "17:35",
        "/ri",
        "30",
        "/du",
        "05:31",
    ]
    r = _schtasks(ms_lhb_recheck)
    if r.returncode != 0:
        print(f"[FAIL] ms_lhb_recheck: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_ms_lhb_recheck → 工作日 17:35 起每 30 分钟至 23:05")
    # MS-06b 次日补评 (2026-11-29 用户裁决): 交易日 08:50 + 09:20 (/du 00:31),
    # 只对上一交易日批写旁路收据, 不改历史发布件。
    warn_if_trigger_passed("08:50")
    ms_lhb_recheck_nextday = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_ms_lhb_recheck_nextday",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_ms_lhb_recheck_nextday.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "08:50",
        "/ri",
        "30",
        "/du",
        "00:31",
    ]
    r = _schtasks(ms_lhb_recheck_nextday)
    if r.returncode != 0:
        print(f"[FAIL] ms_lhb_recheck_nextday: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_ms_lhb_recheck_nextday → 交易日 08:50/09:20")
    # 盘前简报独立任务；动作由项目调度器按北京时间派发。
    warn_if_trigger_passed("06:41")
    brief = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_preopen_brief",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_preopen_brief.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "06:41",
    ]
    r = _schtasks(brief)
    if r.returncode != 0:
        print(f"[FAIL] preopen_brief: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_preopen_brief → 工作日 06:41")
    # auction: 竞价快照落盘 worker (P4, 每日 9:14 一次性)
    warn_if_trigger_passed("09:14")
    auction = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_auction",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_auction.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "09:14",
    ]
    r = _schtasks(auction)
    if r.returncode != 0:
        print(f"[FAIL] auction: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_auction → 工作日 09:14 (竞价快照)")
    # 竞价管线: 09:25 中级池(规则) → 高级池(七角色) → horizon 三池 → D1,
    # 链尾 D1 消费短线池优先; 09:29:30 前三池交付, 策略 09:30 下单窗口。
    # 2026-08-21 24h 复审: 旧版独立注册的 d1 任务已废弃 (D1 并入链尾, #3775),
    # 重注册时幂等删除残留旧任务 —— 否则旧 09:26 实例与新链并行双跑 D1
    # (读旧 auction_watch 候选域), 任务漂移难排障。任务不存在时报错属正常
    # (幂等), 不置 rc。
    r = _schtasks(["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_d1"])
    if r.returncode != 0:
        print("[INFO] 无残留旧版 d1 任务 (已并入 pipeline 链尾, 无需删除)")
    else:
        print("[OK] 已删除旧版独立 d1 任务 (D1 已并入 auction_pipeline 链尾)")

    warn_if_trigger_passed("09:25")
    pipeline = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_auction_pipeline",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_auction_pipeline.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "09:25",
    ]
    r = _schtasks(pipeline)
    if r.returncode != 0:
        print(f"[FAIL] auction_pipeline: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print(
            "[OK] mynautilustrader_intel_auction_pipeline → 工作日 09:25 (中/高级池 + horizon 三池 + D1)"
        )
    # 集合竞价三级池 (SPEC 20260907 P2 调度集成): 09:25 与 auction_pipeline
    # 并行 (竞价涨幅驱动 + 情报验证 + DSH agent 双维过滤, 与现有管线互不
    # 替代); 墙钟预算 120s, 高级池 ≤09:27:30 落盘, 休市自退写 skip 心跳。
    warn_if_trigger_passed("09:25")
    call_auction = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_call_auction",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_call_auction.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "09:25",
    ]
    r = _schtasks(call_auction)
    if r.returncode != 0:
        print(f"[FAIL] call_auction: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print(
            "[OK] mynautilustrader_intel_call_auction → 工作日 09:25 (集合竞价三级池, 与管线并行)"
        )
    # st 开盘建议 (S9, 2026-12-10): 竞价 09:25 结算 + open_rank 快照落盘后 09:26,
    # 产出 gap 建议 sidecar（开盘前可用；不改 st.core 与执行语义）。
    warn_if_trigger_passed("09:26")
    st_gap_advice = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_st_gap_advice",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_st_gap_advice.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "09:26",
    ]
    r = _schtasks(st_gap_advice)
    if r.returncode != 0:
        print(f"[FAIL] st_gap_advice: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_st_gap_advice → 工作日 09:26 (st 开盘 gap 建议)")
    # paper_portfolio: P4 执行层 paper 仿真组合 (排在链尾 D1 后, 09:30 启动
    # 消费当日短线池/高级池; 盘中运行, runner 内部时钟 15:05 自停;
    # 盈亏落盘 data/intel/paper_portfolio/)
    warn_if_trigger_passed("09:30")
    paper_pf = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_paper_portfolio",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_paper_portfolio.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "09:30",
    ]
    r = _schtasks(paper_pf)
    if r.returncode != 0:
        print(f"[FAIL] paper_portfolio: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_paper_portfolio → 工作日 09:30 (paper 仿真组合, 15:05 自停)")
    # paper_lt: 长线池 paper 泳道 (REQ-L-018, 2026-09-11): 同 runner 的 lt_core
    # 批准源, 排在 pf 之后 09:32 启动 (两泳道 journal/状态库隔离, 可并行);
    # lt.core 首批成员前恒诚实空池 (no_universe)
    warn_if_trigger_passed("09:32")
    paper_lt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_paper_lt",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_paper_lt.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "09:32",
    ]
    r = _schtasks(paper_lt)
    if r.returncode != 0:
        print(f"[FAIL] paper_lt: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_paper_lt → 工作日 09:32 (长线池 paper 仿真, 15:05 自停)")
    # paper_eod_recover / _lt: runner 被 taskkill/树杀后按 journal 诚实恢复。
    # 两泳道错峰 20 秒，任务名与 _AUX_BATS、scheduled_tasks.toml、注册表共用同一清单。
    for task, bat_name, time_str in paper_eod_task_specs():
        warn_if_trigger_passed(time_str)
        eod_task = [
            "schtasks",
            "/create",
            "/f",
            "/tn",
            task,
            "/tr",
            f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / bat_name}"',
            "/sc",
            "weekly",
            "/d",
            "MON,TUE,WED,THU,FRI",
            "/st",
            time_str,
        ]
        r = _schtasks(eod_task)
        label = task.removeprefix("mynautilustrader_")
        if r.returncode != 0:
            print(f"[FAIL] {label}: {r.stderr.strip() or r.stdout.strip()}")
            rc = 1
        else:
            print(f"[OK] {task} → 工作日 {time_str} (EOD 带外恢复)")
    # paper 泳道存活性 watchdog (2026-09-16): 每 5 分钟探活 (与 mc 泳道 watchdog
    # 同款节拍)。模块内部按「交易日 + 09:35–15:05 守卫窗」自退, 故此处不设 /d ——
    # 周末/夜间空转的代价是一次 python 冷启动, 换来的是不依赖 schtasks 日历口径
    # (交易日历的权威在 my_trader_pkg.market.trading_session, 不在计划任务)。
    paper_watchdog = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_paper_watchdog",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_paper_watchdog.bat"}"',
        "/sc",
        "minute",
        "/mo",
        "5",
    ]
    r = _schtasks(paper_watchdog)
    if r.returncode != 0:
        print(f"[FAIL] paper_watchdog: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_paper_watchdog → 每 5 分钟 (窗口内判死即重启 + 告警)")
    # 资金链路健康 watchdog (ED-A09, 2026-09-22): 9100 五族资金/对账指标增量
    # 检测的唯一活消费者, 此前未注册 = 消费者休眠 (SPEC 20260916 §11.4 D-1)。
    # minute/5 与 paper/mc/stack watchdog 同节拍; 脚本对引擎未起自判 degraded
    # 非故障 (单轮空转), 故不设 /d —— 周末/夜间空转代价 = 一次 python 冷启动。
    fund_health = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        _FUND_HEALTH_TASK,
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / _FUND_HEALTH_BAT}"',
        "/sc",
        "minute",
        "/mo",
        str(_FUND_HEALTH_INTERVAL_MIN),
    ]
    r = _schtasks(fund_health)
    if r.returncode != 0:
        print(f"[FAIL] fund_health_watchdog: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print(
            f"[OK] {_FUND_HEALTH_TASK} → 每 {_FUND_HEALTH_INTERVAL_MIN} 分钟 "
            "(资金链路健康 watchdog, 五族指标增量→告警)"
        )
    # ── 以下四条在 0f8c2aa17d(2026-09-16 "移除 return 后死代码") 中被整体删除 ──
    # 该自述不成立: 父版本 register() 内唯一 `return rc` 在函数**最后一条语句**,
    # 四条块均在其前 → 可达。该提交的 hunk `@@ -826,160 +836,32 @@` 把尾部 160 行
    # (含 paper EOD 两块) 重构为声明式 paper_eod_task_specs() 循环时, 顺带把这四条
    # intel 块一起删掉了 —— 而 unregister() 仍删除它们(981/986/1018/1022), 且
    # task_health_sentinel.py:111/143/150/152 期望它们存在, 形成注册/注销单向破坏。
    # 后果: 任何一次迁移/重装/--unregister 后再 register() 之后, 周度验证闭环、
    # P3 标定回测、1d 就绪重试、bc 上游救回槽永久停跑且无告警。
    # 取证与结论见 2026-09-16 增量审计 F1 —— 逐字还原, 不改语义。
    # weekly_validate: 周度验证闭环 (SPEC G4, 周五盘后 16:00)
    # validate + calibrate + 题材衰减/消融/一致性 (样本<5 日诚实不结论)
    warn_if_trigger_passed("16:00")
    weekly_v = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_weekly_validate",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_weekly_validate.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "FRI",
        "/st",
        "16:00",
    ]
    r = _schtasks(weekly_v)
    if r.returncode != 0:
        print(f"[FAIL] weekly_validate: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_weekly_validate → 周五 16:00 (周度验证闭环)")
    # call_auction_p3a: 集合竞价池 P3 验证标定期周度回测 (SPEC v1.2 §11.3,
    # 周五盘后 17:05 避开 16:20-16:50 周五批窗口): 重跑 P3-a 增益回测 +
    # P3-c 量比, 报告落 reports/, 心跳带 sample_days 供样本达标终判观察
    warn_if_trigger_passed("17:05")
    p3a_bt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_call_auction_p3a",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_call_auction_p3a.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "FRI",
        "/st",
        "17:05",
    ]
    r = _schtasks(p3a_bt)
    if r.returncode != 0:
        print(f"[FAIL] call_auction_p3a: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_call_auction_p3a → 周五 17:05 (P3 验证标定期周度回测)")
    # market_data_sync 16:05 重试 (C-B01-1): 当日 1d bar 就绪时刻实测 > 15:39,
    # 15:40 主跑可能未就绪 → 重试兜底. 复用主 bat (intel_market_data_sync.bat,
    # 内容 --batch market_data_sync), 不生成 retry bat; 同一批双触发点由 watchdog
    # _AGE_OVERRIDES=24h + date 校验兼容 (防双触发点误判停滞).
    warn_if_trigger_passed("16:05")
    retry_bt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_market_data_sync_retry",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_market_data_sync.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "16:05",
    ]
    r = _schtasks(retry_bt)
    if r.returncode != 0:
        print(f"[FAIL] market_data_sync_retry: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_market_data_sync_retry → 工作日 16:05 (1d 就绪重试)")
    # 同日财务组件续办 (20261118): 主批财务阶段失败/超时后只补财务，不重跑整批；
    # 17:35 晚于主批最晚退出 17:32:57，17:44 后不再启动，18:00 前完成。
    warn_if_trigger_passed("17:35")
    fin_resume_bt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        windows_registration_task_name("mynautilustrader_intel_market_data_financial_resume"),
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_market_data_financial_resume.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "17:35",
    ]
    r = _schtasks(fin_resume_bt)
    if r.returncode != 0:
        print(f"[FAIL] market_data_financial_resume: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print(
            "[OK] mynautilustrader_intel_market_data_financial_resume → 工作日 17:35 (财务组件续办)"
        )
    # bc_scan 20:15 重试 (2026-09-15 补, 上游就绪闸配套): bc_scan 16:35 读当日
    # 涨停池文档 (afterclose 15:45 批产出)。实测 2026-08-19~09-15 的 20 个交易日
    # 中 5 日到点缺失 (25%) —— 且其中 4 日是当日**完全没落库**(12 天后才补), 说明
    # 失效形态是「缺席」而非「晚到」, 故不设近端重试 (16:35 后 25min 那种),
    # 取 20:16: 晚于全部晚间泳道 (末位 20:05) 不抢槽, 又能兜住上游迟到至数小时
    # 才落地的一类 (2026-09-15: 机器 16:12 才开机 → afterclose 17:46 才启动,
    # 若正常完成 zt_pool 约 18:00 落地 ⇒ 该日被本槽救回), 且仍早于次日 bc_review
    # 08:20 约 12h。复用主 bat, 不生成 retry bat (与 market_data_sync_retry 同款);
    # 同批双触发点由 watchdog _AGE_OVERRIDES[bc_scan]=24h + 心跳 date 校验兼容。
    warn_if_trigger_passed("20:16")
    bc_scan_retry_bt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_bc_scan_retry",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_bc_scan.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "20:16",
    ]
    r = _schtasks(bc_scan_retry_bt)
    if r.returncode != 0:
        print(f"[FAIL] bc_scan_retry: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_bc_scan_retry → 工作日 20:16 (上游就绪重试)")
    # bc_research 19:10 重试 (SPEC 20261130 §8.8): 与 bc_scan 同款「复用主 bat」的
    # 第二领取槽 —— 主槽成功则重试不再派发; 失败/未执行才领取晚槽。槽位早于
    # bc_scan_retry 20:16, 不抢槽; 同批双触发点由 watchdog
    # _AGE_OVERRIDES[bc_research]=24h + 心跳 date 校验兼容。
    warn_if_trigger_passed("19:10")
    bc_research_retry_bt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_bc_research_retry",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_bc_research.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "19:10",
    ]
    r = _schtasks(bc_research_retry_bt)
    if r.returncode != 0:
        print(f"[FAIL] bc_research_retry: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_bc_research_retry → 工作日 19:10 (研究重试)")
    # bc_research 21:30 晚槽 (冰川池审计 A-08, 2026-12-03 用户裁决 R5): 晚于 bc_scan_retry
    # 输出截止 21:18 的第三领取槽, 复用主 bat; 主槽成功则不再派发 (retry_of 主槽)。
    warn_if_trigger_passed("21:30")
    bc_research_late_bt = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        "mynautilustrader_intel_bc_research_late",
        "/tr",
        f'"wscript.exe" "{_VBS}" "{_TASKS_DIR / "intel_bc_research.bat"}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        "21:30",
    ]
    r = _schtasks(bc_research_late_bt)
    if r.returncode != 0:
        print(f"[FAIL] bc_research_late: {r.stderr.strip() or r.stdout.strip()}")
        rc = 1
    else:
        print("[OK] mynautilustrader_intel_bc_research_late → 工作日 21:30 (研究晚槽)")
    return rc


def unregister() -> None:
    # 注册/注销必须对称: 凡是 register() 排程的任务名都要在此删除。
    # 2026-09-09 #4910 独立审计 P2: 长线池月批 (lt_review) 与季批
    # (lt_sector/lt_core) 只注册不注销 —— 与本文件开头自述的「unregister
    # 漏删过 d1 任务」同型第二次复发, 迁移/重装环境后每月季留下
    # 幽灵任务指向旧路径静默失败。契约测试已机械化锁死对称性
    # (tests/test_intel_sched_unregister_symmetry_20260909.py)。
    for batch in _BATCHES:
        subprocess.run(  # nosec B607  schtasks 为 Windows 系统命令, 经 PATH 解析 (与 local_gate 同豁免)
            [
                "schtasks",
                "/delete",
                "/f",
                "/tn",
                windows_registration_task_name(f"mynautilustrader_intel_{batch}"),
            ],
            capture_output=True,
            creationflags=_NO_WINDOW,
        )
    for batch in _WEEKLY_BATCHES:
        subprocess.run(  # nosec B607 —— schtasks 固定 argv、无 shell；batch 来自本模块 _WEEKLY_BATCHES 常量
            [
                "schtasks",
                "/delete",
                "/f",
                "/tn",
                windows_registration_task_name(f"mynautilustrader_intel_{batch}"),
            ],
            capture_output=True,
        )
    for batch in (*_MONTHLY_BATCHES, *_QUARTERLY_BATCHES):
        subprocess.run(  # nosec B607
            [
                "schtasks",
                "/delete",
                "/f",
                "/tn",
                windows_registration_task_name(f"mynautilustrader_intel_{batch}"),
            ],
            capture_output=True,
        )
    # market_data_sync 16:05 重试任务 (C-B01-1) —— 与 register() 显式块对称
    subprocess.run(  # nosec B607
        [
            "schtasks",
            "/delete",
            "/f",
            "/tn",
            windows_registration_task_name("mynautilustrader_intel_market_data_sync_retry"),
        ],
        capture_output=True,
    )
    # 同日财务组件续办任务 —— 与 register() 显式块对称
    subprocess.run(  # nosec B607
        [
            "schtasks",
            "/delete",
            "/f",
            "/tn",
            windows_registration_task_name("mynautilustrader_intel_market_data_financial_resume"),
        ],
        capture_output=True,
    )
    # bc_scan 20:16 重试任务 (2026-09-15) —— 与 register() 显式块对称
    subprocess.run(  # nosec B607
        [
            "schtasks",
            "/delete",
            "/f",
            "/tn",
            windows_registration_task_name("mynautilustrader_intel_bc_scan_retry"),
        ],
        capture_output=True,
    )
    # bc_research 19:10 重试任务 (SPEC 20261130 §8.8) —— 与 register() 显式块对称
    subprocess.run(  # nosec B607
        [
            "schtasks",
            "/delete",
            "/f",
            "/tn",
            windows_registration_task_name("mynautilustrader_intel_bc_research_retry"),
        ],
        capture_output=True,
    )
    # bc_research 21:30 晚槽 (冰川池审计 A-08) —— 与 register() 显式块对称
    subprocess.run(  # nosec B607
        [
            "schtasks",
            "/delete",
            "/f",
            "/tn",
            windows_registration_task_name("mynautilustrader_intel_bc_research_late"),
        ],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_watchdog"], capture_output=True
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_live"], capture_output=True
    )
    subprocess.run(  # nosec B607
        [
            "schtasks",
            "/delete",
            "/f",
            "/tn",
            windows_registration_task_name("mynautilustrader_intel_auction"),
        ],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_d1"], capture_output=True
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_auction_pipeline"],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_call_auction"],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_paper_portfolio"],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_paper_lt"],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_weekly_validate"],
        capture_output=True,
    )
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_intel_call_auction_p3a"],
        capture_output=True,
    )
    # sentinel 由本脚本注册 (register() 尾段), 注销须同步删, 否则迁移环境后
    # 每 5 分钟残留裸 pythonw 幽灵失败
    subprocess.run(  # nosec B607
        ["schtasks", "/delete", "/f", "/tn", "mynautilustrader_task_sentinel"],
        capture_output=True,
    )
    # 辅助任务 (非 run_batch 批): 从 `_AUX_BATS` **推导**任务名 —— 2026-09-13
    # 24h 审计: thermo_intra / gov_watch 只注册不注销 (前者既有, 后者 #5202
    # 新增), 迁移/重装后残留幽灵任务按 5/30 分钟节拍继续拉起。逐名字面量清单
    # 会随新增 aux 再次漂移, 故改按 `_AUX_BATS` 键集合推导:
    # ``paper_*`` → ``mynautilustrader_paper_<name>``, 其余 → ``mynautilustrader_intel_<name>``
    # (与 register() 的 /tn 命名逐一对齐)。上面已有的逐名删除保留 (含 _AUX_BATS
    # 之外的 d1/auction_pipeline/call_auction/weekly_validate/sentinel 等)。
    for aux_name in _AUX_BATS:
        task = windows_registration_task_name(_aux_task_name(aux_name))
        subprocess.run(  # nosec B607
            ["schtasks", "/delete", "/f", "/tn", task],
            capture_output=True,
        )
    print("已删除全部 intel 计划任务 (含周/月/季批与 task_sentinel)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--unregister", action="store_true")
    parser.add_argument("--verify", action="store_true", help="只读核验部署三落点")
    args = parser.parse_args(argv)
    if args.verify and args.unregister:
        parser.error("--verify 与 --unregister 互斥")
    if args.verify:
        return verify_registration()
    if not args.unregister:
        ensure_primary_tree(_ROOT)
    from register_project_scheduler import run_with_refresh

    return run_with_refresh(unregister if args.unregister else register)


if __name__ == "__main__":
    sys.exit(main())
