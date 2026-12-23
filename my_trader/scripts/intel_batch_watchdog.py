"""intel 批处理探停滞 watcher (三件套第三件) — 心跳超龄告警.

检查 data/intel/heartbeat/<batch>.json 的 ts 与当前时间差:
- 盘后批 (afterclose): 工作日 15:45 起跑, 16:00 后心跳应 <3 小时;
- 盘前批 (preopen): 07:30 起跑, 08:00 后心跳应 <3 小时;
- gate0910/reconcile: 对应时段后 <3 小时.

超龄 → 日志 ERROR + 退出码 1 (由计划任务/外部告警接住; 禁桌面弹窗).
周末/未到首次运行时间 (心跳缺失且未过起跑点) 不告警 —— 7×24 基础设施批
(sentinel/mc_watchdog) 例外, 周末照查 (2026-08-27 审计观察项: 哨兵周末死亡
此前为失明区, 互盯链周五夜断周一才见)。
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import tempfile
import tomllib
from datetime import date, datetime, time, timedelta
from pathlib import Path

import sys as _project_sys
from pathlib import Path as _ProjectPath

# 直接脚本入口先绑定当前发行树/作业区的唯一包根。
_project_app_root = str(_ProjectPath(__file__).resolve().parent.parent)
if _project_app_root not in _project_sys.path:
    _project_sys.path.insert(0, _project_app_root)
from my_trader_pkg.common.logging_setup import BeijingFormatter
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir


logger = logging.getLogger("intel.watchdog")

_ROOT = Path(__file__).resolve().parents[1]
from my_trader_pkg.intel.config import default_intel_data_dir  # noqa: E402
from my_trader_pkg.intel.heartbeat import heartbeat_dir  # noqa: E402
from my_trader_pkg.intel.pool_lanes import run_batch_lane_prefixes  # noqa: E402

# L2-06 裁决: 发行树缺 env 时回落 STATE 布局, 不读安装树 (缺省口径唯一权威在 config)。
# 惰性求值 (BR-04): 设了 MT_INTEL_DATA_DIR 时根本不解析缺省, 不因无关缺省误报 error。
_HB_DIR: Path | None = None


def _default_hb_dir() -> Path:
    try:
        return heartbeat_dir(default_intel_data_dir(_ROOT, warn=False))
    except RuntimeError as exc:  # IA-03: 不得炸掉看门狗; 漏注入真因写进日志, 回落后心跳陈旧照常告警
        logger.error("心跳目录缺省解析失败 (进程环境注入缺失), 回落代码树: %s", exc)
        return heartbeat_dir(_ROOT / "data" / "intel")


def _alerting():
    """告警出站与证据摘要辅助模块（同目录 intel_watchdog_alerting.py，冰川池审计 E-02/04/05/12）."""
    scripts_dir = str(_ROOT / "scripts")
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    import intel_watchdog_alerting

    return intel_watchdog_alerting


def _terminal_detail(batch: str, data: dict) -> str:
    """E-04 终态告警的原因摘要（业务日 + message + 研究批失败收据原因）."""
    return _alerting().terminal_detail(batch, data, _hb_dir().parent)


def _hb_dir() -> Path:
    """intel 心跳目录 (尊重 MT_INTEL_DATA_DIR, 与 IntelConfig.from_env 同口径).

    多实例/worktree 部署时若忽略该变量, watchdog 永远盯默认目录
    持续误报 (2026-08-21 审计).
    """
    raw = os.environ.get("MT_INTEL_DATA_DIR", "").strip()
    # 回退 _HB_DIR 整体 (测试 monkeypatch 口径: _HB_DIR 即心跳目录本身)
    if raw:
        return heartbeat_dir(raw)
    return _HB_DIR if _HB_DIR is not None else _default_hb_dir()


# 宽限点不得早于清单同心跳键各槽最晚合法完成 (S-02, 2026-12-19; 钉子见
# tests/test_watchdog_grace_not_before_schedule_20261219.py): 截止取 business_cutoff/window_end。
_BATCHES = {
    "afterclose": (time(15, 45), time(18, 3, 59)),
    "preopen": (time(7, 30), time(8, 0)),
    "gate0910": (time(9, 10), time(9, 30)),
    "preauction": (time(9, 15), time(9, 45)),
    "reconcile": (time(15, 35), time(15, 50)),
    # live 信息时段 07:00-23:00 每日采集 (信息源扩容 SPEC §8.1, 2026-09-08):
    # 首跑 = 当日 07:00 深回看, 宽限至 07:40; 交易分钟 1min/其余 3min 节奏
    "live": (time(7, 0), time(7, 40)),
    # 题材雷达 (2026-12-09): 7×24 每分钟; 首跑 00:05 宽限 00:40, 停滞 12 分钟。
    "theme_radar": (time(0, 5), time(0, 40)),
    # 盘中温度计战术层 (SPEC 20260907): 每 5 分钟快照, 首跑 ≤09:45
    # (非交易时段脚本自退仍写 skip 心跳, 与 live/mc_watchdog 同款)
    "thermo_intra": (time(9, 31), time(9, 45)),
    # 政务官网巡检独立批 (2026-09-12 拆自 live 轮内): 30 分钟节拍 (/st 00:05
    # → :05/:35, 全天), 首跑 00:05 宽限 00:40; 全天型心跳连续 (7×24 语义,
    # 见 _ALWAYS_CHECK), 停滞阈值 1h (节拍 30min + 余量, 见 _AGE_OVERRIDES)
    "gov_watch": (time(0, 5), time(0, 40)),
    "auction": (time(9, 14), time(9, 28)),
    # d1 批 (工作日 09:25, decision.py 写 heartbeat/d1.json): 24h 审计 R2
    # 漏登时 d1 断档无告警, 与 2026-08-20 首跑事故同型
    "d1": (time(9, 25), time(9, 50)),
    # horizon 细分三池 (2026-08-21): 竞价管线第三段, ≤09:29:30 落盘
    "horizon_pools": (time(9, 25), time(9, 32)),
    # high_pool (2026-08-21 24h 复审补登): 竞价管线第二段, ≤09:28 落盘;
    # 漏登时失败无告警 (与 2026-08-20 首跑事故同型), 此前仅靠 horizon_pools
    # 链式缺失间接暴露
    "high_pool": (time(9, 25), time(9, 32)),
    # 集合竞价三级池 (SPEC 20260907 P2 接线): 09:25 与竞价管线并行触发,
    # 墙钟预算 120s, 高级池 ≤09:27:30 落盘 (宽限对齐 high_pool)
    "call_auction": (time(9, 25), time(9, 32)),
    # 可投域快照批 (股票池建设 SPEC 20260824): 工作日 16:10 生成次日可投域
    "universe": (time(16, 10), time(18, 3, 59)),
    # 周五盘后周批 (SPEC 20260824): cohort 淘汰统计 / 分层验证周报, 仅周五检
    "cohort": (time(16, 20), time(16, 50)),
    "layer_validate": (time(16, 30), time(17, 0)),
    # 题材强度日批 (题材库 SPEC G2): 24h 审计 20260825 补登 —— 注册脚本已排程但
    # watchdog 漏登, 断档零告警 (与 2026-08-20 首跑事故同型)。
    # 2026-09-14 修窗口 15:50~16:20 → 17:50~18:20: 随注册器修行程同步 ——
    # 原 15:50 早于盘后批完成 (实测 15:56~15:58 / 最坏 17:29), 读空汇总致
    # trend/fund_flow 恒 0 (审计 R3-A-01); 窗口不随改则会全程误报「未运行」
    "intensity": (time(17, 50), time(18, 20)),
    "irm_full": (time(16, 5), time(16, 35)),
    # 池序列重建批 (回测总装 SPEC Z-6, 16:35): 日更一次, 靠 date 校验
    "pool_series": (time(16, 35), time(17, 5)),
    # 短线池初筛日批 (SPEC 20260909 v1.1 §7.3, 16:30 独立槽位; §14-9 裁决
    # 2026-09-10 两泳道并存, 与 ms_scan 16:25 错峰): 日更一次, 靠 date 校验
    # A5-02 (2026-12-05): 宽限点须 ≥ toml window_end=19:06:00, 否则合规晚到
    # (依赖 afterclose 有界等待) 会被误报「心跳缺失/当日未运行」。
    "st_scan": (time(16, 30), time(19, 6, 0)),
    # 市场状态中枢日频批 (MSAS SPEC 20260910 §12 M1, 16:45): 日更一次, 靠
    # date 校验 (同 st_scan 先例; 影子期只落盘+注记)
    "market_state": (time(16, 45), time(17, 15)),
    # 盘后行情增量同步 (C-B01-1, 15:40 主 + 16:05 重试): 当日 1d bar 就绪时刻
    # 实测 > 15:39, 15:40 主跑可能未就绪 → 由 16:05 重试兜底; 窗口覆盖两触发点
    # 2026-11-19 审计 F5: 重试由 never 改 bounded（最晚启动 16:31:58、预算 3600+60
    # ⇒ 合法输出截止 17:32:58）。宽限点必须 ≥ 该截止，否则 17:00~17:32 的重试在途
    # 会被误报「当日未运行」；与 intensity 的 2026-09-14/2026-11-19 同型。
    "market_data_sync": (time(15, 40), time(17, 33)),
    # 短线池深度研究批 (SPEC 20260909 v1.1 §7.3): LLM 快审, 日更一次。
    # 20261118: ST 主槽窗口顺延到 19:35 ⇒ 复核槽 19:36，宽限至 20:06。
    "st_review": (time(19, 36), time(20, 6)),
    # 短线池盘前作战清单 (P5, 次日 08:30 盘前批): 开盘前落盘, 宽限至 09:00
    "st_core": (time(8, 30), time(9, 0)),
    # 盘前股票池刷新 (PR-2, 2026-12-09): 07:20 起跑, 宽限点取 bounded catchup
    # 最晚完成 08:46 (启动截止 08:00 + 预算 2700+60, 早于 09:10 gate 硬窗),
    # 避免 07:20~08:46 合法在途被误报。
    "preopen_pool_refresh": (time(7, 20), time(8, 46)),
    # 短线池验证周批 (P5, 周五 17:55; 检查日档位见 _FRIDAY_ONLY)
    "st_validate": (time(17, 55), time(18, 25)),
    # 爱在冰川池三批 (SPEC 20260912 §7): 初筛日批 16:35 (错峰 st_scan 16:30 /
    # ms_scan 16:25) / 验证周批 17:10 (检查日档位见 _FRIDAY_ONLY) / 盘前作战
    # 清单 08:20 —— 注册脚本已排程且经 run_batch 通用尾写心跳, watchdog 若
    # 漏登即断档零告警 (与 2026-08-20 首跑事故同型)。20261118 起 20:45 晚批
    # 复用同一 bc_scan 心跳键, 不单列监控窗口; 主槽在途/失败由晚批自身准入处理。
    # BCUI-01（2026-12-07 复审）：A-03 把 bc_scan_retry 窗口放宽到 21:18 后，宽限点仍停在旧值
    # 17:05 ⇒ 20:15 前合法晚跑会被误报「当日未运行/心跳缺失」。宽限点取同心跳键全部槽的最晚
    # window_end（主槽 20:15 / 重试 21:18）。
    "bc_scan": (time(16, 35), time(21, 18, 0)),
    # A-07/R6：bc_validate 合法窗口可延至 23:59:59，watchdog 每 30 分钟一拍且次日原按
    # _FRIDAY_ONLY 跳过。宽限点保留真实输出截止，次日 00:00–01:00 按期望运行日（周五）
    # 复核周五 date/batch_key：合法晚完成不告警，未完成在次日凌晨有限窗口内可告警。
    "bc_validate": (time(17, 10), time(23, 59, 59)),
    # 20261203 冰川审计 A-07：bc_review 改走有界窗口（最晚启动 09:10、输出截止 09:26），
    # 宽限点取输出截止，避免 08:50~09:26 的合法迟到被误报「当日未运行」。
    "bc_review": (time(8, 20), time(9, 26)),
    # 爱在冰川深度研究观察批 (SPEC 20261130 §8.8, 17:40 主批 + 19:10 重试, 冰川池审计
    # A-08 再加 21:30 晚槽): 三触发点共用同一 bc_research 心跳键。BCUI-01（2026-12-07 复审）：
    # 宽限点取同键全部槽的最晚 window_end（晚槽 23:01），旧 19:09 会把重试/晚槽的合法产出误报
    # 成「心跳缺失/当日未运行」。
    "bc_research": (time(17, 40), time(23, 1, 0)),
    # 打板泳道初筛日批 (SPEC 20261218 §8, 16:55): 单槽无重试, 宽限点取 toml
    # window_end=20:00 (依赖有界等待的合规晚到不误报「当日未运行」)。
    "lu_scan": (time(16, 55), time(20, 0, 0)),
    # 温度计 v2 日频读数 (施工总表 P4.6, 16:15): 日更一次, 靠 date 校验
    # (24h 审计 20260827 搭车清偿 —— 注册脚本已排程但 watchdog 漏登)
    "thermometer": (time(16, 15), time(18, 2, 59)),
    # 归因对账+缺口探测+事件研究标定 (信息源扩容 SPEC §8.3/§9.5, 16:40 注册;
    # #4895 漏登 watchdog → 断档零告警, 轮 6 audit_24h 覆盖钉补齐)
    "attribution_reconcile": (time(16, 40), time(17, 10)),
    # 周度验证闭环 (题材库 SPEC G4, 周五 16:00 独立注册)
    "weekly_validate": (time(16, 0), time(16, 30)),
    # 集合竞价池 P3 周度回测 (SPEC v1.2 §11.3, 周五 17:05 独立注册):
    # 重跑 P3-a/P3-c 报告, 心跳 sample_days 供样本达标终判观察
    "call_auction_p3a": (time(17, 5), time(17, 35)),
    # mc_launch (工作日 09:28 拉起五账户引擎, launcher._finish 写心跳):
    # 日更语义 —— 心跳日期 != 今日 即「当日未拉起」告警 (08-26 漏登时
    # 引擎链断档零告警, 与 2026-08-20 首跑事故同型)
    "mc_launch": (time(9, 28), time(9, 40)),
    # mc_watchdog (引擎自愈守护, 每 5 分钟全天跑): 盘中 age 0.2h;
    # 非交易时段 watchdog 仍写 skip 心跳 → 收盘后无 age 误报
    "mc_watchdog": (time(9, 26), time(9, 45)),
    # G6 (账户管理 SPEC 20260826 §10.8): 账户家族剩余心跳收编 —— 此前为
    # 探停滞盲区, 断档零告警 (与 2026-08-20 首跑事故同型)。均为日更批:
    # date 校验 + 24h age 豁免 (写方 ts/date 齐备: paper_portfolio 09:30 /
    # mc_series 09:30 / mc_report 15:10 / ebb 三阶段 09:35 管线)
    "paper_portfolio": (time(9, 30), time(9, 45)),
    # AUD-20261211-lt-pool-audit L2-03: 长线 paper 户 09:32 读 lt_core 快照, 此前未登记 ⇒
    # 读池 INVALID/STALE/MISSING 天天 skipped 零告警 (12 月生产实证)。
    "paper_lt": (time(9, 32), time(9, 47)),
    "mc_series": (time(9, 30), time(9, 45)),
    "mc_report": (time(15, 10), time(15, 40)),
    "ebb_rank_scan": (time(9, 35), time(9, 48)),
    "ebb_quick_filter": (time(9, 36), time(9, 50)),
    "ebb_compare": (time(9, 36), time(9, 55)),
    # R12 补登(2026-08-26, CI 与门禁体系 SPEC AR-04): 三个漏监控写入键 ——
    # 此前断档零告警(与 2026-08-20 首跑事故同型)。d2=ebb 09:35 管线链尾
    # (d2_confirm.py 注释自认「watchdog 覆盖同 ebb v1」但从未登记);
    # auction_rank=09:25 auction_pipeline 四段链首(≤09:27);
    # mc_chain=09:20 mc_pipeline 三段池链(primary/intermediate/advanced
    # 共写同一键 mc_chain.json, stage 字段区分)。
    "d2": (time(9, 35), time(10, 5)),
    "auction_rank": (time(9, 25), time(9, 32)),
    "mc_chain": (time(9, 20), time(9, 30)),
    # 2026-08-27 盲区收口 (任务级哨兵同批): 此前有心跳写点但未登记 → 断档零告警。
    # auction_full=09:25 全市场快照 (5215 只); d15=auction_pipeline 链尾
    # momentum_entry 09:32; consistency=周五 16:15 一致性批 (周五查);
    # judge_weekly=周日 20:00 Agent 周判 (周日不判 age, 靠 date 校验,
    # 见 _SUNDAY_ONLY); midpool_review=工作日 17:30 DSH 中级池复审;
    # sentinel=任务级哨兵心跳 (每 5 分钟全天, 哨兵盯本 watchdog 反盯哨兵停滞).
    "auction_full": (time(9, 25), time(9, 32)),
    "d15": (time(9, 25), time(9, 50)),
    "consistency": (time(16, 15), time(16, 45)),
    "judge_weekly": (time(20, 0), time(20, 30)),
    "midpool_review": (time(17, 30), time(17, 45)),
    "sentinel": (time(9, 0), time(9, 10)),
    # xtquant 真连三班心跳 (R10 挂三件套 2026-08-27): 工作日 08:00/10:00/17:00
    # 各写一次, 日更语义 (age 不判, 靠 date 校验); 缺心跳 = 该班 schtasks
    # 未跑/崩溃 —— 此前只靠人工 --status, 断档零告警
    "xt_login": (time(8, 0), time(8, 30)),
    "xt_session": (time(10, 0), time(10, 30)),
    "xt_eod": (time(17, 0), time(17, 30)),
    # promotion_feed (2026-08-30 补登): 注册脚本 16:45 已排程但 watchdog 漏登
    # —— 断档零告警 (与 2026-08-20 首跑事故同型; R12 补登族新增项)
    "promotion_feed": (time(16, 45), time(17, 15)),
    # census (2026-08-30 补登): 注册脚本 16:50 已排程但 watchdog 漏登
    # —— 同 R12 补登族 (promotion_feed 同批新增任务)
    "census": (time(16, 50), time(17, 20)),
    # 长线股票池四批 (SPEC 20260908 §7.3, 2026-09-09 #4910 独立审计 P2 补登):
    # 注册脚本已排程 (lt_scan 周五 17:05 / lt_review 周五 18:05 月末锚定 /
    # lt_sector·lt_core 季首日 2 日 18:15·18:25) 但 watchdog 漏登 ——
    # 断档零告警 (与本文件反复记载的 2026-08-20 首跑事故同型)。
    # 检查日机制见 _FRIDAY_ONLY / _MONTHLY_ONLY / _QUARTERLY_ONLY。
    "lt_scan": (time(17, 5), time(19, 5, 59)),
    # 长线池验证周批 (长线 SPEC §10.1 / REQ-L-038, 周五 17:35 注册): 排在
    # lt_scan (17:05) 之后消费当日 lt_scores/pool_admission_log, 宽限至 18:05
    "lt_validate": (time(17, 35), time(18, 5)),
    "lt_review": (time(18, 5), time(18, 35)),
    "lt_sector": (time(18, 15), time(18, 45)),
    "lt_core": (time(18, 25), time(18, 55)),
    # 长线池月度晋级批 (SPEC §8.1, 2026-09-14 补登): 周五 19:05 触发、月末交易周
    # 周五锚定 (2026-12-12 起, 原每月 1 日), 排在 lt_review 18:05 与 mt_review/mt_core
    # 之后; 检查日档位见 _FRIDAY_ONLY (非锚定周五空跑也写心跳)
    "lt_promote": (time(19, 5), time(19, 35)),
    # 三泳道月度晋级评审批 (pool_contract C14, 2026-09-14): 周五触发 + 月末锚定 (_FRIDAY_ONLY;
    # ms 自 2026-12-12, st/bc 自 2026-12-20 J-11, 原每月 1 日)。只出证据不晋级
    "st_monthly_review": (time(19, 25), time(19, 55)),
    "bc_monthly_review": (time(19, 45), time(20, 15)),
    "ms_monthly_review": (time(20, 5), time(20, 35)),
    # 中线股票池五批 (SPEC 20260908 #4922) + 中短线池初筛 ms_scan
    # (SPEC 20260909 §7.3 #P1): 注册脚本已排程且经 run_batch 通用尾写心跳,
    # 却从未登记 watchdog —— 断档零告警 (与 2026-08-20 首跑事故同型)。
    # mt 五批为 #4922 合并漏登 (同型第二次), ms_scan 为同行新增, 一并补登。
    # 检查日档位见 _FRIDAY_ONLY (mt_scan/mt_validate; mt_review/mt_core 自 2026-12-12
    # 起亦周五触发 + 月末锚定)。
    "mt_catalyst": (time(15, 55), time(16, 25)),
    # A5-02 (2026-12-05): 宽限点须 ≥ toml window_end=19:05:59 (catchup_deadline
    # 18:04:59 + 预算), 否则依赖 afterclose 有界等待的合规晚到会被误报。
    "ms_scan": (time(16, 25), time(19, 5, 59)),
    "mt_scan": (time(17, 25), time(19, 5, 59)),
    "mt_validate": (time(17, 45), time(18, 15)),
    "mt_review": (time(18, 35), time(19, 5)),
    "mt_core": (time(18, 45), time(19, 15)),
    # 中短线池批 (SPEC 20260909 §7.3): 日度 19:15 深度复核 (初筛池→观察池) /
    # 周五 18:55 趋势、19:35 验证, run_batch 通用尾写心跳 —— 断档零告警与
    # 2026-08-20 首跑事故同型, 随 mt 五批一并补登
    "ms_trend": (time(18, 55), time(19, 25)),
    "ms_review": (time(19, 15), time(19, 45)),
    "ms_validate": (time(19, 35), time(20, 5)),
}
_MAX_AGE_HOURS = 3.0
# live 盘中每分钟跑 (超 12 分钟即停滞); auction/d1/horizon_pools/high_pool
# 日更一次 (age 不判, 靠 date 校验); universe 日更同款; cohort/分层验证
# 周更一次 (周五 date 校验, 非周五跳过)
_AGE_OVERRIDES = {
    "live": 0.2,
    "theme_radar": 0.2,
    "mc_watchdog": 0.2,
    # 政务官网巡检独立批 (2026-09-12): 30 分钟节拍, 超 1h 即停滞
    "gov_watch": 1.0,
    # 盘中温度计战术层 (SPEC 20260907): 每 5 分钟快照, 超 12 分钟即停滞
    "thermo_intra": 0.2,
    # 盘前/盘后日更批同款 24h 豁免 (2026-08-27 随 l3_alert 接入一并收口):
    # 此前用默认 3h —— 盘中批 09:10 起跑, 中午即「停滞」误报, 每晚告警
    # 刷屏 (22:56 实测 preopen 停滞 15.4h 等)。日更语义靠 date 校验判
    # 「当日未运行」, age 不判 (与 auction/d1 同款先例)。
    "preopen": 24.0,
    "gate0910": 24.0,
    "preauction": 24.0,
    "afterclose": 24.0,
    "reconcile": 24.0,
    # mc_launch 日更一次 (09:28 计划任务): age 不判, 靠 date 校验 (同 auction)
    "mc_launch": 24.0,
    "auction": 24.0,
    "d1": 24.0,
    "horizon_pools": 24.0,
    "high_pool": 24.0,
    # 集合竞价三级池 (SPEC 20260907 P2 接线): 日更 09:25, age 不判靠 date 校验
    "call_auction": 24.0,
    "universe": 24.0,
    "cohort": 24.0,
    "layer_validate": 24.0,
    "intensity": 24.0,
    "irm_full": 24.0,
    "pool_series": 24.0,
    "st_scan": 24.0,
    "st_review": 24.0,
    "st_core": 24.0,
    "preopen_pool_refresh": 24.0,
    "st_validate": 24.0,
    # 爱在冰川池三批 (SPEC 20260912 §7): 日更/周更语义与 st 家族同款 —— age
    # 不判靠 date 校验。若不豁免, 默认 3h 会把 bc_scan (16:35 跑完) 每晚
    # 19:35 后误报「心跳停滞」、bc_review (08:20) 午间即误报 (同 2026-08-27
    # 盘前/盘后日更批收口先例); bc_validate 周更, 非周五由 _FRIDAY_ONLY 跳过。
    "bc_scan": 24.0,
    "bc_validate": 24.0,
    "bc_review": 24.0,
    # 研究批主/晚双触发点共用同一心跳键, age 不判靠 date 校验（与 bc_scan 同款）。
    "bc_research": 24.0,
    # 打板初筛日更一次, age 不判靠 date 校验 (同 bc_scan 款)。
    "lu_scan": 24.0,
    "market_state": 24.0,
    # 盘后行情增量同步: 15:40 主 + 16:05 重试 → 24h age (靠 date 校验), 防双触发
    # 点把 age 判据误判为停滞
    "market_data_sync": 24.0,
    "thermometer": 24.0,
    "attribution_reconcile": 24.0,
    "weekly_validate": 24.0,
    "call_auction_p3a": 24.0,
    # G6: 账户家族日更批同款 date 校验 (age 不判)
    "paper_portfolio": 24.0,
    "paper_lt": 24.0,
    "mc_series": 24.0,
    "mc_report": 24.0,
    "ebb_rank_scan": 24.0,
    "ebb_quick_filter": 24.0,
    "ebb_compare": 24.0,
    # R12 补登同款日更批: age 不判, 靠 date 校验
    "d2": 24.0,
    "auction_rank": 24.0,
    "mc_chain": 24.0,
    # 2026-08-27 盲区收口: auction_full/d15/consistency/judge_weekly/
    # midpool_review 同款日更 (age 不判, 靠 date 校验); sentinel 每 5 分钟
    # 全天心跳 → 12 分钟停滞即告警 (与 live/mc_watchdog 同款短龄)
    "auction_full": 24.0,
    "d15": 24.0,
    "consistency": 24.0,
    "judge_weekly": 24.0,
    "midpool_review": 24.0,
    "sentinel": 0.2,
    # xtquant 真连三班 (R10): 日更语义, age 不判靠 date 校验 (同款先例)
    "xt_login": 24.0,
    "xt_session": 24.0,
    "xt_eod": 24.0,
    # 长线池五批: 周/月/季更语义, age 不判靠 date 校验 (同 cohort 周批先例)
    "lt_scan": 24.0,
    "lt_review": 24.0,
    "lt_sector": 24.0,
    "lt_core": 24.0,
    # 长线池验证周批 (REQ-L-038): 周更语义, age 不判靠 date 校验 (同 lt_scan)
    "lt_validate": 24.0,
    # 长线池月度晋级批 (SPEC §8.1): 月更语义, age 不判靠 date 校验 (同 lt_review)
    "lt_promote": 24.0,
    "st_monthly_review": 24.0,  # 月更语义, age 不判靠 date 校验 (同 lt_promote)
    "bc_monthly_review": 24.0,
    "ms_monthly_review": 24.0,
    # 中线池五批 + 中短线池初筛: 日/周/月更语义, age 不判靠 date 校验
    # (同 cohort/lt 周月季批先例)
    "mt_catalyst": 24.0,
    "ms_scan": 24.0,
    "mt_scan": 24.0,
    "mt_validate": 24.0,
    "mt_review": 24.0,
    "mt_core": 24.0,
    # 中短线池周批: 周更语义, age 不判靠 date 校验 (同 cohort 周批先例)
    "ms_trend": 24.0,
    "ms_review": 24.0,
    "ms_validate": 24.0,
}
# 仅周五检查的周批 (其他工作日跳过, 防周一~周四「当日未运行」误报)
_FRIDAY_ONLY = frozenset(
    {
        "cohort",
        "layer_validate",
        "weekly_validate",
        "consistency",
        "call_auction_p3a",
        # 长线池初筛周批 (SPEC 20260908 §7.3: 周五 17:05) / 验证周批
        # (长线 SPEC §10.1 REQ-L-038: 周五 17:35); 漏登则周一~周四误报
        # 「当日未运行」刷屏 (同 promotion_feed/census 实证)
        "lt_scan",
        "lt_validate",
        # promotion_feed (16:45) / census (16:50) 在注册脚本同属
        # _WEEKLY_BATCHES (/sc weekly /d FRI), 但 2026-08-30 补登监控时
        # 未同步入本集 —— 生产日志实证 (logs/intel_watchdog.log):
        # 2026-09-08 (周二) 起每 30 分钟误报「当日未运行 (心跳日期
        # 2026-09-05)」刷屏, 淹没真告警。2026-09-09 #4910 独立审计修复。
        "promotion_feed",
        "census",
        # 中线池初筛/验证周批 (SPEC 20260908 #4922, 周五 17:25/17:45 排程):
        # 漏登则周一~周四误报「当日未运行」刷屏 (同 promotion_feed/census 实证)
        "mt_scan",
        "mt_validate",
        # 中短线池周批 (SPEC 20260909 §7.3, 周五 18:55/19:35 排程; ms_review 改日度 19:15)
        "ms_trend",
        "ms_validate",
        # 短线池验证周批 (SPEC 20260909 v1.1 §14-6 裁决, 周五 17:55)
        "st_validate",
        # 爱在冰川池验证周批 (SPEC 20260912 §7, 周五 17:10 排程): 漏登则
        # 周一~周四误报「当日未运行」刷屏 (同 promotion_feed/census 实证)
        "bc_validate",
        # 三池月批交易日历锚定 (2026-12-12): 改每周五触发, 非锚定周五空跑但照写心跳
        "lt_review",
        "mt_review",
        "mt_core",
        "lt_promote",
        "ms_monthly_review",
        # st/bc 月评 (2026-12-20 J-11): 由每月 1 日迁到同一周五触发 + 月末锚定闸
        "st_monthly_review",
        "bc_monthly_review",
        # lt 季度批「三大一小」(2026-12-12 P1): 同样改周五触发 + 批内锚定闸
        "lt_sector",
        "lt_core",
    }
)
#: 输出截止接近午夜、当日最后一拍无法可靠覆盖的批：次日只复核前一日，且限时退出。
#: 一小时窗口保证任意 30 分钟相位至少有一拍；其他周批/月批不获得跨日豁免。
_NEXT_DAY_CHECK_UNTIL = {"bc_validate": time(1, 0)}
# 仅每月 1 日检查的月批 (schtasks /sc monthly /d 1; 其他日跳过防误报)
# st/bc 月评 2026-12-20 (J-11) 起改周五触发 (见 _FRIDAY_ONLY), 本集暂空、判据保留
_MONTHLY_ONLY: frozenset[str] = frozenset()
# 仅季首日 (1/4/7/10 月) 2 日检查的季批 (schtasks /sc monthly /m JAN,APR,JUL,OCT /d 2)
# lt_sector / lt_core 2026-12-12 起改周五触发 (见 _FRIDAY_ONLY), 本集暂空、判据保留
_QUARTERLY_ONLY: frozenset[str] = frozenset()
_QUARTERLY_MONTHS = (1, 4, 7, 10)
# 仅周日检查的周批 (judge_weekly 周日 20:00)
_SUNDAY_ONLY = frozenset({"judge_weekly"})

# 读池型 paper 批: 心跳带 pool_read_status (run_paper_portfolio 写方), 非法/过期/缺失须告警。
#: 只收长线户: paper_portfolio (high_pool 源) 的读池可用性另属高级池域, 未经该域评估不在此扩面。
_PAPER_POOL_BATCHES = frozenset({"paper_lt"})
# 7×24 基础设施批 (写方 schtasks 注册为 /sc minute 无星期限制, 天天写心跳):
# 周末照查 —— 哨兵/mc_watchdog 周末死亡若被跳过 = 互盯链失明两天
# (2026-08-27 审计观察项「watchdog 周末盲区」, 下轮基线 eca98a62e);
# live 随信息时段扩至每日 07:00-23:00 (SPEC §8.1) 一并入列 —— 周末
# 首跑死亡/心跳缺失同样照查 (2026-09-08 #4895 审计 P2)
# stack_watchdog 批已随审计 J-7 整簇删除而撤出 (2026-12-20)。
_ALWAYS_CHECK = frozenset({"sentinel", "mc_watchdog", "live", "theme_radar", "gov_watch"})

# 做「终态检查」(ok=false→批次失败 / degraded=true→批次降级) 的批次面。
# 2026-09-17 从 check() 内联条件提出为具名常量 —— 原先散在 if 里的
# `batch.startswith(("lt_", "mt_", "st_", "ms_", "bc_")) or batch in (...)` 无法被
# 别的模块引用, 而 task_health_sentinel 要给 run_batch 族的 rc=1 做「降级分档放行」,
# 放行的**前提**正是「该批的降级已被本表覆盖」⇒ 必须有可引用的单源 (否则只能复制
# 一份前缀判断 = 同语义双实现)。行为与提出前逐字等价。
#
# 前缀族的由来 (原文): 长中线批没有哨兵退出码兜底; 新心跳也须检查业务失败/降级终态
# (B01 审计 20260910 补 st_ 家族 / ms 第二轮审计 20260911 补 ms_ 家族 / bc 家族
# 20260912 补 / pool_series 2026-09-17 补 —— 它的 ok=false 此前两侧皆静默)。
# 2026-12-19 (S-01): 前缀由契约泳道清单 intel.pool_lanes 派生, 与原写死值逐字相同;
# 新增泳道只登记清单一处, 钉子见 tests/test_batch_registry_lane_coverage_20261219.py。
_TERMINAL_STATE_PREFIXES = run_batch_lane_prefixes()
_TERMINAL_STATE_BATCHES = frozenset(
    {
        # 不属任何前缀族但须判终态的批 (逐一有案由, 勿随意增删)
        "market_data_sync",  # 覆盖率不足 → degraded 须告警 (否则回到静默失败)
        "thermometer",  # 闸修好后由「假绿」变「诚实降级」, 不纳入即零告警
        "pool_series",  # 2026-09-16 事故载体 (心跳 ok=false 而 watchdog 日志 0 命中)
        # 2026-09-29 补 (P0 可见性漏批): universe / reconcile 同为 run_batch 入口
        # (心跳带 ok/degraded), 却不在本族 ⇒ 终态永不判、两条链同时静默。
        # universe (可投域快照, 工作日 16:10, run_batch.py:3860): 2026-09-24 三次
        #   「无法连接xtquant服务」空快照失败, 近 6 天 logs/intel_watchdog.log 里
        #   universe 出现 **0 次**; 后果 = universe_snapshots 缺 09-25 ⇒ 09-25
        #   lt_scan/ms_trend 拒跑、mt_scan 覆盖率 0% (下游断供无人可见)。
        # reconcile (盘后对账, 工作日 15:35, run_batch.py:4523): 2026-09-28 心跳
        #   ok=true/degraded=true「对账全跳过 (行情不可得): 跳过 186 条」而日志零命中
        #   —— 对账没做属**真降级** (与 market_state 的「业务读数型 degraded」不同,
        #   故不适用其排除条款, 也不会每轮刷屏: 文本级 2h 去重见 _notify_alerts)。
        # 检查日档位: 两批 TOML 均注册 MON-FRI ⇒ ``_check_day_ok`` 的默认工作日档
        #   即正确, 不得再入 _FRIDAY_ONLY/_MONTHLY_ONLY/_QUARTERLY_ONLY/_SUNDAY_ONLY
        #   (入错表会被静默跳过, 钉子见 tests/audit_regression/
        #   test_audit_20260929_sentinel_watchdog_visibility.py::test_new_batches_pass_day_gate)。
        "universe",
        "reconcile",
        # 2026-09-29 补 (P1-5 上游就绪闸的可见性闭环): intensity 是 task_health_sentinel
        # 自己点名的「同族但暂不放行」缺口样本 (task_health_sentinel.py _DEGRADED_COMPLETED_TASKS
        # 上方台账注释:「2026-09-17 的 rc=1 里 afterclose / intensity 属此列」)。同日题材强度
        # 批新增「当日 THS 板块行就绪」前置闸 (theme_intensity.run_intensity_batch fail-closed),
        # 不就绪时返回 ok=false/blocked=ths_board_rows_missing —— 该失败必须落在**终态面**上,
        # 否则与 2026-09-28「板块命中 0/100 而两侧皆静默」同型复发。
        #   噪音核对: 正常日 intensity ok=true/degraded=false ⇒ 不告警; 「THS 有行但整日无题材
        #   命中」(映射缺口) 仍 degraded=true ⇒ 告警, 属**真降级** (与 market_state 的
        #   「业务读数型 degraded」不同, 故不适用其排除条款)。
        #   检查日档位: TOML 注册 MON-FRI ⇒ ``_check_day_ok`` 默认工作日档即正确, **不得**
        #   入 _FRIDAY_ONLY/_MONTHLY_ONLY/_QUARTERLY_ONLY/_SUNDAY_ONLY。
        #   同步义务: 本项一经加入, task_health_sentinel 的 _DEGRADED_COMPLETED_TASKS 必须
        #   同步补 mynautilustrader_intel_intensity (双向对账钉子
        #   test_batch_output_sentinel_20260917.py::test_degraded_release_parity)。
        "intensity",
        # 题材雷达 (2026-12-09): 7×24 分钟级; 心跳顶层 ok/degraded 已写,
        # 全源失败/降级须进终态告警 (不依赖哨兵单侧)。
        "theme_radar",
        # 盘前池刷新 (PR-2, 2026-12-09): run_batch 入口写 ok/degraded 心跳, 失败/降级
        # （保留盘后旧有效池）必须落在终态面，否则退出码通道与心跳通道双失明。
        "preopen_pool_refresh",
    }
)


def in_terminal_state_scope(batch: str) -> bool:
    """该批次是否受「ok/degraded 终态检查」覆盖 (供 task_health_sentinel 判定
    run_batch 族 rc=1 能否按「降级完成」放行 —— 放行前提是不失明)。"""
    return batch.startswith(_TERMINAL_STATE_PREFIXES) or batch in _TERMINAL_STATE_BATCHES


# 已停用批 (用户在 schtasks 侧裁决停用): 不告警不停滞 —— 否则「心跳停滞 /
# 当日未运行」每轮刷屏淹没真告警。2026-09-11 实证: mc_watchdog (五户引擎自愈
# 守护) 应用户「停止每 5 分钟拉起弹窗」裁决停用, 残留告警每 5 分钟一条。
# 恢复注册时必须把该批移出本表 (与 register_intel_scheduled_tasks.py 同步)。
#
# 本表只留 schtasks 侧人工停用（清单仍 enabled）；清单 ``enabled=false`` 的批由
# ``_manifest_disabled_batches`` 在任何环境从清单推导（D-12 / R12，已由用户采纳），
# 不得在此重复登记第二来源。
_DISABLED_BATCHES = frozenset({"mc_watchdog"})

# 长期陈旧聚合（2026-11-19 复核审计 WO-05）：股票池链路批次永远逐条告警；
# 其余批次心跳陈旧超过阈值天数时合并成一条，避免退役/未注册批次刷屏淹没真告警。
_STALE_AGGREGATE_DAYS = 7
_POOL_CHAIN_BATCHES = frozenset(
    {
        "market_data_sync",
        "afterclose",
        "universe",
        "thermometer",
        "intensity",
        "st_scan",
        "bc_scan",
        "bc_research",
        "lu_scan",
        "ms_scan",
        "lt_scan",
        "mt_scan",
        "preopen",
        "st_core",
        "bc_review",
        "sentinel",
    }
)


#: 只写旁路心跳（``backfill_*`` / ``snapshot_*`` / 单源重置）的槽：不算该批主心跳的生产者。
_SIDE_HEARTBEAT_FLAGS = ("--backfill-source", "--snapshot-source", "--reset-source")


def _task_batch(task_name: str, spec: dict) -> str | None:
    """任务写哪一批的主心跳：``runtime.argv`` 的 ``--batch`` 优先，取不到退回任务名去前缀。

    主槽与补跑槽（``bc_research_retry`` / ``bc_research_late`` / ``bc_scan_retry`` 等）共用
    ``--batch``，写同一份心跳；只按任务名推导会把补跑槽当成另一批。带
    :data:`_SIDE_HEARTBEAT_FLAGS` 的回补 / 快照 / 重置槽写旁路心跳，返回 ``None``（不计生产者）。
    """
    from scripts.install_batch_guard_evidence import batch_from_argv

    runtime = spec.get("runtime")
    raw = runtime.get("argv") if isinstance(runtime, dict) else None
    argv = [str(item) for item in raw] if isinstance(raw, list) else []
    if any(item.split("=", 1)[0] in _SIDE_HEARTBEAT_FLAGS for item in argv):
        return None
    batch = batch_from_argv(argv)
    if batch:
        return batch
    return task_name.removeprefix("mynautilustrader_").removeprefix("intel_")


def _manifest_disabled_batches() -> frozenset[str]:
    """清单停用批（开发树与客户机同口径，心跳旧文件不当现行状态）。

    产出该批的**全部**任务都 ``enabled=false`` 才算停用批：主槽停用而补跑槽仍启用时，
    补跑槽照常写这份心跳，旧心跳必须照常告警。读不到清单返回空集（照常监视）。
    """
    try:
        cfg = tomllib.loads(
            (_ROOT / "configs" / "scheduled_tasks.toml").read_text(encoding="utf-8")
        )
    except (OSError, UnicodeError, tomllib.TOMLDecodeError):
        return frozenset()
    tasks = cfg.get("tasks")
    if not isinstance(tasks, dict):
        return frozenset()
    producers: dict[str, list[bool]] = {}
    for task_name, spec in tasks.items():
        if not isinstance(spec, dict) or not str(task_name).startswith("mynautilustrader_"):
            continue
        batch = _task_batch(str(task_name), spec)
        if batch is not None:
            producers.setdefault(batch, []).append(spec.get("enabled") is False)
    return frozenset(batch for batch, flags in producers.items() if all(flags))


def _check_day_ok(batch: str, now: datetime) -> bool:
    """该批次今天是否属于检查日 (7×24 批 / 工作日批 / 周五批 / 周日批 /
    月批 / 季批).

    月批与季批按 schtasks 的日历语义判定 (不看星期: /sc monthly /d 1 无论
    周几都在 1 日跑), 与注册脚本 _MONTHLY_BATCHES/_QUARTERLY_BATCHES 一致。
    """
    if batch in _ALWAYS_CHECK:
        return True
    if batch in _QUARTERLY_ONLY:
        return now.month in _QUARTERLY_MONTHS and now.day == 2
    if batch in _MONTHLY_ONLY:
        return now.day == 1
    if batch in _FRIDAY_ONLY:
        return now.weekday() == 4
    if batch in _SUNDAY_ONLY:
        return now.weekday() == 6
    return now.weekday() < 5


def _expected_run_day(batch: str, now: datetime) -> date | None:
    """返回本轮应核的业务日；仅登记的近午夜批可在次日短窗复核昨日。"""
    if _check_day_ok(batch, now):
        return now.date()
    next_day_end = _NEXT_DAY_CHECK_UNTIL.get(batch)
    if next_day_end is None or now.time() > next_day_end:
        return None
    previous_day = now.date() - timedelta(days=1)
    previous_noon = datetime.combine(previous_day, time(12, 0), now.tzinfo)
    return previous_day if _check_day_ok(batch, previous_noon) else None


def _in_producer_window(now: datetime) -> bool:
    """skip 心跳写方 (live/thermo_intra) 的实跑窗口 —— 复用 live_scan 权威
    in_trading_session (skip-vs-run 判定的同一权威源, 不建第三份窗口实现)."""
    from my_trader_pkg.intel.live_scan import in_trading_session

    return in_trading_session(now)


def _git_behind_count(repo_root: Path, timeout: int = 30) -> int | None:
    """主树落后 origin/master 提交数 (生产代码新鲜度, 2026-09-11 事故后立).

    fetch 失败/超时/无网络返回 None —— 上层按「无法判定不误报」处理。
    与 ``.git/hooks-managed/post-checkout`` 的 bash 版逻辑平行 (钩子=切换瞬间
    自引用无关; 本函数=周期兜底, 带真实 git 钉子).

    git 二进制经 ``scripts/git_bin.py`` 权威解析(系统安装位置排在 ``which``
    之前)—— PATH 首位若是 PortableGit 2.55.0, 裸 ``git fetch`` 写多级 ref
    **rc=0/stderr 全空/静默丢弃**, 会让「本地已有远端分支」判据假绿.
    权威: ``.trae/rules/local_cmd_env.md`` §11 + ``pitfall_ledger`` P-20260918-7.

    ★ 三轮审计 (2026-09-29) 的两条口径:

    ① fetch 的 stdout/stderr **必须** DEVNULL (P1, 见函数内注释): 管道形态下
       timeout 形同虚设, 勿改回 ``capture_output=True``.
    ② 但 stdout 走 DEVNULL **不等于**「rc 可以不看」(P3, A1-7): 旧实现丢弃
       ``CompletedProcess`` ⇒ **非超时的真失败**(认证失败/远端不存在/工作树被锁)
       与「成功但落后 0」都返回 0, 生产树跑陈旧代码而告警面**静默**。故现在
       保留返回码并判读, 失败一律 warning 留痕 (含 rc / 异常类名), 仍返回 None
       (上层「无法判定不误报」的既有约定零变化)。
       stderr 只用于**失败留痕**且走**临时文件**（20260929 24h 审计更正：此前
       e8d64a027 改回 PIPE 的「失败即立刻返回」论证只覆盖 rc≠0 快速失败路径 ——
       「fetch 挂死等超时」路径上 run() 收尾的 communicate() 仍会阻塞到孙进程
       关闭 stderr 管道写端，53 分钟停滞同型回归；临时文件无管道 ⇒ 超时 kill
       直接子进程后立即返回，失败时回读全文，留痕语义不变）。
    """
    sys.path.insert(0, str(_ROOT / "scripts"))
    from git_bin import resolve_git_bin

    git = resolve_git_bin()
    if not git:
        return None  # 解析不到二进制 ⇒ 与「网络不可判定」同口径, 不误报
    try:
        # 2026-09-29 P1 修复: fetch 的输出**无人消费** ⇒ 不得走管道.
        # Windows 上 ``subprocess.run(timeout=…)`` 超时只 kill 直接子进程; 而
        # git fetch 会派生孙进程 (git-remote-https 等) 并让它们继承
        # stdout/stderr 管道写端 ⇒ run() 收尾的 ``communicate()`` 会一直阻塞到
        # 孙进程退出, timeout 被绕过. 实机: 2026-09-29 PID 45840 在 fetch 的
        # communicate 里卡 53 分钟 (logs/intel_watchdog.log 06:34:18 → 08:01:41
        # 无任何条目, 07:04/07:34 两轮整轮丢失 —— 探停滞机制自身失明).
        # E3 定点复现: 同形状 (子进程派生继承管道的孙进程)
        # ``capture_output=True, timeout=3`` 实测 20.34s 才返回; 改 DEVNULL
        # 三件套 = 3.02s (超时生效). stdin=DEVNULL 一并断开: 后台任务不得因
        # 凭据/控制台交互永久阻塞.
        # stderr 例外保留取证但**不走管道**（20260929 24h 审计修复）：管道形态下
        # 「fetch 挂死 → 超时」路径的 communicate() 会阻塞到孙进程关闭写端（53
        # 分钟停滞同型）；临时文件无写端管道 ⇒ 超时 kill 直接子进程后立即返回。
        with tempfile.TemporaryFile() as err_sink:
            fetch = subprocess.run(
                [git, "-C", str(repo_root), "fetch", "origin", "master"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=err_sink,
                timeout=timeout,
            )
            fetch_rc = int(getattr(fetch, "returncode", 0) or 0)
            if fetch_rc != 0:
                # A1-7: 非超时真失败 (认证/远端缺失/工作树锁) 过去**完全静默** ⇒
                # 新鲜度判据悄悄退化成「无法判定」而无人知道生产树是否陈旧。
                err_sink.seek(0)
                raw = err_sink.read()
                text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
                logger.warning(
                    "git fetch 失败 (rc=%s), 本轮跳过主树新鲜度检查: %s",
                    fetch_rc,
                    " ".join(text.split())[:500],
                )
                return None
        out = subprocess.run(
            [git, "-C", str(repo_root), "rev-list", "--count", "HEAD..FETCH_HEAD"],
            capture_output=True,
            timeout=timeout,
            text=True,
            errors="replace",
        )
        return int(out.stdout.strip())
    except subprocess.TimeoutExpired:
        # 超时降级 (既有返回值约定不变): 返回 None ⇒ 上层「无法判定不误报」,
        # 即本轮跳过主树新鲜度检查; 只记 warning, 绝不抛异常拖死整轮 (本轮
        # 其余心跳/终态判据必须照跑完 —— 2026-09-29 卡死 53 分钟正是该形态).
        logger.warning("git 子进程超时 %ss, 本轮跳过主树新鲜度检查", timeout, exc_info=True)
        return None
    except (subprocess.SubprocessError, OSError, ValueError) as exc:
        # A1-7: 其余真失败过去既无留痕也无判读 (与「网络不可判定」同码) ——
        # 现在按「无法判定」返回, 但**必须**留痕到日志, 否则本判据的失效不可
        # 观测 (12h 后只剩「一直没告警」这一条无从证伪的结论).
        logger.warning(
            "git 新鲜度探测失败 (%s: %s), 本轮跳过主树新鲜度检查",
            type(exc).__name__,
            exc,
        )
        return None


def _main_tree_freshness_alerts() -> list[str]:
    """主树(=生产树, 本脚本从主树跑)落后 origin/master → 告警.

    2026-09-11 事故: 主树被并发会话切到落后 51 提交的本地 master, 实时链
    按陈旧代码静默跑回 TypeError 2.5 天. 周期兜底覆盖 reset --hard / 第三方
    工具等绕 post-checkout 钩子的路径; 切换瞬间由钩子拦截 (见 worktree_sync
    铁律 7).
    """
    main_root = _ROOT.parent  # my_trader 的父目录 = 规范根(主树)
    # 非生产主树调用 (测试/迁移) 无 intel 计划任务 bat → 跳过
    if not (_ROOT / "scripts" / "intel_tasks" / "intel_live.bat").exists():
        return []
    behind = _git_behind_count(main_root)
    if behind is None:
        # 网络/代理不可判定 ⇒ 不误报（返回值约定不变）。但必须留痕（A1-7）：本判据
        # 静默失效 = 「生产树是否陈旧」整条观测面不见，事后只有「一直没告警」这条
        # 无从证伪的结论；warning 与 `_git_behind_count` 内的具体原因（rc/异常类）
        # 一起构成可排查的现场。
        logger.warning("主树新鲜度不可判定 (git 探测返回 None), 本轮跳过该检查")
        return []
    if behind > 0:
        return [
            f"主树落后 origin/master {behind} 提交 (生产跑陈旧代码, "
            "收尾 git merge --ff-only origin/master 回稳态)"
        ]
    return []


def _scheduler_dispatch_evidence(heartbeat: dict) -> str:
    """SCH-12：dispatch_ok=false 的成因不止 unresolved —— 锁不可得、单轮异常、
    物理禁用与当日 missed 都要进告警正文，否则值守看到的是不相干内容。"""
    outcomes = heartbeat.get("outcomes")
    control = outcomes.get("__control__") if isinstance(outcomes, dict) else None
    parts: list[str] = []
    if control:
        parts.append(f"控制={control}")
    if heartbeat.get("round_error"):
        parts.append(f"单轮异常={heartbeat['round_error']}")
    disabled = heartbeat.get("physically_disabled")
    if disabled:
        parts.append(f"物理禁用={disabled}")
    if heartbeat.get("missed_today_n"):
        parts.append(
            f"当日missed={heartbeat['missed_today_n']} {heartbeat.get('missed_today_tasks') or []}"
        )
    if isinstance(outcomes, dict):
        bad = {
            name: value
            for name, value in outcomes.items()
            if name != "__control__"
            and isinstance(value, str)
            and value.startswith(("blocked:", "missed:", "unknown:", "failed:"))
        }
        if bad:
            parts.append(f"本拍异常结果={bad}")
    if heartbeat.get("unresolved"):
        parts.append(f"未解决={heartbeat['unresolved']}")
    if heartbeat.get("windows_requests"):
        parts.append(f"Windows请求待核={heartbeat['windows_requests']}")
    return (": " + "; ".join(parts))[:1500] if parts else ""


def _scheduler_health_alerts(now: datetime) -> list[str]:
    """注册后反盯北京时间派发进程，防止动作任务整体停跑却无人发现。"""
    from scripts.register_common import log_root

    state = log_root(_ROOT)
    receipt_path = state / "project_scheduler_registration.json"
    if not receipt_path.exists():
        return []  # 开发树未注册调度进程，不制造生产告警。
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        heartbeat = json.loads((state / "data/project_scheduler.json").read_text(encoding="utf-8"))
        ts = _project_as_cn(datetime.fromisoformat(heartbeat["ts"]))
        age = (now - ts).total_seconds()
        if age > 120 or age < -60:
            return ["project_scheduler 心跳停滞或时钟异常 (北京时间派发链失明)"]
        if any(heartbeat[key] != receipt[key] for key in ("registration_id", "manifest_sha256")):
            return ["project_scheduler 心跳身份与注册收据不符"]
        if heartbeat["ok"] is not True:
            return [
                "project_scheduler 控制进程异常 (ok=false)"
                + _scheduler_dispatch_evidence(heartbeat)
            ]
        if heartbeat.get("dispatch_ok") is False:
            evidence = _scheduler_dispatch_evidence(heartbeat) or ": 心跳未给出成因字段"
            return ["project_scheduler 派发不健康 (dispatch_ok=false)" + evidence]
    except (OSError, ValueError, TypeError, KeyError):
        return ["project_scheduler 心跳缺失或损坏 (北京时间派发链失明)"]
    return []


def _stale_days(hb_date_raw: object, today: date) -> int | None:
    """心跳日期距今天数；无法解析返回 None（调用方保留逐条告警，不吞异常值）。"""
    text = str(hb_date_raw).replace("-", "")
    try:
        hb_day = datetime.strptime(text, "%Y%m%d").date()
    except ValueError:
        return None
    return (today - hb_day).days


def _market_input_pack_infra_alert(batch: str, data: dict) -> str:
    """行情包基础设施错误单独成条，不混入「批次降级」措辞（2026-11-23）.

    发布侧把 OSError 家族（I/O/权限/磁盘/Windows MAX_PATH）与业务拒绝分流后，
    批心跳新增 market_input_pack_infra_error / market_input_pack_error。旧通道
    只有 ok=false/degraded=true，同一句话既可能是输入缺失，也可能是路径过长
    （2026-11-23 一轮 6 簇把 MAX_PATH 读成夹具污染的代价）。
    """
    detail = data.get("market_input_pack_error")
    fields: list[str] = []
    if isinstance(detail, dict):
        errno_name = detail.get("errno_name") or detail.get("errno")
        if errno_name is not None:
            fields.append(f"errno={errno_name}")
        if detail.get("operation"):
            fields.append(f"operation={detail['operation']}")
        if detail.get("path_len") is not None:
            fields.append(f"path_len={detail['path_len']}")
        if detail.get("exception"):
            fields.append(f"exception={detail['exception']}")
        hint = detail.get("hint")
        if hint:
            fields.append(str(hint))
        elif detail.get("message"):
            fields.append(str(detail["message"])[:160])
    elif isinstance(detail, str) and detail.strip():
        fields.append(detail.strip()[:160])
    suffix = " / ".join(fields) if fields else "证据缺失，见发布收据 infra_error"
    return (
        f"{batch} 行情包基础设施错误 "
        f"(ok={data.get('ok')}, degraded={data.get('degraded')}, {suffix})"
    )


def _theme_freshness_alert(batch: str, data: dict) -> str | None:
    """st_scan 题材截面陈旧/低覆盖的既有通道告警（ST-N06C，2026-11-30）.

    判据由消费侧 ``st.factors.theme_freshness`` 单源产出：``theme_degraded_reason``
    非空即整轮题材维陈旧/低覆盖/不可用。批心跳 ``ok/degraded`` 刻意不变（环境读数
    本身有效；置 degraded 会让 ``read_close_scan_artifact`` 拒读、st_review/st_core
    断链），故必须在本通道单独成条，否则「题材截面停在旧业务日、整轮 0% 可用覆盖」
    在告警面失明（本轮 11-20~11-27 实证）。
    """
    reason = data.get("theme_degraded_reason")
    if not isinstance(reason, str) or not reason.strip():
        return None
    return (
        f"{batch} 题材截面不可用/低覆盖 "
        f"(来源日={data.get('theme_source_date') or '无'}, "
        f"年龄={data.get('theme_trade_day_age')} 交易日, "
        f"覆盖={data.get('theme_coverage_pct')}%): {reason.strip()[:200]}"
    )


def _month_catchup_alerts(batch: str, items: object) -> list[str]:
    """宿主心跳 ``month_catchup`` → 告警行: 补跑失败/降级, 或因前序失败、台账坏、次数耗尽未补。"""
    if not isinstance(items, list):
        return []
    out: list[str] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        name, msg = item.get("batch"), str(item.get("message") or "")[:80]
        if item.get("ran") and item.get("status") != "ok":
            verdict = "降级" if item.get("status") == "degraded" else "失败"
            out.append(f"{batch} 随批月批补跑{verdict}: {name} (锚定 {item.get('anchor')}) {msg}")
        elif not item.get("ran") and item.get("ok") is False:
            out.append(f"{batch} 随批月批未补跑: {name} (锚定 {item.get('anchor')}) {msg}")
    return out


#: 有补跑宿主的锚定批。ms_monthly_review 2026-12-12 起随 ms_scan 补跑, st/bc_monthly_review
#: 2026-12-20 (J-11) 起随 st_scan / bc_scan 补跑; 任务停用 (清单 enabled=false) 时经
#: ``disabled_batches`` 跳过, 与补跑尊重同一开关。lt_core 走产物
#: 判据补跑 lt.core_catchup + lt_core_catchup 告警, 不进本表。
_CADENCE_OVERDUE_BATCHES = (
    "mt_review",
    "mt_core",
    "lt_sector",
    "lt_review",
    "lt_promote",
    "ms_monthly_review",
    "st_monthly_review",
    "bc_monthly_review",
)


def _mt_logic_review_alerts(items: object) -> list[str]:
    """mt 监管逻辑复核待人工 (独审 R2-3): 问询函 / 警示函类不退池, 只在此提示交人工判断。"""
    if not isinstance(items, list) or not items:
        return []
    parts = [
        f"{item.get('code')}「{str(item.get('title') or '')[:40]}」"
        for item in items
        if isinstance(item, dict)
    ]
    return [f"mt_catalyst 监管公告待人工逻辑复核 {len(parts)} 只: " + "; ".join(parts)]


def _ms_core_auto_exit_alerts(item: object, src: str = "ms_scan") -> list[str]:
    """ms 进严出宽 (#11960 F1): 自动出池失败与情绪闸逻辑复核待人工; 正常出池只进心跳不告警。"""
    if not isinstance(item, dict):
        return []
    out: list[str] = []
    if item.get("errors"):
        out.append(f"{src} 核心池自动出池失败: " + "; ".join(map(str, item["errors"]))[:160])
    if item.get("logic_review"):
        codes = ", ".join(map(str, item["logic_review"]))
        out.append(f"{src} 情绪闸命中核心池成员 (退潮非连板型 / 冰点全部), 待人工逻辑复核: {codes}")
    daily = item.get("daily_core")
    # 长假前降档 / 日历不可核 / 建议失败 (#11964)
    if isinstance(daily, dict) and daily.get("errors"):
        out.append(f"{src} 日度核心池维护失败: " + "; ".join(map(str, daily["errors"]))[:160])
    # 降档依附三快闸 (#11964 RB-3): 急停或扫描异常时当日不降档、不发建议, 次日守卫不补做
    if isinstance(daily, dict) and daily.get("skipped") == "kill_switch":
        out.append(f"{src} 三快闸急停: 当日长假前降档与连板日度建议未执行, 须人工核对")
    elif daily is None and item.get("degraded"):
        note = str(item.get("note") or "")
        out.append(f"{src} 三快闸扫描异常: 当日出池、长假前降档与连板建议未执行 ({note})")
    sug = daily.get("suggestion") if isinstance(daily, dict) else None
    if isinstance(sug, dict) and sug.get("replaced_sha256"):  # 同日重跑替代建议 (#11964 R3-1)
        out.append(
            f"{src} 连板日度建议已被新版本替代 (旧 sha256 {sug['replaced_sha256']}), "
            f"请按新 sha256 {sug.get('sha256')} 签名 (截止 {sug.get('sign_deadline')}, {sug.get('path')})"
        )
    return out


def _lhb_recheck_core_alerts(now: datetime) -> list[str]:
    """ms_lhb_recheck 同日重跑 ms_scan 的核心池维护 (#11964 R3-1): 建议被替代与批尾失败。

    重跑结果只写 lhb_recheck 自己的心跳 (ms_scan 心跳不更新), 本项读其当日心跳透传的
    ``ms_core_auto_exit``; 非当日心跳不判 (上一晚的结论已报过)。
    """
    try:
        data = json.loads((_hb_dir() / "ms_lhb_recheck.json").read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return []
    if not isinstance(data, dict) or data.get("business_day") != now.date().isoformat():
        return []
    return _ms_core_auto_exit_alerts(data.get("ms_core_auto_exit"), "ms_lhb_recheck 重跑")


def _catchup_hosts() -> tuple[str, ...]:
    """补跑宿主日批: 唯一权威 ``pool_cadence.CATCHUP_HOST_BATCHES`` (心跳透传同表)。"""
    from my_trader_pkg.intel.pool_cadence import CATCHUP_HOST_BATCHES

    return CATCHUP_HOST_BATCHES


def _month_cadence_alerts(now: datetime, disabled: set[str] | frozenset[str]) -> list[str]:
    """月批超期 (独审 B1): 锚定日后已过 N 个交易日, 台账仍无该月执行记录。

    补跑宿主自身没跑 (心跳缺失) 或补跑一直没轮到时, month_catchup 告警看不见, 由本项兜底。
    台账目录不存在 = 该数据目录从未跑过锚定月批 (开发树/新装机), 不判 —— 宿主批心跳缺失
    告警已覆盖「从未运行」; 任一月批跑过一次 (成功或失败都记台账) 后即纳入判定。
    """
    from types import SimpleNamespace

    from my_trader_pkg.intel.pool_cadence import ledger_path, overdue_state

    cfg = SimpleNamespace(data_dir=_hb_dir().parent)
    if not ledger_path(cfg, "mt_core").parent.is_dir():
        return []
    out: list[str] = []
    for batch in _CADENCE_OVERDUE_BATCHES:
        if batch in disabled:
            continue
        state = overdue_state(cfg, batch, now.date())
        if state is None:
            continue
        detail = (
            f"台账不可读 {state['error'][:60]}"
            if state.get("error")
            else f"失败 {state.get('attempts', 0)} 次"
        )
        out.append(f"{batch} {state['month']} 月批超期未执行 (锚定 {state['anchor']}, {detail})")
    return out


def check(now: datetime) -> tuple[int, list[str]]:
    now = _project_as_cn(now)
    alerts: list[str] = _main_tree_freshness_alerts() + _scheduler_health_alerts(now)
    disabled_batches = _DISABLED_BATCHES | _manifest_disabled_batches()
    alerts += _month_cadence_alerts(now, disabled_batches)
    stale: list[str] = []
    for batch, (_start, grace) in _BATCHES.items():
        if batch in disabled_batches:
            continue  # 已停用批 (用户裁决): 不告警不停滞, 见常量注释
        expected_day = _expected_run_day(batch, now)
        if expected_day is None:
            continue
        grace_reached = now >= datetime.combine(expected_day, grace, now.tzinfo)
        hb = _hb_dir() / f"{batch}.json"
        if not hb.exists():
            # 已过期望运行日起跑宽限点仍无心跳 → 告警 (首日注册后跑一次即产生)
            if grace_reached:
                alerts.append(f"{batch} 心跳缺失 (已过 {grace:%H:%M})")
            continue
        try:
            # 写方可能带 BOM: PS5.1 Set-Content -Encoding utf8 必带 (2026-08-28
            # midpool_review 实证「心跳文件损坏」刷屏 12h+, 真失败被掩盖);
            # utf-8-sig 对无 BOM 文件等价, 有 BOM 剥离
            data = json.loads(hb.read_text(encoding="utf-8-sig"))
            # 项目裸时间按北京解释；显式偏移保留真实时刻，不能借宿主时区补齐。
            ts = _project_as_cn(datetime.fromisoformat(data["ts"]))
        # TypeError: ts=null 等非字符串时 fromisoformat 抛 TypeError —— 未捕获会
        # 让 watcher 整体崩溃退出码 1 且无日志 (2026-08-31 探停滞链失明实证候选根因)
        except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
            alerts.append(f"{batch} 心跳文件损坏")
            continue
        # bc 业务键先解析一次：次日复核时它代表启动/期望业务日，而 run_batch
        # 的 date/ts 是实际完成日。跨午夜完成不能因 natural date 已到周六被误报；
        # 键缺失仍走下面的 date 闸，键不符由紧随其后的业务日闸处理。
        key_day = None
        if batch.startswith("bc_") and grace_reached:
            key_day = _alerting().batch_key_day(data)
        next_day_key_review = (
            batch in _NEXT_DAY_CHECK_UNTIL
            and now.date() != expected_day
            and key_day is not None
            and (data.get("trading_day") is not False or key_day == expected_day)
        )
        # 日更批 (auction) 校验心跳日期 = 今天, 否则按「当日未跑」告警
        # 写方日期口径不一 (ISO 2026-08-27 / 紧凑 20260827), 归一后比较。
        # date 先 str() 归一 (scripts 生产面审计 20260915): 写方偶发非字符串
        # (int 20260915 等) 时 .replace 会 AttributeError 炸整个 watcher ——
        # 与 2026-08-31 ts=null TypeError 同族, 单文件坏值不得拖死全批探停滞。
        if data.get("date") and grace_reached and not next_day_key_review:
            hb_date_raw = data["date"]
            if str(hb_date_raw).replace("-", "") != expected_day.isoformat().replace("-", ""):
                days = _stale_days(hb_date_raw, expected_day)
                if (
                    batch not in _POOL_CHAIN_BATCHES
                    and days is not None
                    and days > _STALE_AGGREGATE_DAYS
                ):
                    stale.append(batch)
                else:
                    alerts.append(f"{batch} 当日未运行 (心跳日期 {hb_date_raw})")
                continue
        # E-05（冰川池审计 2026-12-03）：心跳 date 是墙钟写入日，手工补跑昨日也会写成
        # 今天 ⇒ 上面的 date 判据与下面的 24h 放宽一起把「当日槽位没跑」盖住。bc 批改按
        # batch_key 的业务日段判定；业务日不符即报，不再进入 age 判据（24h 放宽只给业务日
        # 已匹配的心跳）。心跳 date 的语义不变；非交易日自退心跳不在此判。
        # 当日先正常跑完、之后又人工补跑前一日时，心跳被补跑覆盖但当日已有产物 ⇒
        # 先查当日产物（batch_outputs.toml 登记落点），有证据不报，避免误报。
        if key_day is not None and data.get("trading_day") is not False:
            if key_day != expected_day:
                evidence = _alerting().today_output_evidence(
                    batch, expected_day, _hb_dir().parent, _ROOT
                )
                if evidence:
                    logger.info(
                        "%s 心跳为 %s 的补跑, 当日产物 %s 已在, 不报未运行",
                        batch,
                        key_day,
                        evidence,
                    )
                else:
                    alerts.append(
                        f"{batch} 当日未运行 (当日槽位未运行；最近一次心跳是 {key_day.isoformat()} 的补跑)"
                    )
                continue
        # E-12：扫描批上游期望同业务日却记录为他日 —— 产物可能建立在陈旧输入上。
        if batch.endswith("_scan") and grace_reached:
            lagging = _alerting().upstream_day_mismatch(data)
            if lagging:
                alerts.append(f"{batch} 上游业务日不匹配 (期望同业务日: {lagging})")
        if batch == "market_state" and data.get("mode") == "running":
            try:
                deadline = datetime.fromisoformat(data["execution_deadline"])
                if deadline.utcoffset() is None or not data.get("project_invocation_id"):
                    raise ValueError("缺时区或原调用身份")
            except (KeyError, TypeError, ValueError):
                alerts.append("market_state 进行中心跳缺原槽身份或执行截止")
                continue
            age_s = (now - ts).total_seconds()
            if now > deadline:
                alerts.append("market_state 原调用超过执行预算，未写完成心跳")
            elif not -60 <= age_s <= 600:
                alerts.append("market_state 分层补发进行中心跳停滞或时钟异常")
            continue
        # 24h 审计 20260908 午间轮: skip 心跳只表「窗口外自退留痕」—— 交易时段
        # 内已过 grace 仍为 skip = 当日从未真实运行 (真跑崩溃时心跳被窗口外
        # skip 留痕刷新, 「当日未运行」与 age 两判据同时失明, 检测被推迟到
        # 收盘后)。写方实跑窗口判定复用 live_scan 权威 in_trading_session
        # (skip-vs-run 判定的同一权威源, 禁第三份实现)。
        if data.get("mode") == "skip" and grace_reached and _in_producer_window(now):
            alerts.append(f"{batch} 当日未真实运行 (心跳 mode=skip, 仅窗口外自退留痕)")
            continue
        # 业务日「应跑却跳过」的第二类 skip 心跳（2026-11-13 行情同步空跑事故）：
        # 上一条窗口判据只覆盖 live/thermo_intra（写方窗口 = 交易时段）；盘后行情
        # 同步的写方窗口是 15:40~17:00，不适用。run_batch 公共尾把批内自闸的
        # mode/skip_reason/trading_day 透传进心跳：
        #   - trading_day=False = 非交易日**正确自退**（周中法定节假日照触发脚本），
        #     不告警 —— 否则每个假日一条，淹没真告警；
        #   - trading_day=True 且 business_day 就是今天，却 mode=skip = 交易日数据面
        #     没同步（空跑），必须告警；
        #   - trading_day 缺失（老心跳/未 opt-in 写方）不进本支，既有告警面不变；
        #     ``business_day`` 缺失按「无法判定」保守告警（观测面不许静默丢），
        #     指向别的业务日则不进本支 —— 手工 ``--date`` 重跑历史/未来日会把
        #     当日健康心跳改写成 mode=skip，那不是「今天没同步」，不得报成空跑。
        # 只认同时带 skip_reason 的心跳（写方显式 opt-in），live/thermo 的
        # mode=skip 无该字段 ⇒ 语义与上一条分支完全不受影响。
        _skip_reason = data.get("skip_reason")
        _business_day = data.get("business_day")
        _business_day_is_expected = _business_day is None or str(_business_day).replace(
            "-", ""
        ) == expected_day.isoformat().replace("-", "")
        if (
            _skip_reason is not None
            and data.get("mode") == "skip"
            and grace_reached
            and data.get("trading_day") is True
            and _business_day_is_expected
        ):
            alerts.append(
                f"{batch} 当日未真实运行 (心跳 mode=skip, 交易日应跑却跳过: {_skip_reason})"
            )
            continue
        # 行情包降级发布（2026-11-16 P1-1）：PASS+degraded 的包已按 rc=0 发布可执行
        # 泳道，批心跳 degraded 保持 false（不再整批判失败/触发重跑）⇒ 若只靠下面的
        # 终态判据，缩水会在 watchdog 侧彻底失明。本判据只陈述「哪些泳道可执行/不可
        # 执行」，不改既有 ok=false / degraded=true 终态判据。
        if data.get("market_input_pack_degraded") is True and grace_reached:
            _executable = data.get("executable_set")
            _degraded_batches = data.get("degraded_batches")
            _executable_text = (
                ",".join(str(item) for item in _executable)
                if isinstance(_executable, (list, tuple, set, frozenset))
                else "-"
            )
            _degraded_text = (
                ",".join(str(item) for item in _degraded_batches)
                if isinstance(_degraded_batches, (list, tuple, set, frozenset))
                else "-"
            )
            alerts.append(
                f"{batch} 行情包降级发布 (可执行 {_executable_text or '-'}"
                f" / 不可执行 {_degraded_text or '-'})"
            )
        # 财务补件未生效（2026-11-24 UP-03）：批心跳 ok/degraded 不变，只靠本键可见；
        # NOT_REQUESTED（无本调用授权/首版复用）不是故障，不告警。
        _financial_status = data.get("financial_supplement_status")
        if (
            isinstance(_financial_status, str)
            and _financial_status not in {"PASS", "NOT_REQUESTED"}
            and grace_reached
        ):
            alerts.append(f"{batch} 财务补件未生效 (status={_financial_status})")
        # 长中线批没有哨兵退出码兜底；新心跳也须检查业务失败/降级终态。
        # B01 审计 20260910 补 st_ 家族: 哨兵 _TIER_A 仅含 st_scan, st_review/
        # st_core/st_validate 心跳终态两侧皆无覆盖; 且 st_ 家族降级终态因该
        # startswith gating 在 watchdog 日志零告警 (2026-09-10 实跑 1592 行实证,
        # 当日 st_scan degraded=true 却无任何告警条目) —— 与 lt/mt 并列纳入。
        # ms 第二轮审计 20260911 补 ms_ 家族: ms 四批同因该 gating 终态零告警
        # (哨兵仅覆盖部分批次), 与 lt/mt/st 并列纳入。
        # market_data_sync (C-B01-1, 2026-09-11): 覆盖率不足 → degraded=true 须告警
        # (否则 1d 数据停更会退回"静默失败"), 不属任何前缀族, 显式并列。
        # thermometer (2026-09-12): 新鲜度闸由「末根 max 极值代理」换为「有效数据日
        # 众数 + 覆盖率比例」后, 陈旧日由「出假绿读数 (ok=true)」变成「诚实降级
        # (ok=false/degraded=true)」—— 若不纳入本族, 该降级在 watchdog 侧静默
        # (与 st/ms 家族 2026-09-10 零告警同型), 闸修好反而丢掉可见性。
        # bc 家族 (爱在冰川池 SPEC 20260912 §7): 池类批同款 —— 不纳入本族则
        # bc_scan/bc_validate/bc_review 的 ok=false/degraded=true 在 watchdog
        # 日志零告警 (st/ms 有「终态零告警」前车之鉴)。
        # 时间窗 (2026-09-14 补): 终态检查与同函数其余四类 (心跳缺失 / 当日未
        # 运行 / mode=skip / 心跳停滞) 一样须过 ``grace_reached`` —— 缺此闸
        # 时, **午夜那轮被哨兵误重跑失败的心跳** (date=当日、ok=false) 会让
        # st_scan/bc_scan 从 00:11 起每 30 分钟刷一条直到当晚跑成为止 (约 16h),
        # 把真告警淹掉。窗口前的终态数落不属于「该跑没跑」, 由哨兵退出码通道报。
        # pool_series (2026-09-17 补): 池序列重建批的 ok=false 此前在两侧皆静默 ——
        # 心跳 date 已正确 (= 当日) 故 date 判据通过, 而本白名单不含它 ⇒ 终态不判。
        # 2026-09-16 实证: 16:35 起跑超时失败 (ok=false) 写心跳, sentinel 靠退出码
        # 触发两次重跑仍超时, 产物库 MAX(trade_date) 停在 09-15, 而 watchdog 2186 行
        # 日志中 pool_series 出现 0 次 ⇒ 策略消费层断供两日无人可见。该批
        # BatchResult 只设 ok (run_batch.py:3404/3409), degraded 恒 False。
        _infra = data.get("market_input_pack_infra_error") is True
        if _infra and grace_reached:
            # 基础设施错误必须按 errno/操作/path_len 成条，而不是同一句
            # 「批次降级」；本行已含 ok/degraded 终态，不再重复报失败。
            alerts.append(_market_input_pack_infra_alert(batch, data))
        elif in_terminal_state_scope(batch) and grace_reached:
            # E-04：追加业务日与原因摘要；无可用字段时文案与旧版逐字相同。
            if data.get("ok") is False:
                alerts.append(f"{batch} 批次失败 (ok=false)" + _terminal_detail(batch, data))
            elif data.get("degraded") is True:
                alerts.append(f"{batch} 批次降级 (degraded=true)" + _terminal_detail(batch, data))
        elif batch == "market_state" and grace_reached and data.get("ok") is False:
            # market_state 不进降级族: 其 degraded 语义 = ``u_state != "clear"``
            # (market_state/run.py:101-105) —— 混沌态即为 true, 属业务读数而非健康度;
            # 纳入降级族会每 30 分钟刷一条把真告警淹掉 (与 _DISABLED_BATCHES 同因)。
            # 但 ok=false 是真失败, 单列只判 ok。
            alerts.append(f"{batch} 批次失败 (ok=false)")
        # 题材成员表自检异常 (2026-09-15): afterclose 的 member_guard 心跳桥 ——
        # 仓外批量重写/双形态行写回时在这里可见告警 (写侧守卫对仓外脚本不可达,
        # 检测器唯一可达面); 与终态检查同款 grace 窗口闸。
        if data.get("member_guard") and grace_reached:
            alerts.append(f"{batch} 题材成员表自检异常 (member_guard)")
        # ST-N06C 消费侧题材新鲜度（2026-11-30）：st_scan 的 ok/degraded 保持真实
        # 环境口径，整轮题材维陈旧/低覆盖由扁平字段进心跳，本通道单独成条。
        if batch == "st_scan" and grace_reached:
            _theme_alert = _theme_freshness_alert(batch, data)
            if _theme_alert:
                alerts.append(_theme_alert)
        # status 型心跳异常终态 (2026-09-17 补): xtquant 真连三班 (xt_login /
        # xt_session / xt_eod) 写 ``status`` 而非 ``ok``, 此前本函数无任何 status
        # 判定 ⇒ ``status=TIMEOUT`` 全链静默 (2026-09-16 10:05 实测: 哨兵只读
        # schtasks 退出码, watchdog 只校验心跳存在与 date, 双链零告警)。
        # 只报异常终态值; PASS / running / skipped / SKIP-* 属正常留痕, 不报。
        # CRASH (2026-09-30 补, 独立审计 F1): 真连门禁新增 ``CRASH`` 终态
        # (子进程异常终止 rc∉{0..5} 且无 junit —— 留痕定时器可打崩子进程)。
        # 缺它则**新修的可见性反被从本通道移走** (旧实现该场景记 FAIL, 本通道会报),
        # 与「让它可见而非伪装成普通失败」的初衷相反。
        # paper 读池不可用 (AUD-20261211-lt-pool-audit L2-03): runner 读池失败按设计写
        # status=skipped + rc 0 (不下单), 但「池快照非法/过期/缺失」不是正常空池,
        # 不报则长线 paper 户可无限期空转。VALID_EMPTY (合法空池) 不报。
        if batch in _PAPER_POOL_BATCHES and grace_reached:
            _read = str(data.get("pool_read_status") or "").strip().upper()
            # 只放行两种合法态 (与 PoolReadResult.usable 同口径); 缺字段 = 非交易日自退, 不判
            if _read and _read not in ("VALID_NONEMPTY", "VALID_EMPTY"):
                alerts.append(
                    f"{batch} 读池不可用 (pool_read_status={_read}"
                    f"{', ' + str(data.get('pool_read_note'))[:80] if data.get('pool_read_note') else ''})"
                )
        # lt_core 季度补跑失败 (独审 IA-03): 补跑写在 lt_scan 心跳里, lt_scan 自身仍 ok,
        # 上季度结论又在 135 天读池有效期内 ⇒ 不单独告警就会每周静默失败。
        # 同其余终态判据过 grace_reached (独审 IA3-03): 宽限前的旧心跳是上一轮的, 不重报。
        _catchup = data.get("lt_core_catchup") if batch == "lt_scan" else None
        if (
            isinstance(_catchup, dict)
            and _catchup.get("ran")
            and not _catchup.get("ok")
            and grace_reached
        ):
            alerts.append(
                f"lt_scan 随批 lt_core 季度补跑未成功 (锚点 {_catchup.get('anchor')}): "
                f"{str(_catchup.get('message') or '')[:80]}"
            )
        # 三池月批补跑 (独审 B1/F3, 2026-12-12): 补跑写在 mt_catalyst / lt_scan / ms_scan 心跳的
        # month_catchup, 宿主仍 ok ⇒ 同 lt_core_catchup 单独告警; 顺延锚定日没有计划槽,
        # 补跑是该月唯一执行路径。降级也报 (已执行但结论不全)。
        if batch in _catchup_hosts() and grace_reached:
            alerts.extend(_month_catchup_alerts(batch, data.get("month_catchup")))
        if batch == "mt_catalyst" and grace_reached:
            alerts.extend(_mt_logic_review_alerts(data.get("mt_logic_review")))
        if batch == "ms_scan" and grace_reached:
            alerts.extend(_ms_core_auto_exit_alerts(data.get("ms_core_auto_exit")))
        if isinstance(data.get("status"), str) and grace_reached:
            _status = data["status"].strip().upper()
            if _status in ("TIMEOUT", "FAIL", "FAILED", "ERROR", "CRASH"):
                alerts.append(f"{batch} 心跳异常终态 (status={data['status']})")
        age_h = (now - ts).total_seconds() / 3600.0
        max_age = _AGE_OVERRIDES.get(batch, _MAX_AGE_HOURS)
        if age_h > max_age and grace_reached:
            if batch not in _POOL_CHAIN_BATCHES and age_h > _STALE_AGGREGATE_DAYS * 24:
                stale.append(batch)
            else:
                alerts.append(f"{batch} 心跳停滞 {age_h:.1f}h (> {max_age}h)")
    alerts.extend(_lhb_recheck_core_alerts(now))
    if stale:
        alerts.append(
            f"长期未运行批次 {len(stale)} 个 (心跳陈旧 > {_STALE_AGGREGATE_DAYS} 天, "
            f"疑似未注册或已退役, 请核对登记): {','.join(sorted(stale))}"
        )
    return (1 if alerts else 0), alerts


def main(argv: list[str] | None = None) -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(levelname)s %(name)s %(message)s", datefmt=None
    )
    # 计划任务跑在 pythonw (stderr 被吞): 告警必须自落文件, 否则静默失效
    # (2026-08-20 首跑事故: watcher 告警了一早上无人可见)
    try:
        log_dir = runtime_log_dir(root=_ROOT)
        log_dir.mkdir(parents=True, exist_ok=True)
        _fh = logging.FileHandler(log_dir / "intel_watchdog.log", encoding="utf-8")
        _fh.setFormatter(BeijingFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(_fh)
    except OSError:
        logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
        pass
    now = _project_now_cn()
    rc, alerts = check(now)
    if alerts:
        for a in alerts:
            logger.error("[intel-watchdog] %s", a)
        _notify_alerts(alerts, now)
    else:
        logger.info("心跳正常 (全批在龄)")
    return rc


def _notify_alerts(alerts: list[str], now: datetime) -> None:
    """把心跳告警转发到 l3_alert 双轨 (2026-08-27 前退出码无人消费).

    去重态落 data/intel/watchdog_alert_state.json。聚合、限量、按送达判定记去重、
    限频退避与持续型去重见 ``intel_watchdog_alerting``（冰川池审计 E-02）。
    转发失败只打 stderr 不抛。
    """
    try:
        sys.path.insert(0, str(_ROOT / "scripts"))
        import intel_watchdog_alerting

        intel_watchdog_alerting.notify_alerts(
            alerts, now, _hb_dir().parent / "watchdog_alert_state.json"
        )
    except Exception:  # noqa: BLE001 —— 告警路径绝不抛
        print(f"[intel-watchdog] l3_alert 转发失败: {alerts}", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
