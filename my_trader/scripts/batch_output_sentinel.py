#!/usr/bin/env python3
"""批任务产出哨兵 —— 三源交叉巡检 (2026-09-17)。

它补的是哪一段盲区
------------------
现有的两层监控各自只看得见一半, 交集之外有一类**结构性失明**:

- ``task_health_sentinel``: 看得见 schtasks 层 (退出码 / 错过运行 / 当日未运行 / 挂死);
- ``intel_batch_watchdog``: 看得见批**自己写的**心跳 (存在性 / date / ok / degraded / age)。

两者都探不到: **批跑完了、退出码 0、心跳也写了, 但产物本身没更新**。
2026-09-16 ``pool_series`` 实证 —— 16:35 起跑超时失败, 心跳 ``ok=false`` 落盘,
哨兵按退出码触发两次自动重跑仍超时; 产物库
``data/intel_replay/pool_series.sqlite`` 的 ``MAX(trade_date)`` 停在 2026-09-15,
而当时 intel_batch_watchdog 的 2186 行日志里 ``pool_series`` 出现 0 次
(它尚未被纳入终态白名单) ⇒ **策略消费层断供两日, 无任何巡检者可见**。

三源判定
--------
1. **注册常量** —— ``configs/scheduled_tasks.toml`` (经 ``register_common.
   load_task_manifest`` 单源读取, 禁第二份排期实现) ⇒ 算出「该批最近一次应跑
   时刻」;
2. **调度器事实** —— schtasks ``LastTaskResult`` / ``LastRunTime`` / ``State``
   (复用 ``task_health_sentinel._fetch_tasks``, 同一份快照才有交叉印证价值);
3. **产出事实** —— ``configs/batch_outputs.toml`` 登记产物 glob 的最新 mtime。

五类红
------
- ``RC_FAIL``         最近一次运行非零退出, 且不在退出码语义放行表内。
                      语义唯一权威 = ``task_health_sentinel.exit_code_defect``,
                      本模块只消费不重实现;
- ``OUTPUT_MISSING``  已过应跑时刻 + 宽限, 产出一条都没命中;
- ``OUTPUT_STALE``    产出命中过, 但最新 mtime 早于「最近一次应跑时刻」;
- ``ARTIFACT_CORRUPT`` 产出命中且是**新的**, 但内容不可用 (0 字节 / JSON 解析失败 /
                      sqlite 损坏) —— 层 2-C 完整性兜底, 抓「写了个半截」;
- ``CONTENT_STALE``   库级**内容水位**低于期望交易日 —— 层 2-A, 抓「mtime 新但内容旧」。
- ``OUTPUT_ROOT_SUSPECT`` 根下无 ``data/intel`` 且全部登记 glob 零命中 —— 根指错时只出这
                      一条, 不逐批报假缺失 (E-01, 2026-12-03)。池投影合法降级不算损坏,
                      入 ``coverage.artifact_degraded`` 并带原因 (E-10)。

层 2-A: 库级内容水位
--------------------
mtime 判据（层 1）证不了内容新鲜。2026-09-16 ``pool_series`` 事故: 库
``pool_series.sqlite`` 的 mtime 当日新（两次自动重跑都写过文件），而
``MAX(trade_date)`` 停在 09-15 ⇒ ``OUTPUT_STALE`` 不命中, 策略消费层静默断供。

登记表可选 ``content`` 键给出一条**声明式**探针（禁给每批手写 SQL —— 那会变成
N 份平行实现, SPEC §4）:
``content = "sqlite:pool_series:max(trade_date)"``

期望值 = 「最近一次**已完成**运行应达到的交易日」, 由
``my_trader_pkg.market.trading_session`` 单源派生（``previous_trading_day`` +
``is_trading_day``）。**禁「今天减一天」** —— 周末/节假日会系统性算错。
「今天是交易日」这一闸也不可省: TOML 的 ``days`` 只表达星期, 不认节假日日历。

取不到水位（WAL / 权限 / 表名写错）**不报红**, 但记入
``coverage.content_unreadable`` 显形 —— 否则「没判」会被读成「判过且绿」。

时段窗 (窗口外不判产出)
----------------------
只在**运行窗口内**才判产出新鲜度。窗口外批合法自退 (非交易日 / 盘中窗口之外),
此时算「最近一次应跑时刻 = now - 2×interval」是错的 —— 2026-09-17 实测
``thermo_intra`` 最新快照 15:54, 凌晨 04:2x 被判「产出陈旧」**假红**。

窗口谓词**一律委托既有单源**, 本模块只做「名 → 谓词」路由, 不含任何时间常量
(``authority_sources`` 铁律: 禁同语义双实现):
``trading_session`` → ``intel_batch_watchdog._in_producer_window``;
``info_session`` → ``my_trader_pkg.intel.live_scan.in_info_session``;
``always`` (默认, 即本表加 ``window`` 键之前的旧行为) → 恒真。

出口与去重
----------
- **每次运行**把全量红项写 ``data/intel/batch_output_sentinel.json`` —— 这是
  「现存失败任务必须被完整列出」的载体, **不受告警去重影响**: 任务级哨兵的
  退出码告警是「每次失败运行只报一次 + 同任务 2h 限频」, 因此**存量失败项在
  通知流里只出现过一次, 之后再看不到**, 只能靠这份快照枚举。
- **只有状态指纹变化**的项 (新出现 / 明细变化 / 消失) 才经 ``l3_alert.notify``
  送告警链 (复用现有 notifier, 不新建平行告警栈); 持续红不刷屏。

宿主与调度
----------
**不新建计划任务**: 由 ``task_health_sentinel.main()`` 在同一 5 分钟节拍内调用
(``run_once``), 并保留 ``--check`` 独立 CLI 供人工/CI 单跑。理由: 新建任务要过
「门禁计数不变量 / CI-02 登记 / TOML↔哨兵一致性钉子 / schtasks 重注册」四处
接线, 而产出巡检与任务巡检本来就该共用同一份 schtasks 快照。

**不写心跳**: 本哨兵不往 ``data/intel/heartbeat/`` 写自己 —— 心跳写了而
``intel_batch_watchdog._BATCHES`` 没登记 = 「写而不读」, 正是 AW-3 (2026-09-16)
记过的缺陷形态。本哨兵的存活由宿主哨兵的 ``sentinel.json`` 心跳覆盖。

已知边界 (诚实声明)
-------------------
- mtime 只证「文件被写过」, **不证内容新鲜**。层 2-C 补了「写了个半截」
  (0 字节 / JSON 坏 / sqlite 坏); 层 2-A **内容水位** (如 pool_series 的
  ``MAX(trade_date)``) 已由 #5740 落地 —— 声明式 ``content`` 探针键 + 交易日历
  权威期望水位 + ``CONTENT_STALE`` 判据 (见 ``load_content_probes`` 与
  ``docs/产出内容级新鲜度判据_SPEC_20260917.md`` §7);
  (G6 审计 S-1, 2026-10-01: 本段原文写于 #5736 首交付、声称 2-A「仍不做」,
  #5740 叠加落地后未同步更新, 与同文件实码矛盾 —— 现按实况改写。);
- 只登记了实测有明确单一产物的 27 条批 (见 configs/batch_outputs.toml);
  其余 56 条未登记产出 ⇒ 只做「注册常量 + LastResult」两源, 并在报告
  ``coverage.output_unregistered`` 里显形为**登记缺口清单**, 不假装已覆盖。
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import sys as _project_sys
from pathlib import Path as _ProjectPath

# 直接脚本入口先绑定当前发行树/作业区的唯一包根。
_project_app_root = str(_ProjectPath(__file__).resolve().parent.parent)
if _project_app_root not in _project_sys.path:
    _project_sys.path.insert(0, _project_app_root)
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn


_ROOT = Path(__file__).resolve().parents[1]
_OUTPUTS_TOML = _ROOT / "configs" / "batch_outputs.toml"

# 产出 glob 的解析基准根。默认 = 本文件所在树 (生产口径: 主树 = 实机批运行树,
# data/ 就在那里)。可覆盖的两个场合:
#   1. **隔离 worktree 内验证**: worktree 不含 data/ (不入库) ⇒ 若不指主树,
#      全部已登记批会整齐报「产出缺失」假红 —— 2026-09-17 本批验证时实测到该
#      形态 (31 条红里 20 条是这个假红);
#   2. 多实例部署 (与 intel_batch_watchdog._hb_dir 尊重 MT_INTEL_DATA_DIR 同因)。
# 回落顺序 (E-01, 2026-12-03): MT_BATCH_OUTPUT_ROOT → MT_TASK_STATE_ROOT → 本文件所在树。
# 安装态代码树在 resources/app 下, 批产物落 STATE 根; 旧缺省直取代码树, 12-03 实测
# 报告写进安装目录且 36 条红项全是「glob 零命中」假红。STATE 根解析复用
# runtime_paths.terminal_state_root (唯一权威, 拒只读锚点), 仅在显式设键时启用 ——
# 未设键的开发/门禁环境保持「本文件所在树」旧行为。
_OUTPUT_ROOT_ENV = "MT_BATCH_OUTPUT_ROOT"
# 根级红项 (OUTPUT_ROOT_SUSPECT) 的任务位: 不是任何计划任务, 恢复消警按此名发
_ROOT_SUSPECT_TASK = "<产出根>"


def outputs_root() -> Path:
    """产出 glob 的解析基准根 (报告与去重状态同源)。"""
    import os

    raw = os.environ.get(_OUTPUT_ROOT_ENV, "").strip()
    if raw:
        return Path(raw)
    sys.path.insert(0, str(_ROOT))
    from my_trader_pkg.common.runtime_paths import STATE_ROOT_ENV, terminal_state_root

    from my_trader_pkg.intel.config import is_release_tree

    # L2-06 裁决: 发行树无论是否显式绑定 STATE 根都不得回落安装树 (12-04 实证写进
    # ``<安装目录>/resources/app/data/intel`` 后随覆盖安装丢失)
    if os.environ.get(STATE_ROOT_ENV, "").strip():
        return terminal_state_root()
    if is_release_tree(_ROOT):
        # IA-02 裁决: 两变量都缺且缺省 STATE 无既有 intel 库 → 拒绝运行, 不另起一套状态
        from my_trader_pkg.intel.config import default_intel_data_dir

        default_intel_data_dir(_ROOT, warn=False)
        return terminal_state_root()
    return _ROOT


def report_file() -> Path:
    """全量存量清单落点 (跟随产出根 —— 多实例下与 data/ 同源)。"""
    return outputs_root() / "data" / "intel" / "batch_output_sentinel.json"


def state_file() -> Path:
    """告警去重状态落点 (跟随产出根)。"""
    return outputs_root() / "data" / "intel" / "batch_output_state.json"


# 应跑时刻之后允许多久再判产出缺失 (分钟)。批本身有运行时长 (pool_series 实测
# 1800s 预算 / irm_full 实测 3.7h), 到点即判会把正常长跑批误报成缺产出。
# 与 task_health_sentinel._NOT_RUN_GRACE_MIN 同口径起步, 长跑批按批覆盖。
_GRACE_MIN_DEFAULT = 60
_GRACE_MIN_BY_TASK = {
    "mynautilustrader_intel_pool_series": 90,  # 实测最坏 1800s 超时 + 落盘
}

# 分钟级任务 (type="minute") 的产出新鲜度: 允许落后 2 个节拍
_MINUTE_SLACK_TICKS = 2

# 层 2-C: 产物写入后至少静置多久才判完整性 (秒)。防「正在被非原子写」的瞬间
# 被读成半截 (batch_outputs.toml 登记的批多数用 atomic_write_json, 但登记表
# 不校验写法; 1 分钟静置 + 5 分钟巡检节拍 ⇒ 真损坏最多晚一轮可见, 换掉假红)。
_CORRUPT_MIN_AGE_SEC = 60

# 产物完整性判据按后缀路由 (声明式, 只认这两种; 其余后缀本层不判)。
_JSON_SUFFIXES = frozenset({".json"})
_SQLITE_SUFFIXES = frozenset({".sqlite", ".sqlite3", ".db"})

# 层 2-A: 库级内容水位探针。**声明式**表达式 (禁给每批手写 SQL —— SPEC §4: 那会变成
# N 份平行实现)。当前只认一个形态 (白名单; 非法表达式不猜、只记不判):
#     sqlite:<表>:max(<列>)     该列最大值即水位, 值须为 ISO 日期
# 表名/列名走正则收紧 (`[A-Za-z_][A-Za-z0-9_]*`), 拼接进 SQL 前已排除注入面。
_CONTENT_SQLITE_MAX_RE = re.compile(
    r"^sqlite:(?P<table>[A-Za-z_][A-Za-z0-9_]*):max\((?P<column>[A-Za-z_][A-Za-z0-9_]*)\)$"
)

# 时段窗 —— 窗口外批合法自退 (非交易日 / 盘中窗口之外), 判产出新鲜度即假红。
# 合法名白名单 (测试钉子据此拦截笔误; 运行期未知名按 always 走, 见
# in_producer_window 的 fail-open 说明)。
_WINDOW_ALWAYS = "always"
_WINDOW_TRADING = "trading_session"
_WINDOW_INFO = "info_session"
_WINDOW_NAMES = (_WINDOW_ALWAYS, _WINDOW_TRADING, _WINDOW_INFO)

# 星期名 → Python weekday (Mon=0 .. Sun=6)
_WEEKDAY = {"MON": 0, "TUE": 1, "WED": 2, "THU": 3, "FRI": 4, "SAT": 5, "SUN": 6}
_MONTH = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}


@dataclass(frozen=True)
class TaskSpec:
    """一条计划任务的排期常量 (来自 scheduled_tasks.toml, 不做任何补充)。"""

    name: str
    kind: str  # weekly / daily / monthly / quarterly / minute / once
    at: str = ""  # "HH:MM"
    weekdays: tuple[int, ...] = ()  # Python weekday, Mon=0
    month_day: int = 0
    months: tuple[int, ...] = ()
    interval_min: int = 0
    legal_done: str = ""  # 清单声明的最晚合法完成 "HH:MM:SS" (见 latest_legal_completion)


def latest_legal_completion(meta: dict[str, Any]) -> time | None:
    """清单任务当日最晚合法完成时刻 (宽限点下界; 与 ``project_schedule.slot_window`` 同口径)。

    声明了 ``business_cutoff`` / ``window_end`` ⇒ 取两者较早者 (启动已被截止减预算约束);
    否则有界补跑 ⇒ ``catchup_deadline + timeout_s + grace_s`` (跨日截到 23:59:59);
    其余没有声明的完成上界, 返回 ``None``。
    """
    runtime = meta.get("runtime")
    if not isinstance(runtime, dict):
        return None
    cutoffs = [runtime[key] for key in ("business_cutoff", "window_end") if runtime.get(key)]
    if cutoffs:
        return min(time.fromisoformat(str(value)) for value in cutoffs)
    if runtime.get("catchup") != "bounded" or not runtime.get("catchup_deadline"):
        return None
    start = datetime.combine(date.min, time.fromisoformat(str(runtime["catchup_deadline"])))
    budget = timedelta(seconds=float(runtime["timeout_s"]) + float(runtime.get("grace_s", 0)))
    done = start + budget
    return done.time() if done.date() == date.min else time(23, 59, 59)


def grace_minutes(spec: TaskSpec) -> int:
    """应跑时刻后多久才判产出: 固定起步与清单最晚合法完成取较晚者 (S-02)。"""
    base = _GRACE_MIN_BY_TASK.get(spec.name, _GRACE_MIN_DEFAULT)
    if not spec.legal_done or not spec.at:
        return base
    at = datetime.combine(date.min, time.fromisoformat(spec.at))
    done = datetime.combine(date.min, time.fromisoformat(spec.legal_done))
    window_s = (done - at).total_seconds()
    return max(base, int(-(-window_s // 60)))


@dataclass
class Finding:
    """一条红项 (三源之一判定出来的)。"""

    task: str
    kind: str  # RC_FAIL / OUTPUT_MISSING / OUTPUT_STALE
    detail: str
    evidence: dict[str, Any] = field(default_factory=dict)

    @property
    def fingerprint(self) -> str:
        return f"{self.task}|{self.kind}|{self.detail}"

    def to_json(self) -> dict[str, Any]:
        return {
            "task": self.task,
            "kind": self.kind,
            "detail": self.detail,
            "evidence": self.evidence,
        }


# ---------------------------------------------------------------------------
# 源 A: 注册常量 (scheduled_tasks.toml)
# ---------------------------------------------------------------------------


def _parse_weekdays(raw: Any) -> tuple[int, ...]:
    out: list[int] = []
    for token in str(raw or "").replace(" ", "").split(","):
        if token and token.upper() in _WEEKDAY:
            out.append(_WEEKDAY[token.upper()])
    return tuple(sorted(set(out)))


def _parse_months(raw: Any) -> tuple[int, ...]:
    out: list[int] = []
    for token in str(raw or "").replace(" ", "").split(","):
        if token and token.upper() in _MONTH:
            out.append(_MONTH[token.upper()])
    return tuple(sorted(set(out)))


def load_specs() -> dict[str, TaskSpec]:
    """读 scheduled_tasks.toml → {任务名: TaskSpec}。

    走 ``register_common.load_task_manifest`` (TOML 读取唯一权威), 不自己
    ``tomllib.load`` 一遍 —— 防出现第二份解析。
    """
    sys.path.insert(0, str(_ROOT / "scripts"))
    from register_common import load_task_manifest

    manifest = load_task_manifest()
    specs: dict[str, TaskSpec] = {}
    for name, meta in (manifest.get("tasks") or {}).items():
        if not isinstance(meta, dict):
            continue
        kind = str(meta.get("type") or "weekly")
        month_day = 0
        if kind in ("monthly", "quarterly"):
            try:
                month_day = int(str(meta.get("days") or "1").split(",")[0].strip())
            except ValueError:
                month_day = 1
        try:
            interval = int(meta.get("interval") or 0)
        except (TypeError, ValueError):
            interval = 0
        specs[name] = TaskSpec(
            name=name,
            kind=kind,
            at=str(meta.get("at") or ""),
            weekdays=() if kind in ("monthly", "quarterly") else _parse_weekdays(meta.get("days")),
            month_day=month_day,
            months=_parse_months(meta.get("months")),
            interval_min=interval,
            legal_done=f"{done:%H:%M:%S}" if (done := latest_legal_completion(meta)) else "",
        )
    return specs


def _at_hhmm(day: date, hhmm: str, tz: Any) -> datetime:
    h, m = (int(x) for x in hhmm.split(":"))
    return datetime(day.year, day.month, day.day, h, m, tzinfo=tz)


#: 计划任务名前缀 (锚定月批按批名映射回 ``pool_cadence.MONTH_ANCHOR_BATCHES``)。
_INTEL_TASK_PREFIX = "mynautilustrader_intel_"


def last_anchored_month_run(spec: TaskSpec, now: datetime) -> datetime | None:
    """三池锚定批 (每周五触发 + 批内锚定闸) 的最近一次应产出时刻 (独审 B2, 2026-12-12)。

    P1 起含 lt 三大一小 (lt_sector/lt_core) 与 mt 财报季锚, 取该批全部锚定口径的最近点。

    非锚定周五空跑不产出, 按「最近一个周五」判会每周报假 OUTPUT_STALE ⇒ 改走
    ``pool_cadence.latest_batch_anchor`` (唯一锚定算法, 不另写)。锚定日是周五 = 该日正点槽;
    顺延到非周五时没有正点槽, 由宿主日批补跑 (mt_catalyst 当日 / lt_scan 下一个周五),
    取「锚定日后首个周五」的正点时刻为最晚应产出 —— 只决定何时开始判, 不早报; 补跑早于
    该时刻落地的产物由 :func:`stale_floor` 按锚定日当天放行 (独审 R2-2)。
    非本类批返回 ``None``。
    """
    from my_trader_pkg.intel.pool_cadence import ANCHORED_BATCHES, latest_batch_anchor

    batch = spec.name.removeprefix(_INTEL_TASK_PREFIX)
    if batch not in ANCHORED_BATCHES or not spec.at:
        return None
    day = now.date()
    for _ in range(3):
        anchor, _label = latest_batch_anchor(batch, day)
        due_day = anchor + timedelta(days=(4 - anchor.weekday()) % 7)
        cand = _at_hhmm(due_day, spec.at, now.tzinfo)
        if cand <= now:
            return cand
        day = anchor - timedelta(days=1)
    return None


def stale_floor(spec: TaskSpec, expected: datetime) -> datetime:
    """陈旧判据的下界: 产物早于它才算陈旧。

    三池锚定批锚定日顺延到非周五时取锚定日当天 00:00 (宿主补跑可在「最晚应产出」之前
    落地, 按应跑时刻判会把它报成陈旧, 独审 R2-2); 锚定日即正点周五与其余批 = 应跑时刻。
    锚定日取该批全部口径 (含 mt 财报季锚、lt 三大一小) 的最近点, 与
    :func:`last_anchored_month_run` 同源 —— 只认月锚会让财报季漏跑被月锚旧产物放行
    (独审 #11960 RV-6)。
    """
    from my_trader_pkg.intel.pool_cadence import ANCHORED_BATCHES, latest_batch_anchor

    batch = spec.name.removeprefix(_INTEL_TASK_PREFIX)
    if batch not in ANCHORED_BATCHES:
        return expected
    anchor, _label = latest_batch_anchor(batch, expected.date())
    if anchor == expected.date():
        return expected
    return datetime.combine(anchor, datetime.min.time(), tzinfo=expected.tzinfo)


def last_expected_run(spec: TaskSpec, now: datetime) -> datetime | None:
    """「该批最近一次应跑时刻」(aware)。None = 无排期语义 (once / 缺常量)。

    月批与季批按 schtasks 的日历语义 (``/sc monthly /d 1`` 与
    ``/m JAN,APR,JUL,OCT /d 2``) 回溯候选日, 不看星期 —— 与 task_health_sentinel
    的「当日应跑」档位同源口径。周批 (含仅周五批) 一律回溯到**上一个应跑日**,
    因此不需要 _FRIDAY_ONLY / _MONTHLY_ONLY 那样的并行清单。
    """
    tz = now.tzinfo
    # 分钟级批无 ``at`` 字段 (TOML 只给 interval), 故三条判据的次序不可换:
    # once → minute → 其余需要 at 的档位。旧版把 ``not spec.at`` 放在 minute
    # 之前, 分钟级批全被判 None (2026-09-17 本钉子首跑即红抓到)。
    if spec.kind == "once":
        return None
    if spec.kind == "minute":
        if spec.interval_min <= 0:
            return None
        return now - timedelta(minutes=spec.interval_min * _MINUTE_SLACK_TICKS)
    if not spec.at:
        return None
    anchored = last_anchored_month_run(spec, now)
    if anchored is not None:
        return anchored
    if spec.kind in ("weekly", "daily"):
        days = spec.weekdays if spec.kind == "weekly" else tuple(range(5))
        if not days:
            days = tuple(range(5))
        for back in range(0, 15):
            day = now.date() - timedelta(days=back)
            if day.weekday() not in days:
                continue
            cand = _at_hhmm(day, spec.at, tz)
            if cand <= now:
                return cand
        return None
    # monthly / quarterly: 从当月往前找候选日
    months = spec.months if spec.kind == "quarterly" else tuple(range(1, 13))
    if not months:
        return None
    cursor = date(now.year, now.month, 1)
    for _ in range(0, 18):
        if cursor.month in months:
            # 名字不复用：上面 weekly/daily 分支的 cand 已定为 datetime，
            # 本分支需要「可空」语义（except 时要落回 None），故独立命名。
            cand_m: datetime | None = None
            try:
                cand_m = _at_hhmm(cursor.replace(day=spec.month_day or 1), spec.at, tz)
            except ValueError:
                cand_m = None
            if cand_m is not None and cand_m <= now:
                return cand_m
        cursor = (cursor - timedelta(days=1)).replace(day=1)
    return None


# ---------------------------------------------------------------------------
# 源 C: 产出登记表 (batch_outputs.toml)
# ---------------------------------------------------------------------------


def _load_outputs_raw(path: Path | None = None) -> dict[str, Any]:
    """读产出登记表原始 [tasks] 段 (单次解析, 供 glob 与 window 两个抽取器共用)。"""
    import tomllib

    src = path or _OUTPUTS_TOML
    with src.open("rb") as fh:
        return tomllib.load(fh)


def load_output_registry(path: Path | None = None) -> dict[str, list[str]]:
    """读产出登记表 → {任务名: [glob, ...]}。glob 为 my_trader/ 相对路径。"""
    out: dict[str, list[str]] = {}
    for name, meta in (_load_outputs_raw(path).get("tasks") or {}).items():
        if not isinstance(meta, dict):
            continue
        globs = meta.get("outputs") or []
        if isinstance(globs, str):
            globs = [globs]
        out[name] = [str(g) for g in globs if str(g).strip()]
    return out


def load_windows(path: Path | None = None) -> dict[str, str]:
    """读产出登记表的 ``window`` 键 → {任务名: 窗口名}。缺键 = ``always``。

    ``window`` 是**选填**项 —— 不写即旧行为 (恒判产出), 故本函数只返回显式声明
    过的任务, 未声明的不出现在结果里 (调用方 ``.get(name, "always")`` 取默认)。
    """
    out: dict[str, str] = {}
    for name, meta in (_load_outputs_raw(path).get("tasks") or {}).items():
        if not isinstance(meta, dict):
            continue
        raw = str(meta.get("window") or "").strip()
        if raw:
            out[name] = raw
    return out


def in_producer_window(name: str, now: datetime) -> bool:
    """当前是否处于该批的**实跑窗口内** (窗口外批合法自退, 不判产出新鲜度)。

    本函数只做「名 → 谓词」路由, **不含任何时间常量** —— 谓词一律委托既有
    单源实现 (见模块 docstring「时段窗」节), 禁第二份窗口实现。

    未知/非法窗口名 → 按 ``always`` 处理 (**fail-open**: 保持旧行为继续判产出)。
    取 fail-open 而非 fail-closed 的理由: 未知名是**登记笔误**而非「确实在窗口
    外」, 静默停止巡检会把真故障藏起来; 笔误由测试钉子 ``_WINDOW_NAMES`` 静态
    拦截, 运行期另在 ``coverage.window_unknown`` 显形。
    """
    if name == _WINDOW_TRADING:
        sys.path.insert(0, str(_ROOT / "scripts"))
        import intel_batch_watchdog as ibw

        return bool(ibw._in_producer_window(now))
    if name == _WINDOW_INFO:
        sys.path.insert(0, str(_ROOT))
        from my_trader_pkg.intel.live_scan import in_info_session

        return bool(in_info_session(now))
    return True


# ---------------------------------------------------------------------------
# 层 2-C: 产物完整性 (纯机械, 不含业务语义)
# ---------------------------------------------------------------------------


def _sqlite_integrity_problem(path: Path, size: int) -> str | None:
    """sqlite 产物的 O(1)/廉价二级判据: 头部截断 + ``PRAGMA quick_check``。"""
    import sqlite3

    try:
        with path.open("rb") as fh:
            head = fh.read(100)
    except OSError as e:
        return f"sqlite 头读取失败 ({e.__class__.__name__})"
    if not head.startswith(b"SQLite format 3\x00"):
        return "sqlite 头魔数非法"
    page_size = int.from_bytes(head[16:18], "big") or 65536
    page_count = int.from_bytes(head[28:32], "big")
    # 头部声明页数 × 页长 > 实际大小 ⇒ 半截页写入 (O(1) 截断判据, 不必读全库)
    if page_count and page_size * page_count > size:
        return f"sqlite 截断 (声明 {page_count}页×{page_size}B > 实际 {size}B)"
    conn = None
    try:
        # 优先只读打开 —— 巡检不得改动被巡检对象 (拿不到再退回可写连接:
        # WAL 库在部分环境下 ro 打开需要可写 -shm 目录, 那是工具面限制而非产物缺陷)
        try:
            conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error:
            conn = sqlite3.connect(path, timeout=5)
        row = conn.execute("PRAGMA quick_check").fetchone()
    except sqlite3.Error as e:
        return f"sqlite 打开/校验失败 ({e.__class__.__name__}: {e})"
    finally:
        if conn is not None:
            conn.close()
    verdict = str(row[0]) if row else "no-result"
    return None if verdict.lower() == "ok" else f"sqlite quick_check = {verdict}"


def artifact_integrity_problem(path: Path) -> str | None:
    """产物完整性判据 (层 2-C) —— 只判「写了个半截」, 不含业务语义。

    三类可机械检出形态 (2026-09-16 pool_series「超时被杀留半截」族的兜底):
      * 0 字节        —— 写开即崩 / 被超时预算 kill;
      * JSON 解析失败 —— 半截 JSON (mtime 新, 内容不可读, 消费方读到即炸);
      * sqlite 损坏   —— 头部截断 或 ``PRAGMA quick_check`` 非 ok。

    **不做**的 (边界, 见 docs/产出内容级新鲜度判据_SPEC_20260917.md §3):
    大小骤降 (需滚动基线), 业务水位 (层 2-A)。未登记后缀一律不判。

    返回问题描述; None = 未发现问题。
    """
    try:
        size = path.stat().st_size
    except OSError as e:
        return f"无法读取 ({e.__class__.__name__})"
    if size == 0:
        return "0 字节 (写开即崩)"
    suffix = path.suffix.lower()
    if suffix in _JSON_SUFFIXES:
        try:
            json.loads(path.read_text(encoding="utf-8-sig"))
        except (OSError, ValueError) as e:
            return f"JSON 解析失败 ({e.__class__.__name__})"
        return None
    if suffix in _SQLITE_SUFFIXES:
        return _sqlite_integrity_problem(path, size)
    return None


# ---------------------------------------------------------------------------
# 层 2-A: 库级内容水位 (与 mtime 判据独立)
# ---------------------------------------------------------------------------


def _calendar():
    """交易日历权威 —— ``my_trader_pkg.market.trading_session`` **单源**。

    禁「今天减一天」自算: 周末/节假日的期望水位必须由权威日历给出
    （SPEC §3 已把「交易日历须来自 trading_session」列为层 2-A 的已知前置）。
    """
    sys.path.insert(0, str(_ROOT))
    from my_trader_pkg.market import trading_session as ts

    return ts


def load_content_probes(path: Path | None = None) -> dict[str, str]:
    """读登记表 ``content`` 键 → {任务名: 探针表达式}。缺键 = 不做内容判据。"""
    out: dict[str, str] = {}
    for name, meta in (_load_outputs_raw(path).get("tasks") or {}).items():
        if not isinstance(meta, dict):
            continue
        raw = str(meta.get("content") or "").strip()
        if raw:
            out[name] = raw
    return out


def parse_content_probe(expr: str) -> tuple[str, str] | None:
    """解析 SQLite (表, 列) 或 (pool_projection, 泳道)；未知形态不猜。"""
    value = (expr or "").strip()
    if value in {f"pool_projection:{lane}" for lane in ("st", "ms", "bc", "lt", "mt")}:
        return "pool_projection", value.split(":", 1)[1]
    m = _CONTENT_SQLITE_MAX_RE.match(value)
    return (m.group("table"), m.group("column")) if m else None


def content_watermark(expr: str, artifact: Path) -> tuple[date | None, str]:
    """读库级水位。返回 (水位日期 或 None, 说明)。

    说明串同时用于 evidence 与排障——**取不到水位必须能说清为什么**
    （表不存在 / 全空 / 值非日期），否则「没判」会被误读成「判过且绿」。
    """
    import sqlite3

    parsed = parse_content_probe(expr)
    if parsed is None or parsed[0] == "pool_projection":
        return None, f"探针表达式非法: {expr!r}"
    table, column = parsed
    try:
        # 只读打开 (巡检不得改动被巡检对象); WAL 库在部分环境下 ro 需可写 -shm,
        # 那是工具面限制而非产物问题 ⇒ 退回普通连接, 不因此报红。
        try:
            conn = sqlite3.connect(f"file:{artifact.as_posix()}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error:
            conn = sqlite3.connect(artifact, timeout=5)
    except sqlite3.Error as e:
        return None, f"打开产物失败 ({e.__class__.__name__}: {e})"
    try:
        row = conn.execute(f'SELECT MAX("{column}") FROM "{table}"').fetchone()
        raw = row[0] if row else None
    except sqlite3.Error as e:
        return None, f"取值失败 ({e.__class__.__name__}: {e})"
    finally:
        conn.close()
    if raw is None:
        return None, f"{table}.{column} 全空"
    # 存储形态实测为 ISO (`2026-09-17`); 另容 8 位数字与斜杠写法, 免得因写法差异漏判
    digits = re.sub(r"\D", "", str(raw))
    if len(digits) < 8:
        return None, f"水位非日期: {raw!r}"
    try:
        got = date(int(digits[:4]), int(digits[4:6]), int(digits[6:8]))
    except ValueError:
        return None, f"水位非日期: {raw!r}"
    return got, f"{table}.max({column})={got.isoformat()}"


def expected_content_date(spec: TaskSpec, last_expected: datetime, now: datetime) -> date:
    """该批「最近一次**已完成**运行」应达到的交易日水位。

    - 最近的应跑时刻落在**今天**且已过该批宽限、且今天是交易日 ⇒ 期望 = 今天
      （今天的运行应已落库）；
    - 否则 ⇒ 今天之前最近的一个交易日（``previous_trading_day`` 权威）。

    「且今天是交易日」这一条不可省: TOML 的 ``days`` 只表达星期，不认节假日日历
    —— 长假里的工作日（如国庆周一）若不加该闸，会把「本来就不该有产物」判成陈旧。
    """
    ts = _calendar()
    today = now.date()
    if last_expected.date() == today:
        grace = grace_minutes(spec)
        if now >= last_expected + timedelta(minutes=grace) and ts.is_trading_day(
            now.replace(hour=12, minute=0, second=0, microsecond=0)
        ):
            return today
    return ts.previous_trading_day(today)


def last_completed_pool_run(spec: TaskSpec, now: datetime) -> datetime | None:
    """按原排程回溯已过宽限且实际开市的槽；周频不能套日水位。"""
    grace = grace_minutes(spec)
    calendar = _calendar()
    if calendar.calendar_degraded_for(now):
        raise ValueError("当前时点已越出交易日历覆盖期")
    expected = last_expected_run(spec, now - timedelta(minutes=grace))
    for _ in range(370):
        if expected is None:
            return None
        if calendar.calendar_degraded_for(expected):
            raise ValueError("应跑槽已越出交易日历覆盖期")
        if calendar.is_trading_day_strict(expected):
            return expected
        if calendar.is_trading_day(expected):
            raise ValueError("交易日历判定降级，无法把未知槽当成休市")
        expected = last_expected_run(spec, expected - timedelta(microseconds=1))
    raise ValueError("一年内未找到可验收的交易排程槽")


def pool_projection_status(
    lane: str, root: Path, scan_day: date, now: datetime
) -> tuple[str, dict[str, Any]]:
    """只验本排程槽的投影；路径、摘要与有效性全部经界面族公开入口复用 (R-04)。"""
    from my_trader_pkg.intel import pools_ui
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig(data_dir=root / "data" / "intel")
    day, meta = pools_ui.verify_scan_projection(lane, cfg, scan_day, now)
    return str(meta["read_status"]), {
        "expected_scan_date": scan_day.isoformat(),
        "expected_date": day.isoformat(),
        "sample": meta["source_path"],
        "read_status": meta["read_status"],
        "problem": meta.get("load_error"),
        "note": meta.get("note"),
        "legit_degraded": _legit_degraded(meta),
        "degrade_reason": payload_degrade_reason(meta.get("payload")),
    }


def _legit_degraded(meta: dict[str, Any]) -> bool:
    """DEGRADED 是否为生产者**自述**的合法降级 (E-10)。

    读面把「快照/版本失配」也折成 degraded (``note=bc_snapshot_mismatch`` 等), 那是
    不可验证的投影而非合法降级, 仍归 ARTIFACT_CORRUPT; 只有载荷自述
    ``degraded=true`` / ``conclusion_valid=false`` 且读面未另记失配 note 才算。
    """
    payload = meta.get("payload")
    if meta.get("read_status") != "DEGRADED" or not isinstance(payload, dict):
        return False
    declared = payload.get("degraded") is True or payload.get("conclusion_valid") is False
    return declared and meta.get("note") == "degraded_publication"


def payload_degrade_reason(payload: Any) -> str:
    """池载荷的降级原因 (E-10): 只摘生产者自述字段, 不推断; 摘要截断走共享实现。

    字段按生产者实况取: ``degrade_reasons`` (bc/st 列表) → ``degraded_reason`` /
    ``reason`` → ``retract_guard`` (撤回守卫) → ``note``。都没有 = ``unspecified``,
    显式写出「生产者没给原因」, 不留空串让人误读成已核过。单行化与 160 字截断
    复用 ``my_trader_pkg.intel.heartbeat.degrade_reason_summary`` (与看门狗 E-04 同源)。
    """
    sys.path.insert(0, str(_ROOT))
    from my_trader_pkg.intel.heartbeat import degrade_reason_summary

    if not isinstance(payload, dict):
        return "unspecified"
    parts: list[str] = []
    reasons = payload.get("degrade_reasons")
    if isinstance(reasons, list):
        parts.extend(str(r).strip() for r in reasons if str(r).strip())
    for key in ("degraded_reason", "reason", "retract_guard", "note"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            parts.append(f"{key}={value.strip()}")
    return degrade_reason_summary("; ".join(parts)) or "unspecified"


def outputs_root_suspect(registry: dict[str, list[str]], root: Path) -> bool:
    """产出根疑似指错 (E-01 自检): 根下没有 ``data/intel`` 且全部登记 glob 零命中。

    两条同时成立才算: 只缺 ``data/intel`` 可能是只登记了别处产物的部署, 只零命中
    可能是真断供; 两者叠加才是「根指错」形态 (12-03 安装树实测)。
    """
    if not registry or (root / "data" / "intel").is_dir():
        return False
    return all(newest_output_mtime(globs, root)[0] is None for globs in registry.values())


def newest_output_mtime(globs: list[str], root: Path | None = None) -> tuple[datetime | None, str]:
    """产出 glob 全量命中的最新 mtime。返回 (mtime 或 None, 命中的样本路径或 "")。

    **路径越界防护**: glob 一律按 ``root`` 解析, 且解析后逃逸出 root 的条目直接
    跳过 —— 登记表写错不得让巡检去读仓外路径 (测试钉子另做静态拦截)。
    """
    base = root or outputs_root()
    base_resolved = base.resolve()
    newest: datetime | None = None
    sample = ""
    for pattern in globs:
        try:
            (base / pattern).resolve().relative_to(base_resolved)
        except ValueError:
            # 越界登记: 跳过（留痕以便定位登记表笔误，而非静默忽略）
            logging.getLogger(__name__).debug("glob 登记越界，跳过: %s", pattern, exc_info=True)
            continue  # 越界登记: 跳过
        for hit in base.glob(pattern):
            if not hit.is_file():
                continue
            try:
                mt = datetime.fromtimestamp(hit.stat().st_mtime, CN_TZ)
            except OSError:
                # stat 失败 ⇒ 该命中项不参与「最新产物」判定；留痕以免静默丢失新鲜度
                logging.getLogger(__name__).debug("stat %s 失败，跳过该产物", hit, exc_info=True)
                continue
            if newest is None or mt > newest:
                newest, sample = mt, str(hit)
    return newest, sample


# ---------------------------------------------------------------------------
# 判定层 (纯函数, 供单测)
# ---------------------------------------------------------------------------


def evaluate(
    specs: dict[str, TaskSpec],
    registry: dict[str, list[str]],
    tasks: list[dict],
    now: datetime,
    root: Path | None = None,
    windows: dict[str, str] | None = None,
    content: dict[str, str] | None = None,
) -> tuple[list[Finding], dict[str, Any]]:
    """三源交叉判定。返回 (红项列表, 覆盖度统计)。

    红项**不受去重/节流影响** —— 每次调用都返回当前**全量存量**, 这正是
    「现存失败任务必须被完整列出」的实现口径。

    ``windows`` = {任务名: 窗口名} (缺省视为全 ``always``, 与加该键之前逐字等价)。
    ``content`` = {任务名: 库级水位探针表达式} (缺省 = 不做内容判据)。
    """
    sys.path.insert(0, str(_ROOT / "scripts"))
    import task_health_sentinel as ths

    windows = windows or {}
    content = content or {}
    findings: list[Finding] = []
    seen: set[str] = set()
    unregistered: list[str] = []
    ghosts: list[str] = []
    degraded: list[dict[str, Any]] = []
    window_skipped: list[dict[str, Any]] = []
    window_unknown: list[str] = []
    content_unreadable: list[dict[str, Any]] = []
    # 本轮「暂不判」的批 (宽限期内 / 窗口外 / 排程或投影不可验证 / 产出根疑似指错):
    # 红项消失不等于恢复, 告警层据此保留旧指纹、不发「已恢复」(E-01 第 3 步)。
    deferred: set[str] = set()
    degraded_artifacts: list[dict[str, Any]] = []
    base = root or outputs_root()
    root_suspect = outputs_root_suspect(registry, base)
    root_suspect_tasks: list[str] = []

    for task in tasks:
        name = str(task.get("name") or "")
        if not name:
            continue
        if task.get("enabled") is False:
            continue  # 已禁用任务: 与 task_health_sentinel 同口径跳过
        seen.add(name)
        spec = specs.get(name)
        if spec is None:
            ghosts.append(name)
            continue

        # ---- 源 B: 退出码 (语义唯一权威 = task_health_sentinel.exit_code_defect)
        # 先记录「降级完成」档 (INFO, 非红): rc=1 按 run_batch 契约就是源降级但完成,
        # 其降级可见性归 intel_batch_watchdog 心跳通道 —— 这里只登记不报失败,
        # 使全量清单仍能看到「哪些批处于降级态」而不是无声消失。
        if ths.degraded_completed(task):
            degraded.append({"task": name, "detail": f"{name} 源降级完成 (rc=1, 心跳通道报降级)"})
        defect = ths.exit_code_defect(task)
        if defect:
            findings.append(
                Finding(
                    task=name,
                    kind="RC_FAIL",
                    detail=defect,
                    evidence={
                        "result": task.get("result"),
                        "last_run": task.get("last_run"),
                        "state": task.get("state"),
                    },
                )
            )

        # ---- 源 A + 源 C: 产出事实
        globs = registry.get(name) or []
        if not globs:
            unregistered.append(name)
            continue

        # ---- 时段窗: 窗口外批合法自退 (非交易日 / 盘中窗口之外), 判产出即假红。
        # 只对**已登记**批生效 (未登记批归 output_unregistered, 口径不重叠)。
        wname = windows.get(name, _WINDOW_ALWAYS)
        if wname not in _WINDOW_NAMES:
            window_unknown.append(name)
        if not in_producer_window(wname, now):
            window_skipped.append({"task": name, "window": wname})
            deferred.add(name)
            continue

        expr = content.get(name, "")
        parsed = parse_content_probe(expr)
        pool_lane = parsed[1] if parsed and parsed[0] == "pool_projection" else None
        newest, sample = newest_output_mtime(globs, root)

        # ---- 层 2-C: 产物完整性 (与排期无关 —— 命中产物即判; 与 OUTPUT_STALE
        # 相互独立, 半截产物正是「mtime 新 + 内容坏」两者同时命中)。
        if (
            not pool_lane
            and newest is not None
            and (now - newest).total_seconds() >= _CORRUPT_MIN_AGE_SEC
        ):
            problem = artifact_integrity_problem(Path(sample))
            if problem:
                findings.append(
                    Finding(
                        task=name,
                        kind="ARTIFACT_CORRUPT",
                        detail=f"{name} 产物损坏: {problem} ({sample})",
                        evidence={
                            "sample": sample,
                            "problem": problem,
                            "output_mtime": newest.isoformat(),
                        },
                    )
                )

        # ---- 源 A + 源 C: 产出新鲜度 (受应跑时刻与宽限约束)
        try:
            expected = (
                last_completed_pool_run(spec, now) if pool_lane else last_expected_run(spec, now)
            )
        except (ValueError, RuntimeError) as exc:
            content_unreadable.append({"task": name, "detail": f"交易排程不可验证: {exc}"})
            deferred.add(name)
            continue
        if expected is None:
            continue  # once / 无排期: 没有「该跑没跑」的语义
        grace = grace_minutes(spec)
        if spec.kind != "minute" and now < expected + timedelta(minutes=grace):
            deferred.add(name)
            continue  # 还没到该判的时刻
        if root_suspect:
            # 根指错时逐批报「glob 零命中」全是假红: 并入一条根级红项, 本批暂不判
            root_suspect_tasks.append(name)
            deferred.add(name)
            continue
        if newest is None and pool_lane != "mt":
            findings.append(
                Finding(
                    task=name,
                    kind="OUTPUT_MISSING",
                    detail=(
                        f"{name} 产出缺失 (应跑 {expected:%m-%d %H:%M}, "
                        f"glob 零命中: {', '.join(globs)})"
                    ),
                    evidence={"expected": expected.isoformat(), "globs": globs},
                )
            )
        elif newest is not None and newest < stale_floor(spec, expected) and pool_lane != "mt":
            lag_h = (expected - newest).total_seconds() / 3600.0
            findings.append(
                Finding(
                    task=name,
                    kind="OUTPUT_STALE",
                    detail=(
                        f"{name} 产出陈旧 {lag_h:.1f}h "
                        f"(应跑 {expected:%m-%d %H:%M}, 产出 {newest:%m-%d %H:%M})"
                    ),
                    evidence={
                        "expected": expected.isoformat(),
                        "output_mtime": newest.isoformat(),
                        "sample": sample,
                    },
                )
            )

        # ---- 层 2-A: 内容水位 (与 mtime 判据**独立**)。
        # 半截产物正是「mtime 新 + 水位旧」—— 2026-09-16 pool_series 事故形态:
        # 库 mtime 当日新 (两次重跑都写过), MAX(trade_date) 却停在 09-15,
        # 而 OUTPUT_STALE 不命中 ⇒ 只靠 mtime 抓不住「写了个半截」。
        if pool_lane and (newest is not None or pool_lane == "mt"):
            import sqlite3

            from my_trader_pkg.intel.mt.publication import PublicationCorrupt, PublicationError

            try:
                status, evidence = pool_projection_status(
                    pool_lane, root or outputs_root(), expected.date(), now
                )
            except PublicationCorrupt as exc:
                findings.append(
                    Finding(
                        task=name,
                        kind="ARTIFACT_CORRUPT",
                        detail=f"{name} 已发布池投影损坏: {exc}",
                        evidence={"probe": expr, "expected_scan_date": expected.date().isoformat()},
                    )
                )
                continue
            except (OSError, sqlite3.Error, PublicationError, ValueError) as exc:
                content_unreadable.append({"task": name, "detail": f"池投影不可验证: {exc}"})
                deferred.add(name)
                continue
            if status == "DEGRADED" and evidence.get("legit_degraded"):
                # E-10: 合法降级 (生产者自述 degraded, 身份与摘要均已验过) 不是产物损坏;
                # 单独成类并带生产者原因, 降级可见性仍由心跳通道负责告警。
                reason = str(evidence.get("degrade_reason") or "unspecified")
                degraded_artifacts.append(
                    {
                        "task": name,
                        "detail": f"{name} 本轮池投影为合法降级 (扫描日 {expected.date()}): {reason}",
                        "reason": reason,
                        "evidence": {**evidence, "probe": expr},
                    }
                )
            elif status not in {"VALID_EMPTY", "VALID_NONEMPTY"}:
                kind = "CONTENT_STALE" if status in {"MISSING", "STALE"} else "ARTIFACT_CORRUPT"
                findings.append(
                    Finding(
                        task=name,
                        kind=kind,
                        detail=f"{name} 本轮池投影不可用 ({status}; 扫描日 {expected.date()})",
                        evidence={**evidence, "probe": expr},
                    )
                )
        elif expr and newest is not None:
            want = expected_content_date(spec, expected, now)
            got, why = content_watermark(expr, Path(sample))
            if got is None:
                # 取不到水位**不报红**(可能是 WAL/权限/表名写错), 但必须显形 ——
                # 否则「没判」会被读成「判过且绿」(S3: 跳过 ≠ 成功)。
                content_unreadable.append({"task": name, "detail": f"{name} 水位取不到: {why}"})
            elif got < want:
                findings.append(
                    Finding(
                        task=name,
                        kind="CONTENT_STALE",
                        detail=(
                            f"{name} 内容陈旧 (水位 {got.isoformat()} < 期望 {want.isoformat()}; {why})"
                        ),
                        evidence={
                            "expected_date": want.isoformat(),
                            "watermark": got.isoformat(),
                            "probe": expr,
                            "sample": sample,
                        },
                    )
                )

    if root_suspect_tasks:
        findings.append(
            Finding(
                task=_ROOT_SUSPECT_TASK,
                kind="OUTPUT_ROOT_SUSPECT",
                detail=(
                    f"产出根疑似指错: {base} 下无 data/intel 且全部 {len(registry)} 条登记 glob "
                    f"零命中 (已到判定时刻 {len(root_suspect_tasks)} 批, 逐批缺失不再单报)"
                ),
                evidence={"root": str(base), "tasks": sorted(root_suspect_tasks)},
            )
        )

    coverage = {
        "schtasks_tasks": len(seen),
        "toml_specs": len(specs),
        "registry_tasks": len(registry),
        "output_unregistered": sorted(unregistered),
        "task_without_toml_spec": sorted(ghosts),
        # INFO 档 (非红): run_batch 契约的「1=源降级但完成」, 降级可见性归心跳通道
        "degraded_completed": degraded,
        # INFO 档 (非红): 窗口外跳过的批 —— 显形而非静默跳过 (S3: 跳过 ≠ 成功),
        # 否则「窗口外」会变成把真故障藏起来的理由。
        "window_skipped": window_skipped,
        # 登记笔误 (窗口名不在 _WINDOW_NAMES): 运行期按 always 走, 但必须显形。
        "window_unknown": sorted(window_unknown),
        # 层 2-A: 已登记的内容水位探针 + 取不到水位的批 (显形, 不静默)
        "content_probes": sorted(content),
        "content_unreadable": content_unreadable,
        # INFO 档 (非红, E-10): 池投影合法降级, 带生产者原因; 与 ARTIFACT_CORRUPT 不混
        "artifact_degraded": degraded_artifacts,
        # 本轮暂不判的批: 告警层据此不发假「已恢复」
        "output_deferred": sorted(deferred),
        "outputs_root": str(base),
    }
    return findings, coverage


# ---------------------------------------------------------------------------
# 告警层 (变化项才推; 全量清单每次都落报告)
# ---------------------------------------------------------------------------


def _load_state() -> dict:
    try:
        return json.loads(state_file().read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def _save_state(state: dict) -> None:
    path = state_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(state, ensure_ascii=False, indent=1, allow_nan=False), encoding="utf-8"
    )


def _notify(text: str) -> bool:
    """经 l3_alert 双轨告警 (与任务级哨兵同一出口, 复用现有 notifier); 失败不抛.

    返回本次告警是否完整送达（本地台账 + 已配置 webhook 的外部受理）。
    F-07b (2026-09-28 告警送达专项批二): run_once 据此把「送出失败的新增指纹」
    从 state 撤回 —— 否则指纹已记而告警未达, 该红项从此静默 (先记后发)。
    """
    try:
        sys.path.insert(0, str(_ROOT / "scripts"))
        import l3_alert

        l3_alert.reset_delivery_verdict()
        local_ok = bool(l3_alert.notify(f"[batch-output-sentinel] {text}"))
        verdict = l3_alert.last_delivery_ok()
        return local_ok if verdict is None else verdict
    except Exception:  # noqa: BLE001 —— 告警路径绝不抛
        print(f"[batch-output-sentinel] notify 失败(告警已丢失): {text}", file=sys.stderr)
        return False


def _write_report(findings: list[Finding], coverage: dict, now: datetime) -> None:
    payload = {
        "ts": now.isoformat(timespec="seconds"),
        "date": now.date().isoformat(),
        "ok": not findings,
        "n_findings": len(findings),
        "rc_fail": [f.to_json() for f in findings if f.kind == "RC_FAIL"],
        "output_missing": [f.to_json() for f in findings if f.kind == "OUTPUT_MISSING"],
        "output_stale": [f.to_json() for f in findings if f.kind == "OUTPUT_STALE"],
        "artifact_corrupt": [f.to_json() for f in findings if f.kind == "ARTIFACT_CORRUPT"],
        "content_stale": [f.to_json() for f in findings if f.kind == "CONTENT_STALE"],
        "output_root_suspect": [f.to_json() for f in findings if f.kind == "OUTPUT_ROOT_SUSPECT"],
        "degraded_completed": coverage.get("degraded_completed", []),
        "artifact_degraded": coverage.get("artifact_degraded", []),
        "coverage": coverage,
    }
    path = report_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=1, allow_nan=False), encoding="utf-8"
    )


def notify_changes(
    findings: list[Finding],
    state: dict,
    now: datetime,
    fresh_fingerprints: list[str] | None = None,
    deferred: set[str] | list[str] | None = None,
) -> list[str]:
    """只推**指纹变化**的项 (新增 / 明细变化 / 消失)。

    与任务级哨兵的「每次失败运行只报一次 + 2h 限频」互补: 那边压的是**通知
    频率**, 这边落的是**全量存量快照**, 两者合起来既有信噪比又不丢清单。

    ``fresh_fingerprints`` (F-07b, 2026-09-28): 出参, 收集本轮**新增**指纹 ——
    与返回列表的**前段** (新增明细) 同序同长, 供调用方在送出失败时按位撤回
    (返回列表后段为「已恢复」消警, 不参与撤回)。不传 = 原行为。

    ``deferred`` (E-01, 2026-12-03): 本轮**暂不判**的任务 (宽限期内 / 窗口外 / 不可
    验证 / 根疑似指错)。红项消失只因没判, 不是产物已新鲜 ⇒ 不发「已恢复」, 旧指纹
    原样带到下一轮, 待真正判定后再决定恢复或续红。12-03 实测槽位时刻前后每轮一条
    假「已恢复」即此形态。根级红项出现时, 被它吞并的逐批旧红同样按暂不判保留。
    """
    prev: dict[str, str] = state.get("findings") or {}
    cur = {f.fingerprint: f.task for f in findings}
    cur_tasks = {f.task for f in findings}
    held = set(deferred or ())
    for fp, t in prev.items():
        if t in held and fp not in cur:
            cur[fp] = t  # 暂不判: 旧红指纹续存 (不推新、不消警)
    # 新指纹 (含明细变化 —— 明细变了指纹自然换新) → 推一条
    new_findings = [f for f in findings if f.fingerprint not in prev]
    fresh = [f.detail for f in new_findings]
    if fresh_fingerprints is not None:
        fresh_fingerprints.extend(f.fingerprint for f in new_findings)
    # 指纹消失 **且该任务已无任何红项** = 真恢复 → 推一条消警。
    # 必须按**任务级**判, 不能按**指纹级**判: 同任务明细变化 (如退出码 2→3) 会让
    # 旧指纹消失, 指纹级判会并发一条假的「已恢复」(2026-09-17 本钉子首跑抓到)。
    resolved = sorted({t for fp, t in prev.items() if fp not in cur and t not in cur_tasks})
    state["findings"] = cur
    state["ts"] = now.isoformat(timespec="seconds")
    return fresh + [f"已恢复: {t}" for t in resolved]


def _dispatch_changes(
    findings: list[Finding], state: dict, now: datetime, deferred: list[str] | None = None
) -> None:
    """变化项送出 + 状态落盘 (F-07b 修复后的唯一出口, run_once/main 共用)。

    顺序契约 (审计 R06/T2 双向性质):
    - 崩溃于 ``_save_state`` 前 ⇒ 指纹只在内存 ⇒ 下轮重复告警 (良性重复);
    - 送出失败 (``_notify`` 返回 False/抛异常被其吞为 False) ⇒ 该条**新增指纹**
      从 state 撤回后再保存 ⇒ 下轮重报 —— 发送失败不再被指纹静默吞掉。
    「已恢复」消警送出失败不撤回: 消警是状态通知而非告警, 重复推送的收益
    不抵把旧指纹放回引发的下一轮再消警抖动 (最小侵入, 2026-09-28 批二口径)。
    """
    fresh_fps: list[str] = []
    texts = notify_changes(findings, state, now, fresh_fingerprints=fresh_fps, deferred=deferred)
    n_fresh = len(fresh_fps)
    for i, text in enumerate(texts):
        # 显式判 ``is False``: 生产签名恒返回 bool; None (外部脚本/旧桩的无返回值
        # 形态) 不视为失败 —— 无明确失败信号时不撤回, 防误把成功轮变重报轮。
        if _notify(text) is False and i < n_fresh:
            state.setdefault("findings", {}).pop(fresh_fps[i], None)
    _save_state(state)


def run_once(now: datetime | None = None, tasks_raw: list[dict] | None = None) -> list[str]:
    """跑一轮: 判定 → 落全量报告 → 变化项告警。返回当前全量红项明细列表。

    ``tasks_raw`` 传入时复用调用方已取的 schtasks 快照 (宿主哨兵口径), 否则
    自己取一次 (独立 CLI 口径)。
    """
    now = _project_now_cn() if now is None else _project_as_cn(now)
    if tasks_raw is None:
        tasks_raw = _fetch()
    findings, coverage = evaluate(
        load_specs(),
        load_output_registry(),
        tasks_raw,
        now,
        windows=load_windows(),
        content=load_content_probes(),
    )
    _write_report(findings, coverage, now)
    state = _load_state()
    _dispatch_changes(findings, state, now, coverage.get("output_deferred"))
    return [f.detail for f in findings]


def _fetch() -> list[dict]:
    """schtasks 快照 (唯一实现 = task_health_sentinel._fetch_tasks)。"""
    sys.path.insert(0, str(_ROOT / "scripts"))
    import task_health_sentinel as ths

    return ths._fetch_tasks()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="批任务产出哨兵 (三源交叉巡检)")
    parser.add_argument(
        "--check",
        action="store_true",
        help="只打印全量红项清单与覆盖度, 不推送告警 (仍落报告)",
    )
    parser.add_argument("--quiet", action="store_true", help="只输出计数")
    args = parser.parse_args(argv)

    now = _project_now_cn()
    tasks_raw = _fetch()
    findings, coverage = evaluate(
        load_specs(),
        load_output_registry(),
        tasks_raw,
        now,
        windows=load_windows(),
        content=load_content_probes(),
    )
    _write_report(findings, coverage, now)
    if not args.check:
        state = _load_state()
        _dispatch_changes(findings, state, now, coverage.get("output_deferred"))

    if not args.quiet:
        for kind, label in (
            ("RC_FAIL", "退出码失败"),
            ("OUTPUT_MISSING", "产出缺失"),
            ("OUTPUT_STALE", "产出陈旧"),
            ("ARTIFACT_CORRUPT", "产物损坏"),
            ("CONTENT_STALE", "内容陈旧"),
            ("OUTPUT_ROOT_SUSPECT", "产出根疑似指错"),
        ):
            for f in findings:
                if f.kind == kind:
                    print(f"[{label}] {f.detail}")
        print(
            f"[覆盖度] schtasks={coverage['schtasks_tasks']} "
            f"TOML={coverage['toml_specs']} 产出已登记={coverage['registry_tasks']} "
            f"产出未登记={len(coverage['output_unregistered'])} "
            f"窗口外跳过={len(coverage['window_skipped'])} "
            f"水位探针={len(coverage['content_probes'])}"
        )
    print(f"[合计] 红项 {len(findings)} 条")
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
