"""日终对账模块

收盘后自动对比持仓/成交/资金与柜台数据，生成报告.

设计要点
--------
- DailyTradeJournal: 日内实时记录每笔成交，维护累计统计
- EodReconciler: 收盘后汇总所有数据，生成对账报告
- 报告格式：文本表格 + 摘要，写入 logs/reconciliation_YYYYMMDD.md
- 自动检测：重复成交、缺失成交、持仓不匹配、资金不匹配
- **开盘持仓基线**：开盘前自动快照并持久化到 JSON，对账时计算期望持仓

P02 收敛 (2026-05-07):
  - DailyTradeJournal 改用 persistence.get_pool() 统一连接池
  - 移除直接 sqlite3.connect() 调用
  - 配置项收敛到 ConfigManager
"""

from __future__ import annotations

import json
import logging
import math
import os
import sqlite3
import threading
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path

# DQ-XTC-032（2026-08-19）: 对账容差唯一权威表 —— 原散落各方法内的
# 局部容差常量（_QTY_TOL/_AVG_PRICE_TOL/_NAV_TOL_PCT/_PNL_TOL）收敛于此。
from .reconciliation_tolerances import (
    AVG_PRICE_TOL_YUAN as _AVG_PRICE_TOL,
    NAV_SMALL_DENOM_ABS_TOL_YUAN as _NAV_SMALL_ABS_TOL,
    NAV_TOL_PCT as _NAV_TOL_PCT,
    PNL_TOL_YUAN as _PNL_TOL,
    QTY_TOL_SHARES as _QTY_TOL,
)
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.engine.persistence import get_pool
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn

# C-19 修复：使用 configs 权威源
from my_trader_pkg.configs import get_config

# 项目根（``my_trader/``）复用 configs 权威常量 —— 与 execution/venue_router.py:1352-1356
# 解析**相对配置项**同一权威源，不新造第二份根解析（2026-09-29 修复用）。
from my_trader_pkg.configs.manager import _PROJECT_ROOT
from my_trader_pkg.env_utils import env_str

logger = logging.getLogger(__name__)

# 配置收敛：通过 ConfigManager 读取
_cfg = get_config()

# audit/#275 H-2 修复:
# 旧实现把 _EOD_REPORT_DIR / _OPENING_BASELINE_DIR 在模块导入时固化为常量,
# deploy 脚本里 export 的 MT_EOD_REPORT_DIR / MT_EOD_OPENING_BASELINE_DIR 完全无人消费.
# 现改为 helper 函数每次现读 ConfigManager (env 由 configs.schema 的 eod.* 接通).
#
# 保留模块级 _EOD_REPORT_DIR / _OPENING_BASELINE_DIR 作为 monkeypatch hook:
# 既有测试 monkeypatch.setattr(mod, "_EOD_REPORT_DIR", ...) 仍能工作;
# 默认 None 表示走 ConfigManager.
_EOD_REPORT_DIR: str | None = None
_OPENING_BASELINE_DIR: str | None = None

#: ``eod.report_dir`` / ``MT_EOD_REPORT_DIR`` 的缺省值（**相对**路径 ⇒ 由
#: :func:`_anchor_default_dir` 判据锚定项目根：**凡解析结果不是绝对路径一律锚定**，
#: 相对路径一律相对项目根解析，防 CWD 依赖事故）。必须与 ``configs.schema`` 的
#: ``eod.report_dir`` 缺省逐字一致（钉子
#: ``tests/audit_regression/test_audit_20260929_eod_reconcile_report_dir.py``）。
_DEFAULT_REPORT_DIR = "logs"

#: ``eod.baseline_dir`` / ``MT_EOD_OPENING_BASELINE_DIR`` 与 ``eod.journal_db_dir`` /
#: ``MT_EOD_JOURNAL_DB_DIR`` 的缺省值 —— 与 schema 缺省逐字一致（同为**相对** ``"logs"``，
#: 故与报告目录同型：必须锚定项目根，见 :func:`_anchor_default_dir`）。
_DEFAULT_BASELINE_DIR = "logs"
_DEFAULT_JOURNAL_DB_DIR = "logs"


def _normalize_relative_dir(text: str, default: str) -> str:
    """把**相对**目录写法归一为「项目根之下的相对名」（判据的归一化半边）.

    归一 = ① 统一路径分隔符（``\\`` / ``/`` ⇒ ``os.sep``）并折叠多余分隔符；
    ② 去掉前导 ``./`` / ``.\\``（``"./logs"`` 与 ``"logs"`` 同义）；③ 去掉尾随分隔符
    （``"logs/"`` ⇒ ``"logs"``）；④ 与 ``default`` **忽略大小写**等价者归到 ``default``
    的规范拼写 —— 保证与缺省**读写同源**（Windows 大小写不敏感：实测
    ``C:\\Windows\\System32\\logs`` 与 ``System32\\LOGS`` 是同一目录，故 ``"LOGS"``
    与缺省 ``"logs"`` 必须落到同一处）；⑤ ``..`` 段保留（父目录逃逸仍是相对路径，
    照样锚定到项目根，绝不随 CWD）。

    Args:
        text: 原始文本（已 ``strip`` 且非空）。
        default: 该目录项的缺省相对名。

    Returns:
        归一后的相对名（仍可能含 ``..`` 段）。
    """
    normalized = os.path.normpath(text.replace("\\", os.sep).replace("/", os.sep))
    if normalized.lower() == default.lower():
        return default
    return normalized


def _anchor_default_dir(val: object, default: str) -> str:
    """目录判据（fail-safe）：**凡解析结果不是绝对路径 ⇒ 一律锚定项目根**.

    2026-09-29 独立盲审 P2（同型第二处）: 旧判据只认「空值 / 逐字 ``default``（strip
    后）」，于是 ``./logs`` / ``logs/`` / ``.\\logs`` / ``LOGS`` / ``Logs`` / ``../logs``
    / ``logs\\sub`` 这些**等价相对写法全部逃逸锚定**、原样返回相对路径 ⇒ 仍随进程
    CWD 漂移。Windows 文件系统大小写不敏感（实测 ``C:\\Windows\\System32\\logs`` 与
    ``System32\\LOGS`` 是同一目录）⇒ 计划任务 ``mynautilustrader_eod_reconcile``
    CWD=``%windir%\\system32`` 时 ``HX_*_DIR=Logs`` 会原样复现 2026-09-28 的
    ``PermissionError``（当时只多了告警 + rc≠0，属「可见未修复」）。

    判据（**相对路径一律相对项目根解析，防 CWD 依赖事故**）:
      - 空值 / ``None`` / ``0`` / ``False`` / 纯空白 ⇒ 锚定 ``<项目根>/<default>``；
      - 其余**绝对**路径（盘符 / UNC / 平台可判定的绝对路径）⇒ **原样透传**，
        不代改用户绝对配置（大小写与写法一字不动）；
      - 其余（一切**相对**写法，含 ``./logs``、``LOGS``、``../logs``、``logs/sub``）
        ⇒ 归一（见 :func:`_normalize_relative_dir`）后锚定
        ``<项目根>/<规范化名>``。

    本函数只做**解析**，不创建目录 / 不落盘；报告 / 基线 / 日志三个目录共用它
    （唯一判据，禁内联副本 —— 双维护必然漂移）。

    Args:
        val: 原始配置值（任意类型，按 ``str(val or "")`` 取文本）。
        default: 该目录项的缺省相对名（见 ``_DEFAULT_*_DIR``）。

    Returns:
        绝对路径字符串。
    """
    raw = str(val or "").strip()
    if raw and Path(raw).is_absolute():
        return raw
    name = _normalize_relative_dir(raw, default) if raw else default
    return os.path.normpath(str(Path(_PROJECT_ROOT) / name))


def _get_report_dir() -> str:
    """EOD 报告输出目录 (MT_EOD_REPORT_DIR, 缺省 = ``<项目根>/logs`` 绝对路径).

    2026-09-29 修复（真钱柜台实机 PermissionError）: 缺省值 ``"logs"`` 是 **CWD 相对**
    路径，而计划任务 ``mynautilustrader_eod_reconcile`` 的 XML ``WorkingDirectory``
    为空 ⇒ schtasks 默认 CWD=``%windir%\\system32`` ⇒ 解析成**确实存在**的
    ``C:\\Windows\\System32\\logs`` ⇒ ``mkdir`` 成功而 ``write_text`` 被拒
    （``my_trader/logs/eod_reconcile.log`` 2026-09-28 15:30:33："PermissionError:
    [Errno 13] Permission denied: 'logs\\\\reconciliation_20260928.md'"）。报告根本没
    落盘；且柜台/NAV dump 也读自同一相对目录 ⇒ 六/七/NAV/资产/柜台盈亏五节全部
    「未发现当日 dump，将跳过」。

    本函数只负责**层次解析**（模块 hook → ``MT_EOD_REPORT_DIR`` env →
    ``eod.report_dir`` config → 缺省），最终值一律交给 :func:`_anchor_default_dir`
    判定（唯一判据，2026-09-29 P2 后已删掉本函数内联的同语义副本）：
    **相对路径一律相对项目根解析**（与进程 CWD 无关），**绝对路径原样透传**。

    Note:
        ``MT_EOD_REPORT_DIR`` 经 :func:`env_str` **每次调用现读**（晚设也生效）；
        ``MT_EOD_OPENING_BASELINE_DIR`` / ``MT_EOD_JOURNAL_DB_DIR`` 只由 ConfigManager 在
        **load 时**消费 ⇒ **晚设无效**（见 :func:`_get_baseline_dir` /
        :func:`_get_journal_db_dir`，属既存前提，本批不改）。
    """
    val: object = _EOD_REPORT_DIR
    if val is None:
        # deploy / 测试在 ConfigManager 首次 load 前 export MT_EOD_REPORT_DIR;
        # 现读 env 避免已缓存的 schema 默认值 "logs" 覆盖运行时目录。
        val = str(env_str("MT_EOD_REPORT_DIR", "") or "")
        if not str(val).strip():
            # env_utils 取不到（ConfigManager 不可用）时的第二层，与原实现一致。
            val = str(_cfg.get("eod.report_dir", "") or "")
    return _anchor_default_dir(val, _DEFAULT_REPORT_DIR)


def _get_baseline_dir() -> str:
    """开盘持仓基线 JSON 目录 (MT_EOD_OPENING_BASELINE_DIR, 缺省 = ``<项目根>/logs`` 绝对路径).

    2026-09-29 同型修复（**读写不同源**，与报告目录同一根因）: 缺省 ``"logs"`` 是
    CWD 相对路径 —— 引擎进程 CWD=``my_trader`` 写 ``my_trader/logs/opening_baseline_*.json``，
    而计划任务 ``mynautilustrader_eod_reconcile`` 的 XML ``WorkingDirectory`` 为空 ⇒
    CWD=``%windir%\\system32`` ⇒ **读** ``System32\\logs\\opening_baseline_*.json``
    （实机日志 ``logs/eod_reconcile.log`` 2026-09-28 15:30:33：「开盘持仓基线文件不存在:
    logs\\opening_baseline_20260928.json」+「WARNING 开盘持仓基线缺失（绝对持仓核对
    将退化为方向检查）」）⇒ **真金账户的绝对持仓核对被静默降级**。

    判据同 :func:`_anchor_default_dir`（**凡解析结果不是绝对路径 ⇒ 一律锚定项目根**；
    相对路径一律相对项目根解析，防 CWD 依赖事故）：``_OPENING_BASELINE_DIR`` hook 与
    config 值都过同一判据 —— 绝对路径原样透传，相对写法（含 ``Logs`` / ``./logs``）
    锚定项目根，不再有逃生口。

    Note:
        env ``MT_EOD_OPENING_BASELINE_DIR`` 由 ConfigManager 在 **load 时**绑定到
        ``eod.baseline_dir``（schema 注册项）⇒ **晚设无效**（与
        ``MT_EOD_REPORT_DIR`` 每次现读不同）；本函数现读的是 ConfigManager 已缓存值。
    """
    if _OPENING_BASELINE_DIR is not None:
        return _anchor_default_dir(_OPENING_BASELINE_DIR, _DEFAULT_BASELINE_DIR)
    return _anchor_default_dir(
        _cfg.get("eod.baseline_dir", _DEFAULT_BASELINE_DIR), _DEFAULT_BASELINE_DIR
    )


def _get_journal_db_dir() -> str:
    """日内成交日志 SQLite 目录 (MT_EOD_JOURNAL_DB_DIR, 缺省 = ``<项目根>/logs`` 绝对路径).

    与基线/报告目录同型（缺省相对 ``"logs"`` ⇒ 读写不同源）。真 journal 走统一连接池
    （``hx_state.db``），本目录仅用于旧路径 ``mkdir``，危害较低但一并锚定：判据同样是
    :func:`_anchor_default_dir`（**非绝对路径一律锚定项目根**，相对路径一律相对项目根
    解析，防 CWD 依赖事故）。

    Note:
        env ``MT_EOD_JOURNAL_DB_DIR`` 由 ConfigManager 在 **load 时**绑定到
        ``eod.journal_db_dir``（schema 注册项）⇒ **晚设无效**（既存前提，本批不改）。
    """
    return _anchor_default_dir(
        _cfg.get("eod.journal_db_dir", _DEFAULT_JOURNAL_DB_DIR), _DEFAULT_JOURNAL_DB_DIR
    )


# audit/#275 H-1 修复: trade_id="" / None 时发告警, 不静默吞.
# 顶层 import alert_notifier 会触发循环或重 init; lazy import 进 record_trade.
def _emit_empty_trade_id_alert(
    instrument_id: str, side: str, price: float, quantity: float, order_id: str
) -> None:
    """发送 'EOD: 柜台返回空 trade_id' 告警 (audit/#275 H-1).

    保留为模块级符号以便测试 monkeypatch (`setattr(mod, "send_alert", ...)` 或
    `setattr(mod, "_emit_empty_trade_id_alert", ...)`).
    """
    try:
        # 测试可注入 `send_alert` 模块属性来替换 (见 test_eod_record_trade_safety).
        send_alert_fn: Any = globals().get("send_alert")
        if send_alert_fn is None:
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            send_alert_fn = _send_alert
        send_alert_fn(
            title="EOD: 柜台返回空 trade_id",
            message=(
                f"instrument={instrument_id} side={side} qty={quantity} price={price} "
                f"order_id={order_id} → 不持久化, 避免 INSERT OR IGNORE 静默吞后续成交"
            ),
            level="warning",
            category="eod",
        )
    except Exception as e:
        logger.error("send_alert 失败 (empty trade_id): %s", e)


# 缺陷 1 修复 (2026-10-15 阶段二 T2): 非有限 (NaN) 成交值发告警, 不静默吞.
# 与 ``_emit_empty_trade_id_alert`` 同口径: lazy import / globals() 注入缝.
def _emit_non_finite_trade_alert(
    instrument_id: str,
    side: str,
    price: float,
    quantity: float,
    commission: float,
    order_id: str,
) -> None:
    """发送 'EOD: 成交值非有限' 告警 (NaN 价格成交静默丢单修复).

    ``globals()`` 查 ``send_alert`` 使测试可注入替身; 告警出口自身故障不得
    阻断记账链 (吞异常 + 记 error), 与空 trade_id 告警同一范式。
    """
    try:
        send_alert_fn: Any = globals().get("send_alert")
        if send_alert_fn is None:
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            send_alert_fn = _send_alert
        send_alert_fn(
            title="EOD: 成交值非有限",
            message=(
                f"instrument={instrument_id} side={side} price={price} "
                f"quantity={quantity} commission={commission} order_id={order_id} "
                f"→ 非有限值无法通过 trades 的 NOT NULL 约束, 拒绝入库并落 "
                f"persistence_error (避免 INSERT OR IGNORE 静默吞, 崩溃恢复漏账)"
            ),
            level="warning",
            category="eod",
        )
    except Exception as e:
        logger.error("send_alert 失败 (non-finite trade): %s", e)


def _emit_report_write_failed_alert(file_path: Path, error: BaseException) -> None:
    """发送 'EOD: 对账报告写入失败' 告警（2026-09-29 修复）.

    修前 ``save_report`` 的 ``PermissionError`` 只落 logger ⇒ 真金账户日终**无**柜台
    交叉验证产物，而运维只能翻 ``logs/eod_reconcile.log``（实机 2026-09-28 即此形态）。
    复用本文件**既有**告警出口 ``send_alert``（与 ``_emit_empty_trade_id_alert``
    同一注入缝：测试可 ``setattr(mod, "send_alert", ...)``），不新造通道；
    告警通道自身故障不得掩盖原始写盘异常 ⇒ 吞掉并记 error。
    """
    try:
        send_alert_fn: Any = globals().get("send_alert")
        if send_alert_fn is None:
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            send_alert_fn = _send_alert
        send_alert_fn(
            title="EOD: 对账报告写入失败",
            message=(
                f"path={file_path} cwd={Path.cwd()} err={type(error).__name__}: {error} "
                f"→ 当日柜台交叉验证产物缺失，需人工排查目录权限/落点"
            ),
            level="critical",
            category="eod",
        )
    except Exception as e:
        logger.error("send_alert 失败 (report write): %s", e)


def _norm_event_date(value: Any) -> str:
    """公司行为 ``event_date`` 归一为数字日：``2026-09-15`` 与 ``20260915`` 同日.

    事件日期在生产由两条链写入 —— ``xttrader_lifecycle._reconcile_corporate_actions``
    写 ``YYYYMMDD``, 测试/手工注入写 ``YYYY-MM-DD`` —— 过滤键必须归一后比较,
    否则日期收口形同虚设 (过滤恒不命中 ⇒ 期望持仓漏计公司行为)。
    """
    return "".join(ch for ch in str(value or "") if ch.isdigit())


# ── R11-B-4 (2026-09-23) 公司行为客户可见化：新事件出口 ─────────────────────
# 引擎侧记录链此前**完全无出口** —— 事件进 SQLite 与内存列表即结束，客户在
# 持仓页 / 告警页看不到任何痕迹（除权当日持仓数量突变而无解释）。
CORPORATE_ACTION_ALERT_CATEGORY = "corporate_action"
# 前端 AlertsView 的 kind 注册表按**标题前缀**识别公司行为告警（跨端契约：改动
# 本串必须同步 web_frontend/src/components/views/alertKinds.ts）。后端
# tests/test_corporate_actions_visibility_r11_b4_20260923.py 钉死本串。
CORPORATE_ACTION_ALERT_MARKER = "【公司行为】"

# action_type → 客户可读名（与 position/corporate_actions.py 的 _ACTIONS 同源：
# split / dividend / rights / convert）。未列类型原样回退（不猜语义）。
_CORPORATE_ACTION_LABELS: dict[str, str] = {
    "split": "送转/拆股",
    "dividend": "现金分红",
    "rights": "配股",
    "convert": "转股",
}


def _emit_corporate_action_alert(payload: dict[str, Any]) -> None:
    """新公司行为事件 → 走既有告警链 ``send_alert``（warning 级，best-effort）.

    只报**新**事件（``record_corporate_action`` 判重后调用），重复施加不重复告警。
    与 ``_emit_empty_trade_id_alert`` 同口径：``globals()`` 查 ``send_alert`` 使测试
    可注入替身；任何异常都只落日志 —— 告警出口绝不阻断记账链。
    """
    try:
        # 测试可注入 `send_alert` 模块属性来替换 (见 test_corporate_actions_visibility_*).
        send_alert_fn: Any = globals().get("send_alert")
        if send_alert_fn is None:
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            send_alert_fn = _send_alert
        instrument = str(payload.get("instrument_id") or "未知标的")
        action = str(payload.get("action_type") or "unknown")
        action_label = _CORPORATE_ACTION_LABELS.get(action, action)
        before = payload.get("quantity_before")
        after = payload.get("quantity_after")
        delta = payload.get("quantity_delta")
        cash = payload.get("cash_impact")
        # 现金分红（以及任何数量不变的事件）``quantity_delta == 0`` —— 渲染
        # 「数量 1000 → 1000（变动 +0 股）」对客户是噪声，按「无数量变动」报。
        has_qty_move = isinstance(delta, (int, float)) and delta != 0
        detail = f"数量 {before} → {after}（变动 {delta:+} 股）" if has_qty_move else "无数量变动"
        cash_text = f"，现金影响 {cash:+.2f} 元" if isinstance(cash, (int, float)) else ""
        send_alert_fn(
            title=f"{CORPORATE_ACTION_ALERT_MARKER} {instrument} {action_label}",
            message=(
                f"{instrument} 于 {payload.get('event_date')} 发生{action_label}"
                f"（事件 {payload.get('event_id')}）：{detail}{cash_text}。"
                "持仓成本与数量已按公司行为调整；如与该标的挂单/条件单触发价相关，请复核。"
            ),
            level="warning",
            category=CORPORATE_ACTION_ALERT_CATEGORY,
        )
    except Exception as e:
        logger.error("send_alert 失败 (corporate_action): %s", e)


def _trade_date_window_ns(trade_date: str) -> tuple[int, int]:
    """``YYYY-MM-DD`` → ``(CN 当日 00:00 epoch ns, CN 次日 00:00 epoch ns)``.

    A 股交易日按 Asia/Shanghai 民用日界, 不能用 UTC 切日 (UTC 16:00 = CN 次日
    00:00, 否则当日成交会被算到前一日). 详见 [[reload-from-db-date-filter]].
    """
    d = datetime.strptime(trade_date, "%Y-%m-%d").replace(tzinfo=CN_TZ).date()
    start = datetime.combine(d, dt_time(0, 0), tzinfo=CN_TZ)
    end = datetime.combine(d + timedelta(days=1), dt_time(0, 0), tzinfo=CN_TZ)
    return int(start.timestamp() * 1_000_000_000), int(end.timestamp() * 1_000_000_000)


class DailyTradeJournal:
    """日内成交日志.

    实时记录每笔成交（由 handle_trade_report 调用），
    收盘后提供汇总统计供对账使用.

    持久化到 ``hx_state.db``（统一连接池 ``persistence.get_pool()``），
    崩溃后可恢复.

    P02 收敛: 使用 persistence.get_pool() 统一连接池，
    不再直接 sqlite3.connect()。
    """

    # P0 修复 (2026-08, hang_postmortem.md): 查询路径的锁等待必须有界 ——
    # 旧实现 ``with self._lock:`` 无超时, sqlite busy_timeout 10s 叠加下
    # Web 线程池线程被无限期占用. 超时抛 TimeoutError 由调用方 (web 路由)
    # 转 504 journal_busy, 不阻塞事件循环也不永久挂起.
    _QUERY_LOCK_TIMEOUT_SEC = 10.0

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._trades: list[dict[str, Any]] = []
        self._trade_ids: set[str] = set()
        self._orders: dict[str, dict[str, Any]] = {}
        self._corporate_actions: list[dict[str, Any]] = []
        self._corporate_action_ids: set[str] = set()
        self._by_instrument: dict[str, list[dict[str, Any]]] = defaultdict(list)

        self._total_buy_qty: float = 0.0
        self._total_sell_qty: float = 0.0
        self._total_buy_amount: float = 0.0
        self._total_sell_amount: float = 0.0
        self._total_commission: float = 0.0
        self._started_at: float = clock.wall_sec()
        self._last_persist_error: str | None = None

        # P02: 使用统一连接池（实际连接到 hx_state.db，非单独 journal DB）
        # _get_journal_db_dir() 仅用于创建父目录以兼容旧日志路径。
        Path(_get_journal_db_dir()).mkdir(parents=True, exist_ok=True)
        self._pool = get_pool()
        self._init_schema()
        self._load_corporate_actions()

    def _get_conn(self) -> sqlite3.Connection:
        """获取数据库连接（从统一连接池）."""
        return self._pool.get()

    def _init_schema(self) -> None:
        """初始化数据库 schema."""
        conn = self._get_conn()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS trades (
                trade_id TEXT PRIMARY KEY,
                instrument_id TEXT NOT NULL,
                side TEXT NOT NULL,
                price REAL NOT NULL,
                quantity REAL NOT NULL,
                amount REAL NOT NULL,
                commission REAL NOT NULL DEFAULT 0,
                order_id TEXT NOT NULL DEFAULT '',
                ts_event INTEGER NOT NULL DEFAULT 0,
                recorded_at REAL NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS order_status (
                order_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                instrument_id TEXT NOT NULL DEFAULT '',
                side TEXT NOT NULL DEFAULT '',
                order_qty REAL NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_trades_inst ON trades(instrument_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades(ts_event)")
        conn.execute("""CREATE TABLE IF NOT EXISTS corporate_actions (
            event_id TEXT PRIMARY KEY, account_id TEXT NOT NULL, instrument_id TEXT NOT NULL,
            action_type TEXT NOT NULL, event_date TEXT NOT NULL, quantity_before REAL NOT NULL,
            quantity_after REAL NOT NULL, quantity_delta REAL NOT NULL, cash_impact REAL NOT NULL,
            payload TEXT NOT NULL, applied INTEGER NOT NULL DEFAULT 0, recorded_at REAL NOT NULL)""")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_corporate_actions_date ON corporate_actions(event_date)"
        )
        conn.commit()

    def _load_corporate_actions(self) -> None:
        result: list[dict[str, Any]] = []
        try:
            rows = (
                self._get_conn()
                .execute("SELECT payload, applied FROM corporate_actions ORDER BY recorded_at")
                .fetchall()
            )
            for payload, applied in rows:
                event = json.loads(payload)
                event["applied"] = bool(applied)
                self._corporate_actions.append(event)
                self._corporate_action_ids.add(str(event.get("event_id", "")))
        except Exception as e:
            logger.warning("公司行为事件恢复失败: %s", e)

    def record_corporate_action(self, event: dict[str, Any]) -> bool:
        event_id = str(event.get("event_id", "")).strip()
        if not event_id:
            raise ValueError("公司行为 event_id 不能为空")
        with self._lock:
            if event_id in self._corporate_action_ids:
                return False
            now = float(event.get("recorded_at") or clock.wall_sec())
            payload = dict(event)
            payload["recorded_at"] = now
            # R11-B-4（2026-09-23）：显式补 ``applied``（DB 列为 ``applied INTEGER
            # NOT NULL DEFAULT 0``，从库载回的事件经 ``_load_corporate_actions`` 必带
            # 该键）。不补则**同进程内**刚记录的事件缺键，`GET /api/corporate-actions`
            # 的字段契约随「是否重启过」漂移，前端 `ev.applied` 拿到 undefined。
            payload.setdefault("applied", False)
            self._corporate_action_ids.add(event_id)
            self._corporate_actions.append(payload)
            self._get_conn().execute(
                "INSERT OR IGNORE INTO corporate_actions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    event_id,
                    payload.get("account_id", ""),
                    payload.get("instrument_id", ""),
                    payload.get("action_type", ""),
                    payload.get("event_date", ""),
                    payload.get("quantity_before", 0),
                    payload.get("quantity_after", 0),
                    payload.get("quantity_delta", 0),
                    payload.get("cash_impact", 0),
                    json.dumps(payload, ensure_ascii=False, allow_nan=False),
                    0,
                    now,
                ),
            )
            self._get_conn().commit()
        # R11-B-4 (2026-09-23): 新事件 → 客户可见告警。**在锁外**调用（send_alert 会
        # 走网络渠道，持锁调用会阻塞持仓/对账查询路径）；仅新事件触发，重复施加不告警。
        _emit_corporate_action_alert(payload)
        return True

    def mark_corporate_action_applied(
        self,
        event_id: str,
        *,
        cash_impact: float | None = None,
        cost_writers: list[Callable[[], None]] | None = None,
        conditional_cutoff_ns: int | None = None,
    ) -> None:
        """成本专表与 applied 同事务提交；提交成功后才发布 journal 内存。"""
        with self._lock:
            conn = self._get_conn()
            if cost_writers is not None and conn is not get_pool().get():
                raise RuntimeError("公司行为 journal 与成本专表必须使用同一连接")
            row = conn.execute(
                "SELECT payload FROM corporate_actions WHERE event_id=?", (event_id,)
            ).fetchone()
            if row is None:
                raise ValueError("公司行为未记录，不能标记已应用")
            payload = json.loads(row[0])
            payload["applied"] = True
            if conditional_cutoff_ns is not None:
                payload["conditional_invalidation_cutoff_ns"] = conditional_cutoff_ns
                payload["conditional_invalidation_pending"] = True
            if cash_impact is not None:
                payload["cash_impact"] = cash_impact
            conn.execute("BEGIN IMMEDIATE")
            try:
                for write in cost_writers or ():
                    write()
                conn.execute(
                    "UPDATE corporate_actions SET applied=1,cash_impact=?,payload=? WHERE event_id=?",
                    (
                        payload.get("cash_impact", 0),
                        json.dumps(payload, ensure_ascii=False, allow_nan=False),
                        event_id,
                    ),
                )
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            self._corporate_actions = [
                payload if str(item.get("event_id")) == event_id else item
                for item in self._corporate_actions
            ]

    def mark_corporate_action_conditionals_invalidated(self, event_id: str) -> None:
        """失效副作用完成后单独落盘；崩溃重试仍沿用事件提交时的截止时间。"""
        with self._lock:
            conn = self._get_conn()
            row = conn.execute(
                "SELECT payload FROM corporate_actions WHERE event_id=?", (event_id,)
            ).fetchone()
            if row is None:
                raise ValueError("公司行为未记录")
            payload = json.loads(row[0])
            if not payload.get("conditional_invalidation_pending"):
                return
            payload["conditional_invalidation_pending"] = False
            try:
                conn.execute(
                    "UPDATE corporate_actions SET payload=? WHERE event_id=?",
                    (json.dumps(payload, ensure_ascii=False, allow_nan=False), event_id),
                )
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            self._corporate_actions = [
                payload if str(item.get("event_id")) == event_id else item
                for item in self._corporate_actions
            ]

    def rewrite_unapplied_corporate_action(self, event: dict[str, Any]) -> None:
        """人工核对基线后的补账意图写回所有列及 payload，禁止覆盖已应用事件。"""
        event_id = str(event["event_id"])
        with self._lock:
            conn = self._get_conn()
            row = conn.execute(
                "SELECT payload, applied FROM corporate_actions WHERE event_id=?", (event_id,)
            ).fetchone()
            if row is None or row[1]:
                raise ValueError("只能重写已记录未应用的公司行为")
            previous = json.loads(row[0])
            for key in ("account_id", "instrument_id", "action_type", "event_date"):
                if previous.get(key) != event.get(key):
                    raise ValueError(f"公司行为补账身份改变: {key}")
            payload = dict(event)
            payload["recorded_at"] = previous["recorded_at"]
            payload["applied"] = False
            conn.execute(
                "UPDATE corporate_actions SET quantity_before=?,quantity_after=?,"
                "quantity_delta=?,cash_impact=?,payload=? WHERE event_id=? AND applied=0",
                (
                    payload["quantity_before"],
                    payload["quantity_after"],
                    payload["quantity_delta"],
                    payload["cash_impact"],
                    json.dumps(payload, ensure_ascii=False, allow_nan=False),
                    event_id,
                ),
            )
            conn.commit()
            self._corporate_actions = [
                payload if str(item.get("event_id")) == event_id else item
                for item in self._corporate_actions
            ]

    def is_corporate_action_applied(self, event_id: str) -> bool:
        """该事件是否已应用（供重放判定：已记录未应用 ≠ 已应用）."""
        for event in self._corporate_actions:
            if str(event.get("event_id", "")) == event_id:
                return bool(event.get("applied"))
        return False

    def get_corporate_actions(self, event_date: str | None = None) -> list[dict[str, Any]]:
        """公司行为事件列表.

        Args:
            event_date: 归一日（数字）过滤；``None`` 返回全部历史。
                调用方**必须**按对账日过滤 —— 事件在 DB 中跨日累积
                （``_load_corporate_actions`` 载入全部历史且 ``reset()`` 不清），
                不带过滤地把历史事件计入「当日期望持仓」会让第 N 日对账叠加
                1..N-1 日的数量变动，与柜台持仓必然偏差（跨日重复计）。
        """
        events = list(self._corporate_actions)
        if event_date is None:
            return events
        want = _norm_event_date(event_date)
        return [e for e in events if _norm_event_date(e.get("event_date", "")) == want]

    def get_unapplied_corporate_actions(
        self, event_date: str | None = None
    ) -> list[dict[str, Any]]:
        """「已记录但未应用」的公司行为事件（账务缺口可见性入口）.

        ``record_corporate_action`` 先落事件（``applied=0``），持仓与 FIFO 成本
        在其后 ``CorporateActionService.apply`` 内更新。落事件后崩溃 / 施加被拒 /
        上游降级都会留下不变量：事件在库、账未改 —— 此前该状态只体现在报告
        「状态」列，不进失败项、不告警、不影响次日实盘闸。
        """
        return [e for e in self.get_corporate_actions(event_date) if not e.get("applied")]

    def reload_from_db(self, trade_date: str | None = None) -> int:
        """从 SQLite 恢复内存中的交易与订单状态.

        当引擎进程已退出、新进程通过 get_daily_journal() 拿到空实例时，
        调用此方法把持久化的数据恢复到内存中，使 get_summary / get_all_trades
        等方法的返回值不再是空.

        Args:
            trade_date: 'YYYY-MM-DD'. 仅 load 该 CN 交易日内的成交; ``None`` 时
                load 全部历史 (向后兼容 / 显式 all-history 模式).
                修前 EOD timer 每天跑都是 None, 历史 N 天 trades 全压回内存,
                check 5-8 (柜台缺漏 / 多余 / 笔数 / 量) 永远红, 真当日漂移
                被淹没 — audit/#275 P0-8.

        Returns:
            恢复的成交笔数
        """
        with self._lock:
            try:
                if trade_date is None:
                    rows = (
                        self._get_conn()
                        .execute(
                            "SELECT trade_id, instrument_id, side, price, quantity, "
                            "amount, commission, order_id, ts_event, recorded_at "
                            "FROM trades ORDER BY ts_event ASC"
                        )
                        .fetchall()
                    )
                else:
                    start_ns, end_ns = _trade_date_window_ns(trade_date)
                    rows = (
                        self._get_conn()
                        .execute(
                            "SELECT trade_id, instrument_id, side, price, quantity, "
                            "amount, commission, order_id, ts_event, recorded_at "
                            "FROM trades WHERE ts_event >= ? AND ts_event < ? "
                            "ORDER BY ts_event ASC",
                            (start_ns, end_ns),
                        )
                        .fetchall()
                    )

                order_rows = (
                    (
                        self._get_conn()
                        .execute(
                            "SELECT order_id, status, instrument_id, side, order_qty, updated_at "
                            "FROM order_status WHERE updated_at >= ? AND updated_at < ? "
                            "ORDER BY updated_at ASC",
                            (start_ns / 1_000_000_000, end_ns / 1_000_000_000),
                        )
                        .fetchall()
                    )
                    if trade_date
                    else (
                        self._get_conn()
                        .execute(
                            "SELECT order_id, status, instrument_id, side, order_qty, updated_at "
                            "FROM order_status ORDER BY updated_at ASC"
                        )
                        .fetchall()
                    )
                )
            except Exception as e:
                logger.warning("DailyTradeJournal reload_from_db 查询失败: %s", e)
                self._last_persist_error = f"{type(e).__name__}: {e}"
                raise RuntimeError("DailyTradeJournal 从 SQLite 恢复失败") from e

            before_count = len(self._trades)
            for r in rows:
                # 幂等去重 (2026-09-15 审计 F-06): 本方法为**追加**语义, 且只在
                # SQLite 侧 INSERT OR IGNORE 去重, 内存侧不去重 —— 同进程二次调用
                # (EOD 工具重复运行 / 引擎内路径 / 先全历史再按日调用) 会把当日成交
                # 与买卖金额翻倍计入, 直接污染报告摘要与柜台笔数/量核对。
                if r[0] in self._trade_ids:
                    continue
                trade = {
                    "instrument_id": r[1],
                    "side": r[2],
                    "price": r[3],
                    "quantity": r[4],
                    "amount": r[5],
                    "commission": r[6],
                    "trade_id": r[0],
                    "order_id": r[7],
                    "ts_event": r[8],
                    "recorded_at": r[9],
                }
                self._trades.append(trade)
                self._by_instrument[r[1]].append(trade)
                self._trade_ids.add(r[0])

                side_upper = r[2]
                # PR-027: 统一使用 round() 与 record_trade 保持一致
                # PR-028: 修复真值判断（0.0 是合法金额，不应 fallback）
                amount = r[5] if len(r) > 5 and r[5] is not None else round(r[3] * r[4], 2)
                if side_upper == "BUY":
                    self._total_buy_qty += r[4]
                    self._total_buy_amount += amount
                elif side_upper == "SELL":
                    self._total_sell_qty += r[4]
                    self._total_sell_amount += amount
                self._total_commission += r[6]

            for o in order_rows:
                self._orders[o[0]] = {
                    "order_id": o[0],
                    "status": o[1],
                    "instrument_id": o[2],
                    "side": o[3],
                    "order_qty": o[4],
                    "updated_at": o[5],
                }

            count = len(self._trades) - before_count
            logger.info(
                "DailyTradeJournal 从 SQLite 恢复了 %d 笔成交 (查得 %d 笔, 去重跳过 %d), "
                "%d 条订单状态",
                count,
                len(rows),
                len(rows) - count,
                len(order_rows),
            )
            return count

    def record_trade(
        self,
        instrument_id: str,
        side: str,
        price: float,
        quantity: float,
        commission: float = 0.0,
        trade_id: str = "",
        order_id: str = "",
        ts_event: int = 0,
        commission_source: str = "ESTIMATED",
    ) -> bool:
        """记录一笔成交.

        由 HuaxinExecutionClient.handle_trade_report 在生成 Filled 事件后调用.
        同时持久化到 SQLite.

        ``commission_source``(G2b Step 1, 2026-09-17 资金不变式第二批)
        ------------------------------------------------------------------
        ``commission`` 字段在本仓**同名异义**: 华鑫侧传进来的实为
        ``_estimate_total_fees`` 的**估算值**(见
        ``adapters/huaxin/execution_commission.py`` 模块头常量处的完整说明),
        而柜台真值在 ``HuaxinTradeReport.raw_commission``。为让下游(对账/EOD/
        TCA 展示)能区分, 新增本标记:

        - ``"ESTIMATED"``(默认, 当前恒为此值): ``commission`` 是本地估算;
        - ``"BROKER"``: ``commission`` 是柜台回报真值(待 Step 2 拿到真值字段后启用)。

        **只加标记, 不改数值、不改口径**, 故对现有对账零影响。
        注意: 本字段**只入内存成交簿**, 未持久化到 SQLite(``trades`` 表为固定列
        INSERT, 加列需 schema 迁移 —— 留待 Step 2 与口径变更一并处理, 避免
        在 Step 1 引入迁移风险)。
        """
        # audit/#275 H-1: trade_id 为空 / None 时, INSERT OR IGNORE 会让第一笔
        # 写入成功、后续静默吞 (主键 UNIQUE), 同时内存仍 append → 内存 vs
        # SQLite 漂移. 改为发警报 + 不进内存 / 不进 SQLite, 避免静默丢成交.
        if not trade_id:
            logger.warning(
                "record_trade 收到空 trade_id (柜台异常?): "
                "instrument=%s side=%s qty=%s price=%s order_id=%s → 不持久化, 发告警",
                instrument_id,
                side,
                quantity,
                price,
                order_id,
            )
            _emit_empty_trade_id_alert(instrument_id, side, price, quantity, order_id)
            return False

        # 缺陷 1 修复 (2026-10-15 阶段二 T2): price / quantity / commission 非有限
        # (NaN) 时 sqlite3 把 NaN 绑成 SQL NULL ⇒ 撞 trades 表
        # (price/quantity/amount/commission) 的 REAL NOT NULL 约束, 但语句是
        # ``INSERT OR IGNORE`` ⇒ 违约被静默忽略 (0 行落库) 且不抛异常, 而内存
        # 成交簿已 append ⇒ 内存 vs SQLite 漂移、persistence_error() 恒 None,
        # 崩溃/跨进程恢复 (reload_from_db 只读 SQLite) 漏掉这笔成交. 现与空
        # trade_id 同口径 fail-closed: 不进内存 / 不进库, 发告警 + 落 persistence_error.
        if (
            isinstance(price, bool)
            or isinstance(quantity, bool)
            or isinstance(commission, bool)
            or not math.isfinite(price)
            or not math.isfinite(quantity)
            or not math.isfinite(commission)
        ):
            logger.warning(
                "record_trade 收到非有限成交值 (NaN?): instrument=%s side=%s "
                "price=%r quantity=%r commission=%r order_id=%s → 拒绝入库, "
                "落 persistence_error 并发告警",
                instrument_id,
                side,
                price,
                quantity,
                commission,
                order_id,
            )
            self._last_persist_error = (
                f"ValueError: non-finite trade value price={price!r} "
                f"quantity={quantity!r} commission={commission!r} (trade_id={trade_id})"
            )
            _emit_non_finite_trade_alert(instrument_id, side, price, quantity, commission, order_id)
            return False

        trade = {
            "instrument_id": instrument_id,
            "side": side.upper(),
            "price": price,
            "quantity": quantity,
            "amount": round(price * quantity, 2),
            "commission": commission,
            "commission_source": commission_source,
            "trade_id": trade_id,
            "order_id": order_id,
            "ts_event": ts_event,
            "recorded_at": clock.wall_sec(),
        }
        with self._lock:
            # 防止重复 trade_id 导致内存统计漂移 (SQLite INSERT OR IGNORE 已去重,
            # 但内存中 _trades/_by_instrument/汇总计数未去重, 分布式重试/消息重复
            # 场景下会导致内存统计数据翻倍)
            if trade_id in self._trade_ids:
                prior = next(row for row in self._trades if row["trade_id"] == trade_id)
                fields = (
                    "instrument_id",
                    "side",
                    "price",
                    "quantity",
                    "commission",
                    "order_id",
                    "ts_event",
                )
                if any(prior[field] != trade[field] for field in fields):
                    self._last_persist_error = f"ValueError: trade_id成交内容冲突 ({trade_id})"
                    return False
                logger.debug("record_trade 跳过重复 trade_id=%s", trade_id)
                return True
            persist_ok = False
            try:
                conn = self._get_conn()
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO trades VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (
                        trade_id,
                        instrument_id,
                        side.upper(),
                        price,
                        quantity,
                        trade["amount"],
                        commission,
                        order_id,
                        ts_event,
                        trade["recorded_at"],
                    ),
                )
                if cursor.rowcount == 0:
                    persisted = conn.execute(
                        "SELECT instrument_id,side,price,quantity,commission,order_id,ts_event "
                        "FROM trades WHERE trade_id=?",
                        (trade_id,),
                    ).fetchone()
                    expected = (
                        instrument_id,
                        side.upper(),
                        price,
                        quantity,
                        commission,
                        order_id,
                        ts_event,
                    )
                    if persisted is None or tuple(persisted) != expected:
                        raise ValueError("trade_id已存在但成交内容冲突或未持久化")
                conn.commit()
                self._trade_ids.add(trade_id)
                self._trades.append(trade)
                self._by_instrument[instrument_id].append(trade)

                side_upper = side.upper()
                amount = round(price * quantity, 2)
                if side_upper == "BUY":
                    self._total_buy_qty += quantity
                    self._total_buy_amount += amount
                elif side_upper == "SELL":
                    self._total_sell_qty += quantity
                    self._total_sell_amount += amount
                self._total_commission += commission

                return True
            except Exception as e:
                self._last_persist_error = f"{type(e).__name__}: {e}"
                logger.warning("trade journal persist failed (跨进程/崩溃恢复将缺此条): %s", e)
                import contextlib

                with contextlib.suppress(Exception):
                    self._get_conn().rollback()
                persist_ok = False
            return persist_ok

    def persistence_error(self) -> str | None:
        """返回最近一次成交持久化错误；成功写入后保持历史错误以便启动闸感知。"""
        with self._lock:
            return self._last_persist_error

    @staticmethod
    def _participation_from_connection(conn: Any) -> dict[str, Any] | None:
        from my_trader_pkg.common.paper_participation import decode_scope

        table = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='paper_journal_scope'"
        ).fetchone()
        if table is None:
            return None
        rows = conn.execute(
            "SELECT journal_id,schema_version,declared_venues,initial_cash_by_venue FROM paper_journal_scope"
        ).fetchall()
        if not rows:
            return None
        if len(rows) != 1:
            raise RuntimeError("PARTICIPATION_UNKNOWN: 参与事实不唯一")
        return decode_scope(rows[0])

    def get_participation(self) -> dict[str, Any] | None:
        """只读参与事实；不存在返回None，绝不依据成交缺席推空所或建表。"""
        with self._lock:
            try:
                conn = self._get_conn()
                scope = self._participation_from_connection(conn)
                if scope is None and (
                    conn.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
                    or conn.execute("SELECT COUNT(*) FROM order_status").fetchone()[0]
                ):
                    raise RuntimeError("PARTICIPATION_UNKNOWN: 旧事实存在但无参与记录")
                return scope
            except Exception as exc:
                raise RuntimeError("PARTICIPATION_UNKNOWN: 参与事实不可读") from exc

    def ensure_participation(self, declared_venues: Any, initial_cash: Any) -> dict[str, Any]:
        """同锁事务登记真实参与所及CNY元原始本金；旧事实无scope禁止冷创。"""
        import uuid
        from my_trader_pkg.common.paper_participation import cash_value, declared_inputs

        venues, cash = declared_inputs(declared_venues, initial_cash)
        with self._lock:
            conn = self._get_conn()
            if conn.in_transaction:
                raise RuntimeError("PARTICIPATION_UNKNOWN: 连接已有未结事务")
            try:
                conn.execute("BEGIN IMMEDIATE")
                scope = self._participation_from_connection(conn)
                if scope is None:
                    trade_count = conn.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
                    order_count = conn.execute("SELECT COUNT(*) FROM order_status").fetchone()[0]
                    if trade_count or order_count:
                        raise RuntimeError("PARTICIPATION_UNKNOWN: 旧成交或委托存在但无参与事实")
                    scope = dict(
                        journal_id=str(uuid.uuid4()),
                        schema_version=1,
                        declared_venues=[],
                        initial_cash_by_venue={},
                        newly_initialized=[],
                    )
                for venue in venues:
                    if venue in scope["initial_cash_by_venue"] and cash_value(
                        cash[venue]
                    ) != cash_value(scope["initial_cash_by_venue"][venue]):
                        raise RuntimeError(
                            "PARTICIPATION_INITIAL_CASH_CHANGED: 既有所原始本金不可改写"
                        )
                added = [venue for venue in venues if venue not in scope["declared_venues"]]
                for venue in added:
                    scope["declared_venues"].append(venue)
                    scope["initial_cash_by_venue"][venue] = cash[venue]
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS paper_journal_scope ("
                    "singleton INTEGER PRIMARY KEY CHECK(singleton=1),journal_id TEXT NOT NULL,"
                    "schema_version INTEGER NOT NULL,declared_venues TEXT NOT NULL,initial_cash_by_venue TEXT NOT NULL)"
                )
                conn.execute(
                    "INSERT INTO paper_journal_scope VALUES (1,?,?,?,?) "
                    "ON CONFLICT(singleton) DO UPDATE SET declared_venues=excluded.declared_venues,"
                    "initial_cash_by_venue=excluded.initial_cash_by_venue",
                    (
                        scope["journal_id"],
                        scope["schema_version"],
                        json.dumps(scope["declared_venues"], allow_nan=False),
                        json.dumps(scope["initial_cash_by_venue"], allow_nan=False),
                    ),
                )
                actual = self._participation_from_connection(conn)
                if actual is None or any(
                    actual[key] != scope[key]
                    for key in (
                        "journal_id",
                        "schema_version",
                        "declared_venues",
                        "initial_cash_by_venue",
                    )
                ):
                    raise RuntimeError("PARTICIPATION_UNKNOWN: 参与事实写后读回不一致")
                conn.commit()
                actual["newly_initialized"] = added
                return actual
            except Exception:
                conn.rollback()
                raise

    def record_order_status(
        self,
        order_id: str,
        status: str,
        instrument_id: str = "",
        side: str = "",
        order_qty: float = 0.0,
    ) -> bool:
        """记录订单状态变更.同时持久化到 SQLite."""
        now = clock.wall_sec()
        with self._lock:
            persist_ok = False
            try:
                self._get_conn().execute(
                    "INSERT OR REPLACE INTO order_status VALUES (?,?,?,?,?,?)",
                    (order_id, status, instrument_id, side, order_qty, now),
                )
                self._get_conn().commit()
                self._orders[order_id] = {
                    "order_id": order_id,
                    "status": status,
                    "instrument_id": instrument_id,
                    "side": side,
                    "order_qty": order_qty,
                    "updated_at": now,
                }
                return True
            except Exception as e:
                self._last_persist_error = f"{type(e).__name__}: {e}"
                logger.warning("order status persist failed (跨进程/崩溃恢复将缺此条): %s", e)
                import contextlib

                with contextlib.suppress(Exception):
                    self._get_conn().rollback()
                persist_ok = False
            return persist_ok

    def get_summary(self) -> dict[str, Any]:
        """获取日内交易摘要."""
        with self._lock:
            return {
                "trade_count": len(self._trades),
                "instrument_count": len(self._by_instrument),
                "total_buy_qty": self._total_buy_qty,
                "total_sell_qty": self._total_sell_qty,
                "total_buy_amount": round(self._total_buy_amount, 2),
                "total_sell_amount": round(self._total_sell_amount, 2),
                "total_commission": round(self._total_commission, 2),
                "net_trade_amount": round(
                    self._total_sell_amount - self._total_buy_amount - self._total_commission,
                    2,
                ),
                "started_at_iso": datetime.fromtimestamp(self._started_at, tz=UTC).isoformat(),
            }

    def get_instrument_summary(self) -> dict[str, dict[str, Any]]:
        """获取各标的交易摘要."""
        result: dict[str, dict[str, Any]] = {}
        with self._lock:
            for inst, trades in self._by_instrument.items():
                buy_qty = sum(t["quantity"] for t in trades if t["side"] == "BUY")
                sell_qty = sum(t["quantity"] for t in trades if t["side"] == "SELL")
                buy_amount = sum(t["amount"] for t in trades if t["side"] == "BUY")
                sell_amount = sum(t["amount"] for t in trades if t["side"] == "SELL")
                result[inst] = {
                    "trade_count": len(trades),
                    "buy_qty": buy_qty,
                    "sell_qty": sell_qty,
                    "net_qty": buy_qty - sell_qty,
                    "buy_amount": round(buy_amount, 2),
                    "sell_amount": round(sell_amount, 2),
                    "net_amount": round(sell_amount - buy_amount, 2),
                }
        return result

    def get_all_trades(self) -> list[dict[str, Any]]:
        """获取所有成交记录（副本）."""
        with self._lock:
            return list(self._trades)

    def query_trades(
        self,
        instrument_id: str | None = None,
        side: str | None = None,
        start_ts: int | None = None,
        end_ts: int | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """从 SQLite 查询成交记录，支持按标的/方向/时间范围过滤."""
        clauses: list[str] = []
        params: list[Any] = []
        if instrument_id is not None:
            clauses.append("instrument_id = ?")
            params.append(instrument_id)
        if side is not None:
            clauses.append("side = ?")
            params.append(side.upper())
        if start_ts is not None:
            clauses.append("ts_event >= ?")
            params.append(start_ts)
        if end_ts is not None:
            clauses.append("ts_event <= ?")
            params.append(end_ts)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        params.extend([limit, offset])
        # P0 修复: 锁等待加超时 (旧实现无超时 → 事件循环挂死根因之一)
        if not self._lock.acquire(timeout=self._QUERY_LOCK_TIMEOUT_SEC):
            raise TimeoutError(
                f"DailyTradeJournal.query_trades 锁等待超时 "
                f"({self._QUERY_LOCK_TIMEOUT_SEC:.0f}s), journal 可能正忙"
            )
        result: list[dict[str, Any]] = []
        try:
            rows = (
                self._get_conn()
                .execute(
                    f"SELECT trade_id, instrument_id, side, price, quantity, amount, "
                    f"commission, order_id, ts_event, recorded_at "
                    f"FROM trades{where} ORDER BY ts_event DESC LIMIT ? OFFSET ?",
                    params,
                )
                .fetchall()
            )
            result = [
                {
                    "trade_id": r[0],
                    "instrument_id": r[1],
                    "side": r[2],
                    "price": r[3],
                    "quantity": r[4],
                    "amount": r[5],
                    "commission": r[6],
                    "order_id": r[7],
                    "ts_event": r[8],
                    "recorded_at": r[9],
                }
                for r in rows
            ]
        except TimeoutError:
            raise
        except Exception as e:
            logger.error(f"query_trades failed: {e}")
            result = []
        finally:
            self._lock.release()
        return result

    def query_order_status(
        self,
        instrument_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """从 SQLite 查询订单状态记录."""
        clauses: list[str] = []
        params: list[Any] = []
        if instrument_id is not None:
            clauses.append("instrument_id = ?")
            params.append(instrument_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        # P0 修复: 锁等待加超时 (同 query_trades)
        if not self._lock.acquire(timeout=self._QUERY_LOCK_TIMEOUT_SEC):
            raise TimeoutError(
                f"DailyTradeJournal.query_order_status 锁等待超时 "
                f"({self._QUERY_LOCK_TIMEOUT_SEC:.0f}s), journal 可能正忙"
            )
        result: list[dict[str, Any]] = []
        try:
            rows = (
                self._get_conn()
                .execute(
                    f"SELECT order_id, status, instrument_id, side, order_qty, updated_at "
                    f"FROM order_status{where} ORDER BY updated_at DESC LIMIT ?",
                    params,
                )
                .fetchall()
            )
            result = [
                {
                    "order_id": r[0],
                    "status": r[1],
                    "instrument_id": r[2],
                    "side": r[3],
                    "order_qty": r[4],
                    "updated_at": r[5],
                }
                for r in rows
            ]
        except TimeoutError:
            raise
        except Exception as e:
            logger.error(f"query_order_status failed: {e}")
            result = []
        finally:
            self._lock.release()
        return result

    def reset(self) -> None:
        """重置日内日志（新交易日开始时调用）."""
        with self._lock:
            self._trades.clear()
            self._trade_ids.clear()
            self._orders.clear()
            self._by_instrument.clear()
            self._total_buy_qty = 0.0
            self._total_sell_qty = 0.0
            self._total_buy_amount = 0.0
            self._total_sell_amount = 0.0
            self._total_commission = 0.0
            self._started_at = clock.wall_sec()


class EodReconciler:
    """日终对账器.

    Usage
    -----
    >>> reconciler = EodReconciler(journal)
    >>> # 可注入柜台数据做交叉验证
    >>> reconciler.set_counterparty_trades(venue_trades)
    >>> report = reconciler.generate_report()
    >>> reconciler.save_report(report)
    """

    def __init__(self, journal: DailyTradeJournal) -> None:
        self._journal = journal
        self._counterparty_trades: list[dict[str, Any]] | None = None
        self._counterparty_positions: dict[str, dict[str, Any]] | None = None
        self._opening_positions: dict[str, dict[str, Any]] | None = None
        # C-4 §1：资产总值对账
        self._counterparty_asset: dict[str, Any] | None = None
        self._local_nav: float | None = None
        # C-4 §6：当日盈亏对账
        self._counterparty_pnl: dict[str, Any] | None = None
        self._local_pnl: float | None = None
        # P0-9: 每次 generate_report 期间累积的 ❌ 失败, 供 run_reconcile
        # 决策是否发 alert_notifier 告警 + exit code.
        self._check_failures: list[dict[str, Any]] = []
        # F-05: 本次对账归属日（None → CN 当日）; 公司行为只能按该日叠加。
        self._reconcile_date: str | None = None

    def _add_failure(self, check: str, level: str, description: str) -> None:
        self._check_failures.append({"check": check, "level": level, "description": description})

    def set_reconcile_date(self, date_str: str | None) -> None:
        """声明本次对账归属的交易日（``YYYYMMDD`` / ``YYYY-MM-DD`` 均可）.

        公司行为事件在 DB 中跨日累积（``_load_corporate_actions`` 载入全部历史,
        ``DailyTradeJournal.reset()`` 不清），「当日期望持仓」必须只叠加**当日**
        的数量变动 —— 否则第 N 日对账会把 1..N-1 日的变动一并加进去, 与柜台持仓
        必然偏差, 每日假红淹没真实漂移（2026-09-15 审计 F-05 跨日重复计）。

        ``None`` = 按 CN 当日（默认, 与 ``generate_report`` 的日期口径一致）。
        EOD 工具 ``--date`` 回补时须显式传入, 使报告日与过滤日同源。
        """
        self._reconcile_date = date_str

    def _reconcile_date_key(self) -> str:
        """本次对账的归一日（数字 ``YYYYMMDD``），未显式声明时取 CN 当日."""
        if self._reconcile_date:
            return _norm_event_date(self._reconcile_date)
        return _norm_event_date(now_cn().strftime("%Y-%m-%d"))

    def _corporate_events(self) -> list[dict[str, Any]]:
        """本次对账日归属的公司行为事件（含数量变动与现金影响）."""
        return self._journal.get_corporate_actions(self._reconcile_date_key())

    def get_check_failures(self) -> list[dict[str, Any]]:
        """返回 generate_report 期间检测到的 ❌ 失败列表 (P0-9).

        每条 dict: ``{check, level: critical|warning, description}``.
        run_reconcile 用此结果决定是否发告警 / exit code.
        多次调用 generate_report 会在每次入口处清空.
        """
        return list(self._check_failures)

    def set_counterparty_trades(self, trades: list[dict[str, Any]]) -> None:
        """注入柜台侧的成交流水，用于与本地日志做交叉验证.

        链路由 HuaxinExecutionClient 在收盘后调用柜台 query_all_trades
        获取全量成交，转换为统一格式后注入.

        Each trade dict must have:
            instrument_id: str, side: str ("BUY"/"SELL"),
            price: float, quantity: float, trade_id: str, order_id: str
        """
        self._counterparty_trades = trades

    def set_counterparty_positions(self, positions: dict[str, dict[str, Any]]) -> None:
        """注入柜台侧的持仓数据.

        Each position dict must have:
            instrument_id: str, long_volume: int, short_volume: int, avg_price: float
        """
        self._counterparty_positions = positions

    def set_counterparty_asset(self, asset: dict[str, Any]) -> None:
        """注入柜台侧资产数据，用于 C-4 §1 资产总值对账.

        Asset dict 须含: total_asset: float（总资产）
        可选: cash: float（可用资金），market_value: float（持仓市值）
        """
        self._counterparty_asset = asset

    def set_local_nav(self, nav: float) -> None:
        """注入本地 NAV，用于与柜台总资产对账.

        生产接线: HFT Engine 收盘窗口 ``eod_dump.dump_local_nav_pnl()``
        从 ``PortfolioAccess.get_total_equity()`` 读取 NAV 落盘，
        ``eod_reconcile.py --local-nav-pnl`` 读取后调用本方法。
        mock 测试：直接传入构造值。
        """
        self._local_nav = nav

    def set_counterparty_pnl(self, pnl: dict[str, Any]) -> None:
        """注入柜台侧盈亏数据，用于 C-4 §6 当日盈亏对账.

        PnL dict 须含: close_pnl: float（已实现），float_pnl: float（浮动）
        可选: total_pnl: float（合计，若无则自动加总）
        """
        self._counterparty_pnl = pnl

    def set_local_pnl(self, pnl: float) -> None:
        """注入本地当日盈亏合计，用于与柜台对账.

        生产接线: HFT Engine 收盘窗口 ``eod_dump.dump_local_nav_pnl()``
        从 NT ``Portfolio.realized_pnls()`` + ``unrealized_pnls()`` 读取盈亏落盘，
        ``eod_reconcile.py --local-nav-pnl`` 读取后调用本方法。
        mock 测试：直接传入构造值。
        """
        self._local_pnl = pnl

    def set_opening_positions(self, positions: dict[str, dict[str, Any]]) -> None:
        """注入开盘持仓基线，用于绝对持仓对账.

        开盘持仓基线记录当日开盘前各标的的持仓快照，使得对账能计算
        期望持仓 = 开盘持仓 + 日内净变动，并与柜台收盘持仓做绝对值比对，
        从而发现隔夜持仓偏差（如公司行动、手动调仓等）.

        Each position dict must have:
            long_volume: int, short_volume: int
        可选: avg_price: float
        """
        self._opening_positions = positions

    def snapshot_opening_baseline(
        self,
        positions: dict[str, dict[str, Any]],
        date_str: str | None = None,
    ) -> str | None:
        """开盘前自动快照当前持仓并持久化为 JSON 基线文件.

        调用时机：每日盘前（如 09:00 定时任务或交易日切换时）.

        Args:
            positions: 类型化为 ``{instrument_id: {long_volume, short_volume, avg_price}}``
            date_str: 日期字符串 YYYYMMDD，默认自动取当日

        Returns:
            基线文件路径，失败时返回 None
        """
        if date_str is None:
            # A 股交易日按 Asia/Shanghai 民用日界, 不能用 UTC 切日 (UTC 16:00 = CN 次日 00:00).
            date_str = now_cn().strftime("%Y%m%d")

        # audit/#275 H-2: 改为每次调用现读, env override 才生效.
        baseline_dir = Path(_get_baseline_dir())
        baseline_dir.mkdir(parents=True, exist_ok=True)
        baseline_path = baseline_dir / f"opening_baseline_{date_str}.json"

        payload = {
            "date": date_str,
            "snapshot_ts": clock.wall_sec(),
            "snapshot_ts_iso": datetime.now(UTC).isoformat(),
            "positions": {
                inst: {
                    "long_volume": int(pos.get("long_volume", 0)),
                    "short_volume": int(pos.get("short_volume", 0)),
                    "avg_price": float(pos.get("avg_price", 0.0)),
                }
                for inst, pos in positions.items()
            },
        }

        try:
            # 原子写 (tmp+replace): 半截崩溃会留损坏 JSON, reader 降级空基线
            # 掩盖当日持仓对账 (2026-08-28 审计裁决修复)
            tmp_path = baseline_path.with_suffix(".json.tmp")
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False, allow_nan=False)
            os.replace(tmp_path, baseline_path)
        except OSError as e:
            logger.error("写入开盘持仓基线失败: %s, err=%s", baseline_path, e)
            return None

        self._opening_positions = positions
        logger.info(
            "开盘持仓基线已保存: %s (%d 个标的)",
            baseline_path,
            len(positions),
        )
        return str(baseline_path)

    def load_opening_baseline(self, date_str: str | None = None) -> dict[str, dict[str, Any]]:
        """从持久化文件加载开盘持仓基线.

        Args:
            date_str: 日期字符串 YYYYMMDD，默认取当日

        Returns:
            ``{instrument_id: {long_volume, short_volume, avg_price}}``
            若无基线文件则返回空 dict.
        """
        if date_str is None:
            # A 股交易日按 Asia/Shanghai 民用日界, 不能用 UTC 切日 (UTC 16:00 = CN 次日 00:00).
            date_str = now_cn().strftime("%Y%m%d")

        # audit/#275 H-2: 改为每次调用现读, env override 才生效.
        baseline_path = Path(_get_baseline_dir()) / f"opening_baseline_{date_str}.json"
        if not baseline_path.exists():
            logger.info("开盘持仓基线文件不存在: %s", baseline_path)
            return {}

        try:
            with open(baseline_path, encoding="utf-8") as f:
                payload = json.load(f)
        except (OSError, json.JSONDecodeError) as e:
            logger.error("读取开盘持仓基线失败: %s, err=%s", baseline_path, e)
            return {}

        positions: dict[str, dict[str, Any]] = payload.get("positions", {})
        self._opening_positions = positions
        logger.info(
            "开盘持仓基线已加载: %s (date=%s, %d 个标的)",
            baseline_path,
            payload.get("date", "unknown"),
            len(positions),
        )
        return positions

    def get_opening_baseline_checks(
        self,
        inst_summaries: dict[str, dict[str, Any]],
    ) -> list[str]:
        """基于开盘持仓基线计算一致性检查结果.

        Args:
            inst_summaries: 日内标的数据（来自 journal.get_instrument_summary()）

        Returns:
            检查结果行列表，可直接插入报告
        """
        if not self._opening_positions:
            return ["- ℹ️ 未设置开盘持仓基线，跳过绝对持仓对账."]

        checks: list[str] = []

        for inst, opening in sorted(self._opening_positions.items()):
            opening_long = int(opening.get("long_volume", 0))
            opening_short = int(opening.get("short_volume", 0))
            opening_net = opening_long - opening_short

            intraday = inst_summaries.get(inst, {})
            intraday_net = intraday.get("net_qty", 0)
            corporate_net = sum(
                float(e.get("quantity_delta", 0) or 0)
                for e in self._corporate_events()
                if e.get("instrument_id") == inst
            )
            expected_net = opening_net + intraday_net + corporate_net

            checks.append(
                f"- {inst}: 开盘净={opening_net}, 日内变动={intraday_net}, 公司行为变动={corporate_net:g}, "
                f"期望收盘净={expected_net}"
            )

        return checks

    def generate_report(self) -> str:
        """生成对账报告（Markdown 格式）."""
        self._check_failures = []  # P0-9: 每次生成重置
        now = now_cn()
        date_str = now.strftime("%Y-%m-%d")
        time_str = now.strftime("%H:%M:%S CST")

        summary = self._journal.get_summary()
        inst_summaries = self._journal.get_instrument_summary()

        lines: list[str] = []
        lines.append(f"# 日终对账报告 - {date_str}")
        lines.append(f"生成时间: {time_str}")
        lines.append("")

        lines.append("## 一、交易摘要")
        lines.append("")
        lines.append("| 指标 | 数值 |")
        lines.append("| :--- | :--- |")
        lines.append(f"| 成交笔数 | {summary['trade_count']} |")
        lines.append(f"| 涉及标的数 | {summary['instrument_count']} |")
        lines.append(f"| 总买入量 | {summary['total_buy_qty']:,.0f} |")
        lines.append(f"| 总卖出量 | {summary['total_sell_qty']:,.0f} |")
        lines.append(f"| 总买入金额 | {summary['total_buy_amount']:,.2f} |")
        lines.append(f"| 总卖出金额 | {summary['total_sell_amount']:,.2f} |")
        lines.append(f"| 总佣金 | {summary['total_commission']:,.2f} |")
        lines.append(f"| 交易净额 | {summary['net_trade_amount']:,.2f} |")
        lines.append("")

        lines.append("## 二、标的明细")
        lines.append("")
        if inst_summaries:
            lines.append(
                "| 标的 | 成交数 | 买入量 | 卖出量 | 净量 | 买入金额 | 卖出金额 | 净金额 |"
            )
            lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
            for inst, s in sorted(inst_summaries.items()):
                lines.append(
                    f"| {inst} | {s['trade_count']} | "
                    f"{s['buy_qty']:,.0f} | {s['sell_qty']:,.0f} | "
                    f"{s['net_qty']:,.0f} | "
                    f"{s['buy_amount']:,.2f} | {s['sell_amount']:,.2f} | "
                    f"{s['net_amount']:,.2f} |"
                )
        else:
            lines.append("当日无成交记录.")
        lines.append("")

        lines.append("## 三、成交明细")
        lines.append("")
        trades = self._journal.get_all_trades()
        if trades:
            lines.append("| # | 时间 | 标的 | 方向 | 价格 | 数量 | 金额 | 佣金 | 订单ID |")
            lines.append("| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |")
            for i, t in enumerate(trades, 1):
                ts_str = (
                    datetime.fromtimestamp(t["ts_event"] / 1e9, tz=CN_TZ).strftime("%H:%M:%S")
                    if t["ts_event"]
                    else "-"
                )
                lines.append(
                    f"| {i} | {ts_str} | {t['instrument_id']} | "
                    f"{t['side']} | {t['price']:.3f} | {t['quantity']:,.0f} | "
                    f"{t['amount']:,.2f} | {t['commission']:.2f} | "
                    f"{t['order_id']} |"
                )
        else:
            lines.append("当日无成交记录.")
        lines.append("")

        corporate = self._journal.get_corporate_actions(self._reconcile_date_key())
        lines.append("## 四、公司行为与非交易变动")
        lines.append("")
        if corporate:
            lines.append("| 事件 | 标的 | 类型 | 数量变动 | 现金影响 | 来源 | 状态 |")
            lines.append("| :--- | :--- | :--- | ---: | :--- | :--- | :--- |")
            for event in corporate:
                lines.append(
                    f"| {event.get('event_id', '')} | {event.get('instrument_id', '')} | {event.get('action_type', '')} | {float(event.get('quantity_delta', 0) or 0):,.0f} | {float(event.get('cash_impact', 0) or 0):,.2f} | {event.get('source', '')} | {'已应用' if event.get('applied') else '待应用'} |"
                )
            lines.append(
                f"- 公司行为现金影响合计: {sum(float(e.get('cash_impact', 0) or 0) for e in corporate):,.2f}"
            )
        else:
            lines.append("当日无公司行为事件记录。")
        lines.append("")

        # 2026-09-15 审计 F-04: 「已记录未应用」事件此前只体现为上表的「待应用」字样,
        # 不进失败项 → 无告警、不写漂移状态 → 次日实盘启动闸判 clean。
        # 账务缺口（持仓数量/FIFO 成本未按除权调整）因此可以静默跨日存在。
        # 扫描**全历史**（不带对账日过滤）: 卡住的事件必须每天重新暴露直到应用成功,
        # 否则只在事发当日可见, 次日即被遗忘。
        # 只统计真实条目: 测试替身 MagicMock 的 ``__bool__`` 恒真而 ``__len__``
        # 恒 0 —— 直接 ``if unapplied:`` 会把「空替身」判成有未应用事件, 给无关
        # 报告塞一条假失败项（tools_eod_reconcile_killers_s1 已拦下该形态）。
        unapplied = [
            e
            for e in (self._journal.get_unapplied_corporate_actions() or [])
            if isinstance(e, dict)
        ]
        if unapplied:
            desc = f"公司行为事件已记录但未应用 ({len(unapplied)} 笔): " + "; ".join(
                f"{e.get('event_id')}({e.get('instrument_id')}, {e.get('action_type')}, "
                f"数量变动={float(e.get('quantity_delta', 0) or 0):,.0f})"
                for e in unapplied[:3]
            )
            lines.append(f"- ⚠️ {desc}")
            lines.append(
                "  - 含义: 事件已落库但持仓数量/FIFO 成本未按除权调整 → 账实不符; "
                "核对柜台持仓后按需重放 (或人工处置后核对)。"
            )
            self._add_failure("corporate_action_unapplied", "warning", desc)
        lines.append("")

        lines.append("## 五、对账检查")
        lines.append("")
        self._add_reconciliation_checks(lines, summary, trades, inst_summaries)
        lines.append("")

        if self._opening_positions is not None:
            lines.append("## 六、开盘持仓基线对账")
            lines.append("")
            baseline_checks = self.get_opening_baseline_checks(inst_summaries)
            for line in baseline_checks:
                lines.append(line)
            lines.append("")

        if self._counterparty_trades is not None:
            lines.append("## 七、柜台交叉验证")
            lines.append("")
            self._add_counterparty_checks(
                lines, summary, trades, inst_summaries, self._counterparty_trades
            )
            lines.append("")

        if self._counterparty_positions is not None:
            lines.append("## 八、柜台持仓交叉验证")
            lines.append("")
            self._add_counterparty_position_checks(
                lines, inst_summaries, self._counterparty_positions
            )
            lines.append("")

        if self._counterparty_asset is not None or self._local_nav is not None:
            lines.append("## 九、资产总值对账")
            lines.append("")
            self._add_asset_check(lines)
            lines.append("")

        if self._counterparty_pnl is not None or self._local_pnl is not None:
            lines.append("## 十、当日盈亏对账")
            lines.append("")
            self._add_pnl_check(lines)
            lines.append("")

        lines.append("---")
        lines.append("*报告由 my_trader EodReconciler 自动生成*")

        return "\n".join(lines)

    def _add_reconciliation_checks(
        self,
        lines: list[str],
        summary: dict[str, Any],
        trades: list[dict[str, Any]],
        inst_summaries: dict[str, dict[str, Any]],
    ) -> None:
        checks_passed = 0
        checks_total = 0

        # ── check 1: duplicate trade IDs ──
        checks_total += 1
        trade_id_set: set[str] = set()
        dup_trade_ids: list[str] = []
        for t in trades:
            tid = t.get("trade_id", "")
            if tid and tid in trade_id_set:
                dup_trade_ids.append(tid)
            if tid:
                trade_id_set.add(tid)
        if dup_trade_ids:
            desc = f"重复成交ID: {', '.join(dup_trade_ids[:10])}"
            lines.append(f"- ❌ {desc}")
            self._add_failure("duplicate_trade_ids", "critical", desc)
        else:
            lines.append(f"- ✅ 无重复成交 (共 {summary['trade_count']} 笔)")
            checks_passed += 1

        # ── check 2: abnormal price/quantity ──
        checks_total += 1
        odd_trades: list[dict[str, Any]] = []
        for t in trades:
            if t["price"] <= 0 or t["quantity"] <= 0:
                odd_trades.append(t)
        if odd_trades:
            lines.append(f"- ⚠️ 异常成交 ({len(odd_trades)} 笔): 价格≤0 或 数量≤0")
        else:
            lines.append("- ✅ 无异常价格/数量")
            checks_passed += 1

        # ── check 3: buy/sell balance ──
        checks_total += 1
        buy_sell_ratio = (
            summary["total_buy_amount"] / summary["total_sell_amount"]
            if summary["total_sell_amount"] > 0
            else float("nan")
        )
        if math.isfinite(buy_sell_ratio) and (0.8 <= buy_sell_ratio <= 1.25):
            lines.append(f"- ✅ 买卖金额基本平衡 (buy/sell={buy_sell_ratio:.4f})")
            checks_passed += 1
        elif summary["total_buy_amount"] == 0 and summary["total_sell_amount"] == 0:
            lines.append("- ✅ 当日无成交（买卖均为零）")
            checks_passed += 1
        elif not math.isfinite(buy_sell_ratio):
            lines.append("- ⚠️ 买卖金额无法计算比率（分母为零）")
        else:
            lines.append(f"- ⚠️ 买卖金额不平衡 (buy/sell={buy_sell_ratio:.4f})")

        # ── check 4: net qty/amount consistency ──
        checks_total += 1
        net_discrepancies: list[str] = []
        for inst, s in inst_summaries.items():
            if abs(s["net_qty"]) > 0 and abs(s["net_amount"]) < 0.01:
                net_discrepancies.append(inst)
        if net_discrepancies:
            for inst in net_discrepancies:
                lines.append(f"- ⚠️ {inst}: 净量非零但净金额趋零")
        else:
            lines.append("- ✅ 净量/净金额一致")
            checks_passed += 1

        lines.append("")
        lines.append(f"**内部一致性: {checks_passed}/{checks_total} 通过**")

    def _add_counterparty_checks(
        self,
        lines: list[str],
        summary: dict[str, Any],
        local_trades: list[dict[str, Any]],
        inst_summaries: dict[str, dict[str, Any]],
        venue_trades: list[dict[str, Any]],
    ) -> None:
        """与柜台成交数据做交叉验证.

        对比本地记录的成交与柜台查询结果，检测差额.
        """
        checks_passed = 0
        checks_total = 0

        local_by_id: dict[str, dict[str, Any]] = {}
        for t in local_trades:
            tid = t.get("trade_id", "")
            if tid:
                local_by_id[tid] = t

        venue_by_id: dict[str, dict[str, Any]] = {}
        for t in venue_trades:
            tid = t.get("trade_id", "")
            if tid:
                venue_by_id[tid] = t

        # ── check 5: missing trades (柜台有、本地无) ──
        checks_total += 1
        missing_local: list[str] = []
        for tid in venue_by_id:
            if tid not in local_by_id:
                missing_local.append(tid)
        if missing_local:
            desc = f"本地缺失成交 ({len(missing_local)} 笔): 柜台记录了但本地日志未记录"
            lines.append(f"- ❌ {desc}")
            for tid in missing_local[:5]:
                vt = venue_by_id[tid]
                lines.append(
                    f"  - `{tid}`: {vt.get('instrument_id', '?')} "
                    f"{vt.get('side', '?')} qty={vt.get('quantity', 0)} "
                    f"px={vt.get('price', 0)}"
                )
            if len(missing_local) > 5:
                lines.append(f"  - ... 另有 {len(missing_local) - 5} 笔未列出")
            self._add_failure("counterparty_missing_local", "critical", desc)
        else:
            lines.append("- ✅ 无柜台有而本地缺失的成交")
            checks_passed += 1

        # ── check 6: extra trades (本地有、柜台无) ──
        checks_total += 1
        extra_local: list[str] = []
        for tid in local_by_id:
            if tid not in venue_by_id:
                extra_local.append(tid)
        if extra_local:
            desc = f"本地多余成交 ({len(extra_local)} 笔): 本地日志有但柜台未记录"
            lines.append(f"- ❌ {desc}")
            for tid in extra_local[:5]:
                lt = local_by_id[tid]
                lines.append(
                    f"  - `{tid}`: {lt.get('instrument_id', '?')} "
                    f"{lt.get('side', '?')} qty={lt.get('quantity', 0)} "
                    f"px={lt.get('price', 0)}"
                )
            if len(extra_local) > 5:
                lines.append(f"  - ... 另有 {len(extra_local) - 5} 笔未列出")
            self._add_failure("counterparty_extra_local", "critical", desc)
        else:
            lines.append("- ✅ 无本地有而柜台缺失的成交")
            checks_passed += 1

        # ── check 7: total count mismatch ──
        checks_total += 1
        local_count = summary["trade_count"]
        venue_count = len(venue_trades)
        if local_count == venue_count:
            lines.append(f"- ✅ 成交笔数一致 (本地={local_count}, 柜台={venue_count})")
            checks_passed += 1
        else:
            desc = (
                f"成交笔数不一致 (本地={local_count}, 柜台={venue_count}, "
                f"差额={abs(local_count - venue_count)})"
            )
            lines.append(f"- ❌ {desc}")
            self._add_failure("counterparty_count_mismatch", "critical", desc)

        # ── check 8: quantity mismatch per instrument ──
        checks_total += 1
        venue_by_inst: dict[str, dict[str, float]] = defaultdict(
            lambda: {"buy_qty": 0.0, "sell_qty": 0.0}
        )
        for t in venue_trades:
            inst = t.get("instrument_id", "")
            side = str(t.get("side", "")).upper()
            qty = float(t.get("quantity", 0))
            if side == "BUY":
                venue_by_inst[inst]["buy_qty"] += qty
            elif side == "SELL":
                venue_by_inst[inst]["sell_qty"] += qty

        qty_mismatches: list[str] = []
        # A 股股数为整数，但 float 累加 N 笔后 1e-12 量级误差可能假阳性.
        # 用半股容差视为相同.
        for inst, local_s in inst_summaries.items():
            venue_s = venue_by_inst.get(inst, {"buy_qty": 0.0, "sell_qty": 0.0})
            buy_diff = abs(local_s["buy_qty"] - venue_s["buy_qty"])
            sell_diff = abs(local_s["sell_qty"] - venue_s["sell_qty"])
            if buy_diff > _QTY_TOL or sell_diff > _QTY_TOL:
                qty_mismatches.append(
                    f"{inst}: buy本地={local_s['buy_qty']:,.0f} vs 柜台={venue_s['buy_qty']:,.0f} "
                    f"(差{buy_diff:,.0f}), sell本地={local_s['sell_qty']:,.0f} vs 柜台={venue_s['sell_qty']:,.0f} "
                    f"(差{sell_diff:,.0f})"
                )
        if qty_mismatches:
            desc = f"标的成交量不匹配 ({len(qty_mismatches)} 个标的): " + "; ".join(
                qty_mismatches[:3]
            )
            lines.append(f"- ❌ 标的成交量不匹配 ({len(qty_mismatches)} 个标的):")
            for m in qty_mismatches[:10]:
                lines.append(f"  - {m}")
            if len(qty_mismatches) > 10:
                lines.append(f"  - ... 另有 {len(qty_mismatches) - 10} 个标的未列出")
            self._add_failure("counterparty_qty_mismatch", "critical", desc)
        else:
            lines.append("- ✅ 各标的成交量与柜台一致")
            checks_passed += 1

        lines.append("")
        lines.append(f"**柜台交叉验证: {checks_passed}/{checks_total} 通过**")

    def _add_counterparty_position_checks(
        self,
        lines: list[str],
        inst_summaries: dict[str, dict[str, Any]],
        counterparty_positions: dict[str, dict[str, Any]],
    ) -> None:
        """对账：本地累计净仓 vs 柜台持仓查询返回.

        Counterparty position dict 形如
            {instrument_id: {long_volume: int, short_volume: int, avg_price: float}}

        若已通过 set_opening_positions() 注入开盘持仓基线，则计算
        期望持仓 = 开盘持仓 + 日内净变动，并与柜台收盘持仓做绝对值比对，
        可发现隔夜持仓偏差（公司行动、手动调仓等）.

        若未注入开盘基线，则退化为仅做方向冲突检查（与旧逻辑一致）.
        """
        has_opening = self._opening_positions is not None

        if not counterparty_positions and not has_opening:
            lines.append("- ℹ️ 柜台未返回持仓数据，跳过持仓交叉验证")
            return

        checks_total = 0
        checks_passed = 0

        local_keys = set(inst_summaries.keys())
        venue_keys = set(counterparty_positions.keys()) if counterparty_positions else set()
        opening_keys = set(self._opening_positions.keys()) if self._opening_positions else set()

        if has_opening:
            lines.append("- ℹ️ 已注入开盘持仓基线，启用绝对持仓对账")

        all_instruments = local_keys | venue_keys | opening_keys

        # ── 检查 1：柜台有持仓但本地无任何成交 ──
        checks_total += 1
        # F-05: 只取本次对账日的公司行为（历史事件不得叠加进当日期望持仓）
        corporate_events = self._corporate_events()
        corporate_keys = {str(e.get("instrument_id")) for e in corporate_events}
        venue_only = venue_keys - local_keys - corporate_keys
        if venue_only:
            mismatches: list[str] = []
            for inst in sorted(venue_only):
                p = counterparty_positions[inst]
                long_v = float(p.get("long_volume", 0) or 0)
                short_v = float(p.get("short_volume", 0) or 0)
                if (
                    has_opening
                    and self._opening_positions is not None
                    and inst in self._opening_positions
                ):
                    op = self._opening_positions[inst]
                    open_long = float(op.get("long_volume", 0) or 0)
                    open_short = float(op.get("short_volume", 0) or 0)
                    if abs(long_v - open_long) > _QTY_TOL or abs(short_v - open_short) > _QTY_TOL:
                        mismatches.append(
                            f"{inst}: 柜台(long={long_v:,.0f}, short={short_v:,.0f}) "
                            f"vs 开盘(long={open_long:,.0f}, short={open_short:,.0f}) "
                            f"但本地无成交记录"
                        )
                elif long_v > _QTY_TOL or short_v > _QTY_TOL:
                    mismatches.append(
                        f"{inst}: 柜台持仓(long={long_v:,.0f}, short={short_v:,.0f}) "
                        f"但本地无成交记录"
                    )
            if mismatches:
                desc = f"柜台有持仓但本地无成交 ({len(mismatches)}): " + "; ".join(mismatches[:3])
                lines.append(f"- ❌ 柜台有持仓但本地无成交 ({len(mismatches)}):")
                for m in mismatches[:10]:
                    lines.append(f"  - {m}")
                if len(mismatches) > 10:
                    lines.append(f"  - ... 另有 {len(mismatches) - 10} 个标的未列出")
                self._add_failure("counterparty_position_venue_only", "critical", desc)
            else:
                checks_passed += 1
        else:
            checks_passed += 1

        # ── 检查 2：绝对持仓对账（有基线时）或方向冲突检查（无基线时） ──
        checks_total += 1
        if has_opening:
            position_mismatches: list[str] = []
            for inst in sorted(all_instruments):
                op = self._opening_positions.get(inst, {"long_volume": 0, "short_volume": 0})  # type: ignore[union-attr]
                open_long = float(op.get("long_volume", 0) or 0)
                open_short = float(op.get("short_volume", 0) or 0)

                local_net = float(inst_summaries.get(inst, {}).get("net_qty", 0) or 0)

                open_net = open_long - open_short
                corporate_net = sum(
                    float(e.get("quantity_delta", 0) or 0)
                    for e in corporate_events
                    if e.get("instrument_id") == inst
                )
                expected_net = open_net + local_net + corporate_net
                if expected_net >= 0:
                    expected_long = expected_net
                    expected_short = 0.0
                else:
                    expected_long = 0.0
                    expected_short = -expected_net

                venue_p = counterparty_positions.get(inst) if counterparty_positions else None
                if venue_p is None:
                    if expected_long > _QTY_TOL or expected_short > _QTY_TOL:
                        position_mismatches.append(
                            f"{inst}: 期望持仓(long={expected_long:,.0f}, short={expected_short:,.0f}, 公司行为={corporate_net:,.0f}) "
                            f"但柜台无持仓数据"
                        )
                    continue

                venue_long = float(venue_p.get("long_volume", 0) or 0)
                venue_short = float(venue_p.get("short_volume", 0) or 0)

                long_diff = abs(venue_long - expected_long)
                short_diff = abs(venue_short - expected_short)

                if long_diff > _QTY_TOL or short_diff > _QTY_TOL:
                    position_mismatches.append(
                        f"{inst}: 期望(long={expected_long:,.0f}, short={expected_short:,.0f}, 公司行为={corporate_net:,.0f}) "
                        f"vs 柜台(long={venue_long:,.0f}, short={venue_short:,.0f}) "
                        f"偏差(long差={long_diff:,.0f}, short差={short_diff:,.0f})"
                    )

            if position_mismatches:
                desc = f"绝对持仓不匹配 ({len(position_mismatches)}): " + "; ".join(
                    position_mismatches[:3]
                )
                lines.append(f"- ❌ 绝对持仓不匹配 ({len(position_mismatches)}):")
                for m in position_mismatches[:10]:
                    lines.append(f"  - {m}")
                if len(position_mismatches) > 10:
                    lines.append(f"  - ... 另有 {len(position_mismatches) - 10} 个标的未列出")
                self._add_failure("counterparty_position_absolute_mismatch", "critical", desc)
            else:
                lines.append("- ✅ 绝对持仓与柜台一致（开盘基线 + 日内净变动 = 柜台持仓）")
                checks_passed += 1
        else:
            sign_mismatches: list[str] = []
            for inst in sorted(local_keys & venue_keys):
                local_net = float(inst_summaries[inst].get("net_qty", 0) or 0)
                p = counterparty_positions[inst]
                venue_long = float(p.get("long_volume", 0) or 0)
                venue_short = float(p.get("short_volume", 0) or 0)
                venue_net = venue_long - venue_short
                if (local_net > _QTY_TOL and venue_net < -_QTY_TOL) or (
                    local_net < -_QTY_TOL and venue_net > _QTY_TOL
                ):
                    sign_mismatches.append(
                        f"{inst}: 本地净增量={local_net:,.0f} 但柜台净持仓={venue_net:,.0f}"
                    )
            if sign_mismatches:
                desc = f"持仓方向冲突 ({len(sign_mismatches)}): " + "; ".join(sign_mismatches[:3])
                lines.append(f"- ❌ 持仓方向冲突 ({len(sign_mismatches)}):")
                for m in sign_mismatches[:10]:
                    lines.append(f"  - {m}")
                self._add_failure("counterparty_position_sign_conflict", "critical", desc)
            else:
                checks_passed += 1

        # ── 检查 3：开盘基线中有持仓但柜台收盘无持仓 ──
        if has_opening:
            checks_total += 1
            baseline_drift: list[str] = []
            for inst in sorted(opening_keys - venue_keys):
                op = self._opening_positions[inst]  # type: ignore[index]
                open_long = float(op.get("long_volume", 0) or 0)
                open_short = float(op.get("short_volume", 0) or 0)
                local_net = float(inst_summaries.get(inst, {}).get("net_qty", 0) or 0)
                open_net = open_long - open_short
                expected_net = open_net + local_net
                if abs(expected_net) > _QTY_TOL:
                    baseline_drift.append(
                        f"{inst}: 开盘(long={open_long:,.0f}, short={open_short:,.0f}) + "
                        f"日内净变动={local_net:,.0f} → 期望仍有持仓，但柜台收盘无持仓"
                    )
            if baseline_drift:
                desc = f"开盘持仓在柜台收盘消失 ({len(baseline_drift)}): " + "; ".join(
                    baseline_drift[:3]
                )
                lines.append(f"- ❌ 开盘持仓在柜台收盘消失 ({len(baseline_drift)}):")
                for m in baseline_drift[:10]:
                    lines.append(f"  - {m}")
                if len(baseline_drift) > 10:
                    lines.append(f"  - ... 另有 {len(baseline_drift) - 10} 个标的未列出")
                self._add_failure("counterparty_position_baseline_disappeared", "critical", desc)
            else:
                checks_passed += 1

        # ── C-4 §3：持仓均价对账（仅限无日内成交标的，允差 ±0.01 元）──
        if has_opening and counterparty_positions:
            untouched = opening_keys - local_keys
            if untouched:
                checks_total += 1
                avg_mismatches: list[str] = []
                for inst in sorted(untouched):
                    op = self._opening_positions[inst]  # type: ignore[index]
                    local_avg = float(op.get("avg_price", 0.0) or 0.0)
                    venue_p = counterparty_positions.get(inst)
                    if venue_p is None or local_avg <= 0:
                        continue
                    venue_avg = float(venue_p.get("avg_price", 0.0) or 0.0)
                    if not math.isfinite(venue_avg) or not math.isfinite(local_avg):
                        avg_mismatches.append(
                            f"{inst}: 均价非有限 柜台={venue_avg!r} 本地={local_avg!r}"
                        )
                        continue
                    if venue_avg <= 0:
                        continue
                    diff = abs(venue_avg - local_avg)
                    if diff > _AVG_PRICE_TOL:
                        avg_mismatches.append(
                            f"{inst}: 柜台均价={venue_avg:.4f} 本地均价={local_avg:.4f} "
                            f"差={diff:.4f}"
                        )
                if avg_mismatches:
                    desc = f"持仓均价偏差超限 ({len(avg_mismatches)}): " + "; ".join(
                        avg_mismatches[:3]
                    )
                    lines.append(f"- ❌ 持仓均价偏差超限 ({len(avg_mismatches)}):")
                    for m in avg_mismatches[:10]:
                        lines.append(f"  - {m}")
                    self._add_failure("position_avg_price_mismatch", "warning", desc)
                else:
                    lines.append(
                        f"- ✅ 无日内成交标的均价一致（{len(untouched)} 个标的，"
                        f"允差±{_AVG_PRICE_TOL}元）"
                    )
                    checks_passed += 1

        lines.append("")
        lines.append(f"**柜台持仓交叉验证: {checks_passed}/{checks_total} 通过**")

    def _add_asset_check(self, lines: list[str]) -> None:
        """C-4 §1：资产总值对账（柜台 total_asset vs 本地 NAV，允差 ±0.01%）."""

        venue_total: float = float((self._counterparty_asset or {}).get("total_asset", 0.0) or 0.0)
        local_nav = self._local_nav

        # S-011 修复配套 (2026-07-12): 柜台资产未注入时只记录本地 NAV, 不做对账 ——
        # 旧实现会拿 venue_total=0 与本地 NAV 硬比 → 偏差 100% → 每天 CRITICAL 假红
        # (eod_local_nav_pnl dump 自动发现接通后该路径每个交易日必触发)。
        if self._counterparty_asset is None:
            if local_nav is not None:
                lines.append(f"- ℹ️ 本地 NAV: {local_nav:,.2f}")
            lines.append("- ℹ️ 柜台资产未注入（该通道未接柜台资产 dump），跳过资产总值对账")
            return

        if venue_total <= 0:
            lines.append("- ℹ️ 柜台总资产为 0 或未提供，跳过资产总值对账")
            return

        asset = self._counterparty_asset or {}
        if asset.get("market_value") is not None:
            lines.append(f"- ℹ️ 柜台市值: {float(asset.get('market_value', 0)):,.2f}")
        # BUG-XTA-303 (XTA round1 审计 2026-08-19): 兼容 query_investor 键名
        # available_fund —— 该口径的注入方若直接透传，cash 行不会静默缺失。
        _cp_cash = asset.get("cash", asset.get("available_fund"))
        if _cp_cash is not None:
            lines.append(f"- ℹ️ 柜台可用资金: {float(_cp_cash):,.2f}")
        if asset.get("frozen_cash") is not None:
            lines.append(f"- ℹ️ 柜台冻结资金: {float(asset.get('frozen_cash', 0)):,.2f}")
        if asset.get("profit") is not None:
            # DQ-XTA-12 (2026-08-19 用户裁决: 只展示不比对) —— xtquant 无可靠
            # 当日盈亏字段, asset.profit 是累计口径, 硬比必假红; 展示并标注。
            lines.append(
                f"- ℹ️ 柜台累计利润(口径: 累计非当日, 只展示不比对): "
                f"{float(asset.get('profit', 0)):,.2f}"
            )
        if venue_total > 0:
            lines.append(f"- ℹ️ 柜台总资产: {venue_total:,.2f}")

        if local_nav is None:
            lines.append("- ℹ️ 本地 NAV 未注入（检查 eod_local_nav_pnl dump 是否已产出并传参）")
            return

        if local_nav <= 0:
            lines.append(f"- ⚠️ 本地 NAV={local_nav:.2f} 异常，跳过对账")
            return

        diff = abs(venue_total - local_nav)
        # XTAS-014 (XTA round1 审计 2026-08-19): 最小分母 + 绝对偏差双门限 ——
        # 极小 NAV（小资金新账户 / MDV 全量缺价退化纯现金）会把微小绝对偏差放大
        # 成 critical 假红（NAV 100 元差 0.05 元即 0.05%）。分母不足时改走绝对
        # 偏差门限，不算相对百分比。
        # XTAS-014R (24h 审计 2026-08-19): 原绝对门限 0.01 元与相对支在 10,000
        # 边界处差 100 倍（NAV=9,999 差 0.5 元即 critical，NAV=10,000 差 1 元才
        # critical），且注释自举的假红示例（NAV 100 差 0.05 元）并未被解决 ——
        # 收敛为 _NAV_SMALL_ABS_TOL = NAV_TOL_PCT × 10_000 = 1 元，两支边界连续。
        if local_nav < 10_000.0:
            if diff <= _NAV_SMALL_ABS_TOL:
                lines.append(
                    f"- ✅ 资产总值一致（小分母绝对门限）：柜台={venue_total:,.2f} "
                    f"本地NAV={local_nav:,.2f} 偏差={diff:.2f}"
                )
            else:
                desc = (
                    f"资产总值偏差超限（小分母绝对门限）：柜台={venue_total:,.2f} "
                    f"本地NAV={local_nav:,.2f} 偏差={diff:.2f} 阈值={_NAV_SMALL_ABS_TOL:.2f}元"
                )
                lines.append(f"- ❌ {desc}")
                self._add_failure("asset_nav_mismatch", "critical", desc)
            return
        diff_pct = diff / local_nav
        if diff_pct <= _NAV_TOL_PCT:
            lines.append(
                f"- ✅ 资产总值一致：柜台={venue_total:,.2f} 本地NAV={local_nav:,.2f} "
                f"偏差={diff:.2f}({diff_pct:.4%})"
            )
        else:
            desc = (
                f"资产总值偏差超限：柜台={venue_total:,.2f} 本地NAV={local_nav:,.2f} "
                f"偏差={diff:.2f}({diff_pct:.4%}) 阈值=0.01%"
            )
            lines.append(f"- ❌ {desc}")
            self._add_failure("asset_nav_mismatch", "critical", desc)

    def _add_pnl_check(self, lines: list[str]) -> None:
        """C-4 §6：当日盈亏对账（柜台 close_pnl+float_pnl vs 本地，允差 ±1 元）."""

        # S-011 修复配套 (2026-07-12): 柜台盈亏未注入时不做对账 —— 否则以柜台=0
        # 与本地真实盈亏硬比, 非零盈亏日恒报"偏差超限"假警(同 _add_asset_check)。
        if self._counterparty_pnl is None:
            if self._local_pnl is not None:
                lines.append(f"- ℹ️ 本地当日盈亏: {self._local_pnl:,.2f}")
            lines.append("- ℹ️ 柜台盈亏未注入（该通道未接柜台盈亏 dump），跳过当日盈亏对账")
            return

        pnl_data = self._counterparty_pnl or {}
        # MS-C-01 (2026-09-14): dump 侧 derived=True 的柜台盈亏是本地 NAV 差派生
        # (出入金按 0 假设), 与本地 pnl 同源 → diff 恒 0 无判别力 —— 诚实降级,
        # 不得输出「✅ 一致」假绿 (真柜台通道未接时对账覆盖面坍缩必须可见)。
        derived = bool(pnl_data.get("derived"))
        if derived:
            lines.append(
                "- ⚠️ 柜台盈亏为本地派生自证 (derived=True: 当日 NAV 差减浮动, "
                "出入金按 0 假设), 非柜台通道真值 —— 下方差额无判别力, 仅记录不判绿"
            )
        venue_close = float(pnl_data.get("close_pnl", 0.0) or 0.0)
        venue_float = float(pnl_data.get("float_pnl", 0.0) or 0.0)
        raw_total = pnl_data.get("total_pnl")
        venue_total = float(raw_total) if raw_total is not None else venue_close + venue_float

        lines.append(
            f"- ℹ️ 柜台盈亏：已实现={venue_close:,.2f} 浮动={venue_float:,.2f} "
            f"合计={venue_total:,.2f}"
        )

        if self._local_pnl is None:
            lines.append("- ℹ️ 本地盈亏未注入（检查 eod_local_nav_pnl dump 是否已产出并传参）")
            return

        diff = abs(venue_total - self._local_pnl)
        if diff <= _PNL_TOL:
            if derived:
                lines.append(
                    f"- ℹ️ 派生自证差额 {diff:.2f} ≤ 阈值 (无判别力, 不计一致; "
                    f"柜台={venue_total:,.2f} 本地={self._local_pnl:,.2f})"
                )
            else:
                lines.append(
                    f"- ✅ 当日盈亏一致：柜台={venue_total:,.2f} 本地={self._local_pnl:,.2f} "
                    f"差额={diff:.2f}"
                )
        else:
            desc = (
                f"当日盈亏偏差超限：柜台={venue_total:,.2f} 本地={self._local_pnl:,.2f} "
                f"差额={diff:.2f} 阈值={_PNL_TOL:.0f}元"
            )
            lines.append(f"- ❌ {desc}")
            self._add_failure("pnl_mismatch", "warning", desc)

    def save_report(self, report: str, date_str: str | None = None) -> str:
        """保存对账报告到文件.

        Returns the file path.
        """
        if date_str is None:
            # A 股交易日按 Asia/Shanghai 民用日界, 不能用 UTC 切日 (UTC 16:00 = CN 次日 00:00).
            date_str = now_cn().strftime("%Y%m%d")
        # audit/#275 H-2: 改为每次调用现读, env override 才生效.
        report_dir = Path(_get_report_dir())
        file_path = report_dir / f"reconciliation_{date_str}.md"
        try:
            # 2026-09-29 P3: ``mkdir`` 一并移入 ``try`` —— **目录创建失败**同样必须可见
            # 告警（修前 mkdir 在 try 之外，失败只落 logger，与写盘失败同型无感：
            # 报告没落盘而运维只能翻 logs/eod_reconcile.log）。
            report_dir.mkdir(parents=True, exist_ok=True)
            file_path.write_text(report, encoding="utf-8")
        except OSError as e:
            # 2026-09-29 修复: 写盘失败必须**可见**（修前只落 logger ⇒ 报告没落盘而
            # 运维无感）。走既有告警出口后**原样抛出**，保持 fail 语义（非零退出）不变。
            _emit_report_write_failed_alert(file_path, e)
            raise
        logger.info(f"日终对账报告已保存: {file_path}")
        return str(file_path)


_GLOBAL_JOURNAL: DailyTradeJournal | None = None
_JOURNAL_LOCK = threading.Lock()


def get_daily_journal() -> DailyTradeJournal:
    """获取全局单例 DailyTradeJournal."""
    global _GLOBAL_JOURNAL
    if _GLOBAL_JOURNAL is None:
        with _JOURNAL_LOCK:
            if _GLOBAL_JOURNAL is None:
                _GLOBAL_JOURNAL = DailyTradeJournal()
    return _GLOBAL_JOURNAL
