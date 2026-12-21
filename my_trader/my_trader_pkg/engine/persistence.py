"""SQLite WAL 跨进程持久化层

只解决一个问题：让 Engine / Web 重启时 ``algo_orders`` / ``backtest_jobs`` /
``conditional_orders`` / ``daily_pnl`` 这些进行中状态不丢.

设计原则
--------
- **stdlib 唯一**：``sqlite3`` 自带，无 SQLAlchemy/Alembic/Tortoise——
  华鑫共享机房禁装新包，且持久化逻辑很简单不值得引入框架
- **WAL + synchronous=NORMAL**：交易日志级别的写性能（数千 TPS）
  + 进程崩溃不丢提交事务
- **schema 通过 ``PRAGMA user_version`` 推进**：每个版本一段升级 SQL
- **per-thread 连接**：``sqlite3`` 连接不是线程安全的；用
  ``threading.local`` 给每个线程一份独立连接
- **写穿（write-through）**：调用方每次状态变更立即同步写表，
  不引入 dirty 标记 / 异步刷盘——避免重启窗口期丢数据
- **rebuild on startup**：进程启动时调用 ``Repo.load_all()`` 拉回内存

文件位置
--------
默认 ``~/my_trader/data/hx_state.db``，可由 ``MT_STATE_DB`` 覆盖.
不放 ``$XDG_RUNTIME_DIR``（tmpfs，重启后丢）.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import sqlite3
import sys
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any, cast

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)


def _sanitize_for_json(obj: Any) -> Any:
    """AUDIT-2026-07-17-R2 BE-17 修复: 递归把 NaN/±inf 替换为 None, 保证
    ``json.dumps(..., allow_nan=False)`` 不抛 ``ValueError``.

    旧实现 ``upsert_result`` 用默认 ``allow_nan=True``, 含 NaN/inf 的 dict 产生
    'NaN'/'Infinity' 非标准 JSON token 写入 SQLite result 列. 前端
    ``fetch().json()`` 严格 parser 拒绝, 详情面板白屏; Python ``json.loads``
    默认容错但跨语言互操作破裂.

    来源: walkforward oos_metrics (sharpe=NaN, profit_factor=inf),
    grid metrics (BE-15 残留).
    """
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    if isinstance(obj, dict):
        return {k: _sanitize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_for_json(v) for v in obj]
    if isinstance(obj, tuple):
        return [_sanitize_for_json(v) for v in obj]
    return obj


def _dumps_strict(obj: Any) -> str:
    """JSON 列：先 sanitize NaN/Inf，再 ``allow_nan=False`` 拒非标准 token."""
    return json.dumps(_sanitize_for_json(obj), separators=(",", ":"), allow_nan=False)


# 当前 schema 版本.每加一张表 / 改一列就 +1，并在 _MIGRATIONS 末尾追加 SQL.
SCHEMA_VERSION = 22


def _default_db_path() -> Path:
    project_root = Path(__file__).resolve().parent.parent.parent  # .../my_trader
    return project_root / "data" / "hx_state.db"


def _resolved_db_path() -> Path:
    # R-11 收敛 (2026-05-09): os.environ → ConfigManager (env.state_db).
    from my_trader_pkg.env_utils import env_str

    explicit = env_str("MT_STATE_DB", "").strip()
    if explicit:
        return Path(explicit).expanduser()
    return _default_db_path()


def resolved_state_db_path() -> Path:
    """state 库落点的唯一权威解析（MT_STATE_DB 显式值 → 默认 data/hx_state.db）。

    湖仓重设计 A2（LH-009）：分析面 ``source_registry`` 原以「镜像口径」
    解析该路径（三候选链自拼），与引擎实际写点存在漂移风险 ⇒ 抽成公开
    函数供只读直连, 消第二套目录拼装（``authority_sources.md`` 同型纪律）。
    本函数只做路径解析, 不建连接、不触碰 Engine 状态。
    """
    return _resolved_db_path()


_MIGRATIONS: list[str] = [
    # v1：四张表，全部用 (id PRIMARY KEY) + JSON blob 存复杂结构
    """
    CREATE TABLE IF NOT EXISTS algo_orders (
        id          TEXT PRIMARY KEY,
        status      TEXT NOT NULL,
        symbol      TEXT NOT NULL,
        side        TEXT NOT NULL,
        total_qty   INTEGER NOT NULL,
        updated_at  INTEGER NOT NULL,
        payload     TEXT NOT NULL  -- JSON: AlgoOrder.to_dict()
    );
    CREATE INDEX IF NOT EXISTS idx_algo_orders_status ON algo_orders(status);

    CREATE TABLE IF NOT EXISTS backtest_jobs (
        job_id      TEXT PRIMARY KEY,
        status      TEXT NOT NULL,
        strategy_id TEXT NOT NULL,
        symbol      TEXT NOT NULL,
        created_at  INTEGER NOT NULL,
        updated_at  INTEGER NOT NULL,
        payload     TEXT NOT NULL,  -- JSON: job dict
        result      TEXT             -- JSON: equity_curve / trades / metrics（NULL 表示未完成）
    );
    CREATE INDEX IF NOT EXISTS idx_backtest_jobs_status ON backtest_jobs(status);

    CREATE TABLE IF NOT EXISTS conditional_orders (
        id          TEXT PRIMARY KEY,
        type        TEXT NOT NULL,   -- OCO / BRACKET / TRAILING_STOP
        status      TEXT NOT NULL,
        symbol      TEXT NOT NULL,
        updated_at  INTEGER NOT NULL,
        payload     TEXT NOT NULL    -- JSON: 完整状态机
    );
    CREATE INDEX IF NOT EXISTS idx_cond_orders_status ON conditional_orders(status);

    CREATE TABLE IF NOT EXISTS daily_pnl (
        trade_date  TEXT PRIMARY KEY,    -- "YYYY-MM-DD"
        realized_pnl TEXT NOT NULL,      -- Decimal as str
        breached    INTEGER NOT NULL,
        breach_time REAL NOT NULL,
        position_costs TEXT NOT NULL     -- JSON: {symbol: [[price_str, qty], ...]}
    );
    """,
    # v2：TCA 记录表（每笔成交 / 完成订单一行）
    """
    CREATE TABLE IF NOT EXISTS tca_records (
        order_id        TEXT PRIMARY KEY,
        symbol          TEXT NOT NULL,
        side            TEXT NOT NULL,
        filled_qty      INTEGER NOT NULL,
        avg_fill_price  REAL NOT NULL,
        decision_price  REAL,            -- 订单到达时的 mid price
        arrival_price   REAL,            -- 同 decision_price，保留语义供后续区分
        vwap_in_window  REAL,            -- 订单从到达到完成期间的 VWAP
        is_bps          REAL,            -- Implementation Shortfall（bps，正=差，负=优）
        vwap_slippage_bps REAL,
        effective_spread_bps REAL,
        commission      REAL,
        notional        REAL,
        created_at_ms   INTEGER NOT NULL,
        finished_at_ms  INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_tca_finished ON tca_records(finished_at_ms);
    CREATE INDEX IF NOT EXISTS idx_tca_symbol ON tca_records(symbol);
    """,
    # v3：业绩归因快照表（按交易日 + 时刻）
    """
    CREATE TABLE IF NOT EXISTS attribution_snapshots (
        snapshot_at_ms INTEGER PRIMARY KEY,
        trade_date     TEXT NOT NULL,
        total_pnl      REAL NOT NULL,
        realized_pnl   REAL NOT NULL,
        unrealized_pnl REAL NOT NULL,
        long_pnl       REAL NOT NULL,
        short_pnl      REAL NOT NULL,
        by_strategy    TEXT NOT NULL,  -- JSON {strategy_id: {pnl, count}}
        by_symbol      TEXT NOT NULL,  -- JSON
        by_sector      TEXT NOT NULL   -- JSON
    );
    CREATE INDEX IF NOT EXISTS idx_attr_date ON attribution_snapshots(trade_date);
    """,
    # v4：JWT JTI 撤销表（持久化已注销 token，跨进程/重启保持撤销状态）
    """
    CREATE TABLE IF NOT EXISTS jti_revoked (
        jti         TEXT PRIMARY KEY,
        expires_at  REAL NOT NULL,   -- Unix timestamp (from token exp claim)
        revoked_at  REAL NOT NULL DEFAULT (strftime('%s','now'))
    );
    CREATE INDEX IF NOT EXISTS idx_jti_expires ON jti_revoked(expires_at);
    """,
    # v5：NAV 快照表（由 NAVActor 周期性写入）
    """
    CREATE TABLE IF NOT EXISTS nav_snapshots (
        snapshot_at_ms INTEGER PRIMARY KEY,
        trade_date     TEXT NOT NULL,
        nav_total      REAL NOT NULL,
        nav_per_unit   REAL NOT NULL,
        total_assets   REAL NOT NULL,
        total_liabilities REAL NOT NULL DEFAULT 0.0,
        total_units    REAL NOT NULL,
        cash_balance   REAL NOT NULL,
        positions_market_value REAL NOT NULL DEFAULT 0.0,
        estimated_fees REAL NOT NULL DEFAULT 0.0,
        daily_return_pct       REAL NOT NULL DEFAULT 0.0,
        intraday_return_pct    REAL NOT NULL DEFAULT 0.0,
        intraday_drawdown_pct  REAL NOT NULL DEFAULT 0.0,
        annualized_volatility  REAL,
        valuation_summary      TEXT NOT NULL DEFAULT '{}',
        position_details       TEXT NOT NULL DEFAULT '[]'
    );
    CREATE INDEX IF NOT EXISTS idx_nav_date ON nav_snapshots(trade_date);
    """,
    # v6：Engine 级仓位硬限制持久化（EnginePositionGuard 迁移到统一连接池）
    """
    CREATE TABLE IF NOT EXISTS engine_positions (
        instrument_id TEXT PRIMARY KEY,
        quantity      INTEGER NOT NULL,
        trade_date    TEXT    NOT NULL,
        updated_at    REAL    NOT NULL
    );
    """,
    # v7：daily_pnl 增加止损锁定列
    # 注: 该功能已 audit/#275 H-01 删除, 列定义保留以兼容旧库不做 DROP COLUMN 迁移;
    # DailyPnlRepo 不再读写本列, INSERT 由 DEFAULT '{}' 兜底.
    """
    ALTER TABLE daily_pnl ADD COLUMN stop_loss_locked TEXT NOT NULL DEFAULT '{}'
    """,
    # v8：engine_today_buy 表（EnginePositionGuard T+1 今日买入量持久化）
    """
    CREATE TABLE IF NOT EXISTS engine_today_buy (
        instrument_id TEXT PRIMARY KEY,
        today_buy_qty INTEGER NOT NULL,
        trade_date    TEXT    NOT NULL,
        updated_at    REAL    NOT NULL
    );
    """,
    # v9：broker_orders 表（引擎崩溃恢复：持久化发往柜台的原子订单生命周期）
    """
    CREATE TABLE IF NOT EXISTS broker_orders (
        client_order_id  TEXT PRIMARY KEY,
        status           TEXT NOT NULL,
        venue_order_id   TEXT,
        symbol           TEXT NOT NULL,
        side             TEXT NOT NULL,
        total_qty        INTEGER NOT NULL,
        filled_qty       INTEGER NOT NULL DEFAULT 0,
        price            REAL,
        avg_fill_price   REAL,
        strategy_id      TEXT NOT NULL,
        instrument_id    TEXT NOT NULL,
        exchange         TEXT NOT NULL,
        market_id        TEXT NOT NULL,
        order_type       TEXT NOT NULL DEFAULT 'LIMIT',
        error_msg        TEXT,
        ts_submitted     INTEGER NOT NULL,
        ts_updated       INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_broker_orders_status ON broker_orders(status);
    """,
    # v10：KlineBarAggregator 桶状态持久化. engine 重启后不从头算 bar,
    # 由 metrics_tick_loop 定期 snapshot, 启动期 ``restore_from_repo`` 拉回.
    # (instrument_id, period) 复合主键; bucket_ts 是 bucket 起点 (秒, UTC),
    # 用来快速 prune 跨日陈旧记录.
    """
    CREATE TABLE IF NOT EXISTS kline_bar_buckets (
        instrument_id  TEXT NOT NULL,
        period         TEXT NOT NULL,
        bucket_ts      INTEGER NOT NULL,
        o              REAL NOT NULL,
        h              REAL NOT NULL,
        l              REAL NOT NULL,
        c              REAL NOT NULL,
        vol_base       REAL NOT NULL,
        v              REAL NOT NULL,
        last_emit_ns   INTEGER NOT NULL,
        updated_at_ms  INTEGER NOT NULL,
        PRIMARY KEY (instrument_id, period)
    );
    CREATE INDEX IF NOT EXISTS idx_kline_bucket_ts ON kline_bar_buckets(bucket_ts);
    """,
    # v11：daily_pnl 增加 account 维度，主键改 (trade_date, account_id).
    # 背景 (§11 D2 R1 审核, 2026-06-07): 旧主键只有 trade_date, 而
    # engine_assembly.wire_multi_account_guards 为每个账户构造独立
    # DailyLossGuard(各带自己的 account_id). 多账户实盘时多个 guard 的
    # record_fill 都 upsert 同一条 daily_pnl(today) 记录 → 后写覆盖先写 →
    # 跨账户日内亏损硬限制状态(realized_pnl/breached/breach_time)互相串扰,
    # Engine 重启后某账户会恢复成别账户的状态(breach 被洗白 = 硬限制被绕过).
    # SQLite 无法 ALTER PRIMARY KEY, 须 RENAME → 新表 → 回填 → DROP.
    # 历史单行(无 account 维度)按单账户语义归到 account_id='default'
    # (与 accounts.parse_accounts 的单账户 id / DailyLossGuard 默认 account_id
    # 一致). 注: 拆分语句不能以 "--" 注释行开头(迁移执行器按 ";" 切分后会
    # 整段跳过以 "--" 开头的 chunk), 故说明全部放在本 Python 注释里.
    """
    ALTER TABLE daily_pnl RENAME TO daily_pnl_v10;
    CREATE TABLE daily_pnl (
        trade_date     TEXT NOT NULL,
        account_id     TEXT NOT NULL DEFAULT 'default',
        realized_pnl   TEXT NOT NULL,
        breached       INTEGER NOT NULL,
        breach_time    REAL NOT NULL,
        position_costs TEXT NOT NULL,
        stop_loss_locked TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY (trade_date, account_id)
    );
    INSERT INTO daily_pnl (trade_date, account_id, realized_pnl, breached, breach_time, position_costs, stop_loss_locked)
        SELECT trade_date, 'default', realized_pnl, breached, breach_time, position_costs, stop_loss_locked FROM daily_pnl_v10;
    DROP TABLE daily_pnl_v10;
    """,
    # v12：position_cost_ledger 表（NetExposureGuard 自持久化 long+short 成本基准）.
    # 旧实现里全局 PositionCostLedger 的多头成本靠 DailyLossGuard._restore_from_db
    # "代管"回灌, 而**空头从不持久化** → 引擎重启后 NEG 空头未实现盈亏恒 0, 回撤硬限制
    # 对重启前空头睁眼瞎. 本表让 NEG 自己写穿 long+short, 启动自恢复, 解除对 DailyLoss
    # 的隐式耦合. 单行快照(ledger_id 固定 'global'), 跨日不重置 —— 持仓本就跨日存续,
    # 成本基准应随之存续(优于 daily_pnl 的按 trade_date 重置语义).
    """
    CREATE TABLE IF NOT EXISTS position_cost_ledger (
        ledger_id   TEXT PRIMARY KEY,    -- 固定 'global'(全局单例账本)
        long_costs  TEXT NOT NULL,       -- JSON {symbol: [[price_str, qty], ...]}
        short_costs TEXT NOT NULL,       -- JSON 同结构(空头基准, 重启恢复关键)
        seq         INTEGER NOT NULL DEFAULT 0,  -- 写入方单调序号(乱序写跳过, 见 NEG._flush_ledger_persist)
        updated_at  INTEGER NOT NULL
    );
    """,
    # v13：ai_approvals 表（AI 写工具审批队列跨进程共享, PR #663 遗留闭环）.
    # 背景: ``ai_tools.approvals.get_approval_queue()`` 旧实现是**进程级内存单例** →
    # AI 写工具在 HFT Engine 进程入队的 pending, web_monitor 进程(审批 UI 在那)的
    # 单例**看不到**(各进程各自内存) → AI 写工具审批闭环在四进程拓扑下断裂.
    # 本表让 ApprovalQueue 落 SQLite, HFT(提交 pending)与 web_monitor(审批/拒绝)
    # 经同一 hx_state.db 共享队列状态. 状态机: pending → approved/rejected/expired;
    # approved → executed/failed. ``args`` / ``result`` 存 JSON blob. id 为 uuid 主键.
    # 并发: 多进程读写靠 WAL + busy_timeout + ``BEGIN IMMEDIATE`` CAS(见 approvals.py
    # _SqliteApprovalStore.decide); 幂等: approve/reject 仅在 status=pending 时迁移.
    """
    CREATE TABLE IF NOT EXISTS ai_approvals (
        id            TEXT PRIMARY KEY,    -- uuid4().hex
        tool_name     TEXT NOT NULL,
        args          TEXT NOT NULL,       -- JSON: 工具参数
        requester     TEXT NOT NULL,       -- caller_role (trader / pm / admin / ai)
        source        TEXT NOT NULL,       -- InvocationSource (human / strategy / ai)
        reason        TEXT,
        created_at_ns INTEGER NOT NULL,
        expires_at_ns INTEGER,             -- NULL = 永不过期
        status        TEXT NOT NULL,       -- pending/approved/rejected/executed/failed/expired
        decided_by    TEXT,
        decided_at_ns INTEGER,
        decision_note TEXT,
        result        TEXT                 -- JSON: 真实工具调用返回 (NULL 表示未执行)
    );
    CREATE INDEX IF NOT EXISTS idx_ai_approvals_status ON ai_approvals(status);
    CREATE INDEX IF NOT EXISTS idx_ai_approvals_created ON ai_approvals(created_at_ns);
    """,
    # v14：backtest_jobs 增加 engine 列 (HIGH-08 修复, 2026-07-16).
    # 背景: research_worker (Qlib+LightGBM 文件队列路径) 与 extras.py /api/backtest/walkforward
    # (NT BacktestEngine 路径) 是两套并行系统, 都把状态写进 backtest_jobs 表, 但前端
    # walkforward 列表无法区分数据来源, 同 strategy_id 两条 walkforward 结果可能并存于
    # 不同存储, 用户混用 (Qlib IC vs NT sharpe) 会误判策略效果.
    # engine 列取值: 'nt' (NautilusTrader BacktestEngine 路径, 默认) 或
    # 'qlib' (research_worker 走 research.rolling_train/sweep_lgbm 的 Qlib+LightGBM 路径).
    # 旧数据全部按 'nt' 兜底 (与 extras.py 历史 job 来源一致).
    # 前端 walkforward 列表据此列做 engine 过滤器, 避免 NT/Qlib 结果混合展示.
    """
    ALTER TABLE backtest_jobs ADD COLUMN engine TEXT NOT NULL DEFAULT 'nt'
    """,
    # v15：实验分组/基线持久化 (L-27 修复, 2026-07-21).
    # 背景: _backtest_experiments / _backtest_baselines 长期为内存 dict, web 进程重启后
    # 全部丢失. 实验分组的 job_ids 列表 / 基线 strategy_id→baseline_job_id 映射都是
    # 用户耗时整理的元数据, 重启即丢对用户体验是显著回退. 落 SQLite 后可跨重启恢复.
    # 设计:
    # - backtest_experiments: id 主键 (uuid4().hex 32 字符), payload JSON 存完整 dict
    #   (含 name/operator/job_ids/created_at/updated_at), 与 backtest_jobs.payload 风格一致.
    # - backtest_baselines: strategy_id 主键 (一策略一条基线), job_id + operator + updated_at
    #   为独立列便于按 operator 过滤与按 strategy_id 查询.
    # - walkforward_task_state / grid_task_state (L-39 修复, 2026-07-21):
    #   持久化 _walkforward_tasks / _grid_tasks 的"任务元状态" (Python asyncio.Task 本身
    #   无法跨进程持久化, 但可记录 job_id + kind + last_status, 启动时据此识别孤儿并
    #   标记 FAILED). 现有 _cleanup_stale_walkforward_grid_jobs 已可识别 backtest_jobs 中
    #   的 PENDING/RUNNING walkforward/grid kind, 这两张表补充非 kind 字段的 task 级
    #   元信息 (如 cancel_requested / progress last seen), 用于支持未来"恢复"或"取消".
    """
    CREATE TABLE IF NOT EXISTS backtest_experiments (
        id          TEXT PRIMARY KEY,
        name        TEXT NOT NULL,
        operator    TEXT NOT NULL,
        created_at  INTEGER NOT NULL,
        updated_at  INTEGER NOT NULL,
        payload     TEXT NOT NULL  -- JSON: {id, name, job_ids, operator, created_at, updated_at, ...}
    );
    CREATE INDEX IF NOT EXISTS idx_backtest_exp_operator ON backtest_experiments(operator);

    CREATE TABLE IF NOT EXISTS backtest_baselines (
        strategy_id TEXT PRIMARY KEY,
        job_id      TEXT NOT NULL,
        operator    TEXT NOT NULL,
        updated_at  INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_backtest_baseline_operator ON backtest_baselines(operator);

    CREATE TABLE IF NOT EXISTS backtest_async_task_state (
        job_id      TEXT PRIMARY KEY,
        kind        TEXT NOT NULL,        -- 'walkforward' / 'grid' / 'backtest'
        status      TEXT NOT NULL,        -- 'PENDING' / 'RUNNING' / 'DONE' / 'FAILED' / 'CANCELLED'
        cancel_requested INTEGER NOT NULL DEFAULT 0,
        progress    REAL NOT NULL DEFAULT 0.0,
        last_event_at INTEGER NOT NULL,
        payload     TEXT NOT NULL DEFAULT '{}'
    );
    CREATE INDEX IF NOT EXISTS idx_bats_status ON backtest_async_task_state(status);
    CREATE INDEX IF NOT EXISTS idx_bats_kind ON backtest_async_task_state(kind);
    """,
    # v16: 每策略部署安全阈值表 (L-31 修复 2026-07-21)
    # 旧实现 _DEPLOY_MIN_WIN_RATE / _DEPLOY_MIN_SHARPE / _DEPLOY_MAX_DRAWDOWN
    # 在 extras.py 模块级硬编码, 高频/套利/趋势策略共用同一阈值, 无法按策略差异化.
    # 本表与 set_strategy_deploy_thresholds (extras.py) 配合, 启动期 _load_deploy_thresholds_from_db
    # 拉回内存 _DEPLOY_THRESHOLDS_BY_STRATEGY; 写穿由 set_strategy_deploy_thresholds 负责.
    """
    CREATE TABLE IF NOT EXISTS backtest_deploy_thresholds (
        strategy_id  TEXT PRIMARY KEY,
        min_win_rate  REAL NOT NULL,
        min_sharpe    REAL NOT NULL,
        max_drawdown  REAL NOT NULL,
        updated_at    INTEGER NOT NULL
    );
    """,
    # v17: 动态审计事件表 + 日度审计指标表 (B3 动态审计体系 2026-07-26)
    """
    CREATE TABLE IF NOT EXISTS audit_events (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        seq          INTEGER NOT NULL,
        ts_ns        INTEGER NOT NULL,
        process      TEXT NOT NULL DEFAULT '',
        trace_id     TEXT NOT NULL DEFAULT '',
        category     TEXT NOT NULL,
        event        TEXT NOT NULL,
        severity     TEXT NOT NULL DEFAULT 'INFO',
        payload      TEXT NOT NULL DEFAULT '{}',
        created_at_ms INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS idx_audit_events_seq ON audit_events(seq);
    CREATE INDEX IF NOT EXISTS idx_audit_events_ts ON audit_events(ts_ns);
    CREATE INDEX IF NOT EXISTS idx_audit_events_category ON audit_events(category, ts_ns);
    CREATE TABLE IF NOT EXISTS audit_daily_metrics (
        trade_date              TEXT NOT NULL,
        category                TEXT NOT NULL,
        event_count             INTEGER NOT NULL DEFAULT 0,
        warn_count              INTEGER NOT NULL DEFAULT 0,
        error_count             INTEGER NOT NULL DEFAULT 0,
        critical_count          INTEGER NOT NULL DEFAULT 0,
        cancel_rate             REAL NOT NULL DEFAULT 0.0,
        slippage_ewma_bps       REAL NOT NULL DEFAULT 0.0,
        reconcile_mismatch_count INTEGER NOT NULL DEFAULT 0,
        guard_breach_count      INTEGER NOT NULL DEFAULT 0,
        updated_at_ms           INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (trade_date, category)
    );
    """,
    # v18：账户锁定状态表 (2026-08-08 安全审计残余风险修复).
    # 替代 auth.py 中基于 JSON 文件的账户锁定落盘 — JSON 方案弱于 SQLite
    # (无事务/并发安全/原子性由 os.replace 兜底), 且与 JWT 撤销的 SQLite
    # 持久化不一致. 迁移到 SQLite 后 Web 进程重启锁定状态不丢, 与
    # jti_revoked 同一致.
    """
    CREATE TABLE IF NOT EXISTS account_lockout (
        username   TEXT PRIMARY KEY,
        fail_count INTEGER NOT NULL,
        last_ts    REAL NOT NULL    -- wall-clock Unix timestamp
    );
    """,
    # v19：broker_orders 增加 venue 维度（P0-A 恢复底座通用化，2026-08-09）.
    # 背景：崩溃恢复框架将从华鑫专属升级为 venue-agnostic（HUAXIN/XTQUANT/CTP
    # 共用同一恢复逻辑），恢复入口需按 venue 隔离加载未决订单，避免多柜台
    # 订单互相串扰。现有存量记录（仅华鑫写入）统一归到 HUAXIN。
    # 注：SQLite 的 ALTER TABLE ADD COLUMN 不支持 NOT NULL 无 DEFAULT，给
    # 默认 'HUAXIN' 保证存量行迁移后带合法 venue。
    """
    ALTER TABLE broker_orders ADD COLUMN venue TEXT NOT NULL DEFAULT 'HUAXIN';
    CREATE INDEX IF NOT EXISTS idx_broker_orders_venue ON broker_orders(venue);
    """,
    # v20：ai_approvals 增加 claimed_at_ns 列（FA-001 修复, 2026-08-16）.
    # 背景: claim_for_execution 领取执行时不落时间戳, reclaim_stale_executing
    # 以 decided_at_ns(人审时间)为锚 —— 批准后滞留超阈值的记录经 /execute 重试时,
    # 执行窗口内被任一进程 sweep 误回收, 配合 mark_executed 丢弃迟到真实结果,
    # 构成「回收 → UI 引导重试 → 第二次真实下单」链。领取时间落列后,
    # 孤儿回收以领取时间为锚; 可空无默认值, 存量行 NULL 由读取方退化为旧锚.
    """
    ALTER TABLE ai_approvals ADD COLUMN claimed_at_ns INTEGER
    """,
    # v21：DROP engine_positions 死表（SED-R2F-211, 2026-08-17）.
    # v6（2026-04-28）建表后 2d59df4fc（2026-05-04 仓位守卫重构为 NT 权威
    # 仓位源）删除全部读写，表定义残留 3.5 个月（全库零 SQL 消费方）。
    # 旧库重放迁移不受影响（v6 建表语句保留，v21 收尾清理）。
    """
    DROP TABLE IF EXISTS engine_positions;
    """,
    # v22：EPG 当日今买量完整性。与局部成交写回同事务，重启不得洗掉恢复失败。
    """
    CREATE TABLE IF NOT EXISTS engine_today_buy_incomplete (
        trade_date TEXT PRIMARY KEY
    );
    """,
]


class _ThreadConnHolder:
    """线程退出时关闭连接并从池登记表摘除（sqlite3.Connection 不能弱引用）。"""

    __slots__ = ("_alive", "conn", "pool")

    def __init__(self, conn: sqlite3.Connection, pool: _ConnectionPool) -> None:
        self.conn = conn
        self.pool = pool
        self._alive = True

    def detach(self) -> None:
        self._alive = False

    def __del__(self) -> None:
        if not self._alive:
            return
        self._alive = False
        conn = self.conn
        pool = self.pool
        conn.close()
        pool._forget_conn(conn)


# 峰值负载审计 PL-6 (2026-09-28): SQLite 锁等待可观测的计时代理。
_SLOW_EXECUTE_MS = 50.0

# close() 等待句柄空闲的上限（秒）。超过即**放弃跨线程强关**、交由属主线程释放：
# 强关正在被使用的句柄会段错误，无上限等待则会把 close 变成挂死（两者都实测过）。
_CLOSE_HANDLE_WAIT_SEC = 1.0


class _LockedCursor:
    """让游标的每次操作都与所属连接共用句柄锁。"""

    __slots__ = ("_connection", "_cursor", "_handle_lock")

    def __init__(self, cursor: Any, handle_lock: threading.RLock, connection: Any) -> None:
        self._cursor = cursor
        self._handle_lock = handle_lock
        self._connection = connection

    def _call(self, name: str, *args: Any, **kwargs: Any) -> Any:
        with self._handle_lock:
            result = getattr(self._cursor, name)(*args, **kwargs)
        return self if result is self._cursor else result

    def __getattr__(self, name: str) -> Any:
        # 游标的 connection 属性不能暴露底层连接，否则会绕过句柄闸。
        if name == "connection":
            return self._connection
        attr = getattr(self._cursor, name)
        if not callable(attr):
            return attr
        return lambda *args, **kwargs: self._call(name, *args, **kwargs)

    def __iter__(self) -> _LockedCursor:
        return self

    def __next__(self) -> Any:
        with self._handle_lock:
            return next(self._cursor)


class _SlowExecuteTrackingConn:
    """包住 sqlite3.Connection 的轻量计时代理（PL-6）+ 句柄互斥闸（D-4）。

    只对 ``execute`` / ``executemany`` / ``commit`` 计时（python sqlite3 不暴露
    busy 回调，>50ms 的执行耗时是锁等待/busy 重试的可观测代理 —— SPEC §5.2
    「SQLite 锁等待」信号的引擎侧数据源）；其余属性按需透传（__getattr__）。
    开销：每次被计时调用两个 perf_counter（~百纳秒级），相对语句执行可忽略。
    指标写入走 metric_helper（registry 未启动时静默）。

    **句柄互斥闸（D-4，2026-10-08）**：连接以 ``check_same_thread=False`` 建立
    （见 ``_ConnectionPool._open``），CPython 的线程归属校验因此被关闭；而
    ``_ConnectionPool.close_all()`` 会从**调用方线程**关闭**其他线程**正在使用的
    连接。``Connection.close()`` 与 ``execute()`` 都在 C 层释放 GIL，且 close 结束后
    把 ``self->db`` 置 NULL —— 两者并发即 use-after-free / NULL 解引用，进程级
    ``0xC0000005``（L3 全量轮 pytest-5b/5c 整批死亡、junit 缺席）。
    ``sqlite3.threadsafety==3`` 只保证 SQLite 内部串行，**不覆盖 CPython 这一层**。
    故所有触及句柄的调用一律持 ``_handle_lock``，使「关闭」与「使用」不可能并发。

    游标返回值会包装为 ``_LockedCursor``，其 ``fetch*``、迭代和其他方法调用也持有同一
    把闸；游标的 ``connection`` 属性回指本代理，不能绕过句柄保护。
    """

    __slots__ = ("_closed", "_conn", "_handle_lock")

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        # RLock 而非 Lock：同线程重入不得自锁（经 __getattr__ 透传注册的 sqlite 回调
        # 可能在持闸期间再摸同一代理）。实测无争用时 RLock 与 Lock 同价
        # （0.314 vs 0.313 us/op，1e6 次空临界区），故取更稳的一侧。
        self._handle_lock = threading.RLock()
        self._closed = False

    def _timed(self, op: str, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        t0 = time.perf_counter()
        try:
            with self._handle_lock:
                result = fn(*args, **kwargs)
                return self._wrap_cursor(result)
        finally:
            duration_ms = (time.perf_counter() - t0) * 1000.0
            if duration_ms > _SLOW_EXECUTE_MS:
                try:
                    from my_trader_pkg.adapters.common.metric_helper import (
                        record_sqlite_slow_execute,
                    )

                    record_sqlite_slow_execute(op, duration_ms)
                except Exception:
                    # 观测路径绝不拖垮持久化；真日志留痕（exc_info），不裸 pass
                    logger.debug("sqlite 慢查询观测上报失败(忽略继续)", exc_info=True)

    def execute(self, sql: str, parameters: tuple = ()) -> Any:
        return self._timed("execute", self._conn.execute, sql, parameters)

    def executemany(self, sql: str, seq_of_parameters: Sequence[tuple]) -> Any:
        return self._timed("executemany", self._conn.executemany, sql, seq_of_parameters)

    def commit(self) -> Any:
        return self._timed("commit", self._conn.commit)

    def _wrap_cursor(self, result: Any) -> Any:
        if isinstance(result, sqlite3.Cursor):
            return _LockedCursor(result, self._handle_lock, self)
        return result

    def cursor(self, *args: Any, **kwargs: Any) -> Any:
        with self._handle_lock:
            result = self._conn.cursor(*args, **kwargs)
        return self._wrap_cursor(result)

    def _is_closed(self) -> bool:
        """独立查询关闭标志：并发 close 等待锁期间状态可能变化，调用方需重查。"""
        return self._closed

    def close(self) -> Any:
        """幂等关闭；句柄在用则**不跨线程强关**（D-4）。

        ``_closed`` 标志把「句柄只被真关一次」变成本类自己的不变量，不依赖 CPython
        行为：串行二次 ``Connection.close()`` 在 3.12.13 上实测已幂等（返回 None、
        不抛），但那是实现细节；**并发**二次 close 才是致命的 —— 两线程都先过
        ``check_connection``（``db != NULL``）再各自释放 GIL 调 ``sqlite3_close_v2()``
        同一句柄 ⇒ 双重释放。``_ThreadConnHolder.__del__``（属主线程退出）与
        ``close_all()``（任意线程）本就会撞同一个连接，故此处必须自己收口。
        """
        if self._closed:
            return None
        if not self._handle_lock.acquire(timeout=_CLOSE_HANDLE_WAIT_SEC):
            # 属主线程正在句柄内（backup() / 长事务 / busy 等待）。此处的正确动作是
            # **不关**：close_all() 已递增 _generation，属主下次 get() 会自行丢弃并
            # 关闭本连接；属主线程退出时 _ThreadConnHolder.__del__ 兜底。
            logger.warning("[persistence] sqlite 句柄在用，跳过跨线程关闭（交由属主线程释放）")
            return None
        try:
            if self._is_closed():
                return None
            self._closed = True
            return self._conn.close()
        finally:
            self._handle_lock.release()

    # G6 审计 C-3（2026-10-01）：CPython 对 ``with`` 的特殊方法按**类型**查找
    # （``_PyType_Lookup``），实例级 ``__getattr__`` 不参与 ⇒ 未显式定义时
    # ``with pool.get():`` 抛 TypeError（``get()`` 声称返回 sqlite3.Connection，
    # 事务块是其文档化核心用法）。两方法各一行委托真连接。
    def __enter__(self) -> Any:
        with self._handle_lock:
            self._conn.__enter__()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Any:
        # 退出 with 会 commit/rollback，同样触及句柄 ⇒ 同受互斥闸约束。
        with self._handle_lock:
            return self._conn.__exit__(exc_type, exc, tb)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._conn, name)
        if not callable(attr):
            return attr
        # 透传出去的可调用物（rollback / executescript / backup / cursor …）同样
        # 会在 C 层释放 GIL 操作句柄，必须一并纳入互斥闸，否则闸只堵住了 execute。
        lock = self._handle_lock

        def _guarded(*args: Any, **kwargs: Any) -> Any:
            with lock:
                result = attr(*args, **kwargs)
            return self._wrap_cursor(result)

        return _guarded


class _ConnectionPool:
    """每线程一份独立 sqlite3 连接.

    ``migrate_fn`` 可以传一个不接收返回值的回调，在每个线程拿到首个连接时
    被调用一次（由 ``_init_lock`` 串行化），用来跑各自模块的 schema 迁移；
    不传则默认走本模块的 ``_migrate_state_schema``（algo_orders / backtest_jobs /
    conditional_orders / daily_pnl / tca_records / attribution_snapshots）.

    背景：原本 ``EngineSnapshot`` 在自身里直接 ``sqlite3.connect`` + 手抄 PRAGMA，
    既不是线程安全也没复用 ``busy_timeout`` / ``foreign_keys=ON`` 等护栏；
    把池抽出来允许 schema 注入后两边共用.
    """

    def __init__(
        self,
        path: Path,
        *,
        migrate_fn: Callable[[sqlite3.Connection], None] | None = None,
    ) -> None:
        self._path = path
        self._local = threading.local()
        self._init_lock = threading.Lock()
        self._migrated = False
        self._migrate_fn = migrate_fn if migrate_fn is not None else _migrate_state_schema
        self._all_conns: list[sqlite3.Connection] = []
        self._all_conns_lock = threading.Lock()
        self._generation = 0

    def _open(self) -> sqlite3.Connection:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if sys.platform.startswith("linux"):
            with contextlib.suppress(OSError):
                self._path.parent.chmod(0o700)
        # A-16 收敛 (2026-05-09): sqlite busy_timeout 走 ConfigManager 单源.
        from my_trader_pkg.configs.execution_config import execution_config as _exec_cfg

        conn = sqlite3.connect(
            str(self._path),
            isolation_level=None,  # autocommit；显式用 BEGIN/COMMIT
            check_same_thread=False,  # 我们自己保证 per-thread
            # NOTE: connect(timeout=...) 被 PRAGMA busy_timeout 覆盖，此处仅保留兼容性
            timeout=_exec_cfg.persistence_sqlite_busy_timeout(),
        )
        conn.row_factory = sqlite3.Row
        # T-05 (2026-09-24, P0 七件套): journal_mode 查询先行。
        #
        # 事故背景: ``PRAGMA journal_mode=WAL`` 是**写操作** —— 当另一进程正持
        # 有该库的写锁 (WAL checkpoint / BEGIN IMMEDIATE) 时会失败并抛
        # ``database is locked``, 被上层当作持久错误 fail-fast。
        # 修复: 先**只读**查询当前 mode (``PRAGMA journal_mode`` 无参 = 读)，
        # 已是 WAL 则完全跳过设置 —— 避免无谓抢锁; 仅在非 WAL 时才尝试设置。
        # 设 WAL 仍失败时不在此处崩 (留给 busy_timeout 兜底 + 上层重试)。
        # Windows 上子进程被强制终止后，SQLite 文件句柄释放存在短暂竞态；
        # 此时首次只读 PRAGMA 可能返回 transient ``disk I/O error``。仅对
        # 明确的瞬态锁/IO 错误做有界退避，其他数据库错误仍立即失败，保持
        # 恢复链 fail-closed。
        _cur_mode = None
        for _attempt in range(5):
            try:
                _cur_mode = conn.execute("PRAGMA journal_mode").fetchone()
                break
            except sqlite3.OperationalError as exc:
                _message = str(exc).lower()
                _transient = (
                    "disk i/o error" in _message
                    or "database is locked" in _message
                    or "database table is locked" in _message
                )
                if not _transient or _attempt == 4:
                    raise
                time.sleep(0.05 * (2**_attempt))
        _cur_mode_name = str(_cur_mode[0]).lower() if _cur_mode else ""
        if _cur_mode_name != "wal":
            conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute(  # nosemgrep —— PRAGMA 不支持 ? 绑定, int() 包裹防注入 (P1-4 审计确认)
            f"PRAGMA busy_timeout={int(_exec_cfg.persistence_sqlite_busy_timeout() * 1000)}"
        )
        # P1-4 审计确认: SQLite PRAGMA 不支持 ? 参数化, 但 int() 包裹已足够;
        # 现有模式安全. 若新增 PRAGMA 调用请延续 int() 包装模式.
        if sys.platform.startswith("linux"):
            with contextlib.suppress(OSError):
                self._path.chmod(0o600)
        # 峰值负载审计 PL-6 (2026-09-28): SQLite 锁等待可观测 —— 计时代理包住
        # execute/executemany/commit，超 50ms 计数 + 最大值 gauge（S02 DB 争用
        # 场景的证据源；python sqlite3 不暴露 busy 回调，慢执行=锁等待的代理口径）。
        proxy = _SlowExecuteTrackingConn(conn)
        with self._all_conns_lock:
            # 计时代理经 __getattr__ 全量转发（鸭子同形），类型层按 Connection 近似
            self._all_conns.append(cast("sqlite3.Connection", proxy))
        return cast("sqlite3.Connection", proxy)

    def get(self) -> sqlite3.Connection:
        if getattr(self._local, "generation", None) != self._generation:
            old_conn = getattr(self._local, "conn", None)
            if hasattr(self._local, "holder"):
                self._local.holder.detach()
                del self._local.holder
            if hasattr(self._local, "conn"):
                del self._local.conn
            # close_all() 可能因句柄忙而跳过本线程连接。现在属主到达安全的换代边界，
            # 必须先关旧句柄，再打开替代连接。
            if old_conn is not None:
                with contextlib.suppress(Exception):
                    old_conn.close()
                self._forget_conn(old_conn)
        if not hasattr(self._local, "conn"):
            while True:
                with self._all_conns_lock:
                    generation = self._generation
                conn = self._open()
                with self._all_conns_lock:
                    if generation == self._generation:
                        self._local.conn = conn
                        self._local.generation = generation
                        self._local.holder = _ThreadConnHolder(conn, self)
                        break
                # 建连期间发生清池：该句柄属于旧代，不能贴上新代号继续缓存。
                # 关闭在登记锁外执行，避免与句柄锁形成反向锁序。
                with contextlib.suppress(Exception):
                    conn.close()
                self._forget_conn(conn)
            with self._init_lock:
                if not self._migrated:
                    try:
                        self._migrate_fn(self._local.conn)
                        self._migrated = True
                    except Exception as e:
                        # BUG-003 修复 (GLM-5.1 审计 2026-06-15): 迁移失败后清理
                        # _local.conn，使下次 get() 重新走连接创建+迁移路径。
                        with contextlib.suppress(Exception):
                            self._local.conn.close()
                        self._forget_conn(self._local.conn)
                        del self._local.conn
                        if hasattr(self._local, "holder"):
                            del self._local.holder
                        logger.error(f"[persistence] schema migration failed: {e}")
                        raise
        return self._local.conn

    def _forget_conn(self, conn: sqlite3.Connection) -> None:
        with self._all_conns_lock:
            for i, existing in enumerate(self._all_conns):
                if existing is conn:
                    del self._all_conns[i]
                    return

    def close(self) -> None:
        if hasattr(self._local, "conn"):
            try:
                conn = self._local.conn
                conn.close()
                self._forget_conn(conn)
            finally:
                del self._local.conn
                if hasattr(self._local, "holder"):
                    self._local.holder.detach()
                    del self._local.holder

    def close_all(self) -> None:
        """关闭所有线程持有的连接（换 DB 路径 / 测试重置）。

        D-4（2026-10-08）：这里登记的连接**多数属于其他线程**，而跨线程关正在使用的
        sqlite 句柄会段错误（0xC0000005）。实际关闭动作已下放到
        ``_SlowExecuteTrackingConn.close()`` 的句柄互斥闸：某句柄正被其属主线程使用时，
        该次 close 会**跳过**（只记 warning），由属主线程在换代（``_generation``）后自行
        释放。⇒ 本方法返回**不再保证**所有旧句柄都已关闭；调用方不得据此断言
        「旧库文件已无任何打开句柄」。
        """
        with self._all_conns_lock:
            self._generation += 1
            conns = list(self._all_conns)
            self._all_conns.clear()
        for conn in conns:
            conn.close()
        if hasattr(self._local, "holder"):
            self._local.holder.detach()
            del self._local.holder
        if hasattr(self._local, "conn"):
            del self._local.conn

    def release(self) -> None:
        """归还本线程连接：**留在本线程缓存供下次 `get()` 复用**（P1-01，2026-09-25 平台总谱 §2）。

        旧语义（2026-09-25 前）= ``close()`` + 清缓存 ⇒ 下次 ``get()`` **新建连接**并**重放全部
        PRAGMA**（``journal_mode`` / ``synchronous`` / ``foreign_keys`` / ``busy_timeout``）。
        其中 ``journal_mode`` 是**写操作、需短暂排他** ⇒ 「高频取用-归还」被放大成写锁争用，
        正是 SPEC §3.2-4 记的那台**放大器**（配合 busy_timeout 未获即 ``database is locked``）。

        新语义 = **干净连接留在缓存**（`get()` 直接复用 ⇒ 零 PRAGMA 重放）。仅在以下情形真关闭：
        ① 连接**处于未结束事务**（``in_transaction``）—— 归还带事务的连接会把事务泄漏给下个使用者；
        ② 连接已失效/异常（``sqlite3.Error``）；
        ③ 池已**换代**（``_generation`` 变化，说明 `close_all()` 已经处理过旧连接）。
        判不了就关（**fail-closed 到关闭**）：放弃复用只损失性能，不会损失正确性。

        **契约变更（显式声明）**：``release()`` 后**同一线程**再 ``get()`` 得到**同一连接对象**；
        需要「拿全新连接」请用 ``close()`` / ``reset_pool_for_tests()``。
        钉子 ``test_coverage_tier2_persistence_r2.py::test_pool_release_and_reget`` 钉的正是**旧**语义，
        本 PR 已同步改写为钉**新**语义（并另钉「换代必换连接」）。
        """
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is None:
            return
        if getattr(self._local, "generation", None) != self._generation:
            self.close()  # 换代：交由 close() 统一清理
            return
        try:
            dirty = bool(conn.in_transaction)
        except sqlite3.Error:
            dirty = True
        if dirty:
            self.close()


def _migrate_state_schema(conn: sqlite3.Connection) -> None:
    """``hx_state.db`` 默认 schema 迁移（algo_orders / backtest_jobs / ...）.

    跨进程并发：每一步在 ``BEGIN IMMEDIATE`` 写锁内复读 ``user_version``，
    以库内实际版本为准推进；版本只前进不回拨。发现已被其他连接推进时回滚本步，
    从库内实际版本重新进入本函数（含高版本拒启判定）。
    """
    cur = conn.execute("PRAGMA user_version")
    current = int(cur.fetchone()[0])
    if current > SCHEMA_VERSION:
        logger.critical(
            "数据库 schema version (%d) 高于本端代码 version (%d)，可能不兼容",
            current,
            SCHEMA_VERSION,
        )
        # Composer-2.5 审计 BUG-P02 (2026-06-19):仅 critical 日志不拒启 = fail-open。
        # 新版 db 回滚旧代码时,旧代码会按旧 schema 静默读写资金相关表
        # (daily_pnl / conditional_orders / nav_snapshots / tca_records),轻则
        # OperationalError、重则按旧列定义写出语义错误的资金数据。改为 fail-closed
        # 拒绝启动;仅当运维确认根因后显式 MT_ALLOW_SCHEMA_DOWNGRADE=1 才降级为告警放行。
        from my_trader_pkg.env_utils import env_bool

        if not env_bool("MT_ALLOW_SCHEMA_DOWNGRADE", False):
            raise RuntimeError(
                f"数据库 schema version ({current}) 高于代码 SCHEMA_VERSION "
                f"({SCHEMA_VERSION})，拒绝以旧代码打开更高版本数据库(fail-closed)。"
                "确认兼容性后可设 MT_ALLOW_SCHEMA_DOWNGRADE=1 强制降级放行。"
            )
    resume_from: int | None = None
    for ver in range(current, SCHEMA_VERSION):
        logger.info(f"[persistence] migrating schema {ver} → {ver + 1}")
        # 关键：sqlite3 的 executescript 会在脚本开头隐式 COMMIT 任何已开启的
        # 事务，并且对脚本中每个语句以"独立提交"语义执行（autocommit
        # isolation_level=None 时尤其明显）.这意味着"BEGIN; ... COMMIT;"
        # 包裹的迁移并非原子 —— 中间一条 DDL 失败时已 CREATE 的表会留下，
        # 而 PRAGMA user_version 也可能在 DDL 失败前被先行设置.
        # 改用 BEGIN IMMEDIATE + 顺序 conn.execute()，最后再写 user_version，
        # 确保失败可由 ROLLBACK 真正复原（SQLite DDL 在事务内是可回滚的）.
        try:
            conn.execute("BEGIN IMMEDIATE")
            # 跨进程并发首建（2026-11-26 门禁随机红 duplicate column stop_loss_locked）：
            # 循环起点的 ``current`` 是锁外读的，可能已被其他进程推进。取到写锁后
            # 必须以库内实际版本为准：已被推进就回滚本步、从实际版本重新进入，否则后到者
            # 会重放 v1–v6 把版本逐步回拨，再在 v7 的 ALTER ADD COLUMN 撞重复列，库永久打不开。
            live = int(conn.execute("PRAGMA user_version").fetchone()[0])
            if live > ver:
                conn.execute("ROLLBACK")
                resume_from = live
                break
            if live < ver:
                raise RuntimeError(
                    f"数据库 schema version 在迁移中由 v{ver} 回退到 v{live}，"
                    "拒绝继续迁移(fail-closed)，请人工核查库状态"
                )
            stmts = [
                s.strip()
                for s in _MIGRATIONS[ver].split(";")
                if s.strip() and not s.strip().startswith("--")
            ]
            for stmt in stmts:
                conn.execute(stmt)
            # user_version 必须在 COMMIT 之前写入，否则 DDL 已落盘但版本号
            # 仍是旧值，重启会重放迁移；v7 这种 ALTER TABLE ADD COLUMN
            # 重放会因列已存在而抛 OperationalError.
            conn.execute(  # nosemgrep —— PRAGMA 不支持 ? 绑定, ver 为内部迁移版本整数
                f"PRAGMA user_version = {ver + 1}"
            )
            conn.execute("COMMIT")
            logger.info(
                f"[persistence] migration {ver}→{ver + 1} committed (%d stmts)",
                len(stmts),
            )
        except Exception:
            logger.error(f"[persistence] migration {ver}→{ver + 1} failed, rolling back")
            try:
                conn.execute("ROLLBACK")
            except Exception:
                logger.exception(
                    f"[persistence] ROLLBACK failed for migration {ver}→{ver + 1}, "
                    "database may be in inconsistent state"
                )
            raise
    if resume_from is not None:
        logger.info(f"[persistence] schema 已由其他连接推进到 v{resume_from}，从该版本续迁")
        _migrate_state_schema(conn)
        return
    if current < SCHEMA_VERSION:
        logger.info(f"[persistence] schema 已升级到 v{SCHEMA_VERSION}")


_pool: _ConnectionPool | None = None
_pool_lock = threading.Lock()


def get_pool() -> _ConnectionPool:
    global _pool
    current_path = _resolved_db_path()
    with _pool_lock:
        if _pool is not None and _pool._path != current_path:
            _pool.close_all()
            _pool = None
        if _pool is None:
            _pool = _ConnectionPool(current_path)
            _warn_plaintext_state_db(current_path)
    # P2-16: 在频繁调用的 get_pool() 中检查信号触发的备份请求。
    # P-02 修复（2026-09-15 持久化审计）: 原实现在调用方线程上同步执行整库备份
    # （315MB 级 → 秒到分钟），get_pool() 有 116 个调用点（订单回报 / 条件单批量
    # 写 / NAV / TCA 均为热路径），SIGUSR1 后第一个摸到 DB 的业务线程会被整体
    # 阻塞。改为清标志 + 后台 daemon 线程执行（单飞见 DatabaseMaintenance.backup）。
    if _backup_requested.is_set():
        _backup_requested.clear()
        _spawn_backup_thread()
    return _pool


def _spawn_backup_thread() -> threading.Thread:
    """信号触发的备份在后台线程执行，热路径零阻塞（P-02）。"""

    def _run() -> None:
        try:
            dest = DatabaseMaintenance.backup()
            if dest is not None:
                logger.info("[persistence] 信号触发的即时备份已完成: %s", dest)
            else:
                logger.warning("[persistence] 信号触发的即时备份未完成（失败或被单飞保护跳过）")
        except Exception:
            logger.exception("[persistence] 信号触发的即时备份失败")

    t = threading.Thread(target=_run, daemon=True, name="sqlite-signal-backup")
    t.start()
    return t


def _warn_plaintext_state_db(db_path: Path) -> None:
    """M-08: 生产环境若 SQLite 无加密则告警."""
    try:
        from my_trader_pkg.env_utils import env_bool, env_truthy_strict_one
    except ImportError:
        return  # 早期启动 env_utils 可能还不可用，跳过
    # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
    if not env_truthy_strict_one("MT_LIVE_TRADING_ALLOW"):
        return
    if env_bool("MT_STATE_DB_SUPPRESS_PLAINTEXT_WARNING", False):
        return
    # B4 收敛 (2026-07-14): MT_SECURITY_STATE_DB_KEY 直读迁 ConfigManager schema 单源.
    # 延迟导入 configs.get_config 防止 persistence 模块加载期循环依赖;
    # ConfigManager 不可用时 db_key="" → 触发明文告警 (fail-loud, 安全方向),
    # 不回退 env 直读以保持单源收敛.
    try:
        from my_trader_pkg.configs import get_config

        db_key = get_config().get_str("security.state_db_key").strip()
    except Exception:
        db_key = ""
    if db_key:
        return  # 已配置加密密钥
    logger.warning(
        "[M-08] 生产环境 (MT_LIVE_TRADING_ALLOW=1) SQLite 数据库 %s "
        "以明文存储全部持仓成本/盈亏/NAV/TCA 等敏感交易数据. "
        "建议: (1) 为数据目录设置操作系统级加密 (LUKS/VeraCrypt); "
        "或 (2) 配置 MT_SECURITY_STATE_DB_KEY 启用 sqlcipher 加密 (需 sqlcipher3 包). "
        "设置 MT_STATE_DB_SUPPRESS_PLAINTEXT_WARNING=1 可抑制此告警.",
        str(db_path),
    )


def warmup_state_db() -> bool:
    """**启动期 DB 预热单点**（P1-03，2026-09-25 平台总谱 §2）。

    为什么需要：装配期多个 guard / Repo 各自**惰性** ``get_pool().get()`` —— 谁先调谁
    触发 ``_open()`` ＋ 一次性 ``schema`` 迁移（其中 ``PRAGMA journal_mode`` 属需短暂
    排他的写）。**并发首开 ＋ 并发迁移**正是 SPEC 记录的「启动期 SQLite 写锁风暴」窗口
    （``MC启动编排重设计_SPEC_20260924.md`` §3.2-4；现场串 ``database is locked`` →
    ``FATAL: edition``）。本函数把「首开 ＋ 迁移」收敛到**调用方线程的单点**，
    之后才放并发取用。

    **失败语义 = fail-soft**：预热本身**不得**成为新的启动阻断点 —— 失败只记 ERROR
    并返回 ``False``；真正的 fail-closed 判定仍由 guard 层的既有分级负责（SPEC §3.5
    「不可把 fail-closed 借用重试降级为 fail-open」）。

    返回：``True`` = 池已建且迁移已完成（后续并发 ``get()`` 直接复用）。
    """
    try:
        get_pool().get()
    except Exception as e:
        # 宽泛捕获是**有意**的 fail-soft 兜底（预热绝不允许成为新的启动阻断点）——
        # 该惯用法由 pyproject `[tool.ruff.lint] ignore` 的 BLE001 码全局豁免
        # （2026-08-09 收口），故此处**不需要**行内豁免注释：它只会给棘轮
        # `python_noqa` 记一笔无意义债务（per_file=locked ⇒ 未登记文件不得新增）。
        # ⚠ 本注释刻意不写出「井号+noqa+冒号+码」的字面形态 —— 那种文本会被 ruff 当
        # 真指令解析（Invalid noqa directive 警告），也会被棘轮的 noqa 正则**照数**。
        logger.error("[persistence] 启动期 DB 预热失败（fail-soft，不阻断启动）: %r", e)
        return False
    logger.info("[persistence] 启动期 DB 预热完成（单点）: %s", _resolved_db_path())
    return True


def reset_pool_for_tests(path: Path | None = None) -> _ConnectionPool:
    """单测里切换 DB 文件用.生产不用."""
    global _pool, _cond_order_batch_stopped
    # 先停批量写线程，再关连接，避免 flush 线程与 close_all 抢同一 sqlite 句柄 SIGSEGV。
    flush_conditional_orders()
    # C16 (2026-09-15): 防御性重置批量模式 —— stopped 只应约束解释器收尾窗口
    # (atexit 后), 不影响 reset 后新测试用例的批量写路径.
    _cond_order_batch_stopped = False
    with _pool_lock:
        if _pool is not None:
            _pool.close_all()
        _pool = _ConnectionPool(path or _resolved_db_path())
    return _pool


def make_connection_pool(path: Path) -> _ConnectionPool:
    """为指定 DB 文件创建一个**独立**连接池(不影响全局单例 ``_pool``).

    用途: 让需要独立连接到同一 ``hx_state.db`` 的组件各自持有连接, 复用统一
    PRAGMA(WAL / busy_timeout / foreign_keys)与 schema 迁移. 典型场景是跨进程
    审批队列(``ai_tools.approvals.ApprovalQueue``)的多实例 / smoke 验证:
    同一进程内构造两个指向同一文件的 ``ApprovalQueue`` 时, 各自持独立连接以
    忠实模拟"两个进程经 SQLite 互见"(WAL 下读总能看到对端已 COMMIT 的写).

    生产里 HFT / web_monitor 各为独立进程, 直接用全局 :func:`get_pool` 即可
    (各进程一个池一份连接), 无需本工厂.
    """
    return _ConnectionPool(Path(path))


# ---------------------------------------------------------------------------
# Repo: algo_orders
# ---------------------------------------------------------------------------


class AlgoOrderRepo:
    """``id``-keyed 算法单状态."""

    @staticmethod
    def upsert(record: dict[str, Any]) -> None:
        algo_id = str(record["id"])
        conn = get_pool().get()
        conn.execute(
            "INSERT INTO algo_orders(id, status, symbol, side, total_qty, updated_at, payload) "
            "VALUES (?, ?, ?, ?, ?, strftime('%s','now')*1000, ?) "
            "ON CONFLICT(id) DO UPDATE SET "
            "status=excluded.status, payload=excluded.payload, updated_at=excluded.updated_at",
            (
                algo_id,
                str(record.get("status", "UNKNOWN")),
                str(record.get("symbol", "")),
                str(record.get("side", "")),
                int(record.get("total_qty", 0)),
                # P-04（2026-09-15 持久化审计）: BE-17/BE-19 同型缺口 —— 算法单
                # payload 此前裸 json.dumps（allow_nan=True），NaN/±inf 产生非标准
                # token 落库（前端严格 parser 拒绝）。统一切 _dumps_strict。
                _dumps_strict(record),
            ),
        )

    @staticmethod
    def delete(algo_id: str) -> None:
        get_pool().get().execute("DELETE FROM algo_orders WHERE id=?", (algo_id,))

    @staticmethod
    def load_all() -> dict[str, dict[str, Any]]:
        rows = (
            get_pool()
            .get()
            .execute("SELECT id, payload FROM algo_orders ORDER BY updated_at")
            .fetchall()
        )
        result: dict[str, dict[str, Any]] = {}
        for r in rows:
            try:
                result[r["id"]] = json.loads(r["payload"])
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning("AlgoOrderRepo.load_all JSON 解析失败 (id=%s): %s", r["id"], e)
        return result

    @staticmethod
    def load_active() -> dict[str, dict[str, Any]]:
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT id, payload FROM algo_orders WHERE status IN ('RUNNING','PAUSED') ORDER BY updated_at"
            )
            .fetchall()
        )
        result: dict[str, dict[str, Any]] = {}
        for r in rows:
            try:
                result[r["id"]] = json.loads(r["payload"])
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning("AlgoOrderRepo.load_active JSON 解析失败 (id=%s): %s", r["id"], e)
        return result


# ---------------------------------------------------------------------------
# Repo: backtest_jobs
# ---------------------------------------------------------------------------


class BacktestJobRepo:
    @staticmethod
    def _validate_payload(payload: dict[str, Any], job_id: str) -> dict[str, Any]:
        """存储边界只校验执行者原件；旧记录须先离线转换。"""
        from my_trader_pkg.adapters.backtest_reproducibility import validate_job_manifest

        if not isinstance(payload, dict):
            raise ValueError("backtest payload must be an object")
        manifest = payload.get("job_manifest")
        if not isinstance(manifest, dict):
            raise ValueError("backtest job_manifest missing; offline migration required")
        validate_job_manifest(manifest, result=payload)
        if manifest["run_id"] != job_id:
            raise ValueError("backtest job_manifest run_id differs from job_id")
        if payload.get("engine") is not None and payload["engine"] != manifest["engine"]:
            raise ValueError("backtest engine differs from job_manifest")
        return manifest

    @staticmethod
    def upsert_job(job: dict[str, Any]) -> None:
        job_id = str(job["job_id"])
        manifest = BacktestJobRepo._validate_payload(job, job_id)
        engine = str(manifest["engine"])
        # AUDIT-2026-07-17-R3 BE-19 修复: BE-17 sibling. upsert_job 旧实现用默认
        # allow_nan=True 直接 json.dumps(job), job dict 可含 NaN/±inf (ipc_bridge
        # _ingest_backtest 推回的 merged: metrics.sharpe=NaN / profit_factor=inf /
        # segments[].oos_metrics.calmar_ratio=inf). 写入 payload 列的 JSON 含
        # 'NaN'/'Infinity' 非标准 token, 前端 GET /api/backtest/jobs → fetch().json()
        # 严格 parser 拒绝 → 任务列表白屏. BE-17 修了 upsert_result, upsert_job 漏修.
        # 先 _sanitize_for_json 递归把 NaN/±inf 替换为 None, 再用 allow_nan=False
        # 强制严格模式 (双保险, sanitize 万一漏过 allow_nan=False 兜底).
        payload_json = _dumps_strict(job)
        BacktestJobRepo._validate_payload(json.loads(payload_json), job_id)
        conn = get_pool().get()
        conn.execute(
            "INSERT INTO backtest_jobs(job_id, status, strategy_id, symbol, created_at, updated_at, payload, engine) "
            "VALUES (?, ?, ?, ?, ?, strftime('%s','now')*1000, ?, ?) "
            "ON CONFLICT(job_id) DO UPDATE SET "
            "status=excluded.status, payload=excluded.payload, "
            "engine=excluded.engine, updated_at=excluded.updated_at",
            (
                job_id,
                str(job.get("status", "PENDING")),
                str(job.get("strategy_id", "")),
                str(job.get("symbol", "")),
                int(job.get("created_at", 0)),
                payload_json,
                engine,
            ),
        )

    @staticmethod
    def upsert_result(job_id: str, result: dict[str, Any]) -> None:
        BacktestJobRepo._validate_payload(result, job_id)
        # AUDIT-2026-07-17-R2 BE-17 修复: 旧实现用默认 allow_nan=True, 含 NaN/inf
        # 的 result dict 产生 'NaN'/'Infinity' 非标准 JSON token 写入 SQLite result 列,
        # 前端 fetch().json() 严格 parser 拒绝 (详情面板白屏), Python 默认容错但跨语言
        # 互操作破裂. 先 _sanitize_for_json 递归把 NaN/±inf 替换为 None, 再用
        # allow_nan=False 强制严格模式 (双保险, sanitize 万一漏过 allow_nan=False 兜底).
        payload_json = _dumps_strict(result)
        BacktestJobRepo._validate_payload(json.loads(payload_json), job_id)
        # C10 修复 (2026-09-15): sqlite3 Cursor.rowcount 对 UPDATE 返回受影响行数.
        # job 行不存在(已被 delete / 尚未 upsert_job)时 UPDATE 影响 0 行, 旧实现
        # 静默丢弃回测结果无任何痕迹 → 补 rowcount 检查, 0 行时留痕告警可见.
        cur = (
            get_pool()
            .get()
            .execute(
                "UPDATE backtest_jobs SET result=?, updated_at=strftime('%s','now')*1000 WHERE job_id=?",
                (payload_json, job_id),
            )
        )
        if cur.rowcount == 0:
            logger.warning(
                "upsert_result: job 行不存在 (job_id=%s), 回测结果未落库 — "
                "调用方应先 upsert_job 创建行, 或该 job 已被 delete",
                job_id,
            )

    @staticmethod
    def delete(job_id: str) -> None:
        get_pool().get().execute("DELETE FROM backtest_jobs WHERE job_id=?", (job_id,))

    @staticmethod
    def load_jobs(
        operator: str | None = None,
        engine: str | None = None,
    ) -> dict[str, dict[str, Any]]:
        """LOW-07 修复 (2026-07-16): 增加可选 operator 参数做深度防御过滤.

        Web 层 (extras.py _filter_jobs_by_owner / _check_job_owner) 已做 owner 过滤,
        此处提供 DB 层二次过滤能力, 防止未来某路径绕过 Web 层直接读 DB 泄露他人 job.
        operator=None 时返回全部 (向后兼容).

        HIGH-08 修复 (2026-07-16): 增加 engine 参数过滤 job 来源 ('nt' / 'qlib'),
        前端 walkforward 列表用此区分 NT BacktestEngine 与 Qlib+LightGBM 两套系统的结果,
        避免 metrics 语义不可比 (NT sharpe vs Qlib IC) 的混合展示.

        LOW-21 修复 (2026-07-16): engine 过滤下推 SQL ``WHERE engine = ?``, 避免全表
        加载后 Python 过滤 (原实现 fetchall 后在 dict 上 ``v.get("engine") == engine``
        遍历, job 量大时内存/CPU 浪费). engine=None 时保持原全表加载行为 (向后兼容).
        operator 仍是 payload 内字段 (无独立列), 保留 Python 层过滤.

        注: 仅 load_jobs 加 operator/engine 参数; load_all_results 未加, 因 result JSON
        (equity_curve/trades/metrics) 不含 operator/engine 字段, 无法在 DB 层按 owner/engine 过滤
        (需通过 load_jobs 拿到 job→operator/engine 映射后再在外层过滤 result).
        """
        # LOW-21 修复 (2026-07-16): engine 下推 SQL WHERE, 避免全表加载后 Python 过滤.
        if engine is not None:
            rows = (
                get_pool()
                .get()
                .execute(
                    "SELECT job_id, payload FROM backtest_jobs WHERE engine = ? ORDER BY created_at",
                    (engine,),
                )
                .fetchall()
            )
        else:
            rows = (
                get_pool()
                .get()
                .execute("SELECT job_id, payload FROM backtest_jobs ORDER BY created_at")
                .fetchall()
            )
        result: dict[str, dict[str, Any]] = {}
        for r in rows:
            try:
                payload = json.loads(r["payload"])
                BacktestJobRepo._validate_payload(payload, r["job_id"])
                result[r["job_id"]] = payload
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning(
                    "BacktestJobRepo.load_jobs JSON 解析失败 (job_id=%s): %s", r["job_id"], e
                )
                raise ValueError("backtest job JSON invalid") from e
        # operator 仍是 payload 内字段 (无独立列), 保留 Python 层过滤.
        if operator is not None:
            result = {k: v for k, v in result.items() if v.get("operator") == operator}
        return result

    @staticmethod
    def load_result(job_id: str) -> dict[str, Any] | None:
        row = (
            get_pool()
            .get()
            .execute("SELECT result FROM backtest_jobs WHERE job_id=?", (job_id,))
            .fetchone()
        )
        if row is None or row["result"] is None:
            return None
        try:
            payload = json.loads(row["result"])
            BacktestJobRepo._validate_payload(payload, job_id)
            return payload
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning("BacktestJobRepo.load_result JSON 解析失败 (job_id=%s): %s", job_id, e)
            raise ValueError("backtest result JSON invalid") from e

    @staticmethod
    def load_all_results(limit: int = 500) -> dict[str, dict[str, Any]]:
        """AUDIT-2026-07-17-R3 BE-24 修复: 加 limit 参数防 OOM.

        旧实现 SQL 无 LIMIT + fetchall() 全表, 每行 result 含
        equity_curve+trades+metrics (100KB-10MB), 10K 历史 backtest → fetchall()
        数 GB 内存 → web 进程 OOM kill. 加 LIMIT (默认 500, 按 created_at 倒序取
        最近) 限制单次拉取量. 调用方需全量时显式传更大 limit (不鼓励无界).
        ORDER BY created_at DESC 保证取最近 N 条 (用户最关心的近期 backtest).
        """
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT job_id, result FROM backtest_jobs "
                "WHERE result IS NOT NULL ORDER BY created_at DESC LIMIT ?",
                (int(limit),),
            )
            .fetchall()
        )
        result: dict[str, dict[str, Any]] = {}
        for r in rows:
            try:
                payload = json.loads(r["result"])
                BacktestJobRepo._validate_payload(payload, r["job_id"])
                result[r["job_id"]] = payload
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning(
                    "BacktestJobRepo.load_all_results JSON 解析失败 (job_id=%s): %s", r["job_id"], e
                )
                raise ValueError("backtest result JSON invalid") from e
        return result


# ---------------------------------------------------------------------------
# L-27 (2026-07-21): 实验分组 / 基线持久化
# ---------------------------------------------------------------------------


class BacktestExperimentRepo:
    """L-27 修复 (2026-07-21): 实验分组落 SQLite, web 进程重启后可恢复.

    表 ``backtest_experiments`` 主键为 experiment id (uuid4().hex), payload 列存
    完整 experiment dict (含 name/operator/job_ids/created_at/updated_at).
    与 BacktestJobRepo 风格一致: upsert 写穿, load_all 启动期拉回内存.
    """

    @staticmethod
    def upsert(experiment: dict[str, Any]) -> None:
        exp_id = str(experiment.get("id") or "")
        if not exp_id:
            raise ValueError("experiment.id required")
        name = str(experiment.get("name", ""))
        operator = str(experiment.get("operator", ""))
        created_at = int(experiment.get("created_at", 0))
        updated_at = int(experiment.get("updated_at", 0) or created_at)
        try:
            payload_json = json.dumps(
                _sanitize_for_json(experiment),
                separators=(",", ":"),
                allow_nan=False,
            )
        except (ValueError, TypeError) as e:
            logger.warning(
                "BacktestExperimentRepo.upsert 序列化失败 (id=%s): %s — fallback 占位",
                exp_id,
                e,
            )
            payload_json = json.dumps(
                {"id": exp_id, "name": name, "operator": operator, "error": "sanitize failed"},
                separators=(",", ":"),
                allow_nan=False,
            )
        get_pool().get().execute(
            "INSERT INTO backtest_experiments(id, name, operator, created_at, updated_at, payload) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET "
            "name=excluded.name, operator=excluded.operator, "
            "updated_at=excluded.updated_at, payload=excluded.payload",
            (exp_id, name, operator, created_at, updated_at, payload_json),
        )

    @staticmethod
    def delete(exp_id: str) -> None:
        get_pool().get().execute("DELETE FROM backtest_experiments WHERE id=?", (exp_id,))

    @staticmethod
    def load_all() -> dict[str, dict[str, Any]]:
        rows = (
            get_pool()
            .get()
            .execute("SELECT id, payload FROM backtest_experiments ORDER BY created_at")
            .fetchall()
        )
        out: dict[str, dict[str, Any]] = {}
        for r in rows:
            try:
                out[r["id"]] = json.loads(r["payload"])
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning(
                    "BacktestExperimentRepo.load_all JSON 解析失败 (id=%s): %s",
                    r["id"],
                    e,
                )
        return out


class BacktestBaselineRepo:
    """L-27 修复 (2026-07-21): 基线 strategy_id → baseline_job_id 映射落 SQLite.

    表 ``backtest_baselines`` 主键为 strategy_id (一策略一条基线), job_id/operator
    为独立列便于按 owner 过滤. 与 BacktestExperimentRepo 一致, upsert 写穿.
    """

    @staticmethod
    def upsert(strategy_id: str, job_id: str, operator: str) -> None:
        if not strategy_id or not job_id:
            raise ValueError("strategy_id and job_id required")
        get_pool().get().execute(
            "INSERT INTO backtest_baselines(strategy_id, job_id, operator, updated_at) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(strategy_id) DO UPDATE SET "
            "job_id=excluded.job_id, operator=excluded.operator, updated_at=excluded.updated_at",
            (strategy_id, job_id, operator, int(time.time() * 1000)),
        )

    @staticmethod
    def delete(strategy_id: str) -> None:
        get_pool().get().execute(
            "DELETE FROM backtest_baselines WHERE strategy_id=?", (strategy_id,)
        )

    @staticmethod
    def load_all() -> dict[str, str]:
        """返回 ``{strategy_id: baseline_job_id}`` 映射 (与内存态兼容)."""
        rows = (
            get_pool()
            .get()
            .execute("SELECT strategy_id, job_id FROM backtest_baselines")
            .fetchall()
        )
        return {r["strategy_id"]: r["job_id"] for r in rows}


# ---------------------------------------------------------------------------
# L-39 (2026-07-21): 异步 Task 状态持久化 (walkforward / grid / backtest)
# ---------------------------------------------------------------------------


class BacktestAsyncTaskStateRepo:
    """L-39 修复 (2026-07-21): 异步 Task 元状态落 SQLite, 重启后可识别孤儿并标记 FAILED.

    Python ``asyncio.Task`` 对象本身无法跨进程持久化 (含协程帧 / 事件循环引用),
    但其驱动的 job_id + kind + last_status + cancel_requested 等元信息可以持久化.
    重启时据此识别"上次重启前未完成"的 task, 标记 FAILED reason="interrupted by restart"
    (与 ``_cleanup_stale_walkforward_grid_jobs`` 配合, 后者已覆盖 backtest_jobs 表
    中的 PENDING/RUNNING walkforward/grid kind).

    本表额外存储 ``cancel_requested`` 标志, 支持 L-28 引入的"取消已发出"语义:
    即使 NT BacktestEngine.run() 同步阻塞无法即时中断, 也可记录取消意图,
    让 _run_walkforward / _run_grid_search 在下一个 to_thread 返回点退出.
    """

    @staticmethod
    def upsert(
        job_id: str,
        kind: str,
        status: str,
        *,
        cancel_requested: bool = False,
        progress: float = 0.0,
        payload: dict[str, Any] | None = None,
    ) -> None:
        if not job_id or not kind or not status:
            raise ValueError("job_id, kind, status required")
        # P-06（2026-09-15 持久化审计）: 旧实现 allow_nan=False 但无 sanitize →
        # payload 含 NaN 直接 ValueError 冒泡打断调用方；与同文件「sanitize →
        # strict」风格不一致。先 sanitize（NaN/±inf → None），default=str 容忍
        # 非序列化对象的旧语义保持不变。
        payload_json = (
            json.dumps(
                _sanitize_for_json(payload),
                separators=(",", ":"),
                allow_nan=False,
                default=str,
            )
            if payload
            else "{}"
        )
        get_pool().get().execute(
            "INSERT INTO backtest_async_task_state"
            "(job_id, kind, status, cancel_requested, progress, last_event_at, payload) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(job_id) DO UPDATE SET "
            "kind=excluded.kind, status=excluded.status, "
            "cancel_requested=excluded.cancel_requested, progress=excluded.progress, "
            "last_event_at=excluded.last_event_at, payload=excluded.payload",
            (
                job_id,
                kind,
                status,
                1 if cancel_requested else 0,
                float(progress),
                int(time.time() * 1000),
                payload_json,
            ),
        )

    #: P2-42: task 元状态的终态集合 (FAILED/CANCELLED 不可降级回 RUNNING)。
    TERMINAL_STATUSES = frozenset({"FAILED", "CANCELLED"})

    @staticmethod
    def update_status(
        job_id: str,
        status: str,
        *,
        progress: float | None = None,
    ) -> None:
        """更新 task 元状态 (P2-42: RUNNING 写入带"终态不可降级"守卫).

        超时/失败分支与仍在跑的 to_thread 进度回调会并发写同一行: 回调的
        "检查 FAILED"与"写 RUNNING"跨进程非原子, 检查窗口内终态落库后回调
        仍可能把行改回 RUNNING。这里在单条条件 UPDATE 上加守卫, 覆盖所有
        写者; 终态(DONE/FAILED/CANCELLED)写入不受限, 保持既有调用方语义。
        """
        guard = ""
        guard_params: tuple[str, ...] = ()
        if str(status).upper() == "RUNNING":
            guard = " AND status NOT IN (?, ?)"
            guard_params = ("FAILED", "CANCELLED")
        # SQL 后缀仅为空串或固定终态守卫，所有数据值均通过占位符绑定。
        if progress is None:
            get_pool().get().execute(
                "UPDATE backtest_async_task_state SET status=?, last_event_at=? "  # nosec B608
                "WHERE job_id=?" + guard,
                (status, int(time.time() * 1000), job_id, *guard_params),
            )
        else:
            get_pool().get().execute(
                "UPDATE backtest_async_task_state SET status=?, progress=?, last_event_at=? "  # nosec B608
                "WHERE job_id=?" + guard,
                (status, float(progress), int(time.time() * 1000), job_id, *guard_params),
            )

    @staticmethod
    def set_cancel_requested(job_id: str) -> None:
        """L-28 配合: 记录用户已请求取消 (语义层标记, 供执行端轮询)."""
        get_pool().get().execute(
            "UPDATE backtest_async_task_state SET cancel_requested=1, last_event_at=? "
            "WHERE job_id=?",
            (int(time.time() * 1000), job_id),
        )

    @staticmethod
    def is_cancel_requested(job_id: str) -> bool:
        row = (
            get_pool()
            .get()
            .execute(
                "SELECT cancel_requested FROM backtest_async_task_state WHERE job_id=?",
                (job_id,),
            )
            .fetchone()
        )
        return bool(row and row["cancel_requested"])

    @staticmethod
    def delete(job_id: str) -> None:
        get_pool().get().execute("DELETE FROM backtest_async_task_state WHERE job_id=?", (job_id,))

    @staticmethod
    def load_non_terminal() -> list[dict[str, Any]]:
        """启动期: 返回所有 status IN (PENDING, RUNNING) 的 task 元状态.

        供 ``_cleanup_stale_walkforward_grid_jobs`` 之外的细粒度恢复使用 (如
        区分 cancel_requested 后决定是否尝试 resume).
        """
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT job_id, kind, status, cancel_requested, progress, last_event_at, payload "
                "FROM backtest_async_task_state "
                "WHERE status IN ('PENDING', 'RUNNING') ORDER BY last_event_at"
            )
            .fetchall()
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                payload = json.loads(r["payload"] or "{}")
            except (json.JSONDecodeError, TypeError):
                payload = {}
            out.append(
                {
                    "job_id": r["job_id"],
                    "kind": r["kind"],
                    "status": r["status"],
                    "cancel_requested": bool(r["cancel_requested"]),
                    "progress": float(r["progress"]),
                    "last_event_at": int(r["last_event_at"]),
                    "payload": payload,
                }
            )
        return out


# ---------------------------------------------------------------------------
# Batch write helper (P3 latency optimization)
# ---------------------------------------------------------------------------

import queue as _queue_mod


class _BatchUpsertWriter:
    """批量写入器：累积 upsert 记录，定期或达到阈值后批量写入 SQLite.

    P3 延迟优化：将条件单状态变更的单条即时写入改为批量事务提交，
    减少 fsync 次数，将均摊延迟从 50-300μs 降低至 10-50μs.
    """

    def __init__(self, flush_interval_ms: int = 20, max_batch_size: int = 50) -> None:
        self._flush_interval = flush_interval_ms / 1000.0
        self._max_batch_size = max_batch_size
        self._queue: _queue_mod.Queue[dict[str, Any] | None] = _queue_mod.Queue()
        self._pending: dict[str, dict[str, Any]] = {}
        self._pending_lock = threading.Lock()
        # 串行化「快照→落库→清 pending」全临界区：strict flush（创建/撤/改，
        # 调用方线程）与 20ms 后台 _flush_loop 各自锁内快照、锁外 _batch_upsert，
        # 同一 id 最后提交者胜 —— 后台旧快照后落库会把已确认的新状态行回退到
        # 旧 status/payload（重启复活已撤条件单）。两路 flush 经此锁定序后，
        # 落库顺序与快照顺序一致，后快照者必后落库。
        self._flush_lock = threading.Lock()
        self._running = True
        self._thread = threading.Thread(
            target=self._flush_loop, daemon=True, name="sqlite-batch-writer"
        )
        self._thread.start()

    def enqueue(self, record: dict[str, Any]) -> None:
        if not self._running:
            _direct_upsert(record)
            return
        with self._pending_lock:
            self._pending[record["id"]] = record
            should_flush = len(self._pending) >= self._max_batch_size
        if should_flush:
            self._flush_now()

    def pending_count(self) -> int:
        """当前积压未落盘的记录数（观测 flush 是否持续失败）."""
        with self._pending_lock:
            return len(self._pending)

    def flush_pending(self) -> None:
        """将当前所有 pending 记录写入 SQLite，不停止后台线程."""
        self._flush_now()

    def flush_pending_strict(self) -> None:
        """同步 flush 且失败抛异常（创建/撤/改/恢复 fail-closed）."""
        with self._flush_lock:
            records: list[dict[str, Any]] = []
            with self._pending_lock:
                if not self._pending:
                    return
                records = list(self._pending.values())
            if not records:
                return
            _batch_upsert(records)
            with self._pending_lock:
                for rec in records:
                    rid = rec.get("id")
                    if rid is not None and rid in self._pending and self._pending[rid] is rec:
                        del self._pending[rid]

    def flush(self) -> None:
        self._running = False
        self._queue.put(None)
        self._thread.join(timeout=5.0)
        self._flush_now()
        # P1-26 复核：flush 是进程退出前最后一次写入机会，
        # 若 _flush_now 失败则 _pending 残留数据随对象 GC 永久丢失，
        # 必须在日志中明确告警。
        if self._pending:
            logger.error(
                "批量写入器 flush 后仍有 %d 条 pending 记录未写入，数据将丢失", len(self._pending)
            )

    def _flush_now(self) -> None:
        with self._flush_lock:
            records: list[dict[str, Any]] = []
            with self._pending_lock:
                if not self._pending:
                    return
                records = list(self._pending.values())
                # P1-26 修复：先暂存 records，等 _batch_upsert 成功后再清空 _pending，
                # 避免 DB 写入失败时已清空的 pending 数据永久丢失。
            if records:
                try:
                    _batch_upsert(records)
                except Exception:
                    # _batch_upsert 已 log 异常，此处仅吞掉避免丢失数据：
                    # 保留 _pending 不清空，下一轮 flush 重试。
                    return
                with self._pending_lock:
                    # 仅清空本次已成功写入的 records，保留 enqueue 期间
                    # 更新的新版本（对象身份 is 比较防误删）。
                    for rec in records:
                        rid = rec.get("id")
                        if rid is not None and rid in self._pending and self._pending[rid] is rec:
                            del self._pending[rid]

    def _flush_loop(self) -> None:
        while self._running:
            with contextlib.suppress(_queue_mod.Empty):
                self._queue.get(timeout=self._flush_interval)
            self._flush_now()


class _DirectFallbackWriter:
    """C16 兜底替身: 批量 writer 终止(``flush_conditional_orders``)后的直写模式.

    atexit flush 之后若仍有线程 upsert(daemon 线程在解释器收尾窗口写入),
    旧实现经 ``_get_batch_writer`` 重建的批量 writer 依赖 daemon flush 线程 +
    下一次 atexit(已消费)才落库, pending 随进程退出静默丢失. 本替身无后台
    线程无 pending, ``enqueue`` 即直写落库, 与 ``_BatchUpsertWriter`` 停止后
    ``_running=False`` 的直写分支同语义; 方法面与批量 writer 对齐, 调用方
    (ConditionalOrderRepo / atexit) 无需感知差异.
    """

    __slots__ = ()

    @staticmethod
    def enqueue(record: dict[str, Any]) -> None:
        _direct_upsert(record)

    @staticmethod
    def flush_pending() -> None:
        """直写无积压, no-op —— 保持读路径 flush_pending() 调用面兼容."""

    @staticmethod
    def flush_pending_strict() -> None:
        """enqueue 已同步落库(失败即抛), no-op —— 保持 upsert_sync 调用面兼容."""

    @staticmethod
    def pending_count() -> int:
        return 0

    @staticmethod
    def flush() -> None:
        """no-op —— 兼容再次 flush_conditional_orders / atexit 重复调用."""


def _batch_upsert(records: list[dict[str, Any]]) -> None:
    try:
        conn = get_pool().get()
        # R-12 FIX: 事务包裹，防止批量写入中途崩溃导致部分写入
        conn.execute("BEGIN")
        try:
            for record in records:
                cond_id = str(record["id"])
                conn.execute(
                    "INSERT INTO conditional_orders(id, type, status, symbol, updated_at, payload) "
                    "VALUES (?, ?, ?, ?, strftime('%s','now')*1000, ?) "
                    "ON CONFLICT(id) DO UPDATE SET "
                    "status=excluded.status, payload=excluded.payload, updated_at=excluded.updated_at "
                    "WHERE COALESCE(json_extract(conditional_orders.payload, "
                    "'$.corporate_action_invalidated'), 0) = 0",
                    (
                        cond_id,
                        str(record.get("type", "")),
                        str(record.get("status", "")),
                        str(record.get("symbol", "")),
                        # P-04（2026-09-15 持久化审计）: BE-17/BE-19 同型缺口。
                        _dumps_strict(record),
                    ),
                )
            conn.execute("COMMIT")
        except Exception:
            # C13 修复 (2026-09-15): 对照 _migrate_state_schema 的 ROLLBACK 包裹
            # 修法 —— 裸 ROLLBACK 自身失败(连接失效/无活动事务)时, 其异常会顶替
            # 原始写错误向上抛, 掩盖真正的失败根因. 包裹后只留痕, 原始异常照抛.
            try:
                conn.execute("ROLLBACK")
            except Exception:
                logger.exception(
                    "[persistence] _batch_upsert ROLLBACK 失败, "
                    "数据库可能处于不一致状态, 以下先抛出原始写错误"
                )
            raise
    except Exception:
        logger.exception("批量 upsert conditional_orders 失败")
        raise  # P1-26 修复：重新抛出，让调用方 _flush_now 保留 pending 数据


def _direct_upsert(record: dict[str, Any]) -> None:
    """回退直接写入（当 batch writer 已停止时）."""
    try:
        conn = get_pool().get()
        cond_id = str(record["id"])
        conn.execute(
            "INSERT INTO conditional_orders(id, type, status, symbol, updated_at, payload) "
            "VALUES (?, ?, ?, ?, strftime('%s','now')*1000, ?) "
            "ON CONFLICT(id) DO UPDATE SET "
            "status=excluded.status, payload=excluded.payload, updated_at=excluded.updated_at "
            "WHERE COALESCE(json_extract(conditional_orders.payload, "
            "'$.corporate_action_invalidated'), 0) = 0",
            (
                cond_id,
                str(record.get("type", "")),
                str(record.get("status", "")),
                str(record.get("symbol", "")),
                # P-04（2026-09-15 持久化审计）: BE-17/BE-19 同型缺口。
                _dumps_strict(record),
            ),
        )
    except Exception:
        logger.exception("直接 upsert conditional_orders 失败")
        raise  # P0-T4-01 修复：让调用方感知写入失败


_cond_order_batch_writer: _BatchUpsertWriter | _DirectFallbackWriter | None = None
_cond_order_batch_lock = threading.Lock()
# C16 修复 (2026-09-15): 解释器收尾窗口(atexit 运行中)批量 writer 被终止后,
# 后续(daemon 线程)并发 upsert 不得再重建带后台 flush 线程的批量 writer ——
# 其 pending 无再次 flush 机会(atexit 已消费), 会随进程退出静默丢失; 改走
# _DirectFallbackWriter 直写. 仅收尾窗口置位(测试 fixture 的常规 flush 不锁),
# reset_pool_for_tests 重置.
_cond_order_batch_stopped = False


def _in_interpreter_shutdown() -> bool:
    """是否处于解释器收尾阶段(atexit 运行窗口). 单测可 monkeypatch 本函数."""
    return sys.is_finalizing()


def _get_batch_writer() -> _BatchUpsertWriter | _DirectFallbackWriter:
    global _cond_order_batch_writer
    if _cond_order_batch_writer is None:
        with _cond_order_batch_lock:
            if _cond_order_batch_writer is None:
                if _cond_order_batch_stopped:
                    _cond_order_batch_writer = _DirectFallbackWriter()
                else:
                    _cond_order_batch_writer = _BatchUpsertWriter(
                        flush_interval_ms=20, max_batch_size=50
                    )
    return _cond_order_batch_writer


def flush_conditional_orders() -> None:
    """强制刷写所有缓存的 conditional_orders 记录.在进程退出前调用."""
    global _cond_order_batch_writer, _cond_order_batch_stopped
    if _cond_order_batch_writer is not None:
        _cond_order_batch_writer.flush()
        _cond_order_batch_writer = None
    if _in_interpreter_shutdown():
        _cond_order_batch_stopped = True


import atexit

atexit.register(flush_conditional_orders)

# BUG-01/BUG-02/BUG-10 修复 (2026-06-12):
# 原 _persistence_signal_handler 通过 signal.signal 注册 SIGTERM/SIGINT 处理器，
# 与 signal_handler.py 的 install_signal_handlers 冲突（后者覆盖前者）。
# 且原 handler 内 os._exit() 绕过 atexit/finally 清理（密码擦除、PID文件、IPC关闭等）。
# 修复方案：删除 signal.signal 注册 + os._exit，仅保留 atexit.register 兜底。
# signal_handler.py 的优雅停机流程（shutdown_event.set()）会让进程自然退出，
# 触发 atexit → flush_conditional_orders() → 数据安全落地。


# ---------------------------------------------------------------------------
# Repo: conditional_orders
# ---------------------------------------------------------------------------


# 条件单账本可见行（L1）：旧引擎历史态 + 2026-08-25 SPEC 账本生命周期。
# TERMINAL / COMPLETED 等终态不在此列；ORPHAN / PENDING_PERSIST 必须可见。
_CONDITIONAL_LEDGER_ACTIVE_STATUSES = (
    "ACTIVE",
    "TRAILING",
    "TRIGGERING",
    "TRIGGERED",
    "CANCELLING",
    "PARTIAL_FAILED",
    "PENDING_PERSIST",
    "ARMED",
    "LIVE",
    "ORPHAN",
)


def _conditional_active_sql() -> str:
    """活跃状态 IN 子句由 ``_CONDITIONAL_LEDGER_ACTIVE_STATUSES`` 唯一生成.

    P-05 修复（2026-09-15 持久化审计）: 旧实现 load_active / count_active 的 SQL
    硬编码同一字面量列表 → 未来加状态改常量不改 SQL 时新状态不可见（守卫饿死
    同型，违 authority_sources.md 单源铁律）。占位符绑定防注入。
    """
    placeholders = ",".join("?" for _ in _CONDITIONAL_LEDGER_ACTIVE_STATUSES)
    return f"({placeholders})"


class ConditionalOrderRepo:
    @staticmethod
    def upsert(record: dict[str, Any]) -> None:
        # 异步批量（20ms / 50 条）。同步 flush 会把追踪止损逐 tick 更新
        # 变成调用方线程上的 SQLite 事务，写锁争用时可堵满 busy_timeout。
        # SIGKILL 窗口由 atexit + 读/删路径的 flush_pending 兜底；优雅停机不丢。
        # 创建 / 撤 / 改 / 恢复四条路径必须走 upsert_sync，禁止只 enqueue 就返回成功。
        _get_batch_writer().enqueue(record)

    @staticmethod
    def pending_count() -> int:
        """批量写队列积压数（MS-B-13 观测面）.

        正常瞬态 ≤ max_batch_size（50 条且 20ms 轮空）；持续超过两倍批量阈值
        说明 flush 持续失败（记录被 P1-26 保留在 pending 等待重试）。
        """
        return _get_batch_writer().pending_count()

    @staticmethod
    def upsert_sync(record: dict[str, Any]) -> None:
        """写前落盘：enqueue 后立刻 strict flush，失败抛异常（禁止当成功）。"""
        writer = _get_batch_writer()
        writer.enqueue(record)
        writer.flush_pending_strict()

    @staticmethod
    def compare_and_upsert(expected: dict[str, Any], record: dict[str, Any]) -> bool:
        """只提交仍与已验证快照完全相同的条件单；SQLite 比较写入为原子动作。"""
        _get_batch_writer().flush_pending_strict()
        conn = get_pool().get()
        row = conn.execute(
            "SELECT payload FROM conditional_orders WHERE id=?", (str(expected["id"]),)
        ).fetchone()
        if row is None:
            return False
        current = json.loads(row["payload"])
        current.setdefault("ledger_status", current.get("status", "ARMED"))
        if current != expected:
            return False
        cursor = conn.execute(
            "UPDATE conditional_orders SET status=?, payload=?, updated_at=strftime('%s','now')*1000 "
            "WHERE id=? AND payload=? AND "
            "COALESCE(json_extract(payload, '$.corporate_action_invalidated'), 0) = 0",
            (str(record["status"]), _dumps_strict(record), str(expected["id"]), row["payload"]),
        )
        return cursor.rowcount == 1

    @staticmethod
    def delete(cond_id: str) -> bool:
        """删除条件单记录。返回 True 表示成功删除。"""
        # 专项整治（2026-08-08）：delete 前必须先 flush_pending。
        # upsert 走批量缓冲（pending 未落库），若直接 DELETE，pending 记录尚未写入
        # DB → rowcount=0 → 删除失效，稍后批量线程 flush 又让"已删除"记录复活。
        # 与 load_active/load_all/load_by_id/count_active 先 flush 的时序保持一致。
        try:
            _get_batch_writer().flush_pending()
            cursor = (
                get_pool().get().execute("DELETE FROM conditional_orders WHERE id=?", (cond_id,))
            )
            return cursor.rowcount > 0
        except Exception as e:
            logger.warning("ConditionalOrderRepo.delete 失败 (%s): %s", cond_id, e)
            return False

    @staticmethod
    def load_active(
        collect_corrupt: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """加载活跃条件单行。

        BS-E04（业务状态专项 20260928 追补）：payload 损坏行不再静默 skip——
        调用方传 collect_corrupt 时把损坏行 id 记入（恢复侧据此显式不闭合，
        见 ConditionalService._restore_serialized）；不传则保持旧语义（仅告警）。
        """
        _get_batch_writer().flush_pending()
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT id, payload FROM conditional_orders "
                # nosec B608 —— 占位符参数化(_conditional_active_sql 仅由 ? 组成), 值走绑定, 非拼接注入
                f"WHERE status IN {_conditional_active_sql()} ORDER BY updated_at",
                _CONDITIONAL_LEDGER_ACTIVE_STATUSES,
            )
            .fetchall()
        )
        result: list[dict[str, Any]] = []
        for r in rows:
            try:
                result.append(json.loads(r["payload"]))
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning(
                    "ConditionalOrderRepo.load_active JSON 解析失败 (id=%s): %s",
                    r["id"],
                    e,
                )
                if collect_corrupt is not None:
                    collect_corrupt.append(str(r["id"]))
        return result

    @staticmethod
    def load_all() -> list[dict[str, Any]]:
        """加载所有条件单（包括终态），用于审计/报表."""
        _get_batch_writer().flush_pending()
        rows = (
            get_pool()
            .get()
            .execute("SELECT payload FROM conditional_orders ORDER BY updated_at DESC")
            .fetchall()
        )
        result: list[dict[str, Any]] = []
        for r in rows:
            try:
                result.append(json.loads(r["payload"]))
            except (json.JSONDecodeError, TypeError) as e:
                logger.warning("ConditionalOrderRepo.load_all JSON 解析失败: %s", e)
        return result

    @staticmethod
    def load_by_id(cond_id: str) -> dict[str, Any] | None:
        """按 ID 加载单条条件单."""
        _get_batch_writer().flush_pending()
        row = (
            get_pool()
            .get()
            .execute("SELECT payload FROM conditional_orders WHERE id=?", (cond_id,))
            .fetchone()
        )
        if row is None:
            return None
        try:
            return json.loads(row["payload"])
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning("ConditionalOrderRepo JSON 解析失败 (id=%s): %s", cond_id, e)
            return None

    @staticmethod
    def count_active() -> dict[str, int]:
        """按类型统计 active 条件单数."""
        _get_batch_writer().flush_pending()
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT type, COUNT(*) as cnt FROM conditional_orders "
                # nosec B608 —— 占位符参数化(_conditional_active_sql 仅由 ? 组成), 值走绑定, 非拼接注入
                f"WHERE status IN {_conditional_active_sql()} GROUP BY type",
                _CONDITIONAL_LEDGER_ACTIVE_STATUSES,
            )
            .fetchall()
        )
        return {r["type"]: r["cnt"] for r in rows}

    @staticmethod
    def delete_all_terminal() -> int:
        """清理所有终态条件单（COMPLETED/FAILED/CANCELED/EXPIRED），返回删除条数.

        设计决策：PARTIAL_FAILED 不在此处清理，因为 load_active 将其视为活跃状态，
        且 PARTIAL_FAILED 通常需要人工介入排查后手动删除。
        BOTH_FILLED 同样不清理，需人工对账后手动删除（R-11 FIX）。
        """
        _get_batch_writer().flush_pending()
        cursor = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM conditional_orders WHERE status IN ('COMPLETED','FAILED','CANCELED','EXPIRED')"
            )
        )
        return cursor.rowcount


# ---------------------------------------------------------------------------
# Repo: daily_pnl
# ---------------------------------------------------------------------------


class DailyPnlRepo:
    # 注: v7 schema 字段 ``stop_loss_locked`` 已废弃 (audit/#275 H-01 死代码清理),
    # 保留列定义不读不写 — INSERT 走 SCHEMA 的 ``DEFAULT '{}'`` 兜底, SELECT 不再列出.
    # 历史 daily_pnl 记录仍可读, 无需迁移.

    # account 维度 (v11, §11 D2 R1): 主键 (trade_date, account_id). ``account_id``
    # 为**必填**参数(不给默认值) —— 这是多账户隔离的关键, 缺省值会让忘记传账户的
    # 调用方静默写到同一行重新引入跨账户串扰, 故宁可 fail-loud. 单账户语义请显式
    # 传 "default"(与 accounts.parse_accounts / DailyLossGuard 默认 account_id 一致).
    @staticmethod
    def upsert(
        trade_date: str,
        account_id: str,
        realized_pnl: str,
        breached: bool,
        breach_time: float,
        position_costs: dict[str, list[tuple[str, int]]],
    ) -> None:
        get_pool().get().execute(
            "INSERT INTO daily_pnl(trade_date, account_id, realized_pnl, breached, breach_time, position_costs) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(trade_date, account_id) DO UPDATE SET "
            "realized_pnl=excluded.realized_pnl, breached=excluded.breached, "
            "breach_time=excluded.breach_time, position_costs=excluded.position_costs",
            (
                trade_date,
                account_id,
                realized_pnl,
                1 if breached else 0,
                float(breach_time),
                # P4 修复 (2026-09-15): sanitize NaN/Inf 后严格序列化, 防
                # position_costs 价格位坏值产出非标准 JSON token 落盘.
                _dumps_strict(position_costs),
            ),
        )

    @staticmethod
    def load(trade_date: str, account_id: str) -> dict[str, Any] | None:
        row = (
            get_pool()
            .get()
            .execute(
                "SELECT realized_pnl, breached, breach_time, position_costs "
                "FROM daily_pnl WHERE trade_date=? AND account_id=?",
                (trade_date, account_id),
            )
            .fetchone()
        )
        if row is None:
            return None
        try:
            position_costs = json.loads(row["position_costs"])
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning("DailyPnlRepo.load JSON 解析失败 (position_costs): %s", e)
            # 审计修复(GLM-5.1 #770 C07, P2): 解析失败返回 None(而非静默 {}),
            # 让调用方(daily_loss_guard._restore_from_db)区分「无持仓」与「数据损坏」
            # 并告警。唯一读取方在 None 时已 `or {}` 回退,无回归。
            position_costs = None
        return {
            "realized_pnl": row["realized_pnl"],
            "breached": bool(row["breached"]),
            "breach_time": float(row["breach_time"]),
            "position_costs": position_costs,
        }

    @staticmethod
    def purge_older_than(keep_days: int = 90) -> int:
        """删除 N 天前的记录，避免无界增长.

        P2 sargable 修复 (2026-09-15): 旧写法 ``julianday('now') - julianday(trade_date) > ?``
        把列包进函数 → 无法利用 trade_date 索引 → 全表 SCAN (对照 tca_records 的
        strftime 阈值化修法). 改为列裸露 ``trade_date < date('now', '-' || ? || ' days')``,
        EXPLAIN 实证 SEARCH ... USING INDEX. 边界语义: 旧式以 julianday('now')(含时刻)
        为锚, 新式按日历日零点对零点, 差异 <1 天, 对 purge 场景无实质影响.
        """
        cur = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM daily_pnl WHERE trade_date < date('now', '-' || ? || ' days')",
                (keep_days,),
            )
        )
        return cur.rowcount

    @staticmethod
    def load_recent_series(
        window: int = 60,
        account_id: str | None = None,
    ) -> list[tuple[str, float]]:
        """按 trade_date 升序返回最近 ``window`` 个交易日的日度已实现 PnL 序列.

        - ``account_id=None``（默认）: 跨账户按 trade_date **求和**（组合口径,
          供 AI 工具 query_var / query_drawdown_path 等做组合级历史模拟）。
        - 指定 ``account_id``: 仅该账户的序列。
        - ``realized_pnl`` 列存的是 Decimal 字符串, 这里 ``CAST AS REAL`` 聚合
          （历史模拟 VaR 是统计口径, float 精度足够; 资金对账不要用本方法）。
        - 无法 CAST 的脏值 SQLite 会按 0 处理, 不抛错; 但会额外探测并 **warning
          告警**（Opus 审计 #1897 ②: 静默归零可能掩盖上游写入 bug）。探测是
          启发式（GLOB 首字符判定）: ``-abc``/``+xyz``/``.foo`` 这类首字符合法但
          整体非数的值会**漏报**（假阴性, 已知边界; CAST 对其取前缀数字或 0,
          统计仍按 SQLite 语义计入）。

        返回 ``[(trade_date, pnl_yuan), ...]``（升序, 最多 window 条）。
        """
        w = max(1, min(int(window or 60), 1000))
        conn = get_pool().get()
        if account_id is None:
            rows = conn.execute(
                "SELECT trade_date, SUM(CAST(realized_pnl AS REAL)) AS pnl "
                "FROM daily_pnl GROUP BY trade_date "
                "ORDER BY trade_date DESC LIMIT ?",
                (w,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT trade_date, CAST(realized_pnl AS REAL) AS pnl "
                "FROM daily_pnl WHERE account_id=? "
                "ORDER BY trade_date DESC LIMIT ?",
                (account_id, w),
            ).fetchall()

        # 脏值探测: CAST 归零是 SQLite 语义, 但上游 DailyLossGuard 只会写合法
        # Decimal 字符串 —— 出现非数字值说明有旁路写入/损坏, 必须可观测.
        # 窗口子查询与主查询同 account 过滤 (Opus 审计 #1900 ③: 避免单账户
        # 路径的探测窗口与返回窗口错位); GLOB 判首字符, 假阴性边界见 docstring.
        _acct = account_id or ""
        _all = 1 if account_id is None else 0
        dirty = conn.execute(
            "SELECT COUNT(*) AS n FROM daily_pnl "
            "WHERE trade_date IN (SELECT DISTINCT trade_date FROM daily_pnl "
            "                     WHERE (account_id=? OR ?) "
            "                     ORDER BY trade_date DESC LIMIT ?) "
            "AND (account_id=? OR ?) "
            "AND CAST(realized_pnl AS REAL)=0 AND TRIM(realized_pnl) NOT GLOB '[-+.0-9]*'",
            (_acct, _all, w, _acct, _all),
        ).fetchone()
        if dirty is not None and int(dirty["n"] or 0) > 0:
            logger.warning(
                "DailyPnlRepo.load_recent_series: 窗口内发现 %d 条非数字 realized_pnl "
                "(已按 0 计入统计); daily_pnl 表可能被旁路写入或损坏, 请排查",
                int(dirty["n"]),
            )

        # DESC 取最近 N 条后翻回升序, 调用方拿到自然时间轴
        return [(str(r["trade_date"]), float(r["pnl"] or 0.0)) for r in reversed(rows)]


# ---------------------------------------------------------------------------
# Repo: position_cost_ledger (NetExposureGuard 自持久化 long+short 成本基准)
# ---------------------------------------------------------------------------


class PositionCostLedgerRepo:
    """全局 FIFO 持仓成本账本(``PositionCostLedger``)的 long+short 快照持久化.

    ``NetExposureGuard`` 用全局账本的 ``long`` / ``short`` 队列算未实现盈亏,
    但旧实现里 NEG 不持久化这本账, 多头靠 ``DailyLossGuard._restore_from_db``
    "代管"回灌、**空头从不持久化** → 引擎重启后空头成本基准丢失 → 回撤硬限制
    对重启前空头睁眼瞎. 本 Repo 让 NEG 自己写穿 long+short 并在启动恢复.

    单行快照: ``ledger_id`` 固定 ``'global'``(全局单例账本一份). ``seq`` 由写入方
    (``NEG._flush_ledger_persist``)按单调序号管理乱序跳过, 本 Repo 只忠实存最新值.
    """

    _LEDGER_ID = "global"

    @staticmethod
    def upsert(
        long_costs: dict[str, list[tuple[str, int]]],
        short_costs: dict[str, list[tuple[str, int]]],
        seq: int = 0,
    ) -> None:
        get_pool().get().execute(
            "INSERT INTO position_cost_ledger(ledger_id, long_costs, short_costs, seq, updated_at) "
            "VALUES (?, ?, ?, ?, strftime('%s','now')*1000) "
            "ON CONFLICT(ledger_id) DO UPDATE SET "
            "long_costs=excluded.long_costs, short_costs=excluded.short_costs, "
            "seq=excluded.seq, updated_at=excluded.updated_at",
            (
                PositionCostLedgerRepo._LEDGER_ID,
                # P4 修复 (2026-09-15): sanitize NaN/Inf 后严格序列化, 成本基准
                # 坏值不得以非标准 token 落盘 (重启恢复 json.loads 跨语言互操作).
                _dumps_strict(long_costs),
                _dumps_strict(short_costs),
                int(seq),
            ),
        )

    @staticmethod
    def load() -> dict[str, Any] | None:
        row = (
            get_pool()
            .get()
            .execute(
                "SELECT long_costs, short_costs FROM position_cost_ledger WHERE ledger_id=?",
                (PositionCostLedgerRepo._LEDGER_ID,),
            )
            .fetchone()
        )
        if row is None:
            return None
        try:
            long_costs = json.loads(row["long_costs"])
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning("PositionCostLedgerRepo.load JSON 解析失败 (long_costs): %s", e)
            long_costs = None
        try:
            short_costs = json.loads(row["short_costs"])
        except (json.JSONDecodeError, TypeError) as e:
            logger.warning("PositionCostLedgerRepo.load JSON 解析失败 (short_costs): %s", e)
            short_costs = None
        # BUG-005 修复 (GLM-5.1 审计 2026-06-15): JSON 解析失败时返回 None
        # 而非空字典，与 DailyPnlRepo.load 保持一致，让调用方能区分"无持仓"与"数据损坏"。
        if long_costs is None or short_costs is None:
            logger.error(
                "PositionCostLedgerRepo.load: 成本账本数据损坏，返回 None。"
                "调用方应以空成本基准+告警处理，而非静默继续。"
            )
            return None
        return {
            "long": long_costs,
            "short": short_costs,
        }


# ---------------------------------------------------------------------------
# Repo: tca_records
# ---------------------------------------------------------------------------


class TcaRecordRepo:
    """每个完成订单一行 TCA 数据."""

    @staticmethod
    def upsert(record: dict[str, Any]) -> None:
        get_pool().get().execute(
            "INSERT INTO tca_records("
            "order_id, symbol, side, filled_qty, avg_fill_price, "
            "decision_price, arrival_price, vwap_in_window, "
            "is_bps, vwap_slippage_bps, effective_spread_bps, "
            "commission, notional, created_at_ms, finished_at_ms"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(order_id) DO UPDATE SET "
            "filled_qty=excluded.filled_qty, "
            "avg_fill_price=excluded.avg_fill_price, "
            "vwap_in_window=excluded.vwap_in_window, "
            "is_bps=excluded.is_bps, "
            "vwap_slippage_bps=excluded.vwap_slippage_bps, "
            "effective_spread_bps=excluded.effective_spread_bps, "
            "commission=excluded.commission, "
            "notional=excluded.notional, "
            "finished_at_ms=excluded.finished_at_ms",
            (
                str(record["order_id"]),
                str(record.get("symbol", "")),
                str(record.get("side", "")),
                int(_finite_sql_float(record.get("filled_qty", 0), default=0.0)),
                _finite_sql_float(record.get("avg_fill_price", 0.0)),
                _maybe_float(record.get("decision_price")),
                _maybe_float(record.get("arrival_price")),
                _maybe_float(record.get("vwap_in_window")),
                _maybe_float(record.get("is_bps")),
                _maybe_float(record.get("vwap_slippage_bps")),
                _maybe_float(record.get("effective_spread_bps")),
                _maybe_float(record.get("commission")),
                _maybe_float(record.get("notional")),
                int(record.get("created_at_ms", 0)),
                int(record.get("finished_at_ms", 0)),
            ),
        )

    @staticmethod
    def get(order_id: str) -> dict[str, Any] | None:
        """按订单读取已保存结果，恢复重放沿用原行情基准与完成指标。"""
        row = (
            get_pool()
            .get()
            .execute("SELECT * FROM tca_records WHERE order_id=?", (str(order_id),))
            .fetchone()
        )
        return dict(row) if row is not None else None

    @staticmethod
    def recent(limit: int = 200) -> list[dict[str, Any]]:
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT * FROM tca_records ORDER BY finished_at_ms DESC LIMIT ?",
                (max(1, min(limit, 5000)),),
            )
            .fetchall()
        )
        return [dict(r) for r in rows]

    @staticmethod
    def summary_today() -> dict[str, Any]:
        """当日汇总：notional 加权 IS / VWAP slippage / effective spread + 笔数."""
        row = (
            get_pool()
            .get()
            .execute(
                "SELECT "
                "COUNT(*) AS n, "
                "SUM(filled_qty) AS qty, "
                "SUM(notional) AS notional, "
                "SUM(commission) AS commission, "
                "SUM(notional * is_bps) AS w_is, "
                "SUM(notional * vwap_slippage_bps) AS w_vwap, "
                "AVG(effective_spread_bps) AS avg_spread "
                "FROM tca_records "
                "WHERE finished_at_ms >= ?",
                (_cn_day_start_ms(),),
            )
            .fetchone()
        )
        if row is None or not row["n"]:
            return {"count": 0}
        notional = row["notional"] or 0.0
        return {
            "count": int(row["n"]),
            "filled_qty": int(row["qty"] or 0),
            "notional": float(notional),
            "commission": float(row["commission"] or 0.0),
            "is_bps": float(row["w_is"] / notional)
            if notional > 0 and row["w_is"] is not None
            else 0.0,
            "vwap_slippage_bps": float(row["w_vwap"] / notional)
            if notional > 0 and row["w_vwap"] is not None
            else 0.0,
            "effective_spread_bps": float(row["avg_spread"] or 0.0),
        }

    @staticmethod
    def purge_older_than(keep_days: int = 90) -> int:
        cur = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM tca_records WHERE finished_at_ms < (strftime('%s','now') - ? * 86400) * 1000",
                (keep_days,),
            )
        )
        return cur.rowcount


def _maybe_float(v: Any) -> float | None:
    """将值转为 float 并过滤 NaN/Inf，仅安全值存入 SQLite。

    P1-1 修复 (2026-06-12): 原实现仅过滤 NaN (f != f)，Inf/-Inf 穿透写入 SQLite，
    导致下游聚合查询（SUM/AVG）产出 Inf/NaN，污染 TCA/Nav 等指标表。
    """
    if v is None:
        return None
    try:
        f = float(v)
        # NaN 检测 + Inf 检测：二者均不应进入 SQLite
        if f != f or f in (float("inf"), float("-inf")):
            return None
        return f
    except (TypeError, ValueError):
        return None


def _finite_sql_float(v: Any, default: float = 0.0) -> float:
    """NOT NULL REAL 列：非有限数钳为 default，避免 SQLite 把 NaN 当 NULL."""
    f = _maybe_float(v)
    return default if f is None else f


# ---------------------------------------------------------------------------
# Repo: attribution_snapshots
# ---------------------------------------------------------------------------


class AttributionSnapshotRepo:
    """业绩归因快照（每 N 秒由 AttributionEngine 写一行）."""

    @staticmethod
    def upsert(snapshot: dict[str, Any]) -> None:
        get_pool().get().execute(
            "INSERT OR REPLACE INTO attribution_snapshots("
            "snapshot_at_ms, trade_date, total_pnl, realized_pnl, unrealized_pnl, "
            "long_pnl, short_pnl, by_strategy, by_symbol, by_sector"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                int(snapshot["snapshot_at_ms"]),
                str(snapshot["trade_date"]),
                _finite_sql_float(snapshot.get("total_pnl", 0.0)),
                _finite_sql_float(snapshot.get("realized_pnl", 0.0)),
                _finite_sql_float(snapshot.get("unrealized_pnl", 0.0)),
                _finite_sql_float(snapshot.get("long_pnl", 0.0)),
                _finite_sql_float(snapshot.get("short_pnl", 0.0)),
                _dumps_strict(snapshot.get("by_strategy", {})),
                _dumps_strict(snapshot.get("by_symbol", {})),
                _dumps_strict(snapshot.get("by_sector", {})),
            ),
        )

    @staticmethod
    def latest() -> dict[str, Any] | None:
        row = (
            get_pool()
            .get()
            .execute("SELECT * FROM attribution_snapshots ORDER BY snapshot_at_ms DESC LIMIT 1")
            .fetchone()
        )
        if row is None:
            return None
        return _row_to_attribution(row)

    @staticmethod
    def history(trade_date: str, limit: int = 500) -> list[dict[str, Any]]:
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT * FROM attribution_snapshots WHERE trade_date=? "
                "ORDER BY snapshot_at_ms ASC LIMIT ?",
                (trade_date, max(1, min(limit, 5000))),
            )
            .fetchall()
        )
        return [_row_to_attribution(r) for r in rows]

    @staticmethod
    def for_archive(trade_date: str) -> list[dict[str, Any]]:
        """归档用全量日查询，不受 ``history()`` 展示上限 5000 约束."""
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT * FROM attribution_snapshots WHERE trade_date=? "
                "ORDER BY snapshot_at_ms ASC",
                (trade_date,),
            )
            .fetchall()
        )
        return [_row_to_attribution(r) for r in rows]

    @staticmethod
    def purge_older_than(keep_days: int = 90) -> int:
        # P2 sargable 修复 (2026-09-15): 同 DailyPnlRepo.purge_older_than, 列裸露走
        # idx_attr_date, 避免 julianday(trade_date) 包裹列的全表 SCAN.
        cur = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM attribution_snapshots "
                "WHERE trade_date < date('now', '-' || ? || ' days')",
                (keep_days,),
            )
        )
        return cur.rowcount


# ---------------------------------------------------------------------------
# Repo: nav_snapshots
# ---------------------------------------------------------------------------


class NavSnapshotRepo:
    """NAV 快照持久化（由 NAVActor 周期性写入）."""

    @staticmethod
    def upsert(snapshot: dict[str, Any], metrics: dict[str, Any] | None = None) -> None:
        metrics = metrics or {}
        raw_ts = snapshot.get("timestamp")
        if raw_ts is None:
            logger.warning("NavSnapshotRepo.upsert 拒绝无时间戳快照，避免 snapshot_at_ms=0 撞主键")
            return
        try:
            ts = float(raw_ts)
        except (TypeError, ValueError):
            ts = 0.0
        if not math.isfinite(ts) or ts <= 0:
            # 缺 timestamp 会撞 PK=0，第二次 INSERT OR REPLACE 静默丢行（R0Z3-003）。
            logger.warning("NavSnapshotRepo.upsert 拒绝无时间戳快照，避免 snapshot_at_ms=0 撞主键")
            return
        get_pool().get().execute(
            "INSERT OR REPLACE INTO nav_snapshots("
            "snapshot_at_ms, trade_date, nav_total, nav_per_unit, "
            "total_assets, total_liabilities, total_units, cash_balance, "
            "positions_market_value, estimated_fees, "
            "daily_return_pct, intraday_return_pct, intraday_drawdown_pct, "
            "annualized_volatility, valuation_summary, position_details"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                int(ts * 1000),
                _iso_date(),
                _finite_sql_float(snapshot.get("nav_total", 0.0)),
                _finite_sql_float(snapshot.get("nav_per_unit", 0.0)),
                _finite_sql_float(snapshot.get("total_assets", 0.0)),
                _finite_sql_float(snapshot.get("total_liabilities", 0.0)),
                _finite_sql_float(snapshot.get("total_units", 0.0)),
                _finite_sql_float(snapshot.get("cash_balance", 0.0)),
                _finite_sql_float(snapshot.get("positions_market_value", 0.0)),
                _finite_sql_float(snapshot.get("estimated_fees", 0.0)),
                _finite_sql_float(metrics.get("daily_return_pct", 0.0)),
                _finite_sql_float(metrics.get("intraday_return_pct", 0.0)),
                _finite_sql_float(metrics.get("intraday_drawdown_pct", 0.0)),
                _maybe_float(metrics.get("annualized_volatility")),
                _dumps_strict(snapshot.get("valuation_method_counts", {})),
                _dumps_strict(snapshot.get("position_details", [])),
            ),
        )

    @staticmethod
    def latest() -> dict[str, Any] | None:
        row = (
            get_pool()
            .get()
            .execute("SELECT * FROM nav_snapshots ORDER BY snapshot_at_ms DESC LIMIT 1")
            .fetchone()
        )
        if row is None:
            return None
        return _row_to_nav(row)

    @staticmethod
    def history(trade_date: str, limit: int = 500) -> list[dict[str, Any]]:
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT * FROM nav_snapshots WHERE trade_date=? "
                "ORDER BY snapshot_at_ms ASC LIMIT ?",
                (trade_date, max(1, min(limit, 5000))),
            )
            .fetchall()
        )
        return [_row_to_nav(r) for r in rows]

    @staticmethod
    def for_archive(trade_date: str) -> list[dict[str, Any]]:
        """归档用全量日查询，不受 ``history()`` 展示上限 5000 约束."""
        rows = (
            get_pool()
            .get()
            .execute(
                "SELECT * FROM nav_snapshots WHERE trade_date=? ORDER BY snapshot_at_ms ASC",
                (trade_date,),
            )
            .fetchall()
        )
        return [_row_to_nav(r) for r in rows]

    @staticmethod
    def purge_older_than(keep_days: int = 90) -> int:
        # P2 sargable 修复 (2026-09-15): 同 DailyPnlRepo.purge_older_than, 列裸露走
        # idx_nav_date, 避免 julianday(trade_date) 包裹列的全表 SCAN.
        cur = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM nav_snapshots WHERE trade_date < date('now', '-' || ? || ' days')",
                (keep_days,),
            )
        )
        return cur.rowcount


def _row_to_nav(row: sqlite3.Row) -> dict[str, Any]:
    try:
        valuation_summary = json.loads(row["valuation_summary"])
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("_row_to_nav JSON 解析失败 (valuation_summary): %s", e)
        valuation_summary = {}
    try:
        position_details = json.loads(row["position_details"])
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("_row_to_nav JSON 解析失败 (position_details): %s", e)
        position_details = []
    return {
        "snapshot_at_ms": int(row["snapshot_at_ms"]),
        "trade_date": str(row["trade_date"]),
        "nav_total": float(row["nav_total"]),
        "nav_per_unit": float(row["nav_per_unit"]),
        "total_assets": float(row["total_assets"]),
        "total_liabilities": float(row["total_liabilities"]),
        "total_units": float(row["total_units"]),
        "cash_balance": float(row["cash_balance"]),
        "positions_market_value": float(row["positions_market_value"]),
        "estimated_fees": float(row["estimated_fees"]),
        "daily_return_pct": float(row["daily_return_pct"]),
        "intraday_return_pct": float(row["intraday_return_pct"]),
        "intraday_drawdown_pct": float(row["intraday_drawdown_pct"]),
        "annualized_volatility": _maybe_float(row["annualized_volatility"]),
        "valuation_summary": valuation_summary,
        "position_details": position_details,
    }


def _row_to_attribution(row: sqlite3.Row) -> dict[str, Any]:
    try:
        by_strategy = json.loads(row["by_strategy"])
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("_row_to_attribution JSON 解析失败 (by_strategy): %s", e)
        by_strategy = {}
    try:
        by_symbol = json.loads(row["by_symbol"])
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("_row_to_attribution JSON 解析失败 (by_symbol): %s", e)
        by_symbol = {}
    try:
        by_sector = json.loads(row["by_sector"])
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("_row_to_attribution JSON 解析失败 (by_sector): %s", e)
        by_sector = {}
    return {
        "snapshot_at_ms": int(row["snapshot_at_ms"]),
        "trade_date": str(row["trade_date"]),
        "total_pnl": float(row["total_pnl"]),
        "realized_pnl": float(row["realized_pnl"]),
        "unrealized_pnl": float(row["unrealized_pnl"]),
        "long_pnl": float(row["long_pnl"]),
        "short_pnl": float(row["short_pnl"]),
        "by_strategy": by_strategy,
        "by_symbol": by_symbol,
        "by_sector": by_sector,
    }


# ---------------------------------------------------------------------------
# Repo: jti_revoked (JWT token 撤销持久化)
# ---------------------------------------------------------------------------


class RevokedJtiRepo:
    """JWT 撤销 token 的 SQLite 持久化.

    替换 auth.py 中基于 JSON 文件的 ``_JTI_REVOKED``，保证 Web 进程重启后
    已注销的 token 仍然被拒绝.
    """

    @staticmethod
    def add(jti: str, expires_at: float) -> None:
        conn = get_pool().get()
        conn.execute(
            "INSERT OR REPLACE INTO jti_revoked(jti, expires_at, revoked_at) VALUES (?, ?, ?)",
            (jti, expires_at, clock.wall_sec()),
        )

    @staticmethod
    def is_revoked(jti: str) -> bool:
        conn = get_pool().get()
        cur = conn.execute(
            "SELECT 1 FROM jti_revoked WHERE jti = ? AND expires_at > ?",
            (jti, clock.wall_sec()),
        )
        return cur.fetchone() is not None

    @staticmethod
    def load_all_active() -> dict[str, float]:
        """启动时加载所有仍未过期（含尚未 TTL 到期）的撤销记录到内存.
        返回 {jti: expires_at}，用于 auth.py 内存缓存初始化.
        """
        conn = get_pool().get()
        rows = conn.execute(
            "SELECT jti, expires_at FROM jti_revoked WHERE expires_at > ?",
            (clock.wall_sec(),),
        ).fetchall()
        return {str(row["jti"]): float(row["expires_at"]) for row in rows}

    @staticmethod
    def purge_expired() -> int:
        """清理已过期的撤销记录，定期调用防止表膨胀.返回删除行数."""
        conn = get_pool().get()
        cur = conn.execute(
            "DELETE FROM jti_revoked WHERE expires_at <= ?",
            (clock.wall_sec(),),
        )
        return cur.rowcount


class AccountLockoutRepo:
    """账户锁定状态的 SQLite 持久化 (2026-08-08 安全审计残余风险修复).

    替代 auth.py 中基于 JSON 文件的 ``account_lockout_state.json``：
    锁定状态 (fail_count / last_ts) 跨 Web 进程重启保持，与 jti_revoked
    的持久化方案一致，语义为「失败计数 + wall-clock 时间戳」.
    """

    @staticmethod
    def upsert(username: str, fail_count: int, last_ts: float) -> None:
        """写入或更新某账户的失败计数与最近失败时间戳."""
        conn = get_pool().get()
        conn.execute(
            "INSERT OR REPLACE INTO account_lockout(username, fail_count, last_ts) "
            "VALUES (?, ?, ?)",
            (username, int(fail_count), float(last_ts)),
        )

    @staticmethod
    def delete(username: str) -> None:
        """删除某账户的锁定状态（登录成功后调用）."""
        conn = get_pool().get()
        conn.execute("DELETE FROM account_lockout WHERE username = ?", (username,))

    @staticmethod
    def load_all_active(now: float, duration: float) -> dict[str, tuple[int, float]]:
        """启动时加载所有未过期的锁定状态到内存.

        Returns:
            {username: (fail_count, last_ts)} — 仅保留 last_ts 距今仍在
            ``duration`` 内的条目，避免恢复已过期的"幽灵锁定".
        """
        conn = get_pool().get()
        rows = conn.execute(
            "SELECT username, fail_count, last_ts FROM account_lockout WHERE last_ts > ?",
            (now - duration,),
        ).fetchall()
        return {
            str(row["username"]): (int(row["fail_count"]), float(row["last_ts"])) for row in rows
        }

    @staticmethod
    def purge_expired(now: float, duration: float) -> int:
        """清理过期条目，防止表膨胀.返回删除行数."""
        conn = get_pool().get()
        cur = conn.execute(
            "DELETE FROM account_lockout WHERE last_ts <= ?",
            (now - duration,),
        )
        return cur.rowcount


# ---------------------------------------------------------------------------
# Database Maintenance: backup + VACUUM
# ---------------------------------------------------------------------------


# P-02（2026-09-15 持久化审计）: backup 并发单飞锁。旧实现被两个线程同时触达时
# （SIGUSR1 后台线程 + run_scheduled），dest 文件名秒级时间戳同名 → 两个 dest
# 连接交叉写同一文件 → 备份损坏。acquire(blocking=False) 占用中直接跳过。
_backup_single_flight = threading.Lock()


class DatabaseMaintenance:
    """生产级 SQLite 维护：在线备份 + VACUUM + 完整性检查.

    调用约定：
    - ``backup()`` 使用 sqlite3 内置 online backup API，写入时不阻塞读.
    - ``vacuum()`` 重建数据库文件释放空洞.
    - ``integrity_check()`` 运行 PRAGMA integrity_check 快速检测损坏.
    - ``purge_old_data()`` 统一清理各表过期记录.
    - ``run_scheduled()`` 一站式：backup → purge → vacuum → integrity_check.
    """

    DEFAULT_BACKUP_DIR = "data/backups"
    DEFAULT_KEEP_DAYS = 7  # Parquet 归档引入后，SQLite 只保留 7 天热数据
    DEFAULT_MAX_BACKUPS = 7
    #: 最近一次 ``backup()`` 产物的可恢复性校验结果（R6-05 内联校验的落点）。
    #: B2（24h 审计 20260929 轮，20260930 清偿）：``run_scheduled`` 的删数据闸
    #: 据此判定「有效备份」—— 备份落盘但校验未过时同样跳过 purge（此前只看
    #: ``backup()`` 非 None，坏盘上「不可恢复的备份」照样放行删除）。仅由
    #: ``_backup_locked`` 在发布成功路径写入、``run_scheduled`` 紧随消费
    #: （维护 worker 单线程调用链，无并发写者）。
    last_backup_verify: dict[str, Any] | None = None

    @staticmethod
    def backup(
        backup_dir: str | None = None,
        max_backups: int | None = None,
    ) -> Path | None:
        """在线备份到 ``backup_dir``，保留最近 ``max_backups`` 份（**同日只留最新一份**）.

        使用 sqlite3 内置 ``.backup()`` API：不阻塞读、不丢 WAL 事务.

        轮转口径（AUD-07，2026-09-29）：份数是**硬上限**，且**同一自然日最多保留
        1 份（当日最新）** —— 引擎启动备份 + 15:35 窗口 + 重启重跑会在同一天产多份，
        旧实现让同日重复份吃掉轮转名额（生产实证：7 份只覆盖 4 个自然日）。同日塌缩后
        ``max_backups`` 份 ≈ ``max_backups`` 个自然日的日度安全网，磁盘上限不变。
        """
        # P-02（2026-09-15 持久化审计）: 单飞保护 —— 备份在飞时并发触发直接
        # 跳过（返回 None），封死「双 dest 连接交叉写同一秒级同名文件」损坏窗口。
        if not _backup_single_flight.acquire(blocking=False):
            logger.warning("[persistence] backup 已在执行中，本次触发跳过（单飞保护）")
            return None
        try:
            return DatabaseMaintenance._backup_locked(backup_dir, max_backups)
        finally:
            _backup_single_flight.release()

    @staticmethod
    def _backup_locked(
        backup_dir: str | None = None,
        max_backups: int | None = None,
    ) -> Path | None:
        """真实备份路径（调用方须已持有 ``_backup_single_flight``）."""
        pool = get_pool()
        src_path = pool._path
        if src_path and not Path(src_path).exists():
            logger.warning("[persistence] 备份源数据库不存在: %s", src_path)
        # R-11 收敛 (2026-05-09): os.environ → ConfigManager (persistence.{backup_dir,backup_max_count}).
        from my_trader_pkg.env_utils import env_int, env_str

        cfg_backup_dir = env_str("MT_PERSISTENCE_BACKUP_DIR", "").strip()
        cfg_backup_max = env_int("MT_PERSISTENCE_BACKUP_MAX_COUNT", 7)
        dest_dir = Path(
            backup_dir or cfg_backup_dir or str(Path(_resolved_db_path()).parent / "backups")
        )
        # 目录建不出来（被文件占位 / 无权限）须按「失败返回 None」契约返回 ——
        # run_hft_engine 启动护栏 `if _startup_backup is None` 与 run_scheduled 的
        # F08 分支都以 None 为判据。此前 mkdir 在 try 之外会抛 FileExistsError，
        # 使两条护栏失效（2026-09-29 独立审计 P3-4 实证）。
        try:
            dest_dir.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            logger.error("[persistence] 备份目录不可用 %s: %s", dest_dir, e)
            return None
        max_backups = max_backups or cfg_backup_max
        # MT_PERSISTENCE_BACKUP_MAX_COUNT=0 / 负数会让 backups[0:] 删光刚写出的安全网，
        # 调用方仍把 dest_path 当成功。0 当「不保留」清网，当「无限」撑盘；回退默认 7。
        if max_backups <= 0:
            logger.warning(
                "[persistence] backup_max_count=%s 非法，回退 DEFAULT_MAX_BACKUPS=%s",
                max_backups,
                DatabaseMaintenance.DEFAULT_MAX_BACKUPS,
            )
            max_backups = DatabaseMaintenance.DEFAULT_MAX_BACKUPS

        ts = int(clock.wall_sec())
        dest_name = f"hx_state_{_iso_date()}_{ts}.db"
        dest_path = dest_dir / dest_name
        # 原子发布（2026-09-29 独立审计 P2-1）：先写 ``.db.tmp`` 再 os.replace。
        # 直接写最终文件名时，守护线程被解释器丢弃（进程强杀/退出）会留下**截断**
        # 的 hx_state_*.db —— 它既占 MT_PERSISTENCE_BACKUP_MAX_COUNT 名额挤掉好备份，又让
        # restore_and_verify verify-local（只校验 mtime 最新一份）报假失败。
        # tmp 名不匹配 ``hx_state_*.db``（轮转）与 ``*.db``（恢复工具）两处 glob。
        tmp_path = dest_dir / f"{dest_name}.tmp"

        dest_conn: sqlite3.Connection | None = None
        published = False
        try:
            src_conn = pool.get()
            dest_conn = sqlite3.connect(str(tmp_path))
            src_conn.backup(dest_conn)
            # 先关连接刷盘再发布：发布出去的必须是完整可打开的库
            dest_conn.close()
            dest_conn = None
            # Path.replace → os.replace（同目录内原子改名）
            tmp_path.replace(dest_path)
            published = True
            logger.info(
                f"[persistence] backup 完成 → {dest_path} ({dest_path.stat().st_size} bytes)"
            )
        except Exception as e:
            logger.error(f"[persistence] backup 失败: {e}")
        finally:
            # R4-08-PY 修复(2026-06-12): 旧实现仅在成功路径下
            # `dest_conn.close()`, 异常路径不关闭. 未关闭 SQLite 连接会
            # 留下 -wal / -shm 残留未刷盘, 后续同名 backup 撞残缺副本.
            if dest_conn is not None:
                try:
                    dest_conn.close()
                except Exception:
                    logger.debug("[persistence] backup dest_conn close 失败", exc_info=True)

        if not published:
            # tmp 清理必须在连接关闭之后：Windows 上句柄未释放时 unlink 会被拒。
            # exists()/unlink 在备份目录无搜索位时会再抛 PermissionError，
            # 打断 return None，让 SIGUSR1 / run_scheduled 整段 abort。
            with contextlib.suppress(OSError):
                if tmp_path.exists():
                    tmp_path.unlink()
            return None

        # 中断残留 tmp 清理：强杀留下的半成品不匹配 hx_state_*.db（不占轮转名额），
        # 但会一直占磁盘；>1 天视为陈旧（实测最长备份 ~23 分钟）。
        # 实现 = common/atomic_io.cleanup_stale_temp_files（唯一权威，intel 侧同源；
        # 2026-09-30 独立盲审 P3-2：把 intel 侧对齐到同一实现，禁止各写一份 glob）。
        from my_trader_pkg.common.atomic_io import cleanup_stale_temp_files

        cleanup_stale_temp_files(dest_dir, ["hx_state_*.db.tmp"], log=logger)

        # R6-05（2026-09-21 第六轮缺口）：备份后内联可恢复性校验——让每份日度
        # 备份自动获得「真的可恢复」证据（integrity_check + 关键表存在）。此前
        # 「备份可恢复」从未被证明（restore_and_verify.py 是孤儿且表名契约漂移）。
        # B2（20260930）：结果落到类属性 ``last_backup_verify``，供 ``run_scheduled``
        # 的删数据闸消费（见其 docstring）。
        verify = DatabaseMaintenance.verify_backup(dest_path)
        DatabaseMaintenance.last_backup_verify = dict(verify)
        if not verify.get("ok"):
            logger.error(
                "[persistence] 备份可恢复性校验未通过: %s (integrity=%s missing=%s error=%s)",
                dest_path.name,
                verify.get("integrity"),
                verify.get("missing_tables"),
                verify.get("error"),
            )
            if not dest_path.exists():
                # 诚实失败（P2-1 同源）：校验窗口内被外部删除/竞争覆盖 —— 不得把
                # 不存在的路径当「成功」返回（消费方以非 None 判有效备份）。
                logger.error(
                    "[persistence] 备份在发布后消失（外部删除/竞争）: %s —— 本轮按失败返回",
                    dest_path.name,
                )
                return None
            # B1（24h 审计 20260930R3 清偿）：校验未过 ⇒ 本轮**跳过轮转**（含同日
            # 塌缩）—— 塌缩会把当日早间已证有效的好备份当「同日旧份」删掉，而
            # ``keep_path`` 只保护本轮**不可恢复**的产物；「无有效备份不删数据」
            # 不变式须同样护住备份安全网自身（删光好备份后真出事无恢复点）。
            # 备份文件保留、诚实返回（下一轮好备份再执行轮转）；intel 侧同型
            # 已由 ``rotate=False`` + 校验后轮转收口。
            return dest_path

        # 清理旧备份：同一自然日只留最新一份，再保留最近 max_backups 份（见 _rotate_backups）。
        # 刚发布的 dest_path 传进去做「永不删」排除（跨进程同日均份竞争下也不删本轮成果）。
        try:
            removed = DatabaseMaintenance._rotate_backups(
                dest_dir, max_backups, keep_path=dest_path
            )
            for name in removed:
                logger.debug(f"[persistence] 清理旧备份: {name}")
        except Exception as e:
            logger.warning(f"[persistence] 清理旧备份失败: {e}")

        if not dest_path.exists():
            # 诚实失败：本轮发布的备份已不在（被外部删除/竞争覆盖）—— 消费方
            # （启动护栏 / run_scheduled F08 / 外置维护入口）都以「非 None」判有效备份，
            # 返回一个不存在的路径会绕过「无有效备份不删数据」不变式（独立盲审 P2-1）。
            logger.error(
                "[persistence] 备份在发布后消失（外部删除/竞争）: %s —— 本轮按失败返回",
                dest_path.name,
            )
            return None

        return dest_path

    @staticmethod
    def _backup_day_key(path: Path) -> str:
        """备份所属的**自然日**键（CN 日历日）：优先取文件名（``hx_state_<YYYY-MM-DD>_<ts>.db``）.

        文件名日期由 ``_iso_date()`` 生成（``datetime.now(CN_TZ)``）。**不可解析名 ⇒
        异常产物组键** ``~文件名``（不读 mtime）—— 与 intel 侧 ``_intel_backup_day_seq``
        及 ``docs/audit-archive/batch-20261025/备份保留契约_同日去重_20260929.md`` §2 规则 4 同源（B2 收口，
        20260930R3）：原 mtime 兜底会把改名/运维产物归入真实自然日，同日塌缩时
        顶掉当日正式备份（#6751 在 intel 侧已修的同型反噬，persistence 侧漏改）。
        """
        parts = path.stem.split("_")
        if len(parts) >= 3 and len(parts[2]) == 10 and parts[2][4] == "-":
            return parts[2]
        from my_trader_pkg.common.atomic_io import ATYPICAL_DAY_PREFIX

        return f"{ATYPICAL_DAY_PREFIX}{path.name}"

    @staticmethod
    def _backup_day_seq(path: Path) -> tuple[str, int]:
        """``(自然日键, ts 序号)``：日键见 :meth:`_backup_day_key`（CN 日历日）.

        序号取文件名末段转 int（解析不了退 0）—— 与 mtime_ns 组成全序；ts 未零填充
        ⇒ 不能用名字字符串兜底（``"999" > "1000"`` 会让更旧的份当选 keeper）。
        """
        parts = path.stem.split("_")
        try:
            seq = int(parts[-1])
        except (ValueError, IndexError):
            seq = 0
        return (DatabaseMaintenance._backup_day_key(path), seq)

    @staticmethod
    def _rotate_backups(
        dest_dir: Path, max_backups: int, keep_path: Path | None = None
    ) -> list[str]:
        """按**自然日**轮转 ``hx_state_*.db``：同日只留最新一份 + 保留最近 N 份.

        AUD-07（2026-09-29 独立审计；口径见 ``docs/audit-archive/batch-20261025/备份保留契约_同日去重_20260929.md``）：
        旧实现只按「份数」切片、不识同日重复 —— 引擎启动备份（#6580 FIX-4）+ 15:35 维护窗
        + 重启后 ``done_dates`` 内存态重跑会在同一天产多份，把轮转名额吃光（生产实证：
        ``data/backups`` 7 份只覆盖 4 个自然日）。

        实现 = :func:`my_trader_pkg.common.atomic_io.rotate_daily_backups`（**唯一权威**，
        与 intel 库备份共用；同语义双实现已收敛）。本方法只负责本域的日键解析与日志通道。
        """
        from my_trader_pkg.common.atomic_io import rotate_daily_backups

        return rotate_daily_backups(
            dest_dir,
            "hx_state_*.db",
            day_seq=DatabaseMaintenance._backup_day_seq,
            keep_days=max_backups,
            keep_path=keep_path,
            log=logger,
        )

    @staticmethod
    def vacuum() -> bool:
        """VACUUM 重建数据库文件，回收空洞空间.

        注意：VACUUM 需要短暂排他锁，应在非交易时段执行.
        """
        try:
            conn = get_pool().get()
            before_size = (
                conn.execute("PRAGMA page_count").fetchone()[0]
                * conn.execute("PRAGMA page_size").fetchone()[0]
            )
            conn.execute("VACUUM")
            after_size = (
                conn.execute("PRAGMA page_count").fetchone()[0]
                * conn.execute("PRAGMA page_size").fetchone()[0]
            )
            reclaimed = before_size - after_size
            if reclaimed > 1024 * 1024:
                logger.info(f"[persistence] VACUUM 完成，释放 {reclaimed / 1024 / 1024:.1f} MB")
            else:
                logger.debug(f"[persistence] VACUUM 完成，释放 {reclaimed} bytes")
            return True
        except Exception as e:
            logger.error(f"[persistence] VACUUM 失败: {e}")
            return False

    @staticmethod
    def integrity_check() -> dict[str, Any]:
        """运行 PRAGMA integrity_check 快速检测数据库损坏."""
        try:
            conn = get_pool().get()
            rows = conn.execute("PRAGMA integrity_check").fetchall()
            errors = [r[0] for r in rows if r[0] != "ok"]
            result = {"ok": len(errors) == 0, "details": errors}
            if errors:
                logger.error(f"[persistence] integrity_check 发现 {len(errors)} 项异常")
            return result
        except Exception as e:
            logger.error(f"[persistence] integrity_check 失败: {e}")
            return {"ok": False, "details": [str(e)]}

    #: R6-05：备份可恢复性校验的核心表（对齐本文件真实建表；缺任一即不可恢复）。
    #: 本元组是**跨版本超集**权威：版本条件表（v22 恢复标志）由 ``verify_backup``
    #: 按**备份自身**的 ``PRAGMA user_version`` 过滤。禁止在门控处再 append ——
    #: 2026-09-29 独立审计实证：append 与元组重复 ⇒ missing_tables 双计，
    #: 且 v21 及更旧库被误判「缺表不可恢复」（tests/test_restore_verify_r6.py 6 例红）。
    _BACKUP_CRITICAL_TABLES = (
        "engine_today_buy",
        # v22（存储生命周期运行验收 2026-09-28 对齐）：恢复标志表与
        # engine_today_buy 同族；仅 v22+ 库存在，旧库不得按缺表判不可恢复
        "engine_today_buy_incomplete",
        "broker_orders",
        "algo_orders",
        "conditional_orders",
        "nav_snapshots",
        "daily_pnl",
    )

    @staticmethod
    def verify_backup(db_path: Path | str) -> dict[str, Any]:
        """只读校验一份备份库可恢复性：PRAGMA integrity_check + 关键表存在性。

        R6-05：让「备份可恢复」每次备份自动得证（此前从无证明）。与
        ``scripts/restore_and_verify.verify_backup_db`` 同源语义：本处内联于引擎
        自动校验每份新备份；脚本版保持 stdlib-only 独立（恢复工具不得依赖
        可能损坏的包）——有意分层，非重复实现。fail-safe：异常 → ok=False+error，不抛。
        """
        out: dict[str, Any] = {
            "ok": False,
            "integrity": "",
            "missing_tables": [],
            "path": str(db_path),
        }
        conn = None
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            cur = conn.cursor()
            cur.execute("PRAGMA integrity_check")
            out["integrity"] = cur.fetchone()[0]
            cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
            tables = {r[0] for r in cur.fetchall()}
            # 去重：missing_tables 是「缺失关键表」清单（恢复判定与 AER-SD-6 类全量
            # 集合断言都按集合等值核对），同名重复成员会污染该契约。脚本侧另有
            # present_tables 全量清单契约（restore_and_verify.verify_backup_db）。
            required = list(dict.fromkeys(DatabaseMaintenance._BACKUP_CRITICAL_TABLES))
            # v21 已删除持仓副本；v22 的恢复污染标志必须随今买量一起恢复。
            # 清单为跨版本超集 ⇒ 按**备份自身版本**过滤（旧库无该表，不得判缺）。
            if conn.execute("PRAGMA user_version").fetchone()[0] < 22:
                required = [t for t in required if t != "engine_today_buy_incomplete"]
            out["missing_tables"] = [t for t in required if t not in tables]
            out["ok"] = out["integrity"] == "ok" and not out["missing_tables"]
        except Exception as e:  # 校验失败不该掀翻备份流程
            out["error"] = str(e)
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()
        return out

    @staticmethod
    def purge_old_data(keep_days: int | None = None) -> dict[str, int]:
        """统一清理各 Repo 的过期记录."""
        # audit v10 P1-1: R-11 收敛 — 走 ConfigManager 单源 schema 注册
        # persistence.db_keep_days (schema 默认 7 = "SQLite 保留 7 天热数据",
        # 与 DEFAULT_KEEP_DAYS=7 协同; Parquet 归档 30 天是 archive 侧口径).
        if keep_days is None:
            try:
                from my_trader_pkg.configs import get_config

                keep = int(
                    get_config().get_int(
                        "persistence.db_keep_days", DatabaseMaintenance.DEFAULT_KEEP_DAYS
                    )
                )
            except Exception as e:
                logger.warning(
                    f"[persistence] ConfigManager 读取 persistence.db_keep_days 失败,回退 env_int: {e}"
                )
                from my_trader_pkg.env_utils import env_int

                keep = env_int("MT_PERSISTENCE_DB_KEEP_DAYS", DatabaseMaintenance.DEFAULT_KEEP_DAYS)
        else:
            keep = keep_days
        # B9 修复 (2026-09-15): 对照 backup() 对 max_backups<=0 的防护修法.
        # keep=0/负数时 julianday('now') 与当日零点差 ≈0.14 > 0 → 当天热数据
        # 也被判过期全删 (tca 路径 finished_at_ms < now 同样全删); 误配一脚油门
        # 清空全部热数据. 非法值回退 DEFAULT_KEEP_DAYS 保住安全网.
        if keep <= 0:
            logger.warning(
                "[persistence] db_keep_days=%s 非法，回退 DEFAULT_KEEP_DAYS=%s",
                keep,
                DatabaseMaintenance.DEFAULT_KEEP_DAYS,
            )
            keep = DatabaseMaintenance.DEFAULT_KEEP_DAYS
        results = {}
        try:
            # P-01（2026-09-15 持久化审计）+ 独立审计 MF-1 清偿（同日）:
            # daily_pnl 保留期独立为 max(keep, 365)——它**不在** Parquet 归档清单
            # （persistence_bridge 只归档 nav/attribution/tca），消费方为
            # ai_tools.risk_query：query_var 默认 60 日窗口，**_query_drawdown_path
            # 默认 window=252（交易日，上限 1000）**。统一按热 keep(7d) 清理 =
            # 无归档删数据 + AI 风险查询窗口被清空。252 交易日 ≈ 365 自然日；
            # 取 365 保证默认回撤查询全窗可见（>252 交易日的更大 window 请求
            # 属显式越界，由 load_recent_series 空窗返回自然可见，不静默截断）。
            results["daily_pnl"] = DailyPnlRepo.purge_older_than(max(keep, 365))
        except Exception as e:
            logger.warning(f"[persistence] daily_pnl purge failed: {e}")
            results["daily_pnl"] = 0
        try:
            results["tca_records"] = TcaRecordRepo.purge_older_than(keep)
        except Exception as e:
            logger.warning(f"[persistence] tca_records purge failed: {e}")
            results["tca_records"] = 0
        try:
            results["attribution_snapshots"] = AttributionSnapshotRepo.purge_older_than(keep)
        except Exception as e:
            logger.warning(f"[persistence] attribution_snapshots purge failed: {e}")
            results["attribution_snapshots"] = 0
        try:
            results["nav_snapshots"] = NavSnapshotRepo.purge_older_than(keep)
        except Exception as e:
            logger.warning(f"[persistence] nav_snapshots purge failed: {e}")
            results["nav_snapshots"] = 0
        try:
            results["conditional_orders_terminal"] = ConditionalOrderRepo.delete_all_terminal()
        except Exception as e:
            logger.warning(f"[persistence] conditional_orders_terminal purge failed: {e}")
            results["conditional_orders_terminal"] = 0
        try:
            # ED-C12/C13 清偿（2026-09-22）：audit_events 是唯一零 retention 的事件流表
            # （4.3 万行/天无界增长）。审计事件保留期独立为 365 天（> logs 治理 200 天
            # 口径，对齐 daily_pnl 的合规范例），不随热 keep(7d) 清理。
            results["audit_events"] = DatabaseMaintenance.purge_audit_events(365)
        except Exception as e:
            logger.warning(f"[persistence] audit_events purge failed: {e}")
            results["audit_events"] = 0
        logger.info(f"[persistence] purge_old_data (keep={keep}d): {results}")
        return results

    @staticmethod
    def purge_audit_events(keep_days: int = 365) -> int:
        """审计事件流 retention（ED-C12/C13，2026-09-22）.

        ``audit_events`` 由 ``common/dyn_audit_sqlite`` 高频写入且此前零清理
        （无界增长）。sargable 走 ``idx_audit_events_ts``（列裸露不包裹），
        裁掉 ``ts_ns < now - keep_days`` 的历史行；``keep_days`` 下限 365
        （审计合规口径，防止误配一脚清空审计流）。
        """
        if keep_days < 365:
            logger.warning(
                "[persistence] audit_events keep_days=%s 低于审计保留下限 365，按 365 执行",
                keep_days,
            )
            keep_days = 365
        cutoff_ns = clock.wall_ns() - keep_days * 86_400_000_000_000
        cur = get_pool().get().execute("DELETE FROM audit_events WHERE ts_ns < ?", (cutoff_ns,))
        return cur.rowcount

    @staticmethod
    def run_scheduled() -> dict[str, Any]:
        """一站式计划维护：backup → purge → vacuum → integrity_check.

        建议通过 本机进程 timer 或 cron 在非交易时段（如 15:30）触发.

        F08 守卫（存储生命周期运行验收 2026-09-28）：备份失败（None）时
        **跳过 purge** —— 隔离演练实证备份目录拒写下 ``backup="failed"`` 后
        purge 照删 256,171 行 nav；生产 intel 侧同型（09-23 备份失败后流程
        继续记 ``backup=None integrity_ok=True``）。统一不变式：**无有效备份
        不删数据**（vacuum/integrity 仍执行——二者不删数据）。调用方
        （db_maintenance 循环）据 ``backup=="failed"`` 判失败并重试。

        B2（24h 审计 20260929 轮，20260930 清偿）：「有效」= 备份落盘**且**
        R6-05 内联可恢复性校验通过（``last_backup_verify["ok"]``）。此前判据
        只看 ``backup()`` 非 None —— 校验失败仅记 error 不影响返回 ⇒ 坏盘上
        「落盘但不可恢复」的备份照样放行 purge，删后无可用恢复点，与不变式
        字面不符。校验未过 ⇒ 跳过 purge 并 ERROR（备份文件保留，下一轮重试）。
        """
        report: dict[str, Any] = {"ts": clock.wall_sec()}
        backup_dest = DatabaseMaintenance.backup()
        verify = DatabaseMaintenance.last_backup_verify or {}
        if backup_dest is None:
            report["backup"] = "failed"
            report["purge"] = {"skipped": "backup_failed_no_purge"}
            logger.error(
                "[persistence] run_scheduled: backup 失败, 本轮跳过 purge (无有效备份不删数据)"
            )
        elif not verify.get("ok"):
            report["backup"] = str(backup_dest)
            report["purge"] = {"skipped": "backup_verify_failed_no_purge"}
            logger.error(
                "[persistence] run_scheduled: 备份可恢复性校验未过 (%s), 本轮跳过 purge "
                "(无有效备份不删数据; integrity=%s missing=%s error=%s)",
                backup_dest.name,
                verify.get("integrity"),
                verify.get("missing_tables"),
                verify.get("error"),
            )
        else:
            report["backup"] = str(backup_dest)
            report["purge"] = DatabaseMaintenance.purge_old_data()
        report["vacuum"] = DatabaseMaintenance.vacuum()
        report["integrity"] = DatabaseMaintenance.integrity_check()
        return report


def _iso_date() -> str:
    from datetime import datetime as _datetime

    from my_trader_pkg.common.tz_utils import CN_TZ

    today = _datetime.now(CN_TZ).strftime("%Y-%m-%d")
    return today


def _cn_day_start_ms() -> int:
    """CN 交易日零点的 epoch 毫秒，与 ``_iso_date`` / 归档日界同源。"""
    from datetime import datetime as _datetime

    from my_trader_pkg.common.tz_utils import CN_TZ

    now = _datetime.now(CN_TZ)
    start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start.timestamp() * 1000)


_backup_requested = threading.Event()


def _ensure_backup_on_signal(signum: int, frame: Any) -> None:
    """SIGUSR1 信号处理器：仅设置标志，不在信号处理器中执行非异步信号安全操作."""
    _backup_requested.set()


# 注册 SIGUSR1 处理器（Linux only）
try:
    import signal

    signal.signal(signal.SIGUSR1, _ensure_backup_on_signal)
except (AttributeError, ImportError, ValueError):
    logger.debug("SIGUSR1 处理器注册失败，按无信号能力继续: %r", sys.platform, exc_info=True)
    pass  # Windows 不支持 SIGUSR1


# ---------------------------------------------------------------------------
# Repo: broker_orders (引擎崩溃恢复)
# ---------------------------------------------------------------------------


class BrokerOrderRepo:
    """发往柜台的原子订单生命周期持久化.

    引擎崩溃后重启时，由此表恢复未终态的订单状态，查询柜台对账并补回报.
    """

    @staticmethod
    def upsert(record: dict[str, Any]) -> bool:
        """写入/更新订单行。

        BS-E03（业务状态专项 20260928 追补）：record 可携带控制键
        _expect_ts_updated（int）实现**乐观 CAS** —— 仅当库内当前
        ts_updated 等于该期望值才落写（防崩溃恢复的跨 await 读-改-写
        被 SDK 回调线程的新鲜写覆盖）；不携带则保持旧语义（无条件写，
        回调线程是当下柜台事实的写方）。CAS 未命中返回 False，不改库。
        """
        conn = get_pool().get()
        expect_ts = record.pop("_expect_ts_updated", None)
        if expect_ts is not None:
            cur = conn.execute(
                "SELECT ts_updated FROM broker_orders WHERE client_order_id=? AND venue=?",
                (str(record["client_order_id"]), str(record.get("venue") or "HUAXIN")),
            ).fetchone()
            if cur is None or int(cur[0] or 0) != int(expect_ts):
                return False
        # P0-A A1 (2026-08-09): venue 维度隔离（HUAXIN/XTQUANT/CTP）。
        # 默认 'HUAXIN' 保持向后兼容——既有调用方未传 venue 时写华鑫语义。
        # ON CONFLICT 保留既有 venue（broker_orders.venue），避免意外把订单改到
        # 别的柜台（独立审计 2026-08-09 修复：COALESCE(excluded.venue, ...) 恒取
        # 新值，与同 coid 跨柜台冲突时的「保留」意图相反）。
        # R2F-201（2026-08-17）：本修复随 #3222 引入后遭 #3238 大型 squash 意外
        # 回退（upsert/delete/回归测试三处同删），此处按 #3222 原版恢复。
        venue = str(record.get("venue") or "HUAXIN")
        conn.execute(
            "INSERT INTO broker_orders("
            "client_order_id, status, venue_order_id, symbol, side, "
            "total_qty, filled_qty, price, avg_fill_price, "
            "strategy_id, instrument_id, exchange, market_id, "
            "order_type, error_msg, ts_submitted, ts_updated, venue"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(client_order_id) DO UPDATE SET "
            "status=excluded.status, "
            "venue_order_id=COALESCE(excluded.venue_order_id, broker_orders.venue_order_id), "
            "venue=broker_orders.venue, "
            "filled_qty=excluded.filled_qty, "
            "avg_fill_price=excluded.avg_fill_price, "
            "error_msg=excluded.error_msg, "
            "ts_submitted=excluded.ts_submitted, "
            "ts_updated=excluded.ts_updated",
            (
                str(record["client_order_id"]),
                str(record.get("status", "SUBMITTING")),
                str(record["venue_order_id"]) if record.get("venue_order_id") else None,
                str(record.get("symbol", "")),
                str(record.get("side", "")),
                int(_finite_sql_float(record.get("total_qty", 0), default=0.0)),
                int(_finite_sql_float(record.get("filled_qty", 0), default=0.0)),
                _maybe_float(record.get("price")),
                _maybe_float(record.get("avg_fill_price")),
                str(record.get("strategy_id", "")),
                str(record.get("instrument_id", "")),
                str(record.get("exchange", "")),
                str(record.get("market_id", "")),
                str(record.get("order_type", "LIMIT")),
                str(record.get("error_msg", "")) if record.get("error_msg") else None,
                int(record.get("ts_submitted", 0)),
                int(record.get("ts_updated", 0)),
                venue,
            ),
        )
        return True

    @staticmethod
    def delete(client_order_id: str, venue: str | None = None) -> None:
        # P0-A A1 补齐（2026-08-09 独立审计发现遗漏）：venue 过滤——共享 DB 多柜台
        # 部署下不带 venue 的 delete 会跨柜台误删同 coid 的恢复记录（XTQUANT 终态
        # 回调误删 HUAXIN 未决单）。venue=None 保持旧行为（向后兼容）。
        # R2F-201（2026-08-17）：随 #3222 引入后遭 #3238 意外回退，按原版恢复。
        if venue is not None:
            get_pool().get().execute(
                "DELETE FROM broker_orders WHERE client_order_id=? AND venue=?",
                (client_order_id, venue),
            )
        else:
            get_pool().get().execute(
                "DELETE FROM broker_orders WHERE client_order_id=?", (client_order_id,)
            )

    @staticmethod
    def load_active(venue: str | None = None) -> list[dict[str, Any]]:
        # P0-A A1: venue=None 时加载全部（向后兼容）；否则按 venue 隔离。
        if venue is not None:
            rows = (
                get_pool()
                .get()
                .execute(
                    "SELECT * FROM broker_orders "
                    "WHERE venue = ? AND status IN ('SUBMITTING','SUBMITTED','ACCEPTED','PART_FILLED') "
                    "ORDER BY ts_submitted ASC",
                    (venue,),
                )
                .fetchall()
            )
        else:
            rows = (
                get_pool()
                .get()
                .execute(
                    "SELECT * FROM broker_orders "
                    "WHERE status IN ('SUBMITTING','SUBMITTED','ACCEPTED','PART_FILLED') "
                    "ORDER BY ts_submitted ASC"
                )
                .fetchall()
            )
        return [dict(r) for r in rows]

    @staticmethod
    def load_by_client_order_id(
        client_order_id: str, venue: str | None = None
    ) -> dict[str, Any] | None:
        # P0-A A1: venue=None 时按主键查询（向后兼容）；否则额外限定 venue。
        if venue is not None:
            row = (
                get_pool()
                .get()
                .execute(
                    "SELECT * FROM broker_orders WHERE client_order_id=? AND venue=?",
                    (client_order_id, venue),
                )
                .fetchone()
            )
        else:
            row = (
                get_pool()
                .get()
                .execute(
                    "SELECT * FROM broker_orders WHERE client_order_id=?",
                    (client_order_id,),
                )
                .fetchone()
            )
        return dict(row) if row else None

    @staticmethod
    def delete_terminal(venue: str | None = None) -> int:
        # P0-A A1: venue=None 时清理全部（向后兼容）；否则仅清理该 venue 终态。
        if venue is not None:
            cur = (
                get_pool()
                .get()
                .execute(
                    "DELETE FROM broker_orders "
                    "WHERE venue = ? AND status IN ('FILLED','CANCELED','REJECTED')",
                    (venue,),
                )
            )
        else:
            cur = (
                get_pool()
                .get()
                .execute(
                    "DELETE FROM broker_orders WHERE status IN ('FILLED','CANCELED','REJECTED')"
                )
            )
        return cur.rowcount


# ---------------------------------------------------------------------------
# Repo: kline_bar_buckets (KlineBarAggregator 状态持久化)
# ---------------------------------------------------------------------------


class KlineBarBucketRepo:
    """``(instrument_id, period)`` 复合主键的 bar bucket 状态.

    ``KlineBarAggregator`` 持续在内存里聚合各周期 bucket; 引擎重启会丢光
    state, 下条 quote 起新 bucket → bar 数据从头算 (没有 open/high/low 历史).
    本 Repo 让聚合器周期性 snapshot 到 SQLite, 启动期 ``restore`` 拉回, 同
    bucket_ts 的 bucket 继续累积, 跨边界自然滚到下个 bucket.

    snapshot 频率由调用方控制 (推荐 ``metrics_tick_loop`` 每 30s 一次).
    pruning 同样由调用方决定 (默认按 bucket_ts < now - 86400s 丢, 1d bucket
    需要更长保留, 自己挑).
    """

    @staticmethod
    def upsert_many(records: list[dict[str, Any]]) -> int:
        """批量写 (insert or update). ``records`` 字段:

        ``instrument_id, period, bucket_ts, o, h, l, c, vol_base, v,
        last_emit_ns, updated_at_ms``.

        Returns
        -------
        int
            写入条数.
        """
        if not records:
            return 0
        conn = get_pool().get()
        rows = []
        # P-03（2026-09-15 持久化审计）: 行级非有限值防护 —— o/h/l/c/vol_base/v
        # 任一非有限则丢弃该行 + warning（不钳 0：0 会毒化恢复后的 OHLC 累积；
        # 丢弃只损失本轮快照，下轮 30s 重写）。旧实现 float() 直转，单条 NaN bar
        # 即 IntegrityError 炸整批，engine_assembly 吞成 debug → 快照静默持续丢失。
        for r in records:
            floats = {k: r[k] for k in ("o", "h", "l", "c", "vol_base", "v")}
            if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in floats.values()):
                logger.warning(
                    "KlineBarBucketRepo.upsert_many 丢弃非有限值行: %s %s",
                    r.get("instrument_id"),
                    r.get("period"),
                )
                continue
            rows.append(
                (
                    str(r["instrument_id"]),
                    str(r["period"]),
                    int(r["bucket_ts"]),
                    float(r["o"]),
                    float(r["h"]),
                    float(r["l"]),
                    float(r["c"]),
                    float(r["vol_base"]),
                    float(r["v"]),
                    int(r["last_emit_ns"]),
                    int(r["updated_at_ms"]),
                )
            )
        if not rows:
            return 0
        # P-03（2026-09-15 持久化审计）: 事务包裹（镜像 _batch_upsert 的 R-12 修法）。
        # 旧实现 executemany 在 autocommit 下逐行提交，中途崩溃部分落盘。
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                "INSERT INTO kline_bar_buckets("
                "instrument_id, period, bucket_ts, o, h, l, c, vol_base, v, "
                "last_emit_ns, updated_at_ms"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(instrument_id, period) DO UPDATE SET "
                "bucket_ts=excluded.bucket_ts, "
                "o=excluded.o, h=excluded.h, l=excluded.l, c=excluded.c, "
                "vol_base=excluded.vol_base, v=excluded.v, "
                "last_emit_ns=excluded.last_emit_ns, "
                "updated_at_ms=excluded.updated_at_ms",
                rows,
            )
            conn.execute("COMMIT")
        except Exception:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        return len(rows)

    @staticmethod
    def load_all() -> list[dict[str, Any]]:
        """读全表. 启动期一次性载入聚合器."""
        rows = get_pool().get().execute("SELECT * FROM kline_bar_buckets").fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def prune_older_than(bucket_ts_threshold: int) -> int:
        """删除 ``bucket_ts < threshold`` 的旧 bucket.

        ``threshold`` 一般取 ``now - 86400 * N`` (UTC 秒), N 取 2~3 天足够,
        1m / 5m / 15m / 30m / 60m bucket 跨日就不再有用; 1d bucket 跨 N 天
        也不会再被同 bucket 命中, 删了重新起即可.
        """
        cur = (
            get_pool()
            .get()
            .execute(
                "DELETE FROM kline_bar_buckets WHERE bucket_ts < ?",
                (int(bucket_ts_threshold),),
            )
        )
        return cur.rowcount


__all__ = [
    "AlgoOrderRepo",
    "AttributionSnapshotRepo",
    "BacktestJobRepo",
    "BrokerOrderRepo",
    "ConditionalOrderRepo",
    "DailyPnlRepo",
    "DatabaseMaintenance",
    "KlineBarBucketRepo",
    "NavSnapshotRepo",
    "PositionCostLedgerRepo",
    "TcaRecordRepo",
    "get_pool",
    "reset_pool_for_tests",
]
