"""模型注册中心 —— 全生命周期管理：版本化 · A/B 测试 · 冠军/挑战者 · 信号质量追踪

与 ``factor_store.py`` 的分工
-----------------------------
- ``factor_store`` 管理**因子表达式**（expression tree）的元数据、IC、快照.
- ``model_registry`` 管理**训练好的模型**（LightGBM / TabNet 等）的版本、训练运行、
  A/B 测试、在线信号质量、部署状态.
- 两者通过 ``model_versions.feature_set``（引用的因子 ID 列表）关联.

核心概念
--------

**Model**（模型家族）
    一个有名字 + 类型的模型，如 ``alpha158_lgbm``、``alpha360_gru``.
**ModelVersion**（版本）
    一次特定的训练产物：固定的特征集 + 超参 + 数据切分.
    ID = ``{model_id}__v{n}``，如 ``alpha158_lgbm__v3``.
**TrainingRun**（训练运行）
    一次训练的具体执行记录：数据集范围、指标、耗时、artifact 路径.
**ChampionChallenger**（冠军/挑战者）
    生产冠军 vs 一个或多个挑战者版本的对比试验；定期评估后决出胜者.
**SignalQuality**（信号质量）
    每日信号发布后的在线质量追踪：已实现 IC、Rank IC、Hit Rate、PnL.
**Deployment**（部署记录）
    某个版本何时上线、何时退役、是否冠军.
**ModelCard** (S2.4 新增)
    每个版本一张人话答卷：意图、训练数据、性能、局限、合规、负责人.
    借鉴 Google "Model Cards for Model Reporting" (2018).
**VersionLineage** (S2.4 新增)
    版本之间的血缘 DAG：``retrain`` / ``fork`` / ``finetune`` / ``distill``
    / ``ensemble`` / ``promote`` / ``rollback``. 用于回答"这版本继承自谁,
    用了哪些 factor / feature_view".
**Rollback** (S2.4 新增)
    冠军回滚审计流水：何时从 A 滚回 B, 谁批的, 为什么. ``rollback_champion()``
    是原子操作 (替换部署 + 写审计 + 同步血缘边).

设计要点
--------
- 纯 stdlib sqlite3，零外部依赖（与 factor_store 一致）
- WAL 模式 + foreign_keys ON
- 线程安全（check_same_thread=False）
- 与 signal_publisher / qlib_baseline / factor_store 松耦合
- Schema 自带升级 (_migrate_schema)，老 v1 库可以平滑过渡到 v2

P02 收敛 (2026-05-07):
  - 支持可选使用 persistence.get_pool() 统一连接池
  - 默认仍使用独立连接（research 模块相对独立）

S2.4 升级 (2026-05-15):
  - 新增 model_cards / version_lineage / rollbacks 三张表 (Schema v2)
  - 新增 API: upsert_model_card / get_model_card / delete_model_card /
    record_lineage / get_lineage_edges / get_ancestors / get_descendants /
    rollback_champion / get_rollback_history
  - 新增 CLI 子命令: card / lineage / rollback-history
"""

from __future__ import annotations

import functools
import hashlib
import json
import logging
import sqlite3
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)


def _synchronized(method: Callable[..., Any]) -> Callable[..., Any]:
    """串行化注册表公开操作，并让 ``close`` 等待当前操作完成。

    读路径此前直接取 the private connection helper，与停机 ``close()`` 存在竞态：连接可能在
    ``execute`` 与 ``fetch`` 之间被关闭。显式装饰公开方法比拦截所有属性访问
    更窄，且保留私有辅助方法在调用方已持锁的前提下运行。
    """

    @functools.wraps(method)
    def wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            self._ensure_open()
            return method(self, *args, **kwargs)

    return wrapped


# Schema version history:
#   v1: 初始版本 (models / model_versions / training_runs / champion_challenger
#        / signal_quality / deployments)
#   v2 (S2.4, 2026-05-15): + model_cards / version_lineage / rollbacks
#   v3 (2026-08-23): model_versions + artifact_sha256 (C-017 gateway 防篡改校验收口)
#   v3-compatible extension (2026-11-08): training_manifest_ref（正式晋级绑定
#   DatasetManifest）；保持 schema_version=3，兼容既有 v3 账本和审计收据。
_SCHEMA_VERSION = 3


def _sha256_file_or_empty(path: str) -> str:
    """分块算文件 sha256; 不可读返回 ``''`` (调用方以空串表示未登记)."""
    digest = hashlib.sha256()
    try:
        with Path(path).open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
    except OSError:
        return ""
    return digest.hexdigest()


_DDL = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS models (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    model_type TEXT NOT NULL DEFAULT 'lightgbm'
        CHECK(model_type IN ('lightgbm','xgboost','catboost','tabnet','gru','lstm',
              'transformer','linear','ensemble','custom')),
    category TEXT NOT NULL DEFAULT 'alpha'
        CHECK(category IN ('alpha','risk','sector','market_regime','custom')),
    description TEXT DEFAULT '',
    tags TEXT DEFAULT '[]',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS model_versions (
    id TEXT PRIMARY KEY,
    model_id TEXT NOT NULL REFERENCES models(id) ON DELETE CASCADE,
    version INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'candidate'
        CHECK(status IN ('candidate','evaluating','champion','challenger',
              'active','retired','rejected')),
    config_json TEXT NOT NULL DEFAULT '{}',
    feature_set TEXT DEFAULT '[]',
    training_dataset_hash TEXT DEFAULT '',
    training_manifest_ref TEXT DEFAULT '',
    model_artifact_path TEXT DEFAULT '',
    artifact_sha256 TEXT DEFAULT '',
    description TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    UNIQUE(model_id, version)
);

CREATE INDEX IF NOT EXISTS idx_model_versions_model ON model_versions(model_id);

CREATE TABLE IF NOT EXISTS training_runs (
    id TEXT PRIMARY KEY,
    model_version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    train_start TEXT NOT NULL,
    train_end TEXT NOT NULL,
    valid_start TEXT NOT NULL,
    valid_end TEXT NOT NULL,
    test_start TEXT DEFAULT '',
    test_end TEXT DEFAULT '',
    train_ic REAL,
    train_rank_ic REAL,
    valid_ic REAL,
    valid_rank_ic REAL,
    test_ic REAL,
    test_rank_ic REAL,
    sharpe REAL,
    max_drawdown REAL,
    n_train_samples INTEGER,
    n_valid_samples INTEGER,
    n_features INTEGER,
    extra_metrics_json TEXT DEFAULT '{}',
    artifacts_path TEXT DEFAULT '',
    elapsed_s REAL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_training_runs_version ON training_runs(model_version_id);

CREATE TABLE IF NOT EXISTS champion_challenger (
    id TEXT PRIMARY KEY,
    champion_version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    challenger_version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    start_date TEXT NOT NULL,
    evaluation_period_days INTEGER NOT NULL DEFAULT 20,
    status TEXT NOT NULL DEFAULT 'running'
        CHECK(status IN ('running','champion_won','challenger_won','cancelled','draw')),
    resolved_at TEXT,
    winner_version_id TEXT REFERENCES model_versions(id),
    resolution_notes TEXT DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_cc_champion ON champion_challenger(champion_version_id);
CREATE INDEX IF NOT EXISTS idx_cc_challenger ON champion_challenger(challenger_version_id);

CREATE TABLE IF NOT EXISTS signal_quality (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    model_version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    trade_date TEXT NOT NULL,
    n_signals INTEGER DEFAULT 0,
    top_n INTEGER DEFAULT 30,
    realized_ic REAL,
    realized_rank_ic REAL,
    hit_rate REAL,
    long_hit_rate REAL,
    short_hit_rate REAL,
    avg_return_bps REAL,
    pnl_bps REAL,
    sharpe_since_deploy REAL,
    max_drawdown_since_deploy REAL,
    cumulative_pnl_bps REAL,
    notes TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    UNIQUE(model_version_id, trade_date)
);

CREATE INDEX IF NOT EXISTS idx_signal_quality_version ON signal_quality(model_version_id);
CREATE INDEX IF NOT EXISTS idx_signal_quality_date ON signal_quality(trade_date);

CREATE TABLE IF NOT EXISTS deployments (
    id TEXT PRIMARY KEY,
    model_version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    environment TEXT NOT NULL DEFAULT 'production'
        CHECK(environment IN ('production','staging','paper','backtest')),
    is_champion INTEGER NOT NULL DEFAULT 0,
    deployed_at TEXT NOT NULL,
    retired_at TEXT,
    deploy_notes TEXT DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_deployments_version ON deployments(model_version_id);

-- ═══════════════════════════════════════════════════════════════════════════
-- S2.4 (2026-05-15): ModelCard + Lineage + Rollback
-- ═══════════════════════════════════════════════════════════════════════════

-- model_cards: 每个 model_version 一张卡片, 1:1 (版本删则级联删).
-- 借鉴 Google "Model Cards for Model Reporting" (2018), 给监管/客户/合规
-- 一个"为什么这模型能上线"的人话答卷.
CREATE TABLE IF NOT EXISTS model_cards (
    model_version_id TEXT PRIMARY KEY REFERENCES model_versions(id) ON DELETE CASCADE,
    intended_use TEXT NOT NULL DEFAULT '',
    training_data_summary TEXT NOT NULL DEFAULT '',
    performance_summary TEXT NOT NULL DEFAULT '',
    limitations TEXT NOT NULL DEFAULT '',
    ethical_considerations TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    contact TEXT NOT NULL DEFAULT '',
    regulatory_flags TEXT NOT NULL DEFAULT '[]',
    card_metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- version_lineage: model_version 之间的来源关系 (many-to-many DAG).
-- 一个版本可有 ≥0 个父版本 (e.g. 蒸馏自 v3 + v5 的混合).
-- parent_version_id IS NULL 表示"首版本" / "从头训练".
-- 同一 (version_id, parent_version_id, relationship) 三元组唯一.
CREATE TABLE IF NOT EXISTS version_lineage (
    id TEXT PRIMARY KEY,
    version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    parent_version_id TEXT REFERENCES model_versions(id) ON DELETE SET NULL,
    relationship TEXT NOT NULL DEFAULT 'retrain'
        CHECK(relationship IN ('retrain','fork','finetune','distill','ensemble','promote','rollback')),
    source_factor_ids TEXT NOT NULL DEFAULT '[]',
    source_feature_views TEXT NOT NULL DEFAULT '[]',
    source_dataset_hash TEXT NOT NULL DEFAULT '',
    notes TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    UNIQUE(version_id, parent_version_id, relationship)
);

CREATE INDEX IF NOT EXISTS idx_version_lineage_version ON version_lineage(version_id);
CREATE INDEX IF NOT EXISTS idx_version_lineage_parent ON version_lineage(parent_version_id);

-- rollbacks: 冠军回滚的审计流水. 与 deployments 解耦, 单独留痕"何时从 A 滚到 B,
-- 谁批的, 为什么". 这是一个 append-only 表, 与 AI 决策审计同等级.
CREATE TABLE IF NOT EXISTS rollbacks (
    id TEXT PRIMARY KEY,
    model_id TEXT NOT NULL REFERENCES models(id) ON DELETE CASCADE,
    from_version_id TEXT REFERENCES model_versions(id) ON DELETE SET NULL,
    to_version_id TEXT NOT NULL REFERENCES model_versions(id) ON DELETE CASCADE,
    environment TEXT NOT NULL DEFAULT 'production',
    triggered_by TEXT NOT NULL DEFAULT 'system',
    reason TEXT NOT NULL DEFAULT '',
    approval_ref TEXT NOT NULL DEFAULT '',
    rollback_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rollbacks_model ON rollbacks(model_id);
CREATE INDEX IF NOT EXISTS idx_rollbacks_to ON rollbacks(to_version_id);

CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY
);
"""


def _now_iso() -> str:
    """D-12 收敛：委托到 ``research._utils.now_iso``（旧本地实现已抽取）."""
    from my_trader_pkg.research._utils import now_iso as _now_iso_impl

    return _now_iso_impl()


def _today_str() -> str:
    """RSHB-09 (anchor-wave3): 委托 ``research._utils.today_str`` (北京日期).

    原按 UTC 取日期 —— N-051 同型漏迁: 北京 00:00-07:59 启动的 A/B
    start_date 记成 UTC 前一日; 且与 _utils.today_str 构成同语义双实现.
    """
    from my_trader_pkg.research._utils import today_str as _today_str_impl

    return _today_str_impl()


def _date_minus_days(iso_date: str, days: int) -> str:
    """YYYY-MM-DD 字符串回推 days 天 (stdlib, 供 signal_quality_summary 窗口)."""
    from datetime import timedelta

    return (
        datetime.strptime(iso_date, "%Y-%m-%d").replace(tzinfo=CN_TZ) - timedelta(days=days)
    ).strftime("%Y-%m-%d")


class ModelRegistry:
    """模型注册中心 —— SQLite 持久化的模型全生命周期管理.

    Parameters
    ----------
    db_path : ``:memory:`` 或文件路径（如 ``data/model_registry.db``）.
    """

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self._conn: sqlite3.Connection | None = None
        self._closed = False
        # N-025 修复 (2026-08-16): 多语句事务跨线程共享同一连接, 加进程内锁
        # (ai_tools 模块级单例被多个异步工具并发使用). 跨进程并发仍由
        # UNIQUE 约束兜底 (见 create_version 的 IntegrityError 重试).
        self._lock = threading.RLock()

    def _connection_locked(self) -> sqlite3.Connection:
        """返回内部连接；调用方必须已持有 ``_lock``。"""
        self._ensure_open()
        if self._conn is None:
            self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA busy_timeout=30000")
            self._conn.executescript(_DDL)
            self._migrate_schema()
            self._conn.execute(
                "INSERT OR IGNORE INTO schema_version(version) VALUES(?)",
                (_SCHEMA_VERSION,),
            )
            self._conn.commit()
        return self._conn

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("ModelRegistry 已关闭")

    def _migrate_schema(self) -> None:
        """从历史版本升级到 _SCHEMA_VERSION.

        v1 → v2: 老库已有 model_cards / version_lineage / rollbacks 缺失,
        ``CREATE TABLE IF NOT EXISTS`` 已在 ``_DDL`` 兜底建表. 此处只更新版本号.

        v2 → v3: ``model_versions`` 补 ``artifact_sha256`` 列 (C-017 收口:
        gateway 的防篡改校验此前在真实 registry 上结构性死代码 — DDL 无列、
        全仓无写入方, 永远走「未登记告警放行」分支).

        v3 兼容扩展: ``model_versions`` 补 ``training_manifest_ref`` 列；正式晋级
        必须能读取并校验 DatasetManifest，不能把任意字符串当作数据证据。
        """
        assert self._conn is not None
        row = self._conn.execute("SELECT version FROM schema_version LIMIT 1").fetchone()
        current = int(row["version"]) if row else 0
        if current >= _SCHEMA_VERSION:
            # v3-compatible extension: old v3 ledgers have no manifest column.
            # Schema version remains 3 for compatibility, so the column check
            # must also run on the equal-version path.
            self._ensure_model_versions_training_manifest_ref()
            return
        if current and current < _SCHEMA_VERSION:
            if current < 3:
                self._ensure_model_versions_artifact_sha256()
            self._ensure_model_versions_training_manifest_ref()
            self._conn.execute(
                "UPDATE schema_version SET version=? WHERE version=?",
                (_SCHEMA_VERSION, current),
            )
            logger.info("ModelRegistry schema 升级: v%d → v%d", current, _SCHEMA_VERSION)

    def _ensure_model_versions_artifact_sha256(self) -> None:
        """v2 老库补 ``artifact_sha256`` 列 (新库经 _DDL 建表已带, 幂等)."""
        assert self._conn is not None
        cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(model_versions)").fetchall()
        }
        if "artifact_sha256" not in cols:
            self._conn.execute(
                "ALTER TABLE model_versions ADD COLUMN artifact_sha256 TEXT DEFAULT ''"
            )

    def _ensure_model_versions_training_manifest_ref(self) -> None:
        """v3 老库补 DatasetManifest 引用列（幂等）。"""
        assert self._conn is not None
        cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(model_versions)").fetchall()
        }
        if "training_manifest_ref" not in cols:
            self._conn.execute(
                "ALTER TABLE model_versions ADD COLUMN training_manifest_ref TEXT DEFAULT ''"
            )

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    # ═══════════════════════════════════════════════════════════════════════
    # Models
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def register_model(
        self,
        *,
        name: str,
        model_type: str = "lightgbm",
        category: str = "alpha",
        description: str = "",
        tags: list[str] | None = None,
    ) -> str:
        """注册模型家族，返回 model_id."""
        mid = uuid_hex()[:12]
        now = _now_iso()
        # RSHB-03 补锁: 共享单连接上任何线程的 commit() 都可能把其他
        # 线程的半截事务提前落库 —— 全部写方法统一持锁 (RLock 可重入).
        with self._lock:
            self._connection_locked().execute(
                """INSERT INTO models (id, name, model_type, category, description, tags,
                   created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)""",
                (
                    mid,
                    name,
                    model_type,
                    category,
                    description,
                    json.dumps(tags or [], ensure_ascii=False, allow_nan=False),
                    now,
                    now,
                ),
            )
            self._connection_locked().commit()
        logger.info("模型已注册: id=%s name=%s type=%s", mid, name, model_type)
        return mid

    @_synchronized
    def get_model(self, model_id: str) -> dict[str, Any] | None:
        row = (
            self._connection_locked()
            .execute("SELECT * FROM models WHERE id=?", (model_id,))
            .fetchone()
        )
        return dict(row) if row else None

    @_synchronized
    def get_model_by_name(self, name: str) -> dict[str, Any] | None:
        row = (
            self._connection_locked()
            .execute("SELECT * FROM models WHERE name=?", (name,))
            .fetchone()
        )
        return dict(row) if row else None

    @_synchronized
    def list_models(
        self,
        *,
        model_type: str | None = None,
        category: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        where: list[str] = []
        params: list[Any] = []
        if model_type:
            where.append("model_type=?")
            params.append(model_type)
        if category:
            where.append("category=?")
            params.append(category)
        sql = "SELECT * FROM models"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._connection_locked().execute(sql, params).fetchall()]

    # ═══════════════════════════════════════════════════════════════════════
    # Model Versions
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def create_version(
        self,
        *,
        model_id: str,
        config: dict[str, Any],
        feature_set: list[str] | None = None,
        training_dataset_hash: str = "",
        training_manifest_ref: str = "",
        model_artifact_path: str = "",
        artifact_sha256: str = "",
        description: str = "",
        status: str = "candidate",
    ) -> str:
        """创建新版本，version 自动递增.返回 version_id.

        N-025 修复 (2026-08-16): MAX(version)+1 与 INSERT 之间原无锁, 进程内
        并发 (AI 工具单例) 与跨进程并发 (worker/daily_alpha/shadow 并行) 都会
        撞 UNIQUE(model_id, version). 现在进程内加锁, 跨进程靠 IntegrityError
        重试一次 (重新计算 MAX).

        C-017 收口 (2026-08-23): ``artifact_sha256`` 未显式提供且
        ``model_artifact_path`` 可读时自动计算登记 — 保证「登记即有期望哈希」,
        gateway 的防篡改校验不再依赖调用方记得传哈希. 文件不可读时留空
        (gateway 走既有「未登记告警」分支, 不把路径缺失升级成哈希失败).
        """
        if not artifact_sha256 and model_artifact_path:
            artifact_sha256 = _sha256_file_or_empty(model_artifact_path)
        with self._lock:
            for _attempt in range(2):
                row = (
                    self._connection_locked()
                    .execute(
                        "SELECT COALESCE(MAX(version), 0) + 1 AS nv FROM model_versions"
                        " WHERE model_id=?",
                        (model_id,),
                    )
                    .fetchone()
                )
                new_ver = int(row["nv"])
                vid = f"{model_id}__v{new_ver}"
                try:
                    self._connection_locked().execute(
                        """INSERT INTO model_versions (id, model_id, version, status,
                           config_json, feature_set, training_dataset_hash, training_manifest_ref,
                           model_artifact_path, artifact_sha256, description, created_at)
                           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            vid,
                            model_id,
                            new_ver,
                            status,
                            json.dumps(config, ensure_ascii=False, allow_nan=False),
                            json.dumps(feature_set or [], ensure_ascii=False, allow_nan=False),
                            training_dataset_hash,
                            training_manifest_ref,
                            model_artifact_path,
                            artifact_sha256,
                            description,
                            _now_iso(),
                        ),
                    )
                    break
                except sqlite3.IntegrityError:
                    if _attempt == 0:
                        logger.warning("版本号竞争 (%s), 重算后重试", model_id)
                        continue
                    raise
            self._connection_locked().commit()
        logger.info("版本已创建: %s (v%d)", vid, new_ver)
        return vid

    @_synchronized
    def get_version(self, version_id: str) -> dict[str, Any] | None:
        row = (
            self._connection_locked()
            .execute("SELECT * FROM model_versions WHERE id=?", (version_id,))
            .fetchone()
        )
        return dict(row) if row else None

    @_synchronized
    def update_version_status(self, version_id: str, status: str) -> None:
        # N-028 修复 (2026-08-16): champion/challenger 状态与 deployments 表互为
        # 双权威源, 直写会造成两者分叉 (status=champion 但无 champion 部署).
        # 该两态只允许经 deploy_version / resolve_ab_test / rollback_champion /
        # start_ab_test 的单一入口同步维护.
        if status in ("champion", "challenger"):
            raise ValueError(f"status={status!r} 不得经 update_version_status 直写; ")
        with self._lock:
            self._connection_locked().execute(
                "UPDATE model_versions SET status=? WHERE id=?", (status, version_id)
            )
            self._connection_locked().commit()

    @_synchronized
    def list_versions(
        self,
        model_id: str,
        *,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        params: list[Any] = [model_id]
        if status:
            params.append(status)
        if status:
            rows = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM model_versions WHERE model_id=? AND status=? ORDER BY version DESC",
                    params,
                )
                .fetchall()
            )
        else:
            rows = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM model_versions WHERE model_id=? ORDER BY version DESC",
                    params,
                )
                .fetchall()
            )
        return [dict(r) for r in rows]

    @_synchronized
    def get_latest_version(self, model_id: str) -> dict[str, Any] | None:
        rows = self.list_versions(model_id)
        return rows[0] if rows else None

    @_synchronized
    def get_champion_version(self, model_id: str, *, environment: str) -> dict[str, Any] | None:
        """只按模型和环境的活跃部署取冠军；全局版本标签不参与选择。"""
        if not model_id or not environment:
            raise ValueError("冠军查询必须指定 model_id 和 environment")
        row = (
            self._connection_locked()
            .execute(
                """SELECT mv.* FROM model_versions mv
               JOIN deployments d ON d.model_version_id = mv.id
               WHERE mv.model_id=? AND d.environment=?
                 AND d.is_champion=1 AND d.retired_at IS NULL
               ORDER BY d.deployed_at DESC LIMIT 1""",
                (model_id, environment),
            )
            .fetchone()
        )
        return dict(row) if row else None

    # ═══════════════════════════════════════════════════════════════════════
    # Training Runs
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def record_training_run(
        self,
        *,
        model_version_id: str,
        train_start: str,
        train_end: str,
        valid_start: str,
        valid_end: str,
        test_start: str = "",
        test_end: str = "",
        train_ic: float | None = None,
        train_rank_ic: float | None = None,
        valid_ic: float | None = None,
        valid_rank_ic: float | None = None,
        test_ic: float | None = None,
        test_rank_ic: float | None = None,
        sharpe: float | None = None,
        max_drawdown: float | None = None,
        n_train_samples: int = 0,
        n_valid_samples: int = 0,
        n_features: int = 0,
        extra_metrics: dict[str, Any] | None = None,
        artifacts_path: str = "",
        elapsed_s: float = 0.0,
    ) -> str:
        rid = uuid_hex()[:12]
        # RSHB-03 补锁: 共享单连接上任何线程的 commit() 都可能把其他
        # 线程的半截事务提前落库 —— 全部写方法统一持锁 (RLock 可重入).
        with self._lock:
            self._connection_locked().execute(
                """INSERT INTO training_runs (id, model_version_id, train_start, train_end,
                   valid_start, valid_end, test_start, test_end, train_ic, train_rank_ic,
                   valid_ic, valid_rank_ic, test_ic, test_rank_ic, sharpe, max_drawdown,
                   n_train_samples, n_valid_samples, n_features, extra_metrics_json,
                   artifacts_path, elapsed_s, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    rid,
                    model_version_id,
                    train_start,
                    train_end,
                    valid_start,
                    valid_end,
                    test_start,
                    test_end,
                    train_ic,
                    train_rank_ic,
                    valid_ic,
                    valid_rank_ic,
                    test_ic,
                    test_rank_ic,
                    sharpe,
                    max_drawdown,
                    n_train_samples,
                    n_valid_samples,
                    n_features,
                    json.dumps(extra_metrics or {}, ensure_ascii=False, allow_nan=False),
                    artifacts_path,
                    elapsed_s,
                    _now_iso(),
                ),
            )
            self._connection_locked().commit()
        return rid

    @_synchronized
    def get_training_runs(
        self,
        model_version_id: str,
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self._connection_locked()
            .execute(
                "SELECT * FROM training_runs WHERE model_version_id=? ORDER BY created_at DESC LIMIT ?",
                (model_version_id, limit),
            )
            .fetchall()
        ]

    @_synchronized
    def list_training_run_summaries(
        self,
        model_version_id: str,
        created_after: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """返回受控训练运行摘要，调用方不取得裸 SQLite 连接。"""
        if not model_version_id:
            raise ValueError("model_version_id 必填")
        bounded_limit = max(1, min(int(limit or 50), 500))
        sql = (
            "SELECT id, model_version_id, train_start, train_end, valid_start, valid_end, "
            "test_start, test_end, train_ic, train_rank_ic, valid_ic, valid_rank_ic, "
            "test_ic, test_rank_ic, sharpe, max_drawdown, n_train_samples, "
            "n_valid_samples, n_features, elapsed_s, created_at "
            "FROM training_runs WHERE model_version_id=?"
        )
        params: list[Any] = [model_version_id]
        if created_after:
            sql += " AND created_at >= ?"
            params.append(created_after)
        sql += " ORDER BY created_at DESC LIMIT ?"
        params.append(bounded_limit)
        return [dict(row) for row in self._connection_locked().execute(sql, params).fetchall()]

    # ═══════════════════════════════════════════════════════════════════════
    # Champion / Challenger
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def start_ab_test(
        self,
        *,
        champion_version_id: str,
        challenger_version_id: str,
        evaluation_period_days: int = 20,
    ) -> str:
        """启动冠军/挑战者对比试验."""
        # 验证两个版本属于同一 model_id
        champ = self.get_version(champion_version_id)
        chal = self.get_version(challenger_version_id)
        if not champ or not chal:
            raise ValueError("冠军/挑战者版本不存在")
        if champ["model_id"] != chal["model_id"]:
            raise ValueError(f"冠军({champ['model_id']})与挑战者({chal['model_id']})不属于同一模型")

        # RSHB-03 (anchor-wave3): N-025 声明「多语句事务加进程内锁」但只覆盖
        # create/update_status/deploy 三处; 本方法三语句事务补锁 (共享单连接,
        # 另一线程的 commit() 可把半截事务提前落库).
        with self._lock:
            cid = uuid_hex()[:12]
            self._connection_locked().execute(
                """INSERT INTO champion_challenger (id, champion_version_id, challenger_version_id,
                   start_date, evaluation_period_days, status, created_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (
                    cid,
                    champion_version_id,
                    challenger_version_id,
                    _today_str(),
                    evaluation_period_days,
                    "running",
                    _now_iso(),
                ),
            )
            self._connection_locked().execute(
                "UPDATE model_versions SET status='champion' WHERE id=?",
                (champion_version_id,),
            )
            self._connection_locked().execute(
                "UPDATE model_versions SET status='challenger' WHERE id=?",
                (challenger_version_id,),
            )
            self._connection_locked().commit()
        logger.info(
            "A/B 试验已启动: %s (champion v%s) vs %s (challenger v%s), 评估期 %d 天",
            champion_version_id,
            champ["version"],
            challenger_version_id,
            chal["version"],
            evaluation_period_days,
        )
        return cid

    @_synchronized
    def resolve_ab_test(
        self,
        test_id: str,
        winner_version_id: str,
        resolution_notes: str = "",
    ) -> str:
        """决出冠军/挑战者胜负.胜者 → champion，败者 → retired."""
        # RSHB-03: 读-改-写多语句事务补锁 (N-025 契约兑现; RLock 可重入,
        # _set_champion_deployment 内部无锁, 安全).
        with self._lock:
            row = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM champion_challenger WHERE id=? AND status='running'",
                    (test_id,),
                )
                .fetchone()
            )
            if not row:
                raise ValueError(f"A/B 试验 {test_id} 不存在或已结束")

            champ = row["champion_version_id"]
            chal = row["challenger_version_id"]
            # N-030 修复 (2026-08-16): winner 必须 ∈ {champion, challenger};
            # 原实现任意版本 id 都能"获胜"并获得 champion 部署.
            if winner_version_id not in (champ, chal):
                raise ValueError(
                    f"winner {winner_version_id!r} 不在试验双方中 (champion={champ}, challenger={chal})"
                )
            loser = chal if winner_version_id == champ else champ
            status = "champion_won" if winner_version_id == champ else "challenger_won"

            self._connection_locked().execute(
                """UPDATE champion_challenger SET status=?, resolved_at=?,
                   winner_version_id=?, resolution_notes=? WHERE id=?""",
                (status, _now_iso(), winner_version_id, resolution_notes, test_id),
            )
            self._connection_locked().execute(
                "UPDATE model_versions SET status='champion' WHERE id=?",
                (winner_version_id,),
            )
            self._connection_locked().execute(
                "UPDATE model_versions SET status='retired' WHERE id=?",
                (loser,),
            )
            # 更新部署记录
            self._connection_locked().execute(
                "UPDATE deployments SET retired_at=? WHERE model_version_id=? AND retired_at IS NULL",
                (_now_iso(), loser),
            )
            self._set_champion_deployment(winner_version_id)
            self._connection_locked().commit()
        logger.info("A/B 试验 %s 已决出: 胜者=%s", test_id, winner_version_id)
        return winner_version_id

    @_synchronized
    def get_active_ab_tests(
        self,
        model_id: str | None = None,
    ) -> list[dict[str, Any]]:
        if model_id:
            return [
                dict(r)
                for r in self._connection_locked()
                .execute(
                    """SELECT cc.* FROM champion_challenger cc
                       JOIN model_versions mv ON cc.champion_version_id = mv.id
                       WHERE mv.model_id=? AND cc.status='running'
                       ORDER BY cc.created_at DESC""",
                    (model_id,),
                )
                .fetchall()
            ]
        return [
            dict(r)
            for r in self._connection_locked()
            .execute(
                "SELECT * FROM champion_challenger WHERE status='running' ORDER BY created_at DESC"
            )
            .fetchall()
        ]

    # ═══════════════════════════════════════════════════════════════════════
    # Signal Quality
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def record_signal_quality(
        self,
        *,
        model_version_id: str,
        trade_date: str,
        n_signals: int = 0,
        top_n: int = 30,
        realized_ic: float | None = None,
        realized_rank_ic: float | None = None,
        hit_rate: float | None = None,
        long_hit_rate: float | None = None,
        short_hit_rate: float | None = None,
        avg_return_bps: float | None = None,
        pnl_bps: float | None = None,
        sharpe_since_deploy: float | None = None,
        max_drawdown_since_deploy: float | None = None,
        cumulative_pnl_bps: float | None = None,
        notes: str = "",
    ) -> None:
        # RSHB-03 补锁: 共享单连接上任何线程的 commit() 都可能把其他
        # 线程的半截事务提前落库 —— 全部写方法统一持锁 (RLock 可重入).
        with self._lock:
            self._connection_locked().execute(
                """INSERT OR REPLACE INTO signal_quality
                   (model_version_id, trade_date, n_signals, top_n, realized_ic,
                    realized_rank_ic, hit_rate, long_hit_rate, short_hit_rate,
                    avg_return_bps, pnl_bps, sharpe_since_deploy, max_drawdown_since_deploy,
                    cumulative_pnl_bps, notes, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    model_version_id,
                    trade_date,
                    n_signals,
                    top_n,
                    realized_ic,
                    realized_rank_ic,
                    hit_rate,
                    long_hit_rate,
                    short_hit_rate,
                    avg_return_bps,
                    pnl_bps,
                    sharpe_since_deploy,
                    max_drawdown_since_deploy,
                    cumulative_pnl_bps,
                    notes,
                    _now_iso(),
                ),
            )
            self._connection_locked().commit()

    @_synchronized
    def get_signal_quality(
        self,
        model_version_id: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        params: list[Any] = [model_version_id]
        if start_date:
            params.append(start_date)
        if end_date:
            params.append(end_date)
        if start_date and end_date:
            rows = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM signal_quality WHERE model_version_id=? "
                    "AND trade_date >= ? AND trade_date <= ? "
                    "ORDER BY trade_date DESC LIMIT ?",
                    params + [limit],
                )
                .fetchall()
            )
        elif start_date:
            rows = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM signal_quality WHERE model_version_id=? "
                    "AND trade_date >= ? ORDER BY trade_date DESC LIMIT ?",
                    params + [limit],
                )
                .fetchall()
            )
        elif end_date:
            rows = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM signal_quality WHERE model_version_id=? "
                    "AND trade_date <= ? ORDER BY trade_date DESC LIMIT ?",
                    params + [limit],
                )
                .fetchall()
            )
        else:
            rows = (
                self._connection_locked()
                .execute(
                    "SELECT * FROM signal_quality WHERE model_version_id=? "
                    "ORDER BY trade_date DESC LIMIT ?",
                    params + [limit],
                )
                .fetchall()
            )
        return [dict(r) for r in rows]

    @_synchronized
    def signal_quality_summary(
        self,
        model_version_id: str,
        days: int = 20,
    ) -> dict[str, Any]:
        # N-031a 修复 (2026-08-16): 原 limit=days 按"行数"取最近 N 行,
        # 缺日时窗口远大于 N 天, 均值口径失真. 改为按最新记录日期回推 days 天.
        latest_row = self.get_signal_quality(model_version_id, limit=1)
        if not latest_row:
            return {"n_days": 0, "model_version_id": model_version_id}
        latest_date = latest_row[0]["trade_date"]
        rows = self.get_signal_quality(
            model_version_id,
            start_date=_date_minus_days(latest_date, days),
            end_date=latest_date,
        )
        if not rows:
            return {"n_days": 0, "model_version_id": model_version_id}
        rics = [r["realized_ic"] for r in rows if r["realized_ic"] is not None]
        rrcs = [r["realized_rank_ic"] for r in rows if r["realized_rank_ic"] is not None]
        hrs = [r["hit_rate"] for r in rows if r["hit_rate"] is not None]
        pnls = [r["pnl_bps"] for r in rows if r["pnl_bps"] is not None]
        import statistics

        return {
            "model_version_id": model_version_id,
            "n_days": len(rows),
            "avg_realized_ic": statistics.mean(rics) if rics else None,
            "avg_realized_rank_ic": statistics.mean(rrcs) if rrcs else None,
            "avg_hit_rate": statistics.mean(hrs) if hrs else None,
            "cumulative_pnl_bps": sum(pnls) if pnls else None,
            "latest_sharpe": rows[0].get("sharpe_since_deploy"),
            "latest_max_dd": rows[0].get("max_drawdown_since_deploy"),
        }

    # ═══════════════════════════════════════════════════════════════════════
    # Deployments
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def deploy_version(
        self,
        *,
        model_version_id: str,
        environment: str = "production",
        is_champion: bool = False,
        deploy_notes: str = "",
        require_promotion_ready: bool = False,
    ) -> str:
        """部署一个版本到指定环境。每个 (model, environment) 只有一个冠军。

        N-010 修复 (2026-08-16): 原退休 UPDATE 不按 model 过滤, 多模型配置下
        部署 B 模型冠军会拆掉 A 模型冠军 (run_ai_service 按模型逐个装配推理).
        """
        if require_promotion_ready:
            readiness = self.promotion_readiness(
                model_version_id,
                environment=environment,
            )
            if not readiness["allowed"]:
                raise ValueError("模型晋级证据不完整: " + ",".join(readiness["missing"]))
        with self._lock:
            if is_champion:
                # 先退休该 model 的旧冠军 (仅本 model, 与 rollback_champion 口径一致)
                self._retire_current_champion(
                    self._model_id_of_version(model_version_id),
                    environment=environment,
                )
            did = uuid_hex()[:12]
            self._connection_locked().execute(
                """INSERT INTO deployments (id, model_version_id, environment, is_champion,
                   deployed_at, deploy_notes) VALUES (?,?,?,?,?,?)""",
                (did, model_version_id, environment, int(is_champion), _now_iso(), deploy_notes),
            )
            status = "champion" if is_champion else "active"
            self._connection_locked().execute(
                "UPDATE model_versions SET status=? WHERE id=?", (status, model_version_id)
            )
            self._connection_locked().commit()
        logger.info("部署完成: %s → %s (champion=%s)", model_version_id, environment, is_champion)
        return did

    @_synchronized
    def promotion_readiness(
        self,
        model_version_id: str,
        *,
        environment: str = "production",
    ) -> dict[str, Any]:
        """返回模型晋级所需的最小可审计证据。

        ``create_version`` 继续允许候选模型缺少真实产物，便于研究和诊断；
        正式晋级必须显式调用本检查（或 ``deploy_version(...,
        require_promotion_ready=True)``）。这不会把 FactorStore、ModelRegistry
        或 CoreLedger 合并，只把 manifest/artifact 引用作为晋级门槛。
        """
        version = self.get_version(model_version_id)
        if version is None:
            raise ValueError(f"model version 不存在: {model_version_id}")
        missing: list[str] = []
        training_hash = str(version.get("training_dataset_hash") or "").strip()
        manifest_ref = str(version.get("training_manifest_ref") or "").strip()
        artifact_path = str(version.get("model_artifact_path") or "").strip()
        artifact_sha = str(version.get("artifact_sha256") or "").strip()
        if not training_hash:
            missing.append("training_dataset_hash")
        if not manifest_ref:
            missing.append("training_manifest_ref")
        else:
            try:
                from my_trader_pkg.research.dataset_manifest import validate_manifest

                manifest = json.loads(Path(manifest_ref).read_text(encoding="utf-8"))
                checked = validate_manifest(manifest)
                expected_hash = checked.manifest_hash
                declared_hash = training_hash.removeprefix("manifest:").lower()
                if declared_hash not in {expected_hash, expected_hash[:16]}:
                    missing.append("training_manifest_hash_match")
            except (OSError, ValueError, TypeError, json.JSONDecodeError):
                missing.append("training_manifest_valid")
        if not artifact_path:
            missing.append("model_artifact_path")
        if not artifact_sha:
            missing.append("artifact_sha256")
        if artifact_path and artifact_sha:
            actual_sha = _sha256_file_or_empty(artifact_path)
            if not actual_sha:
                missing.append("artifact_readable")
            elif actual_sha.lower() != artifact_sha.lower().removeprefix("sha256:"):
                missing.append("artifact_sha256_match")
        return {
            "model_version_id": model_version_id,
            "environment": environment,
            "allowed": not missing,
            "missing": missing,
            "training_dataset_hash": training_hash,
            "training_manifest_ref": manifest_ref,
            "artifact_sha256": artifact_sha,
        }

    @_synchronized
    def promote_version(
        self,
        *,
        model_version_id: str,
        environment: str = "production",
        deploy_notes: str = "",
    ) -> str:
        """通过证据门后将模型版本部署为冠军。"""
        return self.deploy_version(
            model_version_id=model_version_id,
            environment=environment,
            is_champion=True,
            deploy_notes=deploy_notes,
            require_promotion_ready=True,
        )

    def _model_id_of_version(self, version_id: str) -> str:
        row = (
            self._connection_locked()
            .execute("SELECT model_id FROM model_versions WHERE id=?", (version_id,))
            .fetchone()
        )
        if row is None:
            raise ValueError(f"model version 不存在: {version_id}")
        return row["model_id"]

    def _retire_current_champion(self, model_id: str, *, environment: str) -> None:
        """N-010: 退休某 model 在指定 environment 下的当前冠军部署 (只动本 model)."""
        self._connection_locked().execute(
            """UPDATE deployments SET retired_at=?, is_champion=0
               WHERE is_champion=1 AND retired_at IS NULL
                 AND model_version_id IN (SELECT id FROM model_versions WHERE model_id=?)
                 AND environment=?""",
            (_now_iso(), model_id, environment),
        )

    def _set_champion_deployment(self, version_id: str) -> None:
        """内部：将某版本设为当前冠军.

        N-010/N-030: 退休只动该版本所属 model, 且不再自行 commit ——
        由调用方 (resolve_ab_test) 一次性提交, 避免双事务部分提交.
        """
        self._connection_locked().execute(
            """UPDATE deployments SET retired_at=?, is_champion=0
               WHERE is_champion=1 AND retired_at IS NULL
                 AND model_version_id IN (SELECT id FROM model_versions WHERE model_id=?)""",
            (_now_iso(), self._model_id_of_version(version_id)),
        )
        did = uuid_hex()[:12]
        self._connection_locked().execute(
            """INSERT INTO deployments (id, model_version_id, environment, is_champion,
               deployed_at) VALUES (?,?,'production',1,?)""",
            (did, version_id, _now_iso()),
        )
        self._connection_locked().execute(
            "UPDATE model_versions SET status='champion' WHERE id=?", (version_id,)
        )

    @_synchronized
    def get_active_deployments(
        self,
        environment: str = "production",
    ) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self._connection_locked()
            .execute(
                """SELECT d.*, mv.model_id, mv.version, m.name
                   FROM deployments d
                   JOIN model_versions mv ON d.model_version_id = mv.id
                   JOIN models m ON mv.model_id = m.id
                   WHERE d.environment=? AND d.retired_at IS NULL
                   ORDER BY d.deployed_at DESC""",
                (environment,),
            )
            .fetchall()
        ]

    @_synchronized
    def get_champion_deployment(self, *, environment: str) -> dict[str, Any] | None:
        """观察指定环境最近的冠军部署；不用于单个模型的行为决策。"""
        rows = (
            self._connection_locked()
            .execute(
                """SELECT d.*, mv.model_id, mv.version, m.name
               FROM deployments d
               JOIN model_versions mv ON d.model_version_id = mv.id
               JOIN models m ON mv.model_id = m.id
               WHERE d.environment=? AND d.is_champion=1 AND d.retired_at IS NULL
               ORDER BY d.deployed_at DESC LIMIT 1""",
                (environment,),
            )
            .fetchall()
        )
        return dict(rows[0]) if rows else None

    @_synchronized
    def retire_deployment(self, deployment_id: str) -> None:
        # RSHB-03 补锁: 共享单连接上任何线程的 commit() 都可能把其他
        # 线程的半截事务提前落库 —— 全部写方法统一持锁 (RLock 可重入).
        with self._lock:
            self._connection_locked().execute(
                "UPDATE deployments SET retired_at=? WHERE id=? AND retired_at IS NULL",
                (_now_iso(), deployment_id),
            )
            self._connection_locked().commit()

    # ═══════════════════════════════════════════════════════════════════════
    # S2.4: ModelCard
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def upsert_model_card(
        self,
        version_id: str,
        *,
        intended_use: str | None = None,
        training_data_summary: str | None = None,
        performance_summary: str | None = None,
        limitations: str | None = None,
        ethical_considerations: str | None = None,
        owner: str | None = None,
        contact: str | None = None,
        regulatory_flags: list[str] | None = None,
        card_metadata: dict[str, Any] | None = None,
    ) -> None:
        """新建或局部更新 ModelCard.

        与 ``models`` 行的 ``description``/``tags`` 不同, ModelCard 是面向
        监管 / 客户 / 合规的"为什么这模型能上线"答卷. 每个字段语义:

        - intended_use            : 这个版本设计用来做什么 (e.g. "csi300 中频选股")
        - training_data_summary   : 训练集时段/规模/特征空间/已知偏差
        - performance_summary     : 离线评估摘要 (IC/Sharpe/MDD等)
        - limitations             : 什么场景下表现差 (e.g. 极端市场/小盘股)
        - ethical_considerations  : 是否引入歧视特征/外部数据合规性
        - owner / contact         : 负责人 + 联系方式
        - regulatory_flags        : 监管/合规标记, e.g. ["资管新规", "私募 14 号"]
        - card_metadata           : 任意结构化补充 (e.g. SHAP 摘要 / 训练机器配置)

        所有字段都可选(传 None 则保留旧值); 缺省时存空字符串/空数组/空对象.
        """
        with self._lock:
            # 读、改、写、提交必须是同一个临界区。否则两个线程首次写同一版本
            # 都会读到空卡片，第二个 INSERT 触发唯一键异常并污染调用方事务。
            if self.get_version(version_id) is None:
                raise ValueError(f"model version 不存在: {version_id}")
            existing = self.get_model_card(version_id)
            now = _now_iso()
            if existing is None:
                self._connection_locked().execute(
                    """INSERT INTO model_cards (
                        model_version_id, intended_use, training_data_summary,
                        performance_summary, limitations, ethical_considerations,
                        owner, contact, regulatory_flags, card_metadata_json,
                        created_at, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        version_id,
                        intended_use or "",
                        training_data_summary or "",
                        performance_summary or "",
                        limitations or "",
                        ethical_considerations or "",
                        owner or "",
                        contact or "",
                        json.dumps(regulatory_flags or [], ensure_ascii=False, allow_nan=False),
                        json.dumps(card_metadata or {}, ensure_ascii=False, allow_nan=False),
                        now,
                        now,
                    ),
                )
            else:
                # 局部更新: None 保留旧值, 传值则覆写.
                self._connection_locked().execute(
                    """UPDATE model_cards SET
                        intended_use=COALESCE(?, intended_use),
                        training_data_summary=COALESCE(?, training_data_summary),
                        performance_summary=COALESCE(?, performance_summary),
                        limitations=COALESCE(?, limitations),
                        ethical_considerations=COALESCE(?, ethical_considerations),
                        owner=COALESCE(?, owner),
                        contact=COALESCE(?, contact),
                        regulatory_flags=COALESCE(?, regulatory_flags),
                        card_metadata_json=COALESCE(?, card_metadata_json),
                        updated_at=?
                       WHERE model_version_id=?""",
                    (
                        intended_use,
                        training_data_summary,
                        performance_summary,
                        limitations,
                        ethical_considerations,
                        owner,
                        contact,
                        (
                            json.dumps(regulatory_flags, ensure_ascii=False, allow_nan=False)
                            if regulatory_flags is not None
                            else None
                        ),
                        (
                            json.dumps(card_metadata, ensure_ascii=False, allow_nan=False)
                            if card_metadata is not None
                            else None
                        ),
                        now,
                        version_id,
                    ),
                )
            # RSHB-03 补锁: 共享单连接上任何线程的 commit() 都可能把其他
            # 线程的半截事务提前落库 —— 全部写方法统一持锁 (RLock 可重入).
            self._connection_locked().commit()
        logger.info("ModelCard 已更新: version=%s", version_id)

    @_synchronized
    def get_model_card(self, version_id: str) -> dict[str, Any] | None:
        """读取 ModelCard. ``regulatory_flags`` / ``card_metadata_json`` 已反序列化."""
        row = (
            self._connection_locked()
            .execute("SELECT * FROM model_cards WHERE model_version_id=?", (version_id,))
            .fetchone()
        )
        if not row:
            return None
        d = dict(row)
        try:
            d["regulatory_flags"] = json.loads(d.get("regulatory_flags") or "[]")
        except (TypeError, ValueError):
            d["regulatory_flags"] = []
        try:
            d["card_metadata"] = json.loads(d.get("card_metadata_json") or "{}")
        except (TypeError, ValueError):
            d["card_metadata"] = {}
        return d

    @_synchronized
    def delete_model_card(self, version_id: str) -> None:
        # RSHB-03 补锁: 共享单连接上任何线程的 commit() 都可能把其他
        # 线程的半截事务提前落库 —— 全部写方法统一持锁 (RLock 可重入).
        with self._lock:
            self._connection_locked().execute(
                "DELETE FROM model_cards WHERE model_version_id=?", (version_id,)
            )
            self._connection_locked().commit()

    # ═══════════════════════════════════════════════════════════════════════
    # S2.4: Lineage (版本血缘)
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def record_lineage(
        self,
        version_id: str,
        *,
        parent_version_id: str | None = None,
        relationship: str = "retrain",
        source_factor_ids: list[str] | None = None,
        source_feature_views: list[str] | None = None,
        source_dataset_hash: str = "",
        notes: str = "",
    ) -> str:
        """记录一条血缘边. ``parent_version_id=None`` 表示首版本/从头训练.

        ``relationship`` 取值 (与 DDL CHECK 一致):
        - ``retrain``  : 在父版本基础上换新数据重训
        - ``fork``     : 父版本之外另起分支 (e.g. 改特征组合)
        - ``finetune`` : 在父权重上微调
        - ``distill``  : 蒸馏自父版本
        - ``ensemble`` : 父版本之一是若干模型的集成
        - ``promote``  : 单纯把 candidate 推到 champion (无算法改动)
        - ``rollback`` : 表示这条版本是别处发生回滚的"目标版本"
        """
        if self.get_version(version_id) is None:
            raise ValueError(f"version 不存在: {version_id}")
        if parent_version_id is not None and self.get_version(parent_version_id) is None:
            raise ValueError(f"parent version 不存在: {parent_version_id}")
        if parent_version_id == version_id:
            raise ValueError("不能把版本自己作为父版本")
        lid = uuid_hex()[:12]
        # RSHB-03 同款补锁（2026-10-01 L3 清绿批）：本方法此前是**唯一**漏锁的写路径
        # —— 无锁 INSERT+commit 会 (a) 把并发线程进行中的事务提前提交（半写落库，
        # 正是 RSHB-03 病灶）、(b) 抽走并发线程事务致其 commit() 抛
        # `cannot commit - no transaction is active`（test_rshb03 间歇红实证，
        # 12 连跑第 6/8 次复现；AST 审计全文件仅此一处 commit 无锁）。
        try:
            with self._lock:
                self._connection_locked().execute(
                    """INSERT INTO version_lineage (
                        id, version_id, parent_version_id, relationship,
                        source_factor_ids, source_feature_views, source_dataset_hash,
                        notes, created_at)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    (
                        lid,
                        version_id,
                        parent_version_id,
                        relationship,
                        json.dumps(source_factor_ids or [], ensure_ascii=False, allow_nan=False),
                        json.dumps(source_feature_views or [], ensure_ascii=False, allow_nan=False),
                        source_dataset_hash,
                        notes,
                        _now_iso(),
                    ),
                )
                self._connection_locked().commit()
        except sqlite3.IntegrityError as e:
            raise ValueError(
                f"血缘记录冲突 (version={version_id} parent={parent_version_id} "
                f"relationship={relationship}): {e}"
            ) from e
        return lid

    @_synchronized
    def get_lineage_edges(self, version_id: str) -> list[dict[str, Any]]:
        """返回某 version 的"上游边" — 所有 parent_version_id 指向它的关系记录."""
        rows = (
            self._connection_locked()
            .execute(
                "SELECT * FROM version_lineage WHERE version_id=? ORDER BY created_at",
                (version_id,),
            )
            .fetchall()
        )
        return [self._deserialize_lineage_row(dict(r)) for r in rows]

    @_synchronized
    def get_descendants_edges(self, parent_version_id: str) -> list[dict[str, Any]]:
        """返回"下游边" — 以 parent_version_id 为父的所有子版本边."""
        rows = (
            self._connection_locked()
            .execute(
                "SELECT * FROM version_lineage WHERE parent_version_id=? ORDER BY created_at",
                (parent_version_id,),
            )
            .fetchall()
        )
        return [self._deserialize_lineage_row(dict(r)) for r in rows]

    @_synchronized
    def get_ancestors(self, version_id: str, *, max_depth: int = 50) -> list[dict[str, Any]]:
        """BFS 上溯, 返回所有祖先版本 (按距离升序去重).

        ``max_depth`` 防御无限循环 (理论上 DAG 不该有, 但 SQL 没 FK 约束保证).
        """
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        frontier: list[tuple[str, int]] = [(version_id, 0)]
        while frontier:
            cur, depth = frontier.pop(0)
            if depth >= max_depth:
                continue
            for edge in self.get_lineage_edges(cur):
                p = edge.get("parent_version_id")
                if p and p not in seen:
                    seen.add(p)
                    pv = self.get_version(p)
                    if pv is not None:
                        pv = dict(pv)
                        pv["lineage_relationship"] = edge["relationship"]
                        pv["lineage_depth"] = depth + 1
                        out.append(pv)
                        frontier.append((p, depth + 1))
        return out

    @_synchronized
    def get_descendants(self, version_id: str, *, max_depth: int = 50) -> list[dict[str, Any]]:
        """BFS 下行, 返回所有派生版本 (按距离升序去重)."""
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        frontier: list[tuple[str, int]] = [(version_id, 0)]
        while frontier:
            cur, depth = frontier.pop(0)
            if depth >= max_depth:
                continue
            for edge in self.get_descendants_edges(cur):
                c = edge.get("version_id")
                if c and c not in seen:
                    seen.add(c)
                    cv = self.get_version(c)
                    if cv is not None:
                        cv = dict(cv)
                        cv["lineage_relationship"] = edge["relationship"]
                        cv["lineage_depth"] = depth + 1
                        out.append(cv)
                        frontier.append((c, depth + 1))
        return out

    @staticmethod
    def _deserialize_lineage_row(row: dict[str, Any]) -> dict[str, Any]:
        try:
            row["source_factor_ids"] = json.loads(row.get("source_factor_ids") or "[]")
        except (TypeError, ValueError):
            row["source_factor_ids"] = []
        try:
            row["source_feature_views"] = json.loads(row.get("source_feature_views") or "[]")
        except (TypeError, ValueError):
            row["source_feature_views"] = []
        return row

    # ═══════════════════════════════════════════════════════════════════════
    # S2.4: Rollback (冠军回滚)
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def get_auto_rollback_context(
        self, model_id: str, *, environment: str = "production"
    ) -> dict[str, Any] | None:
        """读取自动回滚资格快照，部署与回滚的事实均来自原 deployments。

        只认唯一活跃冠军；目标必须在本次冠军登记之前于同模型同环境部署并退役。
        按 SQLite 登记行序倒序去重（不按版本号或可回拨的墙钟排序）。回滚写入也
        生成 deployments 行，故重复部署、历史回滚自然纳入同一顺序。状态只作否决，
        不能授予资格；文件和已登记摘要必须可核验。本方法不写状态或审计。
        """
        with self._lock:
            rows = (
                self._connection_locked()
                .execute(
                    """SELECT d.*, d.rowid AS sequence, mv.model_id, mv.status,
                          mv.model_artifact_path, mv.artifact_sha256
                   FROM deployments d JOIN model_versions mv ON mv.id=d.model_version_id
                   WHERE mv.model_id=? AND d.environment=? ORDER BY d.rowid DESC""",
                    (model_id, environment),
                )
                .fetchall()
            )
            current = [r for r in rows if r["is_champion"] == 1 and r["retired_at"] is None]
            if len(current) != 1:
                return None
            champion = current[0]
            targets = []
            seen = {champion["model_version_id"]}
            for row in rows:
                vid = row["model_version_id"]
                if vid in seen or row["sequence"] >= champion["sequence"]:
                    continue
                seen.add(vid)
                if row["retired_at"] is None or row["status"] not in {
                    "retired",
                    "active",
                    "champion",
                }:
                    continue
                digest = row["artifact_sha256"]
                if not digest or _sha256_file_or_empty(row["model_artifact_path"]) != digest:
                    continue
                targets.append(vid)
            return {
                "current_version_id": champion["model_version_id"],
                "current_deployment_id": champion["id"],
                "target_version_ids": targets,
            }

    @_synchronized
    def rollback_champion(
        self,
        model_id: str,
        *,
        to_version_id: str,
        reason: str,
        triggered_by: str = "system",
        environment: str = "production",
        approval_ref: str = "",
        expected_deployment_id: str | None = None,
        expected_from_version_id: str | None = None,
    ) -> str:
        """把指定 model 的当前 champion 原子滚回 ``to_version_id``.

        语义
        ----
        1. 验证 ``to_version_id`` 属于 ``model_id`` (跨模型回滚拒绝)
        2. 找当前该 model 在 ``environment`` 下的活跃 champion 部署 → 退役
        3. 把 ``to_version_id`` 重新部署成 champion (新的 deployments 行)
        4. 写一条 ``rollbacks`` 审计记录
        5. 顺便把 ``model_versions.status`` 同步更新 (旧→retired / 新→champion)
        6. 自动 record_lineage(version=to_version_id, parent=from_version_id,
           relationship='rollback') —— 给血缘图也留个箭头(回滚是 DAG 的一条边).

        失败模式
        --------
        - to_version_id 不存在 → ValueError
        - 跨模型 → ValueError
        - 当前无活跃 champion → 允许 (作为首部署); from_version_id 写 NULL
        - 目标版本 = 当前 champion → 允许但等价于 noop, 仍写审计 (便于复盘)

        Returns
        -------
        rollback_id : str
        """
        if expected_from_version_id is not None and expected_deployment_id is None:
            raise ValueError("自动回滚必须绑定当前部署身份")
        with self._lock:
            conn = self._connection_locked()
            conn.execute("BEGIN IMMEDIATE")
            try:
                tov = self.get_version(to_version_id)
                if tov is None:
                    raise ValueError(f"目标 version 不存在: {to_version_id}")
                if tov["model_id"] != model_id:
                    raise ValueError(
                        f"目标 version 属于 model={tov['model_id']}, 而不是 {model_id}"
                    )
                if not reason:
                    raise ValueError("rollback 必须提供 reason (审计用)")

                # 当前该 model 的 champion 部署
                cur_champ_dep = (
                    self._connection_locked()
                    .execute(
                        """SELECT d.* FROM deployments d
                       JOIN model_versions mv ON d.model_version_id = mv.id
                       WHERE mv.model_id=? AND d.environment=? AND d.is_champion=1
                             AND d.retired_at IS NULL
                       ORDER BY d.deployed_at DESC LIMIT 1""",
                        (model_id, environment),
                    )
                    .fetchone()
                )
                from_version_id: str | None = (
                    cur_champ_dep["model_version_id"] if cur_champ_dep else None
                )

                if expected_deployment_id is not None:
                    context = self.get_auto_rollback_context(model_id, environment=environment)
                    if (
                        context is None
                        or context["current_deployment_id"] != expected_deployment_id
                        or context["current_version_id"] != expected_from_version_id
                    ):
                        raise ValueError("自动回滚当前冠军部署已变化")
                    if to_version_id not in context["target_version_ids"]:
                        raise ValueError("自动回滚目标资格不可核验")

                now = _now_iso()
                # 1) 退役当前 champion 部署 (仅该 model 该 environment)
                if cur_champ_dep:
                    self._connection_locked().execute(
                        "UPDATE deployments SET retired_at=?, is_champion=0 WHERE id=?",
                        (now, cur_champ_dep["id"]),
                    )
                    self._connection_locked().execute(
                        "UPDATE model_versions SET status='retired' WHERE id=?",
                        (from_version_id,),
                    )

                # 2) 新部署 to_version 为 champion
                did = uuid_hex()[:12]
                self._connection_locked().execute(
                    """INSERT INTO deployments (id, model_version_id, environment, is_champion,
                       deployed_at, deploy_notes) VALUES (?,?,?,?,?,?)""",
                    (
                        did,
                        to_version_id,
                        environment,
                        1,
                        now,
                        f"rollback by={triggered_by} reason={reason[:200]}",
                    ),
                )
                self._connection_locked().execute(
                    "UPDATE model_versions SET status='champion' WHERE id=?",
                    (to_version_id,),
                )

                # 3) rollback 审计
                rid = uuid_hex()[:12]
                self._connection_locked().execute(
                    """INSERT INTO rollbacks (
                        id, model_id, from_version_id, to_version_id, environment,
                        triggered_by, reason, approval_ref, rollback_at)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    (
                        rid,
                        model_id,
                        from_version_id,
                        to_version_id,
                        environment,
                        triggered_by,
                        reason,
                        approval_ref,
                        now,
                    ),
                )
                # 血缘与冠军/回滚审计同事务；只忽略同一关系三元组的重复。
                if from_version_id and from_version_id != to_version_id:
                    conn.execute(
                        """INSERT INTO version_lineage (
                            id, version_id, parent_version_id, relationship,
                            source_factor_ids, source_feature_views, source_dataset_hash,
                            notes, created_at)
                           VALUES (?,?,?,?,?,?,?,?,?)
                           ON CONFLICT(version_id, parent_version_id, relationship) DO NOTHING""",
                        (
                            uuid_hex()[:12],
                            to_version_id,
                            from_version_id,
                            "rollback",
                            "[]",
                            "[]",
                            "",
                            f"rollback_id={rid} reason={reason[:120]}",
                            now,
                        ),
                    )
                self._connection_locked().commit()

            except BaseException:
                conn.rollback()
                raise

        logger.warning(
            "Rollback champion: model=%s from=%s to=%s by=%s reason=%s",
            model_id,
            from_version_id,
            to_version_id,
            triggered_by,
            reason,
        )
        return rid

    @_synchronized
    def get_rollback_history(
        self,
        *,
        model_id: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """rollbacks 审计流水, 倒序. ``model_id=None`` 返回全局."""
        if model_id:
            sql = "SELECT * FROM rollbacks WHERE model_id=? ORDER BY rollback_at DESC LIMIT ?"
            params: tuple[Any, ...] = (model_id, limit)
        else:
            sql = "SELECT * FROM rollbacks ORDER BY rollback_at DESC LIMIT ?"
            params = (limit,)
        return [dict(r) for r in self._connection_locked().execute(sql, params).fetchall()]

    # ═══════════════════════════════════════════════════════════════════════
    # 统计 & 查询
    # ═══════════════════════════════════════════════════════════════════════

    @_synchronized
    def stats(self) -> dict[str, Any]:
        n_models = (
            self._connection_locked().execute("SELECT COUNT(*) as n FROM models").fetchone()["n"]
        )
        n_versions = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM model_versions")
            .fetchone()["n"]
        )
        n_runs = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM training_runs")
            .fetchone()["n"]
        )
        n_ab = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM champion_challenger")
            .fetchone()["n"]
        )
        n_active_ab = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM champion_challenger WHERE status='running'")
            .fetchone()["n"]
        )
        n_sq = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM signal_quality")
            .fetchone()["n"]
        )
        n_cards = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM model_cards")
            .fetchone()["n"]
        )
        n_lineage = (
            self._connection_locked()
            .execute("SELECT COUNT(*) as n FROM version_lineage")
            .fetchone()["n"]
        )
        n_rollbacks = (
            self._connection_locked().execute("SELECT COUNT(*) as n FROM rollbacks").fetchone()["n"]
        )
        return {
            "total_models": n_models,
            "total_versions": n_versions,
            "total_training_runs": n_runs,
            "total_ab_tests": n_ab,
            "active_ab_tests": n_active_ab,
            "total_signal_quality_records": n_sq,
            # S2.4 新增
            "total_model_cards": n_cards,
            "total_lineage_edges": n_lineage,
            "total_rollbacks": n_rollbacks,
        }

    @_synchronized
    def top_models_by_test_ic(
        self,
        *,
        limit: int = 10,
        min_test_ic: float = 0.01,
    ) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self._connection_locked()
            .execute(
                """SELECT m.name, mv.id as version_id, mv.version, mv.status,
                          tr.test_ic, tr.test_rank_ic, tr.valid_ic, tr.sharpe,
                          tr.train_end, tr.n_features
                   FROM training_runs tr
                   JOIN model_versions mv ON tr.model_version_id = mv.id
                   JOIN models m ON mv.model_id = m.id
                   WHERE abs(tr.test_ic) >= ?
                   ORDER BY abs(tr.test_ic) DESC
                   LIMIT ?""",
                (min_test_ic, limit),
            )
            .fetchall()
        ]


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> Any:
    import argparse

    p = argparse.ArgumentParser("model_registry")
    sub = p.add_subparsers(dest="cmd")

    sub_list = sub.add_parser("list", help="列出模型")
    sub_list.add_argument("--db", default="data/model_registry.db")
    sub_list.add_argument("--type", dest="model_type")
    sub_list.add_argument("--category")

    sub_versions = sub.add_parser("versions", help="列出某模型的版本")
    sub_versions.add_argument("--db", default="data/model_registry.db")
    sub_versions.add_argument("--model", required=True, help="model name 或 id")

    sub_top = sub.add_parser("top", help="按 test_IC 排行")
    sub_top.add_argument("--db", default="data/model_registry.db")
    sub_top.add_argument("--limit", type=int, default=10)
    sub_top.add_argument("--min-ic", type=float, default=0.01)

    sub_stats = sub.add_parser("stats", help="库统计")
    sub_stats.add_argument("--db", default="data/model_registry.db")

    sub_deploy = sub.add_parser("deployments", help="查看当前部署")
    sub_deploy.add_argument("--db", default="data/model_registry.db")
    sub_deploy.add_argument("--environment", default="production")

    sub_champion = sub.add_parser("champion", help="查看当前冠军")
    sub_champion.add_argument("--db", default="data/model_registry.db")
    sub_champion.add_argument("--environment", default="production")

    # S2.4 新增子命令
    sub_card = sub.add_parser("card", help="查看 ModelCard")
    sub_card.add_argument("--db", default="data/model_registry.db")
    sub_card.add_argument("--version", required=True, help="model version id")

    sub_lineage = sub.add_parser("lineage", help="查看版本血缘 (ancestors)")
    sub_lineage.add_argument("--db", default="data/model_registry.db")
    sub_lineage.add_argument("--version", required=True)
    sub_lineage.add_argument(
        "--direction", default="up", choices=["up", "down"], help="up=祖先 / down=后代"
    )
    sub_lineage.add_argument("--depth", type=int, default=10)

    sub_rb = sub.add_parser("rollback-history", help="查看回滚审计流水")
    sub_rb.add_argument("--db", default="data/model_registry.db")
    sub_rb.add_argument("--model", help="model name 或 id, 缺省全部")
    sub_rb.add_argument("--limit", type=int, default=20)

    return p.parse_args()


def main() -> int:
    args = _parse_args()
    reg = ModelRegistry(args.db)

    if args.cmd == "list":
        models = reg.list_models(
            model_type=getattr(args, "model_type", None),
            category=getattr(args, "category", None),
        )
        for m in models:
            print(f"{m['id']:12s} [{m['model_type']:12s}] {m['name']:30s} {m['description'][:50]}")
        print(f"\n共 {len(models)} 个")
        return 0

    if args.cmd == "versions":
        m1: Any = reg.get_model_by_name(args.model)
        if m1 is None:
            m1 = reg.get_model(args.model)
        if m1 is None:
            print(f"模型不存在: {args.model}")
            return 1
        versions = reg.list_versions(m1["id"])
        for v in versions:
            print(f"  v{v['version']} [{v['status']:12s}] {v['id']}  {v['description'][:60]}")
        return 0

    if args.cmd == "top":
        top = reg.top_models_by_test_ic(limit=args.limit, min_test_ic=args.min_ic)
        for t in top:
            print(
                f"test_IC={t['test_ic']:+.4f}  R_IC={t['test_rank_ic']:+.4f}  "
                f"sharpe={t['sharpe']:.3f}  {t['name']}__v{t['version']}"
            )
        return 0

    if args.cmd == "stats":
        print(json.dumps(reg.stats(), ensure_ascii=False, indent=2, allow_nan=False))
        return 0

    if args.cmd == "deployments":
        print(f"environment={args.environment}")
        for d in reg.get_active_deployments(environment=args.environment):
            status_str = "👑 CHAMPION" if d["is_champion"] else "active"
            print(f"{d['name']}__v{d['version']}  {status_str}  deployed={d['deployed_at'][:10]}")
        return 0

    if args.cmd == "champion":
        print(f"environment={args.environment}（跨模型观察，非单模型决策）")
        c = reg.get_champion_deployment(environment=args.environment)
        if c:
            print(f"👑 {c['name']}__v{c['version']}  deployed={c['deployed_at'][:10]}")
        else:
            print("当前无冠军模型")
        return 0

    if args.cmd == "card":
        card = reg.get_model_card(args.version)
        if card is None:
            print(f"无 ModelCard: version={args.version}")
            return 1
        # 屏幕友好输出
        for k in (
            "model_version_id",
            "owner",
            "contact",
            "intended_use",
            "training_data_summary",
            "performance_summary",
            "limitations",
            "ethical_considerations",
        ):
            v = card.get(k, "")
            print(f"{k}: {v}")
        print(f"regulatory_flags: {card.get('regulatory_flags', [])}")
        if card.get("card_metadata"):
            print(
                "card_metadata: "
                + json.dumps(card["card_metadata"], ensure_ascii=False, indent=2, allow_nan=False)
            )
        return 0

    if args.cmd == "lineage":
        if args.direction == "up":
            rows = reg.get_ancestors(args.version, max_depth=args.depth)
            print(f"祖先 ({len(rows)}):")
        else:
            rows = reg.get_descendants(args.version, max_depth=args.depth)
            print(f"后代 ({len(rows)}):")
        for r in rows:
            print(
                f"  d={r['lineage_depth']:2d} {r['id']:36s} v{r['version']} "
                f"[{r['status']:10s}] via={r['lineage_relationship']}"
            )
        return 0

    if args.cmd == "rollback-history":
        model_id: str | None = None
        if args.model:
            mdl = reg.get_model_by_name(args.model) or reg.get_model(args.model)
            if mdl is None:
                print(f"模型不存在: {args.model}")
                return 1
            model_id = mdl["id"]
        rows = reg.get_rollback_history(model_id=model_id, limit=args.limit)
        for r in rows:
            print(
                f"{r['rollback_at'][:19]}  model={r['model_id']}  "
                f"{r['from_version_id'] or '<none>'} → {r['to_version_id']}  "
                f"by={r['triggered_by']}  reason={r['reason'][:80]}"
            )
        print(f"\n共 {len(rows)} 条")
        return 0

    return 0


__all__ = [
    "ModelRegistry",
    "_now_iso",
    "_today_str",
]

if __name__ == "__main__":
    raise SystemExit(main())
