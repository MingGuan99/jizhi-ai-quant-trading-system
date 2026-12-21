"""R6-06：intel.sqlite 物理生命周期治理（备份 + 分层 retention + integrity 巡检 + 可选 VACUUM）。

背景（第六轮缺口复核 R6-06）
-------------------------------------------------
六泳道（lt/mt/ms/st/bc/ebb）扫描与准入决策的唯一权威库 ``data/intel/intel.sqlite``
此前**无自动备份、无 VACUUM、无 integrity 巡检**，且不被 ``DatabaseMaintenance``
（只管 ``hx_state.db``）覆盖——库损坏 = 决策链历史全灭 + 当日准入依据丢失，且无告警。
``intel/store.py`` 里的 ``DELETE FROM`` 全是同 biz_date 幂等重写，非按时间保留清理。

本模块挂 intel afterclose 批尾（与文件型 retention 同处），提供物理生命周期治理：

- :func:`backup_intel_db`：sqlite ``.backup()`` API 产 ``intel_<date>_<ts>.sqlite``；
  **备份轮转已关停**（2026-10-06 用户裁决：采集历史数据不得删除）⇒ 全部备份长期保留，
  仅保留「目录内份数 + 原日窗」留痕（见 :func:`_rotate_intel_backups`）。
- :func:`retention_derived_tables`：R-SL-07 派生表**行裁剪已关停**
  （2026-10-06 用户裁决：采集历史数据不得删除，**取代** 2026-09-28 裁决 A 对三张派生表的
  裁剪许可）⇒ ``market_breadth`` / ``ms_board_series`` / ``universe_snapshots`` 一行不删，
  只按 ``MT_INTEL_DERIVED_RETENTION_DAYS``（默认 180d）作**观测窗口**报告
  「若未关停将删 N 行」；研究资产三表（documents/events/pool_admission_log，2026-09-28
  裁决 A）同属不删面。
- :func:`integrity_check_intel_db`：``PRAGMA integrity_check``，失败可经 ``emit`` 告警。
- :func:`vacuum_intel_db`：回收删行空洞（需排他锁，``MT_INTEL_DB_VACUUM=1`` 才跑，默认关）。
- :func:`run_intel_db_lifecycle`：编排上述四步（retention 观测步**仅在备份成功后**执行，
  接线与次序不变；自 2026-10-06 起该步不删任何行 ⇒ 原 F08 不变式「无有效备份不删数据」
  的删除面已整体消失，该闸现降级为「无有效备份则本轮不留观测痕」），fail-safe
  （任一步异常不掀翻批处理）。

依赖 stdlib sqlite3 + 包内 ``env_utils``（env 读取走 configs 域唯一权威口）；
``db_path`` 显式传入（便于测试与从 ``IntelConfig.db_path`` 解析）。
"""

from __future__ import annotations

import contextlib
import logging
import sqlite3
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import (
    ATYPICAL_DAY_PREFIX,
    cleanup_stale_temp_files,
)
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.env_utils import env_bool

logger = logging.getLogger("hx.intel.db_lifecycle")

_DEFAULT_MAX_BACKUPS = 7
_BACKUP_GLOB = "intel_*.sqlite"


def _vacuum_enabled() -> bool:
    """VACUUM 需排他锁，默认关；仅 ``MT_INTEL_DB_VACUUM=1`` 时跑。"""
    return env_bool("MT_INTEL_DB_VACUUM", False)


# R-SL-07 分层 retention —— **行裁剪已关停**（2026-10-06 用户裁决，**取代** 2026-09-28
# 裁决 A；后者原文见 ``docs/audit-archive/batch-20260930/存储生命周期_待裁决清单_20260928.md``
# 裁决卡 R-SL-07）：
#
# 原裁决 A（2026-09-28 卡 / 2026-09-29 登记入库）把研究资产三表
# documents/events/pool_admission_log 定为「保留全量」，而下列**高频派生表**（可由原始
# 数据重算）按自然日裁剪 180d。2026-10-06 用户裁决原文「信息系统采集的历史数据不能删除，
# 需要长期保留，方便回测策略使用，**所有的模块必须遵守这个裁决**」**取代**该裁剪许可
# ⇒ 三张派生表与研究资产同口径**不删**：本模块的 3 条 ``DELETE FROM ...`` 已整体移除，
# 只保留扫描/统计（见 :func:`retention_derived_tables`）；静态守卫 = 守卫 C
# ``tests/test_intel_history_no_delete_20261006.py``（新增任何针对采集历史表的
# DELETE/DROP/TRUNCATE 即红，白名单条目须带理由且「用不到即红」）。
#
# 定量留痕（**历史值**：2026-09-29 合并后独立审计，只读 SQL 打在 live
# ``data/intel/intel.sqlite``；裁剪关停后不再更新，仅供追溯「若不关停会删多少」的量级）：
#   market_breadth      1,335,285 行 / 711,349 行>180d（53.3%）/ 物理页 68.1MB
#   ms_board_series        92,282 行 /  78,058 行>180d（84.6%）/ 物理页  9.1MB
#   universe_snapshots    260,805 行 /       0 行>180d（全史仅 50 交易日, 2026-07-21 起）
#
# 保留契约对账（**历史结论，裁剪关停后已无删除面**；留着是防有人误以为仍在裁剪而放松
# 下列下游契约。详见上引待裁决清单 §执行回执）：
#   ① ``scripts/backfill_market_breadth.py`` 默认 ``--days 250``（**交易日**口径）与保留窗的
#      对账仍走 :func:`retention_horizon_trading_days`（该「保留窗唯一权威口」接线不变，
#      窗口语义降级为观测窗）—— 关停前 180 自然日稳态只留 ~120 交易日 ⇒ 回补产物次轮即被截断。
#   ② ``market_state/faces.py::_amount_percentile``（F 面量能分位）基线 = 本表**日总量全史序列**：
#      全史不再被裁剪 ⇒ 该基线契约**天然满足**；钉子
#      ``test_retention_horizon_covers_amount_percentile_baseline`` 继续锁下限，防口径回退到裁剪。
#   ③ ``.trae/rules/research_data_readiness.md`` 研究就绪度门槛 ≥**120 交易日**：不再受裁剪影响
#      （关停前 180 自然日折算 119.3 交易日、实测保留 120 ⇒ 零余量，观察项 R-SL-07-O1 随之失效）。
#   ④ ``intel/universe.py`` §11.5 历史日重建带 PIT 近似 + §7.4 缓冲读前序快照：裁剪关停后
#      不再有「窗内截断 ⇒ 重建属近似 / 回测起点静默缩短」的失配。
#   ⑤ ``ms_board_series`` 消费方最大 lookback = 61 个日期（``ms/pools.py`` limit=61）。
#   ⑥ 「有效备份才删」F08 接线保留（见 :func:`run_intel_db_lifecycle`），但**删除面已不存在**。
#
# 注: 本步已改为**只读**（``file:...?mode=ro`` + ``SELECT COUNT``），故原「DELETE 逐表字面量
# 内联以规避 SAST（bandit B608 / opengrep sql-fstring-execute / Mimosa 写入扫描）」的约束
# 降级为同仓纪律的延续：表名仍逐表字面量内联，不用变量/f-string 拼 execute 首参。
_DEFAULT_DERIVED_RETENTION_DAYS = 180
#: env 覆写下限钳制（B1，24h 审计 20260929 轮 20260930 清偿）：原意是「误配小正值不得
#: 一脚清空派生表历史」。2026-10-06 关停删除面后**删除风险已不存在**，但本下限**保留不动**
#: —— 91 自然日 = ceil(60×365/242)，折算 ``int(91×242/365)=60`` 恰保住 F 面量能分位基线
#: ``F_AMT_MIN_BASELINE``=60 交易日契约，且它同时是下游对账（``scripts/backfill_market_breadth.py``
#: 经 :func:`retention_horizon_trading_days` 取窗）唯一权威口的取值边界：改它 = 改公开口径。
#: 要低于下限须改代码（显式决策）；0/负 = 显式关闭观测窗，不受钳。
_MIN_DERIVED_RETENTION_DAYS = 91
#: 受**观测**的派生表清单 —— 2026-10-06 起不再裁剪，仅用于留痕结果字典（``by_table``）
#: 与整体失败兜底的键集。表名逐表字面量内联于 :func:`retention_derived_tables`
#: （SAST 拦非字面量首参的 execute，同仓纪律）。
_DERIVED_RETENTION_TABLES: tuple[str, ...] = (
    "market_breadth",
    "ms_board_series",
    "universe_snapshots",
)
# A 股年交易日数（仅用于「自然日保留窗 ↔ 交易日」契约折算，非日历权威源；
# 日历权威仍是 ``market/trading_session``）。
_TRADING_DAYS_PER_YEAR = 242
_DAYS_PER_YEAR = 365


def derived_retention_days() -> int:
    """>0 为**观测窗口**天数；``MT_INTEL_DERIVED_RETENTION_DAYS=0``/负值 = 关闭观测窗。

    保留窗**唯一权威读取口**：消费方（如 ``scripts/backfill_market_breadth.py``）
    须经本函数取天数并对账，禁各自读 env 复制第二份默认值。

    2026-10-06 用户裁决后语义收窄（**不删任何行**，见 :func:`retention_derived_tables`）：
    本函数从「分层裁剪开关」降级为「观测窗开关」，返回值语义与取值口径**一律不变**
    （下游对账按同一把尺子），仅 ``=0``/负的含义由「关闭裁剪」变为「关闭观测」。

    B1 下限钳制（20260930）：``0 < env 值 < _MIN_DERIVED_RETENTION_DAYS`` 钳到
    下限并 WARNING —— 原为防 ``=7`` 之类误配首轮删光 market_breadth 711,349 行超窗
    历史（>180d 存量 53.3%）跌破 F 面基线 ≥60 交易日契约；关停后该钳制继续承担
    「保留窗 ↔ 交易日」契约下限与下游对账边界（详见 ``_MIN_DERIVED_RETENTION_DAYS``）。
    """
    from my_trader_pkg.env_utils import env_int

    days = env_int("MT_INTEL_DERIVED_RETENTION_DAYS", _DEFAULT_DERIVED_RETENTION_DAYS)
    if days <= 0:
        return days
    if days < _MIN_DERIVED_RETENTION_DAYS:
        logger.warning(
            "[intel-db] MT_INTEL_DERIVED_RETENTION_DAYS=%s 低于下限 %sd（F 面基线契约），"
            "已钳到下限执行；0/负=显式关闭",
            days,
            _MIN_DERIVED_RETENTION_DAYS,
        )
        return _MIN_DERIVED_RETENTION_DAYS
    return days


def retention_horizon_trading_days(days: int | None = None) -> int:
    """保留窗折算的**交易日**数（观测窗关闭时 0）。契约核对用，非日历权威。

    用途：把「N 自然日」与按交易日表达的契约放在同一量纲上对账 ——
    ``F_AMT_MIN_BASELINE``（F 面分位基线）、``research_data_readiness.md`` 的
    ≥120 交易日门槛、``backfill_market_breadth`` 的 ``--days`` 口径。
    2026-10-06 后行裁剪已关停，本折算仍服务上述**对账**（防有人把窗调小到跌破基线，
    也防「已关停」被误读成可以放松下游契约）。
    """
    n = derived_retention_days() if days is None else days
    if n <= 0:
        return 0
    return int(n * _TRADING_DAYS_PER_YEAR / _DAYS_PER_YEAR)


def retention_derived_tables(db_path: str | Path, keep_days: int | None = None) -> dict[str, Any]:
    """**已关停 (2026-10-06 用户裁决)**: 只扫描与统计, **一行不删**; 返回结构化结果。

    用户裁决原文: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用,
    所有的模块必须遵守这个裁决。」三张高频派生表 (``market_breadth`` /
    ``ms_board_series`` / ``universe_snapshots``) 的**按日行裁剪**属该裁决直接命中的
    采集历史 ⇒ ``DELETE FROM ...`` 删除点已**整体移除** (原实现按 ``biz_date <
    now_cn − keep_days`` 删行; 静态守卫见 tests/test_intel_history_no_delete_20261006.py
    守卫 C, 新增此类语句即红)。**本关停取代 2026-09-28 裁决 A** —— 卡 R-SL-07 选项 A
    原把这 3 张派生表排除在「全量保留」之外, 2026-10-06 新裁决覆盖之 ⇒ 现与研究资产
    三表 (documents/events/pool_admission_log) 同口径**不删**。

    ``keep_days`` 语义随之收窄为**观测窗口**: cutoff 仍锚**仓库 CN 日界权威**
    ``common/tz_utils.now_cn`` (Asia/Shanghai, 含 ``MT_TEST_NOW_CN`` 钩子) ——
    **不用** SQL ``date('now','localtime')``: 后者取**宿主 OS 时区**, 本地时区非 CN
    (UTC 宿主机 / 容器) 时「中国 00:00–08:00 = UTC 前一日」的整界漂移原样复活
    (实测该漂移真实存在: 本机 09-29 06:59 本地 vs 09-28 22:59 UTC ⇒ cutoff 差一天);
    命中只计入 ``would_delete_n``/``by_table`` (「若不关停会删几行」) 并写一行留痕,
    不改任何行。``days <= 0`` = **观测窗关闭**: 直返关停结果且连扫描都不做 (旧语义
    「``MT_INTEL_DERIVED_RETENTION_DAYS=0``/负 = 显式关闭开关」原样保留, 由「关闭裁剪」
    降级为「关闭观测」; 与「0 天窗 = 全命中」的文件策略口径**刻意不同** —— 本函数同一
    入参同时是 env 开关, 保持关=直返最不意外)。

    fail-safe (契约不变): 单表失败记 ``by_table`` 该表 -1; **连接整体失败亦记全表 -1
    并返回** (``sqlite3.connect`` 也不例外) —— 与 lifecycle「整体不抛」契约一致,
    绝不把异常掀翻 afterclose 批尾 (否则 integrity / vacuum 一并被跳过)。失败表不计入
    ``would_delete_n``/``scanned``/``kept_n``。返回:

    ``{"deleted_n": 0, "would_delete_n": <命中行数>, "by_table": {表: 命中行数},
    "scanned": <扫描行数>, "kept_n": <未命中行数>, "disabled": True,
    "reason": <关停理由>, "keep_days": <观测窗口>}``

    字段命名对齐三套文件策略 (``raw_archive.cleanup_raw`` /
    ``retention.cleanup_decision_artifacts`` / ``retention.cleanup_intraday_snapshots``):
    ``deleted_n``/``would_delete_n``/``scanned``/``disabled``/``reason``/``keep_days``;
    逐表命中明细键 ``by_table`` 对齐 ``cleanup_decision_artifacts`` 的 ``by_dir``。
    字节口径不适用 (本步删除对象是**行**而非文件) ⇒ 不设 ``would_delete_bytes``。

    留痕: 命中 >0 或某表失败时写一行 ``logger.info``, 形状由
    ``common/retention_trace.sweep_summary`` 与关停理由单源常量 ``HISTORY_DELETE_DISABLED_REASON``
    定义 (不新建第二份文案); 行内 ``命中``/``删除`` 单位是**行**(判据里注明, 故
    ``matched_bytes``/``deleted_bytes`` 恒 0)。
    """
    from my_trader_pkg.intel.retention_trace import (
        HISTORY_DELETE_DISABLED_REASON,
        sweep_summary,
    )

    src = Path(db_path)
    days = derived_retention_days() if keep_days is None else keep_days
    result: dict[str, Any] = {
        "deleted_n": 0,
        "would_delete_n": 0,
        "by_table": {},
        "scanned": 0,
        "kept_n": 0,
        "disabled": True,
        "reason": HISTORY_DELETE_DISABLED_REASON,
        "keep_days": days,
    }
    if days <= 0:
        # 观测窗关闭（env =0/负 的原语义）：连扫描都不做，直返关停结果
        return result
    started = time.monotonic()
    cutoff = (now_cn() - timedelta(days=int(days))).date().isoformat()
    by_table: dict[str, int] = {}
    scanned = 0
    kept = 0
    failed = False
    con: sqlite3.Connection | None = None
    try:
        # 只读连接: 删除面已关停 ⇒ 本步只 SELECT COUNT。mode=ro 让「不写库」由 SQLite
        # 兜底(旧实现 connect 可写 —— 传不存在的路径会**凭空建空库**, 现直接失败并记 -1)。
        con = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
        con.execute("PRAGMA busy_timeout=30000")
        # 三条 SELECT 逐表字面量直填(标识符固定常量), cutoff 走 ? 参数绑定;
        # SAST/Mimosa 对非字面量首参的 execute 一律拦, 故不收敛成循环。
        try:
            rows = int(con.execute("SELECT COUNT(*) FROM market_breadth").fetchone()[0])
            hit = int(
                con.execute(
                    "SELECT COUNT(*) FROM market_breadth WHERE biz_date < ?", (cutoff,)
                ).fetchone()[0]
            )
        except sqlite3.Error as e:
            logger.warning("[intel-db] retention 观测 market_breadth 失败(跳过): %s", e)
            by_table["market_breadth"] = -1
            failed = True
        else:
            by_table["market_breadth"] = hit
            scanned += rows
            kept += rows - hit
        try:
            rows = int(con.execute("SELECT COUNT(*) FROM ms_board_series").fetchone()[0])
            hit = int(
                con.execute(
                    "SELECT COUNT(*) FROM ms_board_series WHERE biz_date < ?", (cutoff,)
                ).fetchone()[0]
            )
        except sqlite3.Error as e:
            logger.warning("[intel-db] retention 观测 ms_board_series 失败(跳过): %s", e)
            by_table["ms_board_series"] = -1
            failed = True
        else:
            by_table["ms_board_series"] = hit
            scanned += rows
            kept += rows - hit
        try:
            rows = int(con.execute("SELECT COUNT(*) FROM universe_snapshots").fetchone()[0])
            hit = int(
                con.execute(
                    "SELECT COUNT(*) FROM universe_snapshots WHERE biz_date < ?", (cutoff,)
                ).fetchone()[0]
            )
        except sqlite3.Error as e:
            logger.warning("[intel-db] retention 观测 universe_snapshots 失败(跳过): %s", e)
            by_table["universe_snapshots"] = -1
            failed = True
        else:
            by_table["universe_snapshots"] = hit
            scanned += rows
            kept += rows - hit
    except Exception as e:  # 整体不抛契约见 docstring（BLE001 已在 ruff ignore 列表）
        logger.error("[intel-db] retention 观测整体失败(本轮一行不删, 全表记 -1): %r", e)
        result["by_table"] = {t: -1 for t in _DERIVED_RETENTION_TABLES}
        return result
    finally:
        if con is not None:
            with contextlib.suppress(Exception):
                con.close()
    would_delete = sum(v for v in by_table.values() if v > 0)
    result["by_table"] = by_table
    result["would_delete_n"] = would_delete
    result["scanned"] = scanned
    result["kept_n"] = kept
    if would_delete or failed:
        logger.info(
            "%s",
            sweep_summary(
                strategy="db_lifecycle.retention_derived_tables",
                basis=(
                    f"biz_date < {cutoff} (keep_days={days}; 面=market_breadth/"
                    "ms_board_series/universe_snapshots 三表; 命中/删除单位=行, 无字节与"
                    "路径样本语义)"
                ),
                scanned=scanned,
                matched=would_delete,
                matched_bytes=0,
                deleted=0,
                deleted_bytes=0,
                samples=[f"{t}={n} 行" for t, n in by_table.items() if n > 0],
                elapsed_sec=time.monotonic() - started,
                extra=f"保留={kept} 行; by_table={by_table}",
                disabled_reason=HISTORY_DELETE_DISABLED_REASON,
            ),
        )
    return result


def _intel_backup_day_seq(path: Path) -> tuple[str, int]:
    """``(自然日键, ts 序号)``：``intel_YYYYMMDD_<ts>.sqlite`` → ``(YYYY-MM-DD, ts)``.

    **不可解析名 ⇒ 异常产物组键 ``ATYPICAL_DAY_PREFIX + 文件名``**（2026-09-30 补审 P3-2）：
    旧口径先退回 mtime 归日、再退回「按今日」，两者都会让不可解析产物**与真实自然日的份同组**
    ——轻则互当日日重复而互相删除，重则 mtime 偏新者当选当日 keeper 并**顶掉当日正式备份**
    （补审探针实证）。共享实现对该前缀的组**独立配额**：既不挤掉真实日、也不被真实日挤掉
    （2026-09-30 自查探针：不隔离时 3 个异常产物即可让真实份丢失 3/3）。

    **本函数全函数不抛**（2026-09-30 独立盲审 S1）：新口径**完全不读 mtime**，故越界/损坏
    时间戳在 Windows 抛 ``OSError``、在 Linux 抛 ``ValueError/OverflowError`` 的路径不再存在
    （原先会穿透并违反 ``backup_intel_db``「失败返回 None（不抛）」docstring）。
    """
    parts = path.stem.split("_")
    if len(parts) >= 3 and len(parts[1]) == 8 and parts[1].isdigit():
        d = parts[1]
        return (f"{d[:4]}-{d[4:6]}-{d[6:]}", int(parts[2]) if parts[2].isdigit() else 0)
    return (f"{ATYPICAL_DAY_PREFIX}{path.name}", 0)


def _intel_backup_day() -> str:
    """备份文件名里的自然日（``YYYYMMDD``）—— **CN 日历日**，与 retention cutoff 同源."""
    return now_cn().strftime("%Y%m%d")


def _backup_dir_of(db_path: str | Path, backup_dir: str | Path | None) -> Path:
    """备份目录的唯一推导（``backup_intel_db`` 与 ``run_intel_db_lifecycle`` 共用）。"""
    src = Path(db_path)
    return Path(backup_dir) if backup_dir else src.parent / "backups"


def _rotate_intel_backups(bdir: Path, *, keep: int, keep_path: Path) -> None:
    """**已关停 (2026-10-06 用户裁决)**: 只观测备份目录, 不删除任何备份（不抛）。

    用户裁决原文: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用,
    所有的模块必须遵守这个裁决。」``intel.sqlite`` 是采集历史的唯一主库, 其在线备份是
    历史数据的**完整副本** —— 删旧副本虽不丢源数据, 但按裁决「所有模块遵守」的精神,
    轮转一并关停: 全部备份长期保留 (旧实现按自然日去重 + 只留最近 N 日, 删除点已整体
    移除; 静态守卫见 tests/test_intel_history_no_delete_20261006.py)。

    留痕不降级: 每次调用报告目录内现有备份份数与「原日窗」, 便于观测磁盘增长
    (「若不关停会轮转掉什么」的量化口径由份数 + keep 表达)。``keep``/``keep_path``
    形参保留 ⇒ 调用方接线零改动; 关停后 ``keep_path`` 不再有 keeper 槽语义 (无删除
    ⇒ 不存在同日挤占), ``keep`` 仅作留痕里的原窗口标注。
    """
    try:
        existing = sorted(p.name for p in bdir.glob(_BACKUP_GLOB)) if bdir.exists() else []
    except OSError as e:  # 目录不可读不得掀翻批处理 (原「不抛」契约不变)
        logger.warning("[intel-db] 备份目录不可读, 轮转关停留痕降级: %s (%s)", bdir, e)
        return
    logger.info(
        "[intel-db] 备份轮转已关停[用户裁决 2026-10-06: 采集历史长期保留] —— "
        "%s 内 %d 份备份全部保留(原日窗 keep_days=%d 不再生效; 本轮新份=%s); 磁盘随批次日增长",
        bdir,
        len(existing),
        keep,
        keep_path.name,
    )


def backup_intel_db(
    db_path: str | Path,
    backup_dir: str | Path | None = None,
    *,
    max_backups: int = _DEFAULT_MAX_BACKUPS,
    rotate: bool = True,
) -> Path | None:
    """在线备份 intel.sqlite 到 ``backup_dir``（默认 ``<db_dir>/backups``）；备份轮转已关停。

    使用 sqlite3 ``.backup()`` API（不阻塞读、不丢 WAL 事务）。失败返回 None（不抛）。

    AUD-07 收口（2026-09-29，状态库侧 #6664 / 契约
    ``docs/audit-archive/batch-20261025/备份保留契约_同日去重_20260929.md``）：

    - **原子发布**：先写 ``*.sqlite.tmp`` 再 ``replace`` —— 进程中断不再留**截断**的
      ``intel_*.sqlite`` 残片（生产实证：09-23 一次 ``database or disk is full`` 留下
      154MB 半成品 + journal，且被旧轮转当正式备份占名额）；tmp 名不匹配 ``_BACKUP_GLOB``。
    - **轮转已关停（2026-10-06 用户裁决）**：原先「同日去重 + 保留最近 ``max_backups``
      个自然日」由 common 唯一权威 :func:`rotate_daily_backups` 执行，现按裁决
      「采集历史数据不得删除」整体关停 ⇒ **全部备份长期保留**，``max_backups`` 只影响
      留痕里的原日窗标注（见 :func:`_rotate_intel_backups`）。
    - **诚实失败**：发布后若 ``dest`` 已不在（外部删除/竞争覆盖）返回 None ——
      调用方按「非 None 才算备份成功」决定是否执行 retention（F08 同源不变式）。
    - ``rotate=False``（2026-09-30 24h 审计 P2）：发布**不**立即轮转，把轮转交还
      调用方（:func:`run_intel_db_lifecycle` 在可恢复性校验**之后**执行）。
    """
    src = Path(db_path)
    if not src.exists():
        logger.warning("[intel-db] 备份源不存在: %s", src)
        return None
    bdir = _backup_dir_of(src, backup_dir)
    dest: Path | None = None
    dir_ok = False
    try:
        bdir.mkdir(parents=True, exist_ok=True)
        dir_ok = True
    except OSError as e:
        logger.error("[intel-db] 备份目录创建失败: %s", e)
    if not dir_ok:
        return None
    ts = int(time.time())
    dest = bdir / f"intel_{_intel_backup_day()}_{ts}.sqlite"
    # tmp 名不匹配 _BACKUP_GLOB（intel_*.sqlite）⇒ 半成品永远不会被当正式备份
    tmp = bdir / f"{dest.name}.tmp"
    src_conn: sqlite3.Connection | None = None
    dest_conn: sqlite3.Connection | None = None
    ok = False
    try:
        src_conn = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
        dest_conn = sqlite3.connect(str(tmp))
        src_conn.backup(dest_conn)
        dest_conn.close()  # 先关连接刷盘，再原子发布
        dest_conn = None
        tmp.replace(dest)
        ok = True
    except Exception as e:  # 备份失败不该掀翻批处理（BLE001 已在 ruff ignore 列表）
        logger.error("[intel-db] 备份失败: %s", e)
    finally:
        for c in (dest_conn, src_conn):
            if c is not None:
                with contextlib.suppress(Exception):
                    c.close()
    if not ok:
        # 2026-10-06 用户裁决**不触及**本行: 这里删的是**未发布的失败半成品**
        # (``*.sqlite.tmp``, 不匹配 _BACKUP_GLOB ⇒ 从不是备份、也非历史数据本身),
        # 保留它只会把半截拷贝当残留垃圾堆在备份目录 (钉子
        # test_backup_publishes_atomically_no_partial_residue 正是钉「不得留残片」)。
        with contextlib.suppress(OSError):  # 清理须在句柄关闭之后（Windows 未释放时 unlink 被拒）
            if tmp.exists():
                tmp.unlink()
        return None
    # 陈旧 tmp 清扫：崩溃/断电留下的 intel_*.sqlite.tmp 不占轮转名额但会一直占磁盘
    # （生产实证单次量级 ≈ 备份体积）；实现 = common/atomic_io 唯一权威（与状态库同源）。
    # 同上: 清的是未发布 tmp 半成品, 非已发布备份 ⇒ 在用户裁决保护面之外。
    cleanup_stale_temp_files(bdir, [f"{_BACKUP_GLOB}.tmp"], log=logger)
    # 轮转旧备份（已关停: 只留痕不删; rotate=False 时交由调用方在校验后执行, 见 docstring）
    if rotate:
        keep = max_backups if max_backups > 0 else _DEFAULT_MAX_BACKUPS
        _rotate_intel_backups(bdir, keep=keep, keep_path=dest)
    if not dest.exists():
        logger.error("[intel-db] 备份发布后消失（外部删除/竞争）: %s —— 本轮按失败返回", dest.name)
        return None
    logger.info("[intel-db] 备份完成 → %s", dest)
    return dest


def integrity_check_intel_db(db_path: str | Path) -> dict[str, Any]:
    """``PRAGMA integrity_check`` 只读巡检。返回 ``{"ok", "integrity", "path"[, "error"]}``。"""
    out: dict[str, Any] = {"ok": False, "integrity": "", "path": str(db_path)}
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        cur = conn.cursor()
        cur.execute("PRAGMA integrity_check")
        out["integrity"] = cur.fetchone()[0]
        out["ok"] = out["integrity"] == "ok"
    except Exception as e:  # BLE001 已在 ruff ignore 列表
        out["error"] = str(e)
    finally:
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
    return out


def vacuum_intel_db(db_path: str | Path) -> bool:
    """VACUUM 回收删行空洞（SQLite 删行不还盘）。需排他锁，失败返回 False（不抛）。"""
    conn: sqlite3.Connection | None = None
    ok = False
    try:
        conn = sqlite3.connect(str(db_path))
        # 存储层横切审计 (§7.5 连接面补齐): VACUUM 需排他锁, 在 intel.sqlite
        # (最重共享面, 盘后多写方 + Web 常驻读) 上尤其吃锁。原状只剩 connect 隐式
        # 5s 扛锁 → 拿不到锁即 VACUUM 失败归还 False (静默不回收)。显式对齐
        # §7.5/#5640 口径 30s, 让维护窗能等到读者释放而非直接放弃。
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("VACUUM")
        conn.commit()
        ok = True
    except Exception as e:  # BLE001 已在 ruff ignore 列表
        logger.warning("[intel-db] VACUUM 失败: %s", e)
    finally:
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()
    return ok


def verify_backup_intel_db(db_path: str | Path) -> dict[str, Any]:
    """备份产物最小可恢复性证据（B2，登记项 ⑥ 收口，20260930）：只读 integrity_check。

    与 ``hx_state.db`` 侧 ``DatabaseMaintenance.verify_backup``（R6-05）同源语义的
    intel 简化版：intel 库无版本化关键表契约，取 ``integrity_check`` 单证 —— 它
    恰好覆盖 ``.backup()`` 最现实的失败形态（截断/坏页）。返回
    ``{"ok", "integrity", "path"[, "error"]}``；消费方（run_intel_db_lifecycle）
    以 ``ok`` 参与「有效备份才执行 retention 步」闸（该步自 2026-10-06 起只观测不删，
    详见 :func:`retention_derived_tables`），**不**只看 ``backup_intel_db`` 未报错。
    """
    return integrity_check_intel_db(db_path)


def run_intel_db_lifecycle(
    db_path: str | Path,
    *,
    backup_dir: str | Path | None = None,
    emit: Any | None = None,
    do_vacuum: bool | None = None,
    max_backups: int = _DEFAULT_MAX_BACKUPS,
) -> dict[str, Any]:
    """编排：备份 → 备份校验 → 派生表 retention **观测**（仅**可恢复备份**后）→ integrity 巡检（+ 可选 VACUUM）。

    integrity 失败经 ``emit`` 告警；``emit(category, message)`` 可选（复用引擎告警链）；
    ``do_vacuum`` 缺省读 ``MT_INTEL_DB_VACUUM``。retention 口径见
    :func:`retention_derived_tables`（自 2026-10-06 用户裁决起**一行不删**，只报告
    「若未关停将删 N 行」）；备份失败**或备份可恢复性校验未过**（B2，20260930：
    登记项 ⑥ 收口 —— 「未报错」≠「可恢复」）时记 ``{"skipped": ...}``（本步不删任何行
    是恒真事实，该闸现只决定「本轮是否留观测痕」，接线与次序**零改动**）。
    fail-safe：整体不抛，返回结构化结果供批处理留痕。
    """
    src = Path(db_path)
    result: dict[str, Any] = {"db_path": str(src), "exists": src.exists()}
    if not src.exists():
        result["skipped"] = "db_not_found"
        return result

    backup = backup_intel_db(src, backup_dir, max_backups=max_backups, rotate=False)
    result["backup"] = str(backup) if backup else None

    # R-SL-07（2026-09-28 裁决 A，**已被 2026-10-06 用户裁决取代**）+ B2（20260930）：
    # 派生表 retention 步仅在**备份成功且产物过可恢复性校验**后执行 —— 与 #6580 的
    # F08 不变式同源（无**有效**备份不删数据）；「backup() 未报错」不等于「备份可恢复」。
    # 自 2026-10-06 起该步**一行不删**（只扫描留痕，见 retention_derived_tables）⇒
    # 上面那条「不删数据」是恒真事实，本闸保留原接线（零改动）时语义降级为
    # 「无有效备份 ⇒ 本轮不写观测留痕」。
    # 轮转仍在校验**之后**调用（2026-09-30 24h 审计 P2 的次序不变），但自
    # 2026-10-06 用户裁决起轮转本身已关停（只留痕不删，见 _rotate_intel_backups）。
    backup_effective = False
    verify: dict[str, Any] = {}
    if backup is not None:
        verify = verify_backup_intel_db(backup)
        result["backup_verify"] = verify
        backup_effective = bool(verify.get("ok"))
        if backup_effective:
            keep = max_backups if max_backups > 0 else _DEFAULT_MAX_BACKUPS
            _rotate_intel_backups(_backup_dir_of(src, backup_dir), keep=keep, keep_path=backup)
        else:
            # 2026-10-06 用户裁决: 未过校验的**新份不再清退**(原 backup.unlink())——
            # 「采集历史数据不得删除, 所有模块遵守」; 它仍是本轮历史的一份拷贝,
            # 只是不能充当「有效备份」。原「清退」动机是腾出当日 keeper 槽给同日
            # 旧好份, 而轮转已关停 ⇒ 该动机消失, 保留零代价 (仅占磁盘)。
            # 诚实标记不变: 文件还在 ≠ 有效备份 (B2 同源纪律), 故照旧跳过 retention
            # (该步自 2026-10-06 起只观测不删, 跳过 = 本轮不留观测痕)。
            result["backup_unverified_kept"] = str(backup)
            logger.error(
                "[intel-db] 备份产物未过可恢复性校验 (%s)，按用户裁决 2026-10-06 保留不删"
                "(不计入有效备份)；本轮跳过派生表 retention 观测 (无有效备份不留观测痕)",
                verify.get("error") or verify.get("integrity"),
            )
    if backup_effective:
        result["retention"] = retention_derived_tables(src)
    elif backup is not None:
        result["retention"] = {"skipped": "backup_verify_failed_no_retention"}
    else:
        result["retention"] = {"skipped": "backup_failed_no_retention"}
        logger.error("[intel-db] 备份失败, 本轮跳过派生表 retention 观测 (无有效备份不留观测痕)")

    integrity = integrity_check_intel_db(src)
    result["integrity"] = integrity
    if not integrity.get("ok") and emit is not None:
        with contextlib.suppress(Exception):
            emit(
                "intel_db",
                f"intel.sqlite integrity_check 未通过: {integrity.get('integrity') or integrity.get('error')}",
            )

    vacuum_on = _vacuum_enabled() if do_vacuum is None else do_vacuum
    if vacuum_on:
        result["vacuum"] = vacuum_intel_db(src)

    logger.info(
        "[intel-db] 生命周期治理: backup=%s integrity_ok=%s vacuum=%s retention=%s",
        result["backup"],
        integrity.get("ok"),
        result.get("vacuum"),
        result.get("retention"),
    )
    return result


__all__ = [
    "backup_intel_db",
    "derived_retention_days",
    "integrity_check_intel_db",
    "retention_derived_tables",
    "retention_horizon_trading_days",
    "run_intel_db_lifecycle",
    "vacuum_intel_db",
    "verify_backup_intel_db",
]
