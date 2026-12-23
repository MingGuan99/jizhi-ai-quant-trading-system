"""竞价快照落盘 worker (P4 第一刀 / v8 §12 路线⑥) — 层 B 数据积累启动.

9:14-9:26 每 3 秒对监控池清单拉竞价快照 (xtquant get_full_tick 轮询),
逐条落 Parquet (data/intel/auction/YYYYMMDD.parquet). 双职:
- 层 B 竞价数据积累 (6 个月时钟开始计时, v8 总裁决);
- K1 盲区探针: 记录竞价期快照字段可用性 (匹配价/五档是否推送 —
  v8 附录 B 盲区 1 的实测数据源).

dry-run: 只读行情落盘, 不产生任何订单. 清单来源 =
data/intel/auction_watch_YYYYMMDD_HHMM.json 版本化链 (preopen 07:30 /
preauction 09:15 批生成), 按「当时可得」as-of 取 (time_axis.get_watch_asof):
窗口内 09:15 版落盘即自动并入, 保证采集面覆盖 D1 决策面。
启动时无清单**不再早退** (2026-09-13): preopen 批无重试, 整批失败日连 07:30 版
都缺, 而 09:15 版仍可能在窗口内落盘 —— 窗口内等待并接入; 全程未得清单则不写
心跳 (留 watchdog 按「过起跑点无心跳」告警), 无清单不是错误 (rc=0)。

用法: python scripts/auction_snapshot_worker.py [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any

logger = logging.getLogger("auction_worker")

_ROOT = Path(__file__).resolve().parents[1]
_PY = _ROOT / "my_trader_pkg"
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
from my_trader_pkg.common.logging_setup import ensure_basic_logging  # noqa: E402
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn

_DATA_DIR = _ROOT / "data" / "intel"
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir  # noqa: E402

# ED-G01 / AR-03 收口 (2026-09-22): 单飞 O_EXCL pid 锁统一走共享原语
# my_trader_pkg/common/singleflight_lock.py（唯一定义点）。
from my_trader_pkg.common.singleflight_lock import SingleFlightPidLock  # noqa: E402
from my_trader_pkg.intel.trading_day_gate import intraday_skip_reason  # noqa: E402


def _data_dir() -> Path:
    """intel 数据目录 (尊重 MT_INTEL_DATA_DIR, 与 IntelConfig.from_env 同口径).

    多实例/worktree 部署时落盘与决策端读写必须指向同一目录, 否则 D1 永远
    no_auction_snapshots (2026-08-21 审计).
    """
    from my_trader_pkg.intel.config import (
        assert_intel_data_dir_outside_release_tree,
        default_intel_data_dir,
        is_release_tree,
    )

    raw = os.environ.get("MT_INTEL_DATA_DIR", "").strip()
    if raw:
        data_dir = Path(raw)
    else:
        # L2-06 裁决: 发行树缺 env 回落 STATE 布局, 不写安装树 (开发树仍为 _DATA_DIR)
        data_dir = default_intel_data_dir(_ROOT) if is_release_tree(_ROOT) else _DATA_DIR
    assert_intel_data_dir_outside_release_tree(data_dir, _ROOT)
    return data_dir


_START = _dt.time(9, 14)
_START_DEADLINE = _dt.time(9, 14, 30)
_END = _dt.time(9, 26)
_INTERVAL_SEC = 3


def _as_cn_now(value: _dt.datetime) -> _dt.datetime:
    """将注入的时钟归一到北京时间，避免主机时区改变业务窗口。"""
    from my_trader_pkg.common.tz_utils import parse_iso_cn

    current = parse_iso_cn(value.isoformat())
    if current is None:  # pragma: no cover - datetime.isoformat() 不应不可解析
        raise ValueError(f"无效时钟值: {value!r}")
    return current


def _window_time(d: _dt.date, clock: _dt.time) -> _dt.datetime:
    from my_trader_pkg.common.tz_utils import CN_TZ

    return _dt.datetime.combine(d, clock, tzinfo=CN_TZ)


def load_watch(d: _dt.date, as_of: _dt.datetime | None = None) -> list[dict[str, Any]] | None:
    """竞价监控清单 (as-of 快照链, 采集 SPEC §12.3): 取 available_at ≤ as_of
    的最新版本.

    返回三态 (调用方须区分, 见 run_worker 刷新点):
    - ``None`` = **不可得**（无 ≤as_of 的版本 / 扫描或读取失败）→ 调用方保持既有口径;
    - ``[]`` = 版本存在但清单为空（**权威空**）→ 调用方应清空;
    - ``[entries]`` = 正常清单。

    任何异常一律在函数内兜底为 ``None`` 并留痕警告 —— 本函数在采样窗口内
    每轮被调用 (09:14-09:26)，异常冒泡会连当日已采数据一起丢掉 (落盘在
    循环之后)。

    as_of 缺省 = 采样窗口起点 (_START)。实盘由计划任务 09:14 触发, 那一刻
    09:15 版尚未落盘 (实测 09:15:02–09:16:02), 缺省口径取到 07:30 版 —— 与
    旧 ``latest_watch`` 行为一致, 不引入「启动即空」。窗口内 09:15 版落盘后
    由 ``run_worker`` 按当前时刻刷新并入: 采集面必须覆盖决策面, 否则 D1
    (``decision._D1_ASOF_MOMENT`` = 09:25, 读 09:15 版) 对 09:15 独有的票
    取不到价 → skipped「行情缺失」静默漏判 (生产实证: d1_20260909.json 的
    skipped 10/10 全为「行情缺失」, 恰为 09:15 版全集)。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.time_axis import get_watch_payload_asof

    ts = as_of if as_of is not None else _dt.datetime.combine(d, _START, tzinfo=CN_TZ)
    try:
        payload = get_watch_payload_asof(IntelConfig(data_dir=_data_dir()), d, ts)
    except Exception as exc:
        logger.warning("竞价监控清单扫描失败 (按不可得处理, 不中断采样): %s", exc)
        return None
    if payload is None:
        return None
    if not isinstance(payload, dict):
        logger.warning("竞价监控清单数据库 payload 形状异常 (顶层非 dict)")
        return None
    entries = payload.get("entries", [])
    return list(entries) if isinstance(entries, list) else None


def _tick_get(tick: Any, key: str, default: Any = None) -> Any:
    """tick 字段双形态读取: xtquant get_full_tick 实返 dict (2026-08-20 K1
    探针实证), 测试桩可能给属性对象 — getattr 对 dict 恒返默认值 (曾致
    380 行快照字段全 None 的事故根因)."""
    if isinstance(tick, dict):
        return tick.get(key, default)
    return getattr(tick, key, default)


class FetchErrors:
    """取数调用失败计数 (2026-11-24 竞价空采事故).

    旧实现把 ``get_full_tick`` 抛出的一切异常吞成「该票无数据」, 行情服务连不上时
    worker 照样落 ``rows=0`` 的新鲜心跳、rc=0, 11-13 起连续空采无人察觉。这里只记
    **调用本身抛错** (连接失败等); 返回里没有该票属于「无数据」, 不计入。
    """

    def __init__(self) -> None:
        self.count = 0
        self.first: str | None = None
        self.last: str | None = None

    def record(self, exc: BaseException) -> None:
        msg = f"{type(exc).__name__}: {exc}"[:300]
        self.count += 1
        if self.first is None:
            self.first = msg
            logger.error("竞价快照取数失败 (首次, 后续同类只计数): %s", msg)
        self.last = msg


def snapshot_one(
    xtdata: Any, code: str, now: _dt.datetime, errors: FetchErrors | None = None
) -> dict[str, Any]:
    """单标的一次快照 (字段齐则全收, 缺字段置 None — 探针统计口径).

    ``get_full_tick`` 调用抛错记入 ``errors`` (若提供) 并返回空; 返回结果里没有
    该票视为无数据, 同样返回空但不计错。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    sym = route_plain_to_xt_symbol(code)
    if not sym:
        return {}
    try:
        ticks = xtdata.get_full_tick([sym])
    except Exception as exc:
        if errors is not None:
            errors.record(exc)
        return {}
    try:
        tick = ticks[sym]
    except (KeyError, TypeError, IndexError):
        return {}
    bid = _tick_get(tick, "bidPrice") or [None] * 5
    ask = _tick_get(tick, "askPrice") or [None] * 5
    bid_vol = _tick_get(tick, "bidVol") or [None] * 5
    ask_vol = _tick_get(tick, "askVol") or [None] * 5
    return {
        "ts": now.isoformat(),
        "code": code,
        # tick 自带 timetag (行情源时间基准, K2 延迟实测同源) 与 lastClose
        # (竞价涨幅分母, D1 判定免再查日线)
        "tick_timetag": _tick_get(tick, "timetag"),
        "last_price": _tick_get(tick, "lastPrice"),
        "last_close": _tick_get(tick, "lastClose"),
        "open": _tick_get(tick, "open"),
        "high": _tick_get(tick, "high"),
        "low": _tick_get(tick, "low"),
        "volume": _tick_get(tick, "volume"),
        "pvolume": _tick_get(tick, "pvolume"),
        "amount": _tick_get(tick, "amount"),
        "stock_status": _tick_get(tick, "stockStatus"),
        "bid1_price": bid[0],
        "ask1_price": ask[0],
        "bid1_vol": bid_vol[0],
        "ask1_vol": ask_vol[0],
    }


_LOCK_STALE_S = (
    300.0  # mtime 龄闸: pid 判活不可得/缺失时的兜底残锁判定 (原内联 300, ED-G01 提为常量)
)


def _acquire_write_lock(lock_path: Path, wait_sec: float = 30.0) -> int | None:
    """竞价快照写锁 (O_EXCL 创建): 并发实例 (计划 + 人工补跑) 串行化读-合并-写.

    锁文件内写持有者 pid; 持有者已死 (mtime > 5 分钟) 视为陈旧锁打破重试;
    等待超时返回 None (调用方跳过落盘并留痕, 当日数据可由次日人工补跑恢复)。

    ED-G01 / AR-03 收口 (2026-09-22): O_EXCL 占坑 / 破锁 / 属主自证释放委托
    共享原语 ``common/singleflight_lock``; 判活谓词 (LV-B7-07 pid 单源 + mtime
    龄闸兜底) 保留本模块，参数 (wait_sec=30 / poll 0.5 / stale 300) 零变化。
    """
    sf = SingleFlightPidLock(lock_path, owner_content="pid", logger=logging.getLogger(__name__))

    def _holder_dead() -> bool:
        # LV-B7-07 (2026-09-16 并发与判活专项): 锁内 pid 写了从不读 —— 判死
        # 只看 mtime>300s, 崩溃遗留的锁会把同日补跑挡满 wait_sec=30s 后放弃
        # 落盘。读 pid 用 proc_util.pid_alive 单源即时判死: 死 → unlink 重试;
        # 判活不可得/pid 缺失 (预留窗口) → 保守按活走原 mtime 龄闸。
        dead = False
        try:
            content = lock_path.read_text(encoding="ascii").strip()
            if content.isdigit() and int(content) > 0:
                from my_trader_pkg.common.proc_util import pid_alive

                dead = not pid_alive(int(content))
        except (OSError, ValueError, ImportError):
            dead = False
        if not dead:
            try:
                if time.time() - lock_path.stat().st_mtime > _LOCK_STALE_S:
                    dead = True
            except OSError:
                # stat 失败按「锁龄无法确认」处理, 继续按活等待 (mtime 龄闸兜底)
                logging.getLogger(__name__).debug("锁龄 stat 失败, 按活等待", exc_info=True)
        return dead

    return sf.acquire_blocking(
        wait_s=wait_sec,
        poll_s=0.5,
        holder_dead=_holder_dead,
        clock=time.monotonic,
        # 破锁成功立即重试 (原实现 unlink 成功即 continue, 不做超时判定)
        retry_immediately_after_break=True,
    )


def _release_write_lock(lock_fd: int, lock_path: Path) -> None:
    # LV-B7-03 属主自证（委托共享原语）—— 本实例被判死破锁后、新持有者已重建
    # 锁时, 迟到的 release 不得删掉新锁。锁内容为纯 pid, 读回比对; 读不回/
    # 不匹配一律不删 (mtime 龄闸会兜底清理)。
    SingleFlightPidLock(lock_path, owner_content="pid", logger=logging.getLogger(__name__)).release(
        lock_fd
    )


def _resolve_xtquant_import_wait(max_wait_sec: float | None) -> float:
    """生产默认 240s; 单测默认 0 (Linux 无 xtquant, 空转会挂死 L3)."""
    if max_wait_sec is not None:
        return max_wait_sec
    raw = os.environ.get("XTQUANT_IMPORT_MAX_WAIT", "").strip()
    if raw:
        return float(raw)
    if os.environ.get("PYTEST_CURRENT_TEST"):
        return 0.0
    return 240.0


def _import_xtdata_with_retry(max_wait_sec: float | None = None, interval_sec: float = 10.0) -> Any:
    """xtquant 导入带退避重试 (2026-08-25 事故).

    计划任务 9:14 启动本 worker 时, 若并发会话恰在对共享 .venv 做
    uv sync/重装 (site-packages 半写), xtquant 会瞬时 ModuleNotFoundError
    —— sync 完成后 import 即恢复. 任务触发点到竞价窗口 (9:15) 之间
    留有缓冲, 重试最长 max_wait_sec 兜住分钟级 sync 窗口, 仍保留 8 分钟
    以上采样窗; 重试耗尽才让异常按旧路径落 error log 退出.

    单测 / L3 在 Linux 上没有 xtquant. 默认 ``max_wait_sec=None`` 时若
    已在 pytest 进程 (``PYTEST_CURRENT_TEST``) 则等 0 秒立刻上抛, 避免
    sleep 被打桩后 tight-loop 刷 240s 日志把全量套件拖死. 重试钉子必须
    显式传 ``max_wait_sec``. 生产计划任务不受影响.
    """
    max_wait_sec = _resolve_xtquant_import_wait(max_wait_sec)
    deadline = time.monotonic() + max_wait_sec
    while True:
        try:
            from xtquant import xtdata as _xt

            return _xt
        except ImportError:
            if time.monotonic() >= deadline:
                raise
            logger.warning(
                "xtquant 导入失败 (venv 可能正被 uv sync 半写), %.0fs 后重试",
                interval_sec,
            )
            time.sleep(interval_sec)


def _write_skip_heartbeat(d: _dt.date, reason: str) -> None:
    """非交易日跳过心跳 (2026-10-06 普查 #4 形态 A).

    与 parquet 落盘段同款载荷 + ``skipped`` 判据词 (与 ``run_batch`` 入口闸同词),
    使「假日跑过并判定不适用」与「当天根本没跑」在 watchdog 侧可分 (假日「当日未运行」
    误报是 2026-08-25 midpool_review 同型已知坑)。
    """
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.source_registry import batch_key_fields

    write_heartbeat(
        "auction",
        data_dir=_data_dir(),
        date=d,
        rows=0,
        ok=True,
        note="non_trading_day",
        skipped="non_trading_day",
        trading_day=False,
        reason=reason,
        **batch_key_fields("auction", _data_dir(), today=d),
    )


def _write_window_skip_heartbeat(d: _dt.date, *, note: str, reason: str) -> None:
    """记录迟到/错过窗口的可观测终态，不触发行情或清单读取。"""
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.source_registry import batch_key_fields

    write_heartbeat(
        "auction",
        data_dir=_data_dir(),
        date=d,
        rows=0,
        ok=True,
        note=note,
        skipped=reason,
        trading_day=True,
        reason=reason,
        **batch_key_fields("auction", _data_dir(), today=d),
    )


def run_worker(d: _dt.date, *, xtdata: Any = None, now_fn: Any = None) -> dict[str, Any]:
    # 交易日闸 (2026-10-06 普查 #4 形态 A: 入口零守卫 ⇒ 假日落「假日日期 + 陈旧行情」):
    # auction/ 是**逐日积累的竞价历史资产** (retention.py 明示禁删) ⇒ 假日写入即永久
    # 污染回测底座, 只能**事前**停写。权威 = trading_day_gate.intraday_skip_reason
    # (单源 trading_session.is_trading_day, 无第二套日历)。
    # 生产只读实证: auction/20261001|1002|1005|1006.parquet 的 tick_timetag 全为
    # 20260930 (节前最后交易日) —— 正是「假日日期 + 陈旧行情」。
    # 闸在**采样之前**: 非交易日不触 xtquant、不采集、不落 parquet, 只落 skip 心跳
    # (可见留痕, 不静默)。
    reason = intraday_skip_reason(d)
    if reason:
        _write_skip_heartbeat(d, reason)
        logger.warning("非交易日, 竞价快照不采集不落盘: %s", reason)
        return {"ok": True, "rows": 0, "codes": 0, "field_hits": {}, "note": "non_trading_day"}
    from my_trader_pkg.common.tz_utils import now_cn

    now_fn = now_fn or now_cn
    initial_now = _as_cn_now(now_fn())
    window_start = _window_time(d, _START)
    window_end = _window_time(d, _END)
    start_deadline = _window_time(d, _START_DEADLINE)
    if initial_now > start_deadline and initial_now < window_end:
        _write_window_skip_heartbeat(d, note="late_start_skipped", reason="late_start")
        logger.warning("超过竞价快照启动截止点 %s, 跳过本次采集: %s", _START_DEADLINE, initial_now)
        return {"ok": True, "rows": 0, "codes": 0, "field_hits": {}, "note": "late_start_skipped"}
    if initial_now >= window_end:
        _write_window_skip_heartbeat(d, note="window_missed", reason="window_missed")
        logger.warning("竞价快照窗口已结束, 跳过本次采集: %s", initial_now)
        return {"ok": True, "rows": 0, "codes": 0, "field_hits": {}, "note": "window_missed"}
    entries = load_watch(d)
    saw_watch = bool(entries)
    if entries is None:
        # 不可得**不早退** (2026-09-13): preopen 批无重试 (_RETRY_ONCE_BATCHES 仅含
        # preauction), 批前段失败日连 07:30 版都缺失; 而 preauction 批的 09:15 版仍
        # 可能在窗口内落盘 —— 旧行为在此 early-return, 即使 09:15 版随后出现也无
        # 人采 (D1 当日决策域全损, 与 as-of 修复同型)。改为窗口内持续刷新接入;
        # 全程未得清单 → 不写心跳 (见函数末), 让 watchdog 按「过起跑点仍无心跳」
        # 告警, 而不是用 rows=0 的新鲜心跳伪装成已跑。
        logger.warning(
            "启动时监控清单不可得 (auction_watch_%s_HHMM.json 缺失或读失败), 窗口内等待落盘",
            d.strftime("%Y%m%d"),
        )
    elif not entries:
        # 权威空: 版本在但当日无监控票 —— 正常收口, 非故障 (仍在窗口内观察后续版本)
        logger.info(
            "启动时监控清单为空 (当日无监控票): auction_watch_%s_HHMM.json",
            d.strftime("%Y%m%d"),
        )
    if xtdata is None:
        # 导入前置 (与有清单日同构): 无清单日也会走到这里。导入失败保持 rc=1
        # (fail-noisy, 与原行为一致), 不降级为静默 —— xtquant 不可用是根依赖故障,
        # 该由哨兵/bat 接住 (2026-09-13 审计 P2-1 的设计取舍, 取 fail-noisy 侧)。
        xt = _import_xtdata_with_retry()
    else:
        xt = xtdata
    codes = [e["code"] for e in (entries or []) if e.get("code")]
    rows: list[dict[str, Any]] = []
    field_hits: dict[str, int] = {}
    errors = FetchErrors()
    attempts = 0
    # 计划任务 9:14 触发; 以业务日的绝对 09:26 作为窗口硬边界，不能因进程
    # 启动延迟而把「启动后 720 秒」误当成窗口结束点。
    now = initial_now
    while True:
        if now >= window_end:
            break
        if now < window_start:
            time.sleep(1)
            now = _as_cn_now(now_fn())
            continue
        # 窗口内刷新清单 (2026-09-13): 启动时只可能读到 07:30 版 (preauction 批的
        # 09:15 版实测 09:15:02–09:16:02 才落盘)。未刷新则采集面缺 D1 决策票 ——
        # D1 按 _D1_ASOF_MOMENT (09:25) 读 09:15 版, 两版票集在生产上确有差异。
        # 三态分流: None=不可得(扫描/读失败, 已由 load_watch 兜底留痕) → 保持既有
        # codes 继续采样; []=权威空(当日无监控票) → 清空; 非空 → 更新。
        refreshed = load_watch(d, now)
        if refreshed is not None:
            codes = [e["code"] for e in refreshed if e.get("code")]
            saw_watch = True
        for code in codes:
            attempts += 1
            row = snapshot_one(xt, code, now, errors)
            if not row:
                continue
            rows.append(row)
            for k, v in row.items():
                if v is not None:
                    field_hits[k] = field_hits.get(k, 0) + 1
        time.sleep(_INTERVAL_SEC)
        now = _as_cn_now(now_fn())
    if rows:
        import pandas as pd

        out_dir = _data_dir() / "auction"
        out_dir.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(rows)
        out_path = out_dir / f"{d.strftime('%Y%m%d')}.parquet"
        lock_path = out_dir / f"{d.strftime('%Y%m%d')}.lock"
        lock_fd = _acquire_write_lock(lock_path)
        if lock_fd is None:
            logger.warning(
                "竞价快照写锁等待超时, 本轮 %d 行并入失败 (次日人工补跑可恢复)", len(rows)
            )
        else:
            try:
                # 合并写 (24h 审计 R5): 旧实现整文件覆盖 —— 同日二次运行 (人工补跑
                # 与 9:14 计划实例双开/误双开) 时第二实例抹掉第一实例前半段快照.
                # 已有文件读出合并 + (ts, code) 去重; 旧文件损坏则降级覆盖写留痕.
                if out_path.exists():
                    try:
                        prev = pd.read_parquet(out_path)
                        df = pd.concat([prev, df], ignore_index=True)
                        df = df.drop_duplicates(subset=["ts", "code"], keep="last")
                    except Exception as e:
                        logger.warning("既有竞价快照损坏, 降级覆盖写 (%s): %s", out_path.name, e)
                # 原子落盘: tmp + os.replace —— 读者 (decision.py 读快照) 永不
                # 撞半写文件; 锁内串行化保证合并读-改-写无 TOCTOU 互踩
                # (2026-08-21 审计 H5)。
                tmp_path = out_dir / f"{d.strftime('%Y%m%d')}.parquet.tmp.{os.getpid()}"
                df.to_parquet(tmp_path, index=False)
                os.replace(tmp_path, out_path)
            finally:
                _release_write_lock(lock_fd, lock_path)
    # 全程零行且有取数调用抛错 = 行情服务不可用, 不是「当日无数据」: 判失败 (rc=1),
    # 心跳带错误, 不能再以 rows=0 的新鲜心跳伪装成已跑 (2026-11-24 事故)。
    fetch_failed = not rows and errors.count > 0
    # 三件套心跳: ts + date (watchdog 按 date 校验「当日已跑」)。
    # 全程未得清单 (saw_watch 为假) → 不写: watchdog 会按「过起跑点仍无心跳」
    # 告警, 这才是「preopen 整批失败」应有的可见性; 若写 rows=0 的新鲜心跳,
    # 会把空转伪装成已跑, 人工与哨兵都被蒙过。
    if saw_watch:
        from my_trader_pkg.intel.heartbeat import heartbeat_dir
        from my_trader_pkg.intel.source_registry import batch_key_fields

        hb_dir = heartbeat_dir(_data_dir())
        hb_dir.mkdir(parents=True, exist_ok=True)
        (hb_dir / "auction.json").write_text(
            json.dumps(
                {
                    "ts": _as_cn_now(now).isoformat(),
                    "date": d.isoformat(),
                    "rows": len(rows),
                    "ok": not fetch_failed,
                    "fetch_attempts": attempts,
                    "fetch_errors": errors.count,
                    "last_error": errors.last,
                    **batch_key_fields("auction", _data_dir(), today=d),
                },
                ensure_ascii=False,
                allow_nan=False,
            ),
            encoding="utf-8",
        )
    result: dict[str, Any] = {
        "ok": not fetch_failed,
        "rows": len(rows),
        "codes": len(codes),
        "field_hits": field_hits,
        "fetch_attempts": attempts,
        "fetch_errors": errors.count,
    }
    if fetch_failed:
        result["note"] = "xtquant_fetch_failed"
        result["error"] = errors.last
    elif not saw_watch:
        result["note"] = "no_watch_list"
    return result


def _log_dir() -> Path:
    return runtime_log_dir(root=_ROOT)


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3 漏网入口）
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(levelname)s %(name)s %(message)s", datefmt=None
    )
    d = _dt.datetime.strptime(args.date, "%Y%m%d").date() if args.date else _project_now_cn().date()
    try:
        result = run_worker(d)
    except Exception:
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件,
        # 否则静默失败无从排障 (2026-08-20 首跑事故教训)
        import traceback

        log_dir = _log_dir()
        log_dir.mkdir(parents=True, exist_ok=True)
        with (log_dir / "auction_worker_error.log").open("a", encoding="utf-8") as f:
            f.write(f"--- {_project_now_cn().isoformat()} ---\n")
            f.write(traceback.format_exc())
        return 1
    logger.info("竞价快照落盘: %s", {k: v for k, v in result.items() if k != "field_hits"})
    if not result["ok"]:
        # pythonw 下 stderr 被吞: 失败终态同样自落文件, 与崩溃 traceback 同一处可查
        log_dir = _log_dir()
        log_dir.mkdir(parents=True, exist_ok=True)
        with (log_dir / "auction_worker_error.log").open("a", encoding="utf-8") as f:
            f.write(
                f"--- {_project_now_cn().isoformat()} --- {result.get('note')}: "
                f"fetch_errors={result.get('fetch_errors')} "
                f"attempts={result.get('fetch_attempts')} error={result.get('error')}\n"
            )
    if result.get("field_hits"):
        logger.info("K1 探针字段可用性: %s", result["field_hits"])
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["load_watch", "run_worker", "snapshot_one"]
