"""intel 心跳写入统一 helper —— 收敛各写入方各写各的 JSON 形状 (AR-01② / CI SPEC R10).

历史: 心跳 JSON 由 ~14 处写入方各自拼 dict + 各自决定 ts 时区口径/写入方式
(有的原子写、有的裸 write_text), 已经踩过的坑:
- ebb_compare 裸时间戳 (naive ts) 曾让 watchdog 相减 TypeError 静默死 (2026-08-27);
- 部分写入方缺 date 字段把 watchdog 日更批的「当日未运行」校验抹死 (2026-08-25);
- 裸 write_text 半截文件被 watchdog 误判「心跳文件损坏」。

收敛口径 (本模块唯一权威):
- ts 一律 aware ISO (naive 入参按 CN_TZ 补齐), 缺省取当前时刻;
- date 一律 ISO (YYYY-MM-DD), 缺省取 ts 的日期 (日更批「当日未运行」校验依赖);
- 原子写 (临时文件 + os.replace), 防读侧撞上半截 JSON;
- 目录解析: 显式 data_dir 优先 (生产走 cfg.data_dir, 测试走 tmp), 缺省回退
  MT_INTEL_DATA_DIR / 仓库 my_trader/data (与 intel_batch_watchdog 同口径)。
"""

from __future__ import annotations

import json
import os
from datetime import date as _date
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ, as_cn
from my_trader_pkg.env_utils import env_str_raw


#: 心跳子目录名（**单一权威家**：写侧 ``write_heartbeat`` 与目录解析
#: ``heartbeat_dir()``（读写两侧共用的唯一入口）用本常量；``config.py`` 的
#: ``heartbeat_dir`` 属性亦引它。读侧注（20261003 审计 B01-C03 修订「共用」失真
#: 表述）：#7005 后生产读路径已内联单次心跳快照 —— ``source_registry.batch_key_fields``
#: 经 ``read_recorded_heartbeat`` 组装观测字段；``source_registry.read_recorded_batch_key``
#: 仅剩测试消费，不再是活跃的生产共用方。
#:
#: 收口现状（2026-09-30 独立复核 + 逐处修正后）：已改走 ``heartbeat_dir()`` 的有
#: ``intel_batch_watchdog`` / ``task_health_sentinel`` / ``auction_snapshot_worker`` /
#: ``fullmarket_auction_snapshot`` / ``download_intel_tick_history`` 五处；**仍遗留**
#: ``run_hft_engine.py``（引擎 ready 目录，跨层不强行单源）与 ``stack_watchdog``
#: （若存在同名硬编码）。遗留处若与心跳目录同名，改目录名会让读侧**静默恒 None →
#: 恒无记录**（假信号，不报错）——故改 ``HEARTBEAT_SUBDIR`` 前必须先清这四处。
HEARTBEAT_SUBDIR = "heartbeat"


def degrade_reason_summary(text: str, limit: int = 160) -> str:
    """降级/失败原因的单行摘要（**唯一实现**，冰川池整改 E-04 / E-10 共用）。

    看门狗终态告警与产出哨兵的合法降级分类都只带摘要，不拼堆栈或整段 JSON：
    折叠全部空白为单个空格；超过 ``limit`` 时截到 ``limit - 1`` 字并补「…」，
    结果长度恒 ≤ ``limit``。``None`` / 空串返回空串。
    """
    flat = " ".join(str(text or "").split())
    if len(flat) <= limit:
        return flat
    return flat[: max(limit - 1, 0)] + "…"


def heartbeat_dir(data_dir: Path | str | None = None) -> Path:
    """心跳目录解析**唯一入口**：显式 ``data_dir`` 优先，缺省回退 ``_default_data_dir()``。

    读写两侧都经本函数 ⇒ 修掉「``write_heartbeat(data_dir=None)`` 是官方缺省回退、
    而读侧传 ``None`` 抛 ``TypeError``」的宽容度不对称。
    """
    base = Path(data_dir) if data_dir is not None else _default_data_dir()
    return base / HEARTBEAT_SUBDIR


def _default_data_dir() -> Path:
    # env 直读走 env_utils (棘轮 code_debt_env_bypass); 与 watchdog 同口径
    raw = env_str_raw("MT_INTEL_DATA_DIR").strip()
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parents[2] / "data" / "intel"


def write_heartbeat(
    key: str,
    *,
    data_dir: Path | None = None,
    ts: datetime | str | None = None,
    date: _date | datetime | str | None = None,
    **kw: Any,
) -> Path:
    """写 ``<data_dir>/heartbeat/<key>.json`` (原子替换), 返回落盘路径.

    首参名取 `key` 而非 `batch`: 部分写入方载荷自带 ``batch`` 字段
    (run_batch 通用尾), 首参叫 batch 会撞 kw 名。

    ``ts`` 可为 datetime 或 ISO 字符串 (naive 一律按 CN_TZ 补齐为 aware,
    字符串形态已 aware 则原样保留); ``ts``/``date`` 缺省时取当前时刻;
    ``kw`` 原样并入载荷 (批次自有字段)。
    """
    base = Path(data_dir) if data_dir is not None else _default_data_dir()
    hb_dir = heartbeat_dir(base)
    hb_dir.mkdir(parents=True, exist_ok=True)
    # 一律 CN_TZ aware 现时 (棘轮 code_debt_naive_datetime: 禁 datetime.now()
    # 裸调); naive 入参按 CN_TZ 补齐
    if ts is None:
        now = datetime.now(tz=CN_TZ)
    elif isinstance(ts, str):
        try:
            parsed = datetime.fromisoformat(ts)
        except ValueError:
            parsed = datetime.now(tz=CN_TZ)
        now = parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=CN_TZ)
    else:
        now = ts if ts.tzinfo is not None else ts.replace(tzinfo=CN_TZ)
    if date is None:
        # Project the same instant onto the CN business calendar. Keep the
        # original aware timestamp offset for provenance; explicit historical
        # dates below remain caller-owned.
        date_s = as_cn(now).date().isoformat()
    elif isinstance(date, datetime):
        # datetime 是 _date 子类须先判: 否则带时间的 isoformat 混进 date 字段,
        # watchdog「当日未运行」校验 (date 字段对比) 恒 mismatch 误报
        date_s = date.date().isoformat()
    elif isinstance(date, _date):
        date_s = date.isoformat()
    else:
        date_s = str(date)
    payload: dict[str, Any] = dict(kw)
    # 行情输入心跳的血缘字段由调用方显式提供；缺失时保留 null，
    # 让监控侧能够区分“未接入 pack”与“字段被静默丢弃”。
    if key == "market_input":
        for lineage_key in (
            "run_id",
            "pack_id",
            "provider_instance_id",
            "producer_run_id",
        ):
            payload.setdefault(lineage_key, None)
    payload["ts"] = now.isoformat()
    payload["date"] = date_s
    target = hb_dir / f"{key}.json"
    # R2-B1: tmp 名带 pid —— 双实例并发写同 key (计划任务补跑与手工重跑重叠)
    # 时各自持有独立 tmp, 防交叠写坏 JSON / os.replace 抛 FileNotFoundError
    # (mc/config.py 同款配方)
    tmp = hb_dir / f".{key}.json.tmp.{os.getpid()}"
    tmp.write_text(json.dumps(payload, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    os.replace(tmp, target)
    return target
