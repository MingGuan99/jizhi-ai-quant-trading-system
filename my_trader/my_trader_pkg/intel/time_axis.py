"""回测时间轴 — 批次数据窗口 / 确定性排序 / as-of 快照链 (SPEC §9.6 / §12.3).

单一权威: 批次生效时刻与窗口参照批次全部取自 source_registry
(BATCH_EFFECTIVE / BATCH_WINDOWS), 本模块只做「上一 run 语义」的日期位移
(afterclose 参照批的生效时刻落在 biz_date 的上一交易日) 与时刻运算, 不复制批次表。

语义约定:
- 窗口左开右闭 (start, end] —— 同一文档不进多批 (§9.6 跨批消歧);
- 返回 datetime 一律带 CN_TZ (CST 语义, 时区权威 tz_utils.CN_TZ);
- published_at 缺失 → publish_date 天级兜底 (当日 00:00, 近似口径标注);
- 双时戳全缺 → 保留并标注, 由调用方决定口径;
- live 窗口起点 = 上一 live run 时刻, 静态不可得 → 由调用方传 prev_live_at;
- 盘中快照 as-of 版本化: auction_watch_{YYYYMMDD}_{HHMM}.json,
  HHMM 部分即 available_at (生成批生效时刻), 旧截面保留 (§12.3).
"""

from __future__ import annotations

import logging

from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Iterable

from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.time_axis")


class PoolSnapshotReadError(RuntimeError):
    """池快照封存链**读取失败/完整性失败**，必须与「该时点确实无截面」区分开。

    2026-10-15（PIT 读取可信性）：``get_pool_asof`` 的读侧原来把
    「DB 打不开 / 查询失败」与「封存数量或 payload 摘要不匹配」统一折叠成 ``[]``
    —— 与「确实无 ≤ts 快照」**在返回值上同形**，唯一区分只是一条 warning 日志。
    后果：损坏或被篡改的快照会被消费方读成「该时点无截面」而**静默放行**，
    与「可信、可复现」直接冲突。

    契约：``read_state`` ∈ ``{"unreadable", "integrity_failed", "ledger_failed"}``；
    「无截面」仍返回 ``[]``（不改），只有上面三类故障才抛本异常。
    """

    def __init__(self, read_state: str, detail: str) -> None:
        super().__init__(detail)
        self.read_state = read_state
        self.detail = detail


from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE, BATCH_WINDOWS

# filter_by_window 的就地标注键 (调用方据此决定口径):
TS_DAY_FALLBACK = "_ts_day_fallback"  # 仅 publish_date 天级兜底 (近似口径)
TS_MISSING = "_ts_missing"  # published_at / publish_date 双缺


def effective_time(batch: str) -> str:
    """批次生效时刻 ("07:30"/"09:15"/"15:45"); 未知名 batch 抛 ValueError.

    live 无静态生效时刻 (每次 run 的墙钟时刻), 同样抛 ValueError.
    """
    try:
        return BATCH_EFFECTIVE[batch]
    except KeyError:
        raise ValueError(f"未知批次: {batch!r} (已知: {sorted(BATCH_EFFECTIVE)})") from None


def _hhmm(value: str) -> tuple[int, int]:
    """HH:MM → (h, m); 格式非法抛 ValueError (fail-visible)."""
    try:
        h, m = str(value).split(":")
        hh, mm = int(h), int(m)
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError
        return hh, mm
    except (ValueError, AttributeError):
        raise ValueError(f"生效时刻格式错误: {value!r} (应为 HH:MM)") from None


def _combine(d: date, hhmm: str) -> datetime:
    """date + HH:MM → CN_TZ aware datetime."""
    h, m = _hhmm(hhmm)
    return datetime.combine(d, time(h, m), tzinfo=CN_TZ)


def normalize_as_of(value: str) -> str:
    """时段自然键统一为补零 HH:MM，与文件版本名同一口径。"""
    h, m = _hhmm(value)
    return f"{h:02d}:{m:02d}"


def window_bounds(batch: str, biz_date: date) -> tuple[datetime, datetime]:
    """该批可见窗口 (start, end] (CN_TZ).

    start = 参照批次生效时刻; 参照批为 afterclose 时其生效时刻落在
    biz_date 的**上一交易日**（上一 run 语义: 昨日盘后，周一为上周五，节后为
    节前最后交易日），其余参照批落在 biz_date 当日。
    live 窗口起点 = 上一 live run 时刻, 静态不可得 → ValueError,
    调用方改走 filter_by_window(prev_live_at=...)。
    """
    if batch not in BATCH_WINDOWS:
        raise ValueError(f"未知批次: {batch!r} (已知: {sorted(BATCH_WINDOWS)})")
    if batch == "live":
        raise ValueError("live 窗口起点为上一 run 时刻, 请用 filter_by_window 传 prev_live_at")
    ref_batch, end_hhmm = BATCH_WINDOWS[batch]
    # 上一 run 语义: afterclose 参照批的生效时刻属于 biz_date 的上一交易日（周一/节后
    # 不是自然日减一，UP-7）, 其余同日.
    if ref_batch == "afterclose":
        from my_trader_pkg.market.trading_session import previous_trading_day

        start_date = previous_trading_day(biz_date)
    else:
        start_date = biz_date
    # 端点只读 BATCH_WINDOWS, 禁止再抄一份 BATCH_EFFECTIVE 字面量.
    start_hhmm = BATCH_WINDOWS[ref_batch][1]
    return (
        _combine(start_date, start_hhmm),
        _combine(biz_date, end_hhmm),
    )


def _to_cn_dt(v: Any) -> datetime | None:
    """任意时戳输入 → CN_TZ aware datetime; 无法解析返回 None (视同缺失).

    接受 datetime / date / ISO 字符串 (naive 一律按 CN_TZ 解释, aware
    统一 astimezone 到 CN_TZ, CST 语义).
    """
    if v is None:
        return None
    if isinstance(v, datetime):
        dt = v
    elif isinstance(v, date):
        return datetime.combine(v, time.min, tzinfo=CN_TZ)
    elif isinstance(v, str):
        s = v.strip()
        if not s:
            return None
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=CN_TZ)
    return dt.astimezone(CN_TZ)


def _raw_day(raw: dict[str, Any]) -> date | None:
    """raw["publish_date"] → date; 缺失/无法解析返回 None."""
    v = raw.get("publish_date")
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    if isinstance(v, str) and v.strip():
        try:
            return date.fromisoformat(v.strip()[:10])
        except ValueError:
            return None
    return None


def _raw_ts(raw: dict[str, Any]) -> tuple[str, datetime | None]:
    """raw → (kind, ts): kind ∈ {published, day, missing}.

    published: published_at (ISO, 优先); day: 仅 publish_date 天级兜底
    (当日 00:00); missing: 双时戳全缺 (ts=None).
    """
    pub = _to_cn_dt(raw.get("published_at"))
    if pub is not None:
        return "published", pub
    d = _raw_day(raw)
    if d is not None:
        return "day", datetime.combine(d, time.min, tzinfo=CN_TZ)
    return "missing", None


def _annotate(raw: dict[str, Any], key: str) -> None:
    """就地标注 (仅 dict 类型 raw 可标注; 其余类型保留由调用方决定)."""
    if isinstance(raw, dict):
        raw[key] = True


def filter_by_window(
    raws: list[dict],
    batch: str,
    biz_date: date,
    prev_live_at: datetime | None = None,
) -> list[dict]:
    """按该批可见窗口过滤 raws, 返回保序(输入顺序)子列表.

    - published_at (ISO, 优先): 解析后须落在 (start, end] 内才保留;
    - 仅 publish_date: 天级语义 —— 日期落在窗口日期跨度 [start.date(), end.date()]
      内即保留, 并标注 raw[TS_DAY_FALLBACK] = True (近似口径, 调用方决定口径);
    - 双时戳全缺: 保留并标注 raw[TS_MISSING] = True (调用方决定);
    - live: 窗口 = (prev_live_at, 无上界), prev_live_at 必填 (None → ValueError).
    """
    if batch == "live":
        if prev_live_at is None:
            raise ValueError("live 批次必须传 prev_live_at (上一 run 时刻)")
        start = _to_cn_dt(prev_live_at)
        if start is None:
            raise ValueError(f"prev_live_at 无法解析: {prev_live_at!r}")
        end: datetime | None = None
    else:
        start, end = window_bounds(batch, biz_date)
    kept: list[dict] = []
    for raw in raws:
        kind, ts = _raw_ts(raw)
        if kind == "missing" or ts is None:
            _annotate(raw, TS_MISSING)
            kept.append(raw)
            continue
        if kind == "day":
            # 日期级文档天级语义: publish_date 落在窗口日期跨度内即保留
            # (日级源无法做批内时间切片, 与生产墙钟口径一致; 标注近似口径)
            day = ts.date()
            if start.date() <= day and (end is None or day <= end.date()):
                _annotate(raw, TS_DAY_FALLBACK)
                kept.append(raw)
            continue
        # published 精确时戳: (start, end] 左开右闭
        in_window = start < ts and (end is None or ts <= end)
        if in_window:
            kept.append(raw)
    return kept


def _doc_field(doc: Any, name: str) -> Any:
    """dataclass / dict 通用字段读取 (dict 走 get, 其余走 getattr)."""
    if isinstance(doc, dict):
        return doc.get(name)
    return getattr(doc, name, None)


def _doc_sort_ts(doc: Any) -> datetime:
    """排序时戳: published_at > publish_date 兜底 > 最小日 (归一 naive CN)."""
    ts = _to_cn_dt(_doc_field(doc, "published_at"))
    if ts is not None:
        return ts.replace(tzinfo=None)
    d = _doc_field(doc, "publish_date")
    if isinstance(d, datetime):
        day = d.date()
    elif isinstance(d, date):
        day = d
    elif isinstance(d, str) and d.strip():
        try:
            day = date.fromisoformat(d.strip()[:10])
        except ValueError:
            day = None
    else:
        day = None
    if day is not None:
        return datetime.combine(day, time.min)
    # 双时戳缺失排最前: 与本函数归一 naive 空间同型 (须与上面 combine 同构,
    # 不可改 aware, 否则 sorted 键 naive/aware 混比 TypeError)
    return datetime.combine(date.min, time.min)


def _sort_key(doc: Any) -> tuple[datetime, str]:
    doc_id = _doc_field(doc, "doc_id")
    return (_doc_sort_ts(doc), str(doc_id) if doc_id is not None else "")


def sorted_docs(docs: Iterable[Any]) -> list[Any]:
    """确定性排序: key=(published_at 或 publish_date 兜底, doc_id) 升序.

    docs 可为 dataclass 或 dict (混用亦可), 字段缺失安全: 双时戳缺失
    排最前, doc_id 缺失按空串. 返回新列表, 不修改输入 (§9.6 确定性条款,
    不依赖抓取到达序).
    """
    return sorted(docs, key=_sort_key)


def watch_path(cfg: Any, biz_date: date, as_of: str) -> Path:
    """auction_watch_{YYYYMMDD}_{HHMM}.json 版本化路径 (as_of 形如 "07:30").

    as_of 格式非法 (非 HH:MM) 抛 ValueError (fail-visible, 拒绝生成
    不可解析的版本名).
    """
    h, m = _hhmm(as_of)
    return cfg.data_dir / f"auction_watch_{biz_date:%Y%m%d}_{h:02d}{m:02d}.json"


def _watch_versions(cfg: Any, biz_date: date) -> list[tuple[datetime, Path]]:
    """当日完成封存的文件投影版本；不把裸文件或 pending 当作完成。"""
    from my_trader_pkg.intel.store import read_only_rows

    out: list[tuple[datetime, Path]] = []
    rows: list[Any] = []
    try:
        rows = read_only_rows(
            cfg.db_path,
            "SELECT as_of,file_name FROM snapshot_seals WHERE kind='watch' AND biz_date=? "
            "AND state='sealed' AND provenance='sealed'",
            (biz_date.isoformat(),),
        )
    except Exception as exc:
        logger.warning("watch 封存版本不可读: %s", exc)
    for row in rows:
        try:
            h, mm = _hhmm(row["as_of"])
        except ValueError:
            logger.warning("watch 封存版本时刻非法: %s", row["as_of"])
            continue
        # 先保留每个完成封存版本；不能在选择最新版本前跳过坏索引。
        p = Path(cfg.data_dir) / str(row["file_name"])
        out.append((datetime.combine(biz_date, time(h, mm), tzinfo=CN_TZ), p))
    return out


def latest_watch(cfg: Any, biz_date: date) -> Path | None:
    """当日所有版本中 as_of 最大的文件路径; 无 → None (fail-visible 由调用方处理).

    .. deprecated:: 2026-09-13
       本函数无 as-of 参照时刻, 在「启动早于当日更晚版本落盘」的调用点上会
       取到尚未产生的版本 (worker 09:14 启动 vs 09:15 版实测 09:15:02–09:16:02
       落盘; D1 历史重跑面见 R3-31)。**生产代码已无调用方** —— 消费侧一律用
       `get_watch_asof`(按 as-of 取) 或 `get_pool_asof`; 本函数仅为既有测试
       与诊断保留。
    """
    versions = _watch_versions(cfg, biz_date)
    if not versions:
        return None
    return get_watch_asof(cfg, biz_date, max(versions, key=lambda t: t[0])[0])


def get_watch_asof(cfg: Any, biz_date: date, ts: datetime) -> Path | None:
    """available_at ≤ ts 的最后版本路径; 无 → None (禁止静默回退最新, 防前视).

    文件名 HHMM 部分即 available_at (= 生成批生效时刻, §12.3). ts 为
    naive 时按 CN_TZ 解释; 非 datetime 抛 TypeError.
    """
    if not isinstance(ts, datetime):
        raise TypeError(f"ts 必须为 datetime, 实际 {type(ts).__name__}")
    ref = ts.astimezone(CN_TZ) if ts.tzinfo else ts.replace(tzinfo=CN_TZ)
    best: tuple[datetime, Path] | None = None
    for avail, p in _watch_versions(cfg, biz_date):
        if avail <= ref and (best is None or avail > best[0]):
            best = (avail, p)
    if best is None:
        return None
    expected = watch_path(cfg, biz_date, best[0].strftime("%H:%M"))
    if best[1] != expected:
        logger.warning("watch 最新封存索引身份非法，拒绝且不回退旧截面: %s", best[1])
        return None
    from my_trader_pkg.intel.store import read_sealed_watch

    verified: Path | None = None
    try:
        payload = read_sealed_watch(
            cfg.db_path, biz_date, best[0].strftime("%H:%M"), file_path=best[1]
        )
        verified = best[1] if payload is not None else None
    except Exception as exc:
        logger.warning("watch 最新封存文件不可验证: %s (%s)", best[1], exc)
    return verified


def get_watch_payload_asof(cfg: Any, biz_date: date, ts: datetime) -> dict[str, Any] | None:
    """返回时点之前最后一个已封存 watch payload。

    运行时决策/采样只读 ``intel.sqlite`` 的封存链；JSON 文件是发布投影，
    不作为回放或实时读取的输入。文件路径 API ``get_watch_asof`` 保留给
    迁移、诊断和兼容测试使用。
    """
    if not isinstance(ts, datetime):
        raise TypeError(f"ts 必须为 datetime, 实际 {type(ts).__name__}")
    ref = ts.astimezone(CN_TZ) if ts.tzinfo else ts.replace(tzinfo=CN_TZ)
    best: tuple[datetime, str] | None = None
    for avail, _path in _watch_versions(cfg, biz_date):
        if avail <= ref and (best is None or avail > best[0]):
            best = (avail, avail.strftime("%H:%M"))
    if best is None:
        return None
    from my_trader_pkg.intel.store import read_sealed_watch_payload

    return read_sealed_watch_payload(cfg.db_path, biz_date, best[1])


def get_pool_asof(st: Any, biz_date: date, ts: datetime) -> list[dict[str, Any]]:
    """池快照 as-of 取数契约 (采集 SPEC §12.3/§13.6): 返回 available_at ≤ ts
    的最后版本 payloads; 无版本 → [] (fail-visible 由调用方处理, 禁静默回退).

    快照 as_of 为 HH:MM 生效时刻 (07:30/09:15/15:45); ts 为 naive 时按
    CN_TZ 解释. 与 get_watch_asof 同契约: 回测/决策只取当时可得截面.
    """
    if not isinstance(ts, datetime):
        raise TypeError(f"ts 必须为 datetime, 实际 {type(ts).__name__}")
    ref = ts.astimezone(CN_TZ) if ts.tzinfo else ts.replace(tzinfo=CN_TZ)
    best: str | None = None
    best_dt: datetime | None = None
    for as_of in st.snapshot_asofs(biz_date):
        try:
            h, m = _hhmm(as_of)
        except ValueError:
            logger.debug("快照 as_of 非 HH:MM 口径, 跳过: %r", as_of)
            continue
        avail = datetime.combine(biz_date, time(h, m), tzinfo=CN_TZ)
        if avail <= ref and (best_dt is None or avail > best_dt):
            best, best_dt = as_of, avail
    if best is None:
        return []
    return st.snapshot_payloads(biz_date, as_of=best)


def get_agent_decision_asof(
    cfg: Any, biz_date: date, layer: str, ts: datetime
) -> dict[str, Any] | None:
    """agent 决策产物 as-of 取数契约 (Agent SPEC §13.5 R1 前置三): 返回
    available_at ≤ ts 的当日决策产物 payload; 无 → None (禁静默回退最新).

    layer ∈ {mid_pool, high_pool, horizon_short|mid|long, auction_watch, d1}.
    可得时刻口径: auction_watch 用文件名 HHMM (=available_at); 其余用
    payload.available_at → generated_at → 文件 mtime 逐级兜底 (存量缺省
    unknown 语义, §13.5)。ts 为 naive 时按 CN_TZ 解释。
    """
    if not isinstance(ts, datetime):
        raise TypeError(f"ts 必须为 datetime, 实际 {type(ts).__name__}")
    ref = ts.astimezone(CN_TZ) if ts.tzinfo else ts.replace(tzinfo=CN_TZ)
    import json as _json

    day = biz_date.strftime("%Y%m%d")
    cands: list[tuple[datetime, Path]] = []
    data_dir = Path(cfg.data_dir)
    if layer == "auction_watch":
        # D1 运行时从这一分支读取 SQLite 封存证据。
        return get_watch_payload_asof(cfg, biz_date, ts)
    else:
        # 历史研究和诊断使用这些 JSON，mtime 只用于估计旧文件可见时间。
        # 执行侧的 high_pool 和 horizon 由 pool_universe_provider 校验签发与时点。
        paths = {
            "mid_pool": data_dir / "mid_pool" / f"mid_pool_{day}.json",
            "high_pool": data_dir / "high_pool" / f"high_pool_{day}.json",
            "horizon_short": data_dir / "horizon_pools" / f"short_pool_{day}.json",
            "horizon_mid": data_dir / "horizon_pools" / f"mid_pool_{day}.json",
            "horizon_long": data_dir / "horizon_pools" / f"long_pool_{day}.json",
            "d1": data_dir / "signals" / f"d1_{day}.json",
        }
        target = paths.get(layer)
        if target is None:
            raise ValueError(f"未知 layer: {layer!r}")
        if target.exists():
            cands.append((_payload_available(target, biz_date), target))
    best: tuple[datetime, Path] | None = None
    for avail, p in cands:
        if avail <= ref and (best is None or avail > best[0]):
            best = (avail, p)
    if best is None:
        return None
    try:
        # R2-B6 (B6-10, 盲审D#2 收窄): 契约门只作用于 signals 层 —— 本函数服务
        # 7 层, auction_watch/池 JSON 非 SignalFile 形状 (无 signals 字段),
        # 统一走 load_signals 会让这些层 as-of 恒 None; 池/watch 层维持裸读
        raw = _json.loads(best[1].read_text(encoding="utf-8"))
        if layer != "d1":
            return raw
        if not isinstance(raw, dict) or "schema_version" not in raw:
            # pre-schema 存量 d1 文件: 维持原读 (兼容; 新文件一律带版本走契约门)
            return raw
        from my_trader_pkg.intel.signals_schema import load_signals

        loaded = load_signals(best[1])
        if loaded is None:
            return None
        # SignalFile 信封视图 → dict (保持本函数原返回形状, extra 字段被
        # msgspec 忽略属契约既定: 消费者只依赖冻结面)
        return {
            "schema_version": loaded.schema_version,
            "date": loaded.date,
            "signals": [
                {
                    "code": s.code,
                    "pct": s.pct,
                    "state": s.state,
                    "reason": s.reason,
                    "source": s.source,
                    "grade": s.grade,
                    "position_cap": s.position_cap,
                    "fire_time": s.fire_time,
                }
                for s in loaded.signals
            ],
        }
    except (OSError, ValueError) as e:
        logger.warning("决策产物不可读: %s (%s)", best[1], e)
        return None


def _payload_available(p: Path, biz_date: date) -> datetime:
    """payload 可得时刻三级兜底: available_at → generated_at → mtime."""
    import json as _json

    try:
        data = _json.loads(p.read_text(encoding="utf-8"))
        for key in ("available_at", "generated_at"):
            raw = str(data.get(key) or "")
            if raw:
                try:
                    dt = datetime.fromisoformat(raw)
                    return dt.astimezone(CN_TZ) if dt.tzinfo else dt.replace(tzinfo=CN_TZ)
                except ValueError as e:
                    logger.debug("available_at/generated_at 非法, 兜底下一级: %r (%s)", raw, e)
                    continue
    except (OSError, ValueError) as e:
        logger.debug("payload 不可读, mtime 兜底: %s (%s)", p, e)
    return datetime.fromtimestamp(p.stat().st_mtime, tz=CN_TZ)
