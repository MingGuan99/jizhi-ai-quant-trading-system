"""服务端多周期 K 线 bar 聚合器.

把 ``EventBridge.publish_quote`` 经过 watch-list 过滤后的 quote_update 喂给
本聚合器, 同一条 quote 会输出多个周期 (1m / 5m / 15m / 30m / 60m / 1d) 的
``{instrument_id, period, t, o, h, l, c, v}`` wire dict. 每个周期独立维护
bucket + 节流时钟, 同一 quote 可能产出 0~N 条 bar (节流命中则零).

设计要点
--------
1. **per (instrument, period) bucket**: 全周期共用一份 cumul vol 增量 → vol_base
   各自记 per period, 跨 bucket 重置. 1m vol_base 每分钟重置, 1d vol_base
   每天重置, 互不影响.
2. **分钟级 bucket UTC 对齐**: 与前端 ``aggregateToPeriod`` 同源
   (``floor(ts_ms / (n*60000)) * n*60``).
3. **1d bucket 用 CST (UTC+8)**: 与前端 ``cstDateKey`` 对齐. A 股交易日
   按 CST 自然日切.
4. **per-period 节流**: 默认 1Hz / (inst, period). 高周期 (15m/30m/1d) 边界
   稀疏, 节流命中率高也无所谓; 主要是防止同 bucket 内秒级波动每条都推.
5. **零外部依赖**: 不引 pandas/numpy. 调用方在交易热路径, ns 级开销.
6. **容量上限**: ``max_instruments`` 限 (instrument, period) 总条数. 默认
   1024 个 instrument × 6 个 period = 6144. 超出 FIFO 淘汰最旧
   (instrument, period) 对.

线程安全: 热路径 ``on_quote`` 在 ``_quote_state_lock`` 释放后调用
（``tick_diff_suppressor.publish_quote``）；本类实例方法不加锁，
快照用 ``list()`` + 一次重试容忍并发改 dict。

返回值
------
``on_quote`` 返回 ``list[dict]``, 长度 0~N. 调用方按需 publish 每条.
"""

from __future__ import annotations

import logging
import math
import threading
from typing import Any

logger = logging.getLogger(__name__)

# CST = UTC+8. A 股交易日按 CST 切.
_CST_OFFSET_SEC: int = 8 * 3600
# 全部支持周期 + 各自 bucket 长度 (秒). ``1d`` 走 CST 日切, 见 ``_bucket_ts_sec``.
_PERIOD_SECONDS: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "60m": 3600,
    "1d": 86400,
}
_DEFAULT_PERIODS: tuple[str, ...] = ("1m", "5m", "15m", "30m", "60m", "1d")


def _bucket_ts_sec(ts_ms: int, period: str) -> int:
    """计算 ``ts_ms`` 落到 ``period`` bucket 的起点 (UTC 秒).

    - ``1m / 5m / 15m / 30m / 60m``: UTC 对齐 floor (跟前端
      ``Math.floor(tsMs / (n*60000)) * n*60`` 同语义).
    - ``1d``: CST (UTC+8) 自然日 floor, 返回 UTC 秒.
    """
    if period == "1d":
        ts_cst_sec = (ts_ms // 1000) + _CST_OFFSET_SEC
        day_start_cst_sec = (ts_cst_sec // 86400) * 86400
        return day_start_cst_sec - _CST_OFFSET_SEC
    width = _PERIOD_SECONDS.get(period)
    if not width:
        # 兜底: 未知 period 当 60s.
        width = 60
    ts_sec = ts_ms // 1000
    return (ts_sec // width) * width


class KlineBarAggregator:
    """多周期 K 线 bucket 聚合器. 详见模块 docstring."""

    __slots__ = (
        "_buckets",
        "_emit_min_interval_ns",
        "_max_instruments",
        "_periods",
        "_ts_invalid_count",
    )

    def __init__(
        self,
        *,
        periods: tuple[str, ...] | list[str] | None = None,
        emit_min_interval_ns: int = 1_000_000_000,  # 1 Hz / (instrument, period)
        max_instruments: int = 1024,
    ) -> None:
        chosen = tuple(periods) if periods else _DEFAULT_PERIODS
        # 校验: 拒绝未知 period, 避免静默走 60s 兜底.
        for p in chosen:
            if p not in _PERIOD_SECONDS:
                raise ValueError(
                    f"unsupported period: {p!r}, expected one of {sorted(_PERIOD_SECONDS)}"
                )
        self._periods: tuple[str, ...] = chosen
        # (inst, period) → {ts, o, h, l, c, vol_base, v, last_emit_ns}.
        # dict 在 Python 3.7+ 保持插入序, 直接做 FIFO 淘汰.
        self._buckets: dict[tuple[str, str], dict[str, Any]] = {}
        self._emit_min_interval_ns = max(0, int(emit_min_interval_ns))
        # 至少 1 个 (instrument, period) 对.
        self._max_instruments = max(1, int(max_instruments))
        # BUG-XTC-107（XTCS-042）: timestamp_ns<=0 拒推计数（节流日志观测用）.
        self._ts_invalid_count: int = 0

    def on_quote(self, quote: dict[str, Any]) -> list[dict[str, Any]]:
        """喂一条 quote_update wire dict, 返回 0~N 条 K 线增量 bar.

        Returns
        -------
        list[dict]
            每条 ``{instrument_id, period, t, o, h, l, c, v, timestamp_ns}``,
            ``t`` 是 bucket 起点毫秒, ``v`` 是 bucket 内累计成交量增量.
            空 list 表示所有周期都被节流跳过 (但 bucket state 仍累积).
        """
        inst = quote.get("instrument_id")
        if not isinstance(inst, str) or not inst:
            return []

        last_price = quote.get("last_price")
        if not isinstance(last_price, (int, float)):
            return []
        px = float(last_price)
        if math.isnan(px) or math.isinf(px) or px <= 0.0:
            return []

        vol_raw = quote.get("volume", 0)
        try:
            cumul_vol = float(vol_raw) if vol_raw is not None else 0.0
        except (TypeError, ValueError):
            cumul_vol = 0.0
        skip_vol = not math.isfinite(cumul_vol) or cumul_vol < 0.0

        ts_ns_raw = quote.get("timestamp_ns", 0) or 0
        try:
            ts_ns = int(ts_ns_raw)
        except (TypeError, ValueError):
            ts_ns = 0
        if ts_ns <= 0:
            # 兜底: 没有 ns 戳, 拒推 (避免落到 1970-01-01 bucket).
            # BUG-XTC-107（XTC 一轮 / XTCS-042）: 拒推此前零观测 —— 上游时间戳
            # 解析全线失效时前端 K 线静默停更、排障无抓手。加进程级计数 +
            # 节流日志（每 100 次 1 条 warning）。
            self._ts_invalid_count += 1
            if self._ts_invalid_count % 100 == 1:
                logger.warning(
                    "KlineBarAggregator timestamp_ns<=0 拒推累计 %d 次 "
                    "(上游时间戳解析失效风险, 已跳过落桶)",
                    self._ts_invalid_count,
                )
            return []

        ts_ms = ts_ns // 1_000_000
        out: list[dict[str, Any]] = []

        # DQ-XTC-053（2026-08-19 裁决实施）: quote 携带 source="sim"
        # （--fake-quotes 注入）时，聚合出的 bar 透传 synthetic 标识 ——
        # 与 REST /api/kline/bars 已有的 synthetic 字段同名同义，前端
        # 主图横幅统一消费（对齐 DQ-XTD-11 后端半）。
        synthetic = quote.get("source") == "sim"
        for period in self._periods:
            bar = self._on_quote_for_period(
                inst,
                period,
                px,
                cumul_vol,
                ts_ms,
                ts_ns,
                synthetic=synthetic,
                skip_vol=skip_vol,
            )
            if bar is not None:
                out.append(bar)
        return out

    def _on_quote_for_period(
        self,
        inst: str,
        period: str,
        px: float,
        cumul_vol: float,
        ts_ms: int,
        ts_ns: int,
        *,
        synthetic: bool = False,
        skip_vol: bool = False,
    ) -> dict[str, Any] | None:
        bucket_ts_sec = _bucket_ts_sec(ts_ms, period)
        key = (inst, period)
        bucket = self._buckets.get(key)

        # 新 bucket: 切边界 / 首次出现 / 时钟倒退.
        if bucket is None or bucket["ts"] != bucket_ts_sec:
            # 容量满 → FIFO 淘汰最旧 (inst, period) 对.
            if bucket is None and len(self._buckets) >= self._max_instruments:
                try:
                    oldest = next(iter(self._buckets))
                    self._buckets.pop(oldest, None)
                except StopIteration:
                    logger.debug("容量淘汰最旧失败按无桶继续: %r", self._buckets, exc_info=True)
                    pass
            new_bucket = {
                "ts": bucket_ts_sec,
                "o": px,
                "h": px,
                "l": px,
                "c": px,
                "vol_base": 0.0 if skip_vol else cumul_vol,
                "v": 0.0,
                "vol_unknown": skip_vol,
                "last_emit_ns": ts_ns,
                "synthetic": synthetic,
            }
            # 重新插入到末尾, 拿 LRU-like FIFO 行为.
            self._buckets.pop(key, None)
            self._buckets[key] = new_bucket
            return self._to_wire(inst, period, new_bucket, ts_ns)

        # 同 bucket: 更新 o/h/l/c/v.
        bucket["h"] = max(bucket["h"], px)
        bucket["l"] = min(bucket["l"], px)
        bucket["c"] = px
        bucket["synthetic"] = synthetic

        # cumul 回退保护 (开盘清零 / 重连).
        # 非有限成交量不得当 0 回退（会把 vol_base 清零，后续合法量变成全日累计）。
        if not skip_vol:
            if bucket.get("vol_unknown"):
                bucket["vol_base"] = cumul_vol
                bucket["v"] = 0.0
                bucket["vol_unknown"] = False
            elif cumul_vol < bucket["vol_base"]:
                bucket["vol_base"] = cumul_vol
                bucket["v"] = 0.0
            else:
                delta = cumul_vol - bucket["vol_base"]
                bucket["v"] = delta if math.isfinite(delta) and delta >= 0.0 else 0.0

        # 节流: 同 bucket 内距上次推送 < 阈值 → 跳过.
        if ts_ns - bucket["last_emit_ns"] < self._emit_min_interval_ns:
            return None
        bucket["last_emit_ns"] = ts_ns
        return self._to_wire(inst, period, bucket, ts_ns)

    def flush_final_bars(self, now_ns: int) -> list[dict[str, Any]]:
        """收盘封板推送（BUG-XTC-106，XTC 一轮 / XTCS-041）.

        当日最后一根 bar 的收盘价若距上次推送 < 节流阈值，只留在内存桶
        （此前仅靠 SQLite 30s 快照 + 次日首笔换桶覆盖）→ 前端当日最后一
        根 bar 的 close 可能不是真实收盘价。由引擎侧在 15:00:05 后每日
        一次调用本方法：对全部桶**绕过节流**强制走一次 ``_to_wire``
        （``last_emit_ns`` 同步推进，防收盘后残余 quote 重复推）。
        返回 wire bar 列表，调用方负责 publish ``EVT_KLINE_UPDATE``。
        单桶异常跳过不阻断整批。
        """
        out: list[dict[str, Any]] = []
        for (inst, period), bucket in list(self._buckets.items()):
            bar: dict[str, Any] | None = None
            try:
                bar = self._to_wire(inst, period, bucket, now_ns)
            except Exception:
                # 单桶坏数据不阻断整批判推（SAST B112：except 内不落裸
                # continue，异常留 debug 痕迹后经下方 None 分支跳过）。
                logger.debug(
                    "flush_final_bars: 单桶封板跳过 inst=%s period=%s",
                    inst,
                    period,
                    exc_info=True,
                )
            if bar is None:
                continue
            bucket["last_emit_ns"] = max(bucket.get("last_emit_ns", 0), now_ns)
            out.append(bar)
        return out

    def drop_instrument(self, instrument_id: str) -> None:
        """前端退订 / 取消关注时调, 释放所有周期对应 bucket 状态."""
        keys = [k for k in self._buckets if k[0] == instrument_id]
        for k in keys:
            self._buckets.pop(k, None)

    def reset(self) -> None:
        """整体清空 (用例 / engine restart 时)."""
        self._buckets.clear()

    # -------- 持久化 --------
    #
    # engine 重启后, 内存 buckets 丢光, 下条 quote 起新 bucket, 跨 bucket
    # 边界的 o/h/l/c/v 累积历史全没了. 走 SQLite (KlineBarBucketRepo)
    # 周期性 snapshot + 启动期 restore 解决.
    #
    # snapshot/restore 不在 hot path: 调用方 (metrics_tick_loop) 每 30s 调
    # 一次 ``snapshot_records()`` 拿到 list[dict], 再批量 upsert 落库; 启动
    # 期一次性 ``restore_from_records()`` 加载.

    def snapshot_records(self, *, now_ms: int | None = None) -> list[dict[str, Any]]:
        """把所有 bucket 拍快照成 SQLite 列对齐的 list[dict]. 调用方喂给
        ``KlineBarBucketRepo.upsert_many``."""
        if now_ms is None:
            import time as _time

            now_ms = int(_time.time() * 1000)
        out: list[dict[str, Any]] = []
        # BUG-XTD-202（XTD 一轮）: on_quote 由 EventBridge.publish_quote 在
        # _quote_state_lock 释放后调用（tick_diff_suppressor:486），快照迭代与
        # 热路径 pop/insert 无锁并发 → "dictionary changed size" 整轮 30s 快照
        # 丢失（engine_assembly 吞成 debug）。list() 先收窄窗口，残余竞态一次
        # 重试兜底（flush_final_bars 仅有 list 防护、无重试）。
        try:
            bucket_items = list(self._buckets.items())
        except RuntimeError:
            try:
                bucket_items = list(self._buckets.items())
            except RuntimeError:
                logger.warning("KlineBarAggregator 快照迭代竞态两连失, 本轮快照放弃")
                return []
        for (inst, period), b in bucket_items:
            last_emit_ns = int(b["last_emit_ns"])
            vol_unknown = bool(b.get("vol_unknown"))
            # SQLite 表无 vol_unknown 列：用 last_emit_ns 符号位跨重启带哨兵
            # （有效桶 last_emit_ns>0；负值只表示未知量，绝对值仍是推送戳）。
            persist_emit = -last_emit_ns if vol_unknown and last_emit_ns > 0 else last_emit_ns
            out.append(
                {
                    "instrument_id": inst,
                    "period": period,
                    "bucket_ts": int(b["ts"]),
                    "o": float(b["o"]),
                    "h": float(b["h"]),
                    "l": float(b["l"]),
                    "c": float(b["c"]),
                    "vol_base": float(b["vol_base"]),
                    "v": float(b["v"]),
                    "last_emit_ns": persist_emit,
                    "vol_unknown": vol_unknown,
                    "updated_at_ms": int(now_ms),
                }
            )
        return out

    def restore_from_records(self, records: list[dict[str, Any]]) -> int:
        """从 SQLite 行 (``KlineBarBucketRepo.load_all()`` 输出) 还原 buckets.

        - 只还原 ``self._periods`` 在用的周期 (避免历史 schema 残留把
          ``5m`` 灌进 1m-only 实例).
        - 容量超 ``_max_instruments`` 的, 按入序 FIFO 截断, 不抛.
        - 已存在的 key 被覆盖.

        Returns
        -------
        int
            实际还原的条数.
        """
        if not records:
            return 0
        allowed = set(self._periods)
        loaded = 0
        skipped = 0
        for r in records:
            inst = r.get("instrument_id")
            period = r.get("period")
            if not isinstance(inst, str) or not inst:
                skipped += 1
                continue
            if not isinstance(period, str) or period not in allowed:
                skipped += 1
                continue
            try:
                ts = int(r["bucket_ts"])
                o = float(r["o"])
                h = float(r["h"])
                l_ = float(r["l"])
                c = float(r["c"])
                vol_base = float(r["vol_base"])
                v = float(r["v"])
                last_emit_ns = int(r["last_emit_ns"])
            except (KeyError, TypeError, ValueError):
                skipped += 1
                continue
            # 快照用 last_emit_ns 负号编码 vol_unknown；先解码再做 >0 校验。
            vol_unknown = bool(r.get("vol_unknown"))
            if last_emit_ns < 0:
                vol_unknown = True
                last_emit_ns = -last_emit_ns
            # 数值有效性校验, 与 on_quote 入口同语义:
            # - o/h/l/c 必须 finite 且 > 0 (px<=0 / NaN / Inf 等价 on_quote line
            #   121 拒推; 若放行, NaN 会让后续 `if px > bucket["h"]` 恒 False,
            #   bucket 永久卡 NaN, candle 整周期画不出图)
            # - vol_base / v 必须 finite 且 >= 0 (与 on_quote line 126 同型)
            # - bucket_ts / last_emit_ns 必须 > 0 (与 on_quote line 135 同型)
            # 任一不满足 → 跳过该 record, 等价于此 (inst, period) 未持久化过,
            # engine 启动后下条 quote 会重新起 bucket, 不引入时间空洞 (I5).
            if not (
                math.isfinite(o)
                and math.isfinite(h)
                and math.isfinite(l_)
                and math.isfinite(c)
                and math.isfinite(vol_base)
                and math.isfinite(v)
            ):
                skipped += 1
                continue
            if o <= 0.0 or h <= 0.0 or l_ <= 0.0 or c <= 0.0:
                skipped += 1
                continue
            if vol_base < 0.0 or v < 0.0:
                skipped += 1
                continue
            if ts <= 0 or last_emit_ns <= 0:
                skipped += 1
                continue
            # 与 xtdata_history._parse_bars_df 同口径：high<low 是桶损坏信号，
            # fail-close 跳过，不做 h/l 互换（无法判断哪一侧正确）。
            if h < l_:
                skipped += 1
                continue
            bucket = {
                "ts": ts,
                "o": o,
                "h": h,
                "l": l_,
                "c": c,
                "vol_base": vol_base,
                "v": v,
                "vol_unknown": vol_unknown,
                "last_emit_ns": last_emit_ns,
            }
            key = (inst, period)
            # 容量上限内插入, 满则 FIFO 淘汰最旧.
            if key not in self._buckets and len(self._buckets) >= self._max_instruments:
                try:
                    oldest = next(iter(self._buckets))
                    self._buckets.pop(oldest, None)
                except StopIteration:
                    logger.debug("恢复时容量淘汰失败按无桶继续: %r", self._buckets, exc_info=True)
                    pass
            self._buckets[key] = bucket
            loaded += 1
        if skipped:
            logger.debug(
                "KlineBarAggregator.restore_from_records skipped %d/%d malformed records",
                skipped,
                len(records),
            )
        return loaded

    @property
    def periods(self) -> tuple[str, ...]:
        return self._periods

    def __len__(self) -> int:
        return len(self._buckets)

    @staticmethod
    def _to_wire(
        inst: str,
        period: str,
        bucket: dict[str, Any],
        ts_ns: int,
    ) -> dict[str, Any]:
        return {
            "instrument_id": inst,
            "period": period,
            "t": bucket["ts"] * 1000,  # ms epoch
            "o": bucket["o"],
            "h": bucket["h"],
            "l": bucket["l"],
            "c": bucket["c"],
            "v": bucket["v"],
            "synthetic": bool(bucket.get("synthetic")),
            "timestamp_ns": ts_ns,
        }


# 模块全局单例 (engine 进程内). EventBridge.publish_quote 直接调.
# 注: 多 EventBridge 实例 (例如冗余 NautilusBridgeActor pool) 共享同一聚合器,
# bucket state 全局一致, 不存在分片不一致问题.
_default_aggregator: KlineBarAggregator | None = None
_aggregator_lock = threading.Lock()


def get_default_aggregator() -> KlineBarAggregator:
    global _default_aggregator
    if _default_aggregator is not None:
        return _default_aggregator
    with _aggregator_lock:
        if _default_aggregator is None:
            _default_aggregator = KlineBarAggregator()
        return _default_aggregator


def reset_default_aggregator() -> None:
    """测试用: 清掉全局单例的 bucket state."""
    if _default_aggregator is not None:
        _default_aggregator.reset()


__all__ = [
    "KlineBarAggregator",
    "get_default_aggregator",
    "reset_default_aggregator",
]
