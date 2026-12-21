"""数据导出器：akshare 日 K / 自有 Parquet → Qlib 标准 bin 目录

Qlib bin 格式（参见 ``qlib.data.storage.file_storage.FileFeatureStorage.write``）
::

    file = [float32 start_index] + [float32 * N values]    # little-endian "<f"

目录布局
::

    <out_dir>/
      calendars/day.txt          每行 YYYY-MM-DD（全局升序、去重）
      instruments/all.txt        每行 "<symbol>\t<start>\t<end>" (tab 分隔)
      features/<symbol_lower>/
        open.day.bin
        close.day.bin
        high.day.bin
        low.day.bin
        volume.day.bin
        factor.day.bin           复权因子；akshare 拉的已是后复权价 → factor=1.0

设计要点
--------
- **离线** 工具，绝不在交易主进程引入；只在 ``--extra research`` 安装后可用.
- **幂等**：重复跑覆盖 bin 文件；calendar/instruments 整体重写（避免 stale 残留）.
- **Symbol 大小写**：Qlib 内部约定 lowercase（``sh600000``、``sz000001``）；
  我们外部用 ``600000.SH``，导出时做映射，原 instrument_id 保留在 instruments/all.txt 注释.
- **复权**：akshare ``adjust='hfq'`` 后复权（前向不变，新数据连续），factor=1.0；
  需要原始价/前复权价的研究自行追加 ``factor.day.bin``.
"""

from __future__ import annotations
from typing import Any

import logging
import os
import re
import time
from collections.abc import Callable, Iterable
from datetime import date as date_type
from pathlib import Path

import numpy as np
import pandas as pd
from my_trader_pkg.common.retry import RetryPolicy

logger = logging.getLogger(__name__)

# 600000.SH → sh600000；000001.SZ → sz000001；688001.SH → sh688001
_SYMBOL_RE = re.compile(r"^(?P<code>\d{6})\.(?P<exchange>SH|SZ|BJ)$", re.IGNORECASE)
_QLIB_FIELDS = ("open", "close", "high", "low", "volume", "factor")


def to_qlib_symbol(instrument_id: str) -> str:
    """``600000.SH`` → ``sh600000``，``000001.SZ`` → ``sz000001``."""
    m = _SYMBOL_RE.match(instrument_id.strip())
    if not m:
        raise ValueError(f"unsupported instrument_id: {instrument_id!r}")
    return f"{m['exchange'].lower()}{m['code']}"


def from_qlib_symbol(qlib_symbol: str) -> str:
    """反向：``sh600000`` → ``600000.SH``."""
    s = qlib_symbol.strip().lower()
    if len(s) != 8 or s[:2] not in ("sh", "sz", "bj"):
        raise ValueError(f"not a qlib symbol: {qlib_symbol!r}")
    return f"{s[2:]}.{s[:2].upper()}"


# ────────────────────────────────────────────────────────────────────────────
# 核心：把一只股票的 OHLCV DataFrame 写成 Qlib bin
# ────────────────────────────────────────────────────────────────────────────
def write_instrument_bins(
    df: pd.DataFrame,
    *,
    qlib_symbol: str,
    out_dir: Path,
    calendar: list[pd.Timestamp],
    freq: str = "day",
) -> tuple[pd.Timestamp, pd.Timestamp]:
    """将单股票 DataFrame 写成 Qlib bin.

    Parameters
    ----------
    df : 必须含列 ``date, open, close, high, low, volume``，可选 ``factor``.
         ``date`` 必须可被 ``pd.to_datetime`` 解析；按升序排序后写入.
    qlib_symbol : 如 ``sh600000``.
    out_dir : Qlib bin 根目录（calendars / instruments / features 的父目录）.
    calendar : 全局 calendar（已经排序的 Timestamp 列表）.
    freq : ``day`` / ``1min``.

    Returns
    -------
    (start_date, end_date) —— 该 instrument 实际写入的首末日期.
    """
    if df.empty:
        raise ValueError(f"{qlib_symbol}: empty dataframe")
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"]).dt.normalize()
    df = df.sort_values("date").drop_duplicates("date").reset_index(drop=True)

    # 找该 instrument 在 calendar 中的位置
    cal_index = pd.Index(calendar)
    aligned = df.set_index("date").reindex(cal_index)
    # 第一个/最后一个非 NaN 行的位置 = start_index/end_index
    valid_mask = aligned["close"].notna()
    if not valid_mask.any():
        raise ValueError(f"{qlib_symbol}: no rows fall on calendar")
    _ = int(valid_mask.idxmax().to_pydatetime().toordinal())  # placeholder
    # 用整数位置：在 calendar 中的 0-based 索引
    pos = np.where(valid_mask.values)[0]
    start_pos, end_pos = int(pos[0]), int(pos[-1])
    sliced = aligned.iloc[start_pos : end_pos + 1]

    if "factor" not in sliced.columns:
        sliced = sliced.assign(factor=1.0)

    feat_dir = out_dir / "features" / qlib_symbol
    feat_dir.mkdir(parents=True, exist_ok=True)

    for field in _QLIB_FIELDS:
        if field not in sliced.columns:
            raise KeyError(f"{qlib_symbol}: missing field {field}")
        values = sliced[field].astype(np.float32).values
        # 缺失日（停牌等）→ NaN，Qlib 读取时会自然跳过
        bin_path = feat_dir / f"{field}.{freq}.bin"
        # 文件 = [start_index float32] + [N float32 values]
        np.hstack([np.float32(start_pos), values]).astype("<f").tofile(bin_path)

    return calendar[start_pos], calendar[end_pos]


def write_calendar(calendar: Iterable[pd.Timestamp], out_dir: Path, freq: str = "day") -> None:
    """写 ``calendars/<freq>.txt``：每行 YYYY-MM-DD (N-016: 原子写 + 前缀校验).

    N-016 (2026-08-16): 重灌时若新 calendar 前段有增删, 旧 bin 的 start_pos 会
    在新 calendar 上指向错误日期 (价格静默错位). 要求旧日期序列是新序列的前缀,
    否则显性报错 (清理 features/ 后重灌).
    """
    cal_dir = out_dir / "calendars"
    cal_dir.mkdir(parents=True, exist_ok=True)
    lines = [pd.Timestamp(d).strftime("%Y-%m-%d") for d in calendar]
    target = cal_dir / f"{freq}.txt"
    if target.exists():
        old_lines = target.read_text(encoding="utf-8").strip().splitlines()
        if old_lines:
            old_first = old_lines[0]
            if old_first not in lines:
                raise RuntimeError(
                    f"新 calendar 与既有 bin 不兼容: 旧首日 {old_first} 不在新日历中. "
                    "旧 bin 的 start_pos 会错位 (价格静默贴错交易日); "
                    f"请清理 {out_dir}/features 与 calendars 后全量重灌."
                )
            if lines[: len(old_lines)] != old_lines:
                raise RuntimeError(
                    "新 calendar 前段与旧日历不一致 (向过去扩展了不同日期), "
                    "旧 bin 的 start_pos 会错位; 请清理 features/ 与 calendars 后全量重灌."
                )
    # 原子写 (中途崩溃不留截断 calendar)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.replace(tmp, target)


def write_instruments(
    instruments: list[tuple[str, pd.Timestamp, pd.Timestamp]],
    out_dir: Path,
    *,
    market: str = "all",
) -> None:
    """写 ``instruments/<market>.txt``：tab 分隔 ``symbol  start  end``."""
    ins_dir = out_dir / "instruments"
    ins_dir.mkdir(parents=True, exist_ok=True)
    lines = [
        f"{sym}\t{start.strftime('%Y-%m-%d')}\t{end.strftime('%Y-%m-%d')}"
        for sym, start, end in instruments
    ]
    (ins_dir / f"{market}.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")


# ────────────────────────────────────────────────────────────────────────────
# akshare 数据源
# ────────────────────────────────────────────────────────────────────────────
def _fetch_via_em(ak: Any, code: str, s: str, e: str, adjust: str) -> pd.DataFrame:
    """东方财富后端（``stock_zh_a_hist``）.中文列名.限速较敏感."""
    df = ak.stock_zh_a_hist(symbol=code, period="daily", start_date=s, end_date=e, adjust=adjust)
    if df is None or df.empty:
        raise RuntimeError("em 返回空数据")
    rename = {
        "日期": "date",
        "开盘": "open",
        "收盘": "close",
        "最高": "high",
        "最低": "low",
        "成交量": "volume",
    }
    df = df.rename(columns=rename)[["date", "open", "close", "high", "low", "volume"]]
    df["date"] = pd.to_datetime(df["date"])
    return df.sort_values("date").reset_index(drop=True)


def _fetch_via_sina(ak: Any, qlib_symbol: str, s: str, e: str, adjust: str) -> pd.DataFrame:
    """新浪后端（``stock_zh_a_daily``）.原生英文列名 + qlib 风格 symbol."""
    df = ak.stock_zh_a_daily(symbol=qlib_symbol, start_date=s, end_date=e, adjust=adjust)
    if df is None or df.empty:
        raise RuntimeError("sina 返回空数据")
    df = df[["date", "open", "close", "high", "low", "volume"]].copy()
    df["date"] = pd.to_datetime(df["date"])
    return df.sort_values("date").reset_index(drop=True)


def fetch_akshare_daily(
    instrument_id: str,
    start: str,
    end: str,
    *,
    adjust: str = "hfq",
    source: str = "auto",
) -> pd.DataFrame:
    """用 akshare 拉单只股票后复权日 K（多后端 fallback）.

    Parameters
    ----------
    instrument_id : ``600000.SH`` / ``000001.SZ`` 风格.
    start, end : ``YYYY-MM-DD``.
    adjust : ``hfq`` 后复权（默认） / ``qfq`` 前复权 / ``""`` 不复权.
    source : ``auto`` 优先东财、失败回落新浪；``em`` 强制东财；``sina`` 强制新浪.

    Returns
    -------
    DataFrame[date, open, close, high, low, volume]，按 date 升序.
    """
    try:
        import akshare as ak
    except ImportError as e:
        raise RuntimeError("akshare 未安装；请 `uv sync` 或装 akshare>=1.12") from e

    m = _SYMBOL_RE.match(instrument_id.strip())
    if not m:
        raise ValueError(f"unsupported instrument_id: {instrument_id!r}")
    code = m["code"]
    qlib_sym = to_qlib_symbol(instrument_id)
    s = start.replace("-", "")
    _end = end.replace("-", "")

    errors: list[str] = []
    backends: list[tuple[str, Callable[[], pd.DataFrame]]] = []
    if source == "auto":
        backends = [
            ("em", lambda: _fetch_via_em(ak, code, s, _end, adjust)),
            ("sina", lambda: _fetch_via_sina(ak, qlib_sym, s, _end, adjust)),
        ]
    elif source == "em":
        backends = [("em", lambda: _fetch_via_em(ak, code, s, _end, adjust))]
    elif source == "sina":
        backends = [("sina", lambda: _fetch_via_sina(ak, qlib_sym, s, _end, adjust))]
    else:
        raise ValueError(f"unknown source: {source!r}")

    for name, fn in backends:
        try:
            df = fn()
            if name != backends[0][0]:
                logger.info("%s: 主源失败，已 fallback 到 %s", instrument_id, name)
            return df
        except Exception as exc:
            errors.append(f"{name}: {exc}")
            continue

    raise RuntimeError(
        f"akshare 全部后端失败 ({instrument_id} {start}~{end}): {' | '.join(errors)}"
    )


# ────────────────────────────────────────────────────────────────────────────
# 端到端：批量导出
# ────────────────────────────────────────────────────────────────────────────
def dump_from_akshare(
    instruments: list[str],
    *,
    start: str,
    end: str,
    out_dir: str | Path,
    adjust: str = "hfq",
    freq: str = "day",
    request_interval: float = 1.5,
    max_retries: int = 3,
    retry_backoff: float = 5.0,
) -> dict[str, object]:
    """从 akshare 批量拉日 K，导出为 Qlib bin 目录.

    Parameters
    ----------
    request_interval : 每只股票请求之间 sleep 秒数，避开东财/akshare IP 限速.
    max_retries : 单只股票拉取失败时重试次数.
    retry_backoff : 重试退避基数（实际 sleep 由 RetryPolicy.delay_for_attempt() 计算）.

    返回值
    ------
    {
        "out_dir": <绝对路径>,
        "n_instruments": <成功导出的股票数>,
        "n_calendar_days": <交易日数>,
        "failed": [<instrument_id>, ...],
    }
    """
    out_path = Path(out_dir).resolve()
    out_path.mkdir(parents=True, exist_ok=True)

    # 第一遍：拉数据 + 收集所有交易日构造 calendar（串行 + 重试 + sleep 抗限速）
    _retry_policy = RetryPolicy(
        max_attempts=max_retries,
        base_delay=retry_backoff,
        backoff_factor=2.0,
        jitter=False,
    )
    raw: dict[str, pd.DataFrame] = {}
    failed: list[str] = []
    all_dates: set[date_type] = set()
    for i, ins in enumerate(instruments):
        if i > 0:
            time.sleep(request_interval)
        df = None
        for attempt in range(1, _retry_policy.max_attempts + 1):
            try:
                df = fetch_akshare_daily(ins, start, end, adjust=adjust)
                break
            except Exception as exc:
                if attempt >= _retry_policy.max_attempts:
                    logger.warning(
                        "%s 拉取失败（已重试 %d 次）: %s", ins, _retry_policy.max_attempts, exc
                    )
                    failed.append(ins)
                else:
                    sleep_s = _retry_policy.delay_for_attempt(attempt)
                    logger.info("%s 第 %d 次失败: %s；%.1fs 后重试", ins, attempt, exc, sleep_s)
                    time.sleep(sleep_s)
        if df is None:
            continue
        raw[ins] = df
        all_dates.update(d.date() for d in df["date"])

    if not raw:
        raise RuntimeError("没有任何股票拉取成功，终止导出")

    calendar = sorted(pd.Timestamp(d) for d in all_dates)
    write_calendar(calendar, out_path, freq=freq)

    # 第二遍：每只股票写 bin
    instruments_meta: list[tuple[str, pd.Timestamp, pd.Timestamp]] = []
    for ins, df in raw.items():
        qsym = to_qlib_symbol(ins)
        try:
            s_dt, e_dt = write_instrument_bins(
                df, qlib_symbol=qsym, out_dir=out_path, calendar=calendar, freq=freq
            )
            instruments_meta.append((qsym, s_dt, e_dt))
        except Exception as exc:
            logger.warning("%s 写 bin 失败: %s", ins, exc)
            failed.append(ins)

    write_instruments(instruments_meta, out_path, market="all")

    return {
        "out_dir": str(out_path),
        "n_instruments": len(instruments_meta),
        "n_calendar_days": len(calendar),
        "failed": failed,
    }


__all__ = [
    "dump_from_akshare",
    "fetch_akshare_daily",
    "from_qlib_symbol",
    "to_qlib_symbol",
    "write_calendar",
    "write_instrument_bins",
    "write_instruments",
]
