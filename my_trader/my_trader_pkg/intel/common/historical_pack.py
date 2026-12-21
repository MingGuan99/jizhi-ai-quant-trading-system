"""历史回补封存 pack 的泳道中立实现（2026-11-19，自 ``intel.bc.historical_backfill`` 下沉）。

**为什么在 common**：``st`` 与 ``bc`` 的显式历史回补共用同一套「封存 pack 逐层核验 +
只读日线视图」。原实现住在 ``intel.bc`` 里、由 ``st.historical_backfill`` 反向 import，
形成 ``st → bc → st`` 泳道回边（``tests/test_intel_lane_dependency_scc.py`` 钉住六泳道
导入图无环）。本模块只放**不依赖任何泳道**的输入契约与取数适配：

- ``load_sealed_backfill``：索引条目 → pack 文件 sha256 → purpose/业务日 → 历史合同
  字段 → 三份原件绝对路径与 sha256，逐层核验；任一层不符即显式失败，不复用可疑输入；
- ``HistoricalPackSource``：封存 pack 的只读日线视图（形状同 xtdata），只映射字段与
  日期，不重算任何业务口径；
- ``HistoricalBackfillError``：上述失败的唯一错误类型。

**禁 import 任何泳道**（``my_trader_pkg.intel.<泳道>``）；依赖只有 stdlib、intel 根层
中立工具（``market_data.canonical_sha256`` 函数内导入）与交易日归一唯一实现
``my_trader_pkg.market.xtdata_bar_dates``。
``bc.historical_backfill`` 保留同名 re-export 以稳定既有导入面与错误类型身份。

**``time`` 毫秒是日线交易日的唯一依据**（2026-11-19 #10914）：st/bc 的 market loader 经
``intel.daily_market_data.read_daily_frames`` 取数，该入口会向本视图请求 ``time`` 列并在
``CN_TZ`` 归一业务日。故 ``_DAILY_FIELDS`` 必须含 ``time``；旧 pack 若没有 ``time`` 即显式
抛 ``DailyBarDateError``（缺 time ⇒ 不可用于日期归一），不得回退行 ``date``/索引标签。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
from collections import Counter
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

from my_trader_pkg.market.xtdata_bar_dates import (
    DailyBarDateError,
    normalize_daily_trade_dates,
)

logger = logging.getLogger("intel.common.historical_pack")

#: 历史 pack 必备原件（日线/日历/成员）；index/financial/limit_pool 由调用方适配器补
_REQUIRED_SOURCES = ("stock_daily", "calendar", "sector_members")
#: 历史日全市场包（``pack_kind=historical_day``）的完整必填数据集：
#: 缺任一即视为不可消费（该包由 ``market_data.historical_day_pack`` fail-closed 封存）。
_DAY_PACK_SOURCES = ("limit_pool", "index_daily", "financial")
#: 历史日包的索引家（与 ``universe-backfill`` 索引并列，互不覆盖）。
_DAY_PACK_INDEX = Path("historical-day-pack") / "index.json"
#: 日线数值字段面（pack 原件列名；与 xtdata 1d 同形，含 preClose/suspendFlag）
_DAILY_VALUE_FIELDS = (
    "open",
    "high",
    "low",
    "close",
    "preClose",
    "amount",
    "volume",
    "suspendFlag",
)
#: 日线字段面（``time`` = UTC 毫秒，是交易日归一的唯一依据；#10914 后消费侧必请求）
_DAILY_FIELDS = ("time", *_DAILY_VALUE_FIELDS)
#: 指数字段面（历史复原只取 OHLCV；``time`` 单独随帧返回）
_INDEX_FIELDS = ("open", "high", "low", "close", "volume")


class HistoricalBackfillError(RuntimeError):
    """历史回补输入/沙箱/产物不可用（显式失败，不伪造历史结论）。"""


def sha256_file(path: Path) -> str:
    """文件字节 sha256（分块读取，不把整份原件读进内存）。"""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _index_entries(home: Path, day: _dt.date) -> list[dict[str, Any]]:
    """收集该业务日的封存 pack 条目（``universe-backfill`` 索引 + 历史日包索引）。"""
    universe_index = home / "universe-backfill" / "historical-backfill-index.json"
    day_index = home / _DAY_PACK_INDEX
    if not universe_index.is_file() and not day_index.is_file():
        raise HistoricalBackfillError(f"缺少历史回补索引: {universe_index}")
    entries: list[dict[str, Any]] = []
    if universe_index.is_file():
        document = json.loads(universe_index.read_text(encoding="utf-8"))
        entries.extend(
            dict(entry)
            for entry in document.get("days") or []
            if isinstance(entry, dict)
            and entry.get("business_day") == day.isoformat()
            and entry.get("status") == "SEALED_BACKFILL"
        )
    if day_index.is_file():
        document = json.loads(day_index.read_text(encoding="utf-8"))
        days = document.get("days")
        entry = days.get(day.isoformat()) if isinstance(days, dict) else None
        if isinstance(entry, dict) and entry.get("purpose") == "backfill":
            entries.append(dict(entry))
    return entries


def _required_sources(scope: Mapping[str, Any]) -> tuple[str, ...]:
    """该 pack 必须自带的原件：历史日包要求 6 份齐，universe 回补包仍只要 3 份。"""
    declared = scope.get("required_datasets")
    required: tuple[str, ...] = _REQUIRED_SOURCES
    if (
        isinstance(declared, list)
        and declared
        and all(isinstance(item, str) and item for item in declared)
    ):
        required = tuple(dict.fromkeys(declared))
    if scope.get("pack_kind") == "historical_day":
        required = tuple(dict.fromkeys((*required, *_REQUIRED_SOURCES, *_DAY_PACK_SOURCES)))
    return required


@lru_cache(maxsize=16)
def _decode_backfill_manifest(raw: bytes) -> tuple[dict[str, Any], str]:
    from my_trader_pkg.intel.market_data import canonical_sha256

    pack = json.loads(raw)
    if not isinstance(pack, dict):
        raise HistoricalBackfillError("历史 pack 必须是 JSON 对象")
    return pack, canonical_sha256(pack)


def verify_sealed_backfill_manifest(
    pack_path: Path, day: _dt.date, *, expected_sha: str = "", expected_file_sha: str = ""
) -> tuple[dict[str, Any], str, str]:
    """同一份读取字节核验封存清单身份；大体积引用原件由计算入口另核。"""
    raw = pack_path.read_bytes()
    file_sha = hashlib.sha256(raw).hexdigest()
    pack, payload_sha = _decode_backfill_manifest(raw)
    # 索引里的 ``pack_sha256`` 是 pack **规范载荷**摘要（``MarketInputPack.pack_sha256``
    # = 排序键紧凑 JSON 的 sha256），不是文件字节摘要；两者都接受但至少一项须吻合。
    if expected_sha and expected_sha.lower() not in {payload_sha, file_sha}:
        raise HistoricalBackfillError(f"历史 pack 摘要与声明不符: {pack_path}")
    if expected_file_sha and expected_file_sha.lower() != file_sha:
        raise HistoricalBackfillError(f"历史 pack 文件摘要与声明不符: {pack_path}")
    if pack.get("business_day") != day.isoformat():
        raise HistoricalBackfillError(f"历史 pack 业务日冲突: {pack.get('business_day')!r}")
    if pack.get("purpose") != "backfill":
        raise HistoricalBackfillError(f"历史 pack purpose 非 backfill: {pack.get('purpose')!r}")
    scope = pack.get("expected_scope")
    if not isinstance(scope, dict):
        raise HistoricalBackfillError("历史 pack 缺少 expected_scope")
    if (
        scope.get("historical_backfill") is not True
        or scope.get("execution_blocked") is not True
        or scope.get("promotion_eligible") is not False
        or scope.get("run_kind") != "backfill"
    ):
        raise HistoricalBackfillError("历史 pack 不是显式历史回补合同")
    return pack, payload_sha, file_sha


def load_sealed_backfill(
    home: Path, day: _dt.date, *, pack_path: Path | None = None
) -> dict[str, Any]:
    """读取该业务日的封存 backfill pack；``pack_path`` 显式给出时不查索引。

    逐层核验：索引条目（或显式路径）→ pack 文件 sha256 → purpose/业务日 →
    历史合同字段 → 原件集合（历史日包 6 份、universe 回补包 3 份）的绝对路径与
    sha256。任一层不符即显式失败（不复用可疑历史输入）；``purpose`` 非
    ``backfill`` 一律拒绝（补录包不得冒充生产包）。
    """
    if pack_path is not None:
        entry: dict[str, Any] = {"pack_path": str(Path(pack_path))}
    else:
        entries = _index_entries(home, day)
        if not entries:
            raise HistoricalBackfillError(
                f"{day.isoformat()} 无 SEALED_BACKFILL 历史 pack"
                "（先跑 universe 历史回补或 market_data.historical_day_pack）"
            )
        entry = sorted(
            entries,
            key=lambda item: (str(item.get("created_at") or ""), str(item.get("pack_path") or "")),
        )[-1]
    pack_path = Path(str(entry.get("pack_path") or ""))
    if not pack_path.is_file():
        raise HistoricalBackfillError(f"历史 pack 不存在: {pack_path}")
    pack, payload_sha, file_sha = verify_sealed_backfill_manifest(
        pack_path,
        day,
        expected_sha=str(entry.get("pack_sha256") or ""),
        expected_file_sha=str(entry.get("pack_file_sha256") or ""),
    )
    scope = pack["expected_scope"]
    datasets = pack.get("datasets")
    required = _required_sources(scope)
    if not isinstance(datasets, dict) or not set(required) <= set(datasets):
        raise HistoricalBackfillError(
            "历史 pack 缺少必填原件: " + ", ".join(sorted(set(required) - set(datasets or {})))
        )
    references: dict[str, dict[str, Any]] = {}
    for name in required:
        item = datasets[name]
        if not isinstance(item, dict):
            raise HistoricalBackfillError(f"历史 pack {name} 原件声明非法")
        reference = item.get("reference") or (item.get("provenance") or {}).get("reference")
        if not isinstance(reference, dict):
            raise HistoricalBackfillError(f"历史 pack {name} 缺少原件引用")
        path = Path(str(reference.get("path") or ""))
        if not path.is_absolute() or not path.is_file():
            raise HistoricalBackfillError(f"历史 pack {name} 原件不存在: {path}")
        expected = str(reference.get("sha256") or "").lower()
        if not expected or sha256_file(path) != expected:
            raise HistoricalBackfillError(f"历史 pack {name} 原件摘要不符: {path}")
        references[name] = {"path": path, "sha256": expected}
    metadata_details: dict[str, Any] = {}
    source_reference = scope.get("source_reference")
    if isinstance(source_reference, dict) and source_reference.get("path"):
        try:
            source = json.loads(Path(source_reference["path"]).read_text(encoding="utf-8"))
            details = (source.get("metadata") or {}).get("data")
            if isinstance(details, dict):
                metadata_details = details
        except (OSError, ValueError) as exc:
            logger.warning("历史 pack 来源元信息不可读, 仅用 live 身份: %r", exc)
    return {
        "business_day": day,
        "pack_path": pack_path,
        "pack_sha256": payload_sha,
        "pack_file_sha256": file_sha,
        "pack_id": str(pack.get("pack_id") or pack_path.parent.name),
        "purpose": str(pack.get("purpose")),
        "pack_kind": str(scope.get("pack_kind") or ""),
        "as_of": pack.get("as_of"),
        "cutoff_id": pack.get("cutoff_id"),
        "datasets": sorted(datasets),
        "limit_pool_dataset": datasets.get("limit_pool"),
        "required_datasets": list(required),
        "source_reference": references,
        "metadata_details": metadata_details,
        "historical_available_at": str(scope.get("historical_available_at") or ""),
        "source_observed_at": str(scope.get("source_observed_at") or ""),
        "snapshot_id": str(scope.get("snapshot_id") or ""),
        "auxiliary_snapshot_cutoff": str(scope.get("auxiliary_snapshot_cutoff") or ""),
        "stock_daily_sha256": references["stock_daily"]["sha256"],
        "calendar_sha256": references["calendar"]["sha256"],
        "security_master_sha256": references["sector_members"]["sha256"],
    }


def _day_key(value: Any) -> str:
    text = str(value or "").strip()
    if len(text) == 8 and text.isdigit():
        return text
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return text.replace("-", "")
    return ""


def _truthy_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        out = None
    if out is None or out != out or abs(out) == float("inf"):
        return None
    return out


class HistoricalPackSource:
    """历史 pack 的只读日线视图（形状同 xtdata，供既有 loader 直接消费）。

    只映射字段与日期，不重算任何业务口径：

    - **业务日**：pack 行与指数帧一律按 ``time`` 毫秒在 ``CN_TZ`` 归一，**不读行
      ``date``/xtdata 1d 索引标签**（宿主 TZ 会让 CN 交易日标签整体前移一天）；
      缺 ``time``（#10914 之前的旧 pack）即 ``DailyBarDateError``，不回退 ``date``；
    - **长窗回看**：封存 pack 只覆盖 22 个交易日（日线缺口补件的窗口），而 bc 的
      250 日新高 / 60 日跌幅 / 均线需要 ~260 个交易日。段外回看面由 xtdata 本地
      1d 按 ``time`` 毫秒复原补齐（同源未复权），**pack 覆盖段优先**（封存原件
      与本次历史身份绑定）；不补段则「22 日新高」会被误当「250 日新高」；
    - **证券身份**：pack 快照的 ``PriceTick``/``OpenDate`` 为主，``InstrumentName``/
      ``FloatVolume`` 等只存在于终端的字段由 live ``get_instrument_detail`` 补齐
      （与生产日批同为「当期流通股本」近似）。
    """

    #: 长窗回看（自然日）：260 交易日 ≈ 375 自然日，取 400 留长假余量
    _LOOKBACK_DAYS = 400
    #: live 单批证券数（与 ``board_series_common._BATCH`` 同量级）
    _LIVE_BATCH = 400

    def __init__(
        self,
        identity: dict[str, Any],
        *,
        live_xtdata: Any = None,
        index_candidates: list[str] | None = None,
    ) -> None:
        import pandas as pd

        self.identity = identity
        self.day = identity["business_day"]
        self.live = live_xtdata
        self._pd = pd
        self._details = identity.get("metadata_details") or {}
        self._detail_cache: dict[str, dict[str, Any]] = {}
        self._index_frames: dict[str, Any] | None = None
        self._index_candidates = list(index_candidates or [])
        rows = json.loads(identity["source_reference"]["stock_daily"]["path"].read_text("utf-8"))
        if not isinstance(rows, list) or not rows:
            raise HistoricalBackfillError("历史 pack stock_daily 载荷为空")
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if not isinstance(row, dict):
                raise HistoricalBackfillError("历史 pack stock_daily 行形态非法")
            symbol = str(row.get("symbol") or "")
            day_key = _day_key(row.get("date"))
            if not symbol or not day_key:
                raise HistoricalBackfillError("历史 pack stock_daily 行缺 symbol/date")
            mapped = dict(row)
            mapped["date"] = day_key
            grouped.setdefault(symbol, []).append(mapped)
        pack_frames: dict[str, Any] = {}
        time_error: DailyBarDateError | None = None
        pack_path = identity.get("pack_path")
        for symbol, items in grouped.items():
            items = sorted(items, key=lambda item: str(item["date"]))
            declared = [str(item["date"]) for item in items]
            frame = pd.DataFrame(
                [{field: item.get(field) for field in _DAILY_FIELDS} for item in items],
            )
            try:
                if not any("time" in item for item in items):
                    # 旧 pack（#10914 之前）整份没有 time：说清「缺什么、为什么不能用」，
                    # 不再把它压成含糊的「字段非法」。
                    raise DailyBarDateError(
                        f"历史 pack {pack_path} {symbol}: 日线行缺少 time 列"
                        "（UTC 毫秒时间戳），无法判定中国交易日；按 #10914 的 fail-closed "
                        "口径拒绝回退索引标签，请用带 time 的 pack 重新封存。"
                    )
                days = normalize_daily_trade_dates(frame, context=f"历史 pack {pack_path} {symbol}")
            except DailyBarDateError as exc:
                # 旧 pack（#10914 之前）没有 time：整份 pack 不可用于日期归一。构造期
                # 先记下错误，首次取数时抛（bc --dry-run 仍可读覆盖证据，真取数必失败）。
                if time_error is None:
                    time_error = exc
                keys = declared
            else:
                keys = [day.strftime("%Y%m%d") for day in days]
                if keys != declared:
                    logger.warning(
                        "历史 pack %s %s 行 date=%s 与 time 毫秒归一=%s 不一致，以 time 为准",
                        pack_path,
                        symbol,
                        declared,
                        keys,
                    )
            index = pd.to_datetime(keys, format="%Y%m%d")
            if index.has_duplicates:
                raise HistoricalBackfillError(f"历史 pack {symbol} 日线日期重复")
            frame.index = index
            pack_frames[symbol] = frame
        self._pack_frames = pack_frames
        self._pack_time_error: DailyBarDateError | None = time_error
        self._merged: dict[str, Any | None] = {}
        self.codes = sorted(pack_frames)
        self.theoretical_codes = set(self.codes)

    # ── xtdata 兼容面 ─────────────────────────────────────────────────────
    def get_market_data_ex(
        self,
        field_list: list[str] | None = None,
        stock_list: list[str] | None = None,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
    ) -> dict[str, Any]:
        if period != "1d" or dividend_type != "none" or fill_data is not False:
            raise HistoricalBackfillError("历史 pack 只提供未复权、无填充的真实日线")
        if type(count) is not int or count < -1:
            raise HistoricalBackfillError("历史 pack 日线 count 非法")
        fields = list(field_list or _DAILY_FIELDS)
        unknown = set(fields) - set(_DAILY_FIELDS)
        if unknown:
            raise HistoricalBackfillError(f"历史 pack 日线字段非法: {sorted(unknown)}")
        if self._pack_time_error is not None:
            # 旧 pack 缺 time / time 非正数整毫秒：明确报「不可用于日期归一」，不回退 date。
            raise self._pack_time_error
        lower = _day_key(start_time) or None
        upper = _day_key(end_time) or self.day.strftime("%Y%m%d")
        if upper > self.day.strftime("%Y%m%d"):
            raise HistoricalBackfillError("历史 pack 日线请求越过业务日")
        if lower is not None and lower > upper:
            raise HistoricalBackfillError("历史 pack 日线窗口冲突")
        output: dict[str, Any] = {}
        index_frames = self._indices()
        wanted = [str(symbol) for symbol in stock_list or []]
        stock_frames = self._stock_frames([s for s in wanted if s in self.theoretical_codes])
        for symbol in wanted:
            frames = stock_frames if symbol in self.theoretical_codes else index_frames
            frame = frames.get(symbol)
            if frame is None:
                continue
            keys = [value.strftime("%Y%m%d") for value in frame.index]
            mask = [(lower is None or key >= lower) and key <= upper for key in keys]
            selected = frame.loc[mask, [field for field in fields if field in frame.columns]]
            if count > 0:
                selected = selected.tail(count)
            output[symbol] = selected.copy()
        return output

    def _stock_frames(self, symbols: list[str]) -> dict[str, Any]:
        """合并日线：pack 封存段优先，段外由 xtdata 长窗按 ``time`` 毫秒复原补齐。"""
        missing = [symbol for symbol in symbols if symbol not in self._merged]
        if missing:
            self._load_long_window(missing)
        return {
            symbol: self._merged[symbol]
            for symbol in symbols
            if self._merged.get(symbol) is not None
        }

    def _load_long_window(self, symbols: list[str]) -> None:
        pd = self._pd
        start = (self.day - _dt.timedelta(days=self._LOOKBACK_DAYS)).strftime("%Y%m%d")
        end = (self.day + _dt.timedelta(days=3)).strftime("%Y%m%d")
        live_by_symbol: dict[str, dict[str, dict[str, float | None]]] = {}
        if self.live is not None:
            for offset in range(0, len(symbols), self._LIVE_BATCH):
                batch = symbols[offset : offset + self._LIVE_BATCH]
                try:
                    raw = self.live.get_market_data_ex(
                        list(_DAILY_FIELDS),
                        batch,
                        period="1d",
                        start_time=start,
                        end_time=end,
                        fill_data=False,
                    )
                except Exception as exc:  # 单批失败只留痕，pack 段仍可用
                    logger.warning("长窗日线读取失败 batch=%d: %r", offset, exc)
                    continue
                for symbol, frame in (raw or {}).items():
                    if symbol not in batch or frame is None or len(frame) == 0:
                        continue
                    by_day = self._frame_by_business_day(frame, symbol=symbol)
                    if by_day:
                        live_by_symbol[symbol] = by_day
        for symbol in symbols:
            by_day = dict(live_by_symbol.get(symbol) or {})
            packed = self._pack_frames.get(symbol)
            if packed is not None:
                for index_value, row in packed.iterrows():
                    key = index_value.strftime("%Y%m%d")
                    by_day[key] = {field: _truthy_float(row.get(field)) for field in _DAILY_FIELDS}
            if not by_day:
                self._merged[symbol] = None
                continue
            keys = sorted(by_day)
            self._merged[symbol] = pd.DataFrame(
                [by_day[key] for key in keys],
                index=pd.to_datetime(keys, format="%Y%m%d"),
            )

    def _frame_by_business_day(
        self, frame: Any, *, symbol: str
    ) -> dict[str, dict[str, float | None]]:
        """live 1d 帧 → {业务日: 行}；日期只由 ``time`` 毫秒在 ``CN_TZ`` 归一。

        缺 ``time`` 列或任一 ``time`` 非「正数整毫秒」⇒ ``DailyBarDateError``（fail-closed）。
        禁止回退 SDK 索引标签：宿主时区为美东时标签比北京慢一天（#10914 现场实证）。
        """
        days = normalize_daily_trade_dates(frame, context=f"历史 pack 长窗补件 {symbol}")
        out: dict[str, dict[str, float | None]] = {}
        for day, (_, row) in zip(days, frame.iterrows(), strict=True):
            if day > self.day:
                continue
            values = {field: _truthy_float(row.get(field)) for field in _DAILY_FIELDS}
            if values["close"] is None or values["preClose"] is None:
                continue
            out[day.strftime("%Y%m%d")] = values
        return out

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        cached = self._detail_cache.get(symbol)
        if cached is not None:
            return dict(cached)
        merged = dict(self._details.get(symbol) or {})
        if self.live is not None:
            try:
                live = self.live.get_instrument_detail(symbol) or {}
            except Exception as exc:  # 单只失败不炸装载器（与生产 loader 同纪律）
                logger.debug("live instrument detail 失败 %s: %r", symbol, exc)
                live = {}
            for key in (
                "InstrumentName",
                "FloatVolume",
                "TotalVolume",
                "PriceTick",
                "OpenDate",
                "IsTrading",
                "InstrumentStatus",
            ):
                value = live.get(key)
                if value is not None and value != "":
                    merged[key] = value
        self._detail_cache[symbol] = merged
        return dict(merged)

    def get_financial_data(self, *args: Any, **kwargs: Any) -> Any:
        if self.live is None:
            raise HistoricalBackfillError("历史 pack 不含财务面且无 live 数据源")
        return self.live.get_financial_data(*args, **kwargs)

    def get_stock_list_in_sector(self, sector: str) -> list[str]:
        if sector != "沪深A股":
            raise HistoricalBackfillError("历史 pack 只声明沪深A股清单")
        return list(self.codes)

    # ── 指数（按 time 毫秒在 CN_TZ 复原业务日）────────────────────────────
    def _indices(self) -> dict[str, Any]:
        if self._index_frames is not None:
            return self._index_frames
        frames: dict[str, Any] = {}
        if self.live is None or not self._index_candidates:
            self._index_frames = frames
            return frames
        pd = self._pd
        start = (self.day - _dt.timedelta(days=120)).strftime("%Y%m%d")
        # 留 3 天余量：索引标签前移一天时，真实业务日柱可能落在标签 <= 业务日 处。
        end = (self.day + _dt.timedelta(days=3)).strftime("%Y%m%d")
        for symbol in self._index_candidates:
            try:
                raw = self.live.get_market_data_ex(
                    ["time", *_INDEX_FIELDS],
                    [symbol],
                    period="1d",
                    start_time=start,
                    end_time=end,
                    fill_data=False,
                )
            except Exception as exc:
                logger.warning("指数历史取数失败 %s: %r", symbol, exc)
                continue
            frame = (raw or {}).get(symbol)
            if frame is None or len(frame) == 0:
                continue
            try:
                days = normalize_daily_trade_dates(frame, context=f"历史 pack 指数 {symbol}")
            except DailyBarDateError as exc:
                logger.warning("指数日线不可用于日期归一 %s: %r", symbol, exc)
                continue
            by_day: dict[str, dict[str, float | None]] = {}
            for day, (_, row) in zip(days, frame.iterrows(), strict=True):
                if day > self.day:
                    continue
                values = {field: _truthy_float(row.get(field)) for field in _INDEX_FIELDS}
                if any(value is None for value in values.values()):
                    continue
                values["time"] = _truthy_float(row.get("time"))
                by_day[day.strftime("%Y%m%d")] = values  # 同业务日重复 → 取后者（无填充）
            if not by_day:
                continue
            keys = sorted(by_day)
            frames[symbol] = pd.DataFrame(
                [by_day[key] for key in keys],
                index=pd.to_datetime(keys, format="%Y%m%d"),
            )
        self._index_frames = frames
        return frames

    def coverage_evidence(self) -> dict[str, Any]:
        """封存 pack 覆盖段的有效收盘代码数（不伪造：只数真实数据日行）。"""
        key = self.day.strftime("%Y%m%d")
        last = Counter(
            frame.index[-1].strftime("%Y%m%d")
            for frame in self._pack_frames.values()
            if len(frame) > 0
        )
        return {
            "codes_n": len(self.codes),
            "pack_bars_last_day": last.most_common(5),
            "pack_business_day_codes_n": int(last.get(key, 0)),
            "pack_window_days": max(
                (len(frame) for frame in self._pack_frames.values()), default=0
            ),
            "live_long_window_days": self._LOOKBACK_DAYS,
            "index_symbols": sorted(self._indices()),
        }


__all__ = [
    "HistoricalBackfillError",
    "HistoricalPackSource",
    "load_sealed_backfill",
    "sha256_file",
]
