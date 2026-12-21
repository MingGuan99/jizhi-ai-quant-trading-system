"""六泳道文件输入的只读装配；复用固定快照及既有算法，不连接 SDK。"""

from __future__ import annotations

import datetime as dt
import time
from collections import Counter
from collections.abc import Callable, Mapping
from functools import partial
from typing import Any, TypeGuard

from my_trader_pkg.intel.market_data import MarketInputPack
from my_trader_pkg.intel.market_data.errors import MarketInputError
from my_trader_pkg.intel.market_data.financial_inputs import FINANCIAL_FIELDS
from my_trader_pkg.intel.market_data.lane_resolver import resolve_lane_input, validate_limit_rows
from my_trader_pkg.intel.market_data_sync import feed_freshness
from my_trader_pkg.lakehouse.daily_history import VALUES, normalize

#: 文件输入按合同**显式可选缺失**的维度 (审计 MS-03, 2026-11-24): 不计 ``degraded``,
#: 由产物 / 心跳 / 派发证明的 ``optional_missing_dimensions`` 留痕。``sw1_industry``:
#: 输入包 ``sector_members`` 只声明「沪深A股」集合 (``daily_inputs`` 拒收 industry/theme/
#: concept 列)。2026-12-03 起包内另有独立数据集 ``industry_sw1`` (封包时全市场申万一级
#: 映射, 只登记为 bc_scan 的 optional 并仅由 bc 消费); ms_scan 未登记、未接线, 对 ms 而言
#: 仍是缺失维: 只令行业 PE 中枢为 None (事件 PE_up 等行业估值维缺测), 引擎 A 五维评分
#: 不读行业。真降级 (计入 ``missing_file_dimensions``) 不得含本表维度。
OPTIONAL_FILE_DIMENSIONS: dict[str, tuple[str, ...]] = {"ms_scan": ("sw1_industry",)}


def _str_list(value: Any) -> TypeGuard[list[str]]:
    """心跳维度证据须是非空字符串列表 (缺失 / 非法形态都不算证据)."""
    return isinstance(value, list) and bool(value) and all(isinstance(v, str) for v in value)


def degrading_dimensions_ok(batch: str, missing: Any) -> bool:
    """派发证明的 rc=1 降级证据 (MS-03): 仅 ms_scan 发布降级结论, 证据须为非空字符串
    列表且不含合同可选缺失维 (SW1 单独或混入都不算降级证据)."""
    optional = set(OPTIONAL_FILE_DIMENSIONS.get(batch, ()))
    return batch == "ms_scan" and _str_list(missing) and not set(missing) & optional


def optional_dimension_trace(heartbeat: Mapping[str, Any]) -> dict[str, list[str]]:
    """心跳中的可选缺失维 → 派发证明留痕字段; 缺失 / 非法形态不留键."""
    dims = heartbeat.get("optional_missing_dimensions")
    return {"optional_missing_dimensions": list(dims)} if _str_list(dims) else {}


def _symbols(codes: list[str]) -> list[str]:
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    result: list[str] = []
    for code in codes:
        symbol = route_plain_to_xt_symbol(code)
        if symbol is None:
            raise MarketInputError(f"证券代码无法解析: {code}")
        result.append(symbol)
    return result


def _day(value: str) -> dt.date:
    return dt.date.fromisoformat(value)


def price_window_start(batch: str, day: dt.date) -> dt.date:
    """按批给出日线装载起点（C-11）：bc 只装自身消费的回看窗，其余泳道窗口不变。

    bc_scan 复用 ``bc.market_loader.lookback_start``（业务日前 260 个交易日，交易日历
    换算），与 bc 装载器逐日读取的窗口同源，读数逐位不变；lt/mt/ms 等仍用长线
    ``PRICE_LOOKBACK_DAYS`` 自然日窗口（长窗因子依赖更早日线，行为与产物不变）。
    """
    if batch == "bc_scan":
        from my_trader_pkg.intel.bc.market_loader import lookback_start

        return lookback_start(day)
    from my_trader_pkg.intel.lt.factors import PRICE_LOOKBACK_DAYS

    return day - dt.timedelta(days=PRICE_LOOKBACK_DAYS)


class PoolFileInputs:
    """一次校验绑定文件，按请求代码/长窗重验真实日线；缺失不补零。

    ``historical_date`` 是显式历史日（``purpose=backfill`` 包必须与包
    ``business_day`` 同日）；缺省时**只对 backfill 包**回落到调用方已给的
    ``day``（该日同时由 ``resolve_lane_input(expected_business_day=day)`` 钉住），
    生产当日包仍传 ``None``，行为不变。
    """

    def __init__(
        self,
        pack: MarketInputPack,
        batch: str,
        codes: list[str],
        day: dt.date,
        *,
        historical_date: dt.date | None = None,
        pool_business_day: dt.date | None = None,
    ):
        import pandas as pd

        from my_trader_pkg.intel.lakehouse_market import LakehouseMarket

        # C-11 分段计时（秒）：只留痕、不参与判定；bc 由装载器并入 ``stats.timings``。
        self.timings: dict[str, float] = {}
        mark = time.perf_counter()

        def _lap(name: str) -> None:
            nonlocal mark
            now = time.perf_counter()
            self.timings[name] = round(now - mark, 3)
            mark = now

        payload = getattr(pack, "payload", pack)
        if (
            historical_date is None
            and isinstance(payload, dict)
            and payload.get("purpose") == "backfill"
        ):
            historical_date = day
        resolution = resolve_lane_input(
            pack, batch, expected_business_day=day, historical_date=historical_date
        )
        self.day = day
        self.rows = {
            name: resolution.read_json_rows(name)
            for name in (*resolution.required, *resolution.optional)
            if name in pack.payload["datasets"] or name in pack.payload["artifacts"]
        }
        if batch == "bc_scan":
            codes = sorted(
                set(codes)
                | {
                    str(row["code"])
                    for row in self.rows["limit_pool"]
                    if row.get("record_type") == "event"
                }
            )
        symbols = _symbols(codes)
        self.stock_symbols = frozenset(symbols)
        _lap("input_resolve_s")
        self.financial_evidence = self._bind_financial(
            batch, payload, pool_business_day=pool_business_day
        )
        self.details = self._unique_rows("instrument_detail")
        self.financial = self._unique_rows("financial")
        self.isolate_financial()
        if "limit_pool" in self.rows:
            validate_limit_rows(self.rows["limit_pool"], day, self.stock_symbols)
        _lap("input_financial_s")
        # 按批传回看窗口（C-11）：bc 为 260 个交易日，其余泳道沿用长线窗口。
        start = price_window_start(batch, day)
        self.price_window_start = start
        daily = resolution.input_item("stock_daily")
        origin = resolution.evidence["inputs"]["stock_daily"]
        self.stock_price_source = {
            "mode": "market_input_file",
            "purpose": resolution.evidence["purpose"],
            "source_kind": origin["source_kind"],
            "producer_id": origin["producer_id"],
            "producer_run_id": origin["producer_run_id"],
            "pack_sha256": resolution.pack_sha256,
            "reference_sha256": daily["reference"]["sha256"],
        }
        capability = daily.get("capability_evidence") or {}
        ref = capability.get("daily_snapshot_ref")
        if ref is not None:
            if not isinstance(ref, dict) or set(ref) != {"path", "sha256"}:
                raise MarketInputError("stock_daily 固定快照引用非法")
            self.stock_price_source["daily_snapshot_sha256"] = ref["sha256"]
            market = LakehouseMarket(ref["path"], ref["sha256"], today=day)
            frames = market.get_market_data_ex(
                [], symbols, start_time=start.isoformat(), end_time=day.isoformat(), fill_data=False
            )
        else:
            frames = self._frames(self.rows["stock_daily"])
        _lap("input_price_read_s")
        self.frames: dict[str, Any] = {}
        for symbol in symbols:
            frame = frames.get(symbol)
            if frame is None or frame.empty:
                continue
            frame = frame.copy()
            frame.index = pd.to_datetime(frame.index)
            frame = frame.loc[(frame.index.date >= start) & (frame.index.date <= day)].sort_index()
            if frame.empty:
                continue
            # 逐码规范化校验不得为提速省略（C-11 约束）；窗口内每码仍过 ``normalize``。
            self._validate_frame(symbol, frame)
            # 长窗只决定原算法各子因子是否可算，不能升级为整股准入条件。
            self.frames[symbol] = frame
        _lap("input_price_validate_s")
        counts = Counter(frame.index[-1].strftime("%Y%m%d") for frame in self.frames.values())
        freshness = feed_freshness(
            dict(counts), day.strftime("%Y%m%d"), expected_n=len(set(symbols))
        )
        if not freshness["ok"]:
            raise MarketInputError(
                f"{batch} 日线缺失或覆盖失效: "
                f"covered={len(self.frames)}/{len(set(symbols))}, freshness={freshness}"
            )
        for symbol, frame in self._frames(self.rows.get("index_daily", [])).items():
            if symbol in self.stock_symbols:
                raise MarketInputError("指数与股票身份冲突")
            self._validate_frame(symbol, frame)
            self.frames[symbol] = frame

    def _bind_financial(
        self, batch: str, payload: Any, *, pool_business_day: dt.date | None = None
    ) -> dict[str, Any] | None:
        """显式声明本批财务输入的 as-of（pool_contract C2）。

        当日 pack 自带 financial → 滞后 0；lagged 泳道（lt/mt）缺当日财务时只沿用
        上限内最近一份已封存补件，超限抛错由泳道 fail-closed 保留旧结论。其余泳道
        （bc/ms）缺财务即按 optional 置空，不在此补数。历史回补包从不沿用滞后财务：
        lt 回补包由回补合同（backfill_required）保证自带财务，mt 维持原 optional 口径。
        shadow/measurement/test 包同样不沿用，但缺财务必须显式声明降级（B2），不得静默。
        """
        from my_trader_pkg.intel.market_data.financial_lag import (
            absent_financial_evidence,
            resolve_lagged_financial,
            same_day_evidence,
        )
        from my_trader_pkg.intel.market_data.registry import get_batch_requirement

        if "financial" in self.rows:
            return same_day_evidence(self.day, pool_business_day=pool_business_day)
        if "financial" not in get_batch_requirement(batch).lagged:
            return None
        purpose = payload.get("purpose") if isinstance(payload, dict) else None
        if purpose == "backfill":
            return None
        if purpose != "production":
            return absent_financial_evidence(str(purpose))
        lagged = resolve_lagged_financial(self.day, pool_business_day=pool_business_day)
        self.rows["financial"] = lagged.rows
        return dict(lagged.evidence)

    @staticmethod
    def _frames(rows: list[dict[str, Any]]) -> dict[str, Any]:
        import pandas as pd

        frames: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            symbol = row.get("symbol")
            if not isinstance(symbol, str) or not symbol:
                raise MarketInputError("日线缺 symbol")
            frames.setdefault(symbol, []).append(row)
        result = {}
        for symbol, values in frames.items():
            frame = pd.DataFrame(values)
            if "date" not in frame:
                raise MarketInputError("日线缺 date")
            frame.index = pd.to_datetime(frame.pop("date").map(_day))
            result[symbol] = frame.sort_index()
        return result

    def _validate_frame(self, symbol: str, frame: Any) -> None:
        if frame.empty:
            return
        from pandas.api.types import is_bool_dtype, is_numeric_dtype

        for field in VALUES:
            if (
                field not in frame
                or is_bool_dtype(frame[field].dtype)
                or not is_numeric_dtype(frame[field].dtype)
            ):
                raise MarketInputError(f"{symbol} 日线字段必须为实数: {field}")
        if frame.index.has_duplicates:
            raise MarketInputError(f"{symbol} 日线日期重复")
        data = frame.copy()
        data["stock_code"] = symbol
        data["business_date"] = data.index.strftime("%Y%m%d")
        normalize(data, symbols={symbol}, cutoff=self.day)

    def limit_events(self, day: dt.date) -> list[dict[str, Any]]:
        return [
            dict(row)
            for row in self.rows["limit_pool"]
            if row["record_type"] == "event" and row["biz_date"] == day.isoformat()
        ]

    def _unique_rows(self, dataset: str) -> dict[str, dict[str, Any]]:
        result = {}
        for row in self.rows.get(dataset, []):
            symbol = row.get("symbol")
            if not isinstance(symbol, str) or symbol in result:
                raise MarketInputError(f"{dataset} symbol 缺失或重复")
            result[symbol] = row
        return result

    def isolate_financial(self) -> dict[str, Any]:
        """单票隔离财务坏行（LM-05）：坏票整票剔除按未知处理，占比超阈值才整体拒绝。

        三类披露错误（报告期晚于披露、披露晚于业务日、重复）与结构/数值非法分别分类；
        隔离数量与原因写入 ``financial_isolation`` 并并入 ``financial_evidence``
        （置 degraded 与 note），由 lt/mt 心跳与产物 meta 透出。
        """
        from my_trader_pkg.intel.market_data.financial_isolation import (
            IsolationLog,
            describe_by_reason,
            first_financial_defect,
            load_isolation_policy,
        )

        tables = {"history": FINANCIAL_FIELDS, "jgjj_history": ("value",)}
        log = IsolationLog()
        for symbol, item in list(self.financial.items()):
            produced = item.get("isolated_reason")
            if produced is not None:
                # 生产侧已隔离的票（空表 + isolated_reason）并入同一计数，统一按阈值判定。
                log.add(
                    symbol,
                    str(item.get("isolated_table") or "history"),
                    str(produced),
                    str(item.get("isolated_detail") or "生产侧已隔离"),
                )
                continue
            defect = first_financial_defect(item, self.day, tables)
            if defect is not None:
                log.add(symbol, *defect)
        policy = load_isolation_policy()
        log.enforce(len(self.financial), scope="财务输入", policy=policy)
        for symbol in log.items:
            del self.financial[symbol]
        summary = log.summary(len(self.financial) + len(log), policy)
        self.financial_isolation = summary
        evidence = self.financial_evidence
        if summary["isolated_n"] and evidence is not None:
            reasons = describe_by_reason(summary["by_reason"])
            iso_note = (
                f"财务坏票隔离 {summary['isolated_n']}/{summary['total_n']} 只"
                f"（{reasons}），按未知处理，本快照降级"
            )
            note = f"{evidence['note']}；{iso_note}" if evidence.get("note") else iso_note
            self.financial_evidence = {
                **evidence,
                "degraded": True,
                "note": note,
                "isolation": summary,
            }
        return summary

    def get_market_data_ex(
        self,
        field_list: list[str],
        stock_list: list[str],
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
    ) -> dict[str, Any]:
        if period != "1d" or dividend_type != "none" or fill_data is not False:
            raise MarketInputError("文件输入只支持真实不复权日线")
        fields = field_list or VALUES
        if set(fields) - set(VALUES) or type(count) is not int or count < -1:
            raise MarketInputError("日线字段/count 非法")
        end = _day(end_time) if end_time else self.day
        start = _day(start_time) if start_time else dt.date.min
        if end > self.day or start > end:
            raise MarketInputError("日线请求越过绑定业务日")
        result = {}
        for symbol in stock_list:
            frame = self.frames.get(symbol)
            if frame is None:
                continue
            selected = frame.loc[(frame.index.date >= start) & (frame.index.date <= end), fields]
            if count >= 0:
                selected = selected.tail(count) if count else selected.iloc[:0]
            result[symbol] = selected.copy()
        return result

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        return dict(self.details.get(symbol) or {})

    def load_price_series_meta(
        self, symbols: list[str], *, as_of: dt.date | None = None
    ) -> dict[str, Any]:
        if as_of != self.day:
            raise MarketInputError("价格因子业务日与文件输入不一致")
        return {
            symbol.split(".")[0]: {
                "closes": frame.close.tolist(),
                "last_date": frame.index[-1].strftime("%Y%m%d"),
                "bar_dates": [stamp.strftime("%Y%m%d") for stamp in frame.index],
            }
            for symbol in symbols
            if (frame := self.frames.get(symbol)) is not None and not frame.empty
        }

    def load_price_series(
        self, symbols: list[str], *, as_of: dt.date | None = None
    ) -> dict[str, Any]:
        return {
            code: item["closes"]
            for code, item in self.load_price_series_meta(symbols, as_of=as_of).items()
        }

    def load_financial_history(
        self, symbols: list[str], *, as_of: dt.date | None = None
    ) -> dict[str, Any]:
        from my_trader_pkg.intel.lt.factors import days_in_years

        if as_of != self.day:
            raise MarketInputError("财务因子业务日与文件输入不一致")
        start = self.day - dt.timedelta(days=days_in_years(4))
        return {
            symbol.split(".")[0]: sorted(
                [
                    dict(row)
                    for row in self.financial.get(symbol, {}).get("history", [])
                    if start <= _day(row["ann_time"]) <= self.day
                ],
                key=lambda row: (row["ann_time"], row.get("timetag") or ""),
            )
            for symbol in symbols
            if self.financial.get(symbol, {}).get("history")
        }

    def load_volume_series(
        self, symbols: list[str], *, as_of: dt.date | None = None
    ) -> dict[str, Any]:
        if as_of != self.day:
            raise MarketInputError("成交量业务日不一致")
        return {
            symbol.split(".")[0]: self.frames[symbol].volume.tolist()
            for symbol in symbols
            if symbol in self.frames
        }

    def load_sw1_industry_map(self, codes: list[str]) -> dict[str, str]:
        raise MarketInputError("输入包未声明 SW1 行业分类，行业估值维保持未知")

    def open_preclose(
        self, codes: list[str], day: dt.date
    ) -> tuple[dict[str, float], dict[str, float]]:

        frames = self.get_market_data_ex(
            ["open", "preClose"],
            _symbols(codes),
            start_time=day.isoformat(),
            end_time=day.isoformat(),
            fill_data=False,
        )
        return (
            {
                symbol.split(".")[0]: float(frame.iloc[-1].open)
                for symbol, frame in frames.items()
                if not frame.empty
            },
            {
                symbol.split(".")[0]: float(frame.iloc[-1].preClose)
                for symbol, frame in frames.items()
                if not frame.empty
            },
        )

    def rps60(self, codes: list[str]) -> dict[str, float | None]:
        from my_trader_pkg.intel.ms.transfer import default_rps60_loader

        return default_rps60_loader(
            codes,
            universe_codes=[symbol.split(".")[0] for symbol in self.stock_symbols],
            as_of=self.day,
            price_loader=self.load_price_series,
        )

    def jgjj(self, symbols: list[str]) -> dict[str, float]:
        from my_trader_pkg.intel.bc.market_loader import jgjj_asof

        start = (self.day - dt.timedelta(days=400)).strftime("%Y%m%d")
        out = {}
        for symbol in symbols:
            rows = self.financial.get(symbol, {}).get("jgjj_history", [])
            value = jgjj_asof(
                [
                    (row["timetag"], row["ann_time"], row["value"])
                    for row in rows
                    if row.get("value") is not None and row["value"] > 0 and row["timetag"] >= start
                ],
                self.day,
            )
            if value is not None:
                out[symbol.split(".")[0]] = value
        return out


def _load(
    pack: MarketInputPack,
    batch: str,
    cfg: Any,
    *args: Any,
    historical_date: dt.date | None = None,
    pool_business_day: dt.date | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    if batch == "bc_scan":
        from my_trader_pkg.intel.bc.market_loader import _default_market_loader

        codes, day = args
        source = PoolFileInputs(pack, batch, codes, day, historical_date=historical_date)
        output = _default_market_loader(
            cfg,
            sorted(symbol.split(".")[0] for symbol in source.stock_symbols),
            day,
            xtdata=source,
            jgjj_loader=source.jgjj,
        )
        # C-11：文件输入段与装载段计时合并，由 bc_scan 写入 ``stats.timings``。
        output["timings"] = {**source.timings, **(output.get("timings") or {})}
        output["financial_evidence"] = source.financial_evidence
        output["limit_pool_rows"] = [
            row
            for row in source.rows["limit_pool"]
            if row.get("record_type") == "event" and row.get("biz_date") == day.isoformat()
        ]
        from my_trader_pkg.market.trading_session import previous_trading_day

        prev = previous_trading_day(day).isoformat()
        output["limit_pool_observed_days"] = [
            row["biz_date"]
            for row in source.rows["limit_pool"]
            if row["record_type"] == "observation"
        ]
        output["limit_pool_prev_rows"] = [
            row
            for row in source.rows["limit_pool"]
            if row.get("record_type") == "event" and row.get("biz_date") == prev
        ]
        # 全市场申万一级映射原样交给 bc（R1 唯一行业口径）；旧包无该数据集即 None，
        # 由 ``bc.theme.universe_industry`` 统一判为「行业源不可用」。
        output["industry_sw1"] = source.rows.get("industry_sw1")
        return output
    st, codes, *rest = args
    day = kwargs.get("as_of") or kwargs.get("biz_date")
    if not isinstance(day, dt.date):
        raise MarketInputError("文件输入必须显式传业务日")
    source = PoolFileInputs(
        pack,
        batch,
        codes,
        day,
        historical_date=historical_date,
        pool_business_day=pool_business_day,
    )
    if batch == "lt_scan":
        from my_trader_pkg.intel.lt.pools import _default_factor_loader

        out = _default_factor_loader(cfg, st, codes, *rest, **kwargs, data_source=source)
        # 保留键（码键为 6 位数字不可能撞名），与 __feed_day_counts__ 同款。
        out["__financial__"] = source.financial_evidence
        return out
    from my_trader_pkg.intel.mt.pools import _default_factor_loader as mt_loader

    loaded = mt_loader(cfg, st, codes, **kwargs, data_source=source)
    loaded["financial_evidence"] = source.financial_evidence
    return loaded


def file_loader(
    pack: MarketInputPack, batch: str, *, historical_date: dt.date | None = None
) -> Any:
    """显式文件装载器工厂；不向 pack 挂载 callable。

    ``historical_date`` 只由历史回补入口显式传入（``purpose=backfill`` 包）；生产
    当日路径保持缺省 ``None``。装载器内部仍复用同一 ``resolve_lane_input`` 闸。
    """
    if not isinstance(pack, MarketInputPack) or batch not in {"lt_scan", "mt_scan", "bc_scan"}:
        raise MarketInputError("文件装载器需要已解析的泳道输入包")
    return partial(_load, pack, batch, historical_date=historical_date)


def bind_financial_policy_day(
    loader: Callable[..., dict[str, Any]], *, pool_business_day: dt.date
) -> Callable[..., dict[str, Any]]:
    """给文件装载器绑定财务限额使用的池日，保留其他注入装载器的调用合同。"""
    if isinstance(loader, partial) and loader.func is _load:
        return partial(loader, pool_business_day=pool_business_day)
    return loader
