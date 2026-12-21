"""固定湖仓日线供给：只读原生快照，复用股票池原消费接口。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.lakehouse.daily_history import KEYS, TABLE_NAME, VALUES
from my_trader_pkg.lakehouse.sources.iceberg_source import open_reader
from my_trader_pkg.market.trading_session import previous_trading_day

_SHA = re.compile(r"[0-9a-f]{64}")
_SYMBOL = re.compile(r"[0-9]{6}\.(SH|SZ|BJ)")


def _checked_bytes(path: str, expected: str) -> bytes:
    if not isinstance(path, str) or not Path(path).is_absolute():
        raise ValueError("日线输入引用必须是绝对路径")
    if not isinstance(expected, str) or not _SHA.fullmatch(expected):
        raise ValueError("日线输入必须声明外部 SHA256")
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError(f"日线输入摘要冲突: {path}")
    return raw


def _reference(item: dict[str, Any]) -> bytes:
    return _checked_bytes(item["path"], item["sha256"])


class LakehouseMarket:
    """固定输入的只读适配器；不连接 catalog、不写库、不导入或回退 SDK。"""

    def __init__(self, path: str, sha256: str, *, today: dt.date) -> None:
        pack = json.loads(_checked_bytes(path, sha256))
        if pack.get("schema_version") != 1 or pack.get("table") != f"hx.{TABLE_NAME}":
            raise ValueError("日线输入版本或表身份冲突")
        snapshot = pack.get("snapshot_id")
        if not isinstance(snapshot, str) or not snapshot.isdecimal() or int(snapshot) <= 0:
            raise ValueError("snapshot_id 必须为十进制字符串，禁止浮点转换")
        receipt = json.loads(_reference(pack["import_receipt"]))
        cutoff = dt.date.fromisoformat(receipt["cutoff"])
        observed = dt.datetime.fromisoformat(receipt["source_observed_at"])
        if (
            receipt.get("status") != "IMPORTED"
            or str(receipt.get("snapshot_id")) != snapshot
            or receipt.get("fill_data") is not False
            or receipt.get("price_basis") != "none"
            or cutoff < today
            or observed.tzinfo is None
            or observed.date() < cutoff
        ):
            raise ValueError("日线输入未完成、过期或导入口径冲突")
        source = json.loads(_checked_bytes(receipt["source_manifest"], receipt["source_sha256"]))
        if source.get("component_status") != "NORMAL_RETURN":
            raise ValueError("日线原帧采集未正常完成")
        refs = {
            key: json.loads(_reference(pack[key]))
            for key in ("official_stock_list", "metadata", "official_calendar")
        }
        for item in refs.values():
            captured = dt.datetime.fromisoformat(item["captured_at"])
            if (
                captured.tzinfo is None
                or captured > observed
                or captured.astimezone(CN_TZ).date() != observed.astimezone(CN_TZ).date()
            ):
                raise ValueError("日线元信息时点与封存观察身份冲突")
        stocks = refs["official_stock_list"]
        self.codes = stocks.get("primary")
        if (
            stocks.get("primary_sector") != "沪深A股"
            or not isinstance(self.codes, list)
            or not self.codes
            or len(set(self.codes)) != len(self.codes)
            or any(not isinstance(s, str) or not _SYMBOL.fullmatch(s) for s in self.codes)
        ):
            raise ValueError("官方沪深股票清单缺失或冲突")
        self.details = refs["metadata"]["data"]
        self.calendars = refs["official_calendar"]["data"]
        for market in ("SH", "SZ"):
            days = self.calendars[market]["dates"]
            stamp = today.strftime("%Y%m%d")
            if (
                days != sorted(set(days))
                or stamp not in days
                or days.index(stamp) == 0
                or days[days.index(stamp) - 1] != previous_trading_day(today).strftime("%Y%m%d")
            ):
                raise ValueError("官方日历与消费业务日/前交易日冲突")
        # 从已验证的同一份字节构造 StaticTable，避免再读文件或打开 SQL catalog。
        from pyiceberg.catalog.noop import NoopCatalog
        from pyiceberg.io import load_file_io
        from pyiceberg.table import StaticTable
        from pyiceberg.table.metadata import TableMetadataUtil

        metadata = TableMetadataUtil.parse_raw(_reference(pack["table_metadata"]).decode("utf-8"))
        expected = {
            "daily.schema-version": "1",
            "daily.price-basis": "none",
            "daily.fill-data": "false",
        }
        if any(metadata.properties.get(k) != v for k, v in expected.items()):
            raise ValueError("湖仓日线 schema/填充/复权属性冲突")
        if metadata.snapshot_by_id(int(snapshot)) is None:
            raise ValueError("固定 metadata 不包含声明的 snapshot")
        properties = {
            **metadata.properties,
            "py-io-impl": "my_trader_pkg.lakehouse._windows_fileio.WindowsCompatPyArrowFileIO",
        }
        self.table = StaticTable(
            identifier=("hx", TABLE_NAME),
            metadata=metadata,
            metadata_location=pack["table_metadata"]["path"],
            io=load_file_io(properties),
            catalog=NoopCatalog("pool-readonly"),
        )
        self.snapshot_id = int(snapshot)
        self.today = today
        self.evidence = {
            "input_path": path,
            "input_sha256": sha256,
            "snapshot_id": snapshot,
            "source_observed_at": receipt["source_observed_at"],
            "source_cutoff": receipt["cutoff"],
            "producer_run_id": receipt["run_id"],
            "source_manifest": receipt["source_manifest"],
            "source_sha256": receipt["source_sha256"],
            "import_receipt": pack["import_receipt"],
            "table_metadata": pack["table_metadata"],
            "quality_status": receipt.get("quality_status", "UNKNOWN"),
            "historical_available_at": receipt.get("historical_available_at", "UNKNOWN"),
            "metadata_captured_at": refs["metadata"]["captured_at"],
            "membership": stocks.get("historical_membership", "UNKNOWN"),
        }

    def get_stock_list_in_sector(self, sector: str) -> list[str]:
        if sector != "沪深A股":
            raise ValueError("固定日线输入只声明沪深A股清单")
        return list(self.codes)

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        # 缺失身份继续交原消费方判 UNKNOWN，不能补常量 tick/上市日。
        return dict(self.details.get(symbol) or {})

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
        import pandas as pd

        if period != "1d" or dividend_type != "none" or fill_data is not False:
            raise ValueError("湖仓输入仅支持不填充、不复权的真实 1d")
        fields = field_list or VALUES
        if set(fields) - set(VALUES) or type(count) is not int or count < -1:
            raise ValueError("湖仓日线字段或 count 非法")
        if any(not isinstance(s, str) or not _SYMBOL.fullmatch(s) for s in stock_list):
            raise ValueError("股票代码格式非法")
        # 此输入只声明股票表；原指数缺值仍 UNKNOWN，不另连源或伪造股票代指数。
        symbols = sorted(set(stock_list) & set(self.codes))
        if not symbols or count == 0:
            return {}
        end = dt.date.fromisoformat(end_time) if end_time else self.today
        start = dt.date.fromisoformat(start_time) if start_time else None
        if end > self.today or (start is not None and start > end):
            raise ValueError("湖仓查询越过消费截止或日期窗口冲突")
        quoted = ",".join(f"'{s}'" for s in symbols)
        # 表的 business_month 由原 normalize 从真实 time 派生且是身份分区。
        # 等价月界让库先裁分区，避免对数千历史文件重复绑定整份代码集合。
        predicate = (
            f"business_month <= '{end.strftime('%Y%m')}' AND "
            f"instrument_id IN ({quoted}) AND business_date <= '{end.isoformat()}'"
        )
        if start is not None:
            predicate += (
                f" AND business_month >= '{start.strftime('%Y%m')}'"
                f" AND business_date >= '{start.isoformat()}'"
            )
        # 每次查询重建原生流式 reader；投影/日期/代码由库下推，空 start 保真实全史语义。
        # C-11：逐批只收集分片，读完后每码一次拼接排序；原先每批对已累积帧重复
        # concat+sort，码多批多时成本随批数平方增长。结果与逐批累积逐位一致。
        parts: dict[str, list[Any]] = {}
        reader = open_reader(
            self.table,
            columns=[*KEYS, *fields],
            row_filter=predicate,
            snapshot_id=self.snapshot_id,
        )
        try:
            for batch in reader:
                data = batch.to_pandas()
                for symbol, rows in data.groupby("instrument_id", sort=False):
                    rows = rows.set_index("business_date")[fields]
                    rows.index = pd.to_datetime(rows.index)
                    parts.setdefault(symbol, []).append(rows)
        finally:
            reader.close()
        frames: dict[str, Any] = {}
        for symbol, pieces in parts.items():
            frame = (pd.concat(pieces) if len(pieces) > 1 else pieces[0]).sort_index()
            # count 取真实存在 bars；不按日历倒推固定窗，不填停牌/上市缺柱。
            frames[symbol] = frame.tail(count) if count > 0 else frame
        if any(frame.index.has_duplicates for frame in frames.values()):
            raise ValueError("湖仓返回同码同日重复，不得静默去重")
        return frames

    def get_trading_dates(
        self, market: str, start_time: str = "", end_time: str = "", count: int = -1
    ) -> list[int]:
        """xtdata 兼容: 返回已校验官方日历的毫秒时间戳, 不另连源或补假日。

        消费方 (可投域上市年龄) 需要同源官方日历; 本适配器已持有导入时校验过的
        日历, 直接投影, 不新增第二份日历来源, 也不把缺失日期猜成交易日。
        """
        calendar = self.calendars.get(market)
        if not isinstance(calendar, dict) or not isinstance(calendar.get("dates"), list):
            raise ValueError(f"固定日线输入未声明 {market} 官方日历")
        if type(count) is not int or count < -1:
            raise ValueError("交易日 count 非法")
        days = [str(day) for day in calendar["dates"]]
        if end_time:
            days = [day for day in days if day <= end_time]
        if start_time:
            days = [day for day in days if day >= start_time]
        if count > 0:
            days = days[-count:]
        return [
            int(dt.datetime.strptime(day, "%Y%m%d").replace(tzinfo=CN_TZ).timestamp() * 1000)
            for day in days
        ]


def daily_market_inputs(path: str, sha256: str, *, today: dt.date) -> LakehouseMarket:
    """正式入口需显式路径和外部摘要；缺证据拒绝，不选 latest 或导入 SDK。"""
    if not path or not sha256:
        raise ValueError("正式日线消费须同时提供 --daily-market-input 与 --daily-market-sha256")
    return LakehouseMarket(path, sha256, today=today)


def daily_market_reference_from_state(
    state_dir: str, *, expected_day: dt.date | None = None
) -> tuple[str, str]:
    """开发调度按显式湖仓水位解析固定引用；不扫描 latest、不回退 SDK。

    expected_day=None 供缺口恢复按源数据日重绑: 仍校验水位与收据身份, 但不
    要求水位业务日等于目标日 —— 恢复的源数据日早于当前水位, LakehouseMarket
    仍按 today=源数据日 只读 PIT 窗口。
    """
    home = Path(state_dir)
    if not state_dir or not home.is_absolute():
        raise ValueError("开发日线消费必须显式配置绝对湖仓目录")
    home = home.resolve()
    watermark = json.loads((home / "stock-daily-watermark.json").read_text(encoding="utf-8"))
    if (
        not isinstance(watermark, dict)
        or watermark.get("status") != "IMPORTED"
        or (expected_day is not None and watermark.get("cutoff") != expected_day.isoformat())
    ):
        raise ValueError("开发日线水位未完成或不属于本次业务日")
    run_id = watermark.get("run_id")
    if (
        not isinstance(run_id, str)
        or re.fullmatch(r"[0-9]{8}-[0-9]{6}-[0-9a-f]{8}", run_id) is None
    ):
        raise ValueError("开发日线水位缺少合法导入身份")
    receipt_path = home / "daily-history-runs" / f"{run_id}.json"
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    if not isinstance(receipt, dict) or any(
        receipt.get(key) != watermark.get(key)
        for key in ("run_id", "status", "cutoff", "source_observed_at")
    ):
        raise ValueError("开发日线水位与导入收据身份冲突")
    reference_path = receipt_path.with_name(f"{run_id}-reference.json")
    raw = reference_path.read_bytes()
    reference = json.loads(raw)
    if (
        not isinstance(reference, dict)
        or not isinstance(reference.get("import_receipt"), dict)
        or Path(reference["import_receipt"].get("path", "")).resolve() != receipt_path
    ):
        raise ValueError("开发日线引用未绑定水位声明的导入收据")
    return str(reference_path), hashlib.sha256(raw).hexdigest()


def daily_market_inputs_from_state(state_dir: str, *, today: dt.date) -> LakehouseMarket:
    """开发调度按显式湖仓水位绑定本日固定引用；不扫描 latest、不回退 SDK。"""
    path, sha256 = daily_market_reference_from_state(state_dir, expected_day=today)
    return daily_market_inputs(path, sha256, today=today)
