"""股票代码到板块名的静态映射：以品种代码查所属板块，未命中回落「其他」。"""

from __future__ import annotations

_STOCK_SECTOR_MAP: dict[str, str] = {
    "600000": "银行",
    "600016": "银行",
    "600036": "银行",
    "601398": "银行",
    "601318": "保险",
    "601628": "保险",
    "600519": "食品饮料",
    "000858": "食品饮料",
    "000651": "家电",
    "000333": "家电",
    "600276": "医药",
    "000538": "医药",
    "000001": "银行",
    "002415": "科技",
    "300750": "新能源",
    "601012": "新能源",
    "600030": "券商",
    "601688": "券商",
}


def get_sector(instrument_id: str) -> str:
    code = instrument_id.split(".")[0]
    return _STOCK_SECTOR_MAP.get(code, "其他")


def infer_board(instrument_id: str) -> str:
    code = instrument_id.split(".")[0] if "." in instrument_id else instrument_id
    suffix = instrument_id.split(".")[-1] if "." in instrument_id else ""

    if suffix == "SH":
        if code.startswith("60"):
            return "沪主板"
        if code.startswith("68"):
            return "科创板"
        return "沪市"
    if suffix == "SZ":
        if code.startswith("00"):
            return "深主板"
        if code.startswith("30"):
            return "创业板"
        return "深市"
    if suffix == "BJ":
        return "北交所"
    return "其他"


__all__ = ["_STOCK_SECTOR_MAP", "get_sector", "infer_board"]
