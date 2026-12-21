"""同日官方原件的辅助投影和独立封存；不取数、不发布行情包。"""

from __future__ import annotations

import calendar
import datetime as dt
import math
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.tradability import _name_is_banned

if TYPE_CHECKING:
    from my_trader_pkg.intel.lakehouse_market import LakehouseMarket

#: 成员域的唯一裁剪规则：上市日不晚于业务日，且（退市日可判定时）业务日不晚于退市日。
#: stock_daily / sector_members / instrument_detail 三份数据集同口径（历史日包）。
#: 规则常量放在成员面组装的同一模块，历史日捕获侧直接复用，避免两份口径漂移。
INSTRUMENT_DETAIL_DOMAIN_RULE = "open_date_lte_business_day_lte_expire_date"

#: ``ExpireDate`` 有效区间下界 = A 股最早真实交易日（上交所 1990-12-19）。
DELIST_DATE_FLOOR = dt.date(1990, 12, 19)
#: ``ExpireDate`` 有效区间上界：远期真实日期不会越过 2100 年。
DELIST_DATE_CEILING = dt.date(2100, 12, 31)

#: 捕获清单/收据里样例条数上限（排除清单与域不一致样例共用，完整计数另记）。
DOMAIN_SAMPLE_SIZE = 3

#: 「退市日未知」的显式哨兵：缺失/远期哨兵/伪日期/日历非法共用这一个表示，
#: 与「已可判定的退市日」（真实 ``date``）区分；调用方一律用它判未知，
#: 不写「异常路径返回 None」的 fail-open 分支（未知来自正常路径的形态校验）。
EXPIRE_DATE_UNKNOWN: dt.date | None = None

#: 当期股本字段（官方 ``get_instrument_detail``：FloatVolume 流通股本 / TotalVolume
#: 总股本，单位股）。bc 作顶闸与小市值送转腿的唯一股本来源（``bc.market_loader``）。
SHARE_CAPITAL_FIELDS: tuple[str, ...] = ("FloatVolume", "TotalVolume")

#: 股本口径声明：QMT 只给「观测时点的当期股本」，不提供历史股本序列。
#: 元信息观测日 == 业务日时为当日快照；晚于业务日（历史回补/历史日包）即非 PIT。
SHARE_CAPITAL_SAME_DAY = "same_day_snapshot"
SHARE_CAPITAL_NOT_PIT = "current_snapshot_not_pit"


def share_capital_value(raw: Any) -> float | None:
    """股本原件 → 有限正数；其余（缺失/bool/非数值/NaN/±Inf/≤0）一律 ``None``。

    这是股本归一的**唯一实现**（采集白名单与辅助投影共用）。``None`` 是显式缺失，
    由调用方写进 ``metadata_missing``；**禁止降零**（0 股本会把小市值腿判成恒真、
    把作顶换手判成除零，见 ``upstream_parse_zero_guard.md``）。
    """
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        return None
    return value


def share_capital_checks(
    rows: Sequence[Any], coverage: Any, *, business_day: str, captured_day: str
) -> dict[str, bool]:
    """股本两字段的独立质量核对（生产辅助输入与历史日包共用）。

    每行每个字段必须是「有限正数」或「显式缺失」（值为 ``None`` 且列入
    ``metadata_missing``）；覆盖率里的已知计数与行面一致，``as_of`` 等于元信息观测日
    （``captured_day``，ISO），PIT 声明当且仅当观测日 == 业务日（``business_day``，ISO）。
    """
    valid = True
    known = dict.fromkeys(SHARE_CAPITAL_FIELDS, 0)
    for row in rows:
        missing = row.get("metadata_missing") if isinstance(row, Mapping) else None
        if not isinstance(missing, list):
            return {
                "share_capital_finite_positive_or_missing": False,
                "share_capital_coverage_truthful": False,
            }
        for field in SHARE_CAPITAL_FIELDS:
            value = row.get(field)
            if value is None:
                valid &= field in missing
            else:
                valid &= (
                    share_capital_value(value) is not None
                    and type(value) is float
                    and field not in missing
                )
                known[field] += 1
    declared = coverage.get("share_capital") if isinstance(coverage, Mapping) else None
    return {
        "share_capital_finite_positive_or_missing": bool(valid),
        "share_capital_coverage_truthful": isinstance(declared, Mapping)
        and declared.get("known_n") == known
        and declared.get("basis") in (SHARE_CAPITAL_SAME_DAY, SHARE_CAPITAL_NOT_PIT)
        and declared.get("pit") is (declared.get("basis") == SHARE_CAPITAL_SAME_DAY)
        and declared.get("as_of") == captured_day
        and declared.get("pit") is (captured_day == business_day),
    }


def parse_open_date(symbol: str, raw: Any) -> dt.date | None:
    """``OpenDate`` 原件 → date；缺失返回 None，非法形态/日期抛 ``ValueError``。

    这是明细上市日解析的**唯一实现**（生产辅助输入与历史日包的域裁剪共用）：
    缺失（空串/None）沿用「未知上市日」合同；非 8 位十进制或非法日历日期一律
    fail-closed，不猜、不落成 None 冒充缺失。
    """
    if raw in (None, ""):
        return None
    if not isinstance(raw, str) or len(raw) != 8 or not raw.isdecimal():
        raise ValueError(f"{symbol} OpenDate 非法")
    try:
        return dt.datetime.strptime(raw, "%Y%m%d").replace(tzinfo=CN_TZ).date()
    except ValueError as exc:
        raise ValueError(f"{symbol} OpenDate 非法") from exc


def parse_expire_date(symbol: str, raw: Any) -> dt.date | None:
    """``ExpireDate`` 原件 → date；哨兵/伪日期/缺失/日历非法返回 :data:`EXPIRE_DATE_UNKNOWN`。

    QMT 对在市标的返回 ``99999999``（远期哨兵），另有一批 ``10011011`` /
    ``10000991`` 一类伪日期（年份 1000/1001）。只有落在 A 股真实历史区间
    (:data:`DELIST_DATE_FLOOR`..:data:`DELIST_DATE_CEILING`) 的 8 位日期才算
    **可判定退市日**；其余按「退市日未知」处理，不据此排除成员、也不猜。

    **「未知」来自正常路径的形态校验，不来自异常路径**：8 位十进制、年份区间、
    月/日日历合法性都在**进入日期构造之前**判定，不合法即返回显式哨兵
    :data:`EXPIRE_DATE_UNKNOWN`；形态合法后仍抛 ``ValueError`` 只会是程序不变量
    被破坏，故 fail-loud 抛错，绝不折成「未知」（不把「读炸了」伪装成「确认未知」）。

    这与 ``OpenDate`` 的 fail-closed 口径刻意不同：成员裁剪的失败方向必须是
    「保守保留」（当期名册只有在市标的，退市股缺失另以 ``delisted_absent`` 披露），
    把伪日期当退市日会把在市标的整批剔出历史域。
    """
    if raw in (None, ""):
        return EXPIRE_DATE_UNKNOWN
    if not isinstance(raw, str) or len(raw) != 8 or not raw.isdecimal():
        return EXPIRE_DATE_UNKNOWN
    year, month, day = int(raw[:4]), int(raw[4:6]), int(raw[6:])
    if not (DELIST_DATE_FLOOR.year <= year <= DELIST_DATE_CEILING.year):
        return EXPIRE_DATE_UNKNOWN
    if not 1 <= month <= 12:
        return EXPIRE_DATE_UNKNOWN
    if not 1 <= day <= calendar.monthrange(year, month)[1]:
        return EXPIRE_DATE_UNKNOWN
    try:
        parsed = dt.date(year, month, day)
    except ValueError as exc:  # 形态校验通过后仍失败 = 不变量被破坏，fail-loud
        raise ValueError(f"{symbol} ExpireDate 形态合法但日期构造失败: {raw!r}") from exc
    if not (DELIST_DATE_FLOOR <= parsed <= DELIST_DATE_CEILING):
        return EXPIRE_DATE_UNKNOWN
    return parsed


def membership_coverage_checks(
    expected: set[str], rows: Sequence[Any], coverage: Any
) -> dict[str, bool]:
    """成员面/覆盖率的唯一核对实现（生产辅助输入与历史日包共用）。

    域裁剪后不再要求「域内符号集合 == 今日名册」：只要求**域内 ⊆ 今日名册**，且
    ``域内 + excluded_new_listing_n + excluded_delisted_n == 今日名册``（差额必须有
    计数解释，不得静默丢弃）。覆盖率分母用 ``expected_n``（该业务日应有成员数），
    ``official_universe_n`` 只作对照，必须等于今日名册数。
    """
    symbols = [row.get("symbol") for row in rows]
    valid = all(isinstance(symbol, str) for symbol in symbols)
    covered = set(symbols) if valid else set()
    values = coverage if isinstance(coverage, Mapping) else {}
    excluded_n = int(values.get("excluded_new_listing_n") or 0) + int(
        values.get("excluded_delisted_n") or 0
    )
    truthful = (
        isinstance(coverage, Mapping)
        and type(values.get("expected_n")) is int
        and type(values.get("observed_n")) is int
        and values.get("expected_n") == len(covered)
        and values.get("observed_n") == len(rows)
        and int(values.get("official_universe_n") or len(expected)) == len(expected)
    )
    return {
        "unique_official_symbols": valid
        and len(covered) == len(symbols)
        and covered <= expected
        and len(covered) + excluded_n == len(expected),
        "truthful_coverage": truthful,
    }


def build_daily_aux_inputs(
    market: LakehouseMarket,
    business_day: dt.date,
    *,
    dataset: str | None = None,
    allow_capture_lag: bool = False,
) -> dict[str, dict[str, Any]]:
    """消费已验证的同日固定官方引用，不推导日线导入状态。

    sector_members 仅声明官方沪深 A 股集合，不声明行业或题材。调用方负责
    对返回 payload 实检并通过既有 quality/manifest/producer 发布链封存。
    OpenDate 缺失沿用消费合同的未知上市日；盘后 IsTrading 不推导停牌。

    **覆盖率分母口径**：``expected_n`` 恒等于**该业务日应有成员数**，即调用方
    已按业务日裁剪后的域（``market.get_stock_list_in_sector`` 返回的成员）；
    今日官方名册数另记 ``official_universe_n``（含业务日之后上市的标的，不作分母）。
    因此历史业务日的明细覆盖率不会被今天的 5224 只系统性压低。

    ``allow_capture_lag`` 只给历史回补用：目标业务日**自己的**官方快照可能
    在收盘后才被观测到（如 11-13 快照 11-15 才完成导入），此时元信息观测日
    晚于业务日。该模式仍要求 ``market.today`` 与 ``source_cutoff`` 都等于
    业务日（禁止拿更晚业务的快照顶替），只把滞后天数记进 ``capture_lag_days``；
    默认 False 保留生产面的严格同日合同。
    """
    evidence = market.evidence
    observed = dt.datetime.fromisoformat(evidence["source_observed_at"])
    captured = dt.datetime.fromisoformat(evidence["metadata_captured_at"])
    same_day = (
        market.today == business_day
        and evidence["source_cutoff"] == business_day.isoformat()
        and observed.tzinfo is not None
        and captured.tzinfo is not None
        and observed.astimezone(CN_TZ).date() == business_day
        and captured.astimezone(CN_TZ).date() == business_day
        and captured <= observed
        and bool(evidence.get("producer_run_id"))
    )
    if not same_day:
        lagged_same_day = (
            market.today == business_day
            and evidence["source_cutoff"] == business_day.isoformat()
            and observed.tzinfo is not None
            and captured.tzinfo is not None
            and observed.astimezone(CN_TZ).date() >= business_day
            and captured.astimezone(CN_TZ).date() >= business_day
            and captured <= observed
            and bool(evidence.get("producer_run_id"))
        )
        if not (allow_capture_lag and lagged_same_day):
            raise ValueError("辅助输入必须绑定同日成功导入及原元信息观测时间")
    capture_lag_days = (observed.astimezone(CN_TZ).date() - business_day).days
    share_pit = captured.astimezone(CN_TZ).date() == business_day
    symbols = market.get_stock_list_in_sector("沪深A股")
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("官方沪深 A 股集合为空或重复")
    # 裁剪留痕由捕获侧随视图带过来（生产辅助输入没有该视图，取不到就用本函数内的裁剪）。
    official_universe_n = int(getattr(market, "official_universe_n", 0) or len(symbols))
    excluded_new = tuple(getattr(market, "excluded_new_listings", ()) or ())
    excluded_delisted = tuple(getattr(market, "excluded_delisted", ()) or ())
    # 捕获侧计数覆盖整份今日名册（含被裁掉的退市标的），本函数只看到域内成员；
    # 名册口径取两者较大值，避免同一只标的被重复计数或漏计。
    delist_date_known_n = int(getattr(market, "delist_date_known_n", 0) or 0)
    delist_date_known_here = 0
    details = []
    members = []
    listing_known = 0
    share_known = dict.fromkeys(SHARE_CAPITAL_FIELDS, 0)
    # 领域内再次裁剪（成员循环内过滤，不是事后删行）：捕获侧已按业务日裁过一次，
    # 这里保证**任何调用方**（生产辅助输入 / 历史回补 / 历史日包）都拿到同一份
    # 「该业务日应有成员」。单只未来上市/已退市标的不再拖垮整份明细（2026-11-19
    # 现场：688805.SH / 601091.SH 一只次新股让整份 instrument_detail 被判 BLOCKED）。
    excluded_new_here: list[dict[str, str]] = []
    excluded_delisted_here: list[dict[str, str]] = []
    for symbol in symbols:
        original = market.get_instrument_detail(symbol)
        opened = original.get("OpenDate")
        # 非法 OpenDate 仍按既有 fail-closed 口径整批拒收（缺失不算非法）。
        list_date = parse_open_date(symbol, opened)
        if list_date is not None and list_date > business_day:
            excluded_new_here.append({"symbol": symbol, "open_date": list_date.isoformat()})
            continue
        expire_date = parse_expire_date(symbol, original.get("ExpireDate"))
        if expire_date is not None:
            delist_date_known_here += 1
            if expire_date < business_day:
                excluded_delisted_here.append(
                    {"symbol": symbol, "expire_date": expire_date.isoformat()}
                )
                continue
        members.append(
            {
                "symbol": symbol,
                "sector": "沪深A股",
                "membership_scope": "official_a_share_universe",
            }
        )
        if dataset == "sector_members":
            continue
        name = original.get("InstrumentName")
        tick = original.get("PriceTick")
        state = original.get("InstrumentStatus")
        trading = original.get("IsTrading")
        if (
            not isinstance(name, str)
            or not name.strip()
            or isinstance(tick, bool)
            or not isinstance(tick, (int, float))
            or not math.isfinite(tick)
            or tick <= 0
            or type(state) is not int
            or type(trading) is not bool
        ):
            raise ValueError(f"{symbol} 官方名称、价格档位或交易状态缺失/非法")
        if list_date is not None:
            listing_known += 1
        # 股本只收有限正数；NaN/0/负数/非数值显式记缺失，不降零、不让整份明细失败。
        shares = {field: share_capital_value(original.get(field)) for field in SHARE_CAPITAL_FIELDS}
        for field, value in shares.items():
            share_known[field] += value is not None
        details.append(
            {
                **original,
                **shares,
                "symbol": symbol,
                "name": name.strip(),
                "list_date": opened if list_date else None,
                "listed_date": list_date.isoformat() if list_date else None,
                "st": _name_is_banned(name.strip()),
                "is_st": _name_is_banned(name.strip()),
                "metadata_missing": ([] if list_date else ["OpenDate"])
                + [field for field, value in shares.items() if value is None],
            }
        )
    # 覆盖率分母口径：分母 = 本业务日应有成员数（裁剪后域），不是今日名册数。
    # 今日名册数只作对照（official_universe_n），差额必须由两份排除计数完全解释。
    domain_coverage = {
        "expected_n": len(members),
        "official_universe_n": official_universe_n,
        "coverage_denominator": "business_day_members",
        "domain_rule": INSTRUMENT_DETAIL_DOMAIN_RULE,
        "excluded_new_listing_n": len(excluded_new) + len(excluded_new_here),
        "excluded_delisted_n": len(excluded_delisted) + len(excluded_delisted_here),
        "excluded_new_listing_sample": (list(excluded_new) + excluded_new_here)[
            :DOMAIN_SAMPLE_SIZE
        ],
        "excluded_delisted_sample": (list(excluded_delisted) + excluded_delisted_here)[
            :DOMAIN_SAMPLE_SIZE
        ],
    }
    capability = {
        "source_reference_sha256": evidence["input_sha256"],
        "source_observed_at": evidence["source_observed_at"],
        "metadata_captured_at": evidence["metadata_captured_at"],
        "producer_run_id": evidence["producer_run_id"],
        "membership_scope": "official_a_share_universe",
    }
    result = {
        "sector_members": {
            "payload": members,
            "coverage": {**domain_coverage, "observed_n": len(members)},
            "capability_evidence": {**capability, "capability": "sector_members"},
            "latest_data_day": business_day.isoformat(),
            "capture_lag_days": capture_lag_days,
        },
        "instrument_detail": {
            "payload": details,
            "coverage": {
                **domain_coverage,
                "observed_n": len(details),
                "listing_date_known_n": listing_known,
                "delist_date_known_n": max(delist_date_known_n, delist_date_known_here),
                # 股本是元信息观测时点的当期快照：观测日晚于业务日即非 PIT（显式标注）。
                "share_capital": {
                    "fields": list(SHARE_CAPITAL_FIELDS),
                    "known_n": share_known,
                    "basis": SHARE_CAPITAL_SAME_DAY if share_pit else SHARE_CAPITAL_NOT_PIT,
                    "pit": share_pit,
                    "as_of": captured.astimezone(CN_TZ).date().isoformat(),
                },
            },
            "capability_evidence": {**capability, "capability": "instrument_detail"},
            "latest_data_day": business_day.isoformat(),
            "capture_lag_days": capture_lag_days,
        },
    }
    if dataset is not None:
        return {dataset: result[dataset]}
    return result
