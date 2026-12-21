"""六泳道数据集需求登记表（P0 冻结常量）。"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace


@dataclass(frozen=True, slots=True)
class BatchRequirement:
    batch: str
    required: tuple[str, ...]
    optional: tuple[str, ...]
    optional_policy: str = "display_only"
    #: 当日缺失时可沿用「最近一份已封存补件」的输入（必须同时登记在 optional）。
    #: pack 层按 optional 放行；泳道运行时经 ``financial_lag.resolve_lagged_financial``
    #: 显式声明 ``financial_as_of`` 与滞后交易日数，超上限才阻断（pool_contract C2）。
    #: 补件采集/合入仍把它当作消费者需要的输入（见 ``supplement_tracked_datasets``）。
    lagged: tuple[str, ...] = ()
    #: 历史回补包（purpose=backfill）仍必须同日自带的 optional 输入：回补不走滞后路径。
    #: 仅登记降级前原为 required 的输入（lt 的 financial），回补合同据此保持原 fail-closed。
    backfill_required: tuple[str, ...] = ()
    #: pack 层按 optional 放行、但消费者仍需要的同日补件输入：补件缺口发现与合入、
    #: 重试复原都把它当作要带上的输入（否则重试会静默丢掉已授权的该数据集）。
    supplement_tracked: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for field_name in ("lagged", "backfill_required", "supplement_tracked"):
            stray = set(getattr(self, field_name)) - set(self.optional)
            if stray:
                raise ValueError(
                    f"{self.batch} 的 {field_name} 输入必须登记为 optional: {sorted(stray)}"
                )


BATCH_REQUIREMENTS: dict[str, BatchRequirement] = {
    "preopen_brief": BatchRequirement(
        "preopen_brief", ("index_daily", "calendar"), ("stock_daily", "limit_pool")
    ),
    "universe": BatchRequirement(
        "universe", ("stock_daily", "sector_members", "calendar"), ("instrument_detail",)
    ),
    "st_scan": BatchRequirement(
        "st_scan",
        ("stock_daily", "sector_members", "instrument_detail", "calendar"),
        ("index_daily",),
    ),
    "thermometer": BatchRequirement(
        "thermometer", ("stock_daily", "calendar"), ("index_daily", "margin")
    ),
    "ms_scan": BatchRequirement(
        "ms_scan",
        ("stock_daily", "sector_members", "instrument_detail", "calendar", "limit_pool"),
        ("financial", "index_daily"),
    ),
    # bc 只把财务用于「送转预期」一项加分、指数只用于底部信号叠加分（market_loader
    # 注明不 fail-closed）：两者缺失时按缺读数置 0 并留痕，不阻断整批（2026-11-24 UP-02/BC-01）。
    # industry_sw1（2026-12-03 R1）是题材/行业唯一口径；登记为 optional 不阻断建包与派发，
    # 缺席或不可用由 bc_scan 自己整批降级为「行业源不可用」。
    "bc_scan": BatchRequirement(
        "bc_scan",
        ("stock_daily", "instrument_detail", "calendar", "limit_pool"),
        ("financial", "index_daily", "industry_sw1"),
        supplement_tracked=("industry_sw1",),
    ),
    # lt/mt 财务为季频输入：当日未刷新时沿用已封存财务并显式声明滞后，超上限才阻断
    # （2026-11-24 用户裁决：平时 ≤5 个交易日，披露高峰（法定截止日窗口）≤2 个交易日）。
    "lt_scan": BatchRequirement(
        "lt_scan",
        ("stock_daily", "calendar"),
        ("financial", "index_daily", "sector_members"),
        lagged=("financial",),
        backfill_required=("financial",),
    ),
    "mt_scan": BatchRequirement(
        "mt_scan",
        ("stock_daily", "sector_members", "index_daily", "calendar"),
        ("financial",),
        lagged=("financial",),
    ),
    "mc_daily": BatchRequirement("mc_daily", ("stock_daily", "calendar"), ("sector_members",)),
    "mc_realtime": BatchRequirement("mc_realtime", (), (), "none"),
}

#: 正式借用他批数据需求的批次 → 被借用批（股票池审计 BC-12，2026-11-24 用户裁决归 pack）。
#: bc_validate 读 bc_scan 已核可执行的同一份包、经同一装载器取数；需求只在 bc_scan 登记
#: 一次，此处派生同值条目（仅 ``batch`` 换成借用者），不维护第二份数据集定义。
#: lt_core（ARC-02b，2026-11-29）盘后价与财务与 lt_scan 同需求：lt_scan 产出评分/价格
#: 的同一份盘后包，lt_core 只读消费它，不在本处新增第二份数据集定义。
REQUIREMENT_BORROWS: dict[str, str] = {"bc_validate": "bc_scan", "lt_core": "lt_scan"}
for _borrower, _lender in REQUIREMENT_BORROWS.items():
    BATCH_REQUIREMENTS[_borrower] = replace(BATCH_REQUIREMENTS[_lender], batch=_borrower)
del _borrower, _lender


def supplement_tracked_datasets(batches: Iterable[str]) -> tuple[str, ...]:
    """补件缺口/合入关心的输入：各泳道 required、lagged 与 supplement_tracked 的并集。

    lagged 输入在 pack 层是 optional，但消费者仍需要它；若只取 required，同日已封存的
    财务补件就不再被发现和合入，泳道会无谓地落到滞后路径。supplement_tracked 同理
    （bc 的 ``industry_sw1``）。
    """
    return tuple(
        sorted(
            {
                name
                for batch in batches
                for name in (
                    *get_batch_requirement(batch).required,
                    *get_batch_requirement(batch).lagged,
                    *get_batch_requirement(batch).supplement_tracked,
                )
            }
        )
    )


def get_batch_requirement(batch: str) -> BatchRequirement:
    try:
        return BATCH_REQUIREMENTS[batch]
    except KeyError as exc:
        raise KeyError(f"未登记的批次: {batch}") from exc
