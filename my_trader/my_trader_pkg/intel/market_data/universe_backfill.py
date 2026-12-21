"""固定原生快照的显式历史可投域投影；禁止生产发布、下载和水位推进。"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.lakehouse_market import daily_market_inputs
from my_trader_pkg.lakehouse.daily_history import VALUES, normalize
from my_trader_pkg.market.data_quality import QualityRunStore
from my_trader_pkg.intel.universe_label import afterclose_universe_label
from my_trader_pkg.market.trading_session import is_trading_day_strict
from my_trader_pkg.research.dataset_manifest import build_manifest

from .collection_snapshot import build_collection_snapshot
from .daily_inputs import _auxiliary_checks, _quality, _state_home, _window, _write_new
from .errors import MarketInputError
from .pack import MarketInputPack, file_sha256
from .producer import build_market_input_pack
from .registry import get_batch_requirement

PIT_APPROXIMATIONS = ["name_st_current_approximation", "delisted_absent"]

#: 消费端**语义登记表**：universe 回补认识的全部 PIT 近似项。
#:
#: 这不是「放行白名单」而是审计语义表 —— 未登记的项一律 fail-closed：生产者
#: 新增近似前必须先在消费端登记语义并补测试，防止「生产者悄悄加项、消费端默默
#: 接受」。每项都必须说明它如何影响可投域结论，而不是只写成名字。
KNOWN_PIT_APPROXIMATIONS: frozenset[str] = frozenset(
    {
        # 名称/ST 取当期值：历史名称不可得，当期已摘帽者漏拦、后来 ST 者误拦。
        "name_st_current_approximation",
        # 已退市标的不在当期官方清单（幸存者偏差残留）。
        "delisted_absent",
        # 合约明细取当期快照（``historical_day_pack.PIT_APPROXIMATIONS``）：
        # universe 会消费其 ``InstrumentName``（→ ST 闸）与 ``OpenDate``
        # （→ 上市天数 / ``detail_missing`` 覆盖率闸），属可投域 PIT 结论相关项。
        "instrument_detail_current_snapshot",
    }
)

#: 所有 ``purpose=backfill`` 包**必须**声明的近似项：universe 的可投域始终从观测
#: 到的官方清单取成员，「当时名称」和「已退市标的」不可还原；缺声明即审计不可见，
#: 故不当默认缺省放行。
REQUIRED_PIT_APPROXIMATIONS: frozenset[str] = frozenset(
    {"name_st_current_approximation", "delisted_absent"}
)

#: 按包种类**追加**的必需近似项。
#:
#: ``historical_day`` 包的 ``instrument_detail`` 由当期快照投影
#: （``historical_day_pack._dataset_specs`` 直接读捕获视图的 ``details``），而
#: universe 回补确实消费该数据集（见 ``KNOWN_PIT_APPROXIMATIONS`` 注释），因此
#: 该近似与本泳道 PIT 结论相关：消费端必须显式要求声明并写进收据，不能当作
#: 「只影响 detail 富化」而静默忽略。未登记的包种类一律 fail-closed —— 消费端
#: 无法判定其必需近似项，宁可拒绝也不猜。
PACK_KIND_REQUIRED_PIT_APPROXIMATIONS: dict[str, frozenset[str]] = {
    "historical_day": frozenset({"instrument_detail_current_snapshot"}),
}

#: 消费端判定与可投域 PIT 结论**无关**、只影响 detail 富化的近似项（当前为空）。
#:
#: 保留显式空集而非省略：三项都已进入可投域结论（名称/ST、退市、合约明细），
#: 没有可忽略项；审计据此一眼看到「消费端没有静默丢弃任何声明」。将来若出现
#: 真正只影响富化的项，必须先在此登记并测试，才允许从 ``consumed`` 移出。
UNIVERSE_IGNORED_PIT_APPROXIMATIONS: frozenset[str] = frozenset()


#: 历史回补包没有目标日自己的官方快照时，``instrument_detail`` 只记录缺口，
#: 绝不用更晚业务日的快照顶替（那会把未来名称/上市状态回填成历史 PIT 事实）。
DETAIL_SOURCE_TARGET_DAY = "target_day_snapshot"
DETAIL_GAP_SNAPSHOT_NOT_TARGET_DAY = "target_day_snapshot_unavailable"
DETAIL_PROJECTION_FAILED = "instrument_detail_projection_failed"

#: 回补包的 ``expected_scope.instrument_detail`` 状态值；消费端 fail-closed
#: 闸（``UNIVERSE_BACKFILL_DETAIL_MISSING``）据此与覆盖率双判。
DETAIL_STATUS_SEALED = "SEALED"
DETAIL_STATUS_MISSING = "MISSING"

#: 显式历史回补（``purpose=backfill``）按 lane 白名单校验；未登记泳道一律 fail-closed。
#: 每个 lane 的 required 输入以 ``registry.BATCH_REQUIREMENTS`` 为唯一权威，不在此复制。
#: 2026-11-19 独立审计 P2-4：这里**只登记确实有封存生产者的泳道**。``st_scan`` /
#: ``bc_scan`` 的 required 输入（instrument_detail / index_daily / financial /
#: limit_pool 等）当前没有任何 backfill 生产者能造出，登记它们只是「表有名、码无锚」
#: —— 消费端会被一张永远无法满足的表放行到更深处才失败。st_scan/bc_scan 待生产者
#: 就绪后再登记（届时须同时钉住生产者与消费端）。MS 等泳道的历史语义尚未裁决，
#: 同样刻意不登记，宁可拒绝也不放宽。
#: 2026-11-19 阻断 C：``thermometer`` 登记为第二个消费 lane。依据是其 required
#: 输入（``stock_daily``/``calendar``）正是历史日包（``pack_kind=historical_day``）
#: 已封存的 6+1 份原件，且 ``thermometer_pack_adapter`` 只映射日线/日历，不重算业务
#: 口径；额外守卫见 ``BACKFILL_LANE_PACK_KINDS``。``intensity`` 不登记：它不消费
#: MarketInputPack、``registry.BATCH_REQUIREMENTS`` 里也没有该批，登记进来只会得到
#: 「表有名、码无锚」并让 ``get_batch_requirement`` 抛 KeyError，宁可拒绝也不放宽。
#:
#: 2026-11-19 泳道登记：``lt_scan`` / ``mt_scan`` 登记为第三、第四个消费 lane。
#: 依据同样是 required 输入逐项落在历史日包 6+1 份原件内：
#: ``lt_scan`` = stock_daily/financial/calendar（可选 index_daily/sector_members 包里也有），
#: ``mt_scan`` = stock_daily/sector_members/index_daily/calendar（可选 financial 包里也有）；
#: 两条泳道都经 ``pool_file_inputs`` 只读映射原件，不重算行情口径。包种类守卫同样
#: 只收 ``historical_day`` —— 窄口径 ``universe-backfill`` 包缺 financial/index_daily，
#: 不得被两条泳道复用。``st_scan``/``bc_scan``/``ms_scan`` 仍不登记（见上段与各入口）。
#: 2026-11-20 泳道登记：``ms_scan`` 登记为第五个消费 lane。required 输入
#: = stock_daily/sector_members/instrument_detail/calendar/limit_pool，可选
#: financial/index_daily，全部落在历史日包 6+1 份原件内；经 ``pool_file_inputs``
#: 只读映射，不重算行情口径。包种类守卫同样只收 ``historical_day``。
#: ``st_scan``/``bc_scan`` 仍不登记（见上段与各入口）。
#: 2026-11-30 ARC-02c：``lt_core`` 借用 ``lt_scan`` 需求，登记为第六个消费 lane（只收历史日包）。
BACKFILL_LANES: frozenset[str] = frozenset(
    {"universe", "thermometer", "lt_scan", "mt_scan", "ms_scan", "lt_core"}
)

#: lane → 允许的包种类。``thermometer``/``lt_scan``/``mt_scan``/``ms_scan``/``lt_core``
#: 只接受历史日包（6+1 数据集）；窄口径 ``universe-backfill`` 包（3 份原件）无该身份，
#: 不得复用；``universe`` 两类都可消费。
BACKFILL_LANE_PACK_KINDS: dict[str, frozenset[str]] = {
    "thermometer": frozenset({"historical_day"}),
    "lt_scan": frozenset({"historical_day"}),
    "mt_scan": frozenset({"historical_day"}),
    "ms_scan": frozenset({"historical_day"}),
    "lt_core": frozenset({"historical_day"}),
}

#: 回补车道拒绝原因码：写进异常文本（前缀）与历史重建收据，审计可按码归因，
#: 不必从中文提示反解失败层。
ERR_LANE_NOT_REGISTERED = "BACKFILL_LANE_NOT_REGISTERED"
ERR_PACK_KIND_REJECTED = "BACKFILL_PACK_KIND_REJECTED"
ERR_REQUIRED_DATASET_MISSING = "BACKFILL_REQUIRED_DATASET_MISSING"
#: 显式历史日只认 ``purpose=backfill`` 包；生产当日包不得借用历史入口
#: （由 ``market_data.pack.validate_pack_for_batch`` 抛出）。
ERR_HISTORICAL_DATE_REQUIRES_BACKFILL = "BACKFILL_HISTORICAL_DATE_REQUIRES_BACKFILL"

#: 历史日质量原件的新鲜度窗口（秒）。生产当日路径仍按墙钟 300s；历史日按封包时点
#: 锚定同一长度窗口，不放大。
QUALITY_WINDOW_SECONDS = 300.0


def quality_anchor_from_pack(payload: Mapping[str, Any]) -> dt.datetime:
    """backfill pack 的封包时点（``as_of``），作为历史质量窗口锚点。

    历史日包的质量原件与 pack 在同一封包事务内产生；重放时按墙钟核 ``now-created_at``
    必然过期，故显式锚定 ``as_of``。锚点只影响新鲜度判据，不改变 run_id/dataset_hash/
    收据摘要的逐项重验。
    """
    raw = payload.get("as_of")
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("backfill pack 缺少 as_of，无法锚定历史质量窗口")
    anchor = dt.datetime.fromisoformat(raw)
    if anchor.tzinfo is None or anchor.utcoffset() is None:
        raise ValueError("backfill pack 的 as_of 必须带时区")
    return anchor


def _explicit_quality_root(value: Any) -> Path | None:
    """CLI/Namespace 的 ``--quality-root`` → ``Path | None``；空串视为未给。"""
    if value is None or isinstance(value, Path):
        return value
    text = str(value).strip()
    return Path(text) if text else None


def resolve_quality_root(quality_root: Path | None, pack_path: Path) -> tuple[Path, str]:
    """解析历史质量原件根；显式 ``--quality-root`` 只许指向包自带受控目录。

    缺省仍读共享状态根 ``<MT_LAKEHOUSE_DAILY_STATE_DIR>/market-input-quality``。
    显式入口只接受**包所在 run 目录内**的质量原件目录（``pack.json`` 同级的
    ``supplement-history-*/quality``）：包外路径、相对路径、不存在目录一律拒绝，
    防止把任意目录冒充成该包的质量来源。``pack.py`` 仍禁止从包推导存储根 ——
    本函数只校验调用方**显式给出**的路径，不替调用方推导。
    """
    if quality_root is None:
        return _state_home() / "market-input-quality", "state_home"
    if not Path(quality_root).is_absolute():
        raise ValueError("--quality-root 必须是绝对路径")
    resolved = Path(quality_root).resolve()
    pack_dir = Path(pack_path).resolve().parent
    if resolved == pack_dir or not resolved.is_relative_to(pack_dir):
        raise ValueError(
            "--quality-root 只允许指向包自带质量原件目录（须在 pack.json 所在 run 目录内）: "
            f"{resolved} 不在 {pack_dir} 下"
        )
    if not resolved.is_dir():
        raise ValueError(f"--quality-root 目录不存在: {resolved}")
    return resolved, "pack_bundled"


def quality_window_evidence(
    *,
    root: Path,
    source: str,
    anchor: dt.datetime,
    pack_path: Path,
    pack_run_id: str,
) -> dict[str, Any]:
    """历史质量窗口的收据留痕（来源/锚点/窗口长度/理由/所属 pack run）。"""
    return {
        "root": str(root),
        "source": source,
        "pack_path": str(Path(pack_path).resolve()),
        "pack_run_id": pack_run_id,
        "anchor": "pack.as_of",
        "anchor_at": anchor.isoformat(),
        "window_seconds": QUALITY_WINDOW_SECONDS,
        "tolerance": "anchor_plus_minus_window",
        "reason": (
            "历史日包的质量原件随包封存；300s 新鲜度按封包时点（pack.as_of）锚定，"
            "不按重放墙钟，窗口长度不放大；run_id/dataset_hash/收据摘要仍逐项重验"
        ),
    }


def quality_capture_binding(payload: Mapping[str, Any]) -> dict[str, Any]:
    """把质量收据绑到包内 ``capture.json``：run_id / sha 可逐项复核。

    仅对 ``pack_kind=historical_day`` 生效；窄口径 ``universe-backfill`` 包的
    ``source_reference`` 指向湖仓日线包，不按 capture 合同解读。
    """
    scope = payload.get("expected_scope")
    scope = scope if isinstance(scope, Mapping) else {}
    if scope.get("pack_kind") != "historical_day":
        return {}
    source = scope.get("source_reference")
    if not isinstance(source, Mapping):
        raise MarketInputError("historical_day 包缺少 source_reference，无法绑定 capture.json")
    path, digest = source.get("path"), source.get("sha256")
    if not isinstance(path, str) or not isinstance(digest, str):
        raise MarketInputError("historical_day 包的 capture.json 引用非法")
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest.lower():
        raise MarketInputError("historical_day 包的 capture.json 摘要不符")
    try:
        capture = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MarketInputError("historical_day 包的 capture.json 不可解析") from exc
    if not isinstance(capture, Mapping):
        raise MarketInputError("historical_day 包的 capture.json 必须是对象")
    quality_runs: dict[str, Any] = {}
    for name, item in payload.get("datasets", {}).items():
        provenance = item.get("provenance") if isinstance(item, Mapping) else None
        evidence = provenance.get("quality_evidence") if isinstance(provenance, Mapping) else None
        if isinstance(evidence, Mapping):
            quality_runs[name] = {
                "run_id": evidence.get("run_id"),
                "dataset_hash": evidence.get("dataset_hash"),
            }
    return {
        "capture_reference": {"path": str(Path(path).resolve()), "sha256": digest.lower()},
        "capture_run_id": capture.get("capture_run_id"),
        "capture_input_sha256": capture.get("input_sha256"),
        "quality_runs": quality_runs,
    }


def _missing_backfill_inputs(batch: str, payload: Mapping[str, Any]) -> tuple[str, ...]:
    """返回该 lane 必需但 payload 未声明的输入名（datasets 与 artifacts 均可）。"""
    datasets = payload.get("datasets")
    artifacts = payload.get("artifacts")
    present = set(datasets) if isinstance(datasets, Mapping) else set()
    if isinstance(artifacts, Mapping):
        present.update(artifacts)
    requirement = get_batch_requirement(batch)
    # 回补不走滞后路径：backfill_required（lt 的 financial）在历史日包里仍是必带项。
    return tuple(
        name
        for name in (*requirement.required, *requirement.backfill_required)
        if name not in present
    )


def backfill_pack_receipt(
    payload: Mapping[str, Any],
    *,
    batch: str,
    historical_date: dt.date | None,
    path: Path | None = None,
    pack_sha256: str = "",
    pack_file_sha256: str = "",
) -> dict[str, Any]:
    """回补消费收据：**实际消费**的包身份（path/sha/run_id）与日期锚点。

    为什么单独一条：历史重建的收据必须能回答「这次用的是哪份包、钉在哪一天」。
    只写路径不够 —— ``pack_id``（= 生产者 run_id）、``as_of`` 与双向摘要才是可复核
    身份；``historical_date`` 是本次消费显式声明的日期锚点（包 ``business_day``
    已由 ``validate_backfill_contract`` 钉死为该日）。调用方拿不到路径/摘要时留空，
    不得用别的包顶替。
    """
    scope = payload.get("expected_scope")
    scope = scope if isinstance(scope, Mapping) else {}
    return {
        "batch": batch,
        "purpose": str(payload.get("purpose") or ""),
        "pack_kind": str(scope.get("pack_kind") or ""),
        "run_id": str(payload.get("pack_id") or scope.get("snapshot_id") or ""),
        "snapshot_id": str(scope.get("snapshot_id") or ""),
        "path": str(Path(path).resolve()) if path is not None else "",
        "pack_sha256": pack_sha256,
        "file_sha256": pack_file_sha256,
        "business_day": str(payload.get("business_day") or ""),
        "as_of": str(payload.get("as_of") or ""),
        "historical_date": historical_date.isoformat() if historical_date is not None else "",
    }


def backfill_rejection_codes() -> frozenset[str]:
    """回补车道合同可归因的拒绝码集合（与 ``validate_backfill_contract`` 单一来源）。"""
    return frozenset(
        {
            ERR_LANE_NOT_REGISTERED,
            ERR_PACK_KIND_REJECTED,
            ERR_REQUIRED_DATASET_MISSING,
            ERR_HISTORICAL_DATE_REQUIRES_BACKFILL,
        }
    )


def backfill_reason_code(message: str, default: str) -> str:
    """从拒绝文本提取稳定错误码；无已知码时回落到调用方默认码。

    历史重建收据据此把「哪一层拒绝」写进 ``reason_code``（如缺 required 数据集），
    不再一律折叠成笼统失败让审计反解中文提示。
    """
    codes = backfill_rejection_codes()
    for token in message.replace("：", " ").replace(":", " ").split():
        cleaned = token.strip("'\"()[]{}，,;；")
        if cleaned in codes:
            return cleaned
    return default


def consumed_backfill_pack_receipt(
    pack: Any,
    path: Path,
    *,
    day: dt.date,
    batch: str,
    sealed_index_pack_id: str = "",
) -> dict[str, Any]:
    """**实际消费**行情包的身份收据，同时满足 ``_seal_historical`` 的 identity 字段。

    收据必须描述真正被消费的那份包，不能拿索引里「同日最新版」顶替；索引当前版本
    另记 ``sealed_index_pack_id``，供审计识别「同日已有更新封包」而不误判收据不符。
    """
    from my_trader_pkg.intel.common.historical_pack import sha256_file

    payload = getattr(pack, "payload", None)
    if not isinstance(payload, Mapping):
        raise MarketInputError("行情包缺少 payload，无法登记消费收据")
    resolved = Path(path).resolve()
    receipt = backfill_pack_receipt(
        payload,
        batch=batch,
        historical_date=day,
        path=resolved,
        pack_sha256=str(getattr(pack, "pack_sha256", "") or ""),
        pack_file_sha256=sha256_file(resolved) if resolved.is_file() else "",
    )
    receipt.update(
        pack_id=receipt["run_id"],
        # 路径用字符串：收据会整段落进产物 ``backfill`` 段，Path 对象不可 JSON 序列化。
        pack_path=str(resolved),
        pack_file_sha256=receipt["file_sha256"],
        sealed_index_pack_id=sealed_index_pack_id,
    )
    return receipt


def _sealed_daily_rows(frame: Any) -> list[dict[str, Any]]:
    """湖仓日线帧 → 封存 pack 的日线行；``time``（UTC 毫秒）必须真实写出。

    消费侧（``intel.common.historical_pack`` / st、bc 的 market loader 经
    ``daily_market_data.read_daily_frames``）按 ``time`` 毫秒在 ``CN_TZ`` 归一交易日，
    故写入侧少写 ``time`` 会让整份历史 pack 不可用于日期归一（#10914 回归）。此处把
    ``time`` 从 ``VALUES`` 里显式提出来做「正数整毫秒」校验，缺失/坏值即 fail-closed，
    避免它只作为 ``VALUES`` 的一员被静默漏写。
    """
    rows: list[dict[str, Any]] = []
    for record in frame.to_dict("records"):
        raw = record.get("time")
        symbol = record.get("stock_code")
        if isinstance(raw, bool):
            raise MarketInputError(f"历史 pack 日线 time 非法: symbol={symbol!r} time={raw!r}")
        try:
            stamp = int(raw)
        except (TypeError, ValueError) as exc:
            raise MarketInputError(
                f"历史 pack 日线缺合法 time 毫秒: symbol={symbol!r} time={raw!r}"
            ) from exc
        if stamp <= 0 or stamp != raw:
            raise MarketInputError(
                f"历史 pack 日线 time 不是正数整毫秒: symbol={symbol!r} time={raw!r}"
            )
        rows.append(
            {
                "symbol": symbol,
                "date": record["business_date"],
                "time": stamp,
                **{field: record[field] for field in VALUES if field != "time"},
            }
        )
    return rows


def pit_approximation_disclosure(payload: Mapping[str, Any]) -> dict[str, Any]:
    """校验并返回 PIT 近似披露；返回值同时供消费收据落盘。

    ``consumed`` 是与 universe 可投域 PIT 结论相关、重建确实依赖的项；``ignored``
    是登记为已知但判定只影响 detail 富化的项（当前恒为空）。两者都来自生产者在
    ``expected_scope.pit_approximations`` 的显式声明，不靠消费端猜测。

    fail-closed 边界：声明缺失/非法/重复、出现未登记项、缺少该包种类必需的项、
    ``pack_kind`` 未登记，全部拒绝 —— 不允许「默认放行」。
    """
    scope = payload.get("expected_scope")
    scope = scope if isinstance(scope, Mapping) else {}
    declared = scope.get("pit_approximations")
    if not isinstance(declared, list) or not declared:
        raise MarketInputError(
            "backfill 包必须用 expected_scope.pit_approximations 显式披露 PIT 近似"
        )
    if any(not isinstance(item, str) or not item for item in declared):
        raise MarketInputError(f"pit_approximations 必须是非空字符串数组: {declared!r}")
    if len(set(declared)) != len(declared):
        raise MarketInputError(f"pit_approximations 不得重复: {declared!r}")
    unknown = sorted(set(declared) - KNOWN_PIT_APPROXIMATIONS)
    if unknown:
        raise MarketInputError(
            "pit_approximations 含消费端未登记的近似项（先登记语义并补测试，不得静默接受）: "
            + ", ".join(unknown)
        )
    pack_kind = scope.get("pack_kind")
    required = set(REQUIRED_PIT_APPROXIMATIONS)
    kind_text = ""
    if pack_kind not in (None, ""):
        if not isinstance(pack_kind, str):
            raise MarketInputError(f"expected_scope.pack_kind 必须是字符串: {pack_kind!r}")
        if pack_kind not in PACK_KIND_REQUIRED_PIT_APPROXIMATIONS:
            raise MarketInputError(
                "expected_scope.pack_kind 未登记，无法判定必需 PIT 近似项: "
                f"{pack_kind!r}（已登记 {sorted(PACK_KIND_REQUIRED_PIT_APPROXIMATIONS)}）"
            )
        kind_text = pack_kind
        required |= PACK_KIND_REQUIRED_PIT_APPROXIMATIONS[pack_kind]
    missing = sorted(required - set(declared))
    if missing:
        raise MarketInputError(
            "pit_approximations 缺少消费端必需的近似项（不得靠默认放行）: " + ", ".join(missing)
        )
    return {
        "declared": list(declared),
        "consumed": sorted(set(declared) - UNIVERSE_IGNORED_PIT_APPROXIMATIONS),
        "ignored": sorted(set(declared) & UNIVERSE_IGNORED_PIT_APPROXIMATIONS),
        "pack_kind": kind_text,
    }


def _verify_historical_day_source(
    payload: Mapping[str, Any],
    scope: Mapping[str, Any],
    source: Mapping[str, Any],
    historical_date: dt.date,
) -> None:
    """重验 ``historical_day`` 包的捕获清单，并把它钉到封存的行摘要。

    为什么单独一条：该包种类由 ``historical_day_pack`` 直接从 xtdata 捕获重建，
    ``expected_scope.source_reference`` 指向 ``capture.json``（**不是**湖仓日线
    包，不符合 ``daily_market_inputs`` 的 ``schema_version=1 / table=hx.stock_daily``
    格式），把它塞进湖仓重验器只会得到「日线输入版本或表身份冲突」。这里改为
    按捕获清单语义重验，且**不放宽**：``capture.input_sha256`` 必须等于
    ``stock_daily`` 的封存引用摘要（后者已被 ``validate_pack(verify_references=
    True)`` 的 manifest / collection / quality 链钉住），每份 dataset manifest 的
    ``lineage_parent_ids[0]`` 又必须回到该行摘要 —— 捕获清单不能单方面伪造血缘。
    """
    path = source.get("path")
    digest = source.get("sha256")
    if not isinstance(path, str) or not Path(path).is_absolute():
        raise MarketInputError("historical_day 包的 source_reference.path 必须是绝对路径")
    raw = Path(path).read_bytes()
    if not isinstance(digest, str) or hashlib.sha256(raw).hexdigest() != digest.lower():
        raise MarketInputError("historical_day 包的 source_reference 摘要不符")
    try:
        capture = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MarketInputError("historical_day 包的 capture.json 不可解析") from exc
    if not isinstance(capture, Mapping):
        raise MarketInputError("historical_day 包的 capture.json 必须是对象")
    observed = scope.get("source_observed_at")
    if (
        capture.get("capture_run_id") != scope.get("snapshot_id")
        or capture.get("business_day") != payload.get("business_day")
        or capture.get("purpose") != "backfill"
        or capture.get("fill_data") is not False
        or capture.get("price_basis") != "none"
        or capture.get("source_observed_at") != observed
    ):
        raise MarketInputError("historical_day 捕获清单身份与包 scope 冲突")
    row_sha = capture.get("input_sha256")
    if (
        not isinstance(row_sha, str)
        or len(row_sha) != 64
        or any(char not in "0123456789abcdef" for char in row_sha.lower())
    ):
        raise MarketInputError("historical_day 捕获清单的 input_sha256 非法")
    stock = payload["datasets"].get("stock_daily")
    reference = stock.get("reference") if isinstance(stock, Mapping) else None
    if (
        not isinstance(reference, Mapping)
        or str(reference.get("sha256", "")).lower() != row_sha.lower()
    ):
        raise MarketInputError("historical_day 捕获清单的行摘要与 stock_daily 封存引用不一致")
    for name, item in payload["datasets"].items():
        provenance = item.get("provenance")
        manifest_ref = provenance.get("manifest_ref") if isinstance(provenance, Mapping) else None
        if not isinstance(manifest_ref, Mapping):
            raise MarketInputError(f"historical_day {name} 缺少 manifest_ref")
        manifest = json.loads(Path(manifest_ref["path"]).read_text(encoding="utf-8"))
        lineage = manifest.get("lineage_parent_ids")
        if (
            manifest.get("capture_run_id") != capture.get("capture_run_id")
            or manifest.get("source_observed_at") != observed
            or manifest.get("as_of") != payload.get("as_of")
            or manifest.get("pit_status") != "unknown"
            or not isinstance(lineage, list)
            or not lineage
            or lineage[0] != row_sha
        ):
            raise MarketInputError(f"historical_day {name} 捕获血缘/观测身份冲突")
    prices = payload["datasets"]["stock_daily"]["reference"]
    rows = json.loads(Path(prices["path"]).read_text(encoding="utf-8"))
    if not rows or any(dt.date.fromisoformat(row["date"]) > historical_date for row in rows):
        raise MarketInputError("backfill 价格含目标日之后的数据")


def validate_backfill_contract(
    payload: Mapping[str, Any],
    historical_date: dt.date | None,
    *,
    batch: str,
    verify_references: bool,
) -> dict[str, Any]:
    """回补能力只能由已登记的显式历史 lane 入口消费，日期不能冒充采集时间。

    返回 ``pit_approximation_disclosure`` 的披露对象，供入口写进消费收据；校验
    语义不受返回值影响（调用方忽略返回值时行为不变）。
    """
    if batch not in BACKFILL_LANES:
        raise MarketInputError(
            f"{ERR_LANE_NOT_REGISTERED}: backfill 未登记泳道 {batch!r}；"
            f"只允许 {', '.join(sorted(BACKFILL_LANES))}"
        )
    disclosure = pit_approximation_disclosure(payload)
    scope = payload.get("expected_scope", {})
    allowed_kinds = BACKFILL_LANE_PACK_KINDS.get(batch)
    if allowed_kinds is not None and disclosure["pack_kind"] not in allowed_kinds:
        raise MarketInputError(
            f"{ERR_PACK_KIND_REJECTED}: backfill lane {batch!r} 只接受 "
            f"{', '.join(sorted(allowed_kinds))} 包，"
            f"收到 pack_kind={disclosure['pack_kind']!r}（窄口径回补包不得被支撑面复用）"
        )
    now = dt.datetime.now(CN_TZ)
    if (
        historical_date is None
        or historical_date >= now.date()
        or not is_trading_day_strict(historical_date)
        or payload.get("business_day") != historical_date.isoformat()
        or payload.get("cutoff_id") != "afterclose"
        or scope.get("run_kind") != "backfill"
        or scope.get("execution_blocked") is not True
        or scope.get("promotion_eligible") is not False
        or scope.get("target_cutoff") != historical_date.isoformat()
        or scope.get("target_biz_date") != afterclose_universe_label(historical_date).isoformat()
    ):
        raise MarketInputError(f"backfill 只允许正确的显式历史 {batch} 日期及禁止执行合同")
    missing = _missing_backfill_inputs(batch, payload)
    if missing:
        raise MarketInputError(
            f"{ERR_REQUIRED_DATASET_MISSING}: {batch} backfill 缺少 required 输入: "
            + ", ".join(missing)
        )
    created = dt.datetime.fromisoformat(payload["created_at"])
    as_of = dt.datetime.fromisoformat(payload["as_of"])
    expires = dt.datetime.fromisoformat(payload["expires_at"])
    # 历史回补 pack 是研究输入而非当日执行包，允许一年有界有效期；当日回补维持 1 天硬上限。
    max_validity = (
        dt.timedelta(days=365)
        if payload.get("expected_scope", {}).get("historical_backfill") is True
        else dt.timedelta(days=1)
    )
    if (
        created != as_of
        or as_of > now
        or as_of.date() <= historical_date
        or expires <= now
        or expires <= created
        or expires - created > max_validity
    ):
        raise MarketInputError("backfill 必须保留真实重建时点及有界有效期")
    if not verify_references:
        return disclosure
    source = scope.get("source_reference")
    if not isinstance(source, Mapping):
        raise MarketInputError("backfill 缺少固定原生快照引用")
    if disclosure["pack_kind"] == "historical_day":
        _verify_historical_day_source(payload, scope, source, historical_date)
        return disclosure
    # 既有只读适配器重新验证原导入、官方元信息、日历和 metadata 的全部引用。
    market = daily_market_inputs(source["path"], source["sha256"], today=historical_date)
    observed = market.evidence["source_observed_at"]
    if (
        str(market.snapshot_id) != scope.get("snapshot_id")
        or observed != scope.get("source_observed_at")
        or dt.datetime.fromisoformat(observed) > as_of
    ):
        raise MarketInputError("backfill 固定 snapshot 或真实观测身份冲突")
    for name, item in payload["datasets"].items():
        manifest_ref = item["provenance"]["manifest_ref"]
        manifest = json.loads(Path(manifest_ref["path"]).read_text(encoding="utf-8"))
        if (
            manifest["source_observed_at"] != observed
            or manifest["as_of"] != payload["as_of"]
            or manifest["lineage_parent_ids"] != [source["sha256"]]
            or manifest["pit_status"] != "unknown"
        ):
            raise MarketInputError(f"backfill {name} 原观测/血缘/PIT 标记冲突")
    prices = payload["datasets"]["stock_daily"]["reference"]
    rows = json.loads(Path(prices["path"]).read_text(encoding="utf-8"))
    if not rows or any(dt.date.fromisoformat(row["date"]) > historical_date for row in rows):
        raise MarketInputError("backfill 价格含目标日之后的数据")
    return disclosure


def _instrument_detail_for_cutoff(
    market: Any, cutoff: dt.date, quality_store: QualityRunStore
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """目标日快照的官方合约信息；取不到就返回显式缺口，不拿更晚快照顶替。

    历史回补的 PIT 边界：只有 ``source_cutoff == cutoff`` 的**目标日自己的**
    官方快照才带当日的名称/上市日/交易状态。水位快照（cutoff 更晚）的元信息
    属于未来观测，禁止回填成历史事实。目标日快照的元信息若在收盘后才被观测
    到，允许有界滞后（``allow_capture_lag``），并把滞后天数写进包 scope。
    """
    evidence = market.evidence
    status: dict[str, Any] = {
        "status": DETAIL_STATUS_MISSING,
        "required_source": DETAIL_SOURCE_TARGET_DAY,
        "source_snapshot_cutoff": evidence.get("source_cutoff"),
        "source_observed_at": evidence.get("source_observed_at"),
        "metadata_captured_at": evidence.get("metadata_captured_at"),
        "capture_lag_days": None,
    }
    if evidence.get("source_cutoff") != cutoff.isoformat():
        status["reason"] = DETAIL_GAP_SNAPSHOT_NOT_TARGET_DAY
        return None, status
    from .daily_aux_inputs import build_daily_aux_inputs

    try:
        projected = build_daily_aux_inputs(
            market, cutoff, dataset="instrument_detail", allow_capture_lag=True
        )
        spec = projected["instrument_detail"]
        checks = _auxiliary_checks("instrument_detail", spec, market, cutoff)
        quality = _quality(quality_store, spec["payload"], checks)
    except (ValueError, TypeError, KeyError) as exc:
        status["reason"] = f"{DETAIL_PROJECTION_FAILED}: {exc}"
        return None, status
    coverage = spec["coverage"]
    status.update(
        {
            "status": DETAIL_STATUS_SEALED,
            "capture_lag_days": spec.get("capture_lag_days"),
            "expected_n": coverage["expected_n"],
            "observed_n": coverage["observed_n"],
            "listing_date_known_n": coverage["listing_date_known_n"],
            "checks": checks,
        }
    )
    if status["capture_lag_days"]:
        # 与既有 name_st_current_approximation 同族：元信息晚于 cutoff 观测，
        # 差值必须显式披露，不得冒充严格 PIT。
        status["pit_approximation"] = "instrument_detail_captured_after_cutoff"
    return {**spec, "quality": quality, "checks": checks}, status


def seal_universe_backfill(
    reference_path: str,
    reference_sha256: str,
    *,
    cutoff: dt.date,
    home: Path,
    source_selection: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """只新增独立回补包和质量原件，不调用生产 switch 或导入器。"""
    now = dt.datetime.now(CN_TZ)
    if not home.is_absolute() or cutoff >= now.date() or not is_trading_day_strict(cutoff):
        raise ValueError("回补须指定绝对湖仓目录和明确历史交易日")
    market = daily_market_inputs(reference_path, reference_sha256, today=cutoff)
    evidence = market.evidence
    if dt.datetime.fromisoformat(evidence["source_observed_at"]) > now:
        raise ValueError("源观测在未来")
    run_id = f"universe-backfill-{now.strftime('%Y%m%d-%H%M%S')}-{uuid4().hex}"
    output = home / "universe-backfill" / run_id
    quality_store = QualityRunStore(home / "market-input-quality")
    frame, coverage, calendar = _window(market, cutoff)
    checks = dict(coverage.pop("checks"))
    normalize(frame, symbols=set(market.codes), cutoff=cutoff)
    checks["raw_fields_finite_time_and_unique"] = True
    prices = _sealed_daily_rows(frame)
    stock_quality = _quality(quality_store, prices, checks)
    # 目标日自己的官方合约信息；缺失只记缺口，绝不用更晚业务日快照回填 PIT。
    detail_spec, detail_status = _instrument_detail_for_cutoff(market, cutoff, quality_store)
    # 历史回补的辅助面取自源快照的官方股票清单；辅助观测日与历史业务日不同，
    # 必须在 scope 里显式记录 auxiliary_snapshot_cutoff，不能冒充同日辅助原件。
    members = [
        {
            "symbol": symbol,
            "sector": "沪深A股",
            "membership_scope": "official_a_share_universe",
        }
        for symbol in market.codes
    ]
    member_checks = {
        "nonempty": bool(members),
        "unique": len({row["symbol"] for row in members}) == len(members),
    }
    auxiliary = {
        "sector_members": {
            "payload": members,
            "quality": _quality(quality_store, members, member_checks),
            "checks": member_checks,
            "coverage": {"expected_n": len(market.codes), "observed_n": len(members)},
            "capability_evidence": {
                "capability": "sector_members",
                "source_reference_sha256": reference_sha256,
                "source_observed_at": evidence["source_observed_at"],
                "producer_run_id": evidence["producer_run_id"],
            },
        }
    }
    inputs = {
        "stock_daily": {"payload": prices, "quality": stock_quality, "coverage": coverage},
        "calendar": {
            "payload": calendar,
            "quality": _quality(
                quality_store,
                calendar,
                {
                    "official_nonempty": bool(calendar),
                    "unique": len({(r["market"], r["date"]) for r in calendar}) == len(calendar),
                },
            ),
            "coverage": {"rows": len(calendar), "markets": ["SH", "SZ"]},
        },
        **auxiliary,
    }
    if detail_spec is not None:
        inputs["instrument_detail"] = detail_spec
    as_of = dt.datetime.now(CN_TZ).isoformat()
    source = json.loads(Path(reference_path).read_text(encoding="utf-8"))
    refs, collections = {}, {}
    for name, spec in inputs.items():
        data_ref = _write_new(output / f"{name}.json", spec["payload"])
        quality = cast(dict[str, Any], spec["quality"])
        manifest = build_manifest(
            schema_version=2,
            dataset_id=name,
            dataset_version=data_ref["sha256"],
            source_id="miniquote_xtdata_history",
            capture_run_id=run_id,
            source_service_version="daily.schema-version=1",
            source_observed_at=evidence["source_observed_at"],
            available_at=as_of,
            as_of=as_of,
            calendar_version=source["official_calendar"]["sha256"],
            security_master_version=source["official_stock_list"]["sha256"],
            adjustment_policy="none",
            partitions=[
                {"path": f"{name}.json", "rows": len(spec["payload"]), "sha256": data_ref["sha256"]}
            ],
            quality_state="valid",
            lineage_parent_ids=[reference_sha256],
            quality_report_ref=quality["run_id"],
            pit_status="unknown",
        )
        manifest_ref = _write_new(output / f"{name}-manifest.json", manifest.to_mapping())
        collections[name] = build_collection_snapshot(
            output / "collection",
            artifact_type=name,
            artifact_schema_version=1,
            producer_id="miniquote_xtdata_history",
            producer_run_id=run_id,
            business_day=cutoff,
            as_of=as_of,
            cutoff_id="afterclose",
            source_kind="miniquote_xtdata_history",
            payload=spec["payload"],
            quality_store=quality_store,
            quality_run_id=quality["run_id"],
            bridge={
                "run_kind": "backfill",
                "source_reference": {"path": reference_path, "sha256": reference_sha256},
            },
        )
        refs[name] = {
            "reference": data_ref,
            "manifest_ref": manifest_ref,
            "legacy_adapter": "json_rows_v1",
            "coverage": spec["coverage"],
            "latest_data_day": cutoff.isoformat(),
            "fill_data": False,
            "price_basis": "none",
            "capability_evidence": {
                "capability": name,
                "snapshot_id": evidence["snapshot_id"],
                "source_reference_sha256": reference_sha256,
            },
        }
    scope = {
        "run_kind": "backfill",
        "execution_blocked": True,
        "promotion_eligible": False,
        "target_cutoff": cutoff.isoformat(),
        "target_biz_date": afterclose_universe_label(cutoff).isoformat(),
        "source_reference": {"path": reference_path, "sha256": reference_sha256},
        "snapshot_id": evidence["snapshot_id"],
        "source_observed_at": evidence["source_observed_at"],
        "historical_backfill": True,
        "historical_available_at": evidence["source_observed_at"],
        "auxiliary_snapshot_cutoff": evidence["source_cutoff"],
        "pit_approximations": PIT_APPROXIMATIONS,
        "instrument_detail": detail_status,
    }
    pack = build_market_input_pack(
        pack_metadata={
            "pack_id": run_id,
            "purpose": "backfill",
            "business_day": cutoff.isoformat(),
            "cutoff_id": "afterclose",
            "as_of": as_of,
            "created_at": as_of,
            "expires_at": (dt.datetime.fromisoformat(as_of) + dt.timedelta(days=365)).isoformat(),
            "producer_release": "universe-backfill-v1",
            "historical_backfill": True,
            "historical_available_at": evidence["source_observed_at"],
            "expected_scope": scope,
        },
        provider_profile={
            "provider_id": "miniquote_xtdata_history",
            "source_kind": "miniquote_xtdata_history",
            "fill_data": False,
            "price_basis": "none",
        },
        dataset_refs=refs,
        collection_receipts=collections,
    )
    pack.validate_quality_for_batch(
        "universe", quality_store=quality_store, verify_references=True, historical_date=cutoff
    )
    pack_ref = _write_new(output / "pack.json", pack.as_dict())
    pack_ref["file_sha256"] = pack_ref["sha256"]
    pack_ref["sha256"] = pack.pack_sha256
    result = {
        "status": "SEALED_BACKFILL",
        **scope,
        "pack": pack_ref,
        "created_at": as_of,
        "quality_store": str(quality_store.root),
        "executable_set": [],
        **({"source_selection": dict(source_selection)} if source_selection is not None else {}),
    }
    _write_new(output / "receipt.json", result)
    return result


def consume_universe_backfill(cfg: Any, args: Any) -> int:
    """正式 CLI 的显式历史分支；结果仅写独立回补收据和心跳。"""
    from functools import partial
    from my_trader_pkg.intel.universe import (
        UniverseBackfillDetailMissing,
        market_snapshot_loader_from_pack,
        run_universe,
    )
    from .lane_resolver import resolve_lane_input

    output = cfg.data_dir / "backfill" / "universe" / uuid4().hex
    result: dict[str, Any] = {
        "run_kind": "backfill",
        "execution_blocked": True,
        "promotion_eligible": False,
        "ok": False,
    }
    try:
        if args.batch != "universe" or not args.date or args.live:
            raise ValueError("backfill 仅支持 universe 显式 --date，禁止 --live")
        day = dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        resolution = resolve_lane_input(
            args.market_input,
            "universe",
            expected_sha256=args.market_input_sha256,
            expected_business_day=day,
            historical_date=day,
        )
        pack = resolution.pack
        pack_path = Path(str(args.market_input))
        # 质量原件根：缺省共享状态根；显式 --quality-root 只允许指向包自带受控目录。
        quality_path, quality_source = resolve_quality_root(
            _explicit_quality_root(getattr(args, "quality_root", None)),
            pack_path,
        )
        quality_anchor = quality_anchor_from_pack(pack.payload)
        result["quality_window"] = quality_window_evidence(
            root=quality_path,
            source=quality_source,
            anchor=quality_anchor,
            pack_path=pack_path,
            pack_run_id=str(pack.payload.get("pack_id") or ""),
        )
        # 收据必须让审计看到本次重建依赖了哪些 PIT 近似（``historical_day`` 包比
        # 本模块回补包多 ``instrument_detail_current_snapshot``）；未登记/缺项已在
        # contract 内 fail-closed，这里只落已校验的披露。
        disclosure = pit_approximation_disclosure(pack.payload)
        result.update(
            pit_approximations=disclosure["consumed"],
            ignored_pit_approximations=disclosure["ignored"],
        )
        try:
            pack.validate_quality_for_batch(
                "universe",
                quality_store=QualityRunStore(quality_path),
                verify_references=True,
                historical_date=day,
                quality_anchor=quality_anchor,
            )
        except MarketInputError as exc:
            scope = pack.payload.get("expected_scope")
            pack_kind = scope.get("pack_kind") if isinstance(scope, Mapping) else None
            if quality_source == "state_home" and pack_kind == "historical_day":
                raise MarketInputError(
                    f"{exc}；historical_day 包的质量原件随包封存，请显式 --quality-root "
                    "<pack.json 所在 run 目录>/supplement-history-*/quality"
                ) from exc
            raise
        # 成功后才绑定 capture.json：质量收据的 run_id/dataset_hash 与包内捕获清单
        # 的 run/行摘要一起进收据，审计无需再翻两层文件。
        result["quality_window"].update(quality_capture_binding(pack.payload))
        result.update(
            run_universe(
                cfg,
                today=day,
                market_input_pack=pack,
                market_snapshot_loader=partial(
                    market_snapshot_loader_from_pack,
                    listing_days_min=cfg.universe_listing_days_min,
                    adv_min=cfg.universe_adv_20d_min,
                    suspension_max=cfg.universe_suspension_days_max,
                ),
                require_market_input_pack=True,
                historical_rebuild=True,
            )
        )
        result["market_input_evidence"] = resolution.evidence
    except UniverseBackfillDetailMissing as exc:
        # 语义失败必须可诊断：rc=2、错误码、分项计数都进收据，且一行快照都不写。
        result.update(
            ok=False,
            blocked=True,
            preserve_previous=True,
            error=str(exc),
            error_code=exc.code,
            stats=dict(getattr(exc, "stats", {})),
        )
    except (ValueError, OSError, KeyError, TypeError) as exc:
        result.update(ok=False, blocked=True, preserve_previous=True, error=str(exc))
    result["observed_at"] = dt.datetime.now(CN_TZ).isoformat()
    receipt = _write_new(output / "receipt.json", result)
    _write_new(output / "heartbeat.json", {**result, "receipt": receipt})
    print(
        json.dumps({**result, "receipt": receipt}, ensure_ascii=False, allow_nan=False), flush=True
    )
    return 0 if result["ok"] else 2


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--cutoff", type=dt.date.fromisoformat, required=True)
    parser.add_argument("--home", type=Path, required=True)
    args = parser.parse_args()
    result = seal_universe_backfill(args.reference, args.sha256, cutoff=args.cutoff, home=args.home)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
