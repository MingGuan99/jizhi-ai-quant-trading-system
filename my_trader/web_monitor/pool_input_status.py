"""五池页面的行情发布提示：只读既有收据，不改变池结论或执行资格。"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.market_data.caller import PUBLICATION_RECEIPT

logger = logging.getLogger(__name__)

_FAMILIES = frozenset({"st", "bc", "ms", "lt", "mt"})
_MAX_RECEIPT_BYTES = 256 * 1024


def _reason(payload: Mapping[str, Any]) -> tuple[str, str]:
    """仅输出受控原因；异常原文可含路径、凭据或内部调用身份。

    基础设施错误（OSError 家族）与业务拒绝分流：前者给独立 reason_code 并带
    errno / path_len / 疑似 MAX_PATH，不再落成通用 publication_failed（那会让
    五池页只显示「请查看运行日志」，与 2026-11-23 MAX_PATH 误判同型）。
    """
    error = payload.get("error")
    text = error if isinstance(error, str) else ""
    infra = payload.get("infra_error")
    if payload.get("error_kind") == "infrastructure" or isinstance(infra, Mapping):
        detail = infra if isinstance(infra, Mapping) else {}
        evidence: list[str] = []
        errno_name = detail.get("errno_name") or detail.get("errno")
        if errno_name is not None:
            evidence.append(f"errno={errno_name}")
        if detail.get("operation"):
            evidence.append(f"operation={detail['operation']}")
        if detail.get("path_len") is not None:
            evidence.append(f"path_len={detail['path_len']}")
        if detail.get("max_path_suspect") is True:
            evidence.append("疑似 MAX_PATH")
        suffix = "，".join(evidence) if evidence else "请查看运行日志中的对应业务日记录"
        return (
            "publication_infrastructure_error",
            f"行情输入包发布遇到基础设施错误（I/O/路径/磁盘），非输入缺失：{suffix}",
        )
    rules = (
        (
            ("日线引用晚于本业务日", "补件采集时间须属于业务日", "观察时间与业务日"),
            "observed_other_day",
            "输入观察时间与业务日不一致，未发布本业务日行情包",
        ),
        (("MT_LAKEHOUSE",), "input_config_missing", "行情输入存储配置尚未完成"),
        (
            ("日线引用", "daily_market_input"),
            "daily_reference_unavailable",
            "日线输入引用缺失或未通过校验",
        ),
        (("质量",), "input_quality_failed", "行情输入质量校验未通过"),
        (("截止", "已过补件"), "publication_deadline", "已超过行情输入包发布截止时间"),
        (("缺少", "缺失", "不可用"), "required_input_unavailable", "必需行情输入缺失或不可用"),
    )
    for markers, code, message in rules:
        if any(marker in text for marker in markers):
            return code, message
    return "publication_failed", "行情输入包发布失败，请查看运行日志中的对应业务日记录"


def _read_status(day: dt.date) -> dict[str, Any]:
    result = {
        "business_day": day.isoformat(),
        "status": "UNKNOWN",
        "reason_code": "status_unavailable",
        "reason": "行情输入发布状态暂不可读取",
    }
    configured = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    if not configured or not Path(configured).is_absolute():
        return {
            **result,
            "status": "NOT_REPORTED",
            "reason_code": "not_configured",
            "reason": "尚未配置行情输入发布状态",
        }
    candidates: list[tuple[dt.datetime, dict[str, Any]]] = []
    # switch 是生效授权；失败时保留旧授权，最新尝试由原发布方写入 heartbeat。
    for name in (PUBLICATION_RECEIPT, "market-input-pack-heartbeat.json"):
        try:
            with (Path(configured) / name).open("rb") as source:
                raw = source.read(_MAX_RECEIPT_BYTES + 1)
            if len(raw) > _MAX_RECEIPT_BYTES:
                return result
            receipt = json.loads(raw)
            if not isinstance(receipt, dict):
                return result
            recorded_day = receipt.get("business_day")
            if (
                not isinstance(recorded_day, str)
                or dt.date.fromisoformat(recorded_day).isoformat() != recorded_day
            ):
                return result
            if recorded_day != day.isoformat():
                continue
            stamp = dt.datetime.fromisoformat(receipt["timestamp"])
            if stamp.utcoffset() is None or receipt.get("status") not in {
                "PASS",
                "BLOCKED",
                "REUSED",
            }:
                return result
            candidates.append((stamp.astimezone(CN_TZ), receipt))
        except FileNotFoundError:
            # 收据尚未落盘属常态分支；留痕以区分「无发布」与「读不到」。
            logger.debug("行情发布收据不存在，跳过: %s", name)
            continue
        except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
            return result
    if not candidates:
        return {
            **result,
            "status": "NOT_REPORTED",
            "reason_code": "no_same_day_receipt",
            "reason": "所选业务日尚无行情输入发布记录",
        }
    stamp, latest = max(candidates, key=lambda item: (item[0], item[1]["status"] == "BLOCKED"))
    if latest["status"] == "BLOCKED":
        code, message = _reason(latest)
        return {
            **result,
            "status": "BLOCKED",
            "reason_code": code,
            "reason": message,
            "observed_at": stamp.isoformat(),
        }
    return {
        **result,
        "status": "PASS",
        "reason_code": "published",
        "reason": "行情输入包已发布",
        "observed_at": stamp.isoformat(),
    }


def _parse_day(raw: Any) -> dt.date | None:
    if not isinstance(raw, str) or not raw:
        return None
    parsed: dt.date | None = None
    try:
        parsed = dt.date.fromisoformat(f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}" if len(raw) == 8 else raw)
    except ValueError:
        logger.debug("业务日不可解析, 按缺失处理: %r", raw)
    return parsed


def _node_status_day(node: Mapping[str, Any], default: dt.date) -> dt.date | None:
    """节点真实依赖的行情输入业务日：来源日 D，其次预期来源日，均不可证则 None。

    RD-08：盘前视图读的是 D 盘后产物，其行情输入收据属于 D，不属于使用日 T。
    RD-N05：来源日验证失败而缺失时，用 expected_source_biz_date，不得把使用日 T 的
    PASS 贴到旧日池；节点声明了来源但两者都不可证时返回 None（显示未知）。
    节点完全没有来源声明（同日池）才按请求使用日查。
    """
    raw_source = node.get("source_biz_date")
    raw_expected = node.get("expected_source_biz_date")
    for raw in (raw_source, raw_expected):
        parsed = _parse_day(raw)
        if parsed is not None:
            return parsed
    if raw_source or raw_expected:
        return None
    return default


def _unverifiable_source_status() -> dict[str, Any]:
    return {
        "business_day": None,
        "status": "UNKNOWN",
        "reason_code": "source_day_unverifiable",
        "reason": "节点来源业务日不可证，无法确定对应的行情输入发布状态",
    }


def annotate_input_publication(nodes: list[dict[str, Any]], day: dt.date) -> list[dict[str, Any]]:
    """同次 API 请求每个业务日只读一轮状态；保留原节点降级标记、成员和来源身份。"""
    selected = [str(node.get("pool_id", "")).partition(".")[0] in _FAMILIES for node in nodes]
    if not any(selected):
        return nodes
    statuses: dict[dt.date, dict[str, Any]] = {}
    annotated: list[dict[str, Any]] = []
    for node, include in zip(nodes, selected, strict=True):
        if not include:
            annotated.append(node)
            continue
        status_day = _node_status_day(node, day)
        if status_day is None:
            annotated.append({**node, "input_publication": _unverifiable_source_status()})
            continue
        if status_day not in statuses:
            statuses[status_day] = _read_status(status_day)
        annotated.append({**node, "input_publication": dict(statuses[status_day])})
    return annotated
