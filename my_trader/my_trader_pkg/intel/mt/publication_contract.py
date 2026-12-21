"""中线池发布协议契约层（常量 / 异常 / 快照规范化 / 摘要）.

与 publication.py 的边界：本模块只做纯函数校验与规范化，不触碰 store 与文件系统；
事务、产物落盘与 pointer CAS 留在 publication.py。两者合起来才是同一份协议，
拆分的唯一目的是让每个模块保持在单文件行数闸门之下。
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import hashlib
import json
import math
import re
from collections.abc import Iterable, Mapping
from pathlib import Path, PurePosixPath
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import CN_TZ

POOL_MT = "mt"

STATUS_PENDING = "pending"
STATUS_PUBLISHED = "published"
STATUS_ABORTED = "aborted"
_STATUSES = frozenset({STATUS_PENDING, STATUS_PUBLISHED, STATUS_ABORTED})
_DECISIONS = frozenset({"admitted", "rejected"})
_POOL_RE = re.compile(r"[a-z][a-z0-9_]{0,31}")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")

_SCORE_NUMERIC_FIELDS = (
    "dim_momentum",
    "dim_earnings",
    "dim_catalyst",
    "dim_valuation",
    "dim_flow",
    "total_score",
    "rps_250",
    "upside_neutral",
    "upside_bull",
    "downside_bear",
    "env_coeff",
)
_SCORE_FIELDS = (
    "biz_date",
    "code",
    "dim_momentum",
    "dim_earnings",
    "dim_catalyst",
    "dim_valuation",
    "dim_flow",
    "total_score",
    "path_type",
    "template_8",
    "rps_250",
    "upside_neutral",
    "upside_bull",
    "downside_bear",
    "env_coeff",
    "payload",
    "snapshot_at",
)
_ADMISSION_FIELDS = (
    "biz_date",
    "pool_layer",
    "code",
    "decision",
    "reason",
    "payload",
    "ts",
)

CrashHook = Callable[[str], None]


class PublicationError(RuntimeError):
    """发布协议基类异常。"""


class PublicationValidationError(PublicationError):
    """输入快照不满足协议契约；拒绝写入任何 intent。"""


class PublicationBusy(PublicationError):
    """同一 (pool, biz_date) 已有 pending intent（并发 writer 被拒）。"""


class PublicationSuperseded(PublicationError):
    """intent 或旧 writer 已被更高 generation 取代；CAS 拒绝切换。"""


class PublicationCorrupt(PublicationError):
    """pointer、快照或产物文件完整性校验失败；禁止回退读取。"""


@dataclasses.dataclass(frozen=True)
class PreparedBatch:
    """已提交的 pending intent；finish 才能推进 pointer。"""

    run_id: str
    pool: str
    biz_date: str
    generation: int
    base_generation: int
    input_digest: str
    semantic_digest: str
    content_digest: str
    artifact_sha256: str
    artifact_relpath: str
    legacy_relpath: str | None
    already_published: bool


@dataclasses.dataclass(frozen=True)
class PublishedBatch:
    """消费者按 pointer 解析出的同一代快照。"""

    run_id: str
    pool: str
    biz_date: str
    generation: int
    input_digest: str
    semantic_digest: str
    content_digest: str
    artifact_sha256: str
    artifact_path: Path | None
    artifact: dict[str, Any]
    scores: tuple[dict[str, Any], ...]
    admissions: tuple[dict[str, Any], ...]
    published_at: str
    mirror_error: str | None = None
    input_summary: dict[str, Any] = dataclasses.field(default_factory=dict, repr=False)

    @property
    def score_rows(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.scores]

    @property
    def admission_rows(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.admissions]


def _now_iso() -> str:
    return _dt.datetime.now(CN_TZ).isoformat(timespec="seconds")


def canonical_json(value: Any) -> str:
    """协议内唯一的规范化 JSON 编码（排序键、紧凑分隔符、拒绝 NaN）。"""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    )


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_text(value: str) -> str:
    return sha256_bytes(value.encode("utf-8"))


def payload_hash(entries: list[Any]) -> str:
    """MT 产物 entries 载荷哈希（与 pools.payload_hash 同一算法，单源）。"""
    canon = json.dumps(entries, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return sha256_text(canon)


def _day_str(value: Any, *, label: str = "biz_date") -> str:
    if isinstance(value, _dt.datetime):
        return value.date().isoformat()
    if isinstance(value, _dt.date):
        return value.isoformat()
    if isinstance(value, str):
        try:
            parsed = _dt.date.fromisoformat(value)
        except ValueError as exc:
            raise PublicationValidationError(f"{label} 非法日期: {value!r}") from exc
        if parsed.isoformat() != value:
            raise PublicationValidationError(f"{label} 必须为 YYYY-MM-DD: {value!r}")
        return value
    raise PublicationValidationError(f"{label} 必须是 date 或 ISO 字符串: {value!r}")


def _pool_str(pool: Any) -> str:
    if not isinstance(pool, str) or _POOL_RE.fullmatch(pool) is None:
        raise PublicationValidationError(f"pool 非法: {pool!r}")
    return pool


def _relative_posix(value: Any, *, label: str) -> str | None:
    if value is None:
        return None
    text = str(value).replace("\\", "/")
    if re.match(r"^[A-Za-z]:", text):
        raise PublicationValidationError(f"{label} 不得为绝对路径: {value!r}")
    path = PurePosixPath(text)
    if path.is_absolute() or not path.parts or any(p in (".", "..") for p in path.parts):
        raise PublicationValidationError(f"{label} 必须是安全的相对路径: {value!r}")
    return path.as_posix()


def _data_dir(store: Any) -> Path:
    rows = store.query_rows("PRAGMA database_list")
    for row in rows:
        name = row["name"]
        file_name = row["file"]
        if name == "main":
            if not file_name:
                raise PublicationError("发布协议需要磁盘 SQLite 数据库（不支持 :memory:）")
            return Path(str(file_name)).resolve().parent
    raise PublicationError("无法读取 SQLite database_list")


def _abs_relpath(store: Any, relpath: str) -> Path:
    return _data_dir(store) / Path(*PurePosixPath(relpath).parts)


def _finite_number(value: Any, *, label: str, allow_none: bool = True) -> float | None:
    if value is None:
        if allow_none:
            return None
        raise PublicationValidationError(f"{label} 缺失")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise PublicationValidationError(f"{label} 必须是数值: {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise PublicationValidationError(f"{label} 必须有限: {value!r}")
    return number


def _validate_finite_tree(value: Any, *, label: str) -> None:
    if value is None or isinstance(value, (str, bool)):
        return
    if isinstance(value, (int, float)):
        if not math.isfinite(float(value)):
            raise PublicationValidationError(f"{label} 含非有限数值: {value!r}")
        return
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise PublicationValidationError(f"{label} 的键必须是字符串: {key!r}")
            _validate_finite_tree(item, label=f"{label}.{key}")
        return
    if isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            _validate_finite_tree(item, label=f"{label}[{index}]")
        return
    raise PublicationValidationError(f"{label} 含不可 JSON 化类型: {type(value).__name__}")


def _json_object(value: Any, *, label: str) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError as exc:
            raise PublicationValidationError(f"{label} 不是合法 JSON: {exc}") from exc
    if not isinstance(value, Mapping):
        raise PublicationValidationError(f"{label} 必须是 JSON 对象")
    out = dict(value)
    _validate_finite_tree(out, label=label)
    return out


def _decode_canonical(raw: Any, *, label: str) -> dict[str, Any]:
    if not isinstance(raw, str):
        raise PublicationCorrupt(f"{label} 不是字符串")
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise PublicationCorrupt(f"{label} 非法 JSON: {exc}") from exc
    if not isinstance(value, dict):
        raise PublicationCorrupt(f"{label} 不是 JSON 对象")
    if canonical_json(value) != raw:
        raise PublicationCorrupt(f"{label} 非规范化编码（可能被改写）")
    return value


def normalize_scores(
    rows: Iterable[Mapping[str, Any]], *, biz_date: Any, now: str | None = None
) -> list[dict[str, Any]]:
    """校验并规范化评分快照；任何非有限值/缺字段在写 intent 前拒绝。"""
    day = _day_str(biz_date)
    stamp = now or _now_iso()
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, raw in enumerate(rows):
        if not isinstance(raw, Mapping):
            raise PublicationValidationError(f"scores[{index}] 必须是映射")
        code = raw.get("code")
        if not isinstance(code, str) or not code.strip():
            raise PublicationValidationError(f"scores[{index}].code 缺失或为空")
        if code in seen:
            raise PublicationValidationError(f"scores 重复代码: {code}")
        seen.add(code)
        row_day = raw.get("biz_date")
        if row_day is not None:
            row_day = _day_str(row_day, label=f"scores[{index}].biz_date")
            if row_day != day:
                raise PublicationValidationError(
                    f"scores[{index}].biz_date 与发布日不一致: {row_day} != {day}"
                )
        dims = raw.get("dims")
        if dims is not None and not isinstance(dims, Mapping):
            raise PublicationValidationError(f"scores[{index}].dims 必须是映射")
        upside = raw.get("upside")
        if upside is not None and not isinstance(upside, Mapping):
            raise PublicationValidationError(f"scores[{index}].upside 必须是映射")
        values: dict[str, Any] = {}
        for field in _SCORE_NUMERIC_FIELDS:
            source: Any
            if field.startswith("dim_") and dims is not None:
                source = dims.get(field[4:])
            elif field == "upside_neutral" and upside is not None:
                source = upside.get("neutral")
            elif field == "upside_bull" and upside is not None:
                source = upside.get("bull")
            elif field == "downside_bear" and upside is not None:
                source = upside.get("bear")
            else:
                source = raw.get(field)
            allow_none = field != "total_score"
            values[field] = _finite_number(
                source, label=f"scores[{index}].{field}", allow_none=allow_none
            )
        if values["env_coeff"] is None:
            values["env_coeff"] = 0.5
        payload = _json_object(raw.get("payload"), label=f"scores[{index}].payload")
        out.append(
            {
                "biz_date": day,
                "code": code,
                "dim_momentum": values["dim_momentum"],
                "dim_earnings": values["dim_earnings"],
                "dim_catalyst": values["dim_catalyst"],
                "dim_valuation": values["dim_valuation"],
                "dim_flow": values["dim_flow"],
                "total_score": values["total_score"],
                "path_type": str(raw.get("path_type") or ""),
                "template_8": str(raw.get("template_8") or ""),
                "rps_250": values["rps_250"],
                "upside_neutral": values["upside_neutral"],
                "upside_bull": values["upside_bull"],
                "downside_bear": values["downside_bear"],
                "env_coeff": values["env_coeff"],
                "payload": payload,
                "snapshot_at": str(raw.get("snapshot_at") or stamp),
            }
        )
    out.sort(key=lambda row: str(row["code"]))
    return out


def normalize_admissions(
    rows: Iterable[Any], *, biz_date: Any, now: str | None = None
) -> list[dict[str, Any]]:
    """校验并规范化准入快照（自然键 = biz_date+layer+code+decision）。"""
    day = _day_str(biz_date)
    stamp = now or _now_iso()
    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for index, raw in enumerate(rows):
        if isinstance(raw, Mapping):
            values = dict(raw)
        elif isinstance(raw, (tuple, list)):
            if len(raw) == 7:
                biz, layer, code, decision, reason, payload, ts = raw
            elif len(raw) == 6:
                biz, layer, code, decision, reason, payload = raw
                ts = stamp
            else:
                raise PublicationValidationError(f"admissions[{index}] 元组长度必须是 6 或 7")
            values = {
                "biz_date": biz,
                "pool_layer": layer,
                "code": code,
                "decision": decision,
                "reason": reason,
                "payload": payload,
                "ts": ts,
            }
        else:
            raise PublicationValidationError(f"admissions[{index}] 类型非法")
        row_day = values.get("biz_date")
        row_day = _day_str(row_day, label=f"admissions[{index}].biz_date")
        if row_day != day:
            raise PublicationValidationError(
                f"admissions[{index}].biz_date 与发布日不一致: {row_day} != {day}"
            )
        layer = values.get("pool_layer")
        code = values.get("code")
        decision = values.get("decision")
        if not isinstance(layer, str) or not layer.strip():
            raise PublicationValidationError(f"admissions[{index}].pool_layer 缺失")
        if not isinstance(code, str) or not code.strip():
            raise PublicationValidationError(f"admissions[{index}].code 缺失")
        if decision not in _DECISIONS:
            raise PublicationValidationError(f"admissions[{index}].decision 非法: {decision!r}")
        key = (layer, code, str(decision))
        if key in seen:
            raise PublicationValidationError(f"admissions 重复自然键: {key}")
        seen.add(key)
        payload = _json_object(values.get("payload"), label=f"admissions[{index}].payload")
        out.append(
            {
                "biz_date": day,
                "pool_layer": layer,
                "code": code,
                "decision": str(decision),
                "reason": str(values.get("reason") or ""),
                "payload": payload,
                "ts": str(values.get("ts") or stamp),
            }
        )
    out.sort(key=lambda row: (str(row["pool_layer"]), str(row["code"]), str(row["decision"])))
    return out


def normalize_artifact(
    artifact: Mapping[str, Any],
    *,
    biz_date: Any,
    expected_payload_hash: str | None = None,
) -> dict[str, Any]:
    """校验对外 JSON；payload_hash 若存在则必须与 entries 规范化哈希一致。"""
    if not isinstance(artifact, Mapping):
        raise PublicationValidationError("artifact 必须是映射")
    day = _day_str(biz_date)
    value = dict(artifact)
    if value.get("date") != day:
        raise PublicationValidationError(
            f"artifact.date 与发布日不一致: {value.get('date')!r} != {day}"
        )
    entries = value.get("entries")
    if not isinstance(entries, list):
        raise PublicationValidationError("artifact.entries 必须是列表")
    _validate_finite_tree(value, label="artifact")
    artifact_payload_hash = value.get("payload_hash")
    computed = payload_hash(entries)
    if artifact_payload_hash is not None:
        if (
            not isinstance(artifact_payload_hash, str)
            or _SHA256_RE.fullmatch(artifact_payload_hash) is None
        ):
            raise PublicationValidationError("artifact.payload_hash 必须是 64 位十六进制")
        if artifact_payload_hash != computed:
            raise PublicationValidationError("artifact.payload_hash 与 entries 不一致")
    if expected_payload_hash is not None and artifact_payload_hash != expected_payload_hash:
        raise PublicationValidationError("artifact.payload_hash 与调用方期望值不一致")
    return value


def _score_identity(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in _SCORE_FIELDS if field != "snapshot_at")


def _admission_identity(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in _ADMISSION_FIELDS if field != "ts")


def _semantic_digest(
    *,
    pool: str,
    biz_date: str,
    input_digest: str,
    payload_hash: str,
    scores: Iterable[Mapping[str, Any]],
    admissions: Iterable[Mapping[str, Any]],
) -> str:
    semantic = {
        "pool": pool,
        "biz_date": biz_date,
        "input_digest": input_digest,
        "payload_hash": payload_hash,
        "scores": [list(_score_identity(row)) for row in scores],
        "admissions": [list(_admission_identity(row)) for row in admissions],
    }
    return sha256_text(canonical_json(semantic))


def build_run_id(
    *,
    pool: str,
    biz_date: str,
    input_digest: str,
    payload_hash: str,
    scores: Iterable[Mapping[str, Any]],
    admissions: Iterable[Mapping[str, Any]],
) -> str:
    """由输入摘要 + 业务内容生成稳定 run_id（忽略 generated_at/snapshot_at 抖动）。"""
    digest = _semantic_digest(
        pool=pool,
        biz_date=biz_date,
        input_digest=input_digest,
        payload_hash=payload_hash,
        scores=scores,
        admissions=admissions,
    )
    return f"{pool}-{biz_date}-{digest[:16]}"


def _content_digest(
    artifact: Mapping[str, Any],
    scores: Iterable[Mapping[str, Any]],
    admissions: Iterable[Mapping[str, Any]],
) -> str:
    return sha256_text(
        canonical_json(
            {
                "artifact": dict(artifact),
                "scores": list(scores),
                "admissions": list(admissions),
            }
        )
    )


def _artifact_relpath(pool: str, biz_date: str, generation: int, digest: str) -> str:
    return f"{pool}_pools/publications/{pool}_{biz_date}.g{generation}.{digest[:16]}.json"
