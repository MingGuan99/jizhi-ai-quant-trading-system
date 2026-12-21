"""raw 选择性归档 (采集 SPEC §8.4) — 不可再生文本源的原始响应按日归档.

- 归档对象 = 注册表文本源白名单 (§8.4 清单 + irm_full 扩展通道);
  行情/盘面/分类等可再生源 (zt_pool/lhb/ths_concept/overseas_us/
  xtquant_market/restricted_release) 不归档 —— 可按日重抓或回补, 归档即重复建设;
- 落点 ``data/intel/raw/<source_id>/<biz_date>.jsonl`` 追加, 单条一行:
  ``{"ingested_at": ISO, "raw": {...}}`` —— 不入 SQLite (防库膨胀);
- 保留期 90 日仅为**观测窗口** (§8.4 初值): 2026-10-06 用户裁决「采集历史数据不得
  删除, 需长期保留供回测」后, afterclose 批尾只统计「若不关停会删什么」, **不再删除
  任何归档文件** (关停实现与静态守卫见 :func:`cleanup_raw`);
- 失败语义: 归档失败只降级告警不炸批 (归档是旁路证据链, 非主链路).

用途: 证据链审计 / 回放修复 / 白名单扩展后的重算.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import logging
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Mapping

from my_trader_pkg.common.retention_scope import filter_in_scope

logger = logging.getLogger("intel.raw_archive")

# 保留期观测窗口 (采集 SPEC §8.4 提案值, 标定域)。2026-10-06 用户裁决后**只用于
# 判「若不关停会删什么」**, 不触发任何删除 (见 cleanup_raw)。
_KEEP_DAYS = 90

# §8.4 归档白名单: 不可再生文本源 (irm_full 为 irm 的全量扩展通道, 同轨归档)
# C4 扩充 (2026-08-26): sina_roll (滚动流无历史) / pbc_omo (公告列表滚动)
# 入白名单; forecast/margin/etf_share/block_trade/disclosure_calendar 属
# 可按日重抓/回补的可再生源, 不归档 (同 zt_pool/lhb 口径).
# C5 扩充 (2026-08-27): em_724 (滚动快讯, realSort 翻页回溯深度有限) 入白名单.
# R2-B2: 移除死键 sina/wscn/ths_flash —— 三子通道 raw 实际经 fetch_gov_flash
# 合并产出归档在 gov_flash 目录 (通道溯源靠 raw 内 author 字段), 白名单三键
# 永不产生独立归档目录, 留着只是清单口径失真.
# 20261003 审计 F-27 对齐: xinhua_roll/cs_news (滚动流无历史) 与 gov_watch
# (政务官网页面滚动不可再生) 按 §8.4 判据应归档 —— 三源 run_batch 均有
# archive_raws 接线但白名单漏列, 每日确定 no-op 零告警; stcn/zqrb 为日期
# 寻址电子报 (可按日重抓, 可再生) 不入白名单, 其死接线调用已删 (见 run_batch).
ARCHIVE_SOURCES: frozenset[str] = frozenset(
    {
        "cninfo",
        "research",
        "jgdy",
        "jgdy_detail",
        "irm",
        "irm_full",
        "minutes",
        "jin10",
        "cctv",
        "gov_flash",
        "sina_roll",
        "pbc_omo",
        "em_724",
        "xinhua_roll",
        "cs_news",
        "gov_watch",
        # 2026-11-20: 千股千评全市场截面（RPT_DMSK_TS_STOCKNEW）。判据是**不可再生**而非
        # 「文本」: 上游只保留最新一日快照, 历史日过滤一律 9201 空, 错过即永久缺失 ⇒
        # 必须按日归档（约 5,206 行/日）; 与 zt_pool/lhb 等「可按日重抓」的可再生源不同。
        "ts_comment",
        # 2026-11-23 数据面回补: north_top10 无 documents 消费面, 回补唯一持久化
        # 通道就是 raw 归档 (每日约 20 行, 体积可控); 虽可按日重抓, 但回补证据
        # 必须落盘才能被读面消费 —— 按「数据面例外」登记, 不推广到其他盘面源。
        "north_top10",
    }
)

DEFAULT_READ_LIMIT = 100
MAX_READ_LIMIT = 1000
_MAX_LINE_BYTES = 16 * 1024 * 1024
_SOURCE_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_CURSOR_VERSION = 1


class RawArchiveError(ValueError):
    """归档读面参数、游标或快照一致性校验失败。"""


@dataclass(frozen=True)
class RawArchiveDiagnostic:
    """一个被排除的文件或物理行；诊断存在时不得把空页解释成全量成功。"""

    source_id: str
    path: Path
    code: str
    detail: str
    batch_day: date | None = None
    line_no: int | None = None


@dataclass(frozen=True)
class RawArchiveFile:
    """索引中的单文件快照；批次日只用于选文件，绝不代表 raw 内容日。"""

    source_id: str
    batch_day: date
    path: Path
    size_bytes: int
    mtime_ns: int


@dataclass(frozen=True)
class RawArchiveIndex:
    """轻量目录索引，不扫描 JSONL 内容；``diagnostics`` 非空即存在显式缺口。"""

    source_id: str
    root: Path
    batch_start: date | None
    batch_end: date | None
    files: tuple[RawArchiveFile, ...]
    diagnostics: tuple[RawArchiveDiagnostic, ...]


@dataclass(frozen=True)
class RawArchiveRecord:
    """完整保留归档信封（含维护字段），并暴露解析后的 aware 入库时刻。"""

    source_id: str
    batch_day: date
    line_no: int
    ingested_at: datetime
    payload: dict[str, Any]

    @property
    def raw(self) -> dict[str, Any]:
        return self.payload["raw"]


@dataclass(frozen=True)
class RawArchivePage:
    """一页结果；``next_cursor`` 非空时，即使 records 为空也必须继续续读。"""

    records: tuple[RawArchiveRecord, ...]
    diagnostics: tuple[RawArchiveDiagnostic, ...]
    next_cursor: str | None
    scanned_lines: int


def _reader_now() -> datetime:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn()


def _validate_source_id(source_id: str) -> None:
    if not isinstance(source_id, str) or _SOURCE_ID_RE.fullmatch(source_id) is None:
        raise RawArchiveError(f"非法 raw 归档 source_id: {source_id!r}")


def _source_root(cfg: Any, source_id: str) -> tuple[Path, Path]:
    _validate_source_id(source_id)
    root = (cfg.data_dir / "raw").resolve()
    source_root = root / source_id
    if not source_root.is_dir():
        raise RawArchiveError(f"raw 归档源目录不存在: {source_root}")
    resolved = source_root.resolve(strict=True)
    if not resolved.is_relative_to(root):
        raise RawArchiveError(f"raw 归档源目录越出数据根: {source_root}")
    return root, resolved


def _batch_window(
    batch_start: date | None,
    batch_end: date | None,
    *,
    today: date,
) -> tuple[date | None, date | None]:
    for name, value in (("batch_start", batch_start), ("batch_end", batch_end)):
        if value is not None and (isinstance(value, datetime) or not isinstance(value, date)):
            raise RawArchiveError(f"{name} 必须是 date 或 None")
        if value is not None and value > today:
            raise RawArchiveError(f"{name} 不得使用未来批次日: {value.isoformat()}")
    if batch_start is not None and batch_end is not None and batch_start > batch_end:
        raise RawArchiveError("batch_start 不得晚于 batch_end")
    return batch_start, batch_end


def _file_diagnostic(
    source_id: str,
    path: Path,
    code: str,
    detail: str,
    batch_day: date | None = None,
) -> RawArchiveDiagnostic:
    return RawArchiveDiagnostic(
        source_id=source_id,
        path=path,
        code=code,
        detail=detail,
        batch_day=batch_day,
    )


def _build_raw_archive_index(
    cfg: Any,
    source_id: str,
    *,
    batch_start: date | None,
    batch_end: date | None,
    now: datetime,
) -> RawArchiveIndex:
    root, source_root = _source_root(cfg, source_id)
    batch_start, batch_end = _batch_window(batch_start, batch_end, today=now.date())
    files: list[RawArchiveFile] = []
    diagnostics: list[RawArchiveDiagnostic] = []
    try:
        candidates = sorted(source_root.iterdir(), key=lambda path: path.name)
    except OSError as exc:
        raise RawArchiveError(f"raw 归档源目录不可读: {source_root}: {exc}") from exc
    for path in candidates:
        if path.suffix != ".jsonl":
            continue
        batch_day: date | None = None
        if len(path.stem) == 8 and path.stem.isdigit():
            try:
                batch_day = date(
                    int(path.stem[:4]),
                    int(path.stem[4:6]),
                    int(path.stem[6:8]),
                )
            except ValueError:
                batch_day = None
        if batch_day is None:
            diagnostics.append(
                _file_diagnostic(
                    source_id, path, "invalid_batch_filename", "文件名须为 YYYYMMDD.jsonl"
                )
            )
            continue
        if batch_day > now.date():
            diagnostics.append(
                _file_diagnostic(
                    source_id,
                    path,
                    "future_batch_day",
                    "批次日晚于当前中国自然日，拒绝纳入可读索引",
                    batch_day,
                )
            )
            continue
        if batch_start is not None and batch_day < batch_start:
            continue
        if batch_end is not None and batch_day > batch_end:
            continue
        try:
            resolved = path.resolve(strict=True)
            if not resolved.is_file() or not resolved.is_relative_to(source_root):
                diagnostics.append(
                    _file_diagnostic(
                        source_id,
                        path,
                        "invalid_archive_file",
                        "不是源目录内的普通文件",
                        batch_day,
                    )
                )
                continue
            stat = resolved.stat()
        except OSError as exc:
            diagnostics.append(_file_diagnostic(source_id, path, "stat_error", str(exc), batch_day))
            continue
        files.append(
            RawArchiveFile(
                source_id=source_id,
                batch_day=batch_day,
                path=resolved,
                size_bytes=stat.st_size,
                mtime_ns=stat.st_mtime_ns,
            )
        )
    return RawArchiveIndex(
        source_id=source_id,
        root=root,
        batch_start=batch_start,
        batch_end=batch_end,
        files=tuple(files),
        diagnostics=tuple(diagnostics),
    )


def build_raw_archive_index(
    cfg: Any,
    source_id: str,
    *,
    batch_start: date | None = None,
    batch_end: date | None = None,
) -> RawArchiveIndex:
    """建立指定源与批次日窗口的轻量索引，缺目录直接失败，坏文件显式诊断。"""

    return _build_raw_archive_index(
        cfg,
        source_id,
        batch_start=batch_start,
        batch_end=batch_end,
        now=_reader_now(),
    )


def _aware_filter(value: datetime | str | None, name: str, *, now: datetime) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.strip())
        except ValueError as exc:
            raise RawArchiveError(f"{name} 不是合法 ISO 时间") from exc
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise RawArchiveError(f"{name} 必须是 aware datetime、ISO 字符串或 None")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RawArchiveError(f"{name} 必须显式携带时区，拒绝猜测 naive 时间")
    parsed = parsed.astimezone(UTC)
    if parsed > now:
        raise RawArchiveError(f"{name} 不得晚于当前时刻")
    return parsed


def _query_digest(
    index: RawArchiveIndex,
    ingested_since: datetime | None,
    as_of: datetime | None,
) -> str:
    value = {
        "root": str(index.root),
        "source_id": index.source_id,
        "batch_start": index.batch_start.isoformat() if index.batch_start else None,
        "batch_end": index.batch_end.isoformat() if index.batch_end else None,
        "ingested_since": ingested_since.isoformat() if ingested_since else None,
        "as_of": as_of.isoformat() if as_of else None,
    }
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def _snapshot_digest(index: RawArchiveIndex) -> str:
    value = [
        [item.path.name, item.batch_day.isoformat(), item.size_bytes, item.mtime_ns]
        for item in index.files
    ]
    encoded = json.dumps(value, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _encode_cursor(query: str, snapshot: str, file_index: int, offset: int, line_no: int) -> str:
    value = {
        "v": _CURSOR_VERSION,
        "q": query,
        "s": snapshot,
        "f": file_index,
        "o": offset,
        "l": line_no,
    }
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
        "ascii"
    )
    return base64.urlsafe_b64encode(encoded).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, query: str, snapshot: str, file_count: int) -> tuple[int, int, int]:
    try:
        if not isinstance(cursor, str) or not cursor or len(cursor) > 8192:
            raise ValueError("游标为空或过长")
        encoded = cursor.encode("ascii")
        decoded = base64.b64decode(
            encoded + b"=" * (-len(encoded) % 4),
            altchars=b"-_",
            validate=True,
        )
        value = json.loads(decoded)
        if not isinstance(value, dict) or set(value) != {"v", "q", "s", "f", "o", "l"}:
            raise ValueError("游标字段不完整")
        if value["v"] != _CURSOR_VERSION or value["q"] != query or value["s"] != snapshot:
            raise ValueError("游标不属于当前查询或文件快照")
        file_index, offset, line_no = value["f"], value["o"], value["l"]
        if any(type(item) is not int for item in (file_index, offset, line_no)):
            raise ValueError("游标位置类型非法")
        if not 0 <= file_index < file_count or offset < 0 or line_no < 1:
            raise ValueError("游标位置越界")
        return file_index, offset, line_no
    except (ValueError, binascii.Error) as exc:
        raise RawArchiveError(f"无效 raw 归档续读游标: {exc}") from exc


def _verify_file_snapshot(item: RawArchiveFile) -> None:
    try:
        stat = item.path.stat()
    except OSError as exc:
        raise RawArchiveError(f"raw 归档文件快照失效: {item.path}: {exc}") from exc
    if not item.path.is_file() or (stat.st_size, stat.st_mtime_ns) != (
        item.size_bytes,
        item.mtime_ns,
    ):
        raise RawArchiveError(f"raw 归档文件在索引后发生变化，拒绝不一致续读: {item.path}")


def _line_diagnostic(
    item: RawArchiveFile,
    line_no: int,
    code: str,
    detail: str,
) -> RawArchiveDiagnostic:
    return RawArchiveDiagnostic(
        source_id=item.source_id,
        path=item.path,
        code=code,
        detail=detail,
        batch_day=item.batch_day,
        line_no=line_no,
    )


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"非标准 JSON 数值: {value}")


def _parse_archive_line(
    item: RawArchiveFile,
    line_no: int,
    line: bytes,
    *,
    now: datetime,
) -> RawArchiveRecord | RawArchiveDiagnostic:
    if not line.strip():
        return _line_diagnostic(item, line_no, "empty_line", "空物理行不属于有效归档记录")
    try:
        text = line.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        return _line_diagnostic(item, line_no, "invalid_utf8", str(exc))
    try:
        payload = json.loads(text, parse_constant=_reject_json_constant)
    except (json.JSONDecodeError, ValueError) as exc:
        return _line_diagnostic(item, line_no, "invalid_json", str(exc))
    if not isinstance(payload, dict):
        return _line_diagnostic(item, line_no, "not_object", "归档行顶层必须是 object")
    ingested_text = payload.get("ingested_at")
    if not isinstance(ingested_text, str) or not ingested_text.strip():
        return _line_diagnostic(item, line_no, "invalid_ingested_at", "缺失或非字符串 ingested_at")
    try:
        ingested_at = datetime.fromisoformat(ingested_text.strip())
    except ValueError as exc:
        return _line_diagnostic(item, line_no, "invalid_ingested_at", str(exc))
    if ingested_at.tzinfo is None or ingested_at.utcoffset() is None:
        return _line_diagnostic(
            item,
            line_no,
            "naive_ingested_at",
            "ingested_at 必须显式携带时区",
        )
    ingested_at = ingested_at.astimezone(UTC)
    if ingested_at > now:
        return _line_diagnostic(
            item,
            line_no,
            "future_ingested_at",
            "ingested_at 晚于当前时刻，拒绝当作可见历史",
        )
    if not isinstance(payload.get("raw"), dict):
        return _line_diagnostic(item, line_no, "invalid_raw", "raw 必须是 object")
    return RawArchiveRecord(
        source_id=item.source_id,
        batch_day=item.batch_day,
        line_no=line_no,
        ingested_at=ingested_at,
        payload=payload,
    )


def read_raw_archive(
    cfg: Any,
    source_id: str,
    *,
    batch_start: date | None = None,
    batch_end: date | None = None,
    ingested_since: datetime | str | None = None,
    as_of: datetime | str | None = None,
    limit: int = DEFAULT_READ_LIMIT,
    cursor: str | None = None,
    index: RawArchiveIndex | None = None,
) -> RawArchivePage:
    """有界读取 raw 归档，按物理文件顺序分页并保留完整信封。

    ``limit`` 同时是单页**返回记录数与扫描物理行数**的硬上限（默认 100、最大 1000），
    因而过滤后空页也可能带 ``next_cursor``；调用方必须续读到游标为空，不能把首屏空结果
    当成无数据。损坏行消耗扫描预算并进入 ``diagnostics``，不会静默降为空成功。

    批次日起止均含端点，只用于选择文件；内容日仍由 ``raw.publish_date/published_at``
    表达。``ingested_since`` / ``as_of`` 均作用于信封 ``ingested_at``，分别为 >= / <=，
    且必须带时区。缺省 ``as_of`` 不代表接受未来数据：晚于当前中国墙钟的行会诊断并排除。

    游标绑定查询与文件大小/mtime 快照，并以字节偏移续读；跨页追写、删改、换查询或伪造
    游标均 fail-closed。传入显式 ``index`` 时也会逐文件核对快照，调用方不得复用陈旧索引。
    """

    if type(limit) is not int or not 1 <= limit <= MAX_READ_LIMIT:
        raise RawArchiveError(f"limit 必须是 1..{MAX_READ_LIMIT} 的整数，不得静默截断")
    now_local = _reader_now()
    now = now_local.astimezone(UTC)
    batch_start, batch_end = _batch_window(batch_start, batch_end, today=now_local.date())
    since = _aware_filter(ingested_since, "ingested_since", now=now)
    cutoff = _aware_filter(as_of, "as_of", now=now)
    if since is not None and cutoff is not None and since > cutoff:
        raise RawArchiveError("ingested_since 不得晚于 as_of")
    if index is None:
        index = _build_raw_archive_index(
            cfg,
            source_id,
            batch_start=batch_start,
            batch_end=batch_end,
            now=now_local,
        )
    else:
        if not isinstance(index, RawArchiveIndex):
            raise RawArchiveError("index 必须是 build_raw_archive_index 的返回值")
        root, _ = _source_root(cfg, source_id)
        if (
            index.root != root
            or index.source_id != source_id
            or index.batch_start != batch_start
            or index.batch_end != batch_end
        ):
            raise RawArchiveError("index 与当前数据源、source 或批次日窗口不一致")
    query = _query_digest(index, since, cutoff)
    snapshot = _snapshot_digest(index)
    if cursor is None:
        file_index, offset, line_no = 0, 0, 1
    else:
        if not index.files:
            raise RawArchiveError("空索引不存在可续读游标")
        file_index, offset, line_no = _decode_cursor(cursor, query, snapshot, len(index.files))

    records: list[RawArchiveRecord] = []
    diagnostics: list[RawArchiveDiagnostic] = list(index.diagnostics)
    scanned = 0
    while file_index < len(index.files):
        item = index.files[file_index]
        _verify_file_snapshot(item)
        if offset > item.size_bytes:
            raise RawArchiveError("续读偏移超过归档文件大小")
        with item.path.open("rb") as fh:
            if offset:
                fh.seek(offset - 1)
                if fh.read(1) != b"\n":
                    raise RawArchiveError("续读偏移不在 JSONL 物理行边界")
            fh.seek(offset)
            while scanned < limit:
                line = fh.readline(_MAX_LINE_BYTES + 1)
                if not line:
                    break
                if len(line) > _MAX_LINE_BYTES:
                    raise RawArchiveError(
                        f"raw 归档单行超过 {_MAX_LINE_BYTES} 字节硬上限: {item.path}:{line_no}"
                    )
                offset = fh.tell()
                scanned += 1
                parsed = _parse_archive_line(item, line_no, line, now=now)
                line_no += 1
                if isinstance(parsed, RawArchiveDiagnostic):
                    diagnostics.append(parsed)
                    continue
                if since is not None and parsed.ingested_at < since:
                    continue
                if cutoff is not None and parsed.ingested_at > cutoff:
                    continue
                records.append(parsed)
        _verify_file_snapshot(item)
        if offset < item.size_bytes:
            next_cursor: str | None = _encode_cursor(query, snapshot, file_index, offset, line_no)
            return RawArchivePage(tuple(records), tuple(diagnostics), next_cursor, scanned)
        file_index += 1
        offset = 0
        line_no = 1
        if scanned >= limit:
            next_cursor = (
                _encode_cursor(query, snapshot, file_index, offset, line_no)
                if file_index < len(index.files)
                else None
            )
            return RawArchivePage(tuple(records), tuple(diagnostics), next_cursor, scanned)
    return RawArchivePage(tuple(records), tuple(diagnostics), None, scanned)


def raw_dir(cfg: Any, source_id: str) -> Path:
    return cfg.data_dir / "raw" / source_id


def _now_iso() -> str:
    from my_trader_pkg.common.tz_utils import CN_TZ

    return datetime.now(tz=CN_TZ).isoformat(timespec="seconds")


def archive_raws_with_receipt(
    cfg: Any,
    source_id: str,
    biz_date: date,
    raws: list[dict[str, Any]],
    *,
    maintenance_origin: str = "",
    daily_collection: bool = False,
) -> dict[str, Any]:
    """raw dict 列表按日追加归档并返回可消费的证据收据。

    **语义（2026-09-13 审计登记项澄清）**：文件名 ``{biz_date}.jsonl`` 的键是
    **批次日**（``biz_date`` 入参），**不是 raw 自身的 ``publish_date``** —— 每行
    含 ``ingested_at`` 墙钟（**调用级**：同一次调用的所有行共享同一时间戳，非行级；
    取自 ``datetime.now(CN_TZ)``，不受 ``MT_TEST_NOW_CN`` 冻结钟影响），故回放轮
    （``replay_backtest``）写下的历史日文件记的是「该轮回放**实际抓到了什么**」。
    读方必须以 ``ingested_at`` 判读，**不得把文件名当作内容日**（曾据「文件名 = 历史日」
    把它读成「历史日数据被今日 raw 污染」，实为「入库时刻」语义）。程序化读取统一走
    :func:`read_raw_archive` / :func:`build_raw_archive_index` 的批次日、as-of、分页与
    损坏诊断契约，不得另建把文件名当内容日的第二读口径。
    """
    maintenance = source_id in {"margin", "margin_detail"} and bool(maintenance_origin.strip())
    daily_margin_detail = source_id == "margin_detail" and daily_collection
    if (
        source_id not in ARCHIVE_SOURCES and not maintenance and not daily_margin_detail
    ) or not raws:
        return {
            "status": "NOT_APPLICABLE",
            "source_id": source_id,
            "biz_date": biz_date.isoformat(),
            "expected": len(raws),
            "written": 0,
            "dropped": 0,
            "evidence_missing": False,
        }
    d = raw_dir(cfg, source_id)
    try:
        d.mkdir(parents=True, exist_ok=True)
        ts = _now_iso()
        # R2-B2: 逐行隔离序列化 —— 原整批 list comprehension 一条坏行
        # (NaN/不可序列化对象) 即 ValueError 丢弃该源该日全部归档, 单坏行
        # 放大为全日证据链丢失
        lines: list[str] = []
        dropped = 0
        for r in raws:
            try:
                payload: dict[str, Any] = {"ingested_at": ts, "raw": r}
                if maintenance:
                    payload["maintenance_origin"] = maintenance_origin
                if daily_margin_detail:
                    payload["run_kind"] = "afterclose"
                if (maintenance or daily_margin_detail) and isinstance(r.get("publish_date"), date):
                    payload["raw"] = {**r, "publish_date": r["publish_date"].isoformat()}
                lines.append(json.dumps(payload, ensure_ascii=False, allow_nan=False))
            except (TypeError, ValueError):
                dropped += 1
                continue
        with (d / f"{biz_date.strftime('%Y%m%d')}.jsonl").open("a", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n" if lines else "")
        if dropped:
            logger.warning("raw 归档跳过 %d 条不可序列化行 (%s/%s)", dropped, source_id, biz_date)
        written = len(lines)
        return {
            "status": "PROVEN" if written == len(raws) else "BLOCKED",
            "source_id": source_id,
            "biz_date": biz_date.isoformat(),
            "expected": len(raws),
            "written": written,
            "dropped": dropped,
            "evidence_missing": written != len(raws),
        }
    except Exception as e:  # 旁路降级: 归档失败不炸主链路
        logger.warning("raw 归档失败 (%s/%s): %s", source_id, biz_date, e)
        return {
            "status": "BLOCKED",
            "source_id": source_id,
            "biz_date": biz_date.isoformat(),
            "expected": len(raws),
            "written": 0,
            "dropped": 0,
            "evidence_missing": True,
            "error": f"{type(e).__name__}: {e}",
        }


def archive_raws(
    cfg: Any,
    source_id: str,
    biz_date: date,
    raws: list[dict[str, Any]],
    *,
    maintenance_origin: str = "",
    daily_collection: bool = False,
) -> int:
    """兼容旧调用方，返回实际写入条数；需要健康判定时消费结构化 receipt。"""

    receipt = archive_raws_with_receipt(
        cfg,
        source_id,
        biz_date,
        raws,
        maintenance_origin=maintenance_origin,
        daily_collection=daily_collection,
    )
    return int(receipt.get("written", 0))


_DEFAULT_ARCHIVE_RAWS = archive_raws


def archive_raws_receipt(
    cfg: Any,
    source_id: str,
    biz_date: date,
    raws: list[dict[str, Any]],
    *,
    maintenance_origin: str = "",
    daily_collection: bool = False,
) -> dict[str, Any]:
    """返回结构化收据，同时保留旧 ``archive_raws`` 注入兼容性。"""
    if archive_raws is _DEFAULT_ARCHIVE_RAWS:
        return archive_raws_with_receipt(
            cfg,
            source_id,
            biz_date,
            raws,
            maintenance_origin=maintenance_origin,
            daily_collection=daily_collection,
        )
    expected = len(raws)
    try:
        result = archive_raws(
            cfg,
            source_id,
            biz_date,
            raws,
            maintenance_origin=maintenance_origin,
            daily_collection=daily_collection,
        )
    except Exception as exc:  # pragma: no cover - 注入替身异常由调用方断言
        return {
            "status": "BLOCKED",
            "source_id": source_id,
            "biz_date": biz_date.isoformat(),
            "expected": expected,
            "written": 0,
            "dropped": 0,
            "evidence_missing": True,
            "error": f"{type(exc).__name__}: {exc}",
        }
    if isinstance(result, Mapping):
        return dict(result)
    written = int(result)
    return {
        "status": "PROVEN" if written == expected else "BLOCKED",
        "source_id": source_id,
        "biz_date": biz_date.isoformat(),
        "expected": expected,
        "written": written,
        "dropped": max(expected - written, 0),
        "evidence_missing": written != expected,
    }


def _coverage_legs(source_id: str, coverage: dict[str, Any]) -> tuple[list[str], list[str]]:
    """覆盖收据 → (应有腿, 已证完整腿).

    腿口径按源的既有领域契约, 不新造: 两融 = 日 × 交易所 (``coverage['days']``);
    业绩 = 报表 (``coverage['reports']`` 的 ``预告``/``快报``); 机构持仓 = 机构类别
    (``coverage['reports']`` 的 ``基金``/``QFII``/``社保``/``券商``/``保险``/``信托``)。
    """
    if source_id in {"margin", "margin_detail"}:
        days = coverage["days"]
        expected = [f"{day}/{market}" for day in sorted(days) for market in ("sse", "szse")]
        actual = [
            f"{day}/{market}"
            for day, legs in sorted(days.items())
            for market in ("sse", "szse")
            if legs.get(market, {}).get("status") == "complete"
        ]
        return expected, actual
    if source_id in {"forecast", "fund_hold"}:
        reports = coverage.get("reports")
        if not isinstance(reports, dict) or not reports:
            raise ValueError(f"{source_id} 覆盖收据缺少 reports")
        expected = sorted(reports)
        actual = sorted(
            kind
            for kind, leg in reports.items()
            if isinstance(leg, dict) and leg.get("status") == "complete"
        )
        return expected, actual
    raise ValueError("覆盖失败归档仅限两融/业绩/机构持仓源")


def archive_fetch_coverage_failure(
    cfg: Any,
    source_id: str,
    biz_date: date,
    partial_rows: list[dict[str, Any]],
    coverage: dict[str, Any],
) -> dict[str, Any]:
    """保存覆盖失败证据 (两融/业绩/机构持仓)；正常采集仍受原归档白名单约束。

    部分原始事实 (``partial_rows``) 与逐腿覆盖收据一并落盘 —— 故障后重跑靠
    幂等 doc_id 补齐, 本归档只作证据链, 不给部分结果伪造「完整输入」身份。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    expected, actual = _coverage_legs(source_id, coverage)
    diagnostic: dict[str, Any] = {
        "source": source_id,
        "biz_date": biz_date.isoformat(),
        "coverage": coverage,
        "partial_n": len(partial_rows),
        "expected": expected,
        "actual": actual,
        "missing": sorted(set(expected) - set(actual)),
    }
    # 逐腿状态摘要进 health note: 健康面单看 note 也能分辨 部分/失败/未知
    # (业绩逐报表 / 机构持仓逐类别同构造: ``reports`` 键为腿名)
    reports = coverage.get("reports")
    if isinstance(reports, dict):
        diagnostic["statuses"] = {
            kind: (str(leg.get("status")) if isinstance(leg, dict) else "unknown")
            for kind, leg in sorted(reports.items())
        }
        statuses_text = ",".join(f"{k}={v}" for k, v in diagnostic["statuses"].items()) + "; "
    else:
        statuses_text = ""
    try:
        payload = {**diagnostic, "partial_rows": partial_rows}
        digest = hashlib.sha256(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
        ).hexdigest()
        relative = Path("raw") / source_id / f"{biz_date:%Y%m%d}.coverage-{digest}.json"
        diagnostic["sha256"] = digest
        diagnostic["artifact"] = relative.as_posix()
        atomic_write_json(cfg.data_dir / relative, {**payload, "ingested_at": _now_iso()})
        diagnostic["archived"] = True
        diagnostic["note"] = (
            f"覆盖不完整; {statuses_text}partial={len(partial_rows)}; {relative.as_posix()}"
        )
    except Exception as exc:
        # 证据写盘失败仍保留完整覆盖诊断供批次 stats 留痕，绝不改变源失败状态。
        diagnostic["archived"] = False
        diagnostic["archive_error"] = repr(exc)
        diagnostic["note"] = (
            f"覆盖不完整; {statuses_text}partial={len(partial_rows)}; 诊断归档失败: {exc!r}"
        )
        logger.warning("采集覆盖失败诊断归档失败 (%s/%s): %s", source_id, biz_date, exc)
    return diagnostic


def archive_docs(cfg: Any, source_id: str, biz_date: date, docs: list[Any]) -> int:
    """Document 对象归档 (cninfo/minutes/research 经 ingestor 通道无 raw dict,
    序列化契约字段 + extra 保证据链)."""
    if source_id not in ARCHIVE_SOURCES or not docs:
        return 0
    raws: list[dict[str, Any]] = []
    for doc in docs:
        raws.append(
            {
                "url": getattr(doc, "url", ""),
                "title": getattr(doc, "title", ""),
                "content": getattr(doc, "content", "")[:8000],
                "publish_date": (
                    _pd.isoformat()
                    if (_pd := getattr(doc, "publish_date", None)) is not None
                    else ""
                ),
                "symbols": list(getattr(doc, "symbols", []) or []),
                "author": getattr(doc, "author", ""),
                "extra": dict(getattr(doc, "extra", None) or {}),
            }
        )
    return archive_raws(cfg, source_id, biz_date, raws)


def cleanup_raw(cfg: Any, *, keep_days: int = _KEEP_DAYS) -> dict[str, Any]:
    """**已关停 (2026-10-06 用户裁决)**: 只扫描与统计, 一律不删; 返回结构化结果.

    用户裁决原文: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用,
    所有的模块必须遵守这个裁决。」``data/intel/raw/<源>/YYYYMMDD.jsonl`` 是**原始响应
    证据层** (不可再生源的回放/重算底座), 属该裁决的核心保护对象 ⇒ 本函数不再执行
    任何 unlink (旧实现按 ``keep_days`` 删过期文件, 删除点已整体移除, 静态守卫见
    tests/test_intel_history_no_delete_20261006.py)。

    ``keep_days`` 语义随之收窄为**观测窗口**: 仍按「文件名日期 < 今日-keep_days」判龄,
    但命中只计入 ``would_delete_n`` 并写一行 ``logger.info`` 留痕 (「若不关停会删什么」),
    不改变磁盘。返回:

    ``{"deleted_n": 0, "would_delete_n": <命中数>, "would_delete_bytes": <命中字节>,
    "scanned": <扫描数>, "disabled": True, "reason": <关停理由>, "keep_days": <窗口>}``

    留痕 (2026-10-06): 命中 >0 时写一行 ``logger.info`` (策略/判据/扫描与命中计数与
    字节/命中样本/耗时/关停标记), 形状由 ``retention_trace.sweep_summary`` 单源定义。

    作用域包含性 (2026-10-06, junction 穿透隐患修复): 声明作用域根 = ``data_dir/raw``
    (本函数的扫描面), 候选 ``raw/*/*.jsonl`` 逐个经
    :func:`my_trader_pkg.common.retention_scope.filter_in_scope` 校验 —— ``Path.resolve()``
    后仍在作用域根之下才进候选面 (计 ``scanned``/判龄/命中)。``raw/<junction>/X.jsonl``
    这类**文本在域内、真实落点在域外**的候选一律跳过并记一行 WARNING (不删不判不计数,
    也不静默); 域内候选的判据/计数/留痕文案**逐字不变**。
    """
    from my_trader_pkg.intel.retention_trace import HISTORY_DELETE_DISABLED_REASON

    result: dict[str, Any] = {
        "deleted_n": 0,
        "would_delete_n": 0,
        "would_delete_bytes": 0,
        "scanned": 0,
        "disabled": True,
        "reason": HISTORY_DELETE_DISABLED_REASON,
        "keep_days": keep_days,
    }
    base = cfg.data_dir / "raw"
    if not base.exists():
        return result
    import time

    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.retention_trace import sweep_summary

    started = time.monotonic()
    cutoff = now_cn().date() - timedelta(days=keep_days)
    scanned = 0
    matched = 0
    matched_bytes = 0
    samples: list[str] = []
    for f in filter_in_scope(
        base.glob("*/*.jsonl"),
        base,
        strategy="raw_archive.cleanup_raw",
        log=logger,
    ):
        scanned += 1
        try:
            fday = date.fromisoformat(f.stem[:8])
        except ValueError:
            logger.debug("raw 归档文件名非日期口径, 跳过: %s", f.name)
            continue
        if fday < cutoff:
            matched += 1
            try:
                size = f.stat().st_size
            except OSError:
                size = 0  # 取不到大小不阻断留痕 (降级为 0 字节)
            matched_bytes += size
            samples.append(str(f))
            # 2026-10-06 用户裁决: 此处**不得** unlink —— 命中只报告, 不落刀
    if matched:
        logger.info(
            "%s",
            sweep_summary(
                strategy="raw_archive.cleanup_raw",
                basis=(
                    f"文件名日期 < {cutoff.isoformat()} "
                    f"(keep_days={keep_days}; 面=data_dir/raw/*/*.jsonl)"
                ),
                scanned=scanned,
                matched=matched,
                matched_bytes=matched_bytes,
                deleted=0,
                deleted_bytes=0,
                samples=samples,
                elapsed_sec=time.monotonic() - started,
                disabled_reason=HISTORY_DELETE_DISABLED_REASON,
            ),
        )
    result["would_delete_n"] = matched
    result["would_delete_bytes"] = matched_bytes
    result["scanned"] = scanned
    return result


__all__ = [
    "ARCHIVE_SOURCES",
    "DEFAULT_READ_LIMIT",
    "MAX_READ_LIMIT",
    "RawArchiveDiagnostic",
    "RawArchiveError",
    "RawArchiveFile",
    "RawArchiveIndex",
    "RawArchivePage",
    "RawArchiveRecord",
    "archive_docs",
    "archive_raws",
    "build_raw_archive_index",
    "cleanup_raw",
    "raw_dir",
    "read_raw_archive",
]
