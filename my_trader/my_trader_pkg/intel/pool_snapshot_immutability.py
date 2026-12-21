"""池当日权威快照「C1 不可变 + 失败形态不占槽」防御 (20261003 审计 F-11).

适用面: horizon 三池 (``horizon_pools.run_and_persist``)、中级池
(``auction_rank.run_auction_rank``)、集合竞价初级/中级/高级池
(``call_auction_pool.run_call_auction_pipeline``, BC-08 起三级池统一) 的**当日权威文件**。
high_pool 家族的同族防御在 ``high_pool_conclusion`` (conclusion_valid 键判据,
本模块不改动它); 本模块是**其余池落盘点的唯一权威**, 槽选择状态机语义与
``high_pool_conclusion._next_snapshot_path`` 同源 (empty/invalid 接管、
valid/unreadable 归档), 「有效结论」判据按池 payload 形态参数化 —— 两侧
判据不同域 (high_pool 用显式 conclusion_valid 键, 池侧用 entries 形态),
不构成同语义双实现。

背景 (20261003 审计 B07 / D03-1 复现, 2026-09-28 实机事故同型): 上述落盘点
此前同日重跑**无条件覆写**权威当日文件 —— LLM 降级重跑把早间有效池
(admitted≥1) 直接抹成全 needs_review 空池, 且无侧车/无归档/无恢复面;
失败形态 (空池/上游缺席) 首跑还会**占住权威槽**, 阻断 LLM 恢复后的健康重跑
接管。契约依据: ``pool_contract.md`` §1 C1 (快照不可变: 任何批不得改写早于
自己的快照, 晚跑产出落新快照) 与 ``pool_write_retract_guard.md`` §0
(数据源失败 ≠ 空结论)。

st / bc 收盘扫描日文件固定规范路径, 同日重跑替换前先把旧版原样归档 (RD-11(b)):
写库前 ``begin_close_scan_publication`` 暂存, 写库后 ``CloseScanPublication.replace``
认领归档槽再替换; 按 scan_id 找回见 ``find_close_scan_version``。

C2 读取只经 pool_universe_provider 的强类型结果，按元数据时点选择 canonical
与归档版本；文件名定位和发布版本身份分开，禁止mtime推断最新或旧schema回退。

"""

from __future__ import annotations

import functools
import json
import logging
import datetime as _dt
import os
import re
import uuid
from collections.abc import Iterator
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Callable, ParamSpec

from my_trader_pkg.intel.pool_read_contract import close_scan_generated_at

logger = logging.getLogger("intel.pool_snapshot_immutability")

#: 归档槽标记 (与 ``high_pool_conclusion._SNAPSHOT_ARCHIVE_MARK`` 同形):
#: 后缀不含日期数字 ⇒ retention 按首段日期正常滚动清理 (不会落进
#: 「区间命名不清理」分支)。
_ARCHIVE_MARK = "__r"

#: 并发抢槽重试上限 (每次失败都意味着有别的写者成功落了一个槽)。
_CLAIM_ATTEMPTS = 16

#: 槽状态: 权威文件空缺 / 失败形态或损坏占用 (可被有效结论接管) /
#: 有效结论占用 (不可动) / 瞬态不可读 (无法证明非有效结论, 不可动)。
_SLOT_EMPTY = "empty"
_SLOT_INVALID = "invalid"
_SLOT_VALID = "valid"
_SLOT_UNREADABLE = "unreadable"


def snapshot_conclusion_valid(payload: Any) -> bool:
    """池快照 payload 是否为「有效结论」(⇒ 可占/可保当日权威槽).

    完整结构先验后，显式严格bool的conclusion_valid优先，True空池也保护权威槽。
    未声明结论的原生产形态沿F-11「admitted>0 或非 needs_review 全量形态」判定：

    - ``entries`` 非 list / 空 / 结构不可判 ⇒ **无效** —— 空池文件是上游缺席
      (no_high_pool / empty_primary / empty_mid)、无候选或管线终止的**失败
      形态**占槽, 会阻断后续健康重跑接管 (D03-1: 权威槽被空池占用);
    - 条目带 ``final`` dict 的池 (horizon / call_auction_high): 全部条目
      ``needs_review`` 且无 ``admitted`` ⇒ **无效** —— LLM 全降级是故障读数
      不是结论 (2026-09-28 实机事故同型: 早间有效三池被降级重跑抹成全待
      复核); 反之存在任一 ``admitted`` 或 ``needs_review=False`` 条目 ⇒ 有效
      (纪律闸拒掉全部候选 / LLM 判全不 fit 也是结论, 空结论 ≠ 无结论);
    - 扁平条目池 (mid_pool / call_auction primary/mid): 条目非空即有效。

    fail-safe 方向: 形态不可判 ⇒ 无效。对**本轮** payload 这意味着落归档
    (诚实留痕不冒充结论); 对**槽内既有文件**的接管判定, 瞬态不可读
    (OSError) 单独走 ``_slot_state`` 的 unreadable 分支 —— 无法证明非有效
    结论时绝不覆写 (C1)。
    """
    if not isinstance(payload, dict):
        return False
    entries = payload.get("entries")
    if not isinstance(entries, list):
        return False
    # 必须先验全体结构，不能遇首条 admitted 就放过后续坏条目。
    for entry in entries:
        if not isinstance(entry, dict):
            return False
        if "final" in entry:
            final = entry["final"]
            if not isinstance(final, dict):
                return False
            if any(type(final.get(key)) is not bool for key in ("admitted", "needs_review")):
                return False
    # 新发布已显式声明结论；合法空也是结论，失败形态不能因旧条目非空变健康。
    if "conclusion_valid" in payload:
        return payload["conclusion_valid"] is True
    return any(
        "final" not in entry or entry["final"]["admitted"] or not entry["final"]["needs_review"]
        for entry in entries
    )


def _slot_state(canonical: Path, is_valid: Callable[[Any], bool]) -> str:
    """权威槽状态判定 (语义与 ``high_pool_conclusion._canonical_slot_state`` 同源)."""
    try:
        canonical.stat()
    except FileNotFoundError:
        return _SLOT_EMPTY
    except OSError:
        logger.warning(
            "权威池快照槽不可检查 (stat OSError) —— 无法证明非有效结论, 本轮不接管"
            " (有效结论落归档槽, 权威槽零覆写风险): %s",
            canonical,
            exc_info=True,
        )
        return _SLOT_UNREADABLE
    try:
        payload = json.loads(canonical.read_text(encoding="utf-8"))
    except ValueError:
        logger.warning(
            "权威池快照内容损坏 (JSON 解析失败), 视为无效占用 (待有效结论接管): %s",
            canonical,
            exc_info=True,
        )
        return _SLOT_INVALID
    except OSError:
        logger.warning(
            "权威池快照瞬态不可读 (OSError) —— 无法证明非有效结论, 本轮不接管"
            " (有效结论落归档槽, 权威槽零覆写风险): %s",
            canonical,
            exc_info=True,
        )
        return _SLOT_UNREADABLE
    return _SLOT_VALID if is_valid(payload) else _SLOT_INVALID


def next_snapshot_path(
    canonical: Path, *, conclusion_valid: bool, is_valid: Callable[[Any], bool] | None = None
) -> Path:
    """本轮池快照落盘路径 (权威槽或 ``__rNNN`` 归档槽, glob 递增占位).

    规则 (pool_contract §1 C1; 20261003 审计 F-11):

    - 本轮是**失败形态** (``conclusion_valid=False``) ⇒ **永不占权威槽**,
      即使权威不存在也落归档 —— 空池不占槽, 后续健康重跑可直接写权威
      (自愈路径, D03-1「失败形态首跑占槽阻断恢复」的对症);
    - 本轮是**有效结论**且权威槽空缺/被失败形态或损坏内容占用 ⇒ 接管权威
      (把非法占用换成当日第一份真结论, 是修复路径而非改写旧快照);
    - 其余 (权威已是有效结论 / 瞬态不可读) ⇒ 一律落归档槽
      ``<stem>__r<NNN>.json`` (NNN 取「已有归档数 + 1」并跳过残留占用)。
    """
    validator = is_valid or snapshot_conclusion_valid
    if conclusion_valid:
        state = _slot_state(canonical, validator)
        if state in (_SLOT_EMPTY, _SLOT_INVALID):
            if state == _SLOT_INVALID:
                logger.warning(
                    "权威池快照槽被失败形态/损坏内容占用 → 本轮有效结论接管同一路径"
                    " (C1 补跑修复; 非改写旧快照): %s",
                    canonical,
                )
            return canonical
    stem = canonical.stem
    seq = len(list(canonical.parent.glob(f"{stem}{_ARCHIVE_MARK}*.json"))) + 1
    while True:
        path = canonical.with_name(f"{stem}{_ARCHIVE_MARK}{seq:03d}.json")
        if not path.exists():
            return path
        seq += 1


__all__ = [
    "CloseScanArchiveError",
    "CloseScanPublication",
    "begin_close_scan_publication",
    "close_scan_archive_dir",
    "close_scan_archive_guard",
    "find_close_scan_version",
    "next_snapshot_path",
    "replace_close_scan_artifact",
    "snapshot_conclusion_valid",
    "write_pool_snapshot",
]


def _envelope_valid(document: Any) -> bool:
    """版本信封池的有效结论判据 (显式 ``conclusion_valid=True``)。"""
    return isinstance(document, dict) and document.get("conclusion_valid") is True


def prepare_published_snapshot(
    canonical: Path,
    payload: dict[str, Any],
    *,
    source: str,
    as_of: _dt.datetime,
    conclusion_valid: bool,
) -> tuple[Path, dict[str, Any]]:
    """native 池复用本权威选槽，再绑定版本信封；真实空结论也保护权威槽。"""
    from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope

    path = next_snapshot_path(
        canonical, conclusion_valid=conclusion_valid, is_valid=_envelope_valid
    )
    return path, attach_pool_envelope(
        payload,
        source=source,
        snapshot_id=path.stem,
        as_of=as_of,
        conclusion_valid=conclusion_valid,
    )


def publish_pool_snapshot(
    canonical: Path,
    payload: dict[str, Any],
    *,
    source: str,
    as_of: _dt.datetime,
    conclusion_valid: bool,
) -> tuple[Path, dict[str, Any]]:
    """版本选槽、绑定身份和原子发布在既有快照权威内完成。

    RD-11 (2026-11-24 审计): 选槽 (``next_snapshot_path``) 与写入之间不是原子的, 两个
    并发写者会选中同一空槽, 后写者 replace 静默顶掉先写者的快照 (违 C1)。现以
    ``overwrite=False`` 硬链接原子抢槽: 空槽被他人抢先 → 重新选槽 (落归档);
    仅「权威槽被失败形态/损坏内容占用」的既有接管路径仍按原语义覆盖。
    """
    return _claim_slot(
        canonical,
        lambda: prepare_published_snapshot(
            canonical,
            payload,
            source=source,
            as_of=as_of,
            conclusion_valid=conclusion_valid,
        ),
        _envelope_valid,
    )


def write_pool_snapshot(canonical: Path, payload: dict[str, Any]) -> Path:
    """无版本信封的池当日权威文件落盘 (集合竞价初级/中级/高级池)。

    BC-08 (2026-11-24 审计): 初级/中级池此前同日重跑无条件覆写当日文件, 与高级池
    C1 不可变槽口径分裂。三级池统一经本函数: 选槽沿用 ``next_snapshot_path``
    (失败形态不占槽、有效结论不可动), 写入与 ``publish_pool_snapshot`` 共用
    ``overwrite=False`` 原子抢槽。修复前的无槽位历史文件即权威槽本身, 按
    ``snapshot_conclusion_valid`` 判定, 无需迁移。
    """
    valid = snapshot_conclusion_valid(payload)
    path, _ = _claim_slot(
        canonical,
        lambda: (next_snapshot_path(canonical, conclusion_valid=valid), payload),
        snapshot_conclusion_valid,
    )
    if path != canonical:
        logger.warning("池当日权威文件保持不可变 (C1), 本轮落归档槽: %s", path.name)
    return path


def _claim_slot(
    canonical: Path,
    prepare: Callable[[], tuple[Path, dict[str, Any]]],
    is_valid: Callable[[Any], bool],
) -> tuple[Path, dict[str, Any]]:
    """同日选槽与无效槽接管互斥，空槽仍用不可覆盖的原子抢占。"""
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.audit import exclusive_file_lock

    canonical.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(canonical.with_suffix(".lock")):
        for _ in range(_CLAIM_ATTEMPTS):
            path, published = prepare()
            # 只有「权威槽被失败形态/损坏内容占用」的接管路径会选中已存在文件; 写前复核
            # 仍是无效占用才覆盖, 已被并发写者换成有效结论 → 重新选槽。
            takeover = path.exists()
            if takeover and _slot_state(path, is_valid) != _SLOT_INVALID:
                continue
            try:
                atomic_write_json(path, published, overwrite=takeover)
            except FileExistsError:
                logger.warning("池快照槽被并发写者抢先占用, 重新选槽: %s", path)
                continue
            return path, published
    raise RuntimeError(f"池快照连续 {_CLAIM_ATTEMPTS} 次抢槽失败: {canonical}")


# ---- RD-11(b) 收盘扫描日文件「先归档、再替换」(用户 2026-11-24 采纳, 读侧不变) ----

#: st / bc 收盘扫描日文件 (``st_primary_YYYYMMDD.json`` / ``bc_primary_YYYYMMDD.json``)
#: 被同日重跑替换前, 旧版字节原样归档到泳道目录下的本子目录, 槽名沿用本模块
#: ``<stem>__rNNN.json`` 归档槽。放子目录而非与规范文件同目录: 泳道目录的非递归
#: glob (``monthly_review`` 的 ``{lane}_primary_*.json`` 观测日计数) 与按日固定路径
#: 的读取 (``read_close_scan_artifact`` 及各页面 / paper / 派发证据) 都触达不到归档,
#: 归档不会被当作规范文件或「已发布」产物。
CLOSE_SCAN_ARCHIVE_DIR = "close_scan_versions"

#: 幂等判据剔除的运行期字段 (路径元组): 同输入连跑两次只有这些字段变化 (探针实测
#: st / bc 两条写路径); 其余全部字段 (含 env / upstream / degrade_reasons / meta)
#: 都是消费者可见的发布内容, 任一变化即视为不同版本须归档 —— 未知字段一律按「不同」
#: 处理 (fail-safe 方向只会多归档, 不会漏归档)。
_CLOSE_SCAN_RUNTIME_FIELDS = (
    ("scan_id",),
    ("generated_at",),
    ("meta", "generated_at"),
    ("env", "payload", "scan_id"),
)

_CLOSE_SCAN_ORDER = re.compile(r"__r(\d+)\.json$")

_P = ParamSpec("_P")

#: 当前批入口 (``close_scan_archive_guard``) 内已 begin 的发布; 批入口 finally 逐个
#: ``discard``, begin 之后、replace 之前任何异常 (库事务回滚、行情/评分抛错) 都不留暂存件。
_OPEN_PUBLICATIONS: ContextVar[list[CloseScanPublication] | None] = ContextVar(
    "close_scan_open_publications", default=None
)


class CloseScanArchiveError(RuntimeError):
    """旧版归档失败。

    ``stage="begin"``: 暂存失败, 本轮未写入扫描数据;
    ``stage="publish"``: 写库后认领归档槽失败, 规范日文件保持旧版。
    """

    def __init__(
        self,
        message: str,
        *,
        canonical: Path,
        stage: str,
        recovery_path: Path | None = None,
    ) -> None:
        super().__init__(message)
        self.canonical = canonical
        self.stage = stage
        #: 库已提交新版的持久暂存路径 (ST-07): 重启/下一轮入口据此重入恢复。
        self.recovery_path = recovery_path


def close_scan_archive_dir(canonical: Path) -> Path:
    """收盘扫描日文件的旧版归档目录 (与规范文件同泳道目录下的子目录)。"""
    return canonical.parent / CLOSE_SCAN_ARCHIVE_DIR


def _close_scan_fingerprint(document: Any) -> str | None:
    """去掉运行期字段后的规范化 JSON; 不可序列化或形态非法 ⇒ None (按不同版本处理)。"""
    if not isinstance(document, dict):
        return None
    scan_id = document.get("scan_id")
    if not isinstance(scan_id, str) or not scan_id.strip():
        return None
    close_scan_generated_at(document.get("generated_at"))
    doc = json.loads(json.dumps(document, ensure_ascii=False, allow_nan=False))
    for path in _CLOSE_SCAN_RUNTIME_FIELDS:
        node = doc
        for key in path[:-1]:
            node = node.get(key) if isinstance(node, dict) else None
        if isinstance(node, dict):
            node.pop(path[-1], None)
    return json.dumps(doc, ensure_ascii=False, sort_keys=True, allow_nan=False)


def _same_close_scan(previous: bytes, document: dict[str, Any]) -> bool:
    """旧版字节与新版是否同一发布内容 (幂等重跑); 新版缺业务摘要一律按不同处理。"""
    if not document.get("payload_hash"):
        return False
    try:
        old = _close_scan_fingerprint(json.loads(previous))
        new = _close_scan_fingerprint(document)
    except (TypeError, ValueError, OverflowError):
        logger.warning("收盘扫描新旧版本无法规范化比较, 按不同版本归档", exc_info=True)
        old = new = None
    return old is not None and old == new


class CloseScanPublication:
    """收盘扫描日文件的两段式发布 (先归档、再替换)。

    ``begin_close_scan_publication`` 在写入本轮扫描数据前读旧版字节, 并原样暂存进
    归档目录 (``overwrite=False`` 独占新建); 失败即抛 ``stage="begin"``。
    ``replace`` 在写库之后执行: 结论未变 (幂等重跑) 丢弃暂存件, 否则以硬链接把暂存件
    认领进 ``__rNNN`` 归档槽 (不可覆盖), 再原子替换规范文件。暂存件名以 ``.`` 开头,
    不匹配归档槽 glob; 未走到 replace 的暂存件由批入口 / 一次性发布的 finally 经
    ``discard`` 丢弃。规范文件已被协议外改写且认领失败时, 保留唯一副本以供恢复。
    """

    def __init__(self, canonical: Path, previous: bytes | None, staged: Path | None) -> None:
        self.canonical = canonical
        self.previous = previous
        self.staged = staged

    def _fail(self, message: str) -> CloseScanArchiveError:
        return CloseScanArchiveError(message, canonical=self.canonical, stage="publish")

    def _drop_staged(self, staged: Path) -> None:
        try:
            staged.unlink(missing_ok=True)
        except OSError:
            logger.warning("收盘扫描暂存件清理失败 (无害孤儿): %s", staged, exc_info=True)

    def discard(self) -> None:
        """丢弃尚未认领的暂存件 (幂等; 已认领或已丢弃时为空操作)。"""
        staged, self.staged = self.staged, None
        if staged is not None:
            self._drop_staged(staged)

    def _preserve_staged(self) -> Path | None:
        """保全可能是旧版唯一副本的暂存件, 返回无法认领时的恢复路径。"""
        staged, self.staged = self.staged, None
        if staged is None:
            return None
        try:
            slot = self._claim(staged)
        except CloseScanArchiveError:
            logger.warning("收盘扫描旧版副本认领失败, 保留待恢复: %s", staged, exc_info=True)
            return staged
        logger.warning("收盘扫描规范文件已变化或不可读, 旧版副本已归档: %s", slot)
        return None

    def _canonical_changed(self, reason: str) -> CloseScanArchiveError:
        recovery_path = self._preserve_staged()
        if recovery_path is not None:
            reason += f"，旧版副本保留在 {recovery_path}"
        return self._fail(reason)

    def _claim(self, staged: Path) -> Path:
        target = close_scan_archive_dir(self.canonical) / self.canonical.name
        for _ in range(_CLAIM_ATTEMPTS):
            try:
                slot = next_snapshot_path(target, conclusion_valid=False)
            except OSError as exc:
                raise self._fail(f"收盘扫描旧版归档槽选择失败, 拒绝替换: {target}") from exc
            try:
                os.link(staged, slot)  # 与 atomic_write_json(overwrite=False) 同一独占建名原语
            except FileExistsError:
                logger.warning("收盘扫描归档槽被并发写者抢先占用, 重新选槽: %s", slot)
                continue
            except OSError as exc:
                raise self._fail(f"收盘扫描旧版归档槽认领失败, 拒绝替换: {slot}") from exc
            self._drop_staged(staged)
            return slot
        raise self._fail(f"收盘扫描归档连续 {_CLAIM_ATTEMPTS} 次抢槽失败: {self.canonical}")

    def replace(
        self,
        path: Path,
        document: dict[str, Any],
        *,
        write: Callable[[Path, Any], None] | None = None,
    ) -> Path | None:
        """认领归档槽 (或丢弃幂等暂存) 后原子替换规范文件; 返回归档槽路径或 None。

        调用形同 ``atomic_write_json(path, document)``, ``path`` 必须是 begin 时的
        规范文件。``write`` 缺省为 ``atomic_write_json``; 宿主可传自身模块内的同一
        原语, 保留既有写入口 (替换语义不变)。
        """
        from my_trader_pkg.common.atomic_io import atomic_write_json

        if Path(path) != self.canonical:
            raise ValueError(f"发布路径与暂存时的规范文件不一致: {path} != {self.canonical}")
        current: bytes | None
        try:
            current = self.canonical.read_bytes()
        except FileNotFoundError:
            logger.debug("收盘扫描规范文件仍未发布: %s", self.canonical)
            current = None
        except OSError as exc:
            raise self._canonical_changed(
                f"收盘扫描规范文件发布前不可读, 拒绝替换: {self.canonical}"
            ) from exc
        if current != self.previous:
            raise self._canonical_changed(
                f"收盘扫描规范文件在发布期间被改写, 拒绝替换: {self.canonical}"
            )
        archived: Path | None = None
        if self.staged is not None and self.previous is not None:
            if _same_close_scan(self.previous, document):
                self.discard()
            else:
                archived = self._claim(self.staged)
                self.staged = None
                logger.info("收盘扫描同日替换前已归档旧版: %s → %s", self.canonical, archived)
        try:
            (write or atomic_write_json)(self.canonical, document)
        except OSError as exc:
            # 库已提交、日文件未替换 (ST-07): 必须以显式失败结果返回, 交由调用方持久暂存
            # 新版并保留可重入恢复证据; 裸 OSError 会让批入口无收据退出。
            raise self._fail(
                f"收盘扫描规范文件写入失败, 库已提交但日文件未替换: {self.canonical}"
            ) from exc
        return archived


def begin_close_scan_publication(canonical: Path) -> CloseScanPublication:
    """写库前的归档暂存: 旧版存在即原样暂存; 不可读或暂存失败抛 ``stage="begin"``。"""
    from my_trader_pkg.common.atomic_io import atomic_write_file

    def _fail(message: str) -> CloseScanArchiveError:
        return CloseScanArchiveError(message, canonical=canonical, stage="begin")

    previous: bytes | None
    try:
        previous = canonical.read_bytes()
    except FileNotFoundError:
        logger.debug("收盘扫描规范文件尚未发布, 无旧版可归档: %s", canonical)
        previous = None
    except OSError as exc:
        raise _fail(f"收盘扫描旧版不可读, 无法归档, 拒绝替换: {canonical}") from exc
    if previous is None:
        return CloseScanPublication(canonical, None, None)
    original: bytes = previous

    def _copy(tmp: Path) -> None:
        tmp.write_bytes(original)

    staged = close_scan_archive_dir(canonical) / f".{canonical.stem}.staged-{uuid.uuid4().hex}"
    try:
        atomic_write_file(staged, _copy, durable=True, overwrite=False)
    except OSError as exc:
        raise _fail(f"收盘扫描旧版暂存失败, 拒绝替换: {canonical} → {staged}") from exc
    publication = CloseScanPublication(canonical, previous, staged)
    pending = _OPEN_PUBLICATIONS.get()
    if pending is not None:
        pending.append(publication)  # 批入口 finally 兜底丢弃未认领的暂存件
    return publication


def replace_close_scan_artifact(
    canonical: Path,
    document: dict[str, Any],
    *,
    write: Callable[[Path, Any], None] | None = None,
) -> Path | None:
    """一次性「暂存 → 认领 → 替换」(无写库动作夹在中间的调用方用)。"""
    publication = begin_close_scan_publication(canonical)
    try:
        return publication.replace(canonical, document, write=write)
    finally:
        publication.discard()


def close_scan_archive_guard(
    func: Callable[_P, dict[str, Any]],
) -> Callable[_P, dict[str, Any]]:
    """批入口装饰器: 归档失败转成显式失败结果 (stats.reason 可被心跳/告警消费);
    批内未认领的暂存件在 finally 清理, 需保全的旧版副本已从清理清单移交。"""

    @functools.wraps(func)
    def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> dict[str, Any]:
        pending: list[CloseScanPublication] = []
        token = _OPEN_PUBLICATIONS.set(pending)
        try:
            return func(*args, **kwargs)
        except CloseScanArchiveError as exc:
            logger.error("收盘扫描旧版归档失败 (RD-11(b), %s): %s", exc.stage, exc, exc_info=True)
            effect = (
                "本轮未写入扫描数据"
                if exc.stage == "begin"
                else "库已写入本轮结论时，读侧按同次扫描闸拒读失配文件"
            )
            return {
                "ok": False,
                "degraded": True,
                "message": (
                    f"收盘扫描旧版归档失败, 未替换日文件 ({effect}): {exc}"
                    + (
                        f"；待发布新版已持久暂存 {exc.recovery_path}（重启后按库内 scan_id 重入恢复）"
                        if exc.recovery_path is not None
                        else ""
                    )
                ),
                "stats": {
                    "reason": "close_scan_archive_failed",
                    "close_scan_archive_stage": exc.stage,
                    "close_scan_archive_error": str(exc),
                    **(
                        {"close_scan_recovery_path": str(exc.recovery_path)}
                        if exc.recovery_path is not None
                        else {}
                    ),
                    "path": str(exc.canonical),
                },
            }
        finally:
            _OPEN_PUBLICATIONS.reset(token)
            for publication in pending:
                publication.discard()

    return wrapper


def _close_scan_version_paths(canonical: Path) -> Iterator[Path]:
    # 先读规范文件再枚举归档，才能看到并发替换规范文件时新认领的归档槽。
    yield canonical
    pattern = f"{canonical.stem}{_ARCHIVE_MARK}*.json"
    archives = [
        (int(match.group(1)), path)
        for path in close_scan_archive_dir(canonical).glob(pattern)
        if (match := _CLOSE_SCAN_ORDER.search(path.name))
    ]
    for _, path in sorted(archives):
        yield path


def find_close_scan_version(canonical: Path, scan_id: str) -> Path | None:
    """按 ``scan_id`` 找回收盘扫描日文件的某一发布版本 (只读)。

    先看规范文件, 再按归档序号升序看归档槽; 不可读或损坏的版本跳过并留痕。
    返回的路径可直接交 ``read_close_scan_artifact`` 配合当时的环境身份复核。
    """
    if not scan_id:
        return None
    for path in _close_scan_version_paths(canonical):
        try:
            payload = json.loads(path.read_bytes())
        except FileNotFoundError:
            logger.debug("收盘扫描版本不存在, 跳过: %s", path)
            continue
        except (OSError, ValueError):
            logger.warning("收盘扫描版本不可读, 跳过: %s", path, exc_info=True)
            continue
        if isinstance(payload, dict) and payload.get("scan_id") == scan_id:
            return path
    return None
