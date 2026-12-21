"""股票池 UI 部署生命周期 —— 预览 / 写入 / 复核 / D1 消费 / 撤销 / 归档.

自 ``pools_ui.py`` 第一刀拆出（P2-17 大文件拆分试点, 2026-10-23）; 唯一消费入口仍是
``my_trader_pkg.intel.pools_ui`` 薄壳的 re-export, 外部禁止直连本模块.

缝约定: 测试面大量经 ``pools_ui.<name>`` 做 monkeypatch（``now_cn`` / ``load_members``
/ ``next_cn_trading_day`` / ``_read_json`` 等）。凡属缝符号, 本模块内调用点一律写成
函数级 ``from my_trader_pkg.intel.pools_ui import <缝>`` —— 调用时取壳属性现值,
补丁可见; 禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from contextlib import contextmanager
from datetime import date, datetime, time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterator

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.pools_ui_registry import (
    DEPLOYABLE,
    HashConflict,
    PoolUiError,
    content_hash,
    get_spec,
    normalize_code,
)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market import trading_session as _ts

if TYPE_CHECKING:
    from my_trader_pkg.intel.pool_read_contract import PoolReadResult

logger = logging.getLogger("intel.pools_ui")

_D1_FIRE = time(9, 25)
_SNAPSHOT_ID_RE = re.compile(r"[a-zA-Z0-9_]+")


def deploy_requires_review() -> bool:
    """四眼开关: ``MT_POOL_DEPLOY_REQUIRE_REVIEW=1`` 时先落 pending."""
    from my_trader_pkg.env_utils import env_bool

    return env_bool("MT_POOL_DEPLOY_REQUIRE_REVIEW", False)


def _deployed_path(cfg: IntelConfig, d: date) -> Path:
    return cfg.deployed_dir / f"deployed_pool_{d.strftime('%Y%m%d')}.json"


def _ensure_deployable_source(source_pool_id: str, source: dict[str, Any]) -> None:
    """预览与写入共用同一可用性判据：降级/缺失的高级池不可部署。"""
    if source_pool_id == "mc.advanced" and (
        source["meta"].get("degraded") or not source["meta"].get("exists")
    ):
        raise PoolUiError(f"高级池不可部署: {source['meta'].get('note') or 'degraded'}")


def preview_deploy(
    source_pool_id: str,
    d: date,
    *,
    codes: list[str] | None,
    mode: str,
    cfg: IntelConfig | None = None,
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import load_members

    if source_pool_id not in DEPLOYABLE:
        raise PoolUiError(f"不可部署源: {source_pool_id}")
    if mode not in {"replace", "union"}:
        raise PoolUiError("mode 必须是 replace / union")
    cfg = cfg or IntelConfig.from_env()
    source = load_members(source_pool_id, d, cfg=cfg)
    _ensure_deployable_source(source_pool_id, source)
    if codes is None:
        bare = [str(r["code"]) for r in source["members"] if is_deploy_default_member(r)]
    else:
        bare = []
        seen: set[str] = set()
        for raw in codes:
            code, _inst, _ = normalize_code(raw)
            if code and code not in seen:
                seen.add(code)
                bare.append(code)
    high = load_members("chain.high", d, cfg=cfg)
    high_codes = {
        str(r["code"]) for r in high["members"] if r.get("code") and r.get("admitted") is not False
    }
    deployed = load_members("chain.deployed", d, cfg=cfg)
    current = {str(r["code"]) for r in deployed["members"] if r.get("code")}
    incoming = set(bare)
    next_codes = current | incoming if mode == "union" else incoming
    return {
        "date": d.strftime("%Y%m%d"),
        "source_pool_id": source_pool_id,
        "mode": mode,
        "codes": bare,
        "require_review": deploy_requires_review(),
        "d1_likely_done": today_d1_likely_done(),
        "vs_high": {
            "added": sorted(incoming - high_codes),
            "already": sorted(incoming & high_codes),
            "will_remove": [],
        },
        "vs_deployed": {
            "added": sorted(next_codes - current),
            "already": sorted(incoming & current),
            "will_remove": sorted(current - next_codes),
        },
        "source_node": source["node"],
        "deployed_node": deployed["node"],
    }


def today_d1_likely_done(now: datetime | None = None) -> bool:
    from my_trader_pkg.intel.pools_ui import now_cn

    wall = now or now_cn()
    return (
        wall.timetz().replace(tzinfo=None) >= _D1_FIRE if wall.tzinfo else wall.time() >= _D1_FIRE
    )


def next_cn_trading_day(start: date) -> date:
    """下一 A 股交易日（债-09 收敛: 委托 trading_session.next_trading_day 单源, 保留 PoolUiError 契约）.

    经模块属性 ``_ts.*`` 访问（非 from-import），保证测试 monkeypatch 可见。
    """
    nxt = _ts.next_trading_day(start)
    from my_trader_pkg.common.tz_utils import CN_TZ

    try:
        ok = _ts.is_trading_day(datetime(nxt.year, nxt.month, nxt.day, 12, 0, tzinfo=CN_TZ))
    except Exception:
        ok = True  # 日历挂与 helper 降级同向: 接受工作日近似
    if not ok:
        raise PoolUiError("无法解析下一交易日")
    return nxt


def is_deploy_default_member(row: dict[str, Any]) -> bool:
    """SPEC §8.4: 默认部署范围 = admitted 且非否决."""
    if row.get("admitted") is False:
        return False
    veto = row.get("veto")
    if veto is True:
        return False
    if (
        isinstance(veto, str)
        and veto.strip()
        and veto.strip().lower()
        not in {
            "false",
            "0",
            "no",
        }
    ):
        return False
    return bool(row.get("code"))


@contextmanager
def _exclusive_lock(lock_path: Path) -> Iterator[None]:
    """跨进程排他锁, 串行化 deployed 读改写 (revoke / mark / write).

    实现已收敛到共享库 common/audit.exclusive_file_lock (AR-03 / CI SPEC
    R11, 2026-08-27) —— 包域禁止第二份 msvcrt/fcntl 拷贝。
    """
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    from my_trader_pkg.common.audit import exclusive_file_lock

    with exclusive_file_lock(lock_path):
        yield


@contextmanager
def _deployed_lock(cfg: IntelConfig, d: date) -> Iterator[None]:
    with _exclusive_lock(cfg.deployed_dir / f"deployed_pool_{d.strftime('%Y%m%d')}.lock"):
        yield


@contextmanager
def _source_publication_lock(
    source_pool_id: str, day: date, source: dict[str, Any]
) -> Iterator[None]:
    if source_pool_id == "mc.advanced":
        from my_trader_pkg.common.audit import exclusive_file_lock
        from my_trader_pkg.intel.pools_ui_mc import _mc_attempt

        attempt = _mc_attempt(day)
        with exclusive_file_lock(attempt.lock):
            current, reason, digest = attempt.read_advanced_for_web_document()
            meta = source["meta"]
            if current is None or current != meta["payload"] or digest != meta["raw_sha256"]:
                raise PoolUiError(f"高级池不可部署: {reason or 'upstream_attempt_superseded'}")
            yield
    else:
        yield


def write_deployed(
    *,
    source_pool_id: str,
    d: date,
    codes: list[str],
    mode: str,
    operator: str,
    expected_hash: str | None,
    note: str,
    tradability_overrides: list[str],
    live_gate: str,
    source_content_hash: str,
    cfg: IntelConfig | None = None,
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import (
        _read_json,
        load_members,
        next_cn_trading_day,
        now_cn,
    )

    if source_pool_id not in DEPLOYABLE:
        raise PoolUiError(f"不可部署源: {source_pool_id}")
    if mode not in {"replace", "union"}:
        raise PoolUiError("mode 必须是 replace / union")
    today = business_day(now=now_cn())
    nxt = next_cn_trading_day(today)
    # R3-28 修复 (2026-09-13, 三轮审计 S3): 原判据为上下界区间 `d < today` /
    # `d > nxt` —— 区间内的**非交易日**恒放行 (例: today=2026-09-11 周五、
    # nxt=09-14 周一 → d=09-12 周六被接受), 与错误文案自述「只能部署今日或
    # 下一交易日」不符; 该产物按业务日精确寻址, 非交易日文件永不被消费,
    # 且 d 过后 revoke 受 `d < today` 拒绝 → 事后不可撤销。改为**精确枚举**
    # + 交易日校验 (nxt 由 next_cn_trading_day 构造必为交易日, 故只需再校验
    # today 当日是否交易日)。
    if d != today and d != nxt:
        raise PoolUiError("只能部署今日或下一交易日")
    from my_trader_pkg.common.tz_utils import CN_TZ

    try:
        d_is_trading = _ts.is_trading_day(datetime(d.year, d.month, d.day, 12, 0, tzinfo=CN_TZ))
    except Exception:  # 日历不可用 → 与 next_cn_trading_day 同向降级, 不新造硬失败
        d_is_trading = True
    if not d_is_trading:
        raise PoolUiError(f"{d} 非交易日, 不可作为部署生效日")
    bare_codes: list[str] = []
    seen: set[str] = set()
    for raw in codes:
        code, _inst, _unresolved = normalize_code(raw)
        if not code or code in seen:
            continue
        seen.add(code)
        bare_codes.append(code)
    if not bare_codes:
        raise PoolUiError("空名单不可部署")
    cfg = cfg or IntelConfig.from_env()
    if len(bare_codes) > int(cfg.pool_hard_cap):
        raise PoolUiError(f"超过硬上限 {cfg.pool_hard_cap}")
    # 口径 (2026-08-28 审计裁决): 资格校验/溯源哈希统一为部署时刻 (today) 的
    # 源池快照 —— 跨日部署 (d=下一交易日) 时 d 日池文件尚未生成 (D1 隔夜链
    # 次日才产), 按 d 校验会 fail-closed 拒绝前端 nextDay 主路径; codes 必来自
    # 用户所见 today 视图, 校验它才与名单来源一致。d 仅决定生效日与落盘路径。
    source = load_members(source_pool_id, today, cfg=cfg)
    _ensure_deployable_source(source_pool_id, source)
    source_rows = source["members"]
    source_codes = {normalize_code(r.get("code"))[0] for r in source_rows if r.get("code")}
    source_codes.discard("")
    # 空源/缺失不得跳过名单校验：否则任意码可写入 deployed，D1 吃进脏票。
    if not source_codes:
        raise PoolUiError("源池为空, 不可部署任意代码")
    extra = [c for c in bare_codes if c not in source_codes]
    if extra:
        raise PoolUiError(f"代码不属于源池: {','.join(extra[:8])}")
    # 来源摘要以服务端当刻重读的节点为准：客户端值只作核对，写入不落客户端自述。
    server_source_hash = str(source["node"].get("content_hash") or "")
    if not server_source_hash:
        raise PoolUiError("源池来源摘要缺失, 不可部署")
    if source_content_hash and source_content_hash != server_source_hash:
        logger.warning(
            "部署来源摘要与客户端不一致，按服务端为准: pool=%s client=%s server=%s",
            source_pool_id,
            source_content_hash,
            server_source_hash,
        )
    source_content_hash = server_source_hash
    # 落盘只记作者产出的字母评级：展示层按分位补出的 draft 档位（grade_basis 有值）
    # 不进部署产物，避免派生档位与事件分级在 D1/paper 里混同（2026-12-08 三列完整性）。
    from my_trader_pkg.intel.pools_ui_presentation import is_authoritative_grade

    grades = {
        normalize_code(r.get("code"))[0]: str(r.get("grade") or "")
        for r in source_rows
        if r.get("code") and r.get("grade") and is_authoritative_grade(r)
    }
    if source_pool_id == "paper.universe" and not tradability_overrides:
        high = load_members("chain.high", today, cfg=cfg)
        high_codes = sorted(
            r["code"] for r in high["members"] if r.get("code") and r.get("admitted") is True
        )
        if sorted(bare_codes) == high_codes:
            raise PoolUiError("与高级池无差异，无需部署")
    cfg.ensure_dirs()
    path = _deployed_path(cfg, d)
    with _deployed_lock(cfg, d), _source_publication_lock(source_pool_id, today, source):
        current, err = _read_json(path)
        if err:
            raise PoolUiError(f"已有部署文件损坏: {err}", status=409)
        if current is not None:
            current_hash = str(current.get("content_hash") or "")
            if not expected_hash:
                raise HashConflict("已有当日部署, 必须带 expected_hash")
            if expected_hash != current_hash:
                raise HashConflict()
            version = int(current.get("version") or 1) + 1
            _archive_payload(cfg, d, current, suffix=f"v{current.get('version') or 1}")
            if mode == "union":
                old = [normalize_code(c)[0] for c in (current.get("codes") or [])]
                merged: list[str] = []
                seen2: set[str] = set()
                for c in [*old, *bare_codes]:
                    if c and c not in seen2:
                        seen2.add(c)
                        merged.append(c)
                bare_codes = merged
                # R2-B5 (B5b-F2): union 合并后复核硬上限 —— 原只查合并前新名单,
                # 当日已部署 n-1 只 + union 增 2 只可超帽落盘 (全库唯一检查点在锁前)
                if len(bare_codes) > int(cfg.pool_hard_cap):
                    raise PoolUiError(
                        f"union 合并后超过硬上限 {cfg.pool_hard_cap} "
                        f"(已有 {len(old)} + 新增 {len(merged) - len(old)})"
                    )
        else:
            version = 1
        spec = get_spec(source_pool_id)
        payload: dict[str, Any] = {
            "date": d.isoformat(),
            "source_family": spec.family,
            "source_pool_id": source_pool_id,
            "source_content_hash": source_content_hash,
            "codes": bare_codes,
            "grades": {c: grades[c] for c in bare_codes if grades.get(c)},
            "mode": mode,
            "operator": operator,
            "deployed_at": now_cn().isoformat(),
            "live_gate_at_deploy": live_gate,
            "tradability_overrides": list(tradability_overrides),
            "note": note,
            "version": version,
            "content_hash": content_hash(bare_codes),
            "d1_consumed": False,
            "today_d1_likely_done": today_d1_likely_done(),
            "status": "pending" if deploy_requires_review() else "active",
            "reviewed_by": None,
        }
        # 可投性预检 (股票池建设 SPEC 20260824 §7.2): 部署写入时逐票过统一闸
        # 并留痕 pool_admission_log —— advisory (不改变部署名单, D1 消费端有
        # 硬闸兜底), 结果入 payload.tradability_blocked 供 UI 展示.
        blocked: list[dict[str, Any]] = []
        try:
            from my_trader_pkg.intel.store import IntelStore
            from my_trader_pkg.intel.tradability import check_entry

            with IntelStore(cfg.db_path) as st:
                rows: list[tuple[str, str, str, str, str, str]] = []
                for c in bare_codes:
                    v = check_entry(cfg, c, d, store=st)
                    if v.banned:
                        reason = (v.reasons or ("banned",))[0]
                        blocked.append({"code": c, "reason": reason})
                        rows.append((d.isoformat(), "deployed", c, "rejected", reason, "{}"))
                    else:
                        rows.append((d.isoformat(), "deployed", c, "admitted", "", "{}"))
                st.log_admissions(rows)
        except Exception as exc:
            logger.info("部署可投性预检不可用, 跳过留痕 (advisory): %s", exc)
        payload["tradability_blocked"] = blocked
        from my_trader_pkg.common.atomic_io import atomic_write_json

        from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope

        payload = attach_pool_envelope(
            payload,
            source="deployed",
            snapshot_id=path.stem,
            as_of=now_cn(),
            conclusion_valid=payload["status"] == "active",
        )
        atomic_write_json(path, payload)
        return payload


def approve_deployed(
    *,
    d: date,
    operator: str,
    expected_hash: str | None,
    cfg: IntelConfig | None = None,
) -> dict[str, Any]:
    """第二 admin 复核 pending → active. pending 不得被 D1 消费."""
    from my_trader_pkg.intel.pools_ui import _read_json, next_cn_trading_day, now_cn

    today = business_day(now=now_cn())
    nxt = next_cn_trading_day(today)
    if d < today or d > nxt:
        raise PoolUiError("历史日不可复核")
    cfg = cfg or IntelConfig.from_env()
    path = _deployed_path(cfg, d)
    with _deployed_lock(cfg, d):
        payload, err = _read_json(path)
        if err:
            raise PoolUiError(f"部署文件损坏: {err}", status=409)
        if payload is None:
            raise PoolUiError("当日没有部署", status=404)
        if str(payload.get("status") or "active") != "pending":
            raise PoolUiError("没有待复核部署")
        if str(payload.get("operator") or "") == operator:
            raise PoolUiError("复核人不能与部署人相同")
        current_hash = str(payload.get("content_hash") or "")
        if not expected_hash:
            raise HashConflict("复核必须带 expected_hash")
        if expected_hash != current_hash:
            raise HashConflict()
        payload["status"] = "active"
        payload["reviewed_by"] = operator
        payload["reviewed_at"] = now_cn().isoformat()
        from my_trader_pkg.common.atomic_io import atomic_write_json

        from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope

        payload = attach_pool_envelope(
            payload,
            source="deployed",
            snapshot_id=path.stem,
            as_of=now_cn(),
            conclusion_valid=payload["status"] == "active",
        )
        atomic_write_json(path, payload)
        return payload


def read_deployed_for_d1(d: date, *, cfg: IntelConfig) -> PoolReadResult:
    """与部署写方共用日锁，留存 D1 实际选中的非空快照。"""
    from my_trader_pkg.intel.pool_read_contract import (
        PoolReadRequest,
        PoolReadResult,
        PoolReadStatus,
    )
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    path = _deployed_path(cfg, d)
    try:
        with _deployed_lock(cfg, d):
            result = load_universe(
                "deployed", d, as_of=None, selection="current_view", data_dir=cfg.data_dir
            )
            if result.status == PoolReadStatus.VALID_NONEMPTY:
                _archive_d1_consumed(cfg, result.provenance["snapshot_id"], path.read_bytes())
    except OSError as exc:
        request = PoolReadRequest("deployed", d, None, "current_view")
        return PoolReadResult(
            request, PoolReadStatus.UNREADABLE, path, note=f"D1 部署快照无法留存: {exc}"
        )
    return result


def mark_d1_consumed(
    d: date, *, cfg: IntelConfig | None = None, expected: tuple[str, str] | None = None
) -> bool:
    """记录 D1 消费事实；不重签、不改写已签部署文件，重复消费幂等。"""
    from my_trader_pkg.intel.pools_ui import _read_json, now_cn

    cfg = cfg or IntelConfig.from_env()
    path = _deployed_path(cfg, d)
    with _deployed_lock(cfg, d):
        payload, err = _read_json(path)
        if err or payload is None or not path.exists():
            return False
        if str(payload.get("status") or "active") == "pending":
            return False
        # 旧版把消费标记重签进 payload；已消费的不再重复记账。
        if bool(payload.get("d1_consumed")):
            return False
        envelope_identity = _deployed_identity(payload, d)
        if expected is not None and envelope_identity != expected:
            return False
        raw = path.read_bytes()
        identity = _consumption_identity(payload, raw, path, d)
        events = d1_consumption_events(d, cfg=cfg)
        if any(
            (event.get("snapshot_id"), event.get("payload_hash")) == identity for event in events
        ):
            return False
        if envelope_identity is not None:
            # 签署快照可被 find_d1_consumed_deployed 按身份回找；旧文件只按内容摘要记账。
            _archive_d1_consumed(cfg, envelope_identity[0], raw)
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(
            _d1_consumption_ledger_path(cfg, d),
            {
                "date": d.isoformat(),
                "events": [
                    *events,
                    {
                        "snapshot_id": identity[0],
                        "payload_hash": identity[1],
                        "consumed_at": now_cn().isoformat(),
                    },
                ],
            },
        )
        return True


def _d1_consumption_ledger_path(cfg: IntelConfig, d: date) -> Path:
    """消费者事实账本路径；与已签部署产物分离, 不随消费改写来源文件。"""
    return _d1_consumed_dir(cfg) / f"consumed_{d.strftime('%Y%m%d')}.json"


def _deployed_identity(payload: dict[str, Any] | None, d: date) -> tuple[str, str] | None:
    """取出部署发布信封的 (snapshot_id, payload_hash)；缺证或日期不符返回 None。"""
    envelope = (payload or {}).get("read_envelope")
    identity = envelope if isinstance(envelope, dict) else {}
    snapshot_id = identity.get("snapshot_id")
    payload_hash = identity.get("payload_hash")
    envelope_day = identity.get("biz_date")
    if (
        isinstance(snapshot_id, str)
        and _SNAPSHOT_ID_RE.fullmatch(snapshot_id)
        and isinstance(payload_hash, str)
        and payload_hash
        and envelope_day in (None, d.isoformat())
    ):
        return snapshot_id, payload_hash
    return None


def _consumption_identity(
    payload: dict[str, Any] | None, raw: bytes, path: Path, d: date
) -> tuple[str, str]:
    """消费事实的身份：优先发布信封（snapshot_id, payload_hash）；旧文件按内容摘要。"""
    envelope_identity = _deployed_identity(payload, d)
    if envelope_identity is not None:
        return envelope_identity
    return path.stem, hashlib.sha256(raw).hexdigest()


def d1_consumption_events(d: date, *, cfg: IntelConfig | None = None) -> tuple[dict[str, Any], ...]:
    """D1 消费事实账本（按业务日）；损坏或缺失按空事件处理, 不冒充已消费。"""
    cfg = cfg or IntelConfig.from_env()
    try:
        raw = _d1_consumption_ledger_path(cfg, d).read_text(encoding="utf-8")
    except OSError as exc:
        logger.debug("D1 消费账本读取失败, 按无事件处理: %s", exc)
        raw = ""
    if not raw:
        return ()
    try:
        document = json.loads(raw)
    except ValueError as exc:
        logger.debug("D1 消费账本不可解析, 按无事件处理: %s", exc)
        document = None
    if not isinstance(document, dict):
        return ()
    events = document.get("events")
    if not isinstance(events, list):
        return ()
    return tuple(event for event in events if isinstance(event, dict))


def is_d1_consumed(d: date, *, cfg: IntelConfig | None = None) -> bool:
    """当前部署版本是否已被 D1 消费；事实来自独立账本, 不改写签署产物。"""
    from my_trader_pkg.intel.pools_ui import _read_json

    cfg = cfg or IntelConfig.from_env()
    path = _deployed_path(cfg, d)
    payload, err = _read_json(path)
    if err or payload is None:
        return False
    # 旧版把消费标记重签进 payload；升级前已消费的部署仍需如实显示。
    if bool(payload.get("d1_consumed")):
        return True
    try:
        raw = path.read_bytes()
    except OSError as exc:
        logger.debug("D1 部署快照读取失败, 按未消费处理: %s", exc)
        raw = b""
    if not raw:
        return False
    identity = _consumption_identity(payload, raw, path, d)
    return any(
        (event.get("snapshot_id"), event.get("payload_hash")) == identity
        for event in d1_consumption_events(d, cfg=cfg)
    )


def _d1_consumed_dir(cfg: IntelConfig) -> Path:
    """D1 消费版本归档；独立子目录, 不混入人工部署的「上一版」列表。"""
    return cfg.deployed_archive_dir / "d1_consumed"


def _archive_d1_consumed(cfg: IntelConfig, snapshot_id: str, raw: bytes) -> None:
    from my_trader_pkg.common.atomic_io import atomic_write_file

    dest = _d1_consumed_dir(cfg) / f"{snapshot_id}.json"
    try:
        atomic_write_file(dest, lambda tmp: tmp.write_bytes(raw), overwrite=False)
    except FileExistsError:
        if dest.read_bytes() != raw:
            raise


def find_d1_consumed_deployed(
    d: date, *, snapshot_id: str, payload_hash: str, cfg: IntelConfig | None = None
) -> dict[str, Any] | None:
    """按 D1 记录的 snapshot_id + payload_hash 找回被消费的部署版本（当前文件或消费归档）。

    完整性按发布信封重算摘要核验；身份或摘要不符一律返回 None, 不以同日其他版本冒充。
    """
    from my_trader_pkg.intel.pool_read_contract import (
        PoolContractError,
        decode_pool_json,
        validate_pool_payload,
    )

    if not isinstance(snapshot_id, str) or not _SNAPSHOT_ID_RE.fullmatch(snapshot_id):
        return None
    cfg = cfg or IntelConfig.from_env()
    for path in (_deployed_path(cfg, d), _d1_consumed_dir(cfg) / f"{snapshot_id}.json"):
        try:
            payload = decode_pool_json(path.read_text(encoding="utf-8"))
            envelope, _entries = validate_pool_payload(payload, "deployed")
        except (OSError, ValueError, PoolContractError) as exc:
            logger.info("D1 消费版本候选不可用 %s: %s", path, exc)
            continue
        if (
            envelope["snapshot_id"] == snapshot_id
            and envelope["payload_hash"] == payload_hash
            and envelope["biz_date"] == d.isoformat()
        ):
            return payload
    return None


def revoke_deployed(
    *,
    d: date,
    operator: str,
    cfg: IntelConfig | None = None,
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import _read_json, next_cn_trading_day, now_cn

    today = business_day(now=now_cn())
    nxt = next_cn_trading_day(today)
    if d < today or d > nxt:
        raise PoolUiError("历史日不可撤销")
    cfg = cfg or IntelConfig.from_env()
    path = _deployed_path(cfg, d)
    with _deployed_lock(cfg, d):
        payload, err = _read_json(path)
        if err:
            raise PoolUiError(f"部署文件损坏: {err}")
        if payload is None:
            raise PoolUiError("当日没有部署", status=404)
        payload["revoked_at"] = now_cn().isoformat()
        payload["revoked_by"] = operator
        _archive_payload(cfg, d, payload, suffix="revoked")
        path.unlink(missing_ok=True)
        return {
            "archived": True,
            "date": d.strftime("%Y%m%d"),
            "codes_n": len(payload.get("codes") or []),
        }


def list_deployed_archives(d: date, *, cfg: IntelConfig | None = None) -> list[dict[str, Any]]:
    """列出当日 deployed 归档, 按文件名时间戳升序 (最后一条即上一版)."""
    from my_trader_pkg.intel.pools_ui import _read_json

    cfg = cfg or IntelConfig.from_env()
    prefix = f"deployed_pool_{d.strftime('%Y%m%d')}_"
    items: list[dict[str, Any]] = []
    if not cfg.deployed_archive_dir.exists():
        return items
    # R2-B5 (B5b-F3): 版本号感知排序 —— 字典序 v10_ 排在 v1_ 前 ('0'<'_'),
    # previous_deploy_diff 的 archives[-1] 会取错「上一版」; 按可解析版本号排序
    import re as _re

    def _ver_key(fname: str) -> tuple:
        m = _re.search(r"_v(\d+)", fname)
        return (int(m.group(1)) if m else -1, fname)

    for path in sorted(
        cfg.deployed_archive_dir.glob(f"{prefix}*.json"), key=lambda p_: _ver_key(p_.name)
    ):
        payload, err = _read_json(path)
        if err or not payload:
            continue
        items.append(
            {
                "path": path.name,
                "version": payload.get("version"),
                "content_hash": payload.get("content_hash"),
                "deployed_at": payload.get("deployed_at"),
                "codes": list(payload.get("codes") or []),
                "revoked": "revoked" in path.name,
            }
        )
    return items


def previous_deploy_diff(d: date, *, cfg: IntelConfig | None = None) -> dict[str, Any]:
    """当前 deployed 相对最近一次非撤销归档的进入/留在/淘汰."""
    from my_trader_pkg.intel.pools_ui import _read_json

    cfg = cfg or IntelConfig.from_env()
    current, err = _read_json(_deployed_path(cfg, d))
    if err:
        raise PoolUiError(f"部署文件损坏: {err}", status=409)
    archives = [item for item in list_deployed_archives(d, cfg=cfg) if not item.get("revoked")]
    retain = cfg.deployed_retention_days
    if current is None or not archives:
        return {
            "available": False,
            "reason": "没有上一版",
            "retain_days": retain,
        }
    prev = archives[-1]
    cur_codes = {normalize_code(c)[0] for c in (current.get("codes") or []) if normalize_code(c)[0]}
    prev_codes = {normalize_code(c)[0] for c in (prev.get("codes") or []) if normalize_code(c)[0]}
    entered = sorted(cur_codes - prev_codes)
    stayed = sorted(cur_codes & prev_codes)
    exited = sorted(prev_codes - cur_codes)
    return {
        "available": True,
        "retain_days": retain,
        "previous": {
            "path": prev.get("path"),
            "version": prev.get("version"),
            "content_hash": prev.get("content_hash"),
            "deployed_at": prev.get("deployed_at"),
        },
        "current": {
            "version": current.get("version"),
            "content_hash": current.get("content_hash"),
            "deployed_at": current.get("deployed_at"),
        },
        "entered": entered,
        "stayed": stayed,
        "exited": exited,
        "counts": {"entered": len(entered), "stayed": len(stayed), "exited": len(exited)},
    }


def _archive_payload(cfg: IntelConfig, d: date, payload: dict[str, Any], *, suffix: str) -> None:
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.pools_ui import now_cn

    cfg.ensure_dirs()
    stamp = now_cn().strftime("%H%M%S")
    dest = cfg.deployed_archive_dir / f"deployed_pool_{d.strftime('%Y%m%d')}_{suffix}_{stamp}.json"
    atomic_write_json(dest, payload)


__all__ = [
    "approve_deployed",
    "d1_consumption_events",
    "deploy_requires_review",
    "find_d1_consumed_deployed",
    "is_d1_consumed",
    "is_deploy_default_member",
    "list_deployed_archives",
    "mark_d1_consumed",
    "next_cn_trading_day",
    "preview_deploy",
    "previous_deploy_diff",
    "read_deployed_for_d1",
    "revoke_deployed",
    "today_d1_likely_done",
    "write_deployed",
]
