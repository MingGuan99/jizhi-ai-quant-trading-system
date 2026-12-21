"""限制名单管理模块

管理合规黑名单/限制名单，在开仓前拦截被限制的标的，防止违规交易.

核心功能：
  - 多类型限制名单：禁止买入 / 禁止卖出 / 禁止交易 / 观察名单
  - 多来源加载：JSON 配置文件 / 环境变量 / 运行时动态添加
  - 事前拦截：与 SectorExposureGuard 同级的风控层
  - 生效期管理：支持永久限制和限时限制
  - 审计日志：所有名单变更记录可追溯（统一经 common.audit.InMemoryAuditLog）

P02 收敛 (2026-05-07):
  - 审计日志改用 ``common.audit.InMemoryAuditLog`` 替代手写环形缓冲区
  - 单例改用 ``common.singleton.threadsafe_lazy``
  - 新增 ``check()`` 返回 ``GuardResult`` 统一检查接口

D-12 收敛 (2026-05-09):
  - 继承 ``common.abstract_guard.AbstractGuard``，统一风控守卫基类
  - ``self._audit`` → ``self._audit_logger`` (避开 AbstractGuard._audit 方法名冲突)
  - ``check()`` 实现迁移到 ``_do_check()``, 由 AbstractGuard.check() 加锁

使用方式
--------
::

    from restricted_list import RestrictedListManager, get_restricted_list_manager

    manager = get_restricted_list_manager()

    # 动态添加限制
    manager.add("600000.SH", RestrictionType.BUY_BAN, reason="关联方股票")

    # 事前拦截（新接口）
    result = manager.check(instrument_id="600000.SH", side="BUY")
    if not result.allowed:
        print(f"拒绝交易: {result.reason}")

    # 向后兼容接口
    if not manager.check_can_trade("600000.SH", side="BUY"):
        print("标的在限制名单中，拒绝交易")
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from pathlib import Path
from typing import Any

from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import InMemoryAuditLog
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import cn_trading_day, now_cn

logger = logging.getLogger("hx.restricted_list")

# J3-04 (J3 初筛 2026-09-22): 非法 expires 格式的告警去重键 —— is_expired 在
# 每次守卫检查都会被逐条重算, 同一条坏记录每笔单都刷屏; 按 (instrument_id,
# expires 原值) 只告警一次, 修复配置后自然消失。
_bad_expiry_warned: set[tuple[str, str]] = set()


class RestrictionType(Enum):
    """限制类型."""

    BUY_BAN = "BUY_BAN"
    SELL_BAN = "SELL_BAN"
    TRADE_BAN = "TRADE_BAN"
    WATCH = "WATCH"


@dataclass
class RestrictionEntry:
    """单条限制记录."""

    instrument_id: str
    restriction_type: RestrictionType
    reason: str = ""
    added_at: str = ""
    added_by: str = ""
    expires: str | None = None

    @property
    def is_expired(self) -> bool:
        if self.expires is None:
            return False
        try:
            exp_date = date.fromisoformat(self.expires)
            return cn_trading_day() > exp_date
        except (ValueError, TypeError):
            # J3-04 (J3 初筛 2026-09-22): 非法格式原为静默恒 False = 永不过期。
            # 方向维持偏严（过期判定失败 ⇒ 视为限制仍有效, 安全侧不放宽）,
            # 但必须可见 —— 否则配置笔误 (如 "2026/09/01" 非 ISO 格式) 会让
            # 限制永久生效且零告警。每条坏记录只告警一次 (见 _bad_expiry_warned)。
            key = (self.instrument_id, str(self.expires))
            if key not in _bad_expiry_warned:
                _bad_expiry_warned.add(key)
                logger.warning(
                    "RestrictedList: expires=%r 非法 (需 YYYY-MM-DD), 无法判定过期, "
                    "按「限制仍有效」处理 (instrument=%s type=%s)",
                    self.expires,
                    self.instrument_id,
                    self.restriction_type.name,
                )
            return False


@dataclass
class RestrictedListSnapshot:
    """限制名单快照."""

    snapshot_at: str = ""
    total_entries: int = 0
    buy_ban_count: int = 0
    sell_ban_count: int = 0
    trade_ban_count: int = 0
    watch_count: int = 0
    entries: list[dict[str, Any]] = field(default_factory=list)


class RestrictedListManager(AbstractGuard):
    """限制名单管理器.

    D-12 收敛 (2026-05-09): 继承 AbstractGuard，统一风控守卫基类.

    Parameters
    ----------
    config_path : str | Path | None
        限制名单配置文件路径（JSON 格式）.
    block_on_watch : bool
        观察名单是否也拦截交易.默认 False（仅告警）.
    """

    _guard_name: str = "RestrictedList"

    def __init__(
        self,
        *,
        config_path: str | Path | None = None,
        block_on_watch: bool = False,
    ) -> None:
        super().__init__()
        self._entries: dict[str, list[RestrictionEntry]] = {}
        self._block_on_watch = block_on_watch
        #: B-1（独立审计 2026-10-01，#6798 F1 残留面）：**文件存在但不可用**
        #: （JSON 解析失败 / entries 非列表）时置位，令三个消费点 fail-closed。
        #: 粘滞（一旦置位不因后续成功加载而清除）—— 坏掉的那份名单里的禁买项
        #: 始终未知，后加载的另一份补不回来。文件**不存在**不置位（BUG-DG-205
        #: 既有裁决：空名单全放行 + 留痕，本次不动）。
        self._load_failed: bool = False

        # D-12: _audit 在 AbstractGuard 已是方法名, 实例属性必须改名避免冲突.
        self._audit_logger: InMemoryAuditLog = InMemoryAuditLog(
            file_path=str(Path("logs") / "restricted_list_audit.log"),
        )

        if config_path is not None:
            self.load_from_file(config_path)

        env_path = env_str("MT_RESTRICTED_LIST_PATH", "").strip()
        if env_path:
            if Path(env_path).exists():
                self.load_from_file(env_path)
            else:
                # BUG-DG-205（2026-08-17 D 组三轮审计）：env 已设但路径失效时
                # exists() 前置短路让内部 warning 永不触发——防线无声消失，须留痕。
                self._logger.warning(
                    "MT_RESTRICTED_LIST_PATH 已设置但文件不存在: %s —— 限制名单"
                    "防线将以空名单（全放行）运行，请核实路径",
                    env_path,
                )

        self._logger.info(
            "RestrictedListManager 已就绪 | block_on_watch=%s entries=%d",
            self._block_on_watch,
            sum(len(v) for v in self._entries.values()),
        )

    # ─── 内部审计辅助 ─────────────────────────────────────────

    def _record_audit(
        self,
        action: str,
        instrument_id: str,
        details: list[str],
    ) -> None:
        """统一写入 InMemoryAuditLog 并补 ``action`` 字段供查询.

        InMemoryAuditLog.record(level, instrument_id, messages) 自身字段名是 level;
        通过 extra 加 ``action`` 字段保证审计条目可按动作过滤 / 测试断言可读.
        """
        self._audit_logger.record(action, instrument_id, details, action=action)

    def add(
        self,
        instrument_id: str,
        restriction_type: RestrictionType,
        *,
        reason: str = "",
        added_by: str = "",
        expires: str | None = None,
    ) -> None:
        # J3-B3 B3-2-09（2026-09-28）：运行时入口校验对齐 load_from_file——
        # 此前空 instrument_id / 非 ISO expires 可入名单（load 侧拒、运行时不拒，
        # 双入口校验漂移）；坏 expires 入库后 is_expired 的解析异常已有
        # J3-04 告警兜底，但入口即拒比事后告警干净。
        # J3-B3 独立审计修正（2026-09-29）：① instrument_id 必须是**非空字符串**
        # （`str(None) == "None"` / `str(0) == "0"` 恒非空，原写法放行后会用原始
        # 对象做 dict 键 —— 产生 check() 永不命中的僵尸键 + 落盘 null）；② expires
        # 非 str 时 `date.fromisoformat` 抛的是 **TypeError**（例如 JSON 里
        # `"expires": 20261231`），只捕 ValueError 会逃逸出去 —— 经 load_from_file
        # 逃到构造期后，restricted_list 属 risk_pipeline 的 `_OPTIONAL_GUARDS`，
        # 只 warning 并条件跳过注册 ⇒ 限制名单整层在订单路径**静默缺席**（fail-open）。
        if not isinstance(instrument_id, str) or not instrument_id.strip():
            raise ValueError(
                f"restricted_list.add: instrument_id 须为非空字符串，实得 {instrument_id!r}"
            )
        if expires is not None:
            try:
                date.fromisoformat(expires)
            except (ValueError, TypeError) as e:
                raise ValueError(
                    f"restricted_list.add: expires 须为 ISO 日期（YYYY-MM-DD），实得 {expires!r}"
                ) from e
        entry = RestrictionEntry(
            instrument_id=instrument_id,
            restriction_type=restriction_type,
            reason=reason,
            added_at=now_cn().isoformat(),
            added_by=added_by,
            expires=expires,
        )

        with self._lock:
            if instrument_id not in self._entries:
                self._entries[instrument_id] = []
            self._entries[instrument_id].append(entry)
            self._record_audit(
                "ADD",
                instrument_id,
                [
                    f"type={restriction_type.value}",
                    f"reason={reason}",
                    f"expires={expires or '永久'}",
                ],
            )

        logger.info(
            "添加限制: %s type=%s reason=%s expires=%s",
            instrument_id,
            restriction_type.value,
            reason,
            expires or "永久",
        )

    def remove(
        self,
        instrument_id: str,
        restriction_type: RestrictionType | None = None,
    ) -> int:
        with self._lock:
            if instrument_id not in self._entries:
                return 0

            if restriction_type is None:
                removed = self._entries.pop(instrument_id)
                for entry in removed:
                    self._record_audit(
                        "REMOVE",
                        instrument_id,
                        [f"type={entry.restriction_type.value}"],
                    )
                return len(removed)

            original = self._entries[instrument_id]
            removed = [e for e in original if e.restriction_type == restriction_type]
            remaining = [e for e in original if e.restriction_type != restriction_type]

            if remaining:
                self._entries[instrument_id] = remaining
            else:
                self._entries.pop(instrument_id, None)

            for entry in removed:
                self._record_audit(
                    "REMOVE",
                    instrument_id,
                    [f"type={entry.restriction_type.value}"],
                )

            return len(removed)

    # ─── 统一检查接口（D-12: AbstractGuard._do_check 实现）─────

    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """检查标的是否允许交易.返回 GuardResult.

        AbstractGuard.check() 已加 self._lock, 此处不再重复加锁.
        """
        instrument_id = (
            kwargs["instrument_id"] if "instrument_id" in kwargs else (args[0] if args else "")
        )
        side = kwargs["side"] if "side" in kwargs else (args[1] if len(args) > 1 else "BUY")

        # B-1（独立审计 2026-10-01）：名单文件存在但不可用时 **fail-closed**。
        # 这是风控管线的主入口（AbstractGuard.check → _do_check）；不拦则空 _entries
        # 会一路落到末尾的 GuardResult.allow()，等于「不知道禁买清单 ⇒ 全放行」。
        if self._load_failed:
            return GuardResult.deny(
                f"限制名单加载失败（文件存在但不可解析/格式非法），无法确认 {instrument_id} "
                "是否在 BUY_BAN/SELL_BAN/TRADE_BAN 名单中 —— fail-closed 拒绝；"
                "请修复名单文件后重启（详见启动期 ERROR 日志）",
                guard_name="RestrictedList",
                details={"restriction_type": "LOAD_FAILED", "fail_closed": True},
            )

        entries = self._entries.get(instrument_id, [])
        active_entries = [e for e in entries if not e.is_expired]

        for entry in active_entries:
            if entry.restriction_type == RestrictionType.TRADE_BAN:
                return GuardResult.deny(
                    f"标的 {instrument_id} 在 TRADE_BAN 名单中: {entry.reason}",
                    guard_name="RestrictedList",
                    details={"restriction_type": "TRADE_BAN", "reason": entry.reason},
                )

            side_upper = str(side).upper()
            if entry.restriction_type == RestrictionType.BUY_BAN and side_upper == "BUY":
                return GuardResult.deny(
                    f"标的 {instrument_id} 在 BUY_BAN 名单中: {entry.reason}",
                    guard_name="RestrictedList",
                    details={"restriction_type": "BUY_BAN", "reason": entry.reason},
                )

            if entry.restriction_type == RestrictionType.SELL_BAN and side_upper == "SELL":
                return GuardResult.deny(
                    f"标的 {instrument_id} 在 SELL_BAN 名单中: {entry.reason}",
                    guard_name="RestrictedList",
                    details={"restriction_type": "SELL_BAN", "reason": entry.reason},
                )

            if entry.restriction_type == RestrictionType.WATCH and self._block_on_watch:
                return GuardResult.deny(
                    f"标的 {instrument_id} 在 WATCH 名单中: {entry.reason}",
                    guard_name="RestrictedList",
                    details={"restriction_type": "WATCH", "reason": entry.reason},
                )

            if entry.restriction_type == RestrictionType.WATCH and not self._block_on_watch:
                self._logger.warning(
                    "风控告警: %s 在 WATCH 名单中 reason=%s (未配置拦截，仅告警)",
                    instrument_id,
                    entry.reason,
                )

        return GuardResult.allow(guard_name="RestrictedList")

    # ─── 向后兼容接口 ─────────────────────────────────────────

    def check_can_trade(
        self,
        instrument_id: str,
        side: str = "BUY",
    ) -> bool:
        """检查标的是否允许交易（向后兼容）.

        Returns
        -------
        bool
            True=允许交易，False=标的在限制名单中.
        """
        with self._lock:
            # B-1：向后兼容面与主入口 _do_check 同口径 fail-closed，不得一个拒一个放。
            if self._load_failed:
                logger.warning(
                    "交易拦截(fail-closed): 限制名单加载失败，无法确认 %s 是否被禁 —— 拒绝(B-1)",
                    instrument_id,
                )
                return False
            entries = self._entries.get(instrument_id, [])
            active_entries = [e for e in entries if not e.is_expired]

            for entry in active_entries:
                if entry.restriction_type == RestrictionType.TRADE_BAN:
                    logger.warning(
                        "交易拦截: %s 在 TRADE_BAN 名单中 reason=%s",
                        instrument_id,
                        entry.reason,
                    )
                    return False

                side_upper = side.upper()
                if entry.restriction_type == RestrictionType.BUY_BAN and side_upper == "BUY":
                    logger.warning(
                        "交易拦截: %s 在 BUY_BAN 名单中 reason=%s",
                        instrument_id,
                        entry.reason,
                    )
                    return False

                if entry.restriction_type == RestrictionType.SELL_BAN and side_upper == "SELL":
                    logger.warning(
                        "交易拦截: %s 在 SELL_BAN 名单中 reason=%s",
                        instrument_id,
                        entry.reason,
                    )
                    return False

                if entry.restriction_type == RestrictionType.WATCH and self._block_on_watch:
                    logger.warning(
                        "交易拦截: %s 在 WATCH 名单中 reason=%s",
                        instrument_id,
                        entry.reason,
                    )
                    return False

                if entry.restriction_type == RestrictionType.WATCH and not self._block_on_watch:
                    logger.warning(
                        "风控告警: %s 在 WATCH 名单中 reason=%s (未配置拦截，仅告警)",
                        instrument_id,
                        entry.reason,
                    )

            return True

    def is_empty(self) -> bool:
        with self._lock:
            return len(self._entries) == 0

    def is_restricted(self, instrument_id: str) -> bool:
        with self._lock:
            # B-1：查询面同样 fail-closed —— 否则 UI/预检会显示「不受限」而主入口在拒，
            # 三处口径分裂会让运维误判为风控故障。
            if self._load_failed:
                return True
            entries = self._entries.get(instrument_id, [])
            active = [e for e in entries if not e.is_expired]
            return any(
                e.restriction_type
                in (
                    RestrictionType.BUY_BAN,
                    RestrictionType.SELL_BAN,
                    RestrictionType.TRADE_BAN,
                )
                for e in active
            )

    def is_watched(self, instrument_id: str) -> bool:
        """是否在 WATCH 名单中（不含已过期项）."""
        with self._lock:
            entries = self._entries.get(instrument_id, [])
            return any(
                e.restriction_type == RestrictionType.WATCH for e in entries if not e.is_expired
            )

    @property
    def load_failed(self) -> bool:
        """名单是否处于「文件存在但不可用」fail-closed 态（B-1 粘滞标志）.

        24h 审计 2026-10-01 独立复审：ipc_handlers/order_handler 的拒单文案走
        get_restrictions（对该态盲, 返回空列表）——需要公开只读面来区分
        「确有限制条目」与「名单加载失败 fail-closed」两种拒单的真实原因,
        否则消费方只能读私有 ``_load_failed`` 或继续产出
        「在限制名单中: 」空详情的误导文案。
        """
        return self._load_failed

    def get_restrictions(self, instrument_id: str) -> list[RestrictionEntry]:
        """返回 instrument_id 当前所有限制条目（含已过期）.

        测试 fixture 用此方法验证 ``add`` 累计写入条数; 业务侧请优先用 ``check()``.
        """
        with self._lock:
            return list(self._entries.get(instrument_id, []))

    def get_restriction_reason(self, instrument_id: str) -> str:
        with self._lock:
            # B-1 前向修（24h 审计 2026-10-01）：加载失败时 reason 必须指名真实
            # 原因。生产下单链路（risk_pipeline 直接走 / ipc_handlers 的
            # load_failed 分支经 order_handler 接入, 2026-10-01 独立复审补全）
            # 走 check_can_trade(False) + get_restriction_reason —— 若此处返回空串，
            # 拒单文案回落到「标的 X 在限制名单中」，运维/交易员会去找一条不存在
            # 的限制而不是去修名单 JSON 文件；_do_check 里的 LOAD_FAILED 详情
            # 在真实链路上永远不可见。
            if self._load_failed:
                return (
                    f"限制名单加载失败（文件存在但不可解析/格式非法），无法确认 {instrument_id} "
                    "是否在 BUY_BAN/SELL_BAN/TRADE_BAN 名单中 —— fail-closed 拒绝；"
                    "请修复名单文件后重启（详见启动期 ERROR 日志）"
                )
            entries = self._entries.get(instrument_id, [])
            active = [e for e in entries if not e.is_expired]
            banned = [
                e
                for e in active
                if e.restriction_type
                in (
                    RestrictionType.BUY_BAN,
                    RestrictionType.SELL_BAN,
                    RestrictionType.TRADE_BAN,
                )
            ]
            if not banned:
                return ""
            reasons = [e.reason for e in banned if e.reason]
            return "; ".join(reasons) if reasons else f"标的 {instrument_id} 在限制名单中"

    def cleanup_expired(self) -> int:
        """清理已过期的限制项, 返回清理条数."""
        removed_count = 0
        with self._lock:
            to_purge: list[str] = []
            for iid, entries in self._entries.items():
                fresh = [e for e in entries if not e.is_expired]
                expired = [e for e in entries if e.is_expired]
                if expired:
                    removed_count += len(expired)
                    for entry in expired:
                        self._record_audit(
                            "CLEANUP",
                            iid,
                            [f"type={entry.restriction_type.value}", f"expires={entry.expires}"],
                        )
                if not fresh:
                    to_purge.append(iid)
                else:
                    self._entries[iid] = fresh
            for iid in to_purge:
                self._entries.pop(iid, None)

        if removed_count:
            logger.info("cleanup_expired: 清理 %d 条过期限制", removed_count)
        return removed_count

    def load_from_file(self, config_path: str | Path) -> int:
        path = Path(config_path)
        if not path.exists():
            logger.warning("限制名单文件不存在: %s", path)
            return 0

        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            # B-1：文件**存在但不可解析** ≠「没有名单」。原实现只 error 一行就
            # return 0 ⇒ _entries 为空 ⇒ _do_check 落到 GuardResult.allow()、
            # is_restricted 恒 False、check_can_trade 恒 True = **BUY_BAN/TRADE_BAN
            # 全放行**（fail-open），与本文件 2026-09-30 R3 F1 在**条目级**写下的
            # 判据（「坏 expires 不得丢弃条目 —— 那会让 BUY_BAN/TRADE_BAN 在下单
            # 风控链静默缺席（fail-open）」）自相矛盾。置 _load_failed 让三个消费点
            # fail-closed；**不抛**（保 B3-2-12「构造期不崩」）—— 与条目级同款双约束。
            logger.error("限制名单文件读取失败: %s error=%s", path, e)
            self._load_failed = True
            return 0

        loaded = 0
        entries_list: Any = data.get("entries", data) if isinstance(data, dict) else data
        # SED-DG-206（2026-08-17 D 组三轮审计删除）：原 dict-of-instrument 形态分支
        # ``values()`` 转换丢失 instrument_id 键 → 条目全部静默丢弃（loaded=0 零告警），
        # 写给假想旧格式的失效兼容。该形态现走下方 item 解析自然跳过并保留告警面。
        if not isinstance(entries_list, list):
            # B-1：格式漂移（整份文件不是条目列表）同属「文件存在但不可用」，
            # 与解析失败同口径 fail-closed，不得当空名单全放行。
            logger.warning(
                "限制名单 entries 非列表形态，已跳过整文件: %s type=%s",
                path,
                type(entries_list).__name__,
            )
            self._load_failed = True
            return 0

        for item in entries_list:
            if not isinstance(item, dict):
                # SED-DG-206 追修（PR #3549 审计）：原为裸 continue——旧 dict-of-instrument
                # 形态（迭代出 key 字符串）仍静默丢弃（loaded=0 零告警），上方注释所称
                # 「保留告警面」并未落地。补 warning 让格式漂移可见。
                logger.warning("限制名单条目非对象形态，已跳过: %r", item)
                continue
            inst_id = item.get("instrument_id", "")
            if not inst_id:
                # SED-DG-206 追修补强（PR #3560 审计）：与非 dict 分支同构——空
                # instrument_id 条目（手写配置漏键）此前同样静默丢弃，防线缺条
                # 零告警。补 warning 让格式漂移可见。
                logger.warning("限制名单条目缺 instrument_id，已跳过: %r", item)
                continue
            raw_type = item.get("type", "TRADE_BAN")
            try:
                rt = RestrictionType(raw_type)
            except ValueError:
                # D-12 收敛 / 测试基线: 非法类型直接跳过 (旧实现 fallback 到 TRADE_BAN
                # 会让"格式错误的配置"静默通过, 风控不可接受).
                logger.warning(
                    "限制名单条目类型非法, 已跳过: instrument=%s type=%s",
                    inst_id,
                    raw_type,
                )
                continue

            # J3-B3 独立审计修正（2026-09-29）：add() 的入口校验是**运行时入口**
            # 的契约（B3-2-09），但本方法按文件加载时的既有设计是「坏条目跳过 +
            # warning」（上方类型非法 / 空 id / 非对象形态三分支同构）——不得让一条
            # 失败数据升级为整份名单加载失败：配置里写 `"expires": ""`（手写「永久」
            # 习惯）或 `2026/09/01`（斜杠格式）属常见笔误，直接上抛会让
            # `RestrictedListManager(config_path=...)` 与 `MT_RESTRICTED_LIST_PATH`
            # 在**引擎构造期**崩（防线不是变严，而是整份不可用），与 add() 校验的
            # 本意（入口即拒，防事后 is_expired 解析异常面）方向相反。
            #
            # 2026-09-30 审计 R3 F1 修订：坏 expires 不得**丢弃条目**——那会让
            # BUY_BAN/TRADE_BAN 在下单风控链静默缺席（fail-open），推翻同文件
            # J3-04 的安全侧裁决（坏 expires ⇒ 限制仍有效）。改为**降级为无期限**
            # （expires=None ⇒ is_expired 恒 False）+ warning 留痕：既不抛（保住
            # B3-2-12「构造期不崩」），又不丢防线（fail-closed）。丢弃语义只保留给
            # 真正无法构造的条目（空 id / 类型非法）。
            expires = item.get("expires")
            if expires is not None:
                try:
                    date.fromisoformat(expires)
                except (ValueError, TypeError):
                    logger.warning(
                        "限制名单条目 expires=%r 非法 (需 YYYY-MM-DD) —— 按无期限保留"
                        "（J3-04 fail-closed，不丢条目）: instrument=%s type=%s",
                        expires,
                        inst_id,
                        rt.value,
                    )
                    expires = None
            try:
                self.add(
                    inst_id,
                    rt,
                    reason=item.get("reason", ""),
                    added_by=item.get("added_by", "config_file"),
                    expires=expires,
                )
            except (ValueError, TypeError) as e:
                # 双保险（独立审计修正）：add() 已把 TypeError 归一成 ValueError，
                # 这里同步捕 TypeError 防未来 add() 内部出现新的非 ValueError 分支。
                logger.warning(
                    "限制名单条目入参非法, 已跳过: instrument=%s type=%s expires=%r error=%s",
                    inst_id,
                    rt.value,
                    expires,
                    e,
                )
                continue
            loaded += 1

        logger.info("从 %s 加载了 %d 条限制记录", path, loaded)
        return loaded

    def save_to_file(self, output_path: str | Path) -> int:
        """把当前限制名单序列化到 JSON 文件 (含已过期项, 由消费者决定是否过滤).

        Returns
        -------
        int
            写入的条目数.
        """
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            entries_out: list[dict[str, Any]] = []
            for entries in self._entries.values():
                for entry in entries:
                    entries_out.append(
                        {
                            "instrument_id": entry.instrument_id,
                            "type": entry.restriction_type.value,
                            "reason": entry.reason,
                            "added_at": entry.added_at,
                            "added_by": entry.added_by,
                            "expires": entry.expires,
                        }
                    )

        payload = {
            "snapshot_at": now_cn().isoformat(),
            "entries": entries_out,
        }
        # J3-B3 B3-2-11（2026-09-28）：原子写 —— 直接 open(w) 写一半崩溃留截断
        # JSON，下次加载解析失败即落入「空名单全放行」的 fail-open（B3-2-08），
        # 两者连锁（当前 save_to_file 零生产调用方，属未来风险）。
        # 信任边界（Mimosa L2 复查留痕）：output_path 为运维/脚本显式指定的
        # 目的地，与本进程同权限，无不可信输入流入（全仓零生产调用方，仅
        # 测试与导出工具）；resolve 后仍拒绝目录形态，防误用。
        # J3-B3 独立审计修正（2026-09-29）：不复用自建固定名 `.tmp` —— 与
        # `common/atomic_io.atomic_write_json` 是同语义双实现，且固定名 tmp 在
        # 同进程多线程 / 多进程并发写同一目标时会互踩（write 与 replace 交错，
        # 落盘产物可能是两次写的混合物），正是 atomic_io 债-26 已修过的形态。
        resolved = path.resolve()
        if resolved.is_dir():
            raise ValueError(f"save_to_file 目标是目录而非文件: {resolved}")
        atomic_write_json(resolved, payload)
        logger.info("限制名单已写入 %s (%d 条)", resolved, len(entries_out))
        return len(entries_out)

    def snapshot(self) -> RestrictedListSnapshot:
        with self._lock:
            snap = RestrictedListSnapshot(
                snapshot_at=now_cn().isoformat(),
            )

            for entries in self._entries.values():
                for entry in entries:
                    if entry.is_expired:
                        continue

                    snap.total_entries += 1
                    if entry.restriction_type == RestrictionType.BUY_BAN:
                        snap.buy_ban_count += 1
                    elif entry.restriction_type == RestrictionType.SELL_BAN:
                        snap.sell_ban_count += 1
                    elif entry.restriction_type == RestrictionType.TRADE_BAN:
                        snap.trade_ban_count += 1
                    elif entry.restriction_type == RestrictionType.WATCH:
                        snap.watch_count += 1

                    snap.entries.append(
                        {
                            "instrument_id": entry.instrument_id,
                            "type": entry.restriction_type.value,
                            "reason": entry.reason,
                            "added_at": entry.added_at,
                            "expires": entry.expires,
                        }
                    )

            return snap

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        """获取审计日志.委托 InMemoryAuditLog."""
        return self._audit_logger.get_entries(limit)

    def clear_for_test(self) -> None:
        """测试辅助: 清空限制条目与审计日志, 不销毁单例对象."""
        with self._lock:
            self._entries.clear()
            self._audit_logger.clear()


_get_manager, _reset_manager = threadsafe_lazy_with_shutdown(lambda: RestrictedListManager())
# SED-DG-201（2026-08-17 D 组三轮审计删除）：原 ``_manager = None`` 僵尸兼容变量
# 写而不读（单例构造走 _get_manager；唯一外部消费是测试对它的纯赋值，赋值不构成
# 功能依赖）。已连测试无效赋值一并删除。


def get_restricted_list_manager() -> RestrictedListManager:
    """获取全局限制名单管理器单例."""
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    manager = getattr(ctx, "restricted_list", None) if ctx is not None else None
    if manager is not None:
        return manager
    return _get_manager()


def reset_restricted_list_manager_for_test() -> None:
    """测试辅助: 清空 ``RestrictedListManager`` 跨测试泄漏态并复位模块级单例.

    优先 ``clear_for_test()`` 清内部条目; 再 ``_reset_manager()`` 置模块单例为
    ``None``, 避免全量套件中 ``add`` / ``load_from_file`` 残留泄漏到后续 submit
    / 风控路径. 不调用 ``get_restricted_list_manager()`` 以免意外构造尚未存在的
    单例; ``engine_context`` 上的 manager 若存在则就地 ``clear_for_test()``.
    """
    try:
        from my_trader_pkg.engine.engine_context import get_engine_context

        ctx = get_engine_context()
        manager = getattr(ctx, "restricted_list", None) if ctx is not None else None
        if manager is not None:
            manager.clear_for_test()
    except Exception:
        logger.debug("清理 restricted_list 失败，跳过并继续复位模块单例", exc_info=True)
        pass

    _reset_manager()


__all__ = [
    "RestrictedListManager",
    "RestrictedListSnapshot",
    "RestrictionEntry",
    "RestrictionType",
    "get_restricted_list_manager",
    "reset_restricted_list_manager_for_test",
]
