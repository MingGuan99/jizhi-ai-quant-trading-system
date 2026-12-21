"""资金调拨模块（出入金 / 银证转账）

处理银行账户与证券账户之间的资金划转：
  - 入金（direction="in"）：银行 → 证券
  - 出金（direction="out"）：证券 → 银行

华鑫柜台通过 ``execution_client.funds_transfer`` 执行实际转账操作.
本模块负责参数校验、审计记录和历史查询.

API 契约（详见 tests/e2e/test_e2e_funds_and_positions.py）：
  - POST /api/funds/transfer  body: {amount, direction, password?,
                                    bank_no?, bank_account?, bank_pwd?}
  - GET  /api/funds/balance
  - GET  /api/funds/history
  - GET  /api/funds/history?source=counter   （R11-B-2：柜台侧流水，只读）
  - GET  /api/funds/settlement/export        （R11-B-3：交割单导出，admin）

R11-B-1 (2026-09-22) 银证转账银行参数打通：银行编号 / 银行账号此前只能靠 env
(``XT_BANK_NO`` / ``XT_BANK_ACCOUNT``) 配置，界面无处可填 —— 未配置时适配器
fail-closed 拒转，客户第一笔入金必然失败且无 UI 自救路径。本模块沿调用链补齐
``bank_no`` / ``bank_account`` / ``bank_pwd`` 透传（适配器侧早已支持同名 kwargs，
缺省仍读 env —— env 权威源唯一，本层不重复解析）。银行参数留痕一律脱敏，
``bank_pwd`` 绝不入历史/日志。

R11-B-2 (2026-09-23) 转账流水去内存化：``_history`` 是**进程内** list，引擎一重启
（崩退 / 升级 / 客户手动重启）流水全丢，客户事后对账无据可查。本层把流水同时
追加落盘到用户可写状态根（``<state_root>/data/funds_transfer_history.jsonl``，
与 R10-B-1 落点族同源，安装目录只读、写不进去），``get_history`` 合并「盘上 +
内存」并按 ``transfer_id`` 去重。**落盘失败绝不影响转账结果**（真金白银动作优先，
磁盘异常只 warning）。柜台侧流水另经 ``get_bank_stream`` 透传（权威账在柜台）。

R11-B-3 (2026-09-23) 交割单导出：``export_settlement`` 透传适配器 ``export_data``，
导出物固定落 ``<state_root>/exports/settlement/``（见适配器实现）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.env_utils import env_positive_float
from my_trader_pkg.common.tz_utils import _CN_TZ

logger = logging.getLogger("hx.funds_transfer")

# D-04 修复（2026-06-14）：资金划拨金额上限，防止胖手指误操作。
# 默认 1 亿元，可通过环境变量 MT_MAX_TRANSFER_AMOUNT 覆盖。
# 架构收敛 AC-20260619-01：改走权威源 env_positive_float（ConfigManager 适配层），
# 对 NaN/Inf/<=0/非数值统一兜底默认值并 warning —— 堵裸 float() 的非有限绕过：
# MT_MAX_TRANSFER_AMOUNT=inf 旧实现令 cap=inf、第 131 行 amount>inf 恒 False、
# 胖手指上限静默失效；MT_MAX_TRANSFER_AMOUNT=abc 旧实现在导入期 ValueError 崩模块。
_MAX_TRANSFER_AMOUNT: float = env_positive_float("MT_MAX_TRANSFER_AMOUNT", 1e8)

_VALID_DIRECTIONS = frozenset({"in", "out"})

_MAX_HISTORY_SIZE = 1000

# ── R11-B-2 (2026-09-23) 流水落盘：用户可写状态根下的 JSONL ────────────────
# 路径经 runtime_paths（唯一权威，禁止第二份布局），与 R10-B-1 的五键落点同源：
#   <state_root>/data/funds_transfer_history.jsonl
_HISTORY_FILE_NAME = "funds_transfer_history.jsonl"

# 读盘上限：JSONL 只增不删；1 条流水约数百字节，4 MiB 足以覆盖数千条近期流水，
# 同时把「异常膨胀的文件」挡在读侧（截尾读取，起点半行由解析器跳过）。
_HISTORY_READ_MAX_BYTES = 4 * 1024 * 1024


def _history_file_path() -> Path:
    """流水 JSONL 落点（惰性解析 —— 测试可 monkeypatch 状态根）."""
    from my_trader_pkg.common.runtime_paths import runtime_data_dirs

    return runtime_data_dirs()["data"] / _HISTORY_FILE_NAME


def _persist_history_record(record: dict[str, Any]) -> None:
    """追加一条流水到 JSONL（fail-open：磁盘异常绝不影响转账结果）.

    真金白银动作优先 —— 落盘失败只 warning 并继续，绝不让「磁盘满 / 目录只读」
    把一个已送达柜台的调拨判成失败（那会诱导客户重试 → 双倍出金）。
    """
    try:
        path = _history_file_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        # allow_nan=False：金额/份额为 NaN 说明上游数据已坏。旧行为会把裸 NaN 写进
        # 流水（非法 JSON，事后连读都读不回 ⇒ 流水静默变废纸）；改为拒写并经下方
        # except 记 warning ——「真金白银动作优先」的旁路语义不变（不外溢、不影响
        # 本次调拨结果），只是不再落一份读不回的流水。
        line = json.dumps(record, ensure_ascii=False, default=str, allow_nan=False)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    # ruff BLE001 不适用：—— 落盘属旁路，任何异常都不外溢
    except Exception as e:
        logger.warning("转账流水落盘失败（不影响本次调拨结果）: %s", e)


def _read_persisted_history() -> list[dict[str, Any]]:
    """读回 JSONL 流水（旧→新）；文件缺失 / 不可读 / 半行一律降级为空或跳过."""
    try:
        path = _history_file_path()
        if not path.is_file():
            return []
        with path.open("rb") as fh:
            try:
                size = path.stat().st_size
                if size > _HISTORY_READ_MAX_BYTES:
                    # 截尾读取：起点可能落在半行上，由下方 json 解析失败跳过。
                    fh.seek(size - _HISTORY_READ_MAX_BYTES)
            except OSError as exc:
                logger.debug("转账流水 stat/seek 失败，按全量读取: %s", exc)
            raw = fh.read()
    # ruff BLE001 不适用：—— 读盘属旁路
    except Exception as e:
        logger.warning("转账流水读盘失败: %s", e)
        return []
    records: list[dict[str, Any]] = []
    for line in raw.decode("utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            logger.debug("转账流水跳过脏行（截断半行 / 脏行）: %r", line[:80])
            continue  # 截断半行 / 脏行：跳过而非整体失败
        if isinstance(obj, dict):
            records.append(obj)
    return records


def _merge_history_chronological(
    persisted: list[dict[str, Any]], in_memory: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """合并「盘上 + 内存」为时间正序（旧→新），按 ``transfer_id`` 去重.

    盘上记录是历史前缀、内存记录是当前进程的尾部（两者重叠），故取
    「盘上全部 + 内存中盘上未覆盖的部分」即为完整时间线。落盘失败的内存记录
    也据此保留（内存为准），不会因磁盘异常而丢。
    """
    seen: set[str] = set()
    merged: list[dict[str, Any]] = []
    for rec in persisted:
        tid = str(rec.get("transfer_id") or "")
        if tid:
            if tid in seen:
                continue
            seen.add(tid)
        merged.append(rec)
    for rec in in_memory:
        tid = str(rec.get("transfer_id") or "")
        if tid and tid in seen:
            continue
        merged.append(rec)
    return merged


# B-18 清偿 (2026-09-14): 同 (amount, direction) 短窗去重窗口（秒）—— 双击 /
# 客户端重试在窗口内第二次发起相同调拨时拒绝，防双倍出金。窗口只挡「极短时间
# 内完全相同的调拨」，正常串行操作不受影响。真正的请求级幂等键（client_request_id
# 透传柜台）属 API 契约扩展，留待 T-OBSERVE。
_DUP_TRANSFER_WINDOW_SEC: float = 5.0

# 去重表尺寸上限，超过即剔除窗口外旧条目（防长期运行无界增长）。
_MAX_RECENT_TRANSFERS: int = 64

# G4-3 (执行域审计 2026-09-15): 「结果未知」调拨的同额同向闸 TTL —— 转账 RPC
# 超时/异常时资金可能已在途(银行受理后回包前超时)，与「确定失败」混流会让
# 上层释放幂等键后重试即双倍出金。镜像下单路径 uncertain 登记语义：同
# (amount, direction) 在 TTL 内再次发起一律拒绝，须先对账（换金额仍可发起）。
_UNCERTAIN_TRANSFER_TTL_SEC: float = 24 * 3600.0


from my_trader_pkg.errors import FundsTransferError as _ProjectFundsTransferError
from my_trader_pkg.errors import create_adapter_error_bridge

FundsTransferError = create_adapter_error_bridge(
    "FundsTransferError",
    _ProjectFundsTransferError,
)

# R11-B-1 (2026-09-22) 未配置银行参数时的「可操作指引」——
# 适配器 fail-closed 原文（xttrader_convenience.funds_transfer:1326-1332）只提示
# 提供 bank_no/bank_account 或设置 env、并提 query_bank_info 回查，界面侧仍不知
# 从哪填。本层（资金调拨域权威）在**保留原文**的前提下追加界面字段指引。
# 判据取适配器原文中的稳定标识串：仅命中配置类失败才追加，成功路径与其它失败
# 路径逐字不变；适配器文案若变更，最坏结果是回到旧原文（不会误判成功）。
_BANK_CONFIG_ERROR_MARKERS: tuple[str, ...] = ("银证转账参数未配置", "XT_BANK_NO")
_BANK_CONFIG_GUIDANCE = (
    "请在「资金调拨」表单填写「银行编号」与「银行账号」后重新提交"
    "（或在引擎侧配置 XT_BANK_NO / XT_BANK_ACCOUNT 后重启引擎）"
)


def _mask_tail4(value: str) -> str:
    """卡号 / 账号类字段脱敏：仅保留末 4 位。

    长度 ≤ 4 的短编号（如银行编号 "ICBC"）原样返回 —— 遮蔽无从可遮，且不损失
    对账所需的银行识别度；长卡号 / 账号则丢弃中间位。
    """
    s = str(value or "")
    if len(s) <= 4:
        return s
    return "****" + s[-4:]


def _enrich_bank_config_error(error: Any) -> Any:
    """未配置银行参数 → 在适配器原文后追加界面可操作指引（见上常量注释）."""
    if not isinstance(error, str) or not error:
        return error
    if _BANK_CONFIG_GUIDANCE in error:
        return error
    if any(marker in error for marker in _BANK_CONFIG_ERROR_MARKERS):
        return f"{error}；{_BANK_CONFIG_GUIDANCE}"
    return error


class FundsTransferManager:
    """资金调拨管理器.

    封装银行-证券资金划转的核心逻辑：参数校验、委托执行、
    历史记录和余额查询.

    Parameters
    ----------
    execution_client : object
        交易执行客户端，需提供：
          - ``async funds_transfer(amount, direction, password) -> dict``
          - 可选 ``async query_fund_balance() -> dict``
    get_balance_cb : callable, optional
        余额查询回调，签名：
        ``async def get_balance_cb() -> dict``
        返回字典需包含 ``available_fund`` / ``total_asset`` / ``frozen_fund``.
    fund_query_provider : FundQueryProvider, optional
        资金查询提供者实例（来自 ``adapters.common.fund_query``）.
        优先级低于 ``get_balance_cb``，高于 ``execution_client.query_fund_balance``.
    """

    # G4-3 类级默认：__new__ 构造的测试替身跳过 __init__ 时的无闸兜底。
    # ⚠️ 可变类属性会被替身间共享 —— 仅作「缺属性兜底」用, 任何真实写入
    # 必然发生在 __init__ 已覆盖的实例级表上。
    _uncertain_transfers: dict[tuple[float, str], float] = {}

    def __init__(
        self,
        execution_client: Any,
        get_balance_cb: Any | None = None,
        fund_query_provider: Any | None = None,
    ) -> None:
        if execution_client is None:
            raise FundsTransferError("execution_client 不能为 None")
        self._client = execution_client
        self._get_balance_cb = get_balance_cb
        self._fund_query_provider = fund_query_provider
        self._history: list[dict[str, Any]] = []
        self._history_lock = threading.Lock()
        # D-04 FIX: 转账操作串行化锁，防止并发超额转出
        self._transfer_lock = asyncio.Lock()
        # B-18: (amount, direction) → 最近一次发起时刻（wall_sec），短窗去重。
        self._recent_transfers: dict[tuple[float, str], float] = {}
        # G4-3: (amount, direction) → 最近一次「结果未知」时刻（wall_sec），
        # TTL 内同额同向再发起直接拒绝（防双倍出金），见 _UNCERTAIN_TRANSFER_TTL_SEC。
        self._uncertain_transfers: dict[tuple[float, str], float] = {}

        logger.info("FundsTransferManager 已就绪")

    async def transfer(
        self,
        amount: float,
        direction: str,
        password: str = "",
        *,
        bank_no: str | None = None,
        bank_account: str | None = None,
        bank_pwd: str = "",
    ) -> dict[str, Any]:
        """执行资金调拨.

        Parameters
        ----------
        amount : float
            调拨金额（CNY），必须 > 0.
        direction : str
            方向："in"（入金/银行→证券）或 "out"（出金/证券→银行）.
        password : str
            资金密码（可选，华鑫柜台可能需要）.
        bank_no : str, optional
            银行编号（R11-B-1）。None/空白 = 不下传，由适配器读 ``XT_BANK_NO``。
        bank_account : str, optional
            银行账号（R11-B-1）。None/空白 = 不下传，由适配器读 ``XT_BANK_ACCOUNT``。
        bank_pwd : str, optional
            银行资金密码（R11-B-1）。**绝不入历史 / 日志**（密码类字段零留痕）。

        Returns
        -------
        dict
            包含 success / transfer_id / amount / direction / status / error.
        """
        direction = str(direction).strip().lower()

        if direction not in _VALID_DIRECTIONS:
            return {
                "success": False,
                "error": f"无效的调拨方向: {direction!r}，仅支持 'in'（入金）或 'out'（出金）",
            }

        try:
            amount = float(amount)
        except (TypeError, ValueError):
            return {"success": False, "error": f"金额格式无效: {amount!r}"}

        if amount <= 0 or not __import__("math").isfinite(amount):
            return {"success": False, "error": f"金额必须为正有限数值，收到 {amount}"}

        # D-04 修复（2026-06-14）：金额上限校验
        if amount > _MAX_TRANSFER_AMOUNT:
            return {
                "success": False,
                "error": (
                    f"金额 {amount:,.2f} 超过单笔上限 "
                    f"{_MAX_TRANSFER_AMOUNT:,.0f}，"
                    f"可通过 MT_MAX_TRANSFER_AMOUNT 环境变量调整"
                ),
            }

        # R11-B-1: 银行参数只在调用方显式提供时下传 —— 未提供时下游调用形态与
        # 旧实现逐字相同（既有执行客户端 / 测试替身的签名不必变化），适配器缺省
        # 仍读 XT_BANK_NO / XT_BANK_ACCOUNT（env 权威源唯一，本层不重复解析，
        # 也不在此 fail-closed：是否已配置只有适配器知道）。
        bank_kwargs: dict[str, str] = {}
        if bank_no is not None and str(bank_no).strip():
            bank_kwargs["bank_no"] = str(bank_no).strip()
        if bank_account is not None and str(bank_account).strip():
            bank_kwargs["bank_account"] = str(bank_account).strip()
        if bank_pwd:
            # 密码不做 strip（避免改变含前后空白的合法密码），原样下传。
            bank_kwargs["bank_pwd"] = str(bank_pwd)

        # D-04 FIX: 串行化转账操作，防止并发超额转出
        async with self._transfer_lock:
            return await self._transfer_inner(amount, direction, password, **bank_kwargs)

    async def _transfer_inner(
        self,
        amount: float,
        direction: str,
        password: str = "",
        **bank_kwargs: str,
    ) -> dict[str, Any]:
        transfer_id = uuid_hex()[:12]

        record: dict[str, Any] = {
            "transfer_id": transfer_id,
            "amount": amount,
            "direction": direction,
            "status": "PENDING",
            "created_at": int(clock.wall_sec() * 1000),
            "created_iso": datetime.now(_CN_TZ).isoformat(),
        }
        # R11-B-1: 银行参数留痕 —— 只记脱敏末 4 位（_mask_tail4）；bank_pwd 属
        # 密码类字段，**绝不入历史 / 日志**（同 _sanitize_payload 的审计脱敏口径）。
        # 未提供银行参数时不加键，历史记录形态与旧实现逐字相同。
        if bank_kwargs.get("bank_no"):
            record["bank_no_masked"] = _mask_tail4(bank_kwargs["bank_no"])
        if bank_kwargs.get("bank_account"):
            record["bank_account_masked"] = _mask_tail4(bank_kwargs["bank_account"])

        # ── B-18 清偿 (2026-09-14) 防双击/重试重复调拨 ────────────────
        # 同 (amount, direction) 在 _DUP_TRANSFER_WINDOW_SEC 窗口内第二次发起
        # 直接拒绝：调拨无请求级幂等键，双击/上层重试会造成双倍出金。
        # 回滚判据: 删除本段去重后 test_transfer_duplicate_within_window_rejected
        # 必红（第二次调用会触达柜台）。
        now_sec = float(clock.wall_sec())
        dup_key = (float(amount), direction)
        # G4-3 (执行域审计 2026-09-15): 「结果未知」闸 —— 上次同额同向调拨结果
        # 未知（可能已在途）时，TTL 内直接拒绝，须先对账（换金额仍可发起）。
        # 类级默认: __new__ 构造的测试替身按无闸处理。
        u_ts = self._uncertain_transfers.get(dup_key)
        if u_ts is not None and now_sec - u_ts < _UNCERTAIN_TRANSFER_TTL_SEC:
            record["status"] = "FAILED"
            record["error"] = (
                f"拒绝调拨：{_UNCERTAIN_TRANSFER_TTL_SEC / 3600:.0f}h 内同金额同方向 "
                f"({direction} {amount:,.2f}) 曾返回「结果未知」（可能已在途），"
                "请先与银行/柜台对账确认后再发起；如金额不同不受此限"
            )
            record["finished_at"] = int(clock.wall_sec() * 1000)
            self._append_history(record)
            logger.critical(
                "资金调拨被结果未知闸拒绝 | transfer_id=%s %s", transfer_id, record["error"]
            )
            return {
                "success": False,
                "error": record["error"],
                "transfer_id": transfer_id,
                "amount": amount,
                "direction": direction,
                "status": "FAILED",
            }
        last_ts = self._recent_transfers.get(dup_key)
        if last_ts is not None and now_sec - last_ts < _DUP_TRANSFER_WINDOW_SEC:
            record["status"] = "FAILED"
            record["error"] = (
                f"疑似重复调拨：{_DUP_TRANSFER_WINDOW_SEC:.0f}s 内已有相同金额同方向"
                f" ({direction} {amount:,.2f}) 调拨，已拒绝；如需重试请稍后再发起"
            )
            record["finished_at"] = int(clock.wall_sec() * 1000)
            self._append_history(record)
            logger.warning("资金调拨疑似重复被拒 | transfer_id=%s %s", transfer_id, record["error"])
            return {
                "success": False,
                "error": record["error"],
                "transfer_id": transfer_id,
                "amount": amount,
                "direction": direction,
                "status": "FAILED",
            }
        self._recent_transfers[dup_key] = now_sec
        self._prune_recent_transfers(now_sec)

        # ── B-18 清偿 (2026-09-14) 出金余额前置 ───────────────────────
        # direction=out 在触达柜台前校验**可取资金**：余额不可知 / 字段缺失 /
        # 余额不足一律 fail-closed 拒转，绝不让「查询失败」演变成双倍出金
        # 或超额出金。direction=in 无此前置（入金不消耗可用资金）。
        # R8-B-2 (2026-09-21): 口径由 available_fund(可用) 改为 fetch_balance(可取)
        # —— A 股 T+1 下当日卖出回款「可用不可取」，用可用资金作闸会高估出金上限
        # （BUG-XTA-205 / DQ-XTA-5）。权威口径见 docs/资金口径权威表_20260819.md。
        # 回滚判据: 删除本段后 test_out_transfer_insufficient_balance_rejected
        # 必红（柜台会被调用）。
        if direction == "out":
            bal = await self.get_balance()
            if not bal.get("success"):
                err = (
                    f"出金前置检查失败：无法获取账户余额"
                    f"（{bal.get('error', '未知')}），fail-closed 拒转"
                )
                record["status"] = "FAILED"
                record["error"] = err
                record["finished_at"] = int(clock.wall_sec() * 1000)
                self._append_history(record)
                logger.warning("资金调拨出金余额不可知被拒 | transfer_id=%s: %s", transfer_id, err)
                return {
                    "success": False,
                    "error": err,
                    "transfer_id": transfer_id,
                    "amount": amount,
                    "direction": direction,
                    "status": "FAILED",
                }
            import math

            # R8-B-2: 出金闸读可取资金。缺失/None → NaN → fail-closed 拒转
            # （宁可不转，也不拿「可用」冒充「可取」放行）。
            raw_available = bal.get("fetch_balance")
            try:
                # None 显式取 NaN (不可知即 fail-closed), 其余形态仍走 float() ——
                # .get 自身异常留在同一 try 内, 与旧实现逐格等价
                available = math.nan if raw_available is None else float(raw_available)
            except (TypeError, ValueError):
                available = math.nan
            if not math.isfinite(available) or available < amount:
                err = (
                    f"出金前置检查失败：可取余额(fetch_balance) "
                    f"{'未知' if not math.isfinite(available) else f'{available:,.2f}'} "
                    f"不足以转出 {amount:,.2f}，fail-closed 拒转"
                )
                record["status"] = "FAILED"
                record["error"] = err
                record["finished_at"] = int(clock.wall_sec() * 1000)
                self._append_history(record)
                logger.warning("资金调拨出金余额不足被拒 | transfer_id=%s: %s", transfer_id, err)
                return {
                    "success": False,
                    "error": err,
                    "transfer_id": transfer_id,
                    "amount": amount,
                    "direction": direction,
                    "status": "FAILED",
                }

        try:
            result = await self._execute_transfer(amount, direction, password, **bank_kwargs)
        except Exception as e:
            record["status"] = "FAILED"
            record["error"] = str(e)
            # C13 (2026-09-15): 异常分支与其他失败路径一致补 finished_at,
            # 历史记录时间轴完整（下游按 finished_at 判终态/耗时）。
            record["finished_at"] = int(clock.wall_sec() * 1000)
            self._append_history(record)
            logger.exception(
                "资金调拨执行异常 | transfer_id=%s direction=%s amount=%.2f",
                transfer_id,
                direction,
                amount,
            )
            # G4-5b (执行域审计 2026-09-15): 对齐姊妹分支返回完整字段 ——
            # 旧实现只回 success/error/transfer_id, 前端拿不到 amount/direction/
            # status 展示, 事后对账口径与其它失败分支不一致。
            return {
                "success": False,
                "error": str(e),
                "transfer_id": transfer_id,
                "amount": amount,
                "direction": direction,
                "status": "FAILED",
            }

        # G4-3 (执行域审计 2026-09-15): 「结果未知」≠ 确定失败 —— 转账 RPC 超时/
        # 异常时资金可能已在途。记 UNKNOWN 终态 + 登记同额同向闸 + 返回结构化
        # uncertain 标志（web 层据此不释放幂等键），绝不与确定失败混流诱导重试。
        if isinstance(result, dict) and result.get("uncertain") is True:
            record["status"] = "UNKNOWN"
            record["error"] = result.get("error")
            record["finished_at"] = int(clock.wall_sec() * 1000)
            self._append_history(record)
            # 增量审计 N-5: 首写前落实例级表 —— __new__ 替身直接写会原地改
            # **类级共享 dict**(跨实例/跨测试污染), is 判同后换新表。
            if (
                not isinstance(self._uncertain_transfers, dict)
                or self._uncertain_transfers is FundsTransferManager._uncertain_transfers
            ):
                self._uncertain_transfers = {}
            self._uncertain_transfers[dup_key] = float(clock.wall_sec())
            logger.critical(
                "资金调拨结果未知(可能已在途, 已登记同额同向闸) | transfer_id=%s "
                "direction=%s amount=%.2f error=%s —— 请先对账, 勿直接重试",
                transfer_id,
                direction,
                amount,
                record["error"],
            )
            return {
                "success": False,
                "uncertain": True,
                "error": (
                    f"{record['error']} —— 转账结果未知(可能已在途)，请先与银行/柜台"
                    "对账确认后再决定是否重试；同金额同方向调拨已被保护性拒绝"
                ),
                "transfer_id": transfer_id,
                "amount": amount,
                "direction": direction,
                "status": "UNKNOWN",
            }

        if isinstance(result, dict):
            record["status"] = "SUCCESS" if result.get("success", False) else "FAILED"
            # R11-B-1: 「银行参数未配置」类失败补界面可操作指引（原文保留在前后
            # 缀不变），其余失败 / 成功路径逐字不变。
            record["error"] = _enrich_bank_config_error(result.get("error"))
            record["order_id"] = result.get("order_id")
        else:
            # B-17 清偿 (2026-09-14): 非 dict 返回（None / 裸 ack / 字符串）不再
            # 判 SUCCESS —— 无法确认柜台是否受理即 fail-closed 判失败，防假绿
            # 入账。回滚判据: 恢复 ``record["status"] = "SUCCESS"`` 后
            # test_non_dict_result_fails_closed 必红。
            record["status"] = "FAILED"
            record["error"] = (
                f"转账返回格式异常（期望 dict，收到 {type(result).__name__}），"
                "无法确认柜台是否受理，fail-closed 判失败"
            )
            logger.warning(
                "资金调拨返回非 dict | transfer_id=%s type=%s 判 FAILED",
                transfer_id,
                type(result).__name__,
            )

        record["finished_at"] = int(clock.wall_sec() * 1000)
        self._append_history(record)

        # OLD (2026-09-15): dedup key 先写后调柜台, 旧实现失败路径一律不删 key,
        # 柜台明确拒绝后的 5s 窗口内合法重试被误挡。现仅对「柜台明确拒绝」
        # (dict 且 success=False) 删 key —— 钱未动、重试安全; 异常 / 非 dict 返回
        # 的失败**状态未知**(柜台可能已受理), 保守保留 key 防重复出金
        # (宁可拒单不可重复下单, 与 B-17 fail-closed 同向)。
        if record["status"] == "FAILED" and isinstance(result, dict):
            self._recent_transfers.pop(dup_key, None)

        logger.info(
            "资金调拨完成 | transfer_id=%s direction=%s amount=%.2f status=%s",
            transfer_id,
            direction,
            amount,
            record["status"],
        )

        return {
            "success": record["status"] == "SUCCESS",
            "transfer_id": transfer_id,
            "amount": amount,
            "direction": direction,
            "status": record["status"],
            "error": record.get("error"),
        }

    async def get_balance(self) -> dict[str, Any]:
        """查询账户资金余额.

        Returns
        -------
        dict
            包含 available_fund / total_asset / frozen_fund 等字段.
        """
        if self._get_balance_cb is not None:
            import asyncio

            try:
                result = self._get_balance_cb()
                if asyncio.iscoroutine(result):
                    result = await result
                # C14 (2026-09-15): 非 dict 返回(契约破坏)旧包 {"success": True, "raw":...}
                # 假成功 —— 出金前置检查(B-18)会误放行, 余额不可知却转出。改 fail-closed。
                return (
                    {"success": True, **result}
                    if isinstance(result, dict)
                    else {
                        "success": False,
                        "error": f"余额查询回调返回非 dict({type(result).__name__})，无法确认余额",
                        "raw": result,
                    }
                )
            except Exception as e:
                logger.warning("get_balance_cb 失败: %s", e)

        query_fn = getattr(self._client, "query_fund_balance", None)
        if query_fn is not None:
            import asyncio

            try:
                result = query_fn()
                if asyncio.iscoroutine(result):
                    result = await result
                # C14 (2026-09-15): 同上, 非 dict 返回 fail-closed 判失败
                return (
                    {"success": True, **result}
                    if isinstance(result, dict)
                    else {
                        "success": False,
                        "error": f"query_fund_balance 返回非 dict({type(result).__name__})，无法确认余额",
                        "raw": result,
                    }
                )
            except Exception as e:
                logger.warning("execution_client.query_fund_balance 失败: %s", e)

        if self._fund_query_provider is not None and self._fund_query_provider.is_available:
            try:
                balance = self._fund_query_provider.query_fund_balance()
                return {"success": True, **balance.to_dict()}
            except Exception as e:
                logger.warning("FundQueryProvider.query_fund_balance 失败: %s", e)

        return {
            "success": False,
            "error": "无法查询余额：未提供回调且客户端无 query_fund_balance 方法",
        }

    async def get_bank_stream(
        self,
        start_date: str,
        end_date: str,
        bank_no: str | None = None,
        bank_account: str | None = None,
    ) -> dict[str, Any]:
        """柜台侧银证转账流水（R11-B-2 ②，柜台权威账）.

        本地台账只记「本终端发起的动作」—— 换机 / 重装 / 在网银或柜台侧发起的
        转账都不在本地，只有柜台流水才是权威。透传适配器同名方法（封装
        ``query_bank_transfer_stream``）；适配器未封装（其它执行通道）时 fail-closed
        返回明确原因，不静默给空列表假装「没有流水」。

        Returns
        -------
        dict
            ``{"success": bool, "records": list, "error": str | None}``.
        """
        fn = getattr(self._client, "query_bank_transfer_stream", None)
        if fn is None:
            return {
                "success": False,
                "records": [],
                "error": "当前执行通道不支持柜台流水查询（适配器未封装 query_bank_transfer_stream）",
            }
        try:
            result = fn(
                start_date=start_date,
                end_date=end_date,
                bank_no=bank_no,
                bank_account=bank_account,
            )
            if asyncio.iscoroutine(result):
                result = await result
        except Exception as e:
            logger.warning("get_bank_stream 失败: %s", e)
            return {"success": False, "records": [], "error": f"柜台流水查询失败: {e}"}
        if not isinstance(result, dict):
            return {
                "success": False,
                "records": [],
                "error": f"柜台流水返回格式异常（期望 dict，收到 {type(result).__name__}）",
            }
        return result

    async def export_settlement(
        self,
        data_type: str = "deal",
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> dict[str, Any]:
        """交割单 / 对账单导出（R11-B-3，官方 ``export_data`` 封装）.

        透传适配器 ``export_settlement_data``：``result_path`` 由适配器固定在
        用户可写状态根 ``<state_root>/exports/settlement/``，返回生成的文件清单
        （绝对路径仅供本机内部消费，web 层不向客户端透传路径）。

        Returns
        -------
        dict
            ``{"success": bool, "files": list[str], "file_name": str, "error": str | None}``.
        """
        fn = getattr(self._client, "export_settlement_data", None)
        if fn is None:
            return {
                "success": False,
                "files": [],
                "error": "当前执行通道不支持交割单导出（适配器未封装 export_settlement_data）",
            }
        try:
            result = fn(data_type=data_type, start_date=start_date, end_date=end_date)
            if asyncio.iscoroutine(result):
                result = await result
        except Exception as e:
            logger.warning("export_settlement 失败: %s", e)
            return {"success": False, "files": [], "error": f"交割单导出失败: {e}"}
        if not isinstance(result, dict):
            return {
                "success": False,
                "files": [],
                "error": f"交割单导出返回格式异常（期望 dict，收到 {type(result).__name__}）",
            }
        return result

    def get_history(self, limit: int = 50, direction: str | None = None) -> list[dict[str, Any]]:
        """查询资金调拨历史记录.

        R11-B-2 (2026-09-23): 结果 = 「盘上 JSONL + 进程内内存」按 ``transfer_id``
        去重后的时间线（新→旧）。盘上为空时行为与旧实现**逐字相同**（纯内存倒序），
        既有调用方 / 测试不受影响；重启后内存清空仍可从盘上恢复历史。

        Parameters
        ----------
        limit : int
            最大返回条数，默认 50.
        direction : str, optional
            过滤方向 ("in" / "out").

        Returns
        -------
        list[dict]
            按创建时间倒序排列的记录列表.
        """
        with self._history_lock:
            in_memory = list(self._history)
        merged = _merge_history_chronological(_read_persisted_history(), in_memory)
        if direction:
            direction = direction.strip().lower()
            merged = [r for r in merged if r.get("direction") == direction]
        return list(reversed(merged))[: max(1, min(limit, _MAX_HISTORY_SIZE))]

    def _append_history(self, record: dict[str, Any]) -> None:
        """记账一条流水：**先落盘再入内存**（R11-B-2）.

        先落盘的理由：落盘失败虽不影响转账结果（fail-open），但顺序反过来的话，
        进程在「已入内存、未落盘」之间崩溃就永久丢这条流水。
        """
        _persist_history_record(record)
        with self._history_lock:
            self._history.append(record)
            if len(self._history) > _MAX_HISTORY_SIZE:
                self._history = self._history[-_MAX_HISTORY_SIZE:]

    def _prune_recent_transfers(self, now_sec: float) -> None:
        """B-18: 去重表超上限时剔除窗口外旧条目（无界增长防护）."""
        if len(self._recent_transfers) > _MAX_RECENT_TRANSFERS:
            self._recent_transfers = {
                k: t
                for k, t in self._recent_transfers.items()
                if now_sec - t < _DUP_TRANSFER_WINDOW_SEC
            }
        # G4-3: 结果未知表按 TTL 过期（对账完成后超过 TTL 的闸自动解除）。
        if isinstance(self._uncertain_transfers, dict) and self._uncertain_transfers:
            self._uncertain_transfers = {
                k: t
                for k, t in self._uncertain_transfers.items()
                if now_sec - t < _UNCERTAIN_TRANSFER_TTL_SEC
            }

    async def _execute_transfer(
        self, amount: float, direction: str, password: str, **bank_kwargs: str
    ) -> Any:
        """调用执行客户端执行实际转账.

        优先查找 ``funds_transfer`` 方法；回退到通用 ``submit_command``.

        ``bank_kwargs``（R11-B-1，``bank_no`` / ``bank_account`` / ``bank_pwd``）
        仅在调用方显式提供时非空 —— 此时才下传给执行客户端；未提供时下游调用
        形态与旧实现逐字相同（适配器侧缺省读 env，见 xttrader_convenience）。
        """
        import asyncio

        transfer_fn = getattr(self._client, "funds_transfer", None)
        if transfer_fn is not None:
            result = transfer_fn(
                amount=amount, direction=direction, password=password, **bank_kwargs
            )
            if asyncio.iscoroutine(result):
                result = await result
            return result

        submit_cmd = getattr(self._client, "submit_command", None)
        if submit_cmd is not None:
            result = submit_cmd(
                "funds_transfer",
                {"amount": amount, "direction": direction, "password": password, **bank_kwargs},
            )
            if asyncio.iscoroutine(result):
                result = await result
            return result

        raise FundsTransferError(
            "执行客户端不支持资金调拨：缺少 funds_transfer 或 submit_command 方法"
        )


_mgr: FundsTransferManager | None = None
_mgr_lock = threading.Lock()


def get_funds_transfer_manager() -> FundsTransferManager | None:
    """获取全局资金调拨管理器实例."""
    with _mgr_lock:
        return _mgr


def set_funds_transfer_manager(mgr: FundsTransferManager) -> None:
    """设置全局资金调拨管理器实例."""
    global _mgr
    with _mgr_lock:
        _mgr = mgr
