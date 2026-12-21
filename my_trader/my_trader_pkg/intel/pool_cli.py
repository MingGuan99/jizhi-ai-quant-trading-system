"""intel 池运维 CLI — 黑名单管理 (股票池建设方案 SPEC 20260824 §7.3).

黑名单为人工维护资产 (data/intel/knowledge/pool_blacklist.json, 不入 git),
准入层 fail-closed 消费 (tradability.check_entry). 本 CLI 为唯一写入口:
add / list / remove, 原子落盘 + 变更留痕 (entries 内 actor/added_at).

用法 (工作目录 my_trader/):
    python -m my_trader_pkg.intel.pool_cli blacklist add 600000 --reason "关联方"
    python -m my_trader_pkg.intel.pool_cli blacklist add 000001 --scope sim
    python -m my_trader_pkg.intel.pool_cli blacklist list
    python -m my_trader_pkg.intel.pool_cli blacklist remove 600000
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("intel.pool_cli")

_SCOPES = ("all", "live_candidate", "sim")


def _now_iso() -> str:
    import datetime as _dt

    from my_trader_pkg.common.tz_utils import CN_TZ

    return _dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds")


def _actor() -> str:
    from my_trader_pkg.env_utils import env_str

    return env_str("USERNAME") or env_str("USER") or "manual"


def _load(cfg: IntelConfig) -> dict:
    """读黑名单: 文件缺失 = 合法空; 存在但损坏/读失败 = 抛错 (B5 审计).

    原实现损坏也当空表返回, cmd_add 随后以仅含新条目的 payload 覆盖
    落盘 —— 原黑名单全部条目静默丢失; 损坏须拒写人工介入。
    """
    if not cfg.blacklist_path.exists():
        return {"entries": []}
    data = json.loads(cfg.blacklist_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"黑名单顶层须为对象, 实为 {type(data).__name__}")
    return data


def _save(cfg: IntelConfig, payload: dict) -> None:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(cfg.blacklist_path, payload)


def _audit(action: str, code: str, detail: dict) -> None:
    """黑名单人工操作审计留痕 (SPEC §7.3 治理四件套之一).

    走 common.audit commands 审计链 (HMAC/轮转集中配置); remove 后条目
    不在黑名单文件里, 无审计则操作不可回溯. 写失败只告警不阻断 ——
    黑名单文件本身已原子落盘, 审计链 fail-open 契约与 common.audit 一致.
    """
    try:
        from my_trader_pkg.common.audit import get_commands_audit_writer

        get_commands_audit_writer(success_format="OK/FAIL").write(
            event_type=f"pool_blacklist_{action}",
            success=True,
            args={"code": code, **detail},
        )
    except Exception as e:
        logger.warning("黑名单审计留痕失败 (不阻断操作): %s", e)


def cmd_add(cfg: IntelConfig, code: str, *, reason: str, scope: str) -> int:
    if scope not in _SCOPES:
        print(f"[FAIL] 非法 --scope: {scope!r} (可选 {_SCOPES})", file=sys.stderr)
        return 2
    # R2-B5 (B5b-F5): 代码归一 —— qlib 形态 (sh600000) 消费键永不命中 (禁入
    # 静默失效); 归一后去重防「600000(all) + 600000.SH(sim)」双条目后写覆盖
    from my_trader_pkg.intel.tradability import _plain_code

    raw_code = code
    code = _plain_code(str(code or "").strip())
    if not (len(code) == 6 and code.isdigit()):
        print(
            f"[REFUSE] 代码无法归一为 6 位裸码: {raw_code!r} (支持 600000/600000.SH/"
            "600000.SZ/600000.BJ 形态; qlib 形态请先转标准形态)",
            file=sys.stderr,
        )
        return 2
    try:
        payload = _load(cfg)
    except (OSError, ValueError) as e:
        print(f"[REFUSE] 黑名单文件损坏/不可读, 拒绝写入 (防覆盖丢数据): {e}", file=sys.stderr)
        return 2
    entries = payload.get("entries", [])
    # 存量条目也要归一后比对: legacy 双写 (裸码+带缀) 一次 add 即收敛
    entries = [e for e in entries if _plain_code(str(e.get("code") or "").strip()) != code]
    entries.append(
        {
            "code": code,
            "reason": reason,
            "scope": scope,
            "added_at": _now_iso(),
            "actor": _actor(),
        }
    )
    _save(cfg, {"entries": entries})
    _audit("add", code, {"reason": reason, "scope": scope, "input_code": raw_code})
    print(f"[OK] 黑名单已加: {code} ({scope}) {reason}")
    return 0


def cmd_list(cfg: IntelConfig) -> int:
    try:
        payload = _load(cfg)
    except (OSError, ValueError) as e:
        print(f"[REFUSE] 黑名单文件损坏/不可读: {e}", file=sys.stderr)
        return 2
    entries = payload.get("entries", [])
    if not entries:
        print("黑名单为空")
        return 0
    for ent in entries:
        print(
            f"{ent.get('code')}  scope={ent.get('scope')}  added={ent.get('added_at')}  "
            f"actor={ent.get('actor')}  reason={ent.get('reason', '')}"
        )
    return 0


def cmd_remove(cfg: IntelConfig, code: str) -> int:
    # R2-B5 (B5b-F5) 移除侧归一: 裸码删带缀条目 / 带缀删裸码条目都须
    # 真解除 —— 修复前按原样字符串比对, 人工解除静默失效 (fail-closed)。
    from my_trader_pkg.intel.tradability import _plain_code

    raw_code = code
    removed_n = 0
    try:
        payload = _load(cfg)
    except (OSError, ValueError) as exc:
        print(f"[REFUSE] 黑名单文件损坏/不可读, 拒绝写入 (防覆盖丢数据): {exc}", file=sys.stderr)
        return 2
    code_n = _plain_code(str(code or "").strip())
    entries = payload.get("entries", [])
    kept: list[dict] = []
    for entry in entries:
        if _plain_code(str(entry.get("code") or "").strip()) == code_n:
            removed_n += 1
        else:
            kept.append(entry)
    if removed_n == 0:
        print(f"[INFO] 黑名单中无 {raw_code}")
        return 0
    _save(cfg, {"entries": kept})
    _audit("remove", code_n, {"removed_n": removed_n})
    print(f"[OK] 黑名单已移除: {raw_code} (归一 {code_n}, {removed_n} 条)")
    return 0


def _usage() -> None:
    print(
        "用法:\n"
        "  python -m my_trader_pkg.intel.pool_cli blacklist add <code> [--reason R] [--scope all|live_candidate|sim]\n"
        "  python -m my_trader_pkg.intel.pool_cli blacklist list\n"
        "  python -m my_trader_pkg.intel.pool_cli blacklist remove <code>"
    )


def _parse_flag(rest: list[str], flag: str, default: str) -> str:
    if flag in rest:
        i = rest.index(flag)
        if i + 1 < len(rest):
            return rest[i + 1]
    return default


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_CLI_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_CLI_LOG_FORMAT, datefmt=None)
    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    if argv and argv[0] == "blacklist":
        argv = argv[1:]
    if not argv:
        _usage()
        return 2
    action = argv[0]
    if action == "list":
        return cmd_list(cfg)
    if action == "add" and len(argv) >= 2:
        return cmd_add(
            cfg,
            argv[1],
            reason=_parse_flag(argv, "--reason", ""),
            scope=_parse_flag(argv, "--scope", "all"),
        )
    if action == "remove" and len(argv) >= 2:
        return cmd_remove(cfg, argv[1])
    _usage()
    return 2


if __name__ == "__main__":
    sys.exit(main())
