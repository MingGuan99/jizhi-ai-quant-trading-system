"""启动元数据留痕（部署 commit + 策略指纹 + 关键生效口径快照）。

两条缺口合并落在**同一处**启动路径上（避免为两件事各改一次真实资金启动路径）：

- **R8-C-1**：实盘/仿真引擎启动此前**无代码版本钉死留痕**；唯一版本指纹
  （``strategy_evidence.strategy_version``）不覆盖代码逻辑变更，且无 git commit 记录
  ⇒ 事后无法回答「昨天那笔单跑的是哪份代码」。
- **R8-C-5**（待裁决五项裁决登记 §2.3）：「配置即代码 = git 留痕即审计」**只对 tracked
  文件型配置成立**；``MT_ACCOUNTS`` / 限额族等 **env-only 键既不进 git 也不进审计**
  ⇒ 运行时到底生效了什么，事后无据可查。本模块把**关键生效口径**冻结成快照落盘。

设计原则（与真金路径安全一致）：

1. **绝不阻断启动**：所有异常在内部吞掉并降级（``record_startup_manifest`` 返回 ``None``），
   调用方再包一层 try/except —— 留痕失败不得让引擎起不来。
2. **env-only 键用 ``env_str_raw`` 读**（只认进程环境，不经 ConfigManager 单例回声），
   否则会重演「单例快照把 env 冻在半路」那族缺陷、把「实际生效值」记错。
3. **不猜**：读不到的字段一律显式写 ``"unknown"`` / ``"missing"``，不省略、不填默认值。
4. secrets **不入快照**：只登记口径值（账户 id 列表 / 限额 / 参数文件哈希），不含密钥。
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("strategy_support.startup_manifest")

SCHEMA_VERSION = 1
_MANIFEST_NAME = "startup_manifest.json"
_GIT_TIMEOUT_SEC = 5.0

# C-5 裁决登记的最小集：这几类键**只在 env/运行时生效、无 git 留痕**，必须进快照。
# 新增 env-only 关键键时**改这里**（单一清单，禁在各处另抄一份）。
EFFECTIVE_ENV_KEYS: tuple[str, ...] = (
    "MT_ACCOUNTS",
    "MT_LIVE_TRADING_STRICT",
    "XTQUANT_ALLOW_LIVE_TRADING",
    "MT_RISK_DAILY_LOSS_ENABLED",
    "MT_RISK_MAX_DAILY_LOSS_PCT",
    "MT_RISK_MAX_TOTAL_NOTIONAL",
    "MT_RISK_MAX_OPEN_ORDERS_PER_INST",
    "MT_RISK_MAX_ORDER_SUBMIT_RATE",
    "MT_RISK_REQUIRE_PER_ACCOUNT_CB",
    "MT_RISK_FAT_FINGER_ENABLED",
    "MT_RISK_FAT_FINGER_MULTIPLIER",
)


def project_root() -> Path:
    """``my_trader`` 根（``my_trader_pkg/strategy_support/startup_manifest.py`` → 上溯 2 层）。"""
    return Path(__file__).resolve().parents[2]


def deploy_commit() -> str:
    """当前部署 commit（短 sha）。

    取不到（无 git / 非仓库 / 超时 / 打包发行无 .git）→ ``"unknown"``：
    **不猜、不用时间戳顶替**（时间戳被误读成 commit 比 unknown 更坏）。
    """
    try:
        proc = subprocess.run(  # nosec B603, B607 —— 固定 argv, 无 shell
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(project_root()),
            capture_output=True,
            timeout=_GIT_TIMEOUT_SEC,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return "unknown"
    if proc.returncode != 0:
        return "unknown"
    return proc.stdout.decode("utf-8", errors="replace").strip() or "unknown"


def _env_raw(key: str) -> str | None:
    """env-only 口径读取（不经 ConfigManager 回声）；缺失返回 ``None``。"""
    try:
        from my_trader_pkg.env_utils import env_str_raw
    except (ImportError, AttributeError, ModuleNotFoundError):
        import os

        return os.environ.get(key)
    value = env_str_raw(key)
    text = str(value).strip() if value is not None else ""
    return text or None


def effective_env_snapshot() -> dict[str, Any]:
    """关键 env-only 生效口径快照：``{键: 值}``，缺失显式 ``"missing"``。"""
    return {key: (_env_raw(key) or "missing") for key in EFFECTIVE_ENV_KEYS}


def accounts_snapshot() -> list[str]:
    """``MT_ACCOUNTS`` 解析后的账户 id 列表（复用既有解析器, 不另写一份）。"""
    try:
        from my_trader_pkg.execution.accounts import parse_accounts
    except (ImportError, AttributeError, ModuleNotFoundError):
        return ["unknown"]
    try:
        return [str(item.get("id", "unknown")) for item in parse_accounts()]
    except Exception as exc:  # 解析器内部异常属可降级态（配置错不该炸启动留痕）
        logger.warning("MT_ACCOUNTS 解析失败，留痕降级: %r", exc)
        return ["unknown"]


def params_file_sha256() -> str:
    """``configs/live_strategy_params.json`` 内容哈希（该文件是 tracked SSoT）。

    注意：``scripts/tune_live_params.py`` 会**直写**该文件而不提交 ⇒ 哈希是回答
    「运行时生效的是哪一版参数」的唯一手段（git 只管已提交版本）。
    """
    import hashlib

    path = project_root() / "configs" / "live_strategy_params.json"
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return "missing"


@dataclass
class StartupManifest:
    """启动元数据快照（可 JSON 序列化）。"""

    commit: str
    accounts: list[str]
    effective_env: dict[str, Any]
    params_sha256: str
    strategy_versions: dict[str, str] = field(default_factory=dict)
    schema_version: int = SCHEMA_VERSION
    started_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "started_at": self.started_at or datetime.now(CN_TZ).isoformat(),
            "commit": self.commit,
            "accounts": self.accounts,
            "effective_env": self.effective_env,
            "live_strategy_params_sha256": self.params_sha256,
            "strategy_versions": self.strategy_versions,
        }


def build_startup_manifest(strategy_ids: list[str] | None = None) -> StartupManifest:
    """构造启动元数据（纯读，无副作用；异常由调用方兜底）。"""
    versions: dict[str, str] = {}
    if strategy_ids:
        try:
            from my_trader_pkg.strategy_support.strategy_evidence import strategy_version
        except (ImportError, AttributeError, ModuleNotFoundError):
            strategy_version = None  # type: ignore[assignment]
        if strategy_version is not None:
            for sid in strategy_ids:
                try:
                    versions[str(sid)] = strategy_version(str(sid))
                except Exception as exc:  # 单条失败不拖垮整份留痕
                    logger.warning("策略 %s 指纹取值失败: %r", sid, exc)
                    versions[str(sid)] = "unknown"
    return StartupManifest(
        commit=deploy_commit(),
        accounts=accounts_snapshot(),
        effective_env=effective_env_snapshot(),
        params_sha256=params_file_sha256(),
        strategy_versions=versions,
        started_at=datetime.now(CN_TZ).isoformat(),
    )


def record_startup_manifest(
    strategy_ids: list[str] | None = None, log_dir: Path | None = None
) -> Path | None:
    """落盘启动元数据；**任何失败都返回 ``None`` 且不抛**（留痕不得阻断启动）。"""
    try:
        manifest = build_startup_manifest(strategy_ids)
        # 24h 审计清偿（2026-09-22）：缺省落点不能锚代码根 logs —— 发行态代码根在
        # Program Files（perMachine 只读），写失败被下方 except 吞成 warning，
        # R8-C-1 要的「事后回答昨天跑的是哪份代码」在客户机上恒缺失。落点对齐
        # web run_server 同款三级回退：显参 → MT_WEB_LOG_DIR（launcher 已注入）→ 代码根。
        # 2026-09-26（L3 清红 T6）：改走本模块既有的 env-only 访问器 ``_env_raw``
        # （它内部就是 ``env_str_raw``，并保留「my_trader_pkg 早期不可导入」的
        # 回退分支）—— 语义与 ``os.environ.get(key, "").strip()`` 逐字等价。
        env_log_dir = _env_raw("MT_WEB_LOG_DIR") or ""
        target_dir = (
            Path(log_dir)
            if log_dir is not None
            else (Path(env_log_dir) if env_log_dir else project_root() / "logs")
        )
        target_dir.mkdir(parents=True, exist_ok=True)
        path = target_dir / _MANIFEST_NAME
        atomic_write_json(path, manifest.to_dict())
        logger.info(
            "启动元数据已留痕: commit=%s accounts=%s params=%s → %s",
            manifest.commit,
            manifest.accounts,
            manifest.params_sha256[:12],
            path,
        )
        return path
    except Exception as exc:  # 留痕是旁路, 绝不允许把引擎拖死
        logger.warning("启动元数据留痕失败（不影响启动）: %r", exc)
        return None


def _main() -> int:  # pragma: no cover —— 运维手工核验入口
    manifest = build_startup_manifest()
    print(json.dumps(manifest.to_dict(), ensure_ascii=False, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(_main())
