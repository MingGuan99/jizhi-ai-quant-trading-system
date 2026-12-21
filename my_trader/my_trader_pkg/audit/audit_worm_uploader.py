"""收尾 4（2026-05-08）：审计哈希链每日 WORM 推送 worker.

把 ``security_hardening.AuditHashChain`` 落盘的 ``audit_hash_chain.jsonl``
按日切分 + 推送到 WORM（Write-Once-Read-Many）存储，让运维篡改单条本地文件
后无法同时篡改 WORM 副本——审计链断裂可被独立 verifier 捕获.

支持的 WORM 后端：

A. **AWS S3 Object Lock**（``s3:PutObject + ObjectLockMode=COMPLIANCE``）
   - 配置：``MT_WORM_BACKEND=s3``、``MT_WORM_S3_BUCKET=...``、AWS 凭证 env
   - 依赖：``boto3``
B. **Azure Immutable Blob Storage**（``BlobContainerImmutabilityPolicy``）
   - 配置：``MT_WORM_BACKEND=azure``、``MT_WORM_AZURE_CONTAINER=...``、连接字符串 env
   - 依赖：``azure-storage-blob``
C. **本地归档**（MiniQMT 策略事件日志及 dev/test，仅 chmod -w + 追加日期前缀）
   - 配置：``MT_WORM_BACKEND=local``、``MT_WORM_LOCAL_DIR=...``

工作模式：

- ``run_once()``：把昨日的链文件推送一次，幂等（相同 object key 已存在则跳过）；
- ``run_forever()``：循环按 cron 表达式触发（默认每天 00:30 UTC+8 推送昨日）；
- 推送失败重试 3 次（指数退避，复用 ``common.retry.RetryPolicy``）.

部署：

- 或长驻 daemon：``run_forever`` + tmux/supervisor.

复用 nautilus_trader 原生能力：
    NT 没有审计 WORM 推送（合规层独立于交易框架）；本模块完全自研.

环境变量
--------
- ``MT_WORM_BACKEND``：``s3`` / ``azure`` / ``local``，缺省 ``local``
- ``MT_WORM_S3_BUCKET`` / ``MT_WORM_AZURE_CONTAINER`` / ``MT_WORM_LOCAL_DIR``
- ``MT_WORM_OBJECT_PREFIX``：对象 key 前缀，默认 ``audit/huaxin/``
- ``MT_AUDIT_WORM_CHAIN_FILE``：本地链文件路径，默认 ``logs/audit_hash_chain.jsonl``
- ``MT_WORM_RETENTION_DAYS``：WORM 保留天数（S3/Azure 锁期），默认 ``2555``（7 年）
- ``MT_WORM_CRON_HOUR_UTC8``：每日触发时间（24h, UTC+8），默认 ``00:30``
"""

from __future__ import annotations

import contextlib
import gzip
import logging
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from my_trader_pkg.env_utils import env_bool, env_str, env_truthy_strict_one, live_worm_required
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# 后端抽象
# ─────────────────────────────────────────────────────────────────────────────


class _WormBackend:
    """WORM 后端抽象基类."""

    def upload(
        self,
        *,
        local_path: Path,
        object_key: str,
        retention_days: int,
        content_sha256: str,
    ) -> None:
        raise NotImplementedError

    def exists(self, object_key: str) -> bool:
        raise NotImplementedError


class _LocalWormBackend(_WormBackend):
    """本地归档（dev/test）：复制到归档目录 + chmod -w."""

    def __init__(self, archive_dir: Path) -> None:
        self._dir = archive_dir
        self._dir.mkdir(parents=True, exist_ok=True)

    def upload(
        self, *, local_path: Path, object_key: str, retention_days: int, content_sha256: str
    ) -> None:
        import shutil

        target = self._dir / object_key.replace("/", os.sep)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path, target)
        try:
            # 移除写权限模拟 immutability（Windows 仅作只读标记）
            os.chmod(target, 0o444)
        except Exception:
            logger.debug("chmod 失败 (non-fatal, OS 不支持)")
        meta_path = target.with_suffix(target.suffix + ".meta")
        meta_path.write_text(
            f"sha256={content_sha256}\n"
            f"retention_days={retention_days}\n"
            f"uploaded_at={datetime.now(CN_TZ).isoformat()}\n",
            encoding="utf-8",
        )
        with contextlib.suppress(Exception):
            os.chmod(meta_path, 0o444)
        logger.info("[WORM/local] 已归档 %s → %s", local_path, target)

    def exists(self, object_key: str) -> bool:
        return (self._dir / object_key.replace("/", os.sep)).exists()


class _S3WormBackend(_WormBackend):
    """AWS S3 Object Lock COMPLIANCE 模式.

    O 项加固（2026-05-08）：使用 botocore ``adaptive`` retry 模式 + ``max_attempts=10``
    替代默认 ``legacy`` (5 次)，原因：

    1. 凌晨 00:30 本机进程 timer 集中触发时，若多机房同时推送可能撞 S3 限速
       （``ProvisionedThroughputExceededException`` / ``SlowDown`` / 5xx）.
    2. ``adaptive`` 模式会自动响应 throttle 信号做 client-side rate limiting，
       配合外层 ``RetryPolicy`` 形成两级退避（client 内 10 次 + 外层 3 次 = 30 次实际尝试）.
    3. 不重要时段（小流量）adaptive 行为退化为 standard，零额外成本.
    """

    def __init__(self, bucket: str) -> None:
        try:
            import boto3
            from botocore.config import Config as _BotoConfig
        except ImportError as e:
            raise RuntimeError(f"[WORM/s3] boto3 未安装，无法使用 S3 后端: {e}") from e
        self._bucket = bucket
        # adaptive retry：throttle/5xx 自动 client-side rate limiting + 退避
        try:
            from my_trader_pkg.configs import get_config

            _max_attempts = get_config().get_int("audit.worm_s3_retry_max_attempts", 10)
        except ImportError:
            from my_trader_pkg.env_utils import env_int

            _max_attempts = env_int("MT_AUDIT_WORM_S3_RETRY_MAX_ATTEMPTS", 10)
        _config = _BotoConfig(
            retries={
                "mode": "adaptive",
                "max_attempts": _max_attempts,
            },
            connect_timeout=10,
            read_timeout=60,
        )
        self._s3 = boto3.client("s3", config=_config)

    def upload(
        self, *, local_path: Path, object_key: str, retention_days: int, content_sha256: str
    ) -> None:
        retain_until = datetime.now(UTC) + timedelta(days=retention_days)
        with local_path.open("rb") as f:
            self._s3.put_object(
                Bucket=self._bucket,
                Key=object_key,
                Body=f,
                Metadata={"sha256": content_sha256},
                ObjectLockMode="COMPLIANCE",
                ObjectLockRetainUntilDate=retain_until,
            )
        logger.info(
            "[WORM/s3] s3://%s/%s 已锁定至 %s (retention=%d 天)",
            self._bucket,
            object_key,
            retain_until.isoformat(),
            retention_days,
        )

    def exists(self, object_key: str) -> bool:
        try:
            self._s3.head_object(Bucket=self._bucket, Key=object_key)
            return True
        except Exception:
            return False


class _AzureWormBackend(_WormBackend):
    """Azure Immutable Blob Storage."""

    def __init__(self, container: str) -> None:
        try:
            from azure.storage.blob import BlobServiceClient
        except ImportError as e:
            raise RuntimeError(f"[WORM/azure] azure-storage-blob 未安装: {e}") from e
        try:
            from my_trader_pkg.configs import get_config

            conn_str = get_config().get_str("audit.azure_connection_string", "").strip()
        except ImportError:
            conn_str = env_str("AZURE_STORAGE_CONNECTION_STRING", "").strip()
        if not conn_str:
            raise RuntimeError("[WORM/azure] 未配置 AZURE_STORAGE_CONNECTION_STRING")
        self._svc = BlobServiceClient.from_connection_string(conn_str)
        self._container = container

    def upload(
        self, *, local_path: Path, object_key: str, retention_days: int, content_sha256: str
    ) -> None:
        from azure.storage.blob import ImmutabilityPolicy

        retain_until = datetime.now(UTC) + timedelta(days=retention_days)
        policy = ImmutabilityPolicy(
            expiry_time=retain_until,
            policy_mode="Locked",
        )
        blob = self._svc.get_blob_client(container=self._container, blob=object_key)
        with local_path.open("rb") as f:
            blob.upload_blob(
                f,
                overwrite=False,
                metadata={"sha256": content_sha256},
                immutability_policy=policy,
            )
        logger.info(
            "[WORM/azure] %s/%s 已 immutability 至 %s (retention=%d 天)",
            self._container,
            object_key,
            retain_until.isoformat(),
            retention_days,
        )

    def exists(self, object_key: str) -> bool:
        try:
            blob = self._svc.get_blob_client(container=self._container, blob=object_key)
            return blob.exists()
        except Exception:
            return False


def _build_backend() -> _WormBackend:
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    backend = _wc.backend.strip().lower()
    if backend == "s3":
        bucket = _wc.s3_bucket.strip()
        if not bucket:
            raise RuntimeError("MT_WORM_BACKEND=s3 但 MT_WORM_S3_BUCKET 未设置")
        return _S3WormBackend(bucket)
    if backend == "azure":
        container = _wc.azure_container.strip()
        if not container:
            raise RuntimeError("MT_WORM_BACKEND=azure 但 MT_WORM_AZURE_CONTAINER 未设置")
        return _AzureWormBackend(container)

    # L-06 修复（2026-05-08）：生产模式（``MT_LIVE_TRADING_ALLOW=1``）下禁用
    # ``local`` 后端 —— 仅靠 ``os.chmod(0o444)`` 不构成真正的 immutability
    # root / 同 UID 进程仍可改写)，合规要求审计链不可篡改.
    # dev / 集成测试可显式 ``MT_WORM_ALLOW_LOCAL_IN_LIVE=1`` 临时绕过.
    # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
    _live = env_truthy_strict_one("MT_LIVE_TRADING_ALLOW")
    _allow_local = env_bool("MT_WORM_ALLOW_LOCAL_IN_LIVE")
    if _live and live_worm_required() and not _allow_local:
        raise RuntimeError(
            "[L-06] MT_LIVE_TRADING_ALLOW=1 下禁止使用 LocalWormBackend "
            "（chmod 0o444 不构成真正的 immutability，合规要求 S3 Object Lock "
            "或 Azure Immutable Blob）；请显式设置 MT_WORM_BACKEND=s3 / azure，"
            "或在受信测试环境设置 MT_WORM_ALLOW_LOCAL_IN_LIVE=1 临时绕过."
        )
    archive_dir = Path(_wc.local_dir).resolve()
    return _LocalWormBackend(archive_dir)


# ─────────────────────────────────────────────────────────────────────────────
# Worker 入口
# ─────────────────────────────────────────────────────────────────────────────


def _file_sha256(path: Path) -> str:
    from my_trader_pkg.common.audit import file_sha256

    return file_sha256(path)


def _build_object_key(date_str: str) -> str:
    from my_trader_pkg.common.audit import build_worm_object_key

    return build_worm_object_key(date_str)


def _gzip_chain_file(src: Path, dst: Path) -> None:
    """gzip 压缩 chain 文件（节省 WORM 存储成本）."""
    with src.open("rb") as fin, gzip.open(dst, "wb", compresslevel=6) as fout:
        for chunk in iter(lambda: fin.read(65536), b""):
            fout.write(chunk)


def _resolve_chain_paths() -> list[tuple[str, Path]]:
    """待推送的本地链文件列表: (object_suffix, path).

    1. 旧·订单/风控 ``audit_hash_chain.jsonl``
    2. 新·AI 决策 ``ai_decision_worm.jsonl`` (LocalWORMStore)
    """
    out: list[tuple[str, Path]] = []
    try:
        from my_trader_pkg.configs import get_config

        chain_path = Path(
            get_config().get_str("audit.worm_chain_file", "logs/audit_hash_chain.jsonl")
        )
    except ImportError:
        chain_path = Path(env_str("MT_AUDIT_WORM_CHAIN_FILE", "logs/audit_hash_chain.jsonl"))
    out.append(("hash_chain", chain_path))

    decision = env_str("MT_WORM_DECISION_FILE", "").strip()
    if decision:
        decision_path = Path(decision)
    else:
        worm_dir = env_str("MT_WORM_LOG_DIR", "").strip()
        if worm_dir:
            decision_path = Path(worm_dir) / "ai_decision_worm.jsonl"
        else:
            log_dir = env_str("MT_WEB_LOG_DIR", "").strip()
            if log_dir:
                decision_path = Path(log_dir) / "ai_decision_worm.jsonl"
            else:
                decision_path = Path("logs/ai_decision_worm.jsonl")
    out.append(("ai_decision", decision_path))
    return out


def _upload_one(
    *,
    backend: _WormBackend,
    local_path: Path,
    object_key: str,
    retention_days: int,
) -> bool:
    """gzip + 幂等上传单个文件. 文件不存在 → False; 已存在 key → True."""
    if not local_path.exists():
        logger.warning("[WORM] 本地文件不存在: %s, 跳过", local_path)
        return False
    if backend.exists(object_key):
        logger.info("[WORM] 已存在 %s，跳过（幂等）", object_key)
        return True

    import tempfile

    with tempfile.NamedTemporaryFile(suffix=".jsonl.gz", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        _gzip_chain_file(local_path, tmp_path)
        sha256 = _file_sha256(tmp_path)
        try:
            from my_trader_pkg.common.retry import RetryPolicy, retry_call

            policy = RetryPolicy(
                max_attempts=3, base_delay=2.0, backoff_factor=2.0, max_delay=30.0, jitter=True
            )
            retry_call(
                lambda: backend.upload(
                    local_path=tmp_path,
                    object_key=object_key,
                    retention_days=retention_days,
                    content_sha256=sha256,
                ),
                policy,
            )
        except Exception as e:
            logger.exception("[WORM] 推送失败 (3 次重试后) key=%s: %s", object_key, e)
            return False
        logger.info(
            "[WORM] 推送完成 key=%s sha256=%s retention=%d path=%s",
            object_key,
            sha256[:16],
            retention_days,
            local_path,
        )
        return True
    finally:
        with contextlib.suppress(Exception):
            tmp_path.unlink()


def run_once(target_date: datetime | None = None) -> bool:
    """推送 ``target_date``（默认昨日 UTC+8）的链文件到 WORM 后端.

    Returns
    -------
    bool
        True 表示**至少一条**链推送成功（或已存在跳过）；全失败则 False.

    覆盖
    ----
    - ``audit_hash_chain.jsonl`` (订单/风控哈希链)
    - ``ai_decision_worm.jsonl`` (AI LocalWORMStore 决策链)
    """
    if target_date is None:
        target_date = datetime.now(CN_TZ) - timedelta(days=1)
    date_str = target_date.strftime("%Y-%m-%d")
    backend = _build_backend()
    from my_trader_pkg.common.config_constants import get_worm_config

    retention_days = get_worm_config().retention_days
    prefix = env_str("MT_WORM_OBJECT_PREFIX", "audit/huaxin/").rstrip("/") + "/"

    any_ok = False
    for kind, path in _resolve_chain_paths():
        object_key = f"{prefix}{kind}/{date_str}.jsonl.gz"
        # 旧 key 兼容: hash_chain 仍走 build_worm_object_key
        if kind == "hash_chain":
            object_key = _build_object_key(date_str)
        ok = _upload_one(
            backend=backend,
            local_path=path,
            object_key=object_key,
            retention_days=retention_days,
        )
        any_ok = any_ok or ok
    return any_ok


def run_forever() -> None:
    """长驻 daemon：每日 ``MT_WORM_CRON_HOUR_UTC8`` 触发 run_once.

    生产部署推荐 本机进程 timer 调 ``run_once``；本入口用于 dev/test 或不便用
    系统调度时.
    """
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    target_hm = _wc.cron_hour_utc8.strip()
    try:
        hh, mm = map(int, target_hm.split(":"))
    except Exception:
        hh, mm = 0, 30
    tz = CN_TZ
    logger.info("[WORM] daemon 启动，每日 %02d:%02d (UTC+8) 触发推送", hh, mm)
    while True:
        now = datetime.now(tz)
        target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        sleep_sec = max(60.0, (target - now).total_seconds())
        logger.debug("[WORM] daemon 睡眠 %.0fs 至 %s", sleep_sec, target.isoformat())
        time.sleep(sleep_sec)
        try:
            run_once()
        except Exception:
            logger.exception("[WORM] run_once 异常 (daemon 继续)")


def main() -> int:
    """CLI 入口：``python -m audit_worm_uploader [--once|--forever]``."""
    import argparse

    p = argparse.ArgumentParser(description="审计哈希链 WORM 推送 worker")
    p.add_argument("--once", action="store_true", help="单次推送昨日链文件")
    p.add_argument("--forever", action="store_true", help="长驻 daemon")
    p.add_argument("--date", type=str, default=None, help="指定推送日期 YYYY-MM-DD（仅 --once）")
    args = p.parse_args()

    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(name)s %(levelname)s %(message)s", datefmt=None
    )

    if args.forever:
        run_forever()
        return 0
    target = None
    if args.date:
        target = datetime.strptime(args.date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    return 0 if run_once(target) else 1


if __name__ == "__main__":
    raise SystemExit(main())
