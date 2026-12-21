"""收尾 G（2026-05-08）：审计哈希链 WORM 副本对比 verifier.

完成"WORM 推送 + 自动 verifier"安全闭环：

1. ``audit_worm_uploader`` 每日把本地 ``audit_hash_chain.jsonl`` 推送到 WORM；
2. 本模块定期下载 WORM 副本，与本地链文件做 byte-level diff + hash 链验证；
3. 发现以下任一异常立即触发 critical 告警：
   - 本地链 hash 验证失败（``AuditHashChain.verify`` 返回 violations）→ 运维篡改本地链
   - WORM 副本 hash 验证失败 → 上传被破坏（不应发生，因 WORM 不可写）
   - 本地与 WORM 字节不一致 → 本地链被运维改写但未同步推 WORM
   - WORM 副本缺失（应推送日期对应 key 不存在）→ uploader worker 故障

部署：
- 或长驻 daemon：``run_forever()`` + cron 表达式

环境变量
--------
- ``MT_WORM_VERIFIER_INTERVAL_MIN``：检查间隔（分钟，默认 60）
- ``MT_WORM_VERIFIER_ALERT_WEBHOOK``：告警 webhook URL（可选）
- 复用 ``audit_worm_uploader`` 的所有 ``MT_WORM_*`` 配置
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import logging
import os
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


def _file_sha256(path: Path) -> str:
    from my_trader_pkg.common.audit import file_sha256

    return file_sha256(path)


def _bytes_sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _build_object_key(date_str: str) -> str:
    from my_trader_pkg.common.audit import build_worm_object_key

    return build_worm_object_key(date_str)


# ─────────────────────────────────────────────────────────────────────────────
# Backend 下载抽象
# ─────────────────────────────────────────────────────────────────────────────


def _download_from_worm(object_key: str, target: Path) -> bool:
    """从 WORM 后端下载到 target；成功 True，失败 False."""
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    backend = _wc.backend.strip().lower()
    try:
        if backend == "s3":
            return _download_s3(object_key, target)
        if backend == "azure":
            return _download_azure(object_key, target)
        return _download_local(object_key, target)
    except Exception as e:
        logger.exception(
            "[verifier] 下载 WORM 副本失败 backend=%s key=%s: %s", backend, object_key, e
        )
        return False


def _download_s3(object_key: str, target: Path) -> bool:
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    bucket = _wc.s3_bucket.strip()
    if not bucket:
        logger.error("[verifier/s3] MT_WORM_S3_BUCKET 未配置")
        return False
    try:
        import boto3
    except ImportError:
        logger.error("[verifier/s3] boto3 未安装")
        return False
    s3 = boto3.client("s3")
    try:
        s3.download_file(bucket, object_key, str(target))
        return True
    except Exception as e:
        logger.warning("[verifier/s3] download 失败 %s/%s: %s", bucket, object_key, e)
        return False


def _download_azure(object_key: str, target: Path) -> bool:
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    container = _wc.azure_container.strip()
    try:
        from my_trader_pkg.configs import get_config

        conn_str = get_config().get_str("audit.azure_connection_string", "").strip()
    except ImportError:
        conn_str = env_str("AZURE_STORAGE_CONNECTION_STRING", "").strip()
    if not container or not conn_str:
        return False
    try:
        from azure.storage.blob import BlobServiceClient
    except ImportError:
        return False
    svc = BlobServiceClient.from_connection_string(conn_str)
    blob = svc.get_blob_client(container=container, blob=object_key)
    try:
        with target.open("wb") as f:
            f.write(blob.download_blob().readall())
        return True
    except Exception as e:
        logger.warning("[verifier/azure] download 失败 %s: %s", object_key, e)
        return False


def _download_local(object_key: str, target: Path) -> bool:
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    archive_dir = Path(_wc.local_dir).resolve()
    src = archive_dir / object_key.replace("/", os.sep)
    if not src.exists():
        return False
    import shutil

    shutil.copyfile(src, target)
    return True


# ─────────────────────────────────────────────────────────────────────────────
# Verifier 核心
# ─────────────────────────────────────────────────────────────────────────────


def _alert_critical(reason: str, detail: dict[str, Any]) -> None:
    """触发 critical 告警 — 走可选 webhook + logger.critical.

    AW-10（告警接线审计 2026-09-16）：移除对 metric_helper.inc_dlq_size 的
    误用 —— hx_huaxin_dlq_size 是「DLQ 当前积压」gauge（现由 event_dlq
    状态转移幂等同步），审计蠕虫把它当告警计数器 +1 会污染真实积压读数。
    """
    logger.critical("[verifier] CRITICAL: %s detail=%s", reason, detail)
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    webhook = _wc.verifier_alert_webhook.strip()
    if webhook:
        try:
            import json as _json
            import urllib.request

            body = _json.dumps(
                {
                    "severity": "critical",
                    "source": "audit_worm_verifier",
                    "reason": reason,
                    "detail": detail,
                    "ts": datetime.now(CN_TZ).isoformat(),
                },
                allow_nan=False,
            ).encode("utf-8")
            req = urllib.request.Request(
                webhook, data=body, headers={"Content-Type": "application/json"}
            )
            urllib.request.urlopen(req, timeout=5)
        except Exception:
            logger.exception("[verifier] webhook 推送失败")


def verify_local_chain_only() -> tuple[bool, list[str]]:
    """仅验证本地链文件 hash 完整性（不下载 WORM）.

    Returns
    -------
    (ok, violations)：失败返回所有违规明细.
    """
    from my_trader_pkg.common.config_constants import get_worm_config
    from my_trader_pkg.common.security_hardening import AuditHashChain

    _wc = get_worm_config()
    chain_path = Path(_wc.chain_file)
    if not chain_path.exists():
        return False, [f"本地链文件不存在: {chain_path}"]
    return AuditHashChain.verify(chain_path)


def verify_against_worm(target_date: datetime | None = None) -> dict[str, Any]:
    """下载 ``target_date`` 的 WORM 副本与本地链对比.

    流程：
      1. 验证本地链 hash 完整性（``AuditHashChain.verify``）；
      2. 下载 WORM 副本（gzip 压缩）到临时文件；
      3. gunzip 解开 → 与本地链 byte-level diff（仅对比 target_date 当天行段）；
      4. 用 ``AuditHashChain.verify`` 验证 WORM 副本独立完整性；
      5. 任一失败触发 ``_alert_critical``.

    Returns
    -------
    dict
        ``{"ok": bool, "checks": [...], "violations": [...]}``
    """
    from my_trader_pkg.common.security_hardening import AuditHashChain

    if target_date is None:
        target_date = datetime.now(CN_TZ) - timedelta(days=1)
    date_str = target_date.strftime("%Y-%m-%d")
    object_key = _build_object_key(date_str)

    result: dict[str, Any] = {"ok": True, "date": date_str, "checks": [], "violations": []}

    # 1. 本地链验证
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc_v = get_worm_config()
    chain_path = Path(_wc_v.chain_file)
    # IND-06 (独立审计 #6874): 跨步骤状态用**局部变量**传递，不塞进 result ——
    # AUD-03 原实现写 result["_local_chain_missing"] 靠步骤 4 的 pop 清除，但步骤 2
    # 「WORM 下载失败」分支 return result **先于** pop ⇒ 内部标记随审计结果外泄
    # （该 result 会被上报/序列化/落盘）。
    local_chain_missing = False
    if chain_path.exists():
        local_ok, local_vio = AuditHashChain.verify(chain_path)
        result["checks"].append(("local_chain_hash", local_ok))
        if not local_ok:
            result["ok"] = False
            result["violations"].extend([f"local: {v}" for v in local_vio])
            _alert_critical("本地链 hash 验证失败", {"violations": local_vio[:5]})
    else:
        # AUD-03 (anchor-wave3): 本地链缺失不再是「仅记 check 不判败」——
        # 整文件删除是最彻底的篡改形态, WORM 副本存在时原实现直接跳过比对
        # 返回 ok=True（防篡改闭环 fail-open）, 与 verify_local_chain_only
        # （缺失即 False）口径自相矛盾。分型: 本地缺 + WORM 在 = critical;
        # 两者皆缺（新部署首日）= WORM 缺失告警已有, 不双发。
        result["checks"].append(("local_chain_hash", "missing"))
        local_chain_missing = True

    # 2. 下载 WORM 副本
    import tempfile

    with tempfile.NamedTemporaryFile(suffix=".jsonl.gz", delete=False) as tmp_gz:
        tmp_gz_path = Path(tmp_gz.name)
    try:
        downloaded = _download_from_worm(object_key, tmp_gz_path)
        result["checks"].append(("worm_download", downloaded))
        if not downloaded:
            result["ok"] = False
            result["violations"].append(f"WORM 副本缺失: {object_key}")
            _alert_critical("WORM 副本缺失", {"object_key": object_key})
            return result

        # 3. gunzip 解 + 验证副本完整性
        with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as tmp_jsonl:
            tmp_jsonl_path = Path(tmp_jsonl.name)
        try:
            with gzip.open(tmp_gz_path, "rb") as gz_in, tmp_jsonl_path.open("wb") as out:
                while True:
                    chunk = gz_in.read(65536)
                    if not chunk:
                        break
                    out.write(chunk)

            worm_ok, worm_vio = AuditHashChain.verify(tmp_jsonl_path)
            result["checks"].append(("worm_chain_hash", worm_ok))
            if not worm_ok:
                result["ok"] = False
                result["violations"].extend([f"worm: {v}" for v in worm_vio])
                _alert_critical(
                    "WORM 副本 hash 验证失败（不应发生）",
                    {"violations": worm_vio[:5], "object_key": object_key},
                )

            # 4. 本地 vs WORM 内容比对（subset：WORM 应是本地的某个时间快照）
            if local_chain_missing:
                # AUD-03: 本地链缺失但 WORM 副本可下载 —— 疑似本地链被删除,
                # fail-closed 置败并 critical（不再静默放行）。
                result["ok"] = False
                result["violations"].append(
                    "本地链文件缺失但 WORM 副本存在 —— 疑似本地链被整文件删除（最彻底篡改形态）"
                )
                _alert_critical(
                    "本地链文件缺失但 WORM 副本存在（疑似删除）",
                    {"object_key": object_key},
                )
            elif chain_path.exists():
                worm_bytes = tmp_jsonl_path.read_bytes()
                local_bytes = chain_path.read_bytes()
                # WORM 是当时推送时的快照；本地可能继续追加新行.
                # 比对：worm 是 local 的前缀（startswith） → OK
                # 否则可能本地被截断/篡改
                is_prefix = local_bytes.startswith(worm_bytes)
                result["checks"].append(("worm_is_prefix_of_local", is_prefix))
                if not is_prefix:
                    result["ok"] = False
                    diff_pos = next(
                        (
                            i
                            for i in range(min(len(worm_bytes), len(local_bytes)))
                            if worm_bytes[i] != local_bytes[i]
                        ),
                        min(len(worm_bytes), len(local_bytes)),
                    )
                    result["violations"].append(
                        f"WORM 副本不是本地链前缀（diff at byte {diff_pos}） — 本地可能被篡改"
                    )
                    _alert_critical(
                        "本地链与 WORM 副本不一致",
                        {
                            "object_key": object_key,
                            "local_sha": _bytes_sha256(local_bytes)[:16],
                            "worm_sha": _bytes_sha256(worm_bytes)[:16],
                            "first_diff_byte": diff_pos,
                        },
                    )
        finally:
            with contextlib.suppress(Exception):
                tmp_jsonl_path.unlink()
    finally:
        with contextlib.suppress(Exception):
            tmp_gz_path.unlink()

    return result


def run_once(target_date: datetime | None = None) -> int:
    """单次 verify；返回 exit code（0=ok, 1=有违规）."""
    r = verify_against_worm(target_date)
    logger.info("[verifier] verify done: %s", r)
    return 0 if r["ok"] else 1


def run_forever() -> None:
    """长驻 daemon：每 ``MT_WORM_VERIFIER_INTERVAL_MIN`` 分钟触发一次."""
    from my_trader_pkg.common.config_constants import get_worm_config

    _wc = get_worm_config()
    interval_min = _wc.verifier_interval_min
    logger.info("[verifier] daemon 启动，每 %d 分钟检查一次", interval_min)
    while True:
        try:
            run_once()
        except Exception:
            logger.exception("[verifier] run_once 异常 (daemon 继续)")
        time.sleep(interval_min * 60)


def main() -> int:
    import argparse

    p = argparse.ArgumentParser(description="审计哈希链 WORM 副本 verifier")
    p.add_argument("--once", action="store_true", help="单次验证")
    p.add_argument("--forever", action="store_true", help="长驻 daemon")
    p.add_argument("--date", type=str, default=None, help="指定日期 YYYY-MM-DD")
    p.add_argument("--local-only", action="store_true", help="仅验证本地链 hash（不下载 WORM）")
    args = p.parse_args()

    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(name)s %(levelname)s %(message)s", datefmt=None
    )

    if args.local_only:
        ok, vio = verify_local_chain_only()
        print(f"local_chain_ok={ok}, violations={vio}")
        return 0 if ok else 1
    if args.forever:
        run_forever()
        return 0
    target = None
    if args.date:
        target = datetime.strptime(args.date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    return run_once(target)


if __name__ == "__main__":
    raise SystemExit(main())
