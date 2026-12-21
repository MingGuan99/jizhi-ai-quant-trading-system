"""终端引导支撑：首启凭证（JWT secret / admin 初始密码）+ 单实例锁 + 安装后补跑。

另含 ``run_install_catchup_async``：首启后台补跑被覆盖安装打断的 intel 批
（2026-12-03 ``afterclose`` 事故；幂等与判定在 ``scripts/install_batch_guard.py``）。

为什么独立成模块（根因，非审美）
--------------------------------
棘轮 `python_large_files` 以 **>1000 行** 为大文件阈值，`run_xtquant_launcher.py` 实测
1197 行、超阈 197 行。本次**不做「删注释凑行数」**（那是绕过），而是把**一个连贯职责**
整块搬走：发行终端**首启引导**（凭证落盘 + 首启提示 + 单实例锁及其接管窗口）。搬出后
`run_xtquant_launcher.py` 只剩「拉起四进程 + 信号/锁收尾」主线。

兼容面（零改调用点）
--------------------
`run_xtquant_launcher` 仍**重导出**本模块全部相关名 —— 既有测试经
``launcher._acquire_single_instance_lock()`` / ``launcher._SINGLE_INSTANCE_LOCK_NAME`` /
``launcher._load_or_create_web_credentials()`` / ``launcher._write_first_run_hint()``
访问（`tests/test_launcher_single_instance_r10.py`、`tests/test_audit24h_clearance_20260922.py`、
`tests/audit_regression/test_audit_trust_boundary_20260915.py`），故入口必须保持。
logger 名沿用 `run_xtquant_launcher`（日志过滤与断言口径不变）。
"""

from __future__ import annotations

import atexit
import contextlib
import json
import logging
import os
import secrets
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common import singleflight
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger("run_xtquant_launcher")


class CredentialPersistError(RuntimeError):
    """首启凭证（credentials.env）落盘失败（P1-17/O-6 fail-closed，2026-10-24）。

    credentials.env（JWT secret / admin 初始密码）是 must_change 之外的第二类安全
    引导工件：目录创建 / 凭证锁创建 / 凭证写盘三站任一失败若被吞掉，凭据只注入
    本次进程 env 即对客服务，且 ``ensure_must_change``（位于写入之后）被整体跳过
    ⇒ 无 must_change 标记 ⇒ #9337 已关闭的「预设凭据永久免强制改密」经兄弟分支
    仍可达。故三站失败**上抛**由 launcher 拒绝启动（下次启动重试写入；Web 进程
    从未起，不存在无标记登录窗口）。RuntimeError 子类且非 OSError ⇒ 不会被本
    模块的 ``except OSError`` 兜底段吞掉，也与 ``MustChangeWriteError`` 分名
    （两类工件、两条上抛路径，不混用同一异常）。
    """


def _terminal_config_dir() -> Path:
    """发行终端凭证目录（用户可写）。

    Program Files 安装目录非管理员不可写（IPC 密钥文件/运行时数据落点问题同源），
    凭证一律放用户目录。

    落点权威已抽到 ``common.runtime_paths.terminal_state_root``（R9-A-1）：
    批次计划任务链不经过本 launcher，两侧必须同源，否则批次写用户目录、
    Web 读安装目录 ⇒ 前端股票池恒空。本函数只保留为**模块内既有调用点的别名**，
    不再自带第二份解析逻辑。
    """
    from my_trader_pkg.common.runtime_paths import terminal_state_root

    return terminal_state_root()


def _desktop_dir() -> Path | None:
    """解析用户桌面目录（Windows 已知文件夹；失败回退 ~/Desktop）。"""
    if sys.platform == "win32":
        try:
            import ctypes

            buf = ctypes.create_unicode_buffer(300)
            if ctypes.windll.shell32.SHGetFolderPathW(None, 0x0010, None, 0, buf) == 0:
                return Path(buf.value)
        except Exception:
            logger.warning("解析桌面目录失败（SHGetFolderPathW），回退 ~/Desktop", exc_info=True)
    fallback = Path.home() / "Desktop"
    return fallback if fallback.is_dir() else None


_PACKAGED_DEFAULT_CREDS_NAME = "release_default_credentials.json"
#: 首启登录信息 / 凭证 / 改密状态的文件名（首启提示两种机器状态分支共用同一份字面量）。
FIRST_RUN_HINT_NAME = "首启登录信息.txt"
CREDENTIALS_FILE_NAME = "credentials.env"
AUTH_STATE_FILE_NAME = "auth_state.json"


def _packaged_credentials_file() -> Path:
    """包内预设凭证文件（发行包由 `scripts/build_installer.ps1` 写出）。

    **落点必须与源码烙印 `release_source_commit.json` 同目录**（`my_trader_pkg/`）——
    原因：`web_frontend/src-tauri/tauri.conf.json` 的 `bundle.resources` 是**显式白名单**
    （`resources/app/my_trader_pkg/**/*.json` 在列，`resources/app/*.json` **不在**），
    放包根会**静默不进包**（装机后读不到 ⇒ 又退回随机密码，客户照样进不去）。
    抽成独立函数只为**测试可注入临时路径**，生产路径不支持 env 覆盖。
    """
    return Path(__file__).resolve().parent / _PACKAGED_DEFAULT_CREDS_NAME


def _packaged_default_admin_password() -> str:
    """读包内预设的 admin 密码；无预设/不可用 → 返回空串（调用方回退随机生成）。

    2026-10-01 用户裁决：发行版不再「每台机器各自随机、要客户去翻本机文件」——
    改为**每版包预设一个 admin 密码**（出包脚本生成，交付人转发给客户，装上即可登录）。
    源码直跑 / 开发形态没有该文件 ⇒ 原「随机生成」行为不变。
    """
    f = _packaged_credentials_file()
    try:
        if not f.is_file():
            return ""
        # utf-8-sig：兼容 PowerShell 5.1 `Set-Content -Encoding UTF8` 会写 BOM 的形态
        # （带 BOM 时用纯 utf-8 解码会把 \ufeff 留在串首 ⇒ json.loads 直接抛）。
        data = json.loads(f.read_text(encoding="utf-8-sig"))
        pw = str(data.get("admin_password") or "").strip()
        if len(pw) >= 12:
            return pw
        logger.warning("包内预设凭证强度不足（<12 字符），忽略并回退随机生成: %s", f)
    except (OSError, ValueError) as e:
        logger.warning("读取包内预设凭证失败（回退随机生成）: %s", e)
    return ""


def _needs_preset_realign(creds: dict[str, str], preset_password: str) -> bool:
    """本机缓存密码是否**必须**被包内预设覆盖（2026-10-01 裁决的二阶要求）。

    交付方给出的那组密码必须**始终可用**：本机缓存里若是别的密码（旧版随机生成、
    或上一版包留下的另一组），一律判「陈旧 ⇒ 需对齐」。无预设（源码直跑/开发形态）
    恒为 False，保持原「复用本机凭证」语义不变。
    """
    return bool(preset_password) and creds.get("ADMIN_PASSWORD") != preset_password


def _announce_preset_withheld_on_changed_machine(state_dir: Path) -> None:
    """已改密机器 + 本版包带预设时，把「预设不生效」抬成启动期可见提示。

    2026-12-02 1.0.76 安装态现场：包内 ``release_default_credentials.json`` 写的是
    ``admin/<预设>``，《登录凭证.txt》声称「装上即可用、升级会自动对齐」，但终端配置
    根由 ``MT_TASK_STATE_ROOT`` 解析为 ``D:\\mynautilustrader-state``（不是文档写的
    ``%LOCALAPPDATA%\\hx-terminal``），该根下旧 ``auth_state.json`` 让这里判
    ``changed=True`` ⇒ 按 P1-27 不做预设对齐、``credentials.env`` 不落
    ``ADMIN_PASSWORD`` ⇒ 包内密码登录 401，而本版没有改密界面；现场只有删除
    ``auth_state.json`` 才恢复（删 ``credentials.env`` 无效）。

    本函数只补**可见性**，不触碰密码学判据：不改重置语义、不改 ``changed`` 分支。
    路径用实际解析值（``terminal_state_root()``），避免再让客户按文档里的错路径操作。
    每次启动都打印一行 —— 该形态是稳态的，只在启动期说一次，不刷日志轮次。
    """
    auth_state = state_dir / "auth_state.json"
    message = (
        f"本机曾改密，安装包预设密码不生效；如需恢复请删除 {auth_state} 后重启终端"
        "（删除后已登录会话失效，需重新登录）"
    )
    logger.warning("%s", message)
    print(f"  [登录提示] {message}", flush=True)


def _load_or_create_web_credentials() -> dict[str, str]:
    """发行终端首启凭证（幂等）：JWT secret + admin 初始密码，持久于用户目录。

    - 已存在且完整 → 复用（重启后登录会话/密码不变）；
    - 缺失/损坏 → 重新生成并落盘 + 写「首启登录信息」提示文件到同一用户私有目录
      （R10-B-4 方案 C 起**不再落桌面**，见 `_write_first_run_hint`）；
    - 落盘失败（目录创建/凭证锁创建/凭证写盘任一站）→ 上抛 `CredentialPersistError`
      终止启动（P1-17/O-6 fail-closed，2026-10-24：与 #9337 的 must_change 写失败
      同判据——静默放行 = 预设凭据在无 must_change 标记下对客服务）；下次启动
      重试写入。提示文件写失败是 UX 副本，维持告警继续（见 `_write_first_run_hint`）。
    IPC 密钥不持久化：每次启动随机注入，不留盘。
    """
    creds_file = _terminal_config_dir() / "credentials.env"
    creds: dict[str, str] = {}
    try:
        if creds_file.is_file():
            for line in creds_file.read_text(encoding="utf-8").splitlines():
                key, _, value = line.partition("=")
                if key.strip() and value.strip():
                    creds[key.strip()] = value.strip()
    except OSError as e:
        logger.warning("读取发行终端凭证文件失败 (%s)，将重新生成", e)
        creds = {}

    from my_trader_pkg import terminal_auth_state

    # P1-27（审计 C-2 fail-closed）：状态文件**存在但损坏/版本不符**时，绝不得回落
    # 「空状态 → 按包内预设重新生成明文密码 + 重写提示文件」；保留盘上现状并告警，
    # 登录侧会拒绝并指引删除 auth_state.json 重走首启。
    _state_dir = _terminal_config_dir()
    _integrity = terminal_auth_state.state_integrity(_state_dir)
    if _integrity == terminal_auth_state.INTEGRITY_CORRUPT:
        logger.critical(
            "首启改密状态损坏或版本不兼容，拒绝按预设重新生成凭据（fail-closed）；"
            "请删除 %s 后重启终端以重走首启流程",
            _state_dir / "auth_state.json",
        )
        print()
        print("=" * 60)
        print("  首启改密状态文件损坏，已停止自动恢复（防止初始密码重新生效）。")
        print(f"  请删除以下文件后重启终端：{_state_dir / 'auth_state.json'}")
        print("=" * 60)
        print()
        return creds

    # P1-27：客户已改密后 credentials.env 不再保留明文密码行，此时只需 JWT_SECRET 即可复用
    # 成品（新密码哈希在 auth_state.json，由 web 进程读取并覆盖 MT_ADMIN_PASSWORD）。
    changed = _integrity == terminal_auth_state.INTEGRITY_OK and (
        terminal_auth_state.has_changed_password(_state_dir)
    )
    required = ("JWT_SECRET",) if changed else ("JWT_SECRET", "ADMIN_PASSWORD")
    # 2026-10-01 裁决的二阶要求：**交付方给出的那组密码必须始终可用**。若本机缓存是旧随机
    # 密码（老版本装的机器、或上一版包留下的），而本版包带预设 ⇒ 不能直接复用缓存，
    # 否则「装上用我给你的密码登录」当场失效。此情形落到下面的加锁写入路径，把密码对齐成
    # 包内预设（JWT_SECRET 一并重生成 ⇒ 已登录会话需重登一次，可接受）。
    # P1-27：已改密的机器**不**做预设对齐（否则会把客户新密码重置回交付预设）。
    packaged_preset = _packaged_default_admin_password()
    preset_password = "" if changed else packaged_preset
    if changed and packaged_preset:
        # 交付方给的密码在本机不生效，必须让客户/运维在启动期就看到真实恢复路径
        # （现场按旧文档删 credentials.env 无效，见函数 docstring）。
        _announce_preset_withheld_on_changed_machine(_state_dir)
    if all(creds.get(k) for k in required) and not _needs_preset_realign(creds, preset_password):
        if not changed:
            # 升级路径：老客户已有完整凭据但无 auth_state ⇒ 标记首登必须改密。
            # P1-27 fail-closed（2026-10-22）：写失败上抛 MustChangeWriteError 终止启动。
            terminal_auth_state.ensure_must_change(_terminal_config_dir())
        return creds

    import secrets as _secrets

    # 发行包预设优先（2026-10-01 用户裁决：交付人拿到账号密码直接转发给客户）；
    # 无预设（源码直跑/开发形态）才随机 —— JWT secret 始终本机随机，不随包共享。
    if changed:
        # 已改密机器：auth_state 有哈希，credentials.env 不再落任何明文密码行。
        creds = {"JWT_SECRET": _secrets.token_urlsafe(32)}
    else:
        creds = {
            "JWT_SECRET": _secrets.token_urlsafe(32),
            "ADMIN_PASSWORD": preset_password or _secrets.token_urlsafe(12),
        }
    payload_text = "".join(f"{k}={v}\n" for k, v in creds.items())
    # LV-B2-01 (2026-09-16 并发与判活专项): O_EXCL 生成闸 —— 双 launcher 并发
    # 首启 (双击 / 拉起任务与 watchdog 补跑交叠) 时串行化凭证生成: 原实现
    # check-then-create 无锁 + 固定 tmp 名, 后写者覆盖会使前实例 env 与盘上凭证
    # 永久分歧 (重启后密码突变)。对手持闸时等待后重读其成品; 崩溃残留的陈旧
    # 锁 (生成中途被杀) 按龄闸接管 (盲审 3#: 否则锁永久残留 → 密码逐启动轮换)。
    lock_file = creds_file.with_suffix(".lock")
    # LV-B2-01 顺序修正 (2026-09-17): 锁文件与凭证同处一目录 —— mkdir 必须
    # **早于** os.open。原实现把 mkdir 排在拿锁之后的 else 分支里, 形成
    # 「要拿锁须先有目录, 建目录却在拿到锁之后」的死结: 首启(%LOCALAPPDATA%\
    # hx-terminal 尚不存在)时 os.open 抛 FileNotFoundError, 被下方
    # `except OSError` 吞成「仅注入进程 env」→ 凭证永不落盘、桌面提示不写
    # → 密码逐启动轮换, 与 docstring「首启生成、重启复用(密码不变)」契约相悖。
    # 门禁实证: pytest-5y 两条 —— idempotent 二次调用 JWT/ADMIN 两键全变;
    # regenerates_on_corrupt 测试自身 write_text 报 FileNotFoundError(同一根因)。
    try:
        _terminal_config_dir().mkdir(parents=True, exist_ok=True)
    except OSError as e:
        # P1-17/O-6 fail-closed（2026-10-24）：目录建不出来（磁盘满/ACL/杀软）⇒ 凭证
        # 必不落盘且 ensure_must_change 不可达，静默放行等于预设凭据无标记对客服务
        # （同 #9337 判据）。上抛由 launcher 终止启动，下次启动重试。
        logger.critical(
            "发行终端凭证目录创建失败 (%s)：凭证无法落盘，已停止启动；"
            "请检查磁盘空间与目录权限后重启终端重试",
            e,
        )
        raise CredentialPersistError(f"发行终端凭证目录创建失败，已终止启动: {e}") from e
    for _attempt in range(3):
        try:
            fd = os.open(lock_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            try:
                if time.time() - lock_file.stat().st_mtime > 30.0:
                    with contextlib.suppress(OSError):
                        lock_file.unlink()
                    continue
            except OSError as e:
                # 棘轮清偿: 龄闸 stat 失败留痕后再等待 (不裸吞)
                logger.debug("凭证锁龄闸 stat 失败: %s", e)
            time.sleep(0.2)
            try:
                if creds_file.is_file():
                    merged = dict(creds)
                    for line in creds_file.read_text(encoding="utf-8").splitlines():
                        key, _, value = line.partition("=")
                        if key.strip() and value.strip():
                            merged[key.strip()] = value.strip()
                    if all(merged.get(k) for k in required) and not _needs_preset_realign(
                        merged, preset_password
                    ):
                        return merged
            except OSError as e:
                # 棘轮清偿: 读成品失败留痕后再等下一轮 (不裸吞)
                logger.debug("等待凭证锁期间读取成品失败: %s", e)
            continue
        except OSError as e:
            # P1-17/O-6 fail-closed（2026-10-24）：锁建不出来（杀软占用等，非竞争）
            # 与目录不可写同族——凭证不落盘即放行 ⇒ launcher 仍带引导密码起 web、
            # must_change 标记缺失。上抛终止启动。FileExistsError 竞争分支（上方
            # 龄闸接管）不受影响。
            logger.critical(
                "发行终端首启凭证锁创建失败 (%s)：凭证无法落盘，已停止启动；"
                "请检查磁盘空间与目录权限后重启终端重试",
                e,
            )
            raise CredentialPersistError(f"发行终端首启凭证锁创建失败，已终止启动: {e}") from e
        try:
            if creds_file.is_file():
                # 锁内复核: 对手已在前一轮生成完毕 → 重读成品
                merged = dict(creds)
                for line in creds_file.read_text(encoding="utf-8").splitlines():
                    key, _, value = line.partition("=")
                    if key.strip() and value.strip():
                        merged[key.strip()] = value.strip()
                if all(merged.get(k) for k in required) and not _needs_preset_realign(
                    merged, preset_password
                ):
                    return merged
                # 盲审 3#: 文件在但不完整 (缺键/空值/垃圾行) 时**必须覆盖修复** ——
                # 否则每次启动重新生成新密码, 与 docstring「缺失/损坏 → 重新生成
                # 并落盘」契约违背且密码逐启动轮换。
                # 2026-10-01 追加：**完整但与本版预设不一致**同样走覆盖修复（对齐交付方给的密码）。
                logger.warning("发行终端凭证文件不完整或与本版预设不一致, 覆盖修复: %s", creds_file)
            _terminal_config_dir().mkdir(parents=True, exist_ok=True)
            from my_trader_pkg.common.atomic_io import atomic_write_text

            atomic_write_text(creds_file, payload_text)
            if not changed:
                # P1-27 fail-closed（2026-10-22）：写失败上抛 MustChangeWriteError（非
                # OSError，穿透下方兜底段）终止启动——凭据已落盘而标记缺失时 Web 进程
                # 不得起；下次启动走上方升级路径重试写入。提示文件随异常跳过写入。
                terminal_auth_state.ensure_must_change(_terminal_config_dir())
                _write_first_run_hint(creds["ADMIN_PASSWORD"], preset=bool(preset_password))
            logger.info("发行终端首启凭证已生成: %s", creds_file)
        except OSError as e:
            # P1-17/O-6 fail-closed（2026-10-24）：与 #9337 同型收口——同一台坏盘
            # 机器，auth_state 写失败已终止启动，credentials.env 写失败不得仍照常
            # 起 web（本站放行时 ensure_must_change 位于写入之后被整体跳过）。
            # ensure_must_change 抛的 MustChangeWriteError 是 RuntimeError，不经本
            # 段，保持其原有穿透路径不变。
            logger.critical(
                "发行终端首启凭证落盘失败 (%s)：已停止启动；请检查磁盘空间与目录权限后重启终端重试",
                e,
            )
            raise CredentialPersistError(f"发行终端首启凭证落盘失败，已终止启动: {e}") from e
        finally:
            with contextlib.suppress(OSError):
                os.close(fd)
            with contextlib.suppress(OSError):
                lock_file.unlink()
        return creds
    # O-6 循环耗尽收口（2026-10-24 24h 审计）：竞争分支仅 3 轮×0.2s，远短于 30s
    # 龄闸——「对手持新鲜锁死亡」时龄闸永远等不到、成品永不可读，耗尽后返回未
    # 落盘内存凭证并跳过 ensure_must_change，正是三站 fail-closed 判据要消灭的
    # 「凭证不落盘即放行 ⇒ 预设凭据无 must_change 标记对客服务」。上抛终止启动；
    # 对手成品稍后落盘、或锁龄过 30s 被龄闸摘除后，下次启动即恢复。
    logger.critical(
        "发行终端首启凭证锁 3 轮竞争全部失败（锁被并发实例持有且未见成品）："
        "凭证未落盘，已停止启动；请稍候重启重试，若持续失败请检查 %s",
        lock_file,
    )
    raise CredentialPersistError(
        f"发行终端首启凭证锁竞争 3 轮耗尽，凭证未落盘，已终止启动: {lock_file}"
    )


def _write_first_run_hint(password: str, *, preset: bool = False) -> None:
    """首启登录信息落**用户私有目录**（R10-B-4 方案 C，2026-09-22 第十轮复核）。

    旧实现把**明文密码写到桌面**（`迅投终端首启登录密码.txt`）—— 桌面是半公开位置
    （同机其他账户可读、远程协助/截图易带出），且卸载后残留。现改为写
    ``%LOCALAPPDATA%/hx-terminal/首启登录信息.txt``（仅本账户可读、随数据目录统一
    管理），并在控制台打印醒目提示告知路径；**桌面不再落任何凭据文件**。

    ``preset=True`` 表示密码取自**包内预设**（2026-10-01 裁决：交付人转发给客户的那组），
    提示文件据此如实说明来源（客户拿到的密码与交付方给的一致）。
    """
    state_dir = _terminal_config_dir()
    hint = state_dir / FIRST_RUN_HINT_NAME
    source_line = (
        "本密码由**安装包预设**，与交付方提供给你的密码一致。\n"
        if preset
        else "本密码在**本机随机生成**（源码/开发形态）。\n"
    )
    try:
        hint.parent.mkdir(parents=True, exist_ok=True)
        hint.write_text(
            "极智AI量化交易终端 · 首启登录信息\n"
            f"登录账号: admin\n登录密码: {password}\n\n"
            + source_line
            + f"配置根: {state_dir}\n"
            + f"改密状态: {state_dir / AUTH_STATE_FILE_NAME}\n"
            + f"凭证文件: {state_dir / CREDENTIALS_FILE_NAME}\n\n"
            "密码恢复（按本机状态分支）：\n"
            "· 本机未改密：退出终端后删除上面那个凭证文件再启动，"
            "会重新生成为交付方给你的这组预设密码。\n"
            f"· 本机已改密：安装包预设密码不生效（P1-27 保护）；要恢复包内预设，"
            f"退出终端后删除 {state_dir / AUTH_STATE_FILE_NAME} 再启动。"
            "删除后已登录会话失效，需要重新登录。\n"
            "请把上面的密码记入你的密码管理器，然后删除本文件。\n",
            encoding="utf-8",
        )
        logger.info("首启登录信息已写入用户目录: %s", hint)
        print()
        print("=" * 60)
        print("  首启登录账号: admin")
        print("  首启登录密码请查看（仅本账户可读）:")
        print(f"      {hint}")
        print("  请抄录到密码管理器后删除该文件；恢复步骤见文件内两种机器状态分支。")
        print("=" * 60)
        print()
    except OSError as e:
        # P1-17/O-6 附带（2026-10-24）：提示文件是 UX 副本，密码本体在 credentials.env，
        # 维持 warn-and-continue 不构成安全面；旧文案「查看终端日志」是误导（日志
        # 并不含密码），改指真实落点。
        logger.warning(
            "首启登录信息写入失败 (%s)：登录密码不受影响，已写入同目录 credentials.env，"
            "可联系交付方获取",
            e,
        )


_SINGLE_INSTANCE_LOCK_NAME = "terminal.lock"


def _read_lock_pid(lock_path: Path) -> int | None | Unknown:
    """读锁文件里的 pid；内容缺失（无 pid 行）→ ``None``（确定无身份）。

    exec-20260926 三态收敛: 旧实现把「读取失败」与「无 pid 行」都折叠成
    ``None``（调用方按陈旧锁接管）；迁 ``Unknown`` 后 ``_lock_ref`` 显式分派
    「读取失败 ⇒ 无身份」（与旧 None 同处置，共享原语走空预留宽限保护）。
    """
    try:
        for line in lock_path.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "pid":
                return int(value.strip())
    except (OSError, ValueError) as e:
        logger.warning("锁文件 pid 读取失败 (读值未知): %s: %r", lock_path, e)
        return Unknown("lock pid unreadable")
    return None


def _read_lock_started_wall(lock_path: Path) -> float | None | Unknown:
    """读锁里的 ``started_wall``（持有者写入的进程身份时刻）。

    四态（exec 三态收敛口径 + D1 跨版本收敛，20260930）：

    - 键不在（成功读到的文件里没有该行）→ ``None``（**缺证**，判活侧保守按活，
      不误抢活锁）；
    - 值带 ``started_wall_src=create`` → ``float``（可作「创建时刻」双证比对）；
    - **无 ``started_wall_src`` 标记**（旧格式：#6558~#6566 间写的**取锁墙钟**整数
      秒）或 ``src=wall``（写侧 psutil 不可得回落）→ ``Unknown``（**读值不可作证**）。
      D1（24h 审计 20260929 轮）：旧格式值与创建时刻天然差「启动滞后 + 整数截断」
      （慢机实测 ≥1.5s，必超 1.0s 容差），直接比对会把**活持有者**误判成 PID 复用
      ⇒ 活锁被 unlink、第二实例放行（同账户双下单流）。#6566 修了写侧同型，读侧
      遗留 —— 值不可作证一律交判活侧**保守按活**（误抢活锁比多拒一次更糟）；
    - 读取/解析失败 → ``Unknown``（消费侧同样保守处理，但语义上不与「确实没写」
      混同）。
    """
    try:
        started_raw: str | None = None
        src_raw: str | None = None
        for line in lock_path.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            key = key.strip()
            if key == "started_wall":
                started_raw = value.strip()
            elif key == "started_wall_src":
                src_raw = value.strip()
        if started_raw is None:
            return None
        if src_raw != "create":
            return Unknown(f"lock started_wall not create-time evidence (src={src_raw!r})")
        return float(started_raw)
    except (OSError, ValueError) as e:
        logger.warning("锁文件 started_wall 读取失败 (读值未知): %s: %r", lock_path, e)
        return Unknown("lock started_wall unreadable")


def _lock_ref(lock_path: Path) -> tuple[int, float | None | Unknown] | None:
    """锁身份 → ``(pid, started_wall)``；pid 缺失/读取失败 → None。

    ``started_wall`` 是**判活的第二份身份证据**：只比 pid 号会被 PID 复用骗到
    （2026-09-28 真机事故：持有者进程已死、号被系统复用给无关进程 ⇒ 闸门判定
    「终端已在运行」**永久拒启**，客户端表现为「启动后端」一直失败、所有接口
    「网络错误」）。锁里本来就写了这一刻，旧实现把它丢掉，白白浪费身份证据。
    """
    pid = _read_lock_pid(lock_path)
    if pid is None or is_unknown(pid):
        return None
    return (pid, _read_lock_started_wall(lock_path))


def _holder_alive(pid: int, started_wall: float | None | Unknown) -> bool:
    """持有者判活：``pid`` + **进程创建时刻** 双证（2026-09-28 真机事故修复）。

    判向与分层：

    - **本进程同号** ⇒ 死（前次崩溃残留，接管；原 R10-B-3 语义）；
    - ``_pid_alive`` 为假（含**无 psutil 的 Windows**）⇒ 死 ⇒ 接管——发行面
      口径「探测不可得即放行，闸门故障不得把客户挡在门外」（R10-B-3）**保持不变**，
      故本函数不复用 ``psutil_holder_alive`` 的「无 psutil ⇒ 保守按活」分支；
    - 号在、但 ``started_wall`` 与真实创建时刻不符 ⇒ **号已被复用** ⇒ 判死接管
      （这是本次真机事故的根因路径：只比号 ⇒ 已死实例把终端锁死一整天）；
      仅当值带 ``started_wall_src=create``（可作证）才走比对 —— 旧格式/墙钟回落
      的值不可作证（D1，20260930，见 ``_read_lock_started_wall``）；
    - 缺 ``started_wall`` / 创建时刻探不到（``Unknown``）⇒ **保守按活**（误抢活锁
      = 双实例同账户下单流，比多拒一次更糟；与 ``common.singleflight`` 同口径）。
    """
    if pid == os.getpid():
        return False
    if not _pid_alive(pid):
        return False
    if started_wall is None:
        return True
    return singleflight.psutil_holder_alive(pid, started_wall)


def _pid_alive(pid: int) -> bool:
    """进程存活判定（psutil 优先；无 psutil 时 Windows 不猜、POSIX 用信号 0）。

    发行面口径（R10-B-3）：探测不可得时**放行**（返回 False = 按死接管）——
    客户机上闸门故障不得把客户挡在门外；与批处理侧（paper/mds）的保守按活
    属不同产品决策，经 holder_alive 钩子保留，不做第二份共享实现分叉。
    """
    if pid <= 0:
        return False
    try:
        import psutil

        return bool(psutil.pid_exists(pid))
    except Exception:
        if sys.platform == "win32":
            # 无 psutil 时宁可放行（不偷活实例的锁），也不误杀他人锁
            return False
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True


def _write_instance_payload(fd: int, *, created: float | None = None) -> None:
    """锁身份写入（站内格式 ``pid=\\nstarted_wall=\\nstarted_wall_src=``；经共享原语 payload 钩子）。

    ``started_wall`` 必须写**本进程创建时刻**（``psutil`` create_time），**不能**写
    取锁墙钟：判活侧（``_holder_alive``）拿它与 ``psutil.Process(pid).create_time()``
    双证比对，容差只有 ``singleflight.CREATE_TIME_TOL_S``（1.0s）。慢机（杀软扫描 /
    冷盘 / python-embed 首启）上「进程创建 → 抢到锁」的差值会超过 1s ⇒ 写入方自带的
    偏差让**活持有者被自判成 PID 复用** ⇒ 误删活锁并放行第二实例（同账户双下单流，
    正是本闸要防的）。审计实证：差值 1.5s 时判活翻转为 False、活锁被 unlink。
    同族 ``intel/market_data_sync`` 早已写明该坑并同款写 create_time。
    精度取 ``.3f``：整数秒的四舍五入会白吃半格容差。

    D1（24h 审计 20260930 清偿）：值必须带来源标记 ``started_wall_src``——
    ``create``（可作双证证据）/ ``wall``（psutil 不可得的墙钟回落，读侧按
    不可作证处理）。无标记的旧格式锁（#6558~#6566 间）读侧同样按不可作证
    保守处理，杜绝跨版本把活持有者误判 PID 复用。
    """
    observed = singleflight.proc_create_time(os.getpid()) if created is None else created
    if is_unknown(observed):
        started_wall = time.time()
        src = "wall"
    else:
        started_wall = float(observed)
        src = "create"
    os.write(
        fd,
        f"pid={os.getpid()}\nstarted_wall={started_wall:.3f}\nstarted_wall_src={src}\n".encode(),
    )


def _release_single_instance_lock(lock_path: Path) -> None:
    """退出释放（只删自己的锁 —— pid + **创建时刻** 双证；薄转发）。

    只比 pid 不够（2026-09-28 独立审计 P2）：pid 复用后同号可能已属于别人，
    删它 = 让第三实例并发入场。双证经共享原语的 ``extra_matches`` 钩子承载，
    与 ``paper_runner_guard.release_lane_lock`` 同款；缺证（本进程创建时刻或记录值
    探不到）⇒ 不拦，保持原「只按 pid 判」语义。
    """
    mine = singleflight.proc_create_time(os.getpid())

    def _extra_matches(recorded: Any) -> bool:
        # 形参类型对齐共享原语声明的协议：``release_single_flight(extra_matches:
        # Callable[[Any], bool])``（singleflight.py）。旧注 ``object`` 使 ``float()``
        # 报 mypy arg-type；运行期判据一字未改（下同）。
        if mine is None or is_unknown(mine) or recorded is None or is_unknown(recorded):
            return True
        matched = False
        try:
            matched = abs(float(recorded) - float(mine)) < singleflight.CREATE_TIME_TOL_S
        except (TypeError, ValueError):
            logger.debug("锁记录畸形，按不匹配处理（防误删接管者的新锁）", exc_info=True)
        return matched

    singleflight.release_single_flight(
        lock_path, read_holder=_lock_ref, extra_matches=_extra_matches
    )


def _acquire_single_instance_lock(*, strict: bool = False) -> bool:
    """单实例闸（R10-B-3，2026-09-22；RD-001/A-6 换芯 ``common.singleflight``）。

    返回是否可继续启动。危害：双击两次图标会拉起**第二套四进程** —— 第二个引擎
    抢 metrics 端口、对**同一 QMT 账户**开第二个 xttrader 会话、与第一实例双写
    同一 hx_state.db；端口占用语义（``OccupiedForeign``）只护 Web 端口，真实危害
    是双引擎对同一资金账户并行下单流 + QMT 会话互踢导致的对账混乱。

    锁语义：``<用户目录>/terminal.lock`` 记录 ``pid`` + ``started_wall``。
    - 持有者存活（**他人** pid **且创建时刻与 ``started_wall`` 相符**；本进程同号
      = 前次崩溃残留，接管）⇒ 拒绝启动（打印中文指引）
      —— 双证自 2026-09-28 起生效：只比 pid 号时，持有者已死而号被系统复用给
      无关进程会**永久拒启**（真机事故，见 ``_holder_alive``）；
    - 空/不可读 + mtime 新鲜 ⇒ 对手预留窗口内拒（A-6 统一保守语义，宽限
      ``EMPTY_RESERVE_GRACE_S``；超窗自愈接管）；
    - 持有者已死（崩溃残留）⇒ 接管控锁（最多 3 轮，仍失败放行）；
    - ``MT_ALLOW_MULTI_INSTANCE=1`` 显式放行（多实例压测/排障，风险自负）；
    - 用户目录不可写 / 非 FileExistsError 的 OSError ⇒ 放行并留 warning
      （闸门故障不得把客户挡在门外）。
    """
    created = singleflight.proc_create_time(os.getpid()) if strict else None
    if strict and is_unknown(created):
        logger.error("严格单实例闸：本进程创建身份不可得，拒绝启动")
        return False
    if env_str_raw("MT_ALLOW_MULTI_INSTANCE", "").strip() == "1":
        if strict:
            return False
        logger.warning("MT_ALLOW_MULTI_INSTANCE=1：跳过单实例闸（多实例并行，风险自负）")
        return True
    cfg_dir = _terminal_config_dir()
    lock_path = cfg_dir / _SINGLE_INSTANCE_LOCK_NAME
    try:
        cfg_dir.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        logger.warning("单实例闸：用户目录不可建 (%s)，strict=%s", e, strict)
        return not strict

    def read_strict_holder(path: Path) -> tuple[int, float | None | Unknown]:
        ref = _lock_ref(path)
        if ref is None:
            raise OSError("严格单实例闸：现存锁身份不可解析，拒绝按过期空锁接管")
        return ref

    strict_created = created if isinstance(created, float) else None

    def write_payload(fd: int) -> None:
        _write_instance_payload(fd, created=strict_created)

    try:
        result = singleflight.acquire_single_flight(
            lock_path,
            read_holder=read_strict_holder if strict else _lock_ref,
            # 判活 = pid + 创建时刻双证（_holder_alive）：本进程同号 = 前次崩溃残留
            # → 判「死」走接管（原 R10-B-3 语义）；号被 PID 复用 ⇒ 也判死
            # （2026-09-28 真机事故）；发行面「探测不可得即放行」口径不变。
            holder_alive=singleflight.psutil_holder_alive if strict else _holder_alive,
            payload_writer=write_payload if strict else _write_instance_payload,
            # 24h 审计清偿（2026-09-22，并基吸收）：磁盘满/杀软拦截写身份失败
            # ⇒ 放行（闸门故障不得把客户挡在门外），空锁下次启动按「内容不可
            # 读 ⇒ 接管」自愈 —— 经原语 on_write_error="acquire" 承载。
            on_write_error="fail" if strict else "acquire",
            attempts=3,
            log=logger,
            tag="xtquant_launcher",
        )
    except OSError as e:
        logger.warning("单实例闸锁创建失败 (%s)，strict=%s", e, strict)
        return not strict
    if result.acquired:
        atexit.register(_release_single_instance_lock, lock_path)
        return True
    if result.reason == singleflight.HOLDER_ALIVE:
        logger.error("检测到终端已在运行（PID=%s），本次启动退出", result.holder_pid)
        print(f"检测到迅投量化终端已在运行（PID {result.holder_pid}）。")
        print("请先退出已运行实例（托盘右键「退出」）；")
        print("确需并行请设 MT_ALLOW_MULTI_INSTANCE=1（多实例会争抢同一账户下单流）。")
        return False
    if result.reason == singleflight.RESERVED_FRESH:
        # A-6 统一保守语义 (原实现对不可读内容立即接管): 空/不可读且新鲜 =
        # 对手刚 O_EXCL 预留尚未写身份 —— 不偷坑, 宽限窗 (<=%.0fs) 后重试即自愈。
        logger.warning(
            "单实例闸：锁文件为空/不可读且新鲜（对手预留窗口，最长 %.0fs），本次退出",
            singleflight.EMPTY_RESERVE_GRACE_S,
        )
        print("检测到另一启动实例正在初始化（锁预留窗口），请约 1 分钟后重试。")
        print("确需并行请设 MT_ALLOW_MULTI_INSTANCE=1（多实例会争抢同一账户下单流）。")
        return False
    logger.warning("单实例闸：未取得锁，strict=%s", strict)
    return not strict


# ---------------------------------------------------------------------------
# G-W2：无柜台启动冒烟入口（引导链路端到端"无 broker"体检）
# ---------------------------------------------------------------------------

#: 冒烟步骤名（顺序即退出码语义：第 N 步失败返回 N，便于脚本化定位）。
HEADLESS_SMOKE_STEPS: tuple[str, ...] = (
    "解释器定位",
    "状态落点可写",
    "运行时目录骨架",
    "单实例锁路径",
    "Web 入口脚本",
)


def _web_server_entry() -> Path:
    """Web supervisor 入口脚本（``web_monitor/run_server.py``）。"""
    return Path(__file__).resolve().parent.parent / "web_monitor" / "run_server.py"


def run_headless_smoke(
    *,
    state_root: Path | None = None,
    emit: Callable[[str], None] | None = None,
) -> int:
    """无柜台启动冒烟：**不连 QMT、不连行情**，体检引导链路"能否走到引擎就绪前置"。

    与真实启动的差异（刻意为之，保证可在任意机器/CI 上安全重复执行）：
    - **不**初始化 xtquant 会话、**不**订阅行情、**不**拉起四进程；
    - **不**抢单实例锁（否则会与在跑实例冲突）——只解析锁路径并验其父目录可写；
    - 只在 ``state_root``（缺省 ``terminal_state_root()``）下建目录骨架，**不**写安装目录。
    覆盖链路：解释器定位 → 状态落点可写（G-W1 守卫）→ 运行时目录骨架 →
    单实例锁路径 → Web 入口脚本。任一环节静默失败在客户机上都是"双击没反应"，
    本入口把它压成**一行一结论 + 非 0 退出码**。

    Parameters
    ----------
    state_root : Path, optional
        状态根覆盖（测试/特殊布局）。给定时该根**自身**即允许根；缺省走
        ``terminal_state_root()`` + 运行态独立 STATE 根。
    emit : Callable[[str], None], optional
        输出回调（缺省 ``print``），便于测试捕获而不污染 stdout。

    Returns
    -------
    int
        ``0`` = 全链路通过；``N``（1-based）= 第 N 步失败（见
        :data:`HEADLESS_SMOKE_STEPS`）。`WARN` 不计失败。
    """
    out: Callable[[str], None] = emit if emit is not None else print
    total = len(HEADLESS_SMOKE_STEPS)

    from my_trader_pkg.common.interpreter_guard import is_project_venv
    from my_trader_pkg.common.runtime_paths import (
        assert_writable_runtime_path,
        ensure_runtime_dirs,
        terminal_state_root,
    )

    # 步骤 1：解释器定位。非权威 venv 只 WARN 不拦 —— 冒烟入口自身沿用「逃生口」
    # 语义（与 interpreter_guard 一致），避免把排障者/CI 挡在门外。
    if is_project_venv():
        out(f"[1/{total}] {HEADLESS_SMOKE_STEPS[0]:<14} OK   项目权威 venv")
    else:
        out(
            f"[1/{total}] {HEADLESS_SMOKE_STEPS[0]:<14} WARN 非项目权威 venv"
            f"（{sys.prefix}），仅提示不拦截"
        )

    # 步骤 2：状态落点可写（G-W1 守卫；写任何运行时文件前的前置判据）。
    explicit = state_root is not None
    if explicit:
        assert state_root is not None  # 已由显式分支收窄 Optional 类型
        root = Path(state_root)
        allowed = (root,)
    else:
        root = terminal_state_root()
        allowed = None
    try:
        assert_writable_runtime_path(root, roots=allowed, context="headless-smoke")
    except RuntimeError as e:
        out(f"[2/{total}] {HEADLESS_SMOKE_STEPS[1]:<14} FAIL {e}")
        return 2
    out(f"[2/{total}] {HEADLESS_SMOKE_STEPS[1]:<14} OK   {root}")

    # 步骤 3：运行时目录骨架（幂等；五个关键目录必须全部建出）。
    made = ensure_runtime_dirs(root)
    if len(made) != 5:
        out(f"[3/{total}] {HEADLESS_SMOKE_STEPS[2]:<14} FAIL 运行时目录骨架不完整（{len(made)}/5）")
        return 3
    out(f"[3/{total}] {HEADLESS_SMOKE_STEPS[2]:<14} OK   {len(made)} 个目录")

    # 步骤 4：单实例锁路径可解析且父目录在可写根下（**不抢锁**，避免与在跑实例冲突）。
    # 锁永远落在全局 ``terminal_state_root()``（不受 state_root 注入影响）⇒ 用缺省允许根。
    lock_parent = _terminal_config_dir()
    try:
        assert_writable_runtime_path(
            lock_parent / _SINGLE_INSTANCE_LOCK_NAME,
            context="headless-smoke:lock",
        )
    except RuntimeError as e:
        out(f"[4/{total}] {HEADLESS_SMOKE_STEPS[3]:<14} FAIL {e}")
        return 4
    out(f"[4/{total}] {HEADLESS_SMOKE_STEPS[3]:<14} OK   {lock_parent}")

    # 步骤 5：Web supervisor 入口脚本随包存在（"引导到 web 可拉起"的最低证据）。
    entry = _web_server_entry()
    if not entry.is_file():
        out(f"[5/{total}] {HEADLESS_SMOKE_STEPS[4]:<14} FAIL 入口脚本缺失: {entry}")
        return 5
    out(f"[5/{total}] {HEADLESS_SMOKE_STEPS[4]:<14} OK   {entry}")

    out("HEADLESS-SMOKE: PASS（引导链路无柜台体检全绿）")
    return 0


def _headless_smoke_main(argv: list[str] | None = None) -> int:
    """``python -m my_trader_pkg._terminal_bootstrap --headless-smoke`` 的薄 CLI。"""
    args = list(sys.argv[1:] if argv is None else argv)
    if "--headless-smoke" not in args:
        print(
            "用法: python -m my_trader_pkg._terminal_bootstrap --headless-smoke",
            file=sys.stderr,
        )
        return 64  # EX_USAGE
    return run_headless_smoke()


def run_install_catchup_async() -> None:
    """安装后补跑被覆盖安装打断的 intel 批（后台、幂等、失败只留痕）。

    2026-12-03 现场：``afterclose`` 15:45 起跑、16:04 被 1.0.90 覆盖安装杀掉，
    槽位以 ``unknown_execution``/``returncode=124`` 结清且无人补跑。本函数与首启注册
    同型：后台线程、异常不冒泡、不拖慢启动；守卫 ``scripts/install_batch_guard.py``
    自身用补跑凭据台账保证「同一结清记录至多补一次」，无事可做时秒退，因此每次启动
    都可安全触发（覆盖「安装后首次启动」以及安装后终端重启的场景）。
    """
    app_root = Path(__file__).resolve().parents[1]
    script = app_root / "scripts" / "install_batch_guard.py"
    if not script.is_file():
        logger.warning("[安装补跑] %s 不存在，跳过", script)
        return
    argv = [sys.executable, "-B", str(script), "--post-install", "--apply"]

    def _worker() -> None:
        try:
            completed = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=6 * 3600.0,
                check=False,
                cwd=str(app_root),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
            )
        except (subprocess.TimeoutExpired, OSError) as exc:
            logger.warning("[安装补跑] 触发失败: %s", exc)
        else:
            tail = (completed.stdout or "").strip()[-2000:]
            if completed.returncode == 0:
                logger.info("[安装补跑] rc=0 %s", tail)
            else:
                logger.warning("[安装补跑] rc=%s %s", completed.returncode, tail)

    try:
        threading.Thread(target=_worker, name="install-batch-catchup", daemon=True).start()
    except RuntimeError:
        logger.exception("[安装补跑] 无法启动后台线程")


def run_startup_catchup_async() -> None:
    """程序启动后自动补跑当日/上一业务日的 missed 槽（后台、幂等、失败只留痕）。

    与 ``run_install_catchup_async`` 同型：后台 daemon 线程 + 子进程 + 不阻塞启动。
    子进程等待注册提交与派发器心跳就绪后，调用既有 ``catchup_sweep`` 编排与
    ``manual_approval.approve`` 通道；补跑窗口 = 业务日的下一交易日 09:15 前。
    """
    app_root = Path(__file__).resolve().parents[1]
    state = env_str_raw("MT_TASK_STATE_ROOT", "").strip()
    if not state:
        logger.warning("[启动补跑] 缺 MT_TASK_STATE_ROOT，跳过")
        return
    argv = [
        sys.executable,
        "-B",
        "-m",
        "my_trader_pkg.common.auto_catchup",
        "--state-root",
        state,
        "--root",
        str(app_root),
    ]

    def _worker() -> None:
        try:
            completed = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=12 * 3600.0,
                check=False,
                cwd=str(app_root),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
            )
        except (subprocess.TimeoutExpired, OSError) as exc:
            logger.warning("[启动补跑] 触发失败: %s", exc)
        else:
            tail = (completed.stdout or "").strip()[-2000:]
            if completed.returncode == 0:
                logger.info("[启动补跑] rc=0 %s", tail)
            else:
                logger.warning("[启动补跑] rc=%s %s", completed.returncode, tail)

    try:
        threading.Thread(target=_worker, name="sched-startup-catchup", daemon=True).start()
    except RuntimeError:
        logger.exception("[启动补跑] 无法启动后台线程")


if __name__ == "__main__":  # pragma: no cover - 手工/CI 冒烟入口
    raise SystemExit(_headless_smoke_main())
