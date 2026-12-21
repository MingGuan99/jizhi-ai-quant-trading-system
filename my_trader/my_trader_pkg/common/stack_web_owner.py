"""既有 stack_watchdog 的 Web-only 进程事实；不持有第二控制文件。"""

from __future__ import annotations

import http.client
import json
import logging
import math
import sys
import time
from pathlib import Path
from typing import Any

import psutil

from my_trader_pkg.common.terminal_mode import WEB_ONLY
from my_trader_pkg.env_utils import env_str_raw

OWNER_ENV = "MT_STACK_OWNER_CONTEXT"
_READY_TIMEOUT_S = 30.0
_CODE_ROOT = Path(__file__).resolve().parents[2]


def owner_context() -> dict[str, Any]:
    """只消费已校验 runner 注入的候选身份，禁止借用任意端口服务。"""
    context = json.loads(env_str_raw(OWNER_ENV))
    required = {
        "release_id",
        "code_sha",
        "state_profile_digest",
        "generation",
        "group",
        "task_id",
        "code_root",
        "executable",
        "mode",
    }
    if not isinstance(context, dict) or set(context) != required:
        raise ValueError("Web-only 缺少固定 owner 候选上下文")
    if context["mode"] != WEB_ONLY or context["group"] != "resident_stack":
        raise ValueError("Web-only 必须复用 resident_stack owner")
    if type(context["generation"]) is not int or context["generation"] < 1:
        raise ValueError("owner generation 必须是正整数")
    if any(
        not isinstance(context[key], str) or not context[key] for key in required - {"generation"}
    ):
        raise ValueError("owner 身份字段必须是非空字符串")
    if (
        Path(context["code_root"]).resolve() != _CODE_ROOT
        or Path(context["executable"]).resolve() != Path(sys.executable).resolve()
    ):
        raise ValueError("owner 候选物理路径与当前进程不一致")
    return context


def _identity(proc: psutil.Process, kind: str, context: dict[str, Any]) -> dict[str, Any]:
    cmd = proc.cmdline()
    executable = Path(context["executable"]).resolve()
    if (
        Path(proc.exe()).resolve() != executable
        or Path(proc.cwd()).resolve() != Path(context["code_root"]).resolve()
    ):
        raise ValueError("owner 进程解释器/代码根不匹配")
    if kind == "launcher":
        expected = Path(context["code_root"]) / "my_trader_pkg" / "run_xtquant_launcher.py"
        if (
            len(cmd) != 5
            or cmd[1:3] != ["-I", "-B"]
            or Path(cmd[3]).resolve() != expected.resolve()
            or cmd[4] != "--web-only"
        ):
            raise ValueError("launcher argv 不属于固定 Web-only owner")
    else:
        expected = Path(context["code_root"]) / "start_web.py"
        if (
            len(cmd) != 4
            or cmd[1:3] != ["-I", "-B"]
            or Path(cmd[3]).resolve() != expected.resolve()
        ):
            raise ValueError("Web 子进程入口不属于固定候选")
    created = float(proc.create_time())
    if not math.isfinite(created) or created <= 0:
        raise ValueError("owner 进程创建身份不可用")
    return {"pid": proc.pid, "created_at": created, "kind": kind}


def _matching(ref: dict[str, Any], context: dict[str, Any]) -> psutil.Process | None:
    if (
        type(ref.get("pid")) is not int
        or ref["pid"] <= 0
        or ref.get("kind") not in {"launcher", "web"}
    ):
        raise ValueError("owner PID 身份无效")
    try:
        proc = psutil.Process(ref["pid"])
        if proc.create_time() != ref.get("created_at"):
            return None  # PID 已复用，绝不采纳或回杀。
        _identity(proc, ref["kind"], context)
    except psutil.NoSuchProcess:
        proc = None  # 进程已退出：无法确认身份，与不可采纳同语义（fail-closed）。
    return proc


def _web_ready(proc: psutil.Process, port: int) -> bool:
    ready = False
    try:
        listeners = [
            row for row in proc.net_connections(kind="tcp") if row.status == psutil.CONN_LISTEN
        ]
        if any(row.laddr.ip == "127.0.0.1" and row.laddr.port == port for row in listeners):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2.0)
            try:
                connection.request("GET", "/livez")
                response = connection.getresponse()
                payload = json.loads(response.read(4096))
                ready = (
                    response.status == 200
                    and payload.get("pid") == proc.pid
                    and payload.get("terminal_mode") == WEB_ONLY
                )
            except (OSError, ValueError, http.client.HTTPException):
                ready = False  # 探测失败按未就绪，调用方继续等待直至截止（fail-closed）。
            finally:
                connection.close()
    except psutil.NoSuchProcess:
        # web 子进程在枚举/探测之间退出：按未就绪收敛到统一出口，调用方继续
        # 等待直至截止（fail-closed），不让 NoSuchProcess 裸栈穿透看门狗就绪轮询。
        ready = False
    return ready


def _observe(
    heartbeat: dict[str, Any], context: dict[str, Any], port: int
) -> tuple[bool, dict[str, Any]]:
    tree = dict(heartbeat.get("process_tree") or {})
    launcher_ref = tree.get("launcher")
    launcher = _matching(launcher_ref, context) if launcher_ref else None
    if launcher is not None:
        try:
            children = launcher.children(recursive=False)
        except psutil.NoSuchProcess:
            # launcher 在身份核验与子进程枚举之间退出：视同无子进程继续观察，
            # 由下方 live 过滤剔除已死引用（fail-closed），不裸栈穿透看门狗。
            children = []
        for child in children:
            try:
                # Windows辅助进程不是Web角色；只对固定脚本入口核候选身份。
                argv = child.cmdline()
                web_entry = Path(context["code_root"]) / "start_web.py"
                if (
                    len(argv) != 4
                    or argv[1:3] != ["-I", "-B"]
                    or Path(argv[3]).resolve() != web_entry.resolve()
                ):
                    if Path(child.exe()).resolve() == Path(context["executable"]).resolve():
                        raise ValueError("Web-only launcher 出现非Web业务子进程")
                    continue
                ref = _identity(child, "web", context)
            except psutil.NoSuchProcess:
                # 子进程在枚举与取 cmdline 之间退出：留痕后跳过，不静默吞。
                logging.getLogger(__name__).debug("Web 子进程探测期间已退出: pid=%s", child.pid)
                continue
            if "web" in tree and tree["web"] != ref and _matching(tree["web"], context) is not None:
                raise ValueError("同一 Web-only owner 出现多个存活 Web 子进程")
            tree["web"] = ref
    live = {name: ref for name, ref in tree.items() if _matching(ref, context) is not None}
    web = _matching(live["web"], context) if "web" in live else None
    ready = launcher is not None and web is not None and _web_ready(web, port)
    return bool(ready), live


def _validate_heartbeat(heartbeat: dict[str, Any], context: dict[str, Any]) -> None:
    if heartbeat.get("mode") != WEB_ONLY or heartbeat.get("owner") != context:
        raise ValueError("resident_stack 模式/候选未排空切换；拒绝接管其他 owner")


def snapshot(
    watchdog: Any, context: dict[str, Any]
) -> tuple[bool, dict[str, Any], dict[str, Any], dict[str, Any]]:
    heartbeat = watchdog._read_heartbeat()
    _validate_heartbeat(heartbeat, context)
    ready, tree = _observe(heartbeat, context, watchdog._WEB_PORT)
    health = {
        "ok": ready,
        "mode": WEB_ONLY,
        "web_ready": ready,
        "heartbeat": heartbeat,
        "observation": {
            "owner": context,
            "process_tree": tree,
            "web_ready": ready,
            "observed_at_ns": time.time_ns(),
            "verified": True,
            "probe": "pid-listener-livez",
        },
    }
    stop = {
        "supported": True,
        "module": "my_trader_pkg.stack_watchdog",
        "argv": ["--stop", "--web-only"],
        "mode": WEB_ONLY,
    }
    return ready, tree, health, stop


def ensure(watchdog: Any) -> int:
    context = owner_context()
    previous = watchdog._read_heartbeat()
    if previous and previous.get("action") != "stopped":
        _validate_heartbeat(previous, context)
    else:
        if previous.get("process_tree"):
            raise ValueError("STOPPED 心跳仍有进程身份，必须先完成维护排空")
        # 同一组只允许经维护 STOPPED/排空后切换；空状态也要先检查共享终端锁。
        lock = watchdog._lock_view(watchdog._resolve_lock_probe())
        if lock["fields"].get("lock_state") == "unknown" or lock["has_live_holder"]:
            raise ValueError("终端锁未证明空闲，拒绝启动 Web-only")
        previous = {"mode": WEB_ONLY, "owner": context, "process_tree": {}}
    ready, tree = _observe(previous, context, watchdog._WEB_PORT)
    if not tree:
        lock = watchdog._lock_view(watchdog._resolve_lock_probe())
        if lock["fields"].get("lock_state") == "unknown" or lock["has_live_holder"]:
            raise ValueError("终端锁未证明空闲，拒绝补位 Web-only")
        # 未归属的占端口服务不能成为本候选 READY，也不通过生成凭证干扰它。
        if watchdog._web_listening():
            raise ValueError("Web 端口有非本 owner 服务，拒绝接管")
        pid = watchdog._spawn_launcher(["--web-only"])
        tree = {"launcher": _identity(psutil.Process(pid), "launcher", context)}
    payload = {
        "ts": watchdog._now(),
        "ts_ns": time.time_ns(),
        "mode": WEB_ONLY,
        "owner": context,
        "process_tree": tree,
        "launcher_pid": tree.get("launcher", {}).get("pid"),
        "web": ready,
        "web_ready": ready,
        "action": "starting",
        "ok": False,
        "degraded": False,
        "message": "Web-only 启动核验中；不启动 Engine/Worker/AI，不代表整栈 READY",
    }
    watchdog._write_heartbeat(payload)
    deadline = time.monotonic() + _READY_TIMEOUT_S
    while not ready and time.monotonic() < deadline:
        ready, tree = _observe(payload, context, watchdog._WEB_PORT)
        payload["process_tree"] = tree
        if ready or "launcher" not in tree:
            break
        time.sleep(0.2)
    payload.update(
        ts=watchdog._now(),
        ts_ns=time.time_ns(),
        web=ready,
        web_ready=ready,
        action="healthy" if ready else "failed",
        process_tree=tree,
        ok=ready,
        degraded=not ready,
        message=(
            "Web-only 已就绪（候选/PID/监听/健康核验通过）"
            if ready
            else "Web-only 未就绪（候选进程或健康未通过）"
        )
        + "；不启动 Engine/Worker/AI，不代表整栈 READY",
    )
    watchdog._write_heartbeat(payload)
    return 0 if ready else 2


def stop(watchdog: Any, context: dict[str, Any]) -> dict[str, object]:
    heartbeat = watchdog._read_heartbeat()
    _validate_heartbeat(heartbeat, context)
    _, tree = _observe(heartbeat, context, watchdog._WEB_PORT)
    killed = []
    errors = 0
    # 先杀归属父树，再核对已登记的孤儿；不看其他 Engine/Worker/AI/holder PID。
    for name in ("launcher", "web"):
        ref = tree.get(name)
        if not ref or _matching(ref, context) is None:
            continue
        try:
            result = watchdog.subprocess.run(
                [watchdog._TASKKILL_EXE, "/PID", str(ref["pid"]), "/T", "/F"],
                check=False,
                capture_output=True,
                creationflags=watchdog._NO_WINDOW,
            )
            if result.returncode == 0:
                killed.append(ref["pid"])
            elif result.returncode != watchdog._TASKKILL_NOT_FOUND_RC:
                errors += 1
        except OSError:
            errors += 1
    deadline = time.monotonic() + 5.0
    live = tree
    while time.monotonic() < deadline:
        live = {name: ref for name, ref in tree.items() if _matching(ref, context) is not None}
        if not live:
            break
        time.sleep(0.1)
    result = {"stopped": not live, "killed_pids": killed, "stop_errors": errors, "mode": WEB_ONLY}
    watchdog._write_heartbeat(
        {
            **heartbeat,
            "ts": watchdog._now(),
            "ts_ns": time.time_ns(),
            "action": "stopped" if not live else "stop_failed",
            "web": False,
            "web_ready": False,
            "ok": False,
            "degraded": bool(live),
            "message": "Web-only 已停止，归属进程树已排空"
            if not live
            else "Web-only 停止失败，归属进程仍存在",
            "process_tree": live,
            "launcher_pid": live.get("launcher", {}).get("pid"),
        }
    )
    return result
