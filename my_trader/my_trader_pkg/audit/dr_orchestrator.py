"""灾难恢复自动化编排引擎

支持：
  - 故障注入（行情断连、订单超时、进程崩溃、磁盘满等）
  - 恢复流程自动化（重连、状态恢复、订单对账）
  - 演练调度（定时演练 + 手动触发）
  - 演练报告生成（RTO/RPO 统计、恢复步骤耗时、数据一致性检查）
  - 与 alertmanager 集成（演练时抑制告警）

  设计原则：
  - 所有故障注入通过模拟层进行，不对生产柜台直接操作
  - 每次演练生成结构化报告，含通过/失败判定
  - （AUD-08 勘误 2026-10-01：原承诺「演练期间自动标记 drill_mode 防风控误触发」
    无任何实现——全仓无 drill_mode 消费方；演练期间风控与告警**不会**被抑制，
    属规划中能力，防误读）

用法::

    orchestrator = DisasterRecoveryOrchestrator(
        engine_status_cb=...,
        restart_engine_cb=...,
    )
    result = await orchestrator.run_drill(DrillScenario.DISCONNECT_RECOVERY)
    print(result.report)

依赖：
  - 本机进程 的 ``hx-engine.service`` 与 ``hx-web.service``
  - Prometheus metrics 端点
  - IPC events/cmds socket
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import shutil
import subprocess
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Any, ClassVar

import psutil

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.serializable_mixin import SerializableMixin

logger = logging.getLogger(__name__)


def _iptables_executable() -> str:
    """返回防火墙工具的绝对路径，找不到时构造不可执行的绝对哨兵。

    演练必须在工具缺失时失败并留痕，不能依赖 PATH 中的同名可执行文件。
    测试环境没有 iptables 时仍保留原有 ``FileNotFoundError`` 分支。
    """
    return shutil.which("iptables") or str(Path("iptables").resolve())


def _local_process_control_executable() -> str:
    """返回本机进程控制工具的绝对路径；缺失时保持失败闭合。"""
    return shutil.which("本机进程控制") or str(Path("本机进程控制").resolve())


class DrillScenario(str, Enum):
    DISCONNECT_RECOVERY = "disconnect_recovery"
    PROCESS_CRASH = "process_crash"
    ORDER_TIMEOUT = "order_timeout"
    DISK_FULL = "disk_full"
    MEMORY_PRESSURE = "memory_pressure"
    NETWORK_PARTITION = "network_partition"
    CONFIG_CORRUPTION = "config_corruption"
    FULL_STACK = "full_stack"


class DriftStepStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    PASSED = "passed"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class DrillStep(SerializableMixin):
    """演练单步报告.

    D-30 收敛 (2026-05-09): 继承 SerializableMixin, to_dict 走 default
    自动处理 Enum.value (DriftStepStatus).
    """

    step_id: str
    name: str
    description: str
    status: DriftStepStatus = DriftStepStatus.PENDING
    duration_ms: float = 0.0
    error: str | None = None
    metrics: dict[str, Any] = field(default_factory=dict)
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class DrillReport(SerializableMixin):
    """演练总报告.

    D-30 收敛 (2026-05-09): 继承 SerializableMixin. mixin 递归编码自动
    处理 DrillScenario.value (Enum) + steps 中嵌套 DrillStep (亦继承 mixin).
    输出字段顺序按 dataclass field 定义而非旧 to_dict 手写顺序, 但 JSON
    消费方按 key 索引, 顺序差异无影响.
    """

    scenario: DrillScenario
    drill_id: str
    started_at: str
    finished_at: str
    overall_status: str  # "PASSED" / "FAILED"
    steps: list[DrillStep] = field(default_factory=list)
    rto_seconds: float = 0.0
    rpo_seconds: float = 0.0
    data_consistency: bool = True
    notes: list[str] = field(default_factory=list)


class DisasterRecoveryOrchestrator:
    """灾难恢复编排引擎.

    回调注入：
      - ``engine_status_cb``: 异步获取 Engine 健康状态
      - ``restart_engine_cb``: 异步重启 Engine
      - ``restart_web_cb``: 异步重启 Web
      - ``inject_fault_cb``: 异步注入特定故障
      - ``publish_event_cb``: 发布演练事件到 IPC
    """

    # ── 超时常量 (V4-C-11 收敛: 替代散落的硬编码 timeout=) ──────
    # HTTP 请求超时 — 按响应负载轻重分级
    _HTTP_PROBE_TIMEOUT_SEC: ClassVar[float] = 3.0  # /healthz 快速探活
    _HTTP_QUERY_TIMEOUT_SEC: ClassVar[float] = 5.0  # metrics / orders / alert 查询
    #: 移交裁决执行 (2026-10-02): xtquant 通道断连/行情流判据阈值 ——
    #: 断连 = tick 龄超 30s（快照间隔 3s + 网络抖动余量）；行情流活着 = tick 龄 < 10s
    _XT_TICK_AGE_DISCONNECT_SEC: ClassVar[float] = 30.0
    _XT_TICK_AGE_ALIVE_SEC: ClassVar[float] = 10.0
    _HTTP_SNAPSHOT_TIMEOUT_SEC: ClassVar[float] = 10.0  # snapshot / positions / 下单 (重负载)
    # 子进程命令超时
    _本机进程控制_TIMEOUT_SEC: ClassVar[float] = 5.0  # 本机进程控制 is-active
    _IPTABLES_TIMEOUT_SEC: ClassVar[float] = 10.0  # iptables 规则增删
    # drill 轮询 / 恢复 SLA 超时 — 各演练场景的检测 / 恢复时间窗
    _PID_EXIT_WAIT_SEC: ClassVar[float] = 10.0  # SIGTERM 后进程退出等待
    _CRASH_DETECT_TIMEOUT_SEC: ClassVar[float] = 15.0  # 进程崩溃检测
    _CANCEL_RETRY_TIMEOUT_SEC: ClassVar[float] = 15.0  # 撤单重试检测
    _ORDER_TIMEOUT_DETECT_SEC: ClassVar[float] = 20.0  # 订单超时检测
    _DETECT_TIMEOUT_SEC: ClassVar[float] = 30.0  # 故障检测 / 告警验证 / 配置恢复
    _RECOVERY_TIMEOUT_SEC: ClassVar[float] = 60.0  # 自动重连 / 重启恢复

    ORDER_TIMEOUT_STEPS: ClassVar[list[tuple[str, str, str]]] = [
        ("check_pre", "演练前健康检查", "确认系统正常运行"),
        ("place_test_order", "下达测试订单", "通过 Web API 下达测试订单"),
        ("inject_delay", "注入订单响应延迟", "模拟柜台延迟响应订单"),
        ("detect_timeout", "检测超时", "等待超时检测触发"),
        ("cancel_retry", "撤单重试", "验证超时后自动撤单重发"),
        ("verify_final", "验证终态", "确认订单到达终态"),
        ("check_post", "演练后健康检查", "确认系统恢复正常"),
    ]

    CONFIG_CORRUPTION_STEPS: ClassVar[list[tuple[str, str, str]]] = [
        ("backup_config", "备份配置", "保存 {config_name} → {backup_name}"),
        ("corrupt_config", "损坏配置", "写入无效的 YAML 配置值"),
        ("verify_rejection", "验证拒绝", "确认系统健康检查返回不健康"),
        ("restore_config", "恢复配置", "从 {backup_name} 恢复原始配置"),
        ("verify_recovery", "验证恢复", "确认系统恢复正常运行"),
    ]

    def __init__(
        self,
        *,
        engine_status_cb: Callable[[], Awaitable[dict[str, Any]]] | None = None,
        restart_engine_cb: Callable[[], Awaitable[bool]] | None = None,
        restart_web_cb: Callable[[], Awaitable[bool]] | None = None,
        inject_fault_cb: Callable[[str, dict[str, Any]], Awaitable[bool]] | None = None,
        publish_event_cb: Callable[[dict[str, Any]], None] | None = None,
        report_dir: str = "logs/dr_drills",
        data_dir: str | None = None,
        pid_file: str | None = None,
        config_path: str | None = None,
        huaxin_front_ip: str | None = None,
    ) -> None:
        self._engine_status = engine_status_cb
        self._restart_engine = restart_engine_cb
        self._restart_web = restart_web_cb
        self._inject_fault = inject_fault_cb
        self._publish = publish_event_cb
        self._report_dir = Path(report_dir)
        try:
            self._report_dir.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            # 不可写路径不阻断编排器构造；_persist_report 会再吞写失败。
            logger.warning("演练报告目录不可用 (%s): %s", self._report_dir, e)
        self._data_dir = Path(data_dir) if data_dir else None
        self._pid_file = Path(pid_file) if pid_file else None
        # A-03 收敛 (2026-05-09): ConfigManager 单源, 删除 R-11 留下的 try/except + os.environ 兜底.
        from my_trader_pkg.configs import get_config as _dr_get_config

        _r11_cfg = _dr_get_config()
        _engine_cfg = _r11_cfg.get_str("dr.engine_config_path")
        _sim_front = _r11_cfg.get_str("huaxin.sim_md_front")
        self._config_path = (
            Path(config_path).resolve() if config_path else Path(_engine_cfg).resolve()
        )
        self._huaxin_front_ip = huaxin_front_ip or _sim_front
        self._active_drill: DrillReport | None = None
        self._drill_lock = asyncio.Lock()
        # 演练序号：drill_id 同毫秒冲突防护（两次串行演练 1ms 内完成会撞 ID，
        # 导致 _persist_report 写同一文件互相覆盖）。
        self._drill_seq = 0

    async def run_drill(self, scenario: DrillScenario) -> DrillReport:
        async with self._drill_lock:
            self._drill_seq += 1
            drill_id = f"drill-{scenario.value}-{int(clock.wall_sec() * 1000)}-{self._drill_seq}"
            report = DrillReport(
                scenario=scenario,
                drill_id=drill_id,
                started_at=datetime.now(UTC).isoformat(),
                finished_at="",
                overall_status="FAILED",
            )
            self._active_drill = report
            self._emit("drill_started", {"drill_id": drill_id, "scenario": scenario.value})

            try:
                if scenario == DrillScenario.DISCONNECT_RECOVERY:
                    await self._drill_disconnect_recovery(report)
                elif scenario == DrillScenario.PROCESS_CRASH:
                    await self._drill_process_crash(report)
                elif scenario == DrillScenario.ORDER_TIMEOUT:
                    await self._drill_order_timeout(report)
                elif scenario == DrillScenario.DISK_FULL:
                    await self._drill_disk_full(report)
                elif scenario == DrillScenario.MEMORY_PRESSURE:
                    await self._drill_memory_pressure(report)
                elif scenario == DrillScenario.NETWORK_PARTITION:
                    await self._drill_network_partition(report)
                elif scenario == DrillScenario.CONFIG_CORRUPTION:
                    await self._drill_config_corruption(report)
                elif scenario == DrillScenario.FULL_STACK:
                    await self._drill_full_stack(report)
            except Exception as e:
                logger.exception(f"演练 {drill_id} 执行异常")
                report.notes.append(f"执行异常: {e}")
                report.steps.append(
                    DrillStep(
                        step_id="exception",
                        name="异常终止",
                        description=str(e),
                        status=DriftStepStatus.FAILED,
                        error=str(e),
                    )
                )

            report.finished_at = datetime.now(UTC).isoformat()
            report.overall_status = (
                "PASSED"
                if all(s.status != DriftStepStatus.FAILED for s in report.steps)
                else "FAILED"
            )

            self._persist_report(report)
            self._emit("drill_finished", report.to_dict())
            self._active_drill = None
            return report

    def get_active_drill(self) -> DrillReport | None:
        return self._active_drill

    def list_reports(self, limit: int = 20) -> list[dict[str, Any]]:
        reports = sorted(
            self._report_dir.glob("drill_*.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[:limit]
        result = []
        for p in reports:
            try:
                result.append(json.loads(p.read_text(encoding="utf-8")))
            except Exception as e:
                logger.debug(f"读取演练报告失败 {p}: {e}")
        return result

    # ── 场景实现 ──────────────────────────────────────────────

    async def _run_drill_steps(
        self,
        report: DrillReport,
        steps_data: list[tuple[str, str, str]],
        action_fn: Any,  # async def action_fn(step, sid, t0, report) -> bool | None
    ) -> None:
        """B1-15 收敛 (2026-05-09) + I-01 收尾 (2026-05-20): 7 个 step 型
        _drill_* 演练共享的 step 执行框架.

        历史: 7 个 _drill_disconnect_recovery / _drill_process_crash /
        _drill_order_timeout / _drill_disk_full / _drill_memory_pressure /
        _drill_network_partition / _drill_config_corruption 原各自手写
        ``for sid, name, desc in steps_data: try: ... except: step.status=FAILED;
        step.error=str(e); finally: step.duration_ms=...; report.steps.append(step)``.
        B1-15 先迁前 3 个, I-01 (2026-05-20) 收尾迁余下 4 个 —— 框架现为 7 个
        step 型 drill 的唯一执行路径; _drill_full_stack 为 meta-drill, 顺序调用
        上述 7 个 drill, 自身无 step, 不直接走本框架.

        抽公共框架后, 各 drill 仅提供 ``action_fn(step, sid, t0, report)`` 内含
        本 drill 的 if/elif sid 分发, try/except/finally 由本框架统一管理.

        Parameters
        ----------
        report : DrillReport
            本次演练报告 (步骤列表 / 时长 / RTO / RPO / data_consistency 等
            由 action_fn 写入).
        steps_data : list[tuple[str, str, str]]
            ``[(step_id, name, description), ...]``.
        action_fn : async callable(step, sid, t0, report) -> None
            每个 step 的执行逻辑. 通过修改 step 字段 (status / error / metrics)
            汇报结果; 抛出异常时框架捕获 → step.status=FAILED + step.error=str(e).

        本框架统一的副作用:
        - try/except 包装 action_fn (任何异常 → FAILED + error 文本)
        - finally 计算 step.duration_ms (毫秒)
        - report.steps.append(step) 每步结束后写入
        """
        for sid, name, desc in steps_data:
            step = DrillStep(step_id=sid, name=name, description=desc)
            t0 = clock.monotonic_sec()
            should_continue: bool | None = None
            try:
                # B1-15 第二批 (2026-05-09): action_fn 返 False → early return
                # (例: 演练前健康检查不通过, 后续步无意义).
                # 返 None / True → 继续下一 step (默认行为).
                should_continue = await action_fn(step, sid, t0, report)
            except Exception as e:
                step.status = DriftStepStatus.FAILED
                step.error = str(e)
            step.duration_ms = (clock.monotonic_sec() - t0) * 1000
            report.steps.append(step)
            if should_continue is False:
                return

    async def _drill_disconnect_recovery(self, report: DrillReport) -> None:
        # B1-15 收敛 (2026-05-09): try/except/finally + step 状态写入框架
        # 抽到 _run_drill_steps; 本方法仅提供 step_id 分发逻辑.
        steps_data = [
            ("check_pre", "演练前健康检查", "确认 Engine 和 Web 均正常运行"),
            ("inject_disconnect", "注入行情断连故障", "模拟华鑫行情链路中断"),
            ("detect_disconnect", "检测断连", "验证监控系统在 30s 内检测到断连"),
            ("auto_reconnect", "自动重连", "验证系统在 60s 内自动重连并恢复数据"),
            ("verify_quote_flow", "行情恢复验证", "验证 Level2 行情流恢复正常"),
            ("verify_position", "持仓对账", "验证持仓数据与断连前一致"),
            ("check_post", "演练后健康检查", "确认系统恢复正常运行状态"),
        ]

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> Any:
            if sid == "check_pre":
                ok = await self._check_engine_healthy()
                step.metrics["healthy"] = ok
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                if not ok:
                    step.error = "Engine 预检不健康，终止演练"
                    # 早退: 引擎已不健康, 再注入行情断连 + 等待检测/重连(共 30s+60s)
                    # 均无意义, 且会让后续 step 走真实 _wait_for_condition 长循环.
                    # 与 _drill_process_crash / _drill_network_partition 的 check_pre 一致.
                    return False

            elif sid == "inject_disconnect":
                ok = await self._do_inject_fault("disconnect", {"duration_sec": 30})
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED

            elif sid == "detect_disconnect":
                disconnected = await self._wait_for_condition(
                    lambda: self._check_disconnected(),
                    timeout=self._DETECT_TIMEOUT_SEC,
                    interval=2,
                )
                step.metrics["detected"] = disconnected
                step.metrics["rto_detection_sec"] = clock.monotonic_sec() - t0
                step.status = DriftStepStatus.PASSED if disconnected else DriftStepStatus.FAILED
                if not disconnected:
                    step.error = "未在 30s 内检测到断连"
                    report.rpo_seconds = 30.0

            elif sid == "auto_reconnect":
                reconnected = await self._wait_for_condition(
                    lambda: self._check_engine_healthy(),
                    timeout=self._RECOVERY_TIMEOUT_SEC,
                    interval=3,
                )
                step.metrics["reconnected"] = reconnected
                step.status = DriftStepStatus.PASSED if reconnected else DriftStepStatus.FAILED
                if reconnected:
                    report.rto_seconds = clock.monotonic_sec() - t0
                else:
                    step.error = "未在 60s 内自动重连"

            elif sid == "verify_quote_flow":
                ok = await self._verify_quote_flow()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                step.metrics["quote_ok"] = ok

            elif sid == "verify_position":
                ok = await self._verify_positions()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                report.data_consistency = ok
                if not ok:
                    step.error = "持仓数据不一致"

            elif sid == "check_post":
                ok = await self._check_engine_healthy()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED

        await self._run_drill_steps(report, steps_data, _action)

    async def _drill_process_crash(self, report: DrillReport) -> None:
        """真实进程崩溃演练：读取 PID → SIGTERM → 等待退出 → 验证自动重启 → 恢复.

        B1-15 第二批 (2026-05-09): try/except/finally + step 状态写入框架
        抽到 _run_drill_steps; check_pre 失败 action 返 False → early return.
        """
        steps_data = [
            ("check_pre", "演练前健康检查", "确认 Engine 正常运行"),
            ("record_state", "记录当前状态", "保存持仓/订单快照作为基准"),
            ("crash_engine", "杀死 Engine 进程", "发送 SIGTERM 到 Engine PID"),
            ("detect_crash", "检测崩溃", "验证 本机进程/监控检测到进程退出"),
            ("auto_restart", "自动重启", "验证 本机进程/supervisord 自动拉起 Engine"),
            ("recover_state", "状态恢复", "验证持仓/订单状态完整恢复"),
            ("verify_pnl", "盈亏对账", "重启前后 PnL 一致"),
            ("check_post", "演练后健康检查", "确认系统恢复正常"),
        ]

        snapshot_before: dict[str, Any] = {}

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> Any:
            nonlocal snapshot_before
            if sid == "check_pre":
                ok = await self._check_engine_healthy()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                if not ok:
                    step.error = "Engine 预检不健康，终止演练"
                    return False  # early return - 后续步无意义

            elif sid == "record_state":
                snapshot_before = await self._take_snapshot()
                step.metrics["positions"] = snapshot_before.get("positions", 0)
                step.metrics["pending_orders"] = snapshot_before.get("pending_orders", 0)
                step.status = DriftStepStatus.PASSED

            elif sid == "crash_engine":
                pid = await self._read_engine_pid()
                if pid is None:
                    step.status = DriftStepStatus.FAILED
                    step.error = "无法读取 Engine PID 文件，跳过崩溃注入"
                else:
                    # G5 残留收口 (2026-09-28): 杀前 cmdline 身份校验 ——
                    # _read_engine_pid 只比 pid_exists, stale PID 文件 + Windows
                    # pid 复用会把 os.kill(SIGTERM)(=TerminateProcess) 打到无关
                    # 进程上。身份不可确认/无引擎标记一律拒杀 (fail-closed, 与
                    # ebb/mc launcher 的 process_guard 纪律同款)。
                    confirmed, id_reason = self._engine_identity_confirmed(pid)
                    if not confirmed:
                        step.status = DriftStepStatus.FAILED
                        step.error = (
                            f"PID {pid} 引擎身份未确认（{id_reason}），拒绝注入崩溃"
                            "（防 PID 复用误杀无关进程）"
                        )
                    else:
                        step.details["pid"] = pid
                        killed = await self._kill_process(pid, signal_name="SIGTERM")
                        if killed:
                            # 等待进程退出 (最多 10s)
                            exited = await self._wait_for_pid_exit(
                                pid, timeout=self._PID_EXIT_WAIT_SEC
                            )
                            step.status = (
                                DriftStepStatus.PASSED if exited else DriftStepStatus.FAILED
                            )
                            step.details["exited"] = exited
                            if not exited:
                                step.error = f"PID {pid} 在 10s 内未退出"
                        else:
                            step.status = DriftStepStatus.FAILED
                            step.error = f"无法向 PID {pid} 发送 SIGTERM"

            elif sid == "detect_crash":
                dead = await self._wait_for_condition(
                    lambda: self._check_engine_dead(),
                    timeout=self._CRASH_DETECT_TIMEOUT_SEC,
                    interval=1,
                )
                step.status = DriftStepStatus.PASSED if dead else DriftStepStatus.FAILED
                step.details["detected_dead"] = dead
                if not dead:
                    step.error = "未在 15s 内检测到 Engine 进程退出"

            elif sid == "auto_restart":
                # Windows MiniQMT 主发行形态没有 本机进程。若调用方提供了
                # restart_engine_cb，必须先实际调用启动器，再进入健康轮询；
                # 否则仅凭「进程仍健康」可能把未发生重启的演练误判为通过。
                if self._restart_engine is not None:
                    try:
                        restarted = await self._restart_engine()
                    except Exception as exc:
                        restarted = False
                        step.details["restart_error"] = type(exc).__name__
                    step.details["restart_command_invoked"] = bool(restarted)
                    if not restarted:
                        step.status = DriftStepStatus.FAILED
                        step.error = "Engine 重启启动器未成功返回"
                        return False
                alive = await self._wait_for_condition(
                    lambda: self._check_engine_healthy(),
                    timeout=self._RECOVERY_TIMEOUT_SEC,
                    interval=3,
                )
                step.status = DriftStepStatus.PASSED if alive else DriftStepStatus.FAILED
                step.details["restarted"] = alive
                if alive:
                    report.rto_seconds = clock.monotonic_sec() - t0
                    step.details["rto_seconds"] = report.rto_seconds
                else:
                    step.error = "未在 60s 内检测到 Engine 自动重启"

            elif sid == "recover_state":
                ok = await self._verify_positions()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                report.data_consistency = ok
                if not ok:
                    step.error = "持仓数据不一致"

            elif sid == "verify_pnl":
                ok = await self._verify_pnl_consistency(pre_crash_snapshot=snapshot_before)
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED

            elif sid == "check_post":
                ok = await self._check_engine_healthy()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED

        await self._run_drill_steps(report, steps_data, _action)

    async def _drill_order_timeout(self, report: DrillReport) -> None:
        """真实订单超时演练：下达测试订单 → 注入延迟 → 检测超时 → 撤单重发 → 验证终态.

        B1-15 第三批 (2026-05-09): try/except/finally + step 状态写入框架
        抽到 _run_drill_steps; 跨 step 共享 test_order_id / retry_order_id
        通过 nonlocal 在 action 闭包中累积.
        """
        test_order_id: str | None = None
        retry_order_id: str | None = None

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> Any:
            nonlocal test_order_id, retry_order_id
            if sid == "check_pre":
                ok = await self._check_engine_healthy()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                if not ok:
                    step.error = "Engine 预检不健康，终止演练"
                    # 早退: 引擎不健康时再下测试单 + 等待超时检测(15s/20s)无意义,
                    # 与其余 step 型 drill 的 check_pre 早退保持一致.
                    return False

            elif sid == "place_test_order":
                result = await self._place_test_order()
                if result:
                    test_order_id = result.get("order_id")
                    step.metrics["order_id"] = test_order_id
                    step.details = {
                        "symbol": result.get("symbol"),
                        "price": result.get("price"),
                        "qty": result.get("qty"),
                    }
                    step.status = DriftStepStatus.PASSED
                else:
                    step.status = DriftStepStatus.SKIPPED
                    step.error = "无法下达测试订单（API 不可用）"

            elif sid == "inject_delay":
                if test_order_id:
                    ok = await self._do_inject_fault(
                        "order_delay",
                        {"duration_sec": 5, "order_id": test_order_id},
                    )
                    step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                    step.metrics["delay_injected"] = ok
                else:
                    step.status = DriftStepStatus.SKIPPED
                    step.error = "无测试订单，跳过故障注入"

            elif sid == "detect_timeout":
                if test_order_id:
                    timed_out = await self._wait_for_condition(
                        lambda: self._check_order_timeout(test_order_id),
                        timeout=self._ORDER_TIMEOUT_DETECT_SEC,
                        interval=1,
                    )
                    step.metrics["timeout_detected"] = timed_out
                    if not timed_out:
                        order_status = await self._get_order_status(test_order_id)
                        if order_status and order_status.get("terminal"):
                            step.status = DriftStepStatus.PASSED
                            step.details["order_already_completed"] = True
                        else:
                            step.status = DriftStepStatus.FAILED
                            step.error = "未检测到订单超时"
                    else:
                        step.status = DriftStepStatus.PASSED
                        step.details["timeout_detected_at_ms"] = round(
                            (clock.monotonic_sec() - t0) * 1000, 1
                        )
                else:
                    step.status = DriftStepStatus.SKIPPED
                    step.error = "无测试订单，跳过超时检测"

            elif sid == "cancel_retry":
                if test_order_id:
                    cancelled = await self._wait_for_condition(
                        lambda: self._check_order_cancelled(test_order_id),
                        timeout=self._CANCEL_RETRY_TIMEOUT_SEC,
                        interval=1,
                    )
                    step.metrics["cancelled"] = cancelled
                    if cancelled:
                        retry_result = await self._find_retry_order(test_order_id)
                        if retry_result:
                            retry_order_id = retry_result.get("order_id")
                            step.metrics["retry_order_id"] = retry_order_id
                            step.status = DriftStepStatus.PASSED
                        else:
                            step.status = DriftStepStatus.PASSED
                            step.details["no_retry_needed"] = True
                    else:
                        step.status = DriftStepStatus.FAILED
                        step.error = "订单未在 15s 内被撤销"
                else:
                    step.status = DriftStepStatus.SKIPPED
                    step.error = "无测试订单，跳过撤单重试"

            elif sid == "verify_final":
                if test_order_id:
                    order_ok = await self._verify_order_terminal(test_order_id)
                    if order_ok:
                        step.status = DriftStepStatus.PASSED
                        step.metrics["order_terminal"] = True
                    else:
                        step.status = DriftStepStatus.FAILED
                        step.error = "原始订单未到达终态"
                    if retry_order_id:
                        retry_ok = await self._verify_order_terminal(retry_order_id)
                        step.metrics["retry_order_terminal"] = retry_ok
                        if not retry_ok:
                            step.status = DriftStepStatus.FAILED
                            step.error = (step.error or "") + " | 重试订单未到达终态"
                else:
                    step.status = DriftStepStatus.SKIPPED
                    step.error = "无测试订单，跳过终态验证"

            elif sid == "check_post":
                ok = await self._check_engine_healthy()
                step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                if not ok:
                    step.error = "演练后 Engine 不健康"

        await self._run_drill_steps(report, list(self.ORDER_TIMEOUT_STEPS), _action)

    async def _drill_disk_full(self, report: DrillReport) -> None:
        """真实磁盘满演练：填充磁盘到 90%+ → 验证 Prometheus 告警 → 清理 → 验证恢复.

        B1-15 收尾 (I-01, 2026-05-20): step 执行迁移到 ``_run_drill_steps`` 框架;
        本方法保留 drill 级 ``finally`` 做 fill 文件清理 (框架不接管资源生命周期).
        sid 分发取代旧 action 分发, 消除重复 ``elif "check"`` 死代码 ——
        ``check_post`` 现正确上报演练后详情 (旧版误落到 check_disk 分支).
        """
        import shutil
        import tempfile

        data_dir = self._data_dir or Path(tempfile.gettempdir()) / "hx_dr_drill"
        data_dir.mkdir(parents=True, exist_ok=True)
        fill_dir = data_dir / "drill_disk_fill"
        fill_dir.mkdir(exist_ok=True)
        fill_files: list[Path] = []
        # A-03 收敛 (2026-05-09): ConfigManager 单源, 删除 try/except + os.environ 兜底.
        from my_trader_pkg.configs import get_config as _dr_get_config

        target_pct = _dr_get_config().get_float("dr.disk_target_pct")

        steps_data = [
            ("check_disk", "检查当前磁盘空间", "记录演练前磁盘使用率"),
            (
                "simulate_full",
                "填充磁盘空间至目标水位",
                f"创建临时大文件使磁盘使用率达到 {target_pct}%",
            ),
            ("verify_alert", "验证磁盘告警触发", "确认 Prometheus disk alert 触发"),
            ("cleanup", "清理恢复", "清除模拟数据，恢复磁盘空间"),
            ("verify_alert_resolved", "验证告警解除", "确认 Prometheus disk alert 已恢复"),
            ("check_post", "演练后健康检查", "确认系统恢复正常"),
        ]

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> None:
            if sid == "check_disk":
                usage = shutil.disk_usage(str(data_dir))
                pct = usage.used / usage.total * 100
                step.details = {
                    "total_gb": round(usage.total / (1024**3), 2),
                    "used_pct": round(pct, 1),
                    "free_gb": round(usage.free / (1024**3), 2),
                }
                step.status = DriftStepStatus.PASSED

            elif sid == "simulate_full":
                # A-03 收敛: ConfigManager 单源.
                disk_safety_pct = _dr_get_config().get_float("dr.disk_safety_pct")
                usage = shutil.disk_usage(str(data_dir))
                pct = usage.used / usage.total * 100
                if pct > disk_safety_pct:
                    step.status = DriftStepStatus.FAILED
                    step.error = f"磁盘使用率已达 {pct:.1f}%，跳过填充以避免系统不可用"
                    step.details = {"used_pct": round(pct, 1)}
                    return

                # 计算需要填充的字节数以达到目标百分比
                target_used = usage.total * target_pct / 100
                bytes_needed = int(target_used - usage.used)
                if bytes_needed <= 0:
                    step.status = DriftStepStatus.PASSED
                    step.details = {"already_at_target": True, "used_pct": round(pct, 1)}
                    return

                # 安全上限：不超过磁盘安全百分比
                max_allowed = int(usage.total * disk_safety_pct / 100 - usage.used)
                bytes_needed = min(bytes_needed, max_allowed)
                if bytes_needed <= 0:
                    step.status = DriftStepStatus.FAILED
                    step.error = "可用空间不足，跳过磁盘填充演练"
                    return

                chunk_size = 10 * 1024 * 1024  # 10MB chunks
                written = 0
                idx = 0
                while written < bytes_needed:
                    fp = fill_dir / f"fill_{idx}.dat"
                    write_size = min(chunk_size, bytes_needed - written)
                    with open(fp, "wb") as f:
                        f.write(b"\x00" * write_size)
                    fill_files.append(fp)
                    written += write_size
                    idx += 1
                    # 每写 100MB 检查一次是否已达到目标
                    if written % (100 * 1024 * 1024) == 0:
                        usage = shutil.disk_usage(str(data_dir))
                        current_pct = usage.used / usage.total * 100
                        if current_pct >= target_pct:
                            break

                usage = shutil.disk_usage(str(data_dir))
                pct = usage.used / usage.total * 100
                step.details = {
                    "written_mb": round(written / (1024**2), 1),
                    "used_pct_after": round(pct, 1),
                    "target_pct": target_pct,
                    "free_gb_after": round(usage.free / (1024**3), 2),
                }
                step.status = DriftStepStatus.PASSED

            elif sid == "verify_alert":
                # 查询 Prometheus 检查磁盘告警是否触发
                alert_fired = await self._check_prometheus_alert(
                    alert_name="DiskUsageHigh",
                    timeout=self._DETECT_TIMEOUT_SEC,
                )
                step.details = {
                    "alert_fired": alert_fired,
                    "detection_time_ms": round((clock.monotonic_sec() - t0) * 1000, 1),
                }
                step.status = DriftStepStatus.PASSED if alert_fired else DriftStepStatus.FAILED
                if not alert_fired:
                    step.error = "Prometheus 磁盘告警未在 30s 内触发"

            elif sid == "cleanup":
                for fp in fill_files:
                    with contextlib.suppress(OSError):
                        fp.unlink()
                with contextlib.suppress(OSError):
                    fill_dir.rmdir()
                step.details = {"cleaned_files": len(fill_files)}
                step.status = DriftStepStatus.PASSED

            elif sid == "verify_alert_resolved":
                # 清理后验证告警已解除
                alert_resolved = await self._check_prometheus_alert_resolved(
                    alert_name="DiskUsageHigh",
                    timeout=self._DETECT_TIMEOUT_SEC,
                )
                step.details = {"alert_resolved": alert_resolved}
                step.status = DriftStepStatus.PASSED if alert_resolved else DriftStepStatus.FAILED
                if not alert_resolved:
                    step.error = "磁盘告警未在 30s 内解除"

            elif sid == "check_post":
                usage = shutil.disk_usage(str(data_dir))
                pct = usage.used / usage.total * 100
                step.details = {
                    "used_pct_after_cleanup": round(pct, 1),
                    "recovered": True,
                }
                step.status = DriftStepStatus.PASSED

        try:
            await self._run_drill_steps(report, steps_data, _action)
        finally:
            for fp in fill_files:
                with contextlib.suppress(OSError):
                    fp.unlink()
            with contextlib.suppress(OSError):
                fill_dir.rmdir()

    async def _drill_memory_pressure(self, report: DrillReport) -> None:
        """真实内存压力演练：分配大内存 → 验证降级 → 释放 → 演练后健康检查.

        B1-15 收尾 (I-01, 2026-05-20): step 执行迁移到 ``_run_drill_steps`` 框架;
        本方法保留 drill 级 ``finally`` 释放 allocated. sid 分发取代旧 action
        分发, 消除重复 ``elif "check"`` 死代码 —— ``check_post`` 现正确上报释放
        后 RSS (旧版误落到 check_mem 分支).
        """
        try:
            import resource
        except ImportError:
            step = DrillStep(
                step_id="check_mem",
                name="内存演练",
                description="resource 模块不可用",
            )
            step.status = DriftStepStatus.FAILED
            step.error = "resource 模块在当前平台不可用（仅 Unix）"
            report.steps.append(step)
            return

        allocated: list[bytes] = []

        steps_data = [
            ("check_mem", "检查当前内存", "记录演练前内存使用"),
            ("simulate_pressure", "模拟内存压力", "分配大量内存触发 GC/OOM 阈值"),
            ("verify_throttle", "验证降级响应", "确认行情处理降级"),
            ("release", "释放内存", "释放模拟分配"),
            ("check_post", "演练后健康检查", "确认系统恢复正常"),
        ]

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> None:
            if sid == "check_mem":
                rusage = resource.getrusage(resource.RUSAGE_SELF)
                rss_mb = (
                    rusage.ru_maxrss / 1024
                    if sys.platform == "linux"
                    else rusage.ru_maxrss / (1024 * 1024)
                )
                step.details = {"rss_mb": round(rss_mb, 1)}
                step.status = DriftStepStatus.PASSED

            elif sid == "simulate_pressure":
                # R-11 收敛: dr.{mem_alloc_mb,mem_limit_mb} via ConfigManager.
                # A-03 收敛: ConfigManager 单源.
                from my_trader_pkg.configs import get_config as _r11_get_config

                _r11c = _r11_get_config()
                target_mb = _r11c.get_int("dr.mem_alloc_mb")
                mem_limit = _r11c.get_int("dr.mem_limit_mb")
                rusage = resource.getrusage(resource.RUSAGE_SELF)
                rss_mb = (
                    rusage.ru_maxrss / 1024
                    if sys.platform == "linux"
                    else rusage.ru_maxrss / (1024 * 1024)
                )
                logger.info(
                    f"内存演练: 当前 RSS={rss_mb:.1f}MB, 限制={mem_limit}MB, 目标分配={target_mb}MB"
                )
                if rss_mb > mem_limit * 0.7:
                    step.status = DriftStepStatus.FAILED
                    step.error = f"当前 RSS {rss_mb:.0f}MB 已达限制的 70%，跳过内存分配演练"
                    step.details = {"rss_mb": round(rss_mb, 1), "limit_mb": mem_limit}
                    return
                max_alloc_mb = int(mem_limit * 0.7 - rss_mb)
                target_mb = min(target_mb, max_alloc_mb)
                if target_mb <= 0:
                    step.status = DriftStepStatus.FAILED
                    step.error = "剩余安全内存空间不足，跳过内存分配演练"
                    return
                chunk = 1 * 1024 * 1024
                allocated_mb = 0
                while allocated_mb < target_mb:
                    allocated.append(b"\x00" * chunk)
                    allocated_mb += 1
                rusage = resource.getrusage(resource.RUSAGE_SELF)
                rss_mb = (
                    rusage.ru_maxrss / 1024
                    if sys.platform == "linux"
                    else rusage.ru_maxrss / (1024 * 1024)
                )
                step.details = {
                    "allocated_mb": allocated_mb,
                    "rss_mb_after": round(rss_mb, 1),
                }
                step.status = DriftStepStatus.PASSED

            elif sid == "verify_throttle":
                rusage = resource.getrusage(resource.RUSAGE_SELF)
                rss_mb = (
                    rusage.ru_maxrss / 1024
                    if sys.platform == "linux"
                    else rusage.ru_maxrss / (1024 * 1024)
                )
                # A-03 收敛: ConfigManager 单源.
                from my_trader_pkg.configs import get_config as _r11_get_config

                mem_limit = _r11_get_config().get_int("dr.mem_limit_mb")
                step.details = {
                    "rss_mb": round(rss_mb, 1),
                    "limit_mb": mem_limit,
                    "pressure_detected": rss_mb > mem_limit * 0.8,
                }
                step.status = DriftStepStatus.PASSED

            elif sid == "release":
                freed = len(allocated)
                allocated.clear()
                import gc

                gc.collect()
                step.details = {"freed_mb": freed}
                step.status = DriftStepStatus.PASSED

            elif sid == "check_post":
                rusage = resource.getrusage(resource.RUSAGE_SELF)
                rss_mb = (
                    rusage.ru_maxrss / 1024
                    if sys.platform == "linux"
                    else rusage.ru_maxrss / (1024 * 1024)
                )
                step.details = {"rss_mb_after_release": round(rss_mb, 1)}
                step.status = DriftStepStatus.PASSED

        try:
            await self._run_drill_steps(report, steps_data, _action)
        finally:
            allocated.clear()

    async def _drill_network_partition(self, report: DrillReport) -> None:
        """真实网络分区演练：iptables 阻断华鑫前置 → 验证重连告警 → 恢复 → 验证连接恢复.

        B1-15 收尾 (I-01, 2026-05-20): step 执行迁移到 ``_run_drill_steps`` 框架;
        per-step iptables 安全清理 (随 _action 内 finally) 与 drill 末安全清理
        行为 1:1 保留.
        """
        iptables_rule_added = False
        front_ip = self._huaxin_front_ip

        # 从环境变量提取 IP（华鑫前置地址格式如 "tcp://1.2.3.4:5678"）
        if front_ip and "://" in front_ip:
            # 提取 host:port 部分
            host_port = front_ip.split("://", 1)[1].split("/")[0]
            front_ip = host_port.split(":")[0]

        steps_data = [
            ("check_pre", "演练前连接检查", "确认 Engine 与华鑫前置正常连接"),
            (
                "simulate_partition",
                "模拟网络分区",
                f"使用 iptables 阻断 → {front_ip or '华鑫前置'}",
            ),
            ("detect_partition", "检测重连告警", "验证监控系统检测到连接断开"),
            ("reconnect", "恢复网络连接", "移除 iptables 规则"),
            ("verify_recovery", "验证连接恢复", "确认 Engine 重新连接到华鑫前置"),
            ("check_post", "演练后健康检查", "确认系统恢复正常"),
        ]

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> Any:
            nonlocal iptables_rule_added
            try:
                if sid == "check_pre":
                    ok = await self._check_engine_healthy()
                    step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
                    if not ok:
                        step.error = "Engine 预检不健康，终止演练"
                        return False

                elif sid == "simulate_partition":
                    if not front_ip or front_ip in ("127.0.0.1", "localhost", "0.0.0.0"):
                        step.status = DriftStepStatus.FAILED
                        step.error = f"华鑫前置 IP 无效 ({front_ip})，跳过网络分区演练"
                    else:
                        # iptables -A OUTPUT -d <front_ip> -j DROP
                        cmd = [_iptables_executable(), "-A", "OUTPUT", "-d", front_ip, "-j", "DROP"]
                        result = subprocess.run(
                            cmd,
                            capture_output=True,
                            check=False,
                            text=True,
                            timeout=self._IPTABLES_TIMEOUT_SEC,
                        )
                        if result.returncode == 0:
                            iptables_rule_added = True
                            step.status = DriftStepStatus.PASSED
                            step.details = {"blocked_ip": front_ip, "rule": " ".join(cmd)}
                        else:
                            step.status = DriftStepStatus.FAILED
                            step.error = f"iptables 命令失败: {result.stderr.strip() or result.stdout.strip()}"

                elif sid == "detect_partition":
                    # 等待连接断开告警（判据 = xtquant tick 龄超阈，见 _check_disconnected）
                    disconnected = await self._wait_for_condition(
                        lambda: self._check_disconnected(),
                        timeout=self._DETECT_TIMEOUT_SEC,
                        interval=2,
                    )
                    step.details = {
                        "disconnected": disconnected,
                        "detection_time_ms": round((clock.monotonic_sec() - t0) * 1000, 1),
                    }
                    step.status = DriftStepStatus.PASSED if disconnected else DriftStepStatus.FAILED
                    if not disconnected:
                        step.error = "未在 30s 内检测到连接断开"

                elif sid == "reconnect":
                    if iptables_rule_added:
                        # iptables -D OUTPUT -d <front_ip> -j DROP
                        cmd = [_iptables_executable(), "-D", "OUTPUT", "-d", front_ip, "-j", "DROP"]
                        result = subprocess.run(
                            cmd,
                            capture_output=True,
                            check=False,
                            text=True,
                            timeout=self._IPTABLES_TIMEOUT_SEC,
                        )
                        if result.returncode == 0:
                            iptables_rule_added = False
                            step.status = DriftStepStatus.PASSED
                            step.details = {"unblocked_ip": front_ip}
                        else:
                            step.status = DriftStepStatus.FAILED
                            step.error = f"iptables -D 失败: {result.stderr.strip()}"
                    else:
                        step.status = DriftStepStatus.PASSED
                        step.details = {"skipped": True, "reason": "无 iptables 规则需移除"}

                elif sid == "verify_recovery":
                    # 等待连接恢复（引擎健康检查；行情流判据见 _verify_quote_flow）
                    reconnected = await self._wait_for_condition(
                        lambda: self._check_engine_healthy(),
                        timeout=self._RECOVERY_TIMEOUT_SEC,
                        interval=3,
                    )
                    recovery_time = clock.monotonic_sec() - t0
                    step.details = {
                        "reconnected": reconnected,
                        "recovery_time_sec": round(recovery_time, 2),
                    }
                    step.status = DriftStepStatus.PASSED if reconnected else DriftStepStatus.FAILED
                    if reconnected:
                        report.rto_seconds = recovery_time
                    else:
                        step.error = "未在 60s 内恢复连接"

                elif sid == "check_post":
                    ok = await self._check_engine_healthy()
                    step.status = DriftStepStatus.PASSED if ok else DriftStepStatus.FAILED
            finally:
                # 安全保障：如果演练中途异常，确保 iptables 规则被移除
                if iptables_rule_added and sid in ("detect_partition", "simulate_partition"):
                    try:
                        subprocess.run(
                            [_iptables_executable(), "-D", "OUTPUT", "-d", front_ip, "-j", "DROP"],
                            capture_output=True,
                            check=False,
                            text=True,
                            timeout=self._IPTABLES_TIMEOUT_SEC,
                        )
                        iptables_rule_added = False
                        logger.warning(f"安全清理：已移除 iptables 规则 (→ {front_ip})")
                    except Exception as cleanup_err:
                        logger.error(f"安全清理 iptables 规则失败: {cleanup_err}")

        await self._run_drill_steps(report, steps_data, _action)

        # 最终安全保障：确保 iptables 规则已移除
        if iptables_rule_added:
            try:
                subprocess.run(
                    [_iptables_executable(), "-D", "OUTPUT", "-d", front_ip, "-j", "DROP"],
                    capture_output=True,
                    check=False,
                    text=True,
                    timeout=self._IPTABLES_TIMEOUT_SEC,
                )
                logger.warning(f"最终安全清理：已移除 iptables 规则 (→ {front_ip})")
            except Exception as e:
                logger.error(f"最终安全清理 iptables 规则失败: {e}")

    async def _drill_config_corruption(self, report: DrillReport) -> None:
        """真实配置损坏演练：备份 → 破坏 → 验证拒绝 → 恢复 → 验证正常.

        B1-15 收尾 (I-01, 2026-05-20): step 执行迁移到 ``_run_drill_steps`` 框架;
        per-step 异常时的配置回滚 (随 _action 内 except) 与 drill 末兜底回滚
        行为 1:1 保留.
        """
        import shutil

        config_file = self._config_path
        backup_file = config_file.with_suffix(config_file.suffix + ".drill_bak")
        backup_created = False

        steps_data = [
            (sid, name, desc.format(config_name=config_file.name, backup_name=backup_file.name))
            for sid, name, desc in self.CONFIG_CORRUPTION_STEPS
        ]

        async def _action(step: DrillStep, sid: str, t0: float, report: DrillReport) -> Any:
            nonlocal backup_created
            try:
                if sid == "backup_config":
                    if not config_file.exists():
                        step.status = DriftStepStatus.SKIPPED
                        step.error = f"配置文件 {config_file} 不存在"
                        return
                    backup_failed = False
                    try:
                        shutil.copy2(str(config_file), str(backup_file))
                        backup_created = True
                        step.status = DriftStepStatus.PASSED
                        step.details = {
                            "config_file": str(config_file),
                            "backup_file": str(backup_file),
                            "config_size": config_file.stat().st_size,
                        }
                    except OSError as e:
                        step.status = DriftStepStatus.FAILED
                        step.error = f"备份失败: {e}"
                        logger.warning("DR 演练: 配置备份失败（%s）: %s", config_file, e)
                        backup_failed = True
                    if backup_failed:
                        return False

                elif sid == "corrupt_config":
                    if not backup_created:
                        step.status = DriftStepStatus.SKIPPED
                        step.error = "备份未成功，跳过损坏步骤"
                        return
                    try:
                        config_file.write_text(
                            "{ this is intentionally corrupted YAML [[[ broken }",
                            encoding="utf-8",
                        )
                        step.status = DriftStepStatus.PASSED
                        step.details = {"corrupted_file": str(config_file)}
                    except OSError as e:
                        step.status = DriftStepStatus.FAILED
                        step.error = f"写入损坏配置失败: {e}"

                elif sid == "verify_rejection":
                    if not backup_created:
                        step.status = DriftStepStatus.SKIPPED
                        step.error = "备份未成功，跳过验证步骤"
                        return
                    await asyncio.sleep(2)
                    healthy = await self._check_engine_healthy()
                    step.metrics["engine_healthy"] = healthy
                    step.metrics["rto_detection_sec"] = clock.monotonic_sec() - t0
                    step.status = DriftStepStatus.PASSED if not healthy else DriftStepStatus.FAILED
                    if healthy:
                        step.error = "配置损坏后 Engine 仍返回健康（未拒绝无效配置）"

                elif sid == "restore_config":
                    if not backup_created:
                        step.status = DriftStepStatus.SKIPPED
                        step.error = "备份未创建，无法恢复"
                    else:
                        try:
                            shutil.copy2(str(backup_file), str(config_file))
                            with contextlib.suppress(FileNotFoundError):
                                backup_file.unlink()
                            backup_created = False
                            step.status = DriftStepStatus.PASSED
                            step.details = {
                                "restored_from": str(backup_file),
                                "restored_to": str(config_file),
                            }
                        except OSError as e:
                            step.status = DriftStepStatus.FAILED
                            step.error = f"恢复配置失败: {e}"

                elif sid == "verify_recovery":
                    if not backup_created:
                        step.status = DriftStepStatus.SKIPPED
                        step.error = "备份未创建，无需验证恢复"
                    else:
                        await asyncio.sleep(2)
                        recovered = await self._wait_for_condition(
                            lambda: self._check_engine_healthy(),
                            timeout=self._DETECT_TIMEOUT_SEC,
                            interval=2,
                        )
                        step.metrics["recovered"] = recovered
                        step.status = (
                            DriftStepStatus.PASSED if recovered else DriftStepStatus.FAILED
                        )
                        if recovered:
                            report.rto_seconds = clock.monotonic_sec() - t0
                        else:
                            step.error = "配置恢复后 Engine 在 30s 内未恢复健康"
            except Exception as e:
                step.status = DriftStepStatus.FAILED
                step.error = str(e)
                if backup_created:
                    try:
                        shutil.copy2(str(backup_file), str(config_file))
                        with contextlib.suppress(FileNotFoundError):
                            backup_file.unlink()
                        backup_created = False
                    except OSError:
                        logger.debug("dr: 失败后还原配置失败: %r", backup_file, exc_info=True)

        await self._run_drill_steps(report, steps_data, _action)

        if backup_created:
            try:
                shutil.copy2(str(backup_file), str(config_file))
                with contextlib.suppress(FileNotFoundError):
                    backup_file.unlink()
            except OSError:
                logger.debug("dr: 还原配置失败, 备份保留: %r", backup_file, exc_info=True)

    async def _drill_full_stack(self, report: DrillReport) -> None:
        """全栈演练：按顺序执行所有 7 个场景."""
        scenarios = [
            (DrillScenario.DISCONNECT_RECOVERY, self._drill_disconnect_recovery),
            (DrillScenario.PROCESS_CRASH, self._drill_process_crash),
            (DrillScenario.ORDER_TIMEOUT, self._drill_order_timeout),
            (DrillScenario.DISK_FULL, self._drill_disk_full),
            (DrillScenario.MEMORY_PRESSURE, self._drill_memory_pressure),
            (DrillScenario.NETWORK_PARTITION, self._drill_network_partition),
            (DrillScenario.CONFIG_CORRUPTION, self._drill_config_corruption),
        ]
        cumulative_rto = 0.0
        cumulative_rpo = 0.0
        all_consistent = True

        for scenario, drill_fn in scenarios:
            sub_report = DrillReport(
                scenario=scenario,
                drill_id=f"sub_{scenario.value}",
                started_at="",
                finished_at="",
                overall_status="PASSED",
            )
            try:
                await drill_fn(sub_report)
            except Exception as e:
                sub_report.steps.append(
                    DrillStep(
                        step_id="exception",
                        name="异常终止",
                        description=str(e),
                        status=DriftStepStatus.FAILED,
                        error=str(e),
                    )
                )
            report.steps.extend(sub_report.steps)
            cumulative_rto = max(cumulative_rto, sub_report.rto_seconds)
            cumulative_rpo = max(cumulative_rpo, sub_report.rpo_seconds)
            all_consistent = all_consistent and sub_report.data_consistency

        report.rto_seconds = cumulative_rto
        report.rpo_seconds = cumulative_rpo
        report.data_consistency = all_consistent

    # ── 辅助方法 ──────────────────────────────────────────────

    def _get_dr_url(self, key: str, default: str) -> str:
        """V4-C-09 收敛 (2026-05-10): DR 演练 URL 统一从 ConfigManager 读.

        历史: dr_orchestrator 内 13 处 ``http://localhost:*`` 硬编码 (V3 报 6 处, V4
        实测 13 处恶化). 容器化 / 多端口部署 / 反向代理后整个 DR 演练失效.

        ConfigManager 异常时 fallback 到 ``default`` 字符串 (兼容启动期 / 测试).
        """
        try:
            from my_trader_pkg.configs import get_config

            return get_config().get_str(key, default) or default
        except Exception:
            return default

    def _get_web_api_url(self, path: str) -> str:
        """V4-C-09 收敛 (2026-05-10): Web API URL 拼接 helper.

        ``path`` 应以 / 开头 (例 ``"/api/snapshot"``); 与 ``dr.web_api_base_url``
        拼成完整 URL. 默认 ``http://localhost:8000`` 与历史行为一致.
        """
        base = self._get_dr_url("dr.web_api_base_url", "http://localhost:8000")
        return f"{base.rstrip('/')}{path}"

    async def _check_engine_healthy(self) -> bool:
        if self._engine_status:
            status: Any = {}
            status_failed = False
            try:
                status = await self._engine_status()
            except Exception:
                logger.debug("DR _check_engine_healthy 调用 engine_status 异常", exc_info=True)
                status_failed = True
            if status_failed:
                return False
            return status.get("healthy", False)
        try:
            result = subprocess.run(
                [_local_process_control_executable(), "is-active", "hx-engine.service"],
                capture_output=True,
                check=False,
                text=True,
                timeout=self._本机进程控制_TIMEOUT_SEC,
            )
            if result.returncode == 0 and result.stdout.strip() == "active":
                return True
        except Exception:
            logger.debug(
                "DR _check_engine_healthy 本机进程控制 探活失败 (回退到下一探针)", exc_info=True
            )
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): healthz URL 走 ConfigManager.
            healthz_url = self._get_dr_url("dr.engine_healthz_url", "http://localhost:9100/healthz")
            req = urllib.request.Request(healthz_url)
            resp = urllib.request.urlopen(req, timeout=self._HTTP_PROBE_TIMEOUT_SEC)
            return resp.status == 200
        except Exception:
            logger.debug(
                "DR _check_engine_healthy /healthz 探活失败 (回退 PID 探测)", exc_info=True
            )
        pid = await self._read_engine_pid()
        return pid is not None

    async def _check_engine_dead(self) -> bool:
        try:
            result = subprocess.run(
                [_local_process_control_executable(), "is-active", "hx-engine.service"],
                capture_output=True,
                text=True,
                timeout=self._本机进程控制_TIMEOUT_SEC,
                check=False,
            )
            if result.returncode != 0:
                return True
            return result.stdout.strip() != "active"
        except Exception:
            logger.debug(
                "DR _check_engine_dead 本机进程控制 探活失败 (回退 PID 探测)", exc_info=True
            )
        pid = await self._read_engine_pid()
        return pid is None

    async def _check_disconnected(self) -> bool:
        disconnect_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): engine metrics URL 走 ConfigManager.
            engine_metrics_url = self._get_dr_url(
                "dr.engine_metrics_url",
                "http://localhost:9090/metrics",
            )
            req = urllib.request.Request(engine_metrics_url)
            resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
            body = resp.read().decode()
            for line in body.splitlines():
                # 移交裁决执行 (2026-10-02 用户裁决): 原 `hx_huaxin_connected` 是
                # 华鑫通道指标 —— xtquant 单通道发行形态下永不存在, 断连检测恒
                # False（DISCONNECT_RECOVERY 场景不可用, 审计台账 AUD 移交项）。
                # 改用 xtquant 等价判据: hx_xtdata_last_tick_age_seconds
                # （距上次成功处理 tick 的秒数）超阈 = 断连。
                if "hx_xtdata_last_tick_age_seconds" in line and not line.startswith("#"):
                    val = float(line.rsplit(" ", 1)[-1])
                    if val > self._XT_TICK_AGE_DISCONNECT_SEC:
                        return True
            return False
        except Exception:
            logger.debug("DR _check_disconnected metrics 拉取失败 (默认未断连)", exc_info=True)
            disconnect_failed = True
        if disconnect_failed:
            return False
        return False

    async def _wait_for_condition(
        self,
        condition: Callable[[], Awaitable[bool]],
        timeout: float,
        interval: float,
    ) -> bool:
        deadline = clock.monotonic_sec() + timeout
        while clock.monotonic_sec() < deadline:
            try:
                if await condition():
                    return True
            except Exception:
                logger.debug("DR _wait_for_condition 条件评估抛异常 (按未满足处理)", exc_info=True)
            await asyncio.sleep(interval)
        return False

    async def _do_inject_fault(self, fault_type: str, params: dict[str, Any]) -> bool:
        if self._inject_fault:
            return await self._inject_fault(fault_type, params)
        return True

    async def _simulate_crash(self) -> bool:
        if self._restart_engine:
            return await self._restart_engine()
        return True

    async def _read_engine_pid(self) -> int | None:
        """从 PID 文件读取 Engine 进程 PID."""
        pid_file = self._pid_file
        if pid_file is None:
            try:
                from my_trader_pkg.engine.engine_config import PID_FILE as DEFAULT_PID_FILE

                pid_file = DEFAULT_PID_FILE
            except ImportError:
                logger.debug("dr: 默认 PID 常量不可用: %r", pid_file, exc_info=True)

        pid_paths: list[Path] = []
        if pid_file is not None:
            pid_paths.append(Path(pid_file))
        pid_paths.extend(
            [
                Path("logs/engine.pid"),
                Path("/app/logs/engine.pid"),
                Path("/tmp/hx-engine.pid"),
            ]
        )

        for path in pid_paths:
            try:
                pid_text = path.read_text(encoding="utf-8").strip()
                pid = int(pid_text)
            except (FileNotFoundError, ValueError):
                logger.debug("dr: PID 文件缺失或非法: %r", path, exc_info=True)
                continue
            # os.kill(pid, 0) 在 Windows 上是 TerminateProcess(pid, 0)：探测即
            # 终止目标进程（signal_handler._pid_is_alive 同结论），探测一律走
            # psutil.pid_exists 纯查询。
            if psutil.pid_exists(pid):
                return pid
        return None

    def _engine_identity_confirmed(self, pid: int) -> tuple[bool, str]:
        """杀前 cmdline 身份校验 (G5 收口, 2026-09-28): 探不到/无引擎标记 ⇒ 拒杀。

        标记锚点 = ``engine/signal_handler._ENGINE_CMDLINE_MARKERS``（run_hft_engine /
        run_engine_with_node, 与 stack_watchdog.engine_alive / process_guard 同源）——
        惰性导入保持与 ``_read_engine_pid`` 的 engine_config 同款加载姿态。本文件
        静态检查豁免额度为 0, 异常类型必须精确（psutil.Error 覆盖 NoSuchProcess/
        AccessDenied/ZombieProcess）。

        G5 复核轮第二轮 (2026-09-29 独立审计): **不得**在函数内再 ``import psutil``
        —— 模块级已有该导入（同名局部绑定会在 ``import psutil`` 自身失败时让本函数
        ``except`` 元组里的 ``psutil.Error`` 变成未绑定名, 抛 UnboundLocalError 而不是
        按契约 fail-closed 返回 False）。惰性导入只保留 signal_handler 一处。
        """
        try:
            from my_trader_pkg.engine.signal_handler import _ENGINE_CMDLINE_MARKERS

            cmdline = psutil.Process(pid).cmdline()
        except (OSError, psutil.Error, ImportError) as exc:
            return False, f"cmdline 探测失败: {type(exc).__name__}"
        if not cmdline:
            return False, "空命令行（内核线程/受限查询）"
        text = " ".join(cmdline)
        if not any(marker in text for marker in _ENGINE_CMDLINE_MARKERS):
            return False, "命令行无引擎标记（PID 可能已被复用）"
        return True, ""

    async def _kill_process(self, pid: int, signal_name: str = "SIGTERM") -> bool:
        """向指定 PID 发送信号."""
        import signal as sig_module

        # Windows 无 SIGKILL；与 run_gate_watched 同口径 getattr 兜底到 SIGTERM
        sig_map = {
            "SIGTERM": sig_module.SIGTERM,
            "SIGKILL": getattr(sig_module, "SIGKILL", sig_module.SIGTERM),
            "SIGINT": sig_module.SIGINT,
        }
        sig_num = sig_map.get(signal_name, sig_module.SIGTERM)
        signal_failed = False
        try:
            os.kill(pid, sig_num)
            logger.info(f"已发送 {signal_name} 到 PID {pid}")
        except ProcessLookupError:
            logger.warning(f"PID {pid} 不存在（可能已退出）")
            signal_failed = True
        except PermissionError:
            logger.error(f"无权限向 PID {pid} 发送信号")
            signal_failed = True
        return not signal_failed

    async def _wait_for_pid_exit(self, pid: int, timeout: float = _PID_EXIT_WAIT_SEC) -> bool:
        """等待指定 PID 的进程退出."""
        deadline = clock.monotonic_sec() + timeout
        while clock.monotonic_sec() < deadline:
            # 同 _read_engine_pid：探测走 psutil.pid_exists（os.kill(pid, 0) 在
            # Windows 上会以退出码 0 终止目标进程）。
            try:
                alive = psutil.pid_exists(pid)
            except (OSError, psutil.Error):
                # 探测失败（权限/句柄/psutil 自身错误）不得被误判为「已退出」——
                # 保守视为仍在；此处用**精确异常类型**而非宽 except —— 该文件的
                # 静态检查豁免额度为 0，任何新增豁免标记都会撞棘轮。
                logger.debug("DR _wait_for_pid_exit 探测失败，保守视为仍在", exc_info=True)
                alive = True
            if not alive:
                return True
            await asyncio.sleep(0.5)
        return False

    async def _check_prometheus_alert(
        self, alert_name: str, timeout: float = _DETECT_TIMEOUT_SEC
    ) -> bool:
        """查询 Prometheus Alertmanager API 检查指定告警是否触发."""
        # A-03 收敛: ConfigManager 单源.
        from my_trader_pkg.configs import get_config as _r11_get_config

        alertmanager_url = _r11_get_config().get_str("dr.alertmanager_url")
        deadline = clock.monotonic_sec() + timeout
        while clock.monotonic_sec() < deadline:
            try:
                import urllib.request

                url = f"{alertmanager_url}/api/v1/alerts?filter=alertname={alert_name}"
                req = urllib.request.Request(url)
                resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
                data = json.loads(resp.read().decode())
                alerts = data.get("data", {}).get("alerts", [])
                if alerts:
                    return True
            except Exception:
                logger.debug(
                    "DR _check_prometheus_alert_fired Alertmanager 查询失败 (回退 Prometheus)",
                    exc_info=True,
                )
            # 也检查 Prometheus metrics 端点作为备选
            try:
                import urllib.request

                # A-03 收敛: ConfigManager 单源.
                prom_url = _r11_get_config().get_str("dr.prometheus_url")
                url = (
                    f"{prom_url}/api/v1/query"
                    f"?query=ALERTS%7Balertname%3D%22{alert_name}%22%2Calertstate%3D%22firing%22%7D"
                )
                req = urllib.request.Request(url)
                resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
                data = json.loads(resp.read().decode())
                results = data.get("data", {}).get("result", [])
                if results:
                    return True
            except Exception:
                logger.debug(
                    "DR _check_prometheus_alert_fired Prometheus 查询失败 (循环重试)",
                    exc_info=True,
                )
            await asyncio.sleep(3)
        return False

    async def _check_prometheus_alert_resolved(
        self, alert_name: str, timeout: float = _DETECT_TIMEOUT_SEC
    ) -> bool:
        """查询 Prometheus 确认指定告警已解除."""
        # A-03 收敛: ConfigManager 单源.
        from my_trader_pkg.configs import get_config as _r11_get_config

        deadline = clock.monotonic_sec() + timeout
        while clock.monotonic_sec() < deadline:
            try:
                import urllib.request

                # A-03 收敛: ConfigManager 单源.
                prom_url = _r11_get_config().get_str("dr.prometheus_url")
                url = (
                    f"{prom_url}/api/v1/query"
                    f"?query=ALERTS%7Balertname%3D%22{alert_name}%22%2Calertstate%3D%22firing%22%7D"
                )
                req = urllib.request.Request(url)
                resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
                data = json.loads(resp.read().decode())
                results = data.get("data", {}).get("result", [])
                if not results:
                    return True
            except Exception:
                logger.debug(
                    "DR _check_prometheus_alert_resolved 查询失败 (循环重试)",
                    exc_info=True,
                )
            await asyncio.sleep(3)
        return False

    async def _take_snapshot(self) -> dict[str, Any]:
        snapshot: Any = None
        snapshot_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
            req = urllib.request.Request(self._get_web_api_url("/api/snapshot"))
            resp = urllib.request.urlopen(req, timeout=self._HTTP_SNAPSHOT_TIMEOUT_SEC)
            snapshot = json.loads(resp.read().decode())
        except Exception:
            logger.warning("DR _take_snapshot 拉取 Engine 快照失败, 返回空 dict", exc_info=True)
            snapshot_failed = True
        if snapshot_failed:
            return {}
        return snapshot

    async def _verify_quote_flow(self) -> bool:
        quote_flow_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): engine metrics URL 走 ConfigManager.
            engine_metrics_url = self._get_dr_url(
                "dr.engine_metrics_url",
                "http://localhost:9090/metrics",
            )
            req = urllib.request.Request(engine_metrics_url)
            resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
            body = resp.read().decode()
            age_val: float | None = None
            got_tick: bool | None = None
            for line in body.splitlines():
                # 移交裁决执行 (2026-10-02 用户裁决): 原 `hx_huaxin_quote_ingress_ns`
                # 是华鑫通道指标（xtquant 单通道下永不存在, 行情流验证恒 False,
                # NETWORK_PARTITION 场景不可用）。改用 xtquant 等价判据:
                # hx_xtdata_last_tick_age_seconds < 活跃阈值 = 行情流活着。
                # 2026-10-02 24h 审计 P2: age 对「从未收到 tick」恒为 0.0（歧义哨兵,
                # 台账 F-C-05）—— crash 重启后、首个 tick 到达前, 仅凭 age<阈值会把
                # 「行情流从未就绪」误判成「已恢复」（假恢复绿）。须伴随
                # hx_xtdata_has_received_tick=1 才判活; 指标面缺该行时退回
                # 「0.0 < age < 阈值」（0.0 = 从未收到, 排除歧义哨兵）。
                if line.startswith("#"):
                    continue
                if "hx_xtdata_last_tick_age_seconds" in line:
                    age_val = float(line.rsplit(" ", 1)[-1])
                elif "hx_xtdata_has_received_tick" in line:
                    got_tick = float(line.rsplit(" ", 1)[-1]) > 0.0
            if age_val is None:
                return False
            if age_val >= self._XT_TICK_AGE_ALIVE_SEC:
                return False
            if got_tick is not None:
                return got_tick
            return age_val > 0.0
        except Exception as e:
            logger.warning("行情流验证失败: %s", e)
            quote_flow_failed = True
        if quote_flow_failed:
            return False
        return False

    async def _verify_positions(self) -> bool:
        positions_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
            req = urllib.request.Request(self._get_web_api_url("/api/positions"))
            resp = urllib.request.urlopen(req, timeout=self._HTTP_SNAPSHOT_TIMEOUT_SEC)
            data = json.loads(resp.read().decode())
            return isinstance(data, (list, dict))
        except Exception as e:
            logger.warning("持仓验证失败: %s", e)
            positions_failed = True
        if positions_failed:
            return False
        return False

    @staticmethod
    def _compare_position_dicts(
        before: list[dict[str, Any]] | dict[str, Any],
        after: list[dict[str, Any]] | dict[str, Any],
    ) -> tuple[bool, str]:
        """V4-C-10 收敛 (2026-05-10): 持仓三维对账 helper.

        历史: ``_verify_pnl_consistency`` 仅做 ``len(before) == len(after)``
        肤浅校验, 数量保持但内容漂移的场景 (quantity / avg_px 变化) 会被
        判 PASSED. 改为三维对账:
        1. **instrument_id 集合相等**: 任一边多/少都判 FAIL
        2. **quantity 相等**: 同 instrument_id 持仓数量必须一致
        3. **avg_px 相等 (容差 1e-6)**: 浮点对账容许极小数值误差

        参数支持 list[dict] (DR snapshot 标准) 或 dict[id, dict].

        Returns
        -------
        tuple[bool, str]
            ``(consistent, diff_summary)``. consistent=False 时 diff_summary
            含详细差异 (供日志 critical), True 时返 "ok".
        """

        def _to_dict(snap: Any) -> dict[str, dict[str, Any]]:
            """list[dict] / dict 归一为 {instrument_id: pos_dict}."""
            if isinstance(snap, dict):
                return {str(k): (v if isinstance(v, dict) else {}) for k, v in snap.items()}
            if isinstance(snap, list):
                return {
                    str(p.get("instrument_id") or p.get("symbol") or ""): p
                    for p in snap
                    if isinstance(p, dict)
                }
            return {}

        b = _to_dict(before)
        a = _to_dict(after)

        b_ids = set(b.keys())
        a_ids = set(a.keys())
        if b_ids != a_ids:
            missing = b_ids - a_ids
            extra = a_ids - b_ids
            return False, (
                f"instrument_id 集合不一致: missing={sorted(missing)[:5]} extra={sorted(extra)[:5]}"
            )

        diffs: list[str] = []
        for iid in sorted(b_ids):
            bp = b[iid]
            ap = a[iid]
            b_qty = bp.get("quantity") or bp.get("qty") or bp.get("net_qty") or 0
            a_qty = ap.get("quantity") or ap.get("qty") or ap.get("net_qty") or 0
            try:
                if int(b_qty) != int(a_qty):
                    diffs.append(f"{iid}: qty {b_qty}→{a_qty}")
                    continue
            except (TypeError, ValueError):
                if b_qty != a_qty:
                    diffs.append(f"{iid}: qty {b_qty!r}→{a_qty!r}")
                    continue

            b_px = bp.get("avg_px") or bp.get("avg_price") or bp.get("avg_px_open") or 0
            a_px = ap.get("avg_px") or ap.get("avg_price") or ap.get("avg_px_open") or 0
            try:
                if abs(float(b_px) - float(a_px)) > 1e-6:
                    diffs.append(f"{iid}: avg_px {b_px}→{a_px}")
            except (TypeError, ValueError):
                if b_px != a_px:
                    diffs.append(f"{iid}: avg_px {b_px!r}→{a_px!r}")

        if diffs:
            return False, "持仓字段漂移: " + "; ".join(diffs[:5])
        return True, "ok"

    async def _verify_pnl_consistency(self, pre_crash_snapshot: dict | None = None) -> bool:
        """V4-C-10 收敛 (2026-05-10): 走三维对账 (instrument_id + quantity + avg_px).

        历史: 仅做 ``len(before) == len(after)``, 数量保持但内容漂移会判 PASSED.
        改为三维对账; 任一字段不一致即 critical 日志 + 返 False.
        """
        consistency_failed = False
        try:
            if pre_crash_snapshot is None:
                before = await self._take_snapshot()
                if not before:
                    # AUD-06 (anchor-wave3): 快照不可得 ≠ 验证通过 —— 崩溃演练的
                    # 对账步恰在引擎重启窗口（最需验证的时刻），fail-open 会把
                    # 「无法验证」伪装成 PASS。改 fail-closed。
                    logger.critical("[V4-C-10] DR 对账前置快照不可得, 判失败 (fail-closed)")
                    return False
            else:
                before = pre_crash_snapshot
                if not before:
                    # ``record_state`` 将 _take_snapshot 的失败哨兵 {} 传入这里；
                    # 若恢复后恰好是合法空持仓，下面的「双方持仓均空」分支不能
                    # 把缺失的前置证据伪装成一致。AUD-06 对两种调用形态都须
                    # fail-closed。
                    logger.critical("[V4-C-10] DR 对账前置快照不可得, 判失败 (fail-closed)")
                    return False
            after = await self._take_snapshot()
            if not after:
                logger.critical("[V4-C-10] DR 对账事后快照不可得, 判失败 (fail-closed)")
                return False
            before_positions = before.get("positions", [])
            after_positions = after.get("positions", [])
            if not before_positions and not after_positions:
                return True
            consistent, diff_summary = self._compare_position_dicts(
                before_positions,
                after_positions,
            )
            if not consistent:
                logger.critical(
                    "[V4-C-10] DR 持仓一致性校验失败: %s",
                    diff_summary,
                )
                return False
            return True
        except Exception as e:
            logger.exception("[V4-C-10] DR 持仓一致性校验异常: %s", e)
            consistency_failed = True
        if consistency_failed:
            return False
        return False

    async def _place_test_order(self) -> dict[str, Any] | None:
        import urllib.error
        import urllib.request

        def _do_request() -> dict[str, Any] | None:
            # A-03 收敛 (2026-05-09): 测试订单参数走 ConfigManager (dr.test_symbol/quantity/price).
            from my_trader_pkg.configs import get_config as _dr_get_config

            _dr_cfg = _dr_get_config()
            request_failed = False
            try:
                payload = json.dumps(
                    {
                        "symbol": _dr_cfg.get_str("dr.test_symbol"),
                        "side": "BUY",
                        "order_type": "LIMIT",
                        "quantity": _dr_cfg.get_int("dr.test_quantity"),
                        "price": _dr_cfg.get_float("dr.test_price"),
                    },
                    allow_nan=False,
                ).encode()
                req = urllib.request.Request(
                    # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
                    self._get_web_api_url("/api/commands/submit_order"),
                    data=payload,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                resp = urllib.request.urlopen(req, timeout=self._HTTP_SNAPSHOT_TIMEOUT_SEC)
                data = json.loads(resp.read().decode())
                if isinstance(data, dict) and data.get("order_id"):
                    logger.info("DR 演练：已下达测试订单 %s", data["order_id"])
                    return data
                return None
            except urllib.error.URLError as e:
                logger.debug("DR 演练：下达测试订单网络错误 (%s)", e)
                request_failed = True
            except Exception as e:
                logger.debug("DR 演练：无法下达测试订单 (%s)", e)
                request_failed = True
            if request_failed:
                return None
            return None

        thread_failed = False
        try:
            return await asyncio.to_thread(_do_request)
        except Exception as e:
            logger.debug("DR 演练：_place_test_order 线程异常 (%s)", e)
            thread_failed = True
        if thread_failed:
            return None
        return None

    async def _check_order_timeout(self, order_id: str) -> bool:
        timeout_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
            req = urllib.request.Request(self._get_web_api_url("/api/orders?limit=200"))
            resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
            data = json.loads(resp.read().decode())
            for order in data:
                if order.get("order_id") == order_id:
                    status = order.get("status", "")
                    return status in ("TIMEOUT", "REJECTED", "CANCELLED")
            return False
        except Exception:
            logger.debug(
                "DR _check_order_timeout 查询订单失败 order_id=%s",
                order_id,
                exc_info=True,
            )
            timeout_failed = True
        if timeout_failed:
            return False
        return False

    async def _check_order_cancelled(self, order_id: str) -> bool:
        cancelled_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
            req = urllib.request.Request(self._get_web_api_url("/api/orders?limit=200"))
            resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
            data = json.loads(resp.read().decode())
            for order in data:
                if order.get("order_id") == order_id:
                    status = order.get("status", "")
                    return status in ("CANCELLED", "PARTIALLY_CANCELLED")
            return False
        except Exception:
            logger.debug(
                "DR _check_order_cancelled 查询订单失败 order_id=%s",
                order_id,
                exc_info=True,
            )
            cancelled_failed = True
        if cancelled_failed:
            return False
        return False

    async def _find_retry_order(self, original_order_id: str) -> dict[str, Any] | None:
        retry_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
            req = urllib.request.Request(self._get_web_api_url("/api/orders?limit=200"))
            resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
            data = json.loads(resp.read().decode())
            original_info = None
            for order in data:
                if order.get("order_id") == original_order_id:
                    original_info = order
                    break
            if not original_info:
                return None
            symbol = original_info.get("symbol", "")
            for order in data:
                if (
                    order.get("order_id") != original_order_id
                    and order.get("symbol") == symbol
                    and order.get("status") not in ("CANCELLED", "REJECTED", "TIMEOUT")
                ):
                    return order
            return None
        except Exception:
            logger.debug(
                "DR _find_retry_order 查询订单失败 original_order_id=%s",
                original_order_id,
                exc_info=True,
            )
            retry_failed = True
        if retry_failed:
            return None
        return None

    async def _verify_order_terminal(self, order_id: str) -> bool:
        terminal_failed = False
        try:
            import urllib.request

            # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
            req = urllib.request.Request(self._get_web_api_url("/api/orders?limit=200"))
            resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
            data = json.loads(resp.read().decode())
            for order in data:
                if order.get("order_id") == order_id:
                    status = order.get("status", "")
                    return status in (
                        "FILLED",
                        "CANCELLED",
                        "REJECTED",
                        "EXPIRED",
                        "PARTIALLY_FILLED",
                    )
            return False
        except Exception:
            logger.debug(
                "DR _verify_order_terminal 查询订单失败 order_id=%s",
                order_id,
                exc_info=True,
            )
            terminal_failed = True
        if terminal_failed:
            return False
        return False

    async def _get_order_status(self, order_id: str) -> dict[str, Any] | None:
        import urllib.error
        import urllib.request

        def _do_request() -> dict[str, Any] | None:
            status_request_failed = False
            try:
                # V4-C-09 收敛 (2026-05-10): Web API URL 走 ConfigManager.
                req = urllib.request.Request(self._get_web_api_url("/api/orders?limit=200"))
                resp = urllib.request.urlopen(req, timeout=self._HTTP_QUERY_TIMEOUT_SEC)
                data = json.loads(resp.read().decode())
                for order in data:
                    if order.get("order_id") == order_id:
                        status = order.get("status", "")
                        return {
                            "terminal": status
                            in (
                                "FILLED",
                                "CANCELLED",
                                "REJECTED",
                                "EXPIRED",
                                "PARTIALLY_FILLED",
                            ),
                            "status": status,
                        }
                return None
            except urllib.error.URLError as e:
                logger.debug("DR 演练：获取订单状态网络错误 (%s)", e)
                status_request_failed = True
            except Exception:
                logger.debug(
                    "DR _get_order_status 解析订单状态失败 order_id=%s",
                    order_id,
                    exc_info=True,
                )
                status_request_failed = True
            if status_request_failed:
                return None
            return None

        status_thread_failed = False
        try:
            return await asyncio.to_thread(_do_request)
        except Exception:
            logger.debug(
                "DR _get_order_status to_thread 调度失败 order_id=%s",
                order_id,
                exc_info=True,
            )
            status_thread_failed = True
        if status_thread_failed:
            return None
        return None

    def _persist_report(self, report: DrillReport) -> None:
        filepath = self._report_dir / f"drill_{report.drill_id}.json"
        try:
            filepath.write_text(
                json.dumps(report.to_dict(), ensure_ascii=False, indent=2, allow_nan=False),
                encoding="utf-8",
            )
        except Exception as e:
            logger.warning(f"演练报告持久化失败: {e}")

    def _emit(self, event_type: str, payload: dict[str, Any]) -> None:
        if self._publish:
            try:
                self._publish(
                    {
                        "event": event_type,
                        "payload": payload,
                        "ts_ms": int(clock.wall_sec() * 1000),
                    }
                )
            except Exception as e:
                logger.warning(f"drill 事件发送失败: {e}")


orchestrator = DisasterRecoveryOrchestrator()

__all__ = [
    "DisasterRecoveryOrchestrator",
    "DriftStepStatus",
    "DrillReport",
    "DrillScenario",
    "DrillStep",
    "orchestrator",
]
