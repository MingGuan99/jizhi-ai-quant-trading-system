"""移动端告警推送模块 —— 多渠道通知.

支持渠道（通过 Apprise 多协议或原生 webhook）：
  - 钉钉机器人 (DingTalk)
  - 企业微信机器人
  - 飞书机器人 (Feishu/Lark)
  - Telegram Bot
  - Slack Webhook
  - 邮件 (SMTP)

配置通过环境变量或 JSON 文件：
  MT_ALERT_DINGTALK_WEBHOOK = "https://oapi.dingtalk.com/robot/send?access_token=..."
  MT_ALERT_WECHAT_WEBHOOK   = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=..."
  MT_ALERT_FEISHU_WEBHOOK   = "https://open.feishu.cn/open-apis/bot/v2/hook/..."
  MT_ALERT_FEISHU_SECRET    = "..."  # 可选：飞书机器人「签名校验」密钥（未配置则不签名）
  MT_ALERT_FEISHU_KEYWORD   = "..."  # 可选：飞书机器人「自定义关键词」（附加进消息文本）
  MT_ALERT_TELEGRAM_TOKEN   = "123456:ABC-DEF1234gh..."
  MT_ALERT_TELEGRAM_CHAT_ID = "-1001234567890"
  MT_ALERT_SLACK_WEBHOOK    = "https://hooks.slack.com/services/..."
  MT_ALERT_EMAIL_SMTP       = "smtps://USER:AUTH_CODE@smtp.example.com:465/RECIPIENT?timeout=30"
  MT_ALERT_ESCALATION_AFTER_SECONDS = "900"  # 0=关闭持续升级
  MT_ALERT_ESCALATION_CHANNELS = "email,dingtalk"  # on-call 递进渠道
  MT_ALERT_ESCALATION_INTERVAL_SECONDS = "900"

  QQ 邮箱 SMTP 授权码获取：
    1. 登录 mail.qq.com → 设置 → 账户 → POP3/SMTP 服务 → 开启
    2. 生成授权码（16位字母），替换 AUTH_CODE
  注意：邮箱地址中的 @ 必须替换为 %40（URL 编码）
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from my_trader_pkg.adapters.alert_notifier_channels import ChannelSendersMixin
from my_trader_pkg.adapters.alert_notifier_types import Alert
from my_trader_pkg.common.tz_utils import _CN_TZ
from my_trader_pkg.market.trading_session import ALERT_SESSION_WINDOWS, is_alert_hours
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir

logger = logging.getLogger(__name__)

# AW-6: critical 告警零渠道时的本地 fallback 落点（模块默认位, 测试可 patch）。
# 零渠道部署（.env 渠道段全部注释占位）下 critical 告警此前只留 logger 痕迹。
# 实际落点一律经 fallback_log_path() 取（env 可重定向）, 勿直读本常量。
_FALLBACK_LOG = (
    runtime_log_dir(root=Path(__file__).resolve().parents[2]) / "alert_notifier_fallback.jsonl"
)


def fallback_log_path() -> Path:
    """fallback 台账落点 —— env ``MT_ALERT_FALLBACK_LOG`` 优先, 缺省模块默认位.

    为何需要可重定向（2026-09-21 缺陷修复）: 常量形态下**测试进程**触发的
    critical 告警同样写生产台账 —— 门禁心跳告警桥
    （``scripts/daily_master_gate._send_heartbeat_push``）惰性 import 本模块并真调
    ``send_alert``, 而测试进程未加载 ``.env`` ⇒ 零渠道 ⇒ ``_fallback_persist``
    落盘。实证: 生产 ``logs/alert_notifier_fallback.jsonl`` 里混进 4 条 message 含
    ``D:/temp/pytest-of-admin/pytest-311/test_finalize_round_*`` 的假 critical ——
    该文件是「零渠道未送达」的唯一证据链, 真假混流后值守无法定因。

    测试侧由 ``tests/conftest.py`` 模块级 ``setdefault`` 一次性重定向到临时目录
    （钉子 ``tests/test_alert_fallback_isolation_20260921.py``）; 生产不设置该键
    即走默认位, 行为不变。

    调用期解析（不在 import 期冻结）: 与 ``get_alert_config`` 的 env-only 实时读
    同口径 —— import 期快照会让「入口加载 .env 后才生效的键」永久为空。

    公开形态（非下划线）: 它是运维/测试核实「critical 告警到底落哪里」的唯一
    权威入口, 不应迫使消费方读私有常量。
    """
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw("MT_ALERT_FALLBACK_LOG").strip()
    return Path(raw) if raw else _FALLBACK_LOG


# 最近一次 `_post` 失败原因（线程本地，写读都在同一调用栈内）。
# 用途：`_fallback_persist` 把失败原因一并落盘 —— 2026-09-19 排查 5 条 feishu
# 投递失败时，fallback 只记了 `channels_tried: {feishu: false}`，**失败原因
# 无处可查**（`_post` 的 logger.warning 在长驻进程里未落到可检索文件），
# 导致只能靠猜。留痕是「下次能定因」的前提，best-effort 不影响投递语义。
_post_error_tls = threading.local()


class AlertNotifier(ChannelSendersMixin):
    """多渠道告警推送器.

    发送前检查对应环境变量是否配置，未配置则跳过该渠道.
    非交易时段自动静默非 critical 告警，避免夜间/午休骚扰.
    内置告警风暴抑制：相同 key 的告警在去重窗口内只发送一次.
    """

    _CST = _CN_TZ  # C-08: 权威源 tz_utils._CN_TZ
    # 2026-09-18: 时段口径的权威源已上移为 market.trading_session.is_alert_hours /
    # ALERT_SESSION_WINDOWS（xttrader_callback.on_account_status 同用此源）。
    # 本名保留为**别名**而非独立定义 —— 既有 killer 测试
    # （test_alert_notifier_killers_s1 断言 9:15/11:35/12:55/15:05 端点）钉的就是
    # 权威源的值，别名可让该测试继续咬住真实口径，不沦为死常量上的假绿。
    _TRADING_SESSIONS = ALERT_SESSION_WINDOWS

    def __init__(
        self,
        dedup_window_seconds: float = 300.0,
        *,
        escalation_after_seconds: float = 0.0,
        escalation_channels: list[str] | None = None,
        escalation_interval_seconds: float | None = None,
    ) -> None:
        self._dedup_window = dedup_window_seconds
        self._sent_alerts: dict[str, float] = {}
        self._sent_alert_levels: dict[str, str] = {}
        # R5-03 (2026-09-20): firing 状态表 —— critical/warning 实际推送成功后
        # 登记（键同去重键），供 notify_resolved 形成「触发→恢复」闭环。
        self._firing: dict[str, float] = {}
        # E7-04：未恢复告警的升级策略。默认关闭，避免未配置值班渠道时改变
        # 既有通知语义；发行配置通过构造参数显式注入 on-call 渠道。
        # R1+O-01（批三 2026-09-28）：非 finite 值此前静默接受 —— float("nan")
        # 经 max(0.0, nan) 碰巧变 0.0、float("inf") 保持 inf（升级阈值永不满足
        # ⇒ 启用即失效），两者均无任何信号（审计 U01）。改为显式 warning +
        # 视为关闭；只告警不 raise（告警配置错误不应阻断引擎启动）。
        if math.isfinite(escalation_after_seconds):
            self._escalation_after = max(0.0, float(escalation_after_seconds))
        else:
            self._escalation_after = 0.0
            logger.warning(
                "escalation_after_seconds=%r 非 finite：持续升级视为关闭"
                "（env: MT_ALERT_ESCALATION_AFTER_SECONDS）",
                escalation_after_seconds,
            )
        self._escalation_channels = tuple(escalation_channels or ())
        self._escalation_interval = max(
            1.0,
            float(escalation_interval_seconds)
            if escalation_interval_seconds is not None
            else self._escalation_after,
        )
        self._last_escalated: dict[str, float] = {}
        self._in_escalation = False
        # R1+O-01（批三 2026-09-28）：升级阈值超出 firing 生命周期（3×去重窗，
        # 超窗 firing 自动清态不补通知）⇒ 首次升级之后/之外的重复升级不会发生。
        # 只 warning 不 raise —— 「只升一次」在某些部署下可能是刻意选择，但必须
        # 留下可检索信号（审计 O-02/U04：after>TTL 时升级依赖时序幸运）。
        if (
            self._escalation_after > 0
            and self._escalation_channels
            and self._escalation_after + self._escalation_interval >= self._dedup_window * 3
        ):
            logger.warning(
                "升级阈值超出 firing 生命周期(3×去重窗=%.0fs)：after=%.0fs + "
                "interval=%.0fs，超期部分不会升级（firing 超窗即自动清态）",
                self._dedup_window * 3,
                self._escalation_after,
                self._escalation_interval,
            )

    # ── 公开只读视图（2026-09-21 公开化）────────────────────────────────
    # 起因：新增测试直接断言 self._firing / self._escalation_* 属「断言耦合私有
    # 实现」（`tests_assert_private` 棘轮对新增文件 ceiling=0）；公开化后测试走公开面，
    # 内部仍以私有名使用，语义与行为完全不变。**只读**：拿到的容器不得被写。

    @property
    def firing(self) -> dict[str, float]:
        """firing 状态表的**只读视图**（键 = 去重键，值 = 首次推送时刻）。

        24h 审计清偿（2026-09-22，F-C-06）：返回浅拷贝而非内部 dict —— 契约
        自述「只读：拿到的容器不得被写」，但修前返回真实容器，调用方写入会直接
        破坏去重/升级状态（告警风暴或告警抑制）。值为 float（不可变），浅拷贝
        即完整隔离。
        """
        return dict(self._firing)

    @property
    def escalation_after(self) -> float:
        """未恢复告警的升级阈值（秒）；0 表示升级功能关闭。"""
        return self._escalation_after

    @property
    def escalation_channels(self) -> tuple[str, ...]:
        """升级通知使用的渠道元组。"""
        return self._escalation_channels

    @property
    def escalation_interval(self) -> float:
        """两条升级通知之间的最小间隔（秒）。"""
        return self._escalation_interval

    def _prune_dedup_cache(self) -> None:
        now_ts = datetime.now(tz=self._CST).timestamp()
        expired = [k for k, t in self._sent_alerts.items() if now_ts - t > self._dedup_window * 3]
        for k in expired:
            del self._sent_alerts[k]
            self._sent_alert_levels.pop(k, None)
        # R5-03: firing 超窗（窗口×3）视为自动恢复，清态不补通知。
        expired_firing = [k for k, t in self._firing.items() if now_ts - t > self._dedup_window * 3]
        for k in expired_firing:
            del self._firing[k]
            self._last_escalated.pop(k, None)

    def poll_escalations(self, now_ts: float | None = None) -> dict[str, dict[str, bool]]:
        """E7-04：对持续未恢复告警执行 on-call 渠道升级。

        驱动模型（诚实化，批三 2026-09-28，审计 F-03/U02）：升级**仅在**
        ``send()``（新告警到达时内部触发一次）或本方法被**显式调用**时推进 ——
        当前引擎装配**没有**定时 poll 宿主，因此启用升级（after>0）后若持续
        **无新告警**，升级**不会发生**（宿主实验：RIC 循环推进 610s 零外发）。
        要升级可靠生效，须在引擎装配处挂定时 poll（复用现有 timer 机制），
        勿依赖新告警驱动的隐式触发。

        每个 firing key 按 ``escalation_after_seconds`` 首次升级，之后按
        interval 重复，直到 ``notify_resolved`` 清除原告警状态。
        """
        if self._escalation_after <= 0 or not self._escalation_channels:
            return {}
        now = float(now_ts) if now_ts is not None else datetime.now(tz=self._CST).timestamp()
        results: dict[str, dict[str, bool]] = {}
        for dedup_key, fired_at in list(self._firing.items()):
            age = now - fired_at
            if age < self._escalation_after:
                continue
            last = self._last_escalated.get(dedup_key)
            if last is not None and now - last < self._escalation_interval:
                continue
            category, _, title = dedup_key.partition(":")
            escalation = Alert(
                level="critical",
                category=category,
                title=f"[ESCALATED] {title}",
                message=f"告警持续 {age:.0f}s 未恢复，请值班人员接管。",
                source="alert_notifier.escalation",
            )
            self._in_escalation = True
            try:
                delivery = self.send(escalation, channels=list(self._escalation_channels))
            finally:
                self._in_escalation = False
            results[dedup_key] = delivery
            if any(delivery.values()):
                self._last_escalated[dedup_key] = now
        return results

    def notify_resolved(
        self,
        category: str,
        title: str,
        message: str = "",
        channels: list[str] | None = None,
    ) -> bool:
        """R5-03 (2026-09-20): 告警恢复通知（firing→resolved 闭环）.

        仅当 ``category:title`` 在 firing 表中（此前 critical/warning 真实推送成功）
        才发送 ``[RESOLVED] <title>``（level=info）并清态；不在则静默返回 False
        （幂等）。resolved 复用 send() 管道（渠道/时段/去重语义一致）。

        Returns
        -------
        bool
            恢复通知是否**至少被一个真实渠道受理**（True=送达）。
            False=发送失败 / 非交易时段静默 / 无 firing 幂等（F-04，2026-09-28
            批三：旧版 ``bool(results)`` 把 ``{"feishu": False}`` 与
            ``{"_silent": True}`` 都判 True，审计 R02/R03）。未送达时落一条
            ``reason="resolved_not_delivered"`` 的本地 fallback 记录（R3 本地
            兜底，不远程补发 —— 补发与否属 O-05 策略裁决，未裁决前不做）。
        """
        dedup_key = f"{category}:{title}"
        if dedup_key not in self._firing:
            return False
        del self._firing[dedup_key]
        resolved = Alert(
            level="info",
            category=category,
            title=f"[RESOLVED] {title}",
            message=message or "告警已恢复",
            source="alert_notifier",
        )
        results = self.send(resolved, channels=channels)
        # F-04（批三 2026-09-28）：返回值 = 「真实渠道至少一个 accepted」。
        # ``_`` 前缀是管道状态键（_deduped/_silent），不构成送达。
        delivered = any(v for k, v in results.items() if not k.startswith("_"))
        if not delivered:
            # R3（批三 2026-09-28）：恢复闭环本地兜底 —— 恢复通知未送达（发送
            # 失败或静默）时落一条 fallback 记录，保证「触发过 firing 的告警最终
            # 去向」在本地证据链可见（fallback 台账此前只覆盖 critical 全失败）。
            tried = {k: v for k, v in results.items() if not k.startswith("_")}
            self._fallback_persist(
                resolved,
                tried=tried or None,
                reason="resolved_not_delivered",
                resolved_title=title,
            )
        return delivered

    def _is_trading_hours(self) -> bool:
        # 2026-09-18: 委托 market.trading_session.is_alert_hours（单源，与
        # xttrader_callback.on_account_status 同口径），不再本地重算时段 ——
        # 避免「同语义双实现」（authority_sources 纪律）。
        return is_alert_hours(datetime.now(tz=self._CST))

    def send(self, alert: Alert, channels: list[str] | None = None) -> dict[str, bool]:
        """发送告警到指定渠道（默认全部已配置渠道）.

        非交易时段自动静默非 critical 告警（仅记录日志不推送）.
        critical 级别告警始终发送，不受交易时段限制.
        去重窗口内相同 (category, title) 的同级告警不会重复发送.
        critical 不被更低级别的同 key 占窗吞掉（critical 必达）.
        critical 渠道全失败（或无有效渠道）不占去重窗口，允许立即重试.
        warning/info 零渠道尝试同样不占窗.
        """
        now_ts = datetime.now(tz=self._CST).timestamp()
        if not self._in_escalation:
            self.poll_escalations(now_ts=now_ts)
        dedup_key = f"{alert.category}:{alert.title}"
        last_sent = self._sent_alerts.get(dedup_key, 0)
        is_escalation = alert.source == "alert_notifier.escalation"
        if not is_escalation and now_ts - last_sent < self._dedup_window:
            last_level = self._sent_alert_levels.get(dedup_key)
            # warning/info 仍按 key 抑制风暴；critical 不得被更低级别占窗吞掉。
            if alert.level != "critical" or last_level == "critical":
                logger.debug(
                    "告警抑制（去重窗口内）: key=%s last_sent=%.0fs ago",
                    dedup_key,
                    now_ts - last_sent,
                )
                return {"_deduped": True}

        if alert.level != "critical" and not self._is_trading_hours():
            logger.info(
                "告警静默（非交易时段）: level=%s category=%s title=%s",
                alert.level,
                alert.category,
                alert.title,
            )
            return {"_silent": True}

        self._sent_alerts[dedup_key] = now_ts
        self._sent_alert_levels[dedup_key] = alert.level
        self._prune_dedup_cache()

        results: dict[str, bool] = {}

        all_channels = {
            "dingtalk": self._send_dingtalk,
            "wechat": self._send_wechat_work,
            "feishu": self._send_feishu,
            "telegram": self._send_telegram,
            "slack": self._send_slack,
            "email": self._send_email,
        }

        targets = channels or [k for k, v in all_channels.items() if self._is_configured(k)]
        # 每渠道失败原因（供 fallback 留痕）：2026-09-19 排查发现 `_send_*` 的
        # 「URL 为空」分支直接 `return False` 且**不落任何日志/痕迹** —— 这是唯一
        # 无痕的失败路径，导致当时无法区分「渠道没配」与「配了发不出去」。此处
        # 统一补上，一处覆盖全部渠道。
        chan_errors: dict[str, str] = {}
        chan_error_details: dict[str, dict[str, object]] = {}
        for ch in targets:
            fn = all_channels.get(ch)
            if fn:
                _post_error_tls.last = ""  # 每渠道独立，避免串味
                _post_error_tls.detail = {}
                try:
                    ok = fn(alert)
                    results[ch] = ok
                    if not ok:
                        chan_errors[ch] = (
                            getattr(_post_error_tls, "last", "") or f"{ch}: 渠道 URL 为空或未配置"
                        )
                        detail = getattr(_post_error_tls, "detail", None)
                        if isinstance(detail, dict) and detail:
                            chan_error_details[ch] = dict(detail)
                except Exception as e:
                    logger.warning(f"AlertNotifier channel={ch} error: {e}")
                    results[ch] = False
                    chan_errors[ch] = f"{ch}: {type(e).__name__}: {e}"
                    chan_error_details[ch] = {
                        "kind": "exception",
                        "exception": type(e).__name__,
                        "retryable": False,
                    }

        # critical 必达：渠道全失败（含无有效渠道）不得占用去重窗口。
        # warning/info 仍按「尝试即占窗」抑制风暴；但零渠道尝试
        # （未知名 / 全未配置）不是尝试，不得占窗吞后续真渠道。
        if not results or (alert.level == "critical" and not any(results.values())):
            self._sent_alerts.pop(dedup_key, None)
            self._sent_alert_levels.pop(dedup_key, None)
        # AW-6（告警接线审计 2026-09-16）：critical 且无任何可达渠道时，
        # 本地 fallback 文件落地 —— 否则零渠道部署（.env 渠道段全部是注释
        # 占位）下 critical 告警只留 logger 痕迹即消失。EOD 对账已有同款
        # fallback 文件先例（eod_reconcile.py）。best-effort，不影响返回语义。
        if alert.level == "critical" and not any(results.values()):
            self._fallback_persist(
                alert,
                tried=results,
                errors=chan_errors,
                error_details=chan_error_details,
            )
        # R5-03 (2026-09-20): critical/warning 至少一个渠道投递成功 → 登记 firing，
        # 供 notify_resolved 闭环；全失败/被吞不占 firing（与去重占窗语义一致）。
        if (
            alert.level in ("critical", "warning")
            and alert.source != "alert_notifier.escalation"
            and any(results.values())
        ):
            # 同一告警重复通知不能重置升级年龄；只有首次成功投递才建立 firing 起点。
            self._firing.setdefault(dedup_key, now_ts)
        return results

    def _fallback_persist(
        self,
        alert: Alert,
        tried: dict[str, bool] | None = None,
        errors: dict[str, str] | None = None,
        *,
        reason: str | None = None,
        resolved_title: str | None = None,
        error_details: dict[str, dict[str, object]] | None = None,
    ) -> None:
        """critical 告警无可达渠道时追加写本地 jsonl（best-effort，不抛）.

        2026-09-18 取证教训: 旧版把「零渠道被尝试」（配置缺失）与「渠道尝试后
        全失败」（网络/凭证问题）都写成 ``reason="no_channel_reachable"``，两种
        根因在落盘记录里无法区分 —— 定点排查 663 条 fallback 时无法一眼判断
        是「没配」还是「配了发不出去」。现按 ``tried`` 是否为空分别落
        ``no_channel_configured`` / ``all_channels_failed``，后者附各渠道结果。

        扩展（批三 2026-09-28，R3 恢复闭环本地兜底）：``reason`` 显式覆盖默认
        分类（恢复通知未送达用 ``resolved_not_delivered`` —— 它不是 critical
        全失败，不得落 ``all_channels_failed`` 误导排查方向）；``resolved_title``
        附原始告警标题（恢复通知自身 ``title`` 带 ``[RESOLVED]`` 前缀）。
        """
        zero_configured = not tried
        final_reason = (
            reason
            if reason is not None
            else ("no_channel_configured" if zero_configured else "all_channels_failed")
        )
        try:
            import json as _json

            target = fallback_log_path()
            target.parent.mkdir(parents=True, exist_ok=True)
            record: dict[str, object] = {
                "ts": datetime.now(tz=self._CST).isoformat(timespec="seconds"),
                "level": alert.level,
                "category": alert.category,
                "title": alert.title,
                "message": alert.message,
                "reason": final_reason,
            }
            if resolved_title is not None:
                record["resolved_title"] = resolved_title
            if not zero_configured:
                record["channels_tried"] = {k: bool(v) for k, v in (tried or {}).items()}
                # 失败原因留痕（best-effort）：没有它, 下次仍只能靠猜。
                # 2026-09-19 实证 —— 当时只有 `channels_tried: {feishu: false}`,
                # 而「渠道 URL 为空」这条失败路径不落任何日志, 无法定因。
                if errors:
                    record["webhook_errors"] = {k: str(v) for k, v in errors.items()}
                # 结构化失败详情（2026-11-18）：4xx 与「200 但业务码非 0」必须可
                # 区分 —— 前者记 http_status + 4xx body 里的 biz_code，后者记
                # http_status=200 + biz_code。排查时不需要再猜是签名/关键词/IP。
                # 仅含脱敏后的 host/code/msg，不含 webhook URL 与 secret。
                if error_details:
                    record["webhook_error_details"] = {k: dict(v) for k, v in error_details.items()}
            with target.open("a", encoding="utf-8") as fh:
                fh.write(_json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
        except Exception:
            logger.debug("critical 告警 fallback 落地失败 (non-fatal)", exc_info=True)

    def _is_configured(self, channel: str) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config

        _ac = get_alert_config()
        attr_map = {
            "dingtalk": _ac.dingtalk_webhook,
            "wechat": _ac.wechat_webhook,
            "feishu": _ac.feishu_webhook,
            "telegram": _ac.telegram_token,
            "slack": _ac.slack_webhook,
            "email": _ac.email_smtp,
        }
        val = attr_map.get(channel, "")
        return bool(val)

    def check_all_channels(self) -> dict[str, dict[str, str]]:
        """诊断所有通知渠道的配置状态.

        返回每个渠道的详细信息，供部署验证和健康检查使用.

        Returns:
            {channel: {"status": "configured"|"missing", "env_var": "VAR_NAME", "hint": str}}
        """
        channel_info = {
            "dingtalk": {
                "env_var": "MT_ALERT_DINGTALK_WEBHOOK",
                "hint_single": (
                    "钉钉机器人 webhook URL，从钉钉群管理 → 群机器人 → 添加 → 自定义 获取\n"
                    "  设置: export MT_ALERT_DINGTALK_WEBHOOK='https://oapi.dingtalk.com/robot/send?access_token=...'"
                ),
            },
            "wechat": {
                "env_var": "MT_ALERT_WECHAT_WEBHOOK",
                "hint_single": (
                    "企业微信机器人 webhook URL，从企业微信群 → 群机器人 → 添加 获取\n"
                    "  设置: export MT_ALERT_WECHAT_WEBHOOK='https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=...'"
                ),
            },
            "feishu": {
                "env_var": "MT_ALERT_FEISHU_WEBHOOK",
                "hint_single": (
                    "飞书机器人 webhook URL，从飞书群 → 设置 → 群机器人 → 添加自定义机器人 获取\n"
                    "  设置: export MT_ALERT_FEISHU_WEBHOOK='https://open.feishu.cn/open-apis/bot/v2/hook/...'"
                ),
            },
            "telegram": {
                "env_var": "MT_ALERT_TELEGRAM_TOKEN",
                "hint_single": (
                    "Telegram Bot Token + Chat ID\n"
                    "  设置: export MT_ALERT_TELEGRAM_TOKEN='123456:ABC-DEF1234gh...'\n"
                    "         export MT_ALERT_TELEGRAM_CHAT_ID='-1001234567890'"
                ),
            },
            "slack": {
                "env_var": "MT_ALERT_SLACK_WEBHOOK",
                "hint_single": (
                    "Slack Incoming Webhook URL，从 Slack App → Incoming Webhooks → Add New Webhook 获取\n"
                    "  设置: export MT_ALERT_SLACK_WEBHOOK='https://hooks.slack.com/services/...'"
                ),
            },
            "email": {
                "env_var": "MT_ALERT_EMAIL_SMTP",
                "hint_single": (
                    "SMTP URL (smtps://用户名:授权码@SMTP服务器:端口/收件人?timeout=秒)\n"
                    "  QQ邮箱示例: export MT_ALERT_EMAIL_SMTP='smtps://user%40example.com:AUTH_CODE@smtp.qq.com:465/user%40example.com?timeout=30'\n"
                    "  授权码从 mail.qq.com → 设置 → 账户 → POP3/SMTP → 开启 → 生成授权码 获取"
                ),
            },
        }

        result = {}
        for ch, info in channel_info.items():
            is_configured = self._is_configured(ch)
            status = "configured" if is_configured else "missing"
            if ch == "telegram" and is_configured:
                from my_trader_pkg.common.config_constants import get_alert_config

                _ac = get_alert_config()
                chat_id_set = bool(_ac.telegram_chat_id)
                if not chat_id_set:
                    status = "partial"
            result[ch] = {
                "status": status,
                "env_var": info["env_var"],
                "hint": info["hint_single"],
            }
        return result

    @staticmethod
    def _redact(text: str, url: str) -> str:
        """把文本里出现的目标 URL（含 token）抹成 host.

        异常文本会**回显原 URL**：`InvalidURL`（URL 含空格/非法字符）与
        `ValueError: unknown url type`（漏写 scheme）都把整条 URL 带进消息。
        直接进 `_post_error_tls.last` → fallback jsonl 即等价于密钥外泄，
        与既有纪律「日志只打 host、不打 url」冲突
        （2026-09-20 独立盲审 D3 以真实 `urlopen` 复现两条泄露路径）。
        """
        if not text:
            return text
        host = AlertNotifier._webhook_host(url)
        out = text.replace(url, host)
        # 漏写 scheme ⇒ 异常串里是裸 `host/path/token`
        out = out.replace(url.split("://", 1)[-1], host)
        # 兜底：URL 被改写（补空格 / 转义）时按 token 片段再抹一次
        token = url.rstrip("/").rsplit("/", 1)[-1]
        if len(token) >= 8:
            out = out.replace(token, "***")
        return out

    @staticmethod
    def _post(url: str, data: dict) -> bool:
        """POST 一个 webhook，带**有限重试**（瞬时故障可自愈，非瞬时立即放弃）.

        重试边界（刻意收窄，避免把「请求本身有问题」也重试一遍）：
          - 网络异常（超时/连接重置/DNS）→ **重试**；
          - HTTP 429（限流）、5xx（服务端故障）→ **重试**；
          - HTTP 4xx（除 429，如 404/410 webhook 已失效）→ **不重试**，立即失败；
          - HTTP 2xx 但业务码非 0（钉钉/企微/飞书 token 失效等）→ **不重试**，
            重试同一凭证不会变好，只会拖长阻塞。

        ★ 4xx 判定**必须挂在 `urllib.error.HTTPError` 上**：`urlopen` 对非 2xx 抛异常、
        不返回响应对象。若只在 `resp.status` 上判 4xx，那段分支在真实路径上是**死代码**，
        真实 404/410 照样被重试 2 次、白阻塞 5.3s（2026-09-20 独立盲审 B1 实证）。
        `resp.status` 分支保留为防御（自定义 opener / 测试替身可能返回对象）。

        ★ 4xx 的**响应体**（2026-11-18）：飞书签名校验失败（19021）/关键词未命中
        （19024）/IP 白名单（19022）都可能以 HTTP 400 返回，业务码只在 body。
        旧版只记 `HTTP 400` 并丢弃 body ⇒ 与「200 但业务码非 0」不可区分。现读取
        （上限 4KB）、提取业务码并写入 `_post_error_tls.detail`，同时保持 4xx
        不重试的既有分类。
        """
        _post_error_tls.last = ""  # 直调入口也复位，避免串上一条无关渠道的旧原因
        _post_error_tls.detail = {}
        last_err = ""
        attempts = AlertNotifier._POST_ATTEMPTS
        tried = 0  # ★ 实际尝试次数（不是常量）—— 终局日志与留痕都据它写，防「用常量代替事实」
        for attempt in range(1, attempts + 1):
            tried = attempt
            status: int | None = None
            raw_body: object = b""
            try:
                req = urllib.request.Request(
                    url,
                    data=json.dumps(data, ensure_ascii=False, allow_nan=False).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                # nosec B310 —— URL 来自配置 webhook，只发 http/https
                with urllib.request.urlopen(  # nosec B310
                    req, timeout=AlertNotifier._POST_TIMEOUT_S
                ) as resp:
                    if 200 <= resp.status < 300:
                        try:
                            raw = resp.read()
                        except Exception as e:
                            # F-05a（批三 2026-09-28）：2xx 后回执读取异常（读超时/
                            # 连接中断于 body）⇒ 受理状态**未知**。SPEC §1 P3
                            # 「unknown 不得判成功」：旧版 raw=b"" 走空 body fail-open
                            # 被判 accepted，2xx 后读断静默当受理成功。保守侧判失败
                            # （宁可上游重发/落 fallback，勿静默丢信号）。
                            # 边界：空 body / 非 JSON / 缺 code 的既有 fail-open
                            # **保持不变**（运维网关可能回 "OK"，已接受设计，
                            # 见 _webhook_body_ok docstring）。
                            _post_error_tls.last = AlertNotifier._redact(
                                f"{AlertNotifier._webhook_host(url)}: "
                                f"回执读取异常(未确认受理) {type(e).__name__}: {e}",
                                url,
                            )
                            _post_error_tls.detail = {
                                "kind": "receipt_read_error",
                                "http_status": int(resp.status),
                                "retryable": False,
                                "attempts": attempt,
                                "hint": "2xx 后回执读取异常，受理状态未知",
                                "exception": type(e).__name__,
                            }
                            logger.warning(
                                "Webhook 回执读取异常 host=%s err=%s: %s (2xx 后读失败, 不判成功)",
                                AlertNotifier._webhook_host(url),
                                type(e).__name__,
                                e,
                            )
                            return False
                        if AlertNotifier._webhook_body_ok(url, raw):
                            return True
                        # 业务码非 0（飞书 token 失效 / 钉钉 errcode）：请求本身没问题，
                        # 重试无意义；且**必须留下真根因** —— 否则 `send()` 的 `or` 兜底会
                        # 把它写成「渠道 URL 为空或未配置」，把人引向完全错误的排查方向
                        # （2026-09-20 独立盲审 B2 以真实飞书 API code=19001 复现）。
                        receipt = AlertNotifier._webhook_receipt(url, raw)
                        biz_code = AlertNotifier._biz_int(receipt["raw_code"]) if receipt else None
                        hint = AlertNotifier._webhook_failure_hint(url, biz_code)
                        _post_error_tls.detail = {
                            "kind": "biz_code",
                            "http_status": 200,
                            "biz_code": biz_code,
                            "code_field": (receipt or {}).get("code_field"),
                            "biz_msg": AlertNotifier._redact(
                                str((receipt or {}).get("biz_msg", "")), url
                            ),
                            "retryable": False,
                            "hint": hint,
                            "attempts": attempt,
                        }
                        code_text = f" code={biz_code}" if biz_code is not None else ""
                        hint_text = f"（{hint}）" if hint else ""
                        _post_error_tls.last = AlertNotifier._redact(
                            f"{AlertNotifier._webhook_host(url)}: HTTP 200 但业务码非 0"
                            f"{code_text}{hint_text}（凭证或内容被拒，重试无意义）",
                            url,
                        )
                        logger.warning(
                            "Webhook 业务码非 0 host=%s code=%s (2xx 非可重试, 不再试)",
                            AlertNotifier._webhook_host(url),
                            biz_code,
                        )
                        return False
                    status = int(resp.status)  # 防御分支：真实 urllib 非 2xx 会抛 HTTPError
                    try:
                        raw_body = resp.read()
                    except Exception as e:
                        logger.debug("非 2xx 回执读取失败（不影响失败判定）: %s", type(e).__name__)
                        raw_body = b""
            except urllib.error.HTTPError as e:
                status = int(e.code)
                try:
                    # 业务码可能只在 4xx body 里；读取失败不影响失败判定。
                    raw_body = e.read(4096)
                except Exception as read_err:
                    logger.debug(
                        "HTTPError 回执读取失败（不影响失败判定）: %s", type(read_err).__name__
                    )
                    raw_body = b""
            except Exception as e:
                last_err = AlertNotifier._redact(f"{type(e).__name__}: {e}", url)
                _post_error_tls.detail = {
                    "kind": "network",
                    "exception": type(e).__name__,
                    "retryable": True,
                    "attempts": attempt,
                }
            if status is not None:
                last_err = f"HTTP {status}"
                receipt = AlertNotifier._webhook_receipt(url, raw_body)
                biz_code = AlertNotifier._biz_int(receipt["raw_code"]) if receipt else None
                hint = AlertNotifier._webhook_failure_hint(url, biz_code)
                if not AlertNotifier._retryable_http_status(status):
                    host = AlertNotifier._webhook_host(url)
                    if not hint:
                        hint = "4xx 未携带可解析业务码：检查机器人签名/关键词/IP 白名单或请求体格式"
                    code_text = f" 业务码 {biz_code}" if biz_code is not None else ""
                    hint_text = f"（{hint}）" if hint else ""
                    _post_error_tls.detail = {
                        "kind": "http_4xx",
                        "http_status": status,
                        "biz_code": biz_code,
                        "code_field": (receipt or {}).get("code_field"),
                        "biz_msg": AlertNotifier._redact(
                            str((receipt or {}).get("biz_msg", "")), url
                        ),
                        "retryable": False,
                        "hint": hint,
                        "attempts": attempt,
                    }
                    _post_error_tls.last = (
                        f"{host}: {last_err}{code_text}{hint_text} (4xx 非可重试)"
                    )
                    logger.warning(
                        "Webhook POST 失败 host=%s err=%s%s%s (4xx 非可重试, 不再试)",
                        host,
                        last_err,
                        code_text,
                        hint_text,
                    )
                    return False
                _post_error_tls.detail = {
                    "kind": "http_retryable",
                    "http_status": status,
                    "biz_code": biz_code,
                    "code_field": (receipt or {}).get("code_field"),
                    "biz_msg": AlertNotifier._redact(str((receipt or {}).get("biz_msg", "")), url),
                    "retryable": True,
                    "hint": hint,
                    "attempts": attempt,
                }
            if attempt < attempts:
                time.sleep(AlertNotifier._POST_BACKOFF_S)
        # 关键：钉钉/企业微信/Slack/Telegram 等 webhook 都把 token 直接放在
        # url 的 query 或 path 里.直接日志输出 url[:60] 仍会暴露大部分 token，
        # 落入运维日志聚合 / Glitchtip 后即等价于密钥外泄.
        host = AlertNotifier._webhook_host(url)
        _post_error_tls.last = f"{host}: {last_err} (重试 {tried} 次后仍失败)"
        final_detail = dict(getattr(_post_error_tls, "detail", {}) or {})
        final_detail["attempts"] = tried
        final_detail["retryable"] = False
        _post_error_tls.detail = final_detail
        logger.warning("Webhook POST 失败 host=%s err=%s (已尝试 %d 次)", host, last_err, tried)
        return False


_notifier: AlertNotifier | None = None
_notifier_lock = threading.Lock()


def get_notifier() -> AlertNotifier:
    global _notifier
    if _notifier is None:
        # 双检锁 (2026-09-15 T3 审计): 引擎多线程入口并发首取会各建实例,
        # 去重窗分裂 → 同 key 告警双发。
        with _notifier_lock:
            if _notifier is None:
                try:
                    after = max(0.0, float(os.getenv("MT_ALERT_ESCALATION_AFTER_SECONDS", "0")))
                except ValueError:
                    after = 0.0
                    logger.warning("MT_ALERT_ESCALATION_AFTER_SECONDS 非法，持续升级关闭")
                channels = [
                    item.strip()
                    for item in os.getenv("MT_ALERT_ESCALATION_CHANNELS", "").split(",")
                    if item.strip()
                ]
                try:
                    interval = float(
                        os.getenv("MT_ALERT_ESCALATION_INTERVAL_SECONDS", str(after or 900.0))
                    )
                except ValueError:
                    interval = after or 900.0
                    logger.warning("MT_ALERT_ESCALATION_INTERVAL_SECONDS 非法，回退默认值")
                _notifier = AlertNotifier(
                    escalation_after_seconds=after,
                    escalation_channels=channels,
                    escalation_interval_seconds=interval,
                )
    return _notifier


def send_alert(
    title: str,
    message: str = "",
    level: str = "warning",
    category: str = "system",
    channels: list[str] | None = None,
) -> dict[str, bool]:
    """便捷函数：发送告警到所有已配置渠道."""
    notifier = get_notifier()
    alert = Alert(
        level=level,
        category=category,
        title=title,
        message=message,
    )
    return notifier.send(alert, channels)


if __name__ == "__main__":
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    notifier = AlertNotifier()
    test_alert = Alert(
        level="warning",
        category="test",
        title="测试告警",
        message="这是一条来自 my_trader 的测试告警消息.",
    )
    results = notifier.send(test_alert)
    for channel, success in results.items():
        logger.info(f"Channel={channel}: {'OK' if success else 'FAIL'}")
