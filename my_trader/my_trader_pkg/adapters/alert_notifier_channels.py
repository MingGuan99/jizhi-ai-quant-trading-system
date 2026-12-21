"""告警通道发送族 Mixin（自 alert_notifier.py 机械抽取，2026-09-29）。

抽取动机：python_large_files 二级线（>800 行）。六个渠道发送器
（dingtalk/wechat_work/feishu/telegram/slack/email）与 webhook 回执判定族
（_webhook_host/_webhook_body_ok/_retryable_http_status）原样搬入；
``_post`` / ``_redact`` 留在 AlertNotifier（Mixin 经 self 调用）。
方法体零改动；权威与维护仍随 alert_notifier。
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import json
import logging
import math
import smtplib
import time

from my_trader_pkg.adapters.alert_notifier_types import Alert

logger = logging.getLogger("hx.alert_notifier")


class ChannelSendersMixin:
    """渠道发送器集合（由 AlertNotifier 继承；见模块 docstring）。"""

    @staticmethod
    def _post(url: str, data: dict) -> bool:
        """HTTP POST 原语——由宿主 ``AlertNotifier._post`` 提供（MRO 覆盖本桩）。

        此处仅为类型/独立使用期的显式声明（fail-noisy 桩）；运行期恒走宿主实现。
        """
        raise NotImplementedError("ChannelSendersMixin 须与 AlertNotifier 组合使用")

    def _send_dingtalk(self, alert: Alert) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config

        _ac = get_alert_config()
        webhook = _ac.dingtalk_webhook
        if not webhook:
            return False
        payload = {
            "msgtype": "markdown",
            "markdown": {
                "title": f"[{alert.level.upper()}] {alert.title}",
                "text": (
                    f"## [{alert.level.upper()}] {alert.title}\n\n"
                    f"**类别**: {alert.category}\n"
                    f"**消息**: {alert.message}\n"
                    f"**时间**: {alert.timestamp}\n"
                    f"**来源**: {alert.source}\n"
                ),
            },
        }
        return self._post(webhook, payload)

    def _send_wechat_work(self, alert: Alert) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config

        _ac = get_alert_config()
        webhook = _ac.wechat_webhook
        if not webhook:
            return False
        payload = {
            "msgtype": "markdown",
            "markdown": {
                "content": (
                    f"## [{alert.level.upper()}] {alert.title}\n"
                    f"> {alert.message}\n\n"
                    f"**类别**: {alert.category} | **时间**: {alert.timestamp}"
                ),
            },
        }
        return self._post(webhook, payload)

    def _send_feishu(self, alert: Alert) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config
        from my_trader_pkg.env_utils import env_str_raw

        _ac = get_alert_config()
        webhook = _ac.feishu_webhook
        if not webhook:
            return False
        color = (
            "red" if alert.level == "critical" else "yellow" if alert.level == "warning" else "blue"
        )
        note = f"{alert.category} | {alert.timestamp} | {alert.source}"
        # 飞书「自定义关键词」安全策略要求消息文本包含关键词，未命中返回 19024
        # （实测 HTTP 200 / 400 两种形态都出现过）。仅在运维显式配置时附加，
        # 未配置则请求体与旧版完全一致。
        keyword = env_str_raw("MT_ALERT_FEISHU_KEYWORD").strip()
        if keyword:
            note = f"{note} | {keyword}"
        payload: dict[str, object] = {
            "msg_type": "interactive",
            "card": {
                "header": {
                    "title": {
                        "tag": "plain_text",
                        "content": f"[{alert.level.upper()}] {alert.title}",
                    },
                    "template": color,
                },
                "elements": [
                    {"tag": "div", "text": {"tag": "lark_md", "content": alert.message}},
                    {
                        "tag": "note",
                        "elements": [{"tag": "plain_text", "content": note}],
                    },
                ],
            },
        }
        # 飞书「签名校验」：timestamp（秒级）+"\n"+secret 作为 HMAC-SHA256 的 key，
        # 对空串签名后 Base64。此前本模块完全没有签名能力 —— 机器人一旦开启签名
        # 校验，请求必然被拒（19021）。仅在配置 secret 时追加字段，缺省行为不变。
        secret = env_str_raw("MT_ALERT_FEISHU_SECRET").strip()
        if secret:
            timestamp = str(int(time.time()))
            payload["timestamp"] = timestamp
            payload["sign"] = self._feishu_sign(secret, timestamp)
        return self._post(webhook, payload)

    @staticmethod
    def _feishu_sign(secret: str, timestamp: str) -> str:
        """按飞书自定义机器人签名算法计算 sign（secret 不入日志/请求体）。"""
        string_to_sign = f"{timestamp}\n{secret}"
        digest = hmac.new(string_to_sign.encode("utf-8"), b"", hashlib.sha256).digest()
        return base64.b64encode(digest).decode("utf-8")

    def _send_telegram(self, alert: Alert) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config

        _ac = get_alert_config()
        token = _ac.telegram_token
        chat_id = _ac.telegram_chat_id
        if not token or not chat_id:
            return False
        text = (
            f"<b>[{alert.level.upper()}] {alert.title}</b>\n"
            f"{alert.message}\n\n"
            f"<i>类别: {alert.category} | 时间: {alert.timestamp}</i>"
        )
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        return self._post(url, {"chat_id": chat_id, "text": text, "parse_mode": "HTML"})

    def _send_slack(self, alert: Alert) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config

        _ac = get_alert_config()
        webhook = _ac.slack_webhook
        if not webhook:
            return False
        color_map = {"critical": "#ff0000", "warning": "#ffa500", "info": "#1e90ff"}
        payload = {
            "attachments": [
                {
                    "color": color_map.get(alert.level, "#cccccc"),
                    "title": f"[{alert.level.upper()}] {alert.title}",
                    "text": alert.message,
                    "fields": [
                        {"title": "Category", "value": alert.category, "short": True},
                        {"title": "Source", "value": alert.source, "short": True},
                    ],
                    "footer": alert.timestamp,
                }
            ],
        }
        return self._post(webhook, payload)

    def _send_email(self, alert: Alert) -> bool:
        from my_trader_pkg.common.config_constants import get_alert_config

        _ac = get_alert_config()
        smtp_url = _ac.email_smtp
        if not smtp_url:
            return False
        try:
            import smtplib
            from email.mime.text import MIMEText
            from urllib.parse import parse_qs, unquote, urlparse

            parsed = urlparse(smtp_url)
            to_addr = unquote(parsed.path.strip("/")) or unquote(parsed.username or "")
            from_addr = unquote(parsed.username or "") or "alert@my-trader.local"
            smtp_user = unquote(parsed.username or "")
            smtp_pass = unquote(parsed.password or "")
            msg = MIMEText(
                f"[{alert.level.upper()}] {alert.title}\n\n{alert.message}\n\n"
                f"Category: {alert.category} | Time: {alert.timestamp} | Source: {alert.source}",
                "plain",
                "utf-8",
            )
            msg["Subject"] = f"[{alert.level.upper()}] {alert.title}"
            msg["From"] = from_addr
            msg["To"] = to_addr

            timeout = 30
            try:
                timeout = int(parse_qs(parsed.query).get("timeout", ["30"])[0])
            except (TypeError, ValueError):
                # 配置错误以 warning 呈现并回退默认, 不伪装成「渠道发送失败」(T3 审计)
                logger.warning("SMTP URL timeout 参数非法, 回退默认 30s")
            if timeout <= 0:
                timeout = 30
            host = parsed.hostname or "localhost"
            port = parsed.port or 587

            # 关键：旧实现 server.quit() 仅在成功路径调用，TLS/auth/send 任一阶段
            # 抛异常都会让 socket 泄漏，SMTP 抖动下连接会持续累积直到 ulimit.
            # 用 try/finally 统一关闭.
            if parsed.scheme == "smtps":
                server: smtplib.SMTP = smtplib.SMTP_SSL(host, port, timeout=timeout)
            else:
                server = smtplib.SMTP(host, port, timeout=timeout)
            try:
                if parsed.scheme != "smtps":
                    server.starttls()
                if smtp_user and smtp_pass:
                    server.login(smtp_user, smtp_pass)
                server.send_message(msg)
                return True
            finally:
                try:
                    server.quit()
                except Exception:
                    with contextlib.suppress(Exception):
                        server.close()
        except Exception as e:
            # 单出口收尾（except 内不直接 return False）：失败已留 warning 痕
            logger.warning(f"邮件发送失败: {e}")
        return False

    @staticmethod
    def _webhook_host(url: str) -> str:
        from urllib.parse import urlsplit

        try:
            return urlsplit(url).hostname or "?"
        except Exception:
            return "?"

    @staticmethod
    def _biz_int(raw_code: object) -> int | None:
        """把回执业务码归一为整数；不可解析返回 None（bool 不当作码）。"""
        if isinstance(raw_code, bool):
            return None
        if isinstance(raw_code, int):
            return raw_code
        if isinstance(raw_code, float):
            if math.isfinite(raw_code) and raw_code == int(raw_code):
                return int(raw_code)
            return None
        if isinstance(raw_code, (str, bytes, bytearray)):
            parsed: int | None = None
            try:
                parsed = int(raw_code)
            except (TypeError, ValueError):
                logger.debug("回执业务码不可解析（按未携带处理）", exc_info=True)
            return parsed
        return None

    @staticmethod
    def _webhook_receipt(url: str, raw: object) -> dict[str, object] | None:
        """从 webhook 回执体提取业务字段（2xx 与 4xx **共用**）。

        返回 ``{"code_field", "raw_code", "biz_msg"}``；空 body / 非 JSON /
        非对象 / Slack 回执返回 None。

        为什么 4xx 也要走这里（2026-11-18）：飞书在签名校验失败（19021）、
        关键词未命中（19024）、IP 白名单拒绝（19022）时可能返回 HTTP 400，
        业务码就在 **HTTPError 的 body** 里。旧版 ``_post`` 对 4xx 只记
        ``HTTP 400``、把 body 丢掉 ⇒ 与「200 但业务码非 0」无法区分，也无从
        判断该改签名、关键词还是 IP 白名单。业务码归一与脱敏由调用方负责。
        """
        host = ChannelSendersMixin._webhook_host(url)
        if not isinstance(raw, (bytes, bytearray, str)):
            return None
        text = raw if isinstance(raw, str) else raw.decode("utf-8", errors="replace")
        stripped = text.strip()
        if not stripped:
            return None
        try:
            payload = json.loads(stripped)
        except ValueError:
            payload = None
        if not isinstance(payload, dict):
            return None
        # Slack incoming webhook 只认 HTTP 状态码：响应常是纯文本 ok，
        # JSON ``{"ok":false}`` 是事件 payload 语义，不是投递失败。
        if "slack.com" in host:
            return None
        if "errcode" in payload:
            field = "errcode"
            raw_code = payload.get("errcode")
            biz_msg = payload.get("errmsg", "")
        elif "code" in payload or "StatusCode" in payload:
            field = "code" if "code" in payload else "StatusCode"
            raw_code = payload.get(field)
            biz_msg = payload.get("msg", payload.get("StatusMessage", ""))
        elif "ok" in payload:
            field = "ok"
            raw_code = payload.get("ok")
            biz_msg = payload.get("description", payload.get("msg", ""))
        else:
            return None
        return {
            "code_field": field,
            "raw_code": raw_code,
            "biz_msg": str(biz_msg)[:200] if biz_msg is not None else "",
        }

    @staticmethod
    def _webhook_failure_hint(url: str, biz_code: int | None) -> str:
        """按渠道与业务码给出可执行排查提示（目前仅有飞书公开码表）。"""
        host = ChannelSendersMixin._webhook_host(url)
        if not ("feishu" in host or "larksuite" in host):
            return ""
        hints = {
            9499: "请求体格式错误",
            19001: "webhook token 或参数无效",
            19021: "签名校验失败：检查 MT_ALERT_FEISHU_SECRET 是否与机器人签名密钥一致",
            19022: "出口 IP 不在机器人白名单",
            19024: "关键词未命中：消息需含机器人安全设置中的关键词（可配 MT_ALERT_FEISHU_KEYWORD）",
        }
        return hints.get(biz_code, "") if biz_code is not None else ""

    @staticmethod
    def _webhook_body_ok(url: str, raw: object) -> bool:
        """HTTP 2xx 之后按 JSON 业务字段判定；仅不可解析码才按 host 品牌分流。

        字段优先级：``errcode`` → ``code``/``StatusCode`` → 布尔 ``ok``。
        可解析整数码（含整型浮点 ``0.0``）``!= 0`` 视为失败。未知/代理 host
        上不可解析的码 fail-open（运维网关可能回 ``"OK"``）；已知厂商 host
        不可解析仍失败。Slack 与无 body / 非 JSON 只认 HTTP 状态码。
        日志只打 host + 业务码，不打 url。解析逻辑统一在 ``_webhook_receipt``。
        """
        host = ChannelSendersMixin._webhook_host(url)

        def _log_biz(code_name: str, code: object) -> None:
            logger.warning("Webhook 业务失败 host=%s %s=%s", host, code_name, code)

        receipt = ChannelSendersMixin._webhook_receipt(url, raw)
        if receipt is None:
            return True
        field = str(receipt["code_field"])
        raw_code = receipt["raw_code"]
        # Telegram 的 ``ok`` 是布尔受理标志：非 True 恒为失败（含 0/1 等非布尔值）。
        if field == "ok":
            if raw_code is True:
                return True
            _log_biz("ok", raw_code)
            return False
        code = ChannelSendersMixin._biz_int(raw_code)
        if code is None:
            known_vendor = (
                "telegram.org" in host
                or "feishu" in host
                or "larksuite" in host
                or "dingtalk" in host
                or "weixin.qq.com" in host
                or "qyapi" in host
            )
            if known_vendor:
                _log_biz(field, raw_code)
                return False
            return True
        if code != 0:
            _log_biz(field, code)
            return False
        return True

    # 投递重试参数（2026-09-19 用户裁决「彻底搞定」）：
    # 旧版 `_post` **单次尝试、无重试** ⇒ 瞬时网络故障（超时/连接重置/5xx/限流）
    # 直接判失败 ⇒ critical 告警永久落 fallback 不再送达。实证：09-19 全天有
    # 5 条 feishu 投递失败（`channels_tried: {feishu: false}`），而同一台机器
    # 同一时刻手工投递稳定成功（0.45s）⇒ 属瞬时故障而非通道不通。
    #
    # ★ 关键设计：不增加调用方最坏阻塞。
    #   旧版：单次超时 10s × 1 次 = 最坏 10s。
    #   新版：5s × 2 次 + 0.3s 退避 = 最坏 10.3s —— 与旧版**基本持平**。
    #   告警可能位于交易回调路径（DLQ 告警阻塞交易回调曾是 P1），故宁可
    #   收缩单次超时换取重试机会，也不放大最坏延迟。飞书正常响应实测 0.45s，
    #   5s 对真实可用响应有 10 倍余量。
    #   ⇒ 该不变量由钉子 `test_observed_worst_case_latency_stays_bounded` **观测真实调用**
    #     守住（单次超时实参 × 实际尝试次数 + 实际退避）。**不要**退回「三个常量相乘」的
    #     算术恒等式：2026-09-20 独立盲审 C2 实证，把循环上界写死成 5（真调 4 次、真实最坏
    #     20.3s）时那条恒等式**依然全绿**。
    _POST_TIMEOUT_S = 5.0
    _POST_ATTEMPTS = 2
    _POST_BACKOFF_S = 0.3

    @staticmethod
    def _retryable_http_status(code: int) -> bool:
        """HTTP 状态码是否值得重试：429（限流）与 5xx 可重试，其余 4xx 不可."""
        return code == 429 or code >= 500
