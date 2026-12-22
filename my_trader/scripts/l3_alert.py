#!/usr/bin/env python3
"""l3_alert.py —— 门禁告警统一出口（R4 / CI 与门禁体系 SPEC G-02、D-1 拍板 2026-08-26）。

通道（双轨，全部 best-effort；任何失败只打一行 stderr，绝不影响门禁本体）：
1. **本地落盘**：``<规范根>/.gate-master/CI_ALERTS.log``（值守会话/人读兜底）；
2. **飞书 webhook（可选）**，按序取第一个可用来源：
   ① env ``LARK_WEBHOOK_URL``；② env ``MT_ALERT_FEISHU_WEBHOOK``；
   ③ ``C:\\Users\\<user>\\.zcode\\ci_webhook.txt``（单行 URL，用户侧机密不入库）；
   ④ 仓内 ``.env``（``<my_trader>/.env`` 或 ``<规范根>/.env``）里的同两个键。
   全缺 → 只落本地并注明「webhook 未配置」——投放 URL 即生效，无需改代码。

2026-09-22 补（**实测断点**）：此前只认 ①③。而生产 ``.env`` 实际配的是
``MT_ALERT_FEISHU_WEBHOOK``（AlertManager 链在用的键，见
``my_trader_pkg/adapters/alert_notifier.py``），且 ③ 从未创建 ⇒
门禁红/心跳超期**恒只落本地文件、无外部消费者**，与本文档下方记载的
历史事故（「CI_ALERTS.log 停更于 08-22 退役日且最后一批 FAIL 无人消费」）**同型复发**。
补 ②④ 后，键已配在 ``.env`` 里即能出站。

由来：原 ``.yunxiao/ci_watchdog.py`` 的 notify 形态迁移（2026-08-26 D-3 整目录清退，
告警能力收编本模块），覆盖面从云效流水线换成 **L3 每日兜底 / slow 周频**——此前
L3 红/心跳超期只写本地文件，发现全靠人跑 ``--status`` 或撞 ``--merge`` 拒合
（SPEC G-02 实证：CI_ALERTS.log 停更于 08-22 退役日且最后一批 FAIL 无人消费）。
"""

from __future__ import annotations

import logging
import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from pathlib import Path

#: 告警 webhook 的**键名**候选（env 与 .env 共用同一份，按序取第一个可用）。
#: - ``LARK_WEBHOOK_URL``：本模块原生键（CI 时代沿用）；
#: - ``MT_ALERT_FEISHU_WEBHOOK``：**AlertManager 链在生产实际配置的键**
#:   （``my_trader_pkg/adapters/alert_notifier.py`` 说明其为飞书自定义机器人 URL
#:   ``https://open.feishu.cn/open-apis/bot/v2/hook/...``），与 ``_post_lark`` 的
#:   载荷同构 ⇒ 可直接复用。2026-09-22 补：此前只认前者，而生产 ``.env`` 只配了
#:   后者 ⇒ 门禁告警恒判「webhook 未配置」。
_ENV_KEYS = ("LARK_WEBHOOK_URL", "MT_ALERT_FEISHU_WEBHOOK")

#: 飞书自定义机器人**安全策略**的环境键（与
#: ``my_trader_pkg/adapters/alert_notifier_channels.py::_send_feishu`` 同一口径）。
#: 机器人一旦开启「签名校验」/「自定义关键词」，未带 sign / 未含关键词的请求
#: 一律被拒（19021 / 19024）—— 哨兵这条路过去因此必然 400（审计 #10883 F4）。
_FEISHU_SECRET_ENV = "MT_ALERT_FEISHU_SECRET"  # nosec B105 - 这是环境变量名，不是密钥本身
_FEISHU_KEYWORD_ENV = "MT_ALERT_FEISHU_KEYWORD"

#: 回执 body 里业务码可能出现的字段名（飞书 bot/v2 用 ``code``；部分网关用
#: ``errcode`` / ``StatusCode``）。只取值不做类型猜测，解析不出即如实说没有。
_BUSINESS_CODE_KEYS = ("code", "errcode", "StatusCode")

#: 已实测的两条飞书安全策略拒绝码 → 人读提示；其余业务码原样回显，不猜语义。
_FEISHU_CODE_HINTS = {
    "19021": "签名校验失败: 核对 MT_ALERT_FEISHU_SECRET 与机器人签名策略",
    "19024": "关键词不匹配: 核对 MT_ALERT_FEISHU_KEYWORD 与机器人关键词策略",
}

_HOME_FILE_CANDIDATES = (Path.home() / ".zcode" / "ci_webhook.txt",)
_WEBHOOK_TIMEOUT_S = 10

# ``notify()`` 的历史返回值契约是「本地台账是否写成」，不能改成外部
# webhook 受理结果，否则既有调用方会把本地降级成功误判成失败。需要执行
# 「先记后发」的调用方则必须同时知道外部送达结果；用 ContextVar 保存本次
# 调用结果，避免并发告警之间互相覆盖，也不改变 ``notify()`` 的返回类型。
_LAST_DELIVERY_OK: ContextVar[bool | None] = ContextVar("l3_alert_last_delivery_ok", default=None)
# 未送达时的脱敏原因串（含飞书业务码，如限频 11232）；送达或未判定为 None。
# 供需要区分「限频退避」与「普通失败重试」的调用方读取，不改 notify() 签名。
_LAST_DELIVERY_ERROR: ContextVar[str | None] = ContextVar(
    "l3_alert_last_delivery_error", default=None
)


def reset_delivery_verdict() -> None:
    """清除当前上下文中的上次送达结果。

    调用方在替换/打桩 ``notify`` 时也可使用它，避免读取到前一次调用的结果。
    """

    _LAST_DELIVERY_OK.set(None)
    _LAST_DELIVERY_ERROR.set(None)


def last_delivery_error() -> str | None:
    """返回最近一次 ``notify`` 未送达的脱敏原因（含业务码）；送达或未判定为 ``None``。"""

    return _LAST_DELIVERY_ERROR.get()


def last_delivery_ok() -> bool | None:
    """返回最近一次 ``notify`` 的完整送达判定。

    ``None`` 表示当前调用尚未产生判定（例如外部替身未设置结果）；真实
    ``notify`` 调用返回 ``local_ok and webhook_ok``，未配置 webhook 时仅以
    本地落盘成功作为送达。该辅助面供 F-07「先记后发」调用方使用。
    """

    return _LAST_DELIVERY_OK.get()


#: 调用方钉住的送达设置（键 ``url`` / ``secret`` / ``keyword`` / ``log``）。只在调用方的
#: ``pinned_delivery_settings`` 上下文内生效；常驻进程启动时解析一次，安装根被删后
#: 发送期不再读安装树里的 ``.env`` / 认根脚本（冰川池整改 A-04）。缺省 None = 现读。
_PINNED_SETTINGS: ContextVar[dict[str, str] | None] = ContextVar(
    "l3_alert_pinned_settings", default=None
)


def resolve_delivery_settings() -> dict[str, str]:
    """按现行来源解析一次送达设置，供常驻调用方缓存；值含密钥，调用方不得打印。"""
    return {
        "url": _webhook_url() or "",
        "secret": _feishu_setting(_FEISHU_SECRET_ENV),
        "keyword": _feishu_setting(_FEISHU_KEYWORD_ENV),
        "log": str(alerts_log_path()),
    }


@contextmanager
def pinned_delivery_settings(settings: dict[str, str]) -> Iterator[None]:
    """在本上下文内用已缓存设置发送；``notify()`` 的签名与返回契约不变。"""
    token = _PINNED_SETTINGS.set(dict(settings))
    try:
        yield
    finally:
        _PINNED_SETTINGS.reset(token)


def _gate_home() -> Path:
    """规范根 .gate-master（scripts 层复用 bootstrap 认根，禁第二实现；AR-05）。

    发行包不带 ``bootstrap_gate_env``（门禁自举与客户运行期无关），客户态认不到规范根。
    2026-11-25 1.0.55 现场：旧回落 ``parents[2]`` 在安装态解析为
    ``<INSTDIR>/resources/.gate-master``，哨兵 27 条「物理任务已持续禁用」告警全写进
    只读安装目录（违反运行期不写安装目录；卸载不清、随使用增长），Web 也读不到。
    现改为回落到运行期 STATE 根（``terminal_state_root``：显式 ``MT_TASK_STATE_ROOT``
    优先），与 Web 门禁健康页降级态读同一落点；STATE 根也解析失败才用旧回落。
    """
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from bootstrap_gate_env import canonical_root

        home = canonical_root() / ".gate-master"
    except Exception:  # noqa: BLE001 —— 告警路径绝不抛
        try:
            from my_trader_pkg.common.runtime_paths import terminal_state_root

            home = terminal_state_root() / ".gate-master"
        except Exception:  # noqa: BLE001 —— 告警路径绝不抛
            home = Path(__file__).resolve().parents[2] / ".gate-master"
    return home


def _env_file_candidates() -> tuple[Path, ...]:
    """仓内 / 规范根 ``.env`` 候选（告警 URL 与飞书安全策略键的最后兜底来源）。

    存在的理由：Windows 计划任务批进程**不 load ``.env``**（已登记 ED-E01），
    所以「键已经配在 ``.env`` 里」**不等于**「进程环境里有」 —— 门禁告警必须能自己找到它，
    否则 L3 红/超期仍然出不了本机。
    """
    here = Path(__file__).resolve()
    out: list[Path] = []
    for parent in here.parents[:3]:  # scripts/ -> my_trader/ -> 规范根
        cand = parent / ".env"
        if cand not in out:
            out.append(cand)
    return tuple(out)


#: ``.env`` 解析面（URL 来源 + 飞书安全策略键）。刻意最小: 只认这些键。
_DOTENV_KEYS = (*_ENV_KEYS, _FEISHU_SECRET_ENV, _FEISHU_KEYWORD_ENV)


def _dotenv_values(path: Path) -> dict[str, str]:
    """从 ``.env`` 取 ``_DOTENV_KEYS`` 的原始值（首个出现者生效）。

    ⚠️ 这**不是**通用 dotenv 解析器，且**绝不写 ``os.environ``** —— 与
    ``my_trader_pkg.env_utils.load_dotenv`` 是**故意的分工不同**：后者会把整份
    ``.env`` 注入进程环境；本模块是门禁链路的一环，注入 ``.env`` 会顺带改变**门禁自身
    读到的其它开关**（如 ``MT_RISK_STRICT_RISK_MODE`` / ``XTQUANT_ALLOW_LIVE_TRADING``），
    那是「发一条告警」不该引发的副作用。
    """
    try:
        text = path.read_text(encoding="utf-8-sig", errors="replace")
    except OSError:
        return {}
    found: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key.startswith("export "):  # dotenv 允许 `export KEY=...` 写法
            key = key[len("export ") :].strip()
        if key in _DOTENV_KEYS and key not in found:
            found[key] = value.strip().strip("'\"")
    return found


def _dotenv_url(path: Path) -> str | None:
    """从 ``.env`` 里取**告警 webhook URL**（只认 ``_ENV_KEYS``，按该序取先命中者）。"""
    found = _dotenv_values(path)
    for key in _ENV_KEYS:
        if found.get(key, "").startswith("http"):
            return found[key]
    return None


def _feishu_setting(key: str) -> str:
    """取飞书安全策略值：进程 env 优先，再回落到 ``.env`` 候选（批进程不 load ``.env``）。

    与 ``_webhook_url`` 的来源优先级一致：URL 与它的签名/关键词必须同源可寻，
    否则「URL 从 ``.env`` 读到、secret 读不到」会让签名机器人在生产上仍然恒 400。
    """
    pinned = _PINNED_SETTINGS.get()
    if pinned is not None:
        return pinned.get("secret" if key == _FEISHU_SECRET_ENV else "keyword", "")
    value = os.environ.get(key, "").strip()
    if value:
        return value
    for candidate in _env_file_candidates():
        value = _dotenv_values(candidate).get(key, "").strip()
        if value:
            return value
    return ""


def _webhook_url() -> str | None:
    """按序取告警 webhook URL；全缺返回 ``None``（调用方只落本地）。"""
    pinned = _PINNED_SETTINGS.get()
    if pinned is not None:
        return pinned.get("url") or None
    for key in _ENV_KEYS:
        url = os.environ.get(key, "").strip()
        if url.startswith("http"):
            return url
    for f in _HOME_FILE_CANDIDATES:
        try:
            if f.is_file():
                u = f.read_text(encoding="utf-8", errors="replace").strip()
                if u.startswith("http"):
                    return u
        except OSError:
            logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
            continue
    for f in _env_file_candidates():
        dotenv_u = _dotenv_url(f)
        if dotenv_u:
            return dotenv_u
    return None


def _redact(text: str, url: str, secrets: tuple[str, ...] = ()) -> str:
    """把异常文本里回显的 webhook URL/token 抹成 host（F-06，2026-09-28）。

    与 ``alert_notifier._redact`` 同款三段式（完整 URL / 无 scheme 变体 / token 片段），
    但保持本模块 stdlib-only —— 门禁链路不得为脱敏引引擎依赖。
    计划任务的 stderr 落日志文件，URL 回显即等价于凭据入日志面。

    ``secrets``：本轮生效的飞书 secret / keyword（审计 #10883 F4 §四脱敏要求）。
    回执 body 可能回显消息文本（含关键词）或签名要素，故失败原因一律再过一遍。
    """
    from urllib.parse import urlsplit

    try:
        host = urlsplit(url).hostname or "?"
    except Exception:  # noqa: BLE001 —— 脱敏路径绝不抛
        host = "?"
    out = text.replace(url, host)
    out = out.replace(url.split("://", 1)[-1], host)
    token = url.rstrip("/").rsplit("/", 1)[-1]
    if len(token) >= 8:
        out = out.replace(token, "***")
    for secret in secrets:
        if secret:
            out = out.replace(secret, "***")
    return out


def _lark_receipt_verdict(raw: bytes) -> str | None:
    """飞书自定义机器人回执判定（F-01，2026-09-28）。

    官方 bot/v2 契约：成功 = JSON 对象、数值 ``code=0``。返回 ``None`` = 确认受理；
    返回原因串 = 业务拒绝 / 未确认受理。回执不充分（空 / 非 JSON / 非对象 / 缺
    业务码 / 非数值码）一律按**未确认受理**处理 —— 与 ``alert_notifier`` 对未知
    host 的 fail-open 不同，本模块的 URL 只服务飞书单一协议，不存在「运维网关
    回纯文本」的合法形态（告警送达专项 SPEC §1 P3：unknown 不得判成功）。
    """
    text = (
        raw.decode("utf-8", errors="replace").strip() if isinstance(raw, (bytes, bytearray)) else ""
    )
    if not text:
        return "回执为空(未确认受理)"
    try:
        payload = json.loads(text)
    except ValueError:
        return "回执非 JSON(未确认受理)"
    if not isinstance(payload, dict):
        return "回执非对象(未确认受理)"
    code = payload.get("code")
    if isinstance(code, bool) or not isinstance(code, int):
        return f"业务码非数值 code={code!r}(未确认受理)"
    if code != 0:
        return f"业务拒绝 code={code}"
    return None


def _business_code_from_body(body: bytes) -> tuple[str, str] | None:
    """从回执 body 取 ``(业务码, msg)``；取不到返回 ``None``（**不伪造**）。

    支持飞书 bot/v2 的 ``code`` 与部分网关的 ``errcode`` / ``StatusCode``。
    码值只做字符串化，不做数值推断；JSON 解析失败/非对象/无码字段一律 None。
    """
    text = body.decode("utf-8", errors="replace").strip() if isinstance(body, bytes) else ""
    if not text:
        return None
    try:
        payload = json.loads(text)
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    for key in _BUSINESS_CODE_KEYS:
        value = payload.get(key)
        if isinstance(value, bool):  # bool 是 int 子类, 不得当业务码
            continue
        if isinstance(value, int):
            code = str(value)
        elif isinstance(value, str) and value.strip():
            code = value.strip()
        else:
            continue
        msg = payload.get("msg") or payload.get("message") or payload.get("errmsg") or ""
        return code, str(msg)
    return None


def _http_error_reason(err: urllib.error.HTTPError) -> str:
    """真实 HTTP 4xx/5xx 的失败原因（审计 #10883 F4）。

    旧实现在通用 ``except`` 里只留 ``repr(e)[:200]`` ⇒ 飞书 400 的 body
    （``{"code":19021,"msg":"sign match fail"}``）被整体丢弃，通知流里只剩
    ``HTTP Error 400: Bad Request``，签名/关键词策略问题无法归因。
    这里读 body 取业务码 + msg，并保留 ``HTTP <status>`` 文本可检索；
    body 无码时如实写「未携带可解析业务码」，绝不编造业务码。
    """
    status = int(getattr(err, "code", 0) or 0)
    reason = str(getattr(err, "reason", "") or "").strip()
    body = b""
    try:
        body = err.read(4096) or b""
    except Exception:  # noqa: BLE001 —— 读 body 失败不影响失败判定
        body = b""
    head = f"HTTP {status}" + (f" {reason}" if reason else "")
    parsed = _business_code_from_body(body)
    if parsed is None:
        snippet = body.decode("utf-8", errors="replace").strip()[:200]
        detail = f": {snippet}" if snippet else ""
        return f"{head}{detail} (body 未携带可解析业务码)"
    code, msg = parsed
    hint = _FEISHU_CODE_HINTS.get(code, "")
    tail = f": {msg}" if msg else ""
    if hint:
        return f"{head} 业务码 {code}（{hint}）{tail}"
    return f"{head} 业务码 {code}{tail}"


def _feishu_sign(secret: str, timestamp: str) -> str | None:
    """飞书签名，**复用** ``alert_notifier_channels.ChannelSendersMixin._feishu_sign``。

    返回 ``None`` = 复用不可用（包根不在 sys.path 等）；调用方不得自造算法，只能
    不发签名并让真实回执说话。本函数是唯一签名入口，禁止复制第二套实现。
    """
    try:
        app_root = str(Path(__file__).resolve().parents[1])
        if app_root not in sys.path:
            sys.path.insert(0, app_root)
        from my_trader_pkg.adapters.alert_notifier_channels import ChannelSendersMixin

        return ChannelSendersMixin._feishu_sign(secret, timestamp)
    except Exception:  # noqa: BLE001 —— 告警路径绝不抛
        logging.getLogger(__name__).debug("飞书签名实现复用不可用", exc_info=True)
        return None


def _post_lark(url: str, text: str) -> str | None:
    """飞书自定义机器人 text 消息；确认受理返回 ``None``，否则返回脱敏原因串（不抛）。

    2026-11-19（审计 #10883 F4）两处补齐：

    - **HTTPError 带回业务码**：``urlopen`` 对 4xx 抛 ``HTTPError``，旧实现被通用
      ``except`` 收成 ``HTTP Error 400: Bad Request``，body 里的 19021（签名失败）/
      19024（关键词不匹配）全丢；现在由 ``_http_error_reason`` 读 body 解析；
    - **安全策略支持**：配 ``MT_ALERT_FEISHU_SECRET`` 时按飞书算法追加
      ``timestamp`` + ``sign``（算法复用 ``alert_notifier_channels``，不复制）；
      配 ``MT_ALERT_FEISHU_KEYWORD`` 时把关键词附到消息文本。两键与 webhook URL
      同源可寻（进程 env 优先，其次 ``.env`` —— 批进程不 load ``.env``）。
      secret/keyword 绝不出现在 stderr、台账或失败原因里（``_redact`` 一并抹除）。
    """
    secret = _feishu_setting(_FEISHU_SECRET_ENV)
    keyword = _feishu_setting(_FEISHU_KEYWORD_ENV)
    secrets = tuple(value for value in (secret, keyword) if value)
    body_text = f"{text} | {keyword}" if keyword else text
    payload: dict[str, object] = {"msg_type": "text", "content": {"text": body_text}}
    if secret:
        timestamp = str(int(time.time()))
        signature = _feishu_sign(secret, timestamp)
        if signature is not None:  # 复用不可用时不发半成品签名 (真实回执会说话)
            payload["timestamp"] = timestamp
            payload["sign"] = signature
    data = json.dumps(payload, allow_nan=False).encode("utf-8")
    req = urllib.request.Request(  # URL 来自用户侧配置
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(  # nosec B310 —— URL 来自用户侧配置非用户输入
            req, timeout=_WEBHOOK_TIMEOUT_S
        ) as resp:
            raw = resp.read()
        if resp.status != 200:
            snippet = raw[:200].decode("utf-8", errors="replace")
            return _redact(f"HTTP {resp.status}: {snippet}", url, secrets)
        verdict = _lark_receipt_verdict(raw)
        if verdict is not None:
            return _redact(verdict, url, secrets)
        return None
    except urllib.error.HTTPError as exc:
        return _redact(_http_error_reason(exc), url, secrets)
    except Exception as e:  # noqa: BLE001 —— 告警失败不致命
        return _redact(repr(e)[:200], url, secrets)


def alerts_log_path() -> Path:
    """``CI_ALERTS.log`` 的实际落点（生产默认 ``规范根/.gate-master/``）。

    测试可经 ``L3_ALERT_LOG`` 重定向（与 ``alert_notifier.fallback_log_path`` 的
    ``MT_ALERT_FALLBACK_LOG`` 同款理由, 2026-09-28 ED-E01 回落接线时补）:
    ``daily_master_gate._send_heartbeat_push`` 零渠道回落到本模块后, 既有
    heartbeat 测试（打桩了 ``dmg.GATE_HOME`` 但不打桩本模块）会把假 critical
    落进**生产** CI_ALERTS.log —— 与 2026-09-21 ``alert_notifier_fallback``
    真假混流事故同型。``tests/conftest.py`` 模块级 setdefault 到临时目录;
    钉子 ``tests/test_l3_alert_log_isolation_20260928.py``（删该行即红）。

    公开形态（非下划线）: 运维/测试核实「门禁告警落哪里」的唯一权威入口。
    """
    raw = os.environ.get("L3_ALERT_LOG", "").strip()
    if raw:
        return Path(raw)
    pinned = _PINNED_SETTINGS.get()
    if pinned is not None and pinned.get("log"):
        return Path(pinned["log"])
    return _gate_home() / "CI_ALERTS.log"


def notify(text: str) -> bool:
    """发一条门禁告警。返回 True=**本地落盘成功**（webhook 尽力，结果以 stderr
    与 ``CI_ALERTS.log`` 送达标记行为准）。

    2026-09-28 送达判定修复（告警送达专项 F-01/F-02/F-06，PR #6576 证据包）：

    - 回执按飞书业务码判定（数值 ``code=0`` 才算受理）。业务拒绝 / 回执不充分 /
      网络失败一律打 stderr，并在 ``CI_ALERTS.log`` 追加 ``  ↳ [webhook:…]``
      送达标记行 —— 本地行的存在不再与「已送达」混同（此前 200+非零业务码
      静默判成功，门禁告警拒收零信号）；
    - 返回值诚实化：本地落盘失败返回 ``False``（旧版所有出口恒 ``True``，与
      docstring 契约不符；调用方均不消费返回值，行为面不变）；
    - 异常文本脱敏：webhook URL/token 不再回显 stderr（计划任务日志防凭据外泄）。

    标记行是**第二次 append**（主体行先落盘防发送期外杀丢本地痕）：极端并发下
    两进程的标记行可能交错到彼此主体行之后，可读性代价换取「主体先落盘」不变。
    """
    reset_delivery_verdict()
    line = f"[{datetime.now().astimezone().isoformat(timespec='seconds')}] {text}"
    log_path = alerts_log_path()
    local_ok = False
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(log_path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        local_ok = True
    except OSError as e:
        print(f"[l3_alert] 本地落盘失败(告警仍继续): {e}", file=sys.stderr)
    url = _webhook_url()
    if not url:
        print(
            "[l3_alert] webhook 未配置(只落本地) —— 任选其一后下次即推送: "
            f"env {' / '.join(_ENV_KEYS)}，或 ~/.zcode/ci_webhook.txt，"
            "或 my_trader/.env 里的同两个键",
            file=sys.stderr,
        )
        _LAST_DELIVERY_OK.set(local_ok)
        _LAST_DELIVERY_ERROR.set(None if local_ok else "本地落盘失败")
        return local_ok
    err = _post_lark(url, text)
    marker = "[webhook:ok]" if err is None else f"[webhook:未送达 {err[:100]}]"
    if err is not None:
        print(f"[l3_alert] webhook 未送达: {err}", file=sys.stderr)
    if local_ok:
        try:
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(f"  ↳ {marker}\n")
        except OSError as e:
            print(f"[l3_alert] 送达标记追加失败(忽略): {e}", file=sys.stderr)
    # 保持 notify() 的旧返回值（local_ok），把「外部 webhook 是否受理」
    # 单独提供给需要先记后发语义的调用方。webhook 已配置时，只有本地台账
    # 与外部受理都成功才算完整送达；未配置 webhook 时本地落盘即为完整送达。
    _LAST_DELIVERY_OK.set(local_ok and err is None)
    _LAST_DELIVERY_ERROR.set(err if err is not None else (None if local_ok else "本地落盘失败"))
    return local_ok


if __name__ == "__main__":  # pragma: no cover —— 手工冒烟: python l3_alert.py "测试"
    notify(sys.argv[1] if len(sys.argv) > 1 else "l3_alert 冒烟测试")
