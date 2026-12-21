"""统一敏感数据脱敏注册表与工具 (D-08 收敛, 2026-05-08).

之前问题：``adapters.huaxin.utils`` / ``common.audit`` / ``error_reporting``
三处各自维护敏感字段集合 + 三套脱敏函数，新增字段容易漏改，敏感信息可能
通过 Sentry / 审计日志 / 普通日志旁路泄漏.

本模块作为权威源:

- ``SENSITIVE_KEYS_REGISTRY``: 全字段集合的小写名单 (frozenset)
- ``ACCOUNT_KEYS`` / ``CLORD_KEYS`` / ``ADDRESS_KEYS``: 子分类
- ``sanitize_value(key, value)``: 按 key 自动选择脱敏方式
- ``sanitize_dict(data)``: 递归脱敏 dict (供审计 / Sentry / 日志 payload)

该注册表与子分类是真正的权威源；``adapters.huaxin.utils`` /
``common.audit`` / ``error_reporting`` 必须通过本模块委托执行.
"""

from __future__ import annotations

import hashlib as _hashlib
import ipaddress as _ipaddress
import re
from functools import lru_cache as _lru_cache
from typing import Any
from urllib.parse import urlparse

# ── 子分类 (用于精确匹配) ────────────────────────────────────────────
ACCOUNT_KEYS: frozenset[str] = frozenset(
    {
        "account",
        "account_id",
        "huaxin_account",
        "accountid",
        "accountcode",
    }
)
"""账户类敏感字段 — 经 ``sanitize_account`` 处理 (保留 length+hash)."""

CLORD_KEYS: frozenset[str] = frozenset(
    {
        "cl_ord_id",
        "client_order_id",
        "clord_id",
        "clordid",
        "coid",
    }
)
"""ClientOrderID 类字段 — 经 ``sanitize_client_order_id`` 处理.

含 xtquant 主下单审计键 ``coid``（``xttrader_submit._write_audit`` 十余处）。
"""

ADDRESS_KEYS: frozenset[str] = frozenset(
    {
        "front",
        "front_address",
        "address",
        "td_front",
        "md_front",
    }
)
"""前置/服务器地址类字段 — 经 ``sanitize_address`` 处理 (保留 scheme+脱敏 host)."""

# ── 全字段集合 (用于 dict 全遮盖路径) ────────────────────────────────
SENSITIVE_KEYS_REGISTRY: frozenset[str] = (
    frozenset(
        {
            "password",
            "passwd",
            "token",
            "api_key",
            "secret",
            "credential",
            "private_key",
            "cert",
            "jwt_secret",
            # ── 2026-09-21 补登记（实测泄漏，非推断）──────────────────────
            # 依据：`logs/stack_watchdog_error.log` / `logs/mc_watchdog_error.log`
            # 中**实测出现这两个键的明文值**：
            #   alert.feishu_webhook → https://open.feishu.cn/open-apis/bot/v2/hook/<uuid>
            #   error_reporting.dsn  → http://<public_key>@<host>/1
            # 二者都是**完整凭据**：webhook token 泄漏 ⇒ 任何人可向该群投递
            # 伪造告警；Sentry DSN 泄漏 ⇒ 可向该项目注入事件 / 读取上报配置。
            # 选全遮盖而非 PARTIAL_MASK 的理由：两者均为高熵 token，任何尾段
            # 保留都会降低熵值；诊断只需「键名 + 是否变化」，无需值本身 ——
            # 与 config_change_auditor 的「宁可漏记不可泄露」原则一致。
            # token 匹配已覆盖带前后缀形态（`alert.feishu_webhook` 切成
            # ["alert","feishu","webhook"] 后命中连续子序列 "webhook"）。
            "webhook",
            "dsn",
            "shareholder_id",
            "investor_id",
            "session_id",
            "trade_id",
            "card_no",
            "credit_card",
            "id_card",
            "id_number",
            "ssn",
            "identity",
            "mobile",
            "phone",
        }
    )
    | ACCOUNT_KEYS
    | CLORD_KEYS
    | ADDRESS_KEYS
)
"""全部敏感字段名（小写）.新增字段必须登记到此处.

- 用于 ``sanitize_dict`` 的全遮盖路径
- ``ACCOUNT_KEYS`` / ``CLORD_KEYS`` / ``ADDRESS_KEYS`` 也包含其中,
  这三类还会经过专用脱敏函数保留 hash, 而不是 ``***`` 全遮盖.
"""

PARTIAL_MASK_KEYS: frozenset[str] = frozenset({"order_id", "oid"})
"""部分遮盖字段 — 保留首尾各 4 字符 + ``***``.

``oid`` 是 xtquant 柜台委托编号（与 ``order_id`` 同口径，禁止进全遮盖注册表）。
"""

# ── 预计算集合 (用于 token 精确匹配，避免子串误命中 S-01/S-02) ──────
SENSITIVE_KEYS_REGISTRY_SET: frozenset[str] = frozenset(SENSITIVE_KEYS_REGISTRY)
"""``SENSITIVE_KEYS_REGISTRY`` 的 frozenset 副本，供 token 精确匹配使用."""

PARTIAL_MASK_KEYS_SET: frozenset[str] = frozenset(PARTIAL_MASK_KEYS)
"""``PARTIAL_MASK_KEYS`` 的 frozenset 副本，供 token 精确匹配使用."""


def _tokenize(key: str) -> list[str]:
    """按分隔符与 camelCase 拆分 key 为小写 token 列表.

    用于 S-01/S-02 修复: 将子串匹配改为 token 精确匹配，
    避免 ``secretary_name`` 因包含 ``secret`` 子串而被误脱敏.
    同时拆 ``apiKey`` / ``APIKey``，否则 lower 后变成 ``apikey`` 永远对不上 ``api_key``.
    """
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", key)
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    return [t.lower() for t in re.split(r"[_\-\.]+", s) if t]


def _token_seqs(entries: frozenset[str]) -> tuple[tuple[str, ...], ...]:
    """把注册表条目预切成 token 序列(``api_key`` → ``("api","key")``)."""
    return tuple(tuple(_tokenize(e)) for e in entries)


# 复合条目(api_key/session_id/...)切成 token 后永远不可能等于单 token,
# 旧"单 token 精确匹配"会漏掉 ctp_session_id/openai_api_key 等带前后缀形态;
# 改为"注册表条目的 token 序列是 key token 列表的连续子序列"判定.
_SENSITIVE_TOKEN_SEQS: tuple[tuple[str, ...], ...] = _token_seqs(frozenset(SENSITIVE_KEYS_REGISTRY))
_PARTIAL_TOKEN_SEQS: tuple[tuple[str, ...], ...] = _token_seqs(frozenset(PARTIAL_MASK_KEYS))
_ACCOUNT_TOKEN_SEQS: tuple[tuple[str, ...], ...] = _token_seqs(ACCOUNT_KEYS)
_CLORD_TOKEN_SEQS: tuple[tuple[str, ...], ...] = _token_seqs(CLORD_KEYS)
_ADDRESS_TOKEN_SEQS: tuple[tuple[str, ...], ...] = _token_seqs(ADDRESS_KEYS)


def _matches_token_category(tokens: tuple[str, ...], seqs: tuple[tuple[str, ...], ...]) -> bool:
    return any(_contains_token_seq(tokens, seq) for seq in seqs)


def _contains_token_seq(tokens: tuple[str, ...], seq: tuple[str, ...]) -> bool:
    m = len(seq)
    if m == 0 or m > len(tokens):
        return False
    return any(tokens[i : i + m] == seq for i in range(len(tokens) - m + 1))


@_lru_cache(maxsize=4096)
def _is_full_mask_key(key_lower: str) -> bool:
    """key 是否命中全遮盖注册表(精确 / token 连续子序列)."""
    if key_lower in SENSITIVE_KEYS_REGISTRY_SET:
        return True
    tokens = tuple(_tokenize(key_lower))
    return any(_contains_token_seq(tokens, seq) for seq in _SENSITIVE_TOKEN_SEQS)


@_lru_cache(maxsize=4096)
def _is_partial_mask_key(key_lower: str) -> bool:
    if key_lower in PARTIAL_MASK_KEYS_SET:
        return True
    tokens = tuple(_tokenize(key_lower))
    return any(_contains_token_seq(tokens, seq) for seq in _PARTIAL_TOKEN_SEQS)


# ── 正则 (兼容 audit JSONL 行级脱敏) ─────────────────────────────────
# 必须由 SENSITIVE_KEYS_REGISTRY 生成，禁止手写子集（R4-F0-K-BUG-01：
# 旧枚举漏 account_id / client_order_id / jwt_secret / session_id，
# AuditWriter.write(args=str) 只走本兜底时明文进 commands.log）。
def _camel_key_variants(snake: str) -> tuple[str, ...]:
    """``api_key`` → ``apiKey`` / ``ApiKey``，供 JSONL 行级正则命中驼峰键."""
    parts = [p for p in snake.split("_") if p]
    if len(parts) < 2:
        return ()
    camel = parts[0] + "".join(p[:1].upper() + p[1:] for p in parts[1:])
    pascal = "".join(p[:1].upper() + p[1:] for p in parts)
    return (camel, pascal)


def _compile_sensitive_audit_pattern(
    keys: frozenset[str] = SENSITIVE_KEYS_REGISTRY,
) -> tuple[re.Pattern[str], re.Pattern[str], re.Pattern[str], re.Pattern[str]]:
    """CMND-01 (anchor-wave3, 2026-10-02 用户裁决执行): 编译三形态脱敏正则组.

    旧实现只有「字符串值」单一形态 ``"key": "value"`` —— 探针实证三类漏检:
    ① ``"session_id": 12345``（数字值原样保留）; ② ``"flag": true/null``;
    ③ 转义嵌套 JSON ``"payload": "{\\"token\\": \\"leak\\"}"``（内层敏感键
    因引号带反斜杠前缀, 字面匹配失效）。str 路径消费方 = audit.write 的
    regex 兜底（xtquant 侧同样走此面）—— 三形态全补。

    2026-10-02 24h 审计 P3 追补两个静默漏检子集: ③×① 组合（转义层内**标量**值）
    与 ③ 的值含转义序列形态（``\\"token\\": \\"a\\\\nb\\"`` 旧值部 ``[^"\\\\]*``
    在反斜杠处整体失配 ⇒ 原样保留）。

    Returns
    -------
    (escaped, string_value, scalar_value, escaped_scalar) 四正则:
    - escaped: ``\\"key\\": \\"value\\"``（一层转义嵌套; 值部**转义感知非贪婪** ——
      含 ``\\n``/``\\t`` 等转义序列的值整段脱敏, 2026-10-02 24h 审计 P3）
    - string_value: ``"key": "value"``（原形态, 保 D-08-harden 捕获组语义）
    - scalar_value: ``"key": <number|true|false|null>``（替换为 ``"***"`` 保 JSON 合法）
    - escaped_scalar: ``\\"key\\": <number|true|false|null>``（转义层内标量 —— ①×③
      组合形态, 原先 escaped 只认字符串值 / scalar 只认裸引号键, 两者都漏 ⇒ 原样保留）
    """
    expanded: set[str] = set(keys)
    for k in keys:
        expanded.update(_camel_key_variants(k))
    alt = "|".join(re.escape(k) for k in sorted(expanded, key=lambda s: (-len(s), s)))
    escaped = re.compile(
        # 一层转义嵌套形态: json.dumps 输出 `\"key\": \"value\"`（单反斜杠+引号）。
        # rf-string 字面 `\\\"` = 正则 `\\`（一个字面反斜杠）+ `"`（引号）。
        # 值部 `(?:[^"\\]|\\.)*?` = 非贪婪转义感知: 值内含 `\n` 等转义对时逐对吃掉
        # 而非在反斜杠处整体失配（旧 `[^"\\]*` 对 `\"k\": \"a\nb\"` 静默漏检）;
        # 非贪婪 ⇒ 遇首个未成对 `\"` 即收尾, 与裸形态 `[^"]*` 的边界行为对称
        # （值内含字面转义引号 `\\\"` 时截断, 与裸形态既有边界一致, 非新回归）。
        rf"(\\\"(?:{alt})\\\"\s*:\s*\\\")"
        r"(?:[^\"\\]|\\.)*?(\\\")",
        re.IGNORECASE,
    )
    string_value = re.compile(
        rf'("(?:{alt})"\s*:\s*")'
        r'[^"]*(")',
        re.IGNORECASE,
    )
    scalar_value = re.compile(
        rf'("(?:{alt})"\s*:\s*)'
        r"(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null)\b",
        re.IGNORECASE,
    )
    escaped_scalar = re.compile(
        # 转义层内标量值（\"key\": 12345 / true / null）—— 换成 \"***\" 保一层转义
        # JSON 合法且幂等（二次走 escaped 字符串形态时 *** 命中已脱敏白名单原样保留）。
        rf"(\\\"(?:{alt})\\\"\s*:\s*)"
        r"(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null)\b",
        re.IGNORECASE,
    )
    return escaped, string_value, scalar_value, escaped_scalar


(
    _SENSITIVE_AUDIT_ESCAPED_PAT,
    _SENSITIVE_AUDIT_PATTERNS,
    _SENSITIVE_AUDIT_SCALAR_PAT,
    (_SENSITIVE_AUDIT_ESCAPED_SCALAR_PAT),
) = _compile_sensitive_audit_pattern()

# ``sanitize_dict`` 已产出的 length+hash / 裸 ``***`` / ``***(empty|type=…)``。
# 二次防线若再 ``sub ***`` 会毁掉可关联契约（R4-F0-K-BUG-03）。
# 括号内只认白名单形态，禁止 ``***(hunter2)`` 这类伪脱敏明文跳过。
_ALREADY_SANITIZED_AUDIT_VALUE = re.compile(
    r"^(?:\*{3}(?:\((?:len=\d+,h=[0-9a-fA-F]+|type=[\w.]+|empty)\))?|"
    r"[CS]\*{3}\(len=\d+,h=[0-9a-fA-F]+\))$"
)


def _sanitize_audit_args(args_json: str) -> str:
    """对已序列化的审计 JSON 行做正则脱敏 (供 audit.py 兜底).

    D-08-harden (2026-05-09): 修复捕获组与替换错误 — 旧实现将外层组设为
    非捕获 ``(?:...)``, 导致 ``\\1`` 引用的是 value 的 closing quote 而非
    key-and-opening-quote, 替换 ` ***\\1`` 会破坏 JSON 结构; 现改为:
    捕获组 1 = ``"key": "``, 捕获组 2 = ``"`` (value closing), 替换
    ``\\1***\\2`` 保留完整 JSON 结构且对已脱敏值 (``***``) 幂等.

    R4-F0-K-BUG-03: ``AuditWriter.write(dict)`` 先字段级脱敏再走本函数。
    已是 ``***(len=…,h=…)`` / ``C***(len=…)`` / ``S***(len=…)`` 的值原样保留。

    CMND-01 (anchor-wave3): 三形态全脱敏 —— ①字符串值（原形态）; ②标量值
    （数字/bool/null → 替换为 ``"***"`` 保 JSON 合法且幂等——二次走字符串
    形态时 ``***`` 命中已脱敏白名单原样保留）; ③一层转义嵌套 JSON 内的
    敏感键值（``\\"key\\": \\"value\\"``）。
    """

    def _repl(match: re.Match[str]) -> str:
        full = match.group(0)
        prefix = match.group(1)
        suffix = match.group(2)
        value = full[len(prefix) : len(full) - len(suffix)]
        if _ALREADY_SANITIZED_AUDIT_VALUE.fullmatch(value):
            return full
        return f"{prefix}***{suffix}"

    def _repl_scalar(match: re.Match[str]) -> str:
        return f'{match.group(1)}"***"'

    def _repl_escaped_scalar(match: re.Match[str]) -> str:
        # 转义层内标量 → \"***\"（一层转义 JSON 的字符串形态; 幂等: *** 命中白名单）
        return f'{match.group(1)}\\"***\\"'

    def _repl_escaped(match: re.Match[str]) -> str:
        full = match.group(0)
        prefix = match.group(1)
        suffix = match.group(2)
        value = full[len(prefix) : len(full) - len(suffix)]
        if _ALREADY_SANITIZED_AUDIT_VALUE.fullmatch(value):
            return full
        return f"{prefix}***{suffix}"

    out = _SENSITIVE_AUDIT_PATTERNS.sub(_repl, args_json)
    out = _SENSITIVE_AUDIT_SCALAR_PAT.sub(_repl_scalar, out)
    out = _SENSITIVE_AUDIT_ESCAPED_PAT.sub(_repl_escaped, out)
    out = _SENSITIVE_AUDIT_ESCAPED_SCALAR_PAT.sub(_repl_escaped_scalar, out)
    return out


# ── 字段级脱敏函数 ───────────────────────────────────────────────────
@_lru_cache(maxsize=1024)
def _sanitize_account_cached(acct: str) -> str:
    digest = _hashlib.sha256(acct.encode("utf-8", errors="ignore")).hexdigest()
    return f"***(len={len(acct)},h={digest[:6]})"


def sanitize_account(acct: str) -> str:
    """脱敏账户号: 保留长度 + sha256 前 6 字符 hash, 不保留任何明文.

    hash 仅用于日志关联, 不参与认证.
    """
    if not acct or not isinstance(acct, str):
        return "***"
    return _sanitize_account_cached(acct)


@_lru_cache(maxsize=4096)
def _sanitize_coid_cached(coid: str) -> str:
    digest = _hashlib.sha256(coid.encode("utf-8", errors="ignore")).hexdigest()
    return f"C***(len={len(coid)},h={digest[:6]})"


def sanitize_client_order_id(coid: str) -> str:
    """脱敏 ClientOrderId / cl_ord_id, 与 ``sanitize_account`` 同形式."""
    if not coid or not isinstance(coid, str):
        return "***"
    return _sanitize_coid_cached(coid)


@_lru_cache(maxsize=2048)
def _sanitize_strategy_id_cached(sid: str) -> str:
    digest = _hashlib.sha256(sid.encode("utf-8", errors="ignore")).hexdigest()
    return f"S***(len={len(sid)},h={digest[:6]})"


def sanitize_strategy_id(sid: Any) -> str:
    """脱敏 StrategyId — 保留 length + hash, 不泄露策略名/版本号.

    支持任意输入类型 (NT ``StrategyId`` / str / None); 非 str 时强转.
    """
    if sid is None:
        return "***"
    if not isinstance(sid, str):
        try:
            sid = str(sid)
        except Exception:
            return "***"
    if not sid:
        return "***"
    return _sanitize_strategy_id_cached(sid)


def sanitize_address(addr: object) -> str:
    """脱敏 IP / 域名 / URL: 保留 scheme + 端口, host 替换为脱敏形式."""
    if not isinstance(addr, str):
        return f"***(type={type(addr).__name__})"
    if not addr:
        return "***(empty)"
    try:
        parsed = urlparse(addr)
        if parsed.scheme and parsed.hostname:
            host = parsed.hostname
            port = parsed.port
            try:
                ip = _ipaddress.ip_address(host)
                if isinstance(ip, _ipaddress.IPv4Address):
                    parts = str(ip).split(".")
                    host_masked = f"{parts[0]}.**.**.**"
                else:
                    groups = str(ip).split(":")
                    host_masked = groups[0] + ":****:****:****:****:****:****"
            except ValueError:
                parts = host.split(".")
                host_masked = f"***.{'.'.join(parts[-2:])}" if len(parts) > 2 else "***"
            if port:
                return f"{parsed.scheme}://{host_masked}:{port}"
            return f"{parsed.scheme}://{host_masked}"
    except Exception as e:
        import logging

        logging.getLogger(__name__).debug(f"sanitize_address failed for {addr!r}: {e}")
    return "***"


# 就地脱敏:遮蔽嵌入自由文本的 URL host / 裸 IPv4(保留 scheme+port 首段),其余文本不动。
_URL_HOST_RE = re.compile(
    r"(?P<scheme>[A-Za-z][A-Za-z0-9+.\-]*)://(?P<host>[^\s/:]+)(?P<port>:\d+)?"
)
_BARE_IPV4_RE = re.compile(r"(?<![\w.])(?:\d{1,3})\.\d{1,3}\.\d{1,3}\.\d{1,3}(?![\w.])")


def _mask_ipv4_keep_first(ip: str) -> str:
    """IPv4 仅保留首段:``10.20.30.40`` → ``10.**.**.**``(与 sanitize_address 一致)。"""
    return f"{ip.split('.', 1)[0]}.**.**.**"


#: CMND-04 (anchor-wave3): 自由文本内 key=value / key: value / Bearer 形态的敏感值。
#: IND-02 (独立审计 #6874): 原式在词根**前**加了 ``\b``，而 ``_`` 本身是 ``\w``
#: ⇒ ``access_token`` / ``admin_password`` / ``feishu_webhook`` 这类下划线复合键
#: 内部**没有词边界**，整条正则不命中 —— 恰好漏掉同批 CMNA-01 自己点名的历史
#: 泄漏形态（feishu_webhook / access_token）。故**只保留词根后的 ``\b``**
#: （用来把 ``tokenizer`` / ``passwordless`` 这类非凭据词排除掉），前缀不限。
#: 覆盖的变体型（按 teeth_regex_morphology.md §二 逐型自查）：
#:   1 裸词根        ``token=x`` / ``secret: x``
#:   2 下划线前缀    ``access_token=x`` / ``admin_password=x`` / ``feishu_webhook=x``
#:   3 点号前缀      ``error_reporting.dsn=x``
#:   4 复数          ``tokens=x`` / ``secrets=x`` / ``credentials=x``
#:   5 JSON 内嵌     ``{"access_token":"x"}``（分隔符两侧容忍引号）
#:   6 Bearer 头     ``Authorization: Bearer xxx``（走 _BEARER_RE）
#: 已知**未覆盖**型（诚实边界，勿宣称全覆盖）：
#:   - ``Basic <base64>`` 认证头；
#:   - 无分隔符的裸凭据串（``AKIA...`` / JWT 三段式）—— 属 token 序列匹配的职责，
#:     见 sanitize_dict 权威源；
#:   - 词根不在上表的新键名（如 ``passphrase`` / ``mnemonic``）—— 加词根才覆盖。
_KV_SECRET_KEY_RE = re.compile(
    r"(?i)((?:token|secret|password|passwd|api_key|apikey|auth_code|jwt|session_id"
    r"|webhook|dsn|credential)s?)"
    r"\b([\"']?\s*[=:]\s*[\"']?)"
    r"([^\s,;|'\"&)]+)"
)
_BEARER_RE = re.compile(r"(?i)\b(bearer)\s+([^\s,;\"']+)")


def redact_kv_secrets(text: str) -> str:
    """自由文本内就地遮蔽 ``key=value`` / ``key: value`` / ``Bearer <tok>`` 形态.

    CMND-04 (anchor-wave3): ``redact_sensitive`` 只遮 URL host / 裸 IPv4 ——
    错误消息里 ``token=PLAIN-SECRET`` / ``Bearer xx`` 形态原样保留。本函数补
    该形态（与 ``redact_sensitive`` 正交，组合使用）；值保形遮蔽为 ``***``，
    key 与分隔符保留供诊断。
    """
    if not isinstance(text, str) or not text:
        return text if isinstance(text, str) else ""
    out = _KV_SECRET_KEY_RE.sub(lambda m: f"{m.group(1)}{m.group(2)}***", text)
    out = _BEARER_RE.sub(lambda m: f"{m.group(1)} ***", out)
    return out


def redact_sensitive(text: str) -> str:
    """在自由文本内【就地】遮蔽 URL host / 裸 IPv4,保留其余部分的诊断价值。

    与 :func:`sanitize_address` 的区别:后者要求「整条输入就是一个地址」,对自由文本
    (如 ``str(异常)`` / 错误消息)会整体退化为 ``"***"`` 丢失诊断信息;本函数只替换文本
    中的敏感地址片段,保留消息其余可读内容。用于对外可见的错误消息脱敏(M-07)。

    示例::

        redact_sensitive("tcp://10.20.30.40:9000 登录失败")  # "tcp://10.**.**.**:9000 登录失败"
        redact_sensitive("connect to 10.20.30.40 failed")    # "connect to 10.**.**.** failed"
        redact_sensitive("auth rejected")                    # "auth rejected"(无地址,原样保留)
    """
    if not isinstance(text, str) or not text:
        return text if isinstance(text, str) else ""

    def _mask_url(m: re.Match[str]) -> str:
        host = m.group("host")
        port = m.group("port") or ""
        if _BARE_IPV4_RE.fullmatch(host):
            host_masked = _mask_ipv4_keep_first(host)
        else:
            parts = host.split(".")
            host_masked = f"***.{'.'.join(parts[-2:])}" if len(parts) > 2 else "***"
        return f"{m.group('scheme')}://{host_masked}{port}"

    out = _URL_HOST_RE.sub(_mask_url, text)
    out = _BARE_IPV4_RE.sub(lambda m: _mask_ipv4_keep_first(m.group(0)), out)
    return out


def sanitize_value(key: object, value: Any) -> Any:
    """按 key 自动选择脱敏方式:

    - ACCOUNT_KEYS → ``sanitize_account``
    - CLORD_KEYS → ``sanitize_client_order_id``
    - ADDRESS_KEYS → ``sanitize_address``
    - 其他 SENSITIVE_KEYS_REGISTRY → 全遮盖 ``***``
    - PARTIAL_MASK_KEYS → 保留首尾 4 字符
    - 其他 → 原样返回

    敏感 key 携带**非 str 值**(int session_id / list / 嵌套 dict)时整体遮盖为
    ``"***"`` —— 脱敏权威源的契约是"按 key 命中即遮盖",与值类型无关
    (审计修复:曾被收窄为仅 str 值脱敏,int/list/dict 明文写入审计日志).
    """
    if not isinstance(key, str):
        return value
    key_lower = key.lower()
    tokens = tuple(_tokenize(key))
    if key_lower in ACCOUNT_KEYS or _matches_token_category(tokens, _ACCOUNT_TOKEN_SEQS):
        return sanitize_account(value) if isinstance(value, str) else "***"
    if key_lower in CLORD_KEYS or _matches_token_category(tokens, _CLORD_TOKEN_SEQS):
        return sanitize_client_order_id(value) if isinstance(value, str) else "***"
    if key_lower in ADDRESS_KEYS or _matches_token_category(tokens, _ADDRESS_TOKEN_SEQS):
        return sanitize_address(value) if isinstance(value, str) else "***"
    # S-01/S-02: token 匹配避免子串误命中(secretary_name ⊅ secret);
    # 复合条目(api_key/session_id)按 token 连续子序列匹配,覆盖
    # ctp_session_id / openai_api_key 等带前后缀形态.
    # 必须传原始 key：先 lower 再切会丢掉 camelCase。
    if _is_full_mask_key(key):
        return "***"
    if _is_partial_mask_key(key):
        if not isinstance(value, str):
            return "***"
        if len(value) > 8:
            return value[:4] + "..." + value[-4:] + "***"
        if len(value) > 4:
            return value[:4] + "***"
        return "***"
    return value


def sanitize_dict(data: dict[str, Any] | None, max_depth: int = 5) -> dict[str, Any]:
    """递归脱敏 dict (供审计 / Sentry / 日志 payload).

    - depth 超 max_depth 时返回 ``"<truncated>"`` 防止递归爆栈
    - 使用 ``sanitize_value`` 决定具体脱敏方式
    """
    if not data:
        return {}

    def _walk(key: str, value: Any, depth: int = 0) -> Any:
        if depth > max_depth:
            return "<truncated>"
        # S-01/S-02 修复: 委托 sanitize_value 统一处理脱敏逻辑，
        # 避免此处重复实现匹配导致逻辑不一致。
        # 敏感 key 的非 str 值(含整个 dict/list)由 sanitize_value 整体遮盖,
        # 命中后不再向下递归(嵌套内容一律不外泄)。
        sanitized = sanitize_value(key, value)
        if sanitized is not value:
            return sanitized
        if isinstance(value, dict):
            return {k: _walk(k, v, depth + 1) for k, v in value.items()}
        if isinstance(value, list):
            return [_walk(f"[{i}]", item, depth + 1) for i, item in enumerate(value)]
        return value

    return {k: _walk(k, v) for k, v in data.items()}


__all__ = [
    "ACCOUNT_KEYS",
    "ADDRESS_KEYS",
    "CLORD_KEYS",
    "PARTIAL_MASK_KEYS",
    "PARTIAL_MASK_KEYS_SET",
    "SENSITIVE_KEYS_REGISTRY",
    "SENSITIVE_KEYS_REGISTRY_SET",
    "_sanitize_audit_args",
    "sanitize_account",
    "sanitize_address",
    "sanitize_client_order_id",
    "sanitize_dict",
    "sanitize_strategy_id",
    "sanitize_value",
]
