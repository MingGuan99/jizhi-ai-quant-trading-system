"""客户报障诊断包采集核心（R9-B-4 / P1-13）—— 唯一实现，CLI 与 Web 端点双端薄调。

**为什么需要它**：单机发行 = 厂商不在客户机器上。第九轮复核实测全仓对
「诊断包 / 日志打包 / 崩溃转储 / 报障」**零命中** —— 客户报「用不了」时厂商拿不到
任何一手信息（四进程日志、健康快照、版本指纹、计划任务注册状态），只能远程指导客户
手工翻目录，运维成本极高且极易误诊。

**本模块负责三件事**（一件都不能省）：

1. **采集**：版本指纹 / `/api/health` 快照 / 日志尾部 / 计划任务注册状态（可选）；
   每条来源独立 fail-soft，失败**如实记进报告**，不静默丢（静默丢 = 厂商以为看到了全貌）。
2. **脱敏**：复用 ``my_trader_pkg.common.sanitization`` 的账号/订单号脱敏 + 本模块的
   口令/令牌/Authorization/用户目录名掩码。**绝不打包**凭证类文件（``_DENY_*`` 名单）。
3. **打包**：产出可发给厂商的 zip + 一份 ``collection_report.md``（采了什么、漏了什么、
   做了什么脱敏）。报告本身也要脱敏 —— 否则「诊断」反而成为泄漏面。

**单一实现归属（2026-10-20，P1-13/R9-B-4）**：本模块是采集 / 脱敏 / 打包的唯一实现。
运维 CLI ``scripts/collect_diagnostics.py`` 与客户面 Web 端点
``GET /api/diagnostics/export``（``web_monitor/routers/api.py``）都只做**薄调用**，
任何一端都不得另写一套采集或脱敏 —— 否则「客户点按钮导出的包」与「驻场 CLI 导出的包」
会分叉，脱敏口径一旦只修一边就是泄漏面。

**边界**：本模块只做只读采集与本地打包；上传/发送永远由客户手工决定，本模块不会、
也不能自动外发。

**AUDIT-8836 加固（2026-10-20，B1/B2）**：

- **B1（明文密码进包）**：状态根 %LOCALAPPDATA%\\hx-terminal 下曾有
  「首启登录信息.txt」（含明文 admin 登录密码）。旧口径对本机状态根做**全文件**收集、
  deny 只认英文名/词干 ⇒ 该文件原样进包，且脱敏只认英文 password 键 ⇒
  「登录密码: <明文>」不掩码。现口径：① 不再扫描状态根野生文件（日志只走权威日志根）；
  ② deny 补中文凭证名/词干（首启登录信息 / 登录信息 / 密码 / 口令 / 凭证 / 密钥 等）；
  ③ 脱敏补中文键整值掩码。
- **B2（发行布局日志全漏采）**：发行态日志权威落点是
  my_trader_pkg.common.runtime_paths.log_dir()（launcher 注入
  MT_WEB_LOG_DIR=<state>/logs）。旧口径只读 <app_root>/logs 并把状态根
  logs/ 目录当文件跳过 ⇒ 发行态一条日志都采不到。现口径：权威日志根 +
  <app_root>/logs 兼容（去重），只收 *.log / *.jsonl。
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import sys
import zipfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from my_trader_pkg.common.serialization import json_dumps, json_loads
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.env_utils import env_str_raw

_log = logging.getLogger("collect_diagnostics")

# ── 绝不入包的文件（凭证 / 密钥 / 环境文件）───────────────────────────────
_DENY_FILE_NAMES = frozenset(
    {
        ".env",
        "credentials.env",
        "credentials.json",
        "id_rsa",
        "id_ed25519",
        "ipc_secret",
        ".netrc",
        ".git-credentials",
        # AUDIT-8836 B1：首发版把「首启登录信息.txt」（明文 admin 密码）原样打进诊断包。
        # 中文凭证文件必须显式登记 —— 只按英文名/词干会整类漏掉。
        "首启登录信息.txt",
        "登录凭证.txt",
        "登录信息.txt",
        "密码.txt",
        "口令.txt",
        "凭据.txt",
        "凭证.txt",
        "密钥.txt",
    }
)
_DENY_SUFFIXES = (".pfx", ".p12", ".key", ".pem", ".jks")
# 名字里带这些词的，一律按凭证处理（宁可少采一份日志，不可多传一个令牌）。
# 实证：本机 `%LOCALAPPDATA%\hx-terminal\` 下除 credentials.env 外还有 `ipc_launch_token`
# 与 `ipc_secret` —— 只按精确名单会漏掉前者，故加「词干」规则。
_DENY_WORD_STEMS = (
    "token",
    "secret",
    "credential",
    "password",
    "passwd",
    "apikey",
    "api_key",
    # AUDIT-8836 B1：中文词干 —— 中文凭证/提示文件名此前不在拒绝面。
    "首启登录",
    "登录信息",
    "登录凭证",
    "登录密码",
    "密码",
    "口令",
    "凭据",
    "凭证",
    "密钥",
)

_HEALTH_URL = "http://127.0.0.1:8765/api/health"
#: 健康快照读取上限：本机服务正常时 <10KB；设上限是给 Web 触发的采集一个资源边界
#: （坏/被顶替的本地监听不得把导出拖成无界内存读）。
_HEALTH_MAX_BYTES = 512 * 1024
#: 单份日志采集尾部字节数（公开：CLI 参数默认值 / Web 上界估算都用它）。
DEFAULT_TAIL_BYTES = 200_000
#: 私有别名：保留既有测试/外部按旧名引用的兼容面（新代码请用公开名）。
_DEFAULT_TAIL_BYTES = DEFAULT_TAIL_BYTES
#: 计划任务名标记（权威前缀见 ``configs/scheduled_tasks.toml`` 的 ``[tasks.mynautilustrader_*]``）。
#: 2026-09-23 24h 审计：原判据是**大小写敏感**的 ``"MyTrader"`` 加「GBK 输出被 utf-8
#: 解成乱码」的 ``"迅投"`` —— 两条都恒不命中 ⇒ 计划任务状态恒漏报。改走 ``line.lower()``
#: 前缀匹配，既覆盖历史 camel 命名，也覆盖本仓实际的 ``mynautilustrader_*``。
_TASK_NAME_MARKERS = ("mynautilustrader", "mytrader")

# 脱敏：`Authorization: Bearer <token>` —— 必须**整行吃掉**
# 实证（本文件钉子首跑就抓到）：只按「键=值」掩码时，`Authorization=***` 之后残留的
# `Bearer sk-abcdef0123456789` 会**原样进包** —— 脱敏器漏一半比不脱敏更危险。
_AUTH_LINE_RE = re.compile(
    r"(?im)^([ \t]*(?:authorization|proxy-authorization)[ \t]*[:=]?[ \t]*).*$"
)
# 脱敏：行内任意位置的 `Bearer <token>`
_BEARER_RE = re.compile(r"(?i)(\bbearer\s+)([A-Za-z0-9\-._~+/=]{8,})")
# 脱敏：口令/令牌类「键=值」—— 必须同时覆盖 **JSON / 带引号** 形态。
# 2026-09-23 24h 审计：修前键后紧跟引号就不匹配 —— ``"password":"hunter2"`` 里
# ``\s*[:=]\s*`` 与 ``\s+`` 都吃不到那个引号 ⇒ **整条不脱敏**；而本工具明确把
# ``logs/*.jsonl`` 纳入采集（见 ``_log_candidates``），JSON 日志行里的口令/令牌会
# **原样进包**（诊断包是发往厂商的客户报障数据，与其自述承诺相悖）。修后：键两侧与
# 值左侧各允许一个引号；值本身只排除 空白 / `,` / `;` / `}` —— 引号属**值内容**，
# 排掉它们会让 `password=a'b` 这类口令只掩一半（独立盲审 2026-09-23 指出，已修）。
#
# 2026-10-15：**引号内的完整秘密值必须整段吃掉** —— 修前值类 `[^\s,;}]+ ` 遇空格即止，
# `password="HEAD TAIL"` 被掩成 `password="*** TAIL"`，**尾部原样进包**（含空格的
# 口令/令牌在引号内是常见形态）。值按三型依次匹配（形态矩阵见 teeth_regex_morphology.md §二）：
#   ① 闭合引号值：引号内允许空格与 `,` / `;` / `}` / `|` 等分隔符；`\"` 转义引号
#      属值内容，不当作闭合引号；
#   ② 未闭合引号值（含 200KB 尾部截断把首行截在引号中间）：掩到**行尾** —— fail-safe
#      方向是「宁可多掩一段」，不可把尾部留给泄漏面；只掩该行，不跨行吞日志；
#   ③ 无引号值：沿用原口径（遇空白/分隔符即止）—— 无引号时没有可靠的值边界，
#      吞到行尾会把整行诊断信息一起吃掉（与「不靠吞日志规避问题」相悖），故不改此型。
_SECRET_KEY = r"[\"']?(?:password|passwd|pwd|token|secret|api[_-]?key)[\"']?"  # nosec B105 —— 脱敏正则模式串, 非口令字面量
_SECRET_SEP = r"(?:\s*[:=]\s*|\s+)"  # nosec B105 —— 同上, 分隔符模式串
_SECRET_ASSIGN_RE = re.compile(
    r"(?i)(?P<key>" + _SECRET_KEY + r")(?P<sep>" + _SECRET_SEP + r")"
    r"(?:(?P<quote>[\"'])(?P<quoted>(?:\\.|[^\\])*?)(?P=quote)"
    r"|(?P<open>[\"'])(?P<unterminated>[^\n]*)"
    r"|(?P<bare>[^\s,;}]+))"
)


# 脱敏：**中文键**（AUDIT-8836 B1）—— 中文口令提示/日志常写成「登录密码: xxx」，
# 旧实现只认英文键 ⇒ 明文原样进包。中文键的值**整行掩码**：中文无引号值时没有可靠
# 值边界（可能含空格/全角符号），fail-safe 方向是「宁可多掩一段」，且只掩该行、
# 不跨行吞日志。幂等：掩后为「登录密码: ***」，再跑仍替换为同一形态。
_CN_SECRET_ASSIGN_RE = re.compile(
    r"(?im)(?P<key>(?:登录密码|登录口令|管理员密码|密码|口令|令牌|密钥))"
    r"(?P<sep>[ \t]*[:：=][ \t]*)(?P<value>[^\n]*)"
)


def _mask_cn_secret_assign(match: re.Match[str]) -> str:
    """中文键命中：键与分隔符原样保留，值整行置 ***（只掩本行，不跨行）。"""
    return f"{match.group('key')}{match.group('sep')}***"


def _mask_secret_assign(match: re.Match[str]) -> str:
    """保形遮蔽一个「键=值」命中：键与分隔符原样保留，引号配对时一并保留。

    三分支对应 :data:`_SECRET_ASSIGN_RE` 的值三型（闭合引号 / 未闭合引号 / 无引号）。
    未闭合引号型只回填开引号、**不补**闭引号 —— 脱敏不凭空发明原文没有的字符。
    """
    head = match.group("key") + match.group("sep")
    quote = match.group("quote")
    if quote is not None:
        return f"{head}{quote}***{quote}"
    open_quote = match.group("open")
    if open_quote is not None:
        return f"{head}{open_quote}***"
    return f"{head}***"


# 脱敏：Windows 用户目录名（保留结构，去掉真实用户名）。
# 2026-09-23 24h 审计：反斜杠允许 1~2 个 —— JSON 里路径写作 ``C:\\Users\\x``（转义），
# 只认单反斜杠形态时 jsonl 日志里的真实用户名会漏采。
_USER_HOME_RE = re.compile(r"(?i)([A-Za-z]:\\{1,2}Users\\{1,2})([^\\/\s\"']+)")


def redact_text(text: str, *, account: bool = True) -> str:
    """对任意文本做脱敏（幂等；只做确定性掩码，不做「尽力而为」的模糊替换）。

    顺序有意义：先整行吃掉 ``Authorization``，再处理行内 ``Bearer <token>``，
    再处理中文键（整值掩码），最后才处理 ``键=值`` —— 顺序颠倒会留下「令牌尾巴」（已由钉子锁死）。
    """
    out = _AUTH_LINE_RE.sub(r"\1***", text)
    out = _BEARER_RE.sub(r"\1***", out)
    # 中文键整值掩码（AUDIT-8836 B1）：须在英文「键=值」之前，避免英文值类只掩一半。
    out = _CN_SECRET_ASSIGN_RE.sub(_mask_cn_secret_assign, out)
    # 保留原分隔符与引号（``k=v`` / ``k: v`` / ``"k":"v"`` 三种形态各自成形）
    out = _SECRET_ASSIGN_RE.sub(_mask_secret_assign, out)
    out = _USER_HOME_RE.sub(r"\1<user>", out)
    if account:
        out = _redact_accounts(out)
    return out


def _redact_accounts(text: str) -> str:
    """对疑似资金账号（12 位纯数字）做掩码；脱敏器不可用时退化为本模块正则。"""
    # 导入失败只影响掩码强度，不影响出包 —— 用 suppress 保持与旧实现相同的失败路径，
    # 且不新增 fail-open 的 except-return-None（质量棘轮 code_debt_fail_open_returns）。
    sanitize_account: Callable[[str], str] | None = None
    with contextlib.suppress(Exception):
        from my_trader_pkg.common.sanitization import sanitize_account as _sanitize_account

        sanitize_account = _sanitize_account

    def _sub(match: re.Match[str]) -> str:
        raw = match.group(0)
        if sanitize_account is not None:
            try:
                return sanitize_account(raw)
            except Exception as exc:  # pragma: no cover - 脱敏器异常也必须继续掩码
                _log.debug("权威脱敏器异常，退化本模块掩码: %r", exc)
        return f"{raw[:2]}********{raw[-2:]}"

    return re.sub(r"\b\d{12}\b", _sub, text)


def is_denied(path: Path) -> bool:
    """凭证/密钥类文件一律不入包（精确名单 + 词干规则 + 后缀）。"""
    name = path.name.lower()
    if name in _DENY_FILE_NAMES:
        return True
    if any(stem in name for stem in _DENY_WORD_STEMS):
        return True
    return name.endswith(_DENY_SUFFIXES)


@dataclass
class CollectReport:
    """采集结果：成功项与失败项都要落进报告（静默丢 = 假象）。"""

    collected: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    skipped_denied: list[str] = field(default_factory=list)

    def ok(self, item: str) -> None:
        self.collected.append(item)

    def fail(self, item: str, reason: str) -> None:
        self.failed.append(f"{item}: {reason}")

    def deny(self, item: str) -> None:
        self.skipped_denied.append(item)

    def render(self, *, root: Path, redactions: int) -> str:
        lines = [
            "# 诊断包采集报告",
            "",
            f"- 采集时间：{_project_now_cn().strftime('%Y-%m-%d %H:%M:%S')}",
            f"- 应用根目录：{redact_text(str(root))}",
            f"- 脱敏替换次数：{redactions}",
            "- 凭证策略：`.env` / `credentials.env` / `*.pfx` / `*.pem` 等一律**不入包**；",
            "  文本内容经口令/令牌/Authorization/用户目录/资金账号五类掩码"
            "（含中文键：登录密码/密码/口令/令牌/密钥）。",
            "",
            "## 已采集",
            "",
        ]
        lines += [f"- {redact_text(item)}" for item in self.collected] or ["-（无）"]
        lines += ["", "## 采集失败（如实登记，不静默）", ""]
        lines += [f"- {redact_text(item)}" for item in self.failed] or ["-（无）"]
        lines += ["", "## 因命中凭证名单而跳过", ""]
        lines += [f"- {redact_text(item)}" for item in self.skipped_denied] or ["-（无）"]
        lines.append("")
        return "\n".join(lines)


def _tail(path: Path, limit: int) -> str:
    size = path.stat().st_size
    with open(path, "rb") as fh:
        if size > limit:
            fh.seek(size - limit)
        raw = fh.read()
    return raw.decode("utf-8", errors="replace")


#: 日志根的成员前缀（AUDIT-8836-r3 条件级残留）：两个日志根可能各有一份同名文件
#: （如 state/logs/web.log 与 <app_root>/logs/web.log）。成员名固定 logs/<name> 会让后采
#: 者**静默覆盖**先采者，报告却登记两条。带根前缀保证两根内容都进包。
_LOG_ROOT_STATE = "state"
_LOG_ROOT_APP = "app_root"


def _log_candidate_entries(
    root: Path, report: CollectReport | None = None
) -> list[tuple[str, Path]]:
    """日志候选（根标签 + 路径；AUDIT-8836 B2 / r3）。

    发行布局日志落 <state>/logs（launcher 经 runtime_data_env 注入 MT_WEB_LOG_DIR）。
    旧实现只读 <app_root>/logs 并对状态根全文件 iterdir —— 前者漏采全部发行日志，
    后者把「首启登录信息.txt」/ credentials.env 一类凭证面拖进采集面（AUDIT-8836 B1）。
    现口径：
      - 权威目录：runtime_paths.log_dir()，只收 *.log / *.jsonl，成员前缀 logs/state/；
      - 兼容：<app_root>/logs 同后缀（开发树 / 未注入 env 的运维 CLI），前缀 logs/app_root/；
      - 不再扫描状态根（%LOCALAPPDATA%/hx-terminal）下的野生文件。

    report 非 None 时，权威日志根不可用的回退**必须记 report.fail**（模块自述「失败不静默丢」）。
    """
    entries: list[tuple[str, Path]] = []
    seen: set[str] = set()

    def _add(label: str, path: Path) -> None:
        try:
            key = str(path.resolve())
        except OSError:
            key = str(path.absolute())
        if key in seen:
            return
        seen.add(key)
        entries.append((label, path))

    try:
        from my_trader_pkg.common.runtime_paths import log_dir

        authoritative: Path | None = log_dir()
    except Exception as exc:  # runtime 模式缺 env 等：回退但如实登记，不静默
        message = f"runtime_paths.log_dir() 不可用：{exc!r}；已回退 <app_root>/logs"
        _log.warning("日志权威落点不可用，回退应用根 logs/：%r", exc)
        if report is not None:
            report.fail("日志权威落点", message)
        authoritative = None
    for label, base in ((_LOG_ROOT_STATE, authoritative), (_LOG_ROOT_APP, root / "logs")):
        if base is None or not base.is_dir():
            continue
        for pattern in ("*.log", "*.jsonl"):
            for path in sorted(base.glob(pattern)):
                if path.is_file():
                    _add(label, path)
    return entries


def _log_candidates(root: Path) -> list[Path]:
    """兼容面：只回路径（既有测试 / CLI dry-run 用；成员命名走 _log_candidate_entries）。"""
    return [path for _label, path in _log_candidate_entries(root)]


def log_candidates(root: Path) -> list[Path]:
    """公开候选面（CLI / 外部使用；实现单点在上面）。"""
    return _log_candidates(root)


def denied_file_names() -> frozenset[str]:
    """公开凭证拒绝名单（CLI dry-run 展示用；实现单点 _DENY_FILE_NAMES）。"""
    return _DENY_FILE_NAMES


def application_root() -> Path:
    """应用根目录（``my_trader_pkg/`` 与 ``logs/`` 的共同父目录）。

    CLI 的 ``--root`` 默认值与 Web 端点采集口径都取本函数 —— 两端必须指向同一棵树，
    否则「客户点按钮导出的包」与「运维 CLI 导出的包」内容分叉。
    """
    return Path(__file__).resolve().parents[2]


def build_bundle(
    root: Path,
    out_path: Path,
    *,
    tail_bytes: int = DEFAULT_TAIL_BYTES,
    include_tasks: bool = True,
    max_log_files: int | None = None,
) -> CollectReport:
    """采集 + 脱敏 + 打包，返回报告对象（调用方/测试可断言其内容）。

    ``max_log_files``：日志候选上限（Web 一键导出必须设，防超大 ``logs/`` 把导出
    拖成长任务 / 撑爆内存）；截断本身要如实进报告，不静默丢。
    """
    report = CollectReport()
    redactions = {"n": 0}

    def _masked(text: str) -> str:
        masked = redact_text(text)
        redactions["n"] += 0 if masked == text else 1
        return masked

    entries: dict[str, str] = {}

    stamp = root / "my_trader_pkg" / "release_source_commit.json"
    if stamp.is_file():
        entries["version_fingerprint.json"] = _masked(stamp.read_text(encoding="utf-8"))
        report.ok(f"版本指纹 {stamp.name}")
    else:
        report.fail("版本指纹", "my_trader_pkg/release_source_commit.json 不存在（开发树形态？）")

    entries["health.json"] = _masked(_fetch_health(report))

    candidates = _log_candidate_entries(root, report)
    if max_log_files is not None and len(candidates) > max_log_files:
        report.fail(
            "日志候选截断",
            f"共 {len(candidates)} 个，超过上限 {max_log_files}，仅采集前 {max_log_files} 个",
        )
        candidates = candidates[:max_log_files]
    for label, path in candidates:
        # 根前缀防跨根同名覆盖（AUDIT-8836-r3）：logs/state/x.log 与 logs/app_root/x.log 共存。
        rel = f"logs/{label}/{path.name}"
        if is_denied(path):
            report.deny(rel)
            continue
        try:
            entries[rel] = _masked(_tail(path, tail_bytes))
            report.ok(f"日志尾部 {rel}")
        except OSError as exc:
            report.fail(rel, f"读取失败 {exc!r}")

    if include_tasks:
        entries["scheduled_tasks.json"] = _masked(_query_tasks(report))

    report_text = report.render(root=root, redactions=redactions["n"])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in entries.items():
            zf.writestr(name, content)
        zf.writestr("collection_report.md", report_text)
    report.ok(f"打包 {out_path.name}")
    return report


def _fetch_health(report: CollectReport) -> str:
    """读本机 Web Monitor 健康快照；连不上是**正常情形之一**，如实记录。"""
    import urllib.error
    import urllib.request

    try:

        class _RejectHealthRedirects(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args: object, **kwargs: object) -> None:
                return None

        # 每次调用独占opener：固定健康来源不接受环境代理或任何重定向。
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _RejectHealthRedirects()
        )
        with opener.open(_HEALTH_URL, timeout=3) as resp:  # nosec B310
            raw = resp.read(_HEALTH_MAX_BYTES + 1)
        if len(raw) > _HEALTH_MAX_BYTES:
            raise ValueError("健康响应超过读取上限")
        # 单源严格 JSON 校验；保留合法响应原文，拒收非有限值/截断体而非误记成功。
        json_dumps(json_loads(raw))
        payload = raw.decode("utf-8")
        report.ok(f"健康快照 {_HEALTH_URL}")
        return payload
    except (urllib.error.URLError, OSError, ValueError, RecursionError) as exc:
        report.fail("健康快照", f"{_HEALTH_URL} 不可用（{exc}）")
        return json.dumps(
            {"reachable": False, "url": _HEALTH_URL, "error": str(exc)},
            ensure_ascii=False,
            allow_nan=False,
        )


def _schtasks_exe() -> str:
    r"""``schtasks`` 的**绝对路径**（bandit B607：不依赖 cwd/PATH 查找 ⇒ 消除查找劫持面）。

    仅 Windows 调用；``SystemRoot`` 缺失时回落 ``C:\Windows``（调用点已有平台前置判断）。
    """
    root = env_str_raw("SYSTEMROOT", "C:\\Windows")
    exe = Path(root) / "System32" / "schtasks.exe"
    # 存在性回落：SYSTEMROOT 被污染/指向不存在路径时退回 PATH 查找，
    # 保证**不比**改动前（原直接走 PATH）更差。
    return str(exe) if exe.is_file() else "schtasks"


def _decode_console(raw: bytes) -> str:
    """解 OS 工具控制台输出 —— 委托 ``decode_os_output`` 单源。

    单源 = ``scripts/os_tool_output_codec.py::decode_os_output``
    （``os_tool_output_codec.md``）。延迟 import 避免诊断模块启动时加载额外依赖。
    只有真正查计划任务（Windows）时才需要，不让工具树依赖进入 Web 进程启动路径。
    """
    from scripts.os_tool_output_codec import decode_os_output

    return decode_os_output(raw)


def _query_tasks(report: CollectReport) -> str:
    """查本机计划任务注册状态（Windows 才有；非 Windows / 不可用一律 fail-soft）。"""
    import subprocess

    platform: str = sys.platform
    if platform != "win32":
        report.fail("计划任务状态", "非 Windows 平台，跳过")
        return json.dumps(
            {"platform": platform, "supported": False}, ensure_ascii=False, allow_nan=False
        )
    try:
        # 取 **bytes** 后自行解码（见 _decode_console）：zh-CN Windows 的 schtasks 输出是
        # GBK，硬按 utf-8 解会把中文列打成替换符（2026-09-23 24h 审计）。
        proc = subprocess.run(
            [_schtasks_exe(), "/query", "/fo", "csv", "/nh"],
            capture_output=True,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        report.fail("计划任务状态", f"schtasks 不可用（{exc}）")
        return json.dumps(
            {"supported": True, "error": str(exc)}, ensure_ascii=False, allow_nan=False
        )
    if proc.returncode != 0:
        report.fail("计划任务状态", f"schtasks rc={proc.returncode}")
        return json.dumps(
            {"supported": True, "returncode": proc.returncode}, ensure_ascii=False, allow_nan=False
        )
    try:
        stdout = _decode_console(proc.stdout)
    except Exception as exc:  # pragma: no cover - 单源不可用/异常时也必须 fail-soft
        report.fail("计划任务状态", f"控制台输出解码失败（{exc!r}）")
        return json.dumps(
            {"supported": True, "error": "decode_failed"}, ensure_ascii=False, allow_nan=False
        )
    rows = [
        line
        for line in stdout.splitlines()
        if any(marker in line.lower() for marker in _TASK_NAME_MARKERS)
    ]
    if rows:
        report.ok(f"计划任务状态（命中 {len(rows)} 条）")
    else:
        # 「命中 0 条」本身就是结论：客户机上任务全未注册 ⇒ 情报批不会跑。
        # 修前记成 report.ok("（命中 0 条）")，厂商会读成「已查过、已注册」而漏掉这条线索。
        report.fail(
            "计划任务状态",
            f"未匹配到任何 {_TASK_NAME_MARKERS[0]}_* 任务（可能全部未注册；"
            "前缀权威见 configs/scheduled_tasks.toml）",
        )
    return json.dumps(
        {"supported": True, "matched": rows}, ensure_ascii=False, allow_nan=False, indent=2
    )


__all__ = [
    "DEFAULT_TAIL_BYTES",
    "CollectReport",
    "application_root",
    "build_bundle",
    "denied_file_names",
    "is_denied",
    "log_candidates",
    "redact_text",
]
