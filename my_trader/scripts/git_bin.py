#!/usr/bin/env python3
"""git 二进制解析的**单一权威实现**（本仓「同语义禁双实现」的唯一入口）。

权威：`my_trader/.trae/rules/local_cmd_env.md` §11 + `pitfall_ledger.md` P-20260918-7。

## 为什么需要它（不是「再写一个 which」）

本机存在**两个** git，行为不同：

| 二进制 | 版本 | 写多级 ref | 位置 |
|---|---|---|---|
| **PortableGit** | 2.55.0.windows.3 | ❌ **rc=0、stderr 全空、静默丢弃** | `…\\PortableGit\\versions\\1.2.0\\mingw64\\bin\\git.EXE` |
| **系统 git** | 2.50.1.windows.1 | ✅ 正常 | `C:\\Program Files\\Git\\cmd\\git.exe` |

「多级 ref」= 需要新建中间目录者（如 `refs/remotes/X/audit/a`）；
写**单级** ref（父目录已存在，如 `refs/heads/x`）**两者都正常**。
后果：用 PortableGit 跑 `git fetch` 会打印一堆 `* [new branch]`、exit 0，
而 `refs/remotes/**` **一条都不更新** —— 「fetch 静默丢弃全部远程跟踪 ref 更新」。

### ⚠ 关键：坑的**触发条件是 PATH 顺序**，不是「裸 `git`」本身（2026-09-18 20:1x 对照实测）

| 场景 | 裸 `git` 实际命中 | 写多级 ref 落地 |
|---|---|---|
| **Bash 工具**（平台把 `…PortableGit\\mingw64\\bin` 注入到 PATH **首位**） | PortableGit | ❌ DROPPED |
| **Python 进程**（`subprocess(["git", …])`；系统 git 在 PATH 第 31 位、PortableGit 的 `mingw64/bin` 不在） | 系统 git | ✅ LANDED |

⇒ 本仓 `scripts/` 下**裸 `"git"` 的 Python 调用点当前并不踩坑**（不要据此制造恐慌），
但**在 Bash 工具里手敲 `git` 一定踩坑**，且**任何进程若 PATH 被前置 PortableGit 就踩坑**。
本模块的价值：① 给「必须写 ref」的 Python 调用一个**不依赖 PATH 顺序**的钉；
② 提供可判定判据（`--probe` / `verify-git-env`）让「本环境此刻是否安全」可测。

## 解析顺序（严格）

1. `MT_GIT_BIN` / `MT_GIT_BIN`（显式钉；自检不过则**留痕后继续**，不直接失明）
2. `MT_GIT_ROOT` 派生（`Git/cmd/git.exe` → `mingw64/bin/git.exe` → `bin/git`）
3. **已知系统安装位置**（`ProgramW6432` / `ProgramFiles` / `ProgramFiles(x86)` /
   `LOCALAPPDATA\\Programs` 拼 `Git/cmd/git.exe`）—— **⚠ 排在 `which` 之前**：
   这样即使 PATH 被 PortableGit 前置，仍能解析到系统 git（这正是本模块相对
   `shutil.which("git")` 的**全部价值所在**）。
4. `shutil.which("git")` —— 兜底，可能是 PortableGit。
5. 候选全部不过 ⇒ 返回首个候选并留痕（fail-open 到「能用」，但报告会标注风险）。

## 多级 ref 写探针（可选，昂贵）

`can_write_multilevel_ref()` 是**唯一**能区分「系统 git」与「PortableGit」的判据：
真写一个多级 ref 再用另一个二进制复核落地。默认**不跑**（约 1-2s，且会短暂写 ref），
仅在 `strict=True` 或 `git_env_report(probe=True)` 时启用。

## 用法

    from scripts.git_bin import resolve_git_bin, run_git
    git = resolve_git_bin()              # str | None
    rc, out, err = run_git("rev-parse", "HEAD")

⚠ 跨包 import 时本仓测试/脚本的 `sys.path` 口径不一，故同时提供
`scripts/` 相对导入与顶层 `import git_bin` 两种可达性（见文件尾部 compat 段）。
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

#: 进程内缓存（模块级标志属「进程级一次」隐患 —— 与本仓历史污染教训同族，
#: 故提供 `reset_cache()` 显式失效点，测试可重置以消除顺序依赖）。
_GIT_BIN_CACHE: str | None = None

#: 探针 ref 前缀（多级，用于区分 PortableGit；事后由本模块自行 mv 走）。
_PROBE_NS = "refs/remotes/_gitbin_probe"

#: PortableGit 的特征路径片段（命中即视为高风险；仅用于**报告**，不用于放行判断）。
_PORTABLE_MARKERS = ("portablegit", "\\workbuddy\\binaries\\")


def repository_env() -> dict[str, str]:
    """显式按 cwd/-C 定位仓库时，清除提交钩子继承的仓库定位变量。

    GIT_WORK_TREE=. 会随子进程 cwd 改变而指向 my_trader 子目录，导致前缀丢失。
    保留 GIT_INDEX_FILE，提交钩子的备用暂存区仍是本次提交的唯一判定快照。
    此函数只返回子进程环境，不修改当前进程或 Git 配置。
    """
    selectors = {"GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_PREFIX"}
    return {key: value for key, value in os.environ.items() if key not in selectors}


def reset_cache() -> None:
    """清空解析缓存（测试 / 运行期环境变化后显式重置）。"""
    global _GIT_BIN_CACHE
    _GIT_BIN_CACHE = None


def _looks_like_git(path: str) -> bool:
    """可运行性自检：``<path> --version`` 成功且输出以 ``git version`` 开头。

    防「存在但不可运行 / 根本不是 git」的候选被误接受 —— Windows
    ``os.access(path, os.X_OK)`` 对普通文件恒 True，单靠 ``isfile``+``X_OK``
    会给出「假可用」钉，随后 subprocess 抛 ``OSError`` 被吞成 ``None`` → 静默失明。
    """
    if not (path and os.path.isfile(path)):
        return False
    try:
        out = subprocess.run(
            [path, "--version"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
            check=False,
        )
    except (subprocess.SubprocessError, OSError, ValueError):
        return False
    return out.returncode == 0 and (out.stdout or "").strip().startswith("git version")


def is_portable_git(path: str) -> bool:
    """启发式：该路径是否指向 PortableGit（**仅供报告/告警**，不作为放行判据）。

    判据是**路径形态**（本机已实测确认的唯一 PortableGit 安装位置）。
    真正的功能判据只有 :func:`can_write_multilevel_ref`。
    """
    low = path.replace("/", "\\").lower()
    return any(m in low for m in _PORTABLE_MARKERS)


def _system_git_candidates() -> list[str]:
    """已知系统安装位置派生的候选（环境变量派生，无机器盘符字面量 —— 过 path-home 门禁）。"""
    cands: list[str] = []
    git_root = os.environ.get("MT_GIT_ROOT", "").strip()
    if git_root:
        for rel in (("cmd", "git.exe"), ("mingw64", "bin", "git.exe"), ("bin", "git")):
            cands.append(os.path.join(git_root, *rel))
    for var in ("ProgramW6432", "ProgramFiles", "ProgramFiles(x86)"):
        root = os.environ.get(var, "").strip()
        if root:
            cands.append(os.path.join(root, "Git", "cmd", "git.exe"))
    local = os.environ.get("LOCALAPPDATA", "").strip()
    if local:
        cands.append(os.path.join(local, "Programs", "Git", "cmd", "git.exe"))
    return cands


def _candidates() -> list[str]:
    """按严格优先级返回候选（**系统位置先于 `which`**，见模块 docstring 理由）。"""
    out: list[str] = []
    for var in ("MT_GIT_BIN", "MT_GIT_BIN"):
        v = os.environ.get(var, "").strip()
        if v:
            out.append(v)
    out.extend(_system_git_candidates())
    which = shutil.which("git")
    if which:
        out.append(which)
    # 去重保序
    seen: set[str] = set()
    uniq: list[str] = []
    for c in out:
        key = c.replace("/", "\\").lower()
        if key not in seen:
            seen.add(key)
            uniq.append(c)
    return uniq


def resolve_git_bin(strict: bool = False, probe: bool = False) -> str | None:
    """解析可用的 git 绝对路径；找不到返回 ``None``。

    :param strict: 只接受**通过多级 ref 写探针**的候选（能区分系统 git 与 PortableGit）。
    :param probe: 是否启用写探针（昂贵且会短暂写 ref；默认关闭）。

    缓存策略：默认解析结果缓存；``strict=True`` 的严格结果**不写入**默认缓存，
    以免把「贵」带进后续廉价调用。``reset_cache()`` 可显式清空。
    """
    global _GIT_BIN_CACHE

    if probe or strict:
        # 贵路径：逐候选跑写探针，取第一个真正能写多级 ref 的。
        for cand in _candidates():
            if not _looks_like_git(cand):
                continue
            if not probe:
                # strict 但未开 probe：保守要求「非 PortableGit 形态」，
                # 避免为了省 1s 把已知坏二进制当成严格结果返回。
                if is_portable_git(cand):
                    continue
                return cand
            if can_write_multilevel_ref(cand):
                if not strict:
                    _GIT_BIN_CACHE = cand
                return cand
        return None

    if _GIT_BIN_CACHE is not None:
        return _GIT_BIN_CACHE

    explicit = {
        os.environ.get(v, "").strip()
        for v in ("MT_GIT_BIN", "MT_GIT_BIN")
        if os.environ.get(v, "").strip()
    }
    cands = _candidates()
    for cand in cands:
        if _looks_like_git(cand):
            _GIT_BIN_CACHE = cand
            return cand
        if cand in explicit:
            _blind_notes.append(f"显式钉不可用，已跳过并回退下一候选：{cand}")
    if cands:
        # fail-open：全部候选不过时，仍返回首个未自检的位置，让上层能用并留痕告警。
        _blind_notes.append("全部候选未过自检；返回首个候选（可能不可用，上层须留痕）")
        _GIT_BIN_CACHE = cands[0]
        return cands[0]
    return None


#: 解析过程中的「失明」留痕（供上层落 durable 记录；见本仓「跳过必有痕」铁律 S3）。
_blind_notes: list[str] = []


def blind_notes() -> list[str]:
    """返回解析期间的失明说明（只读副本）。"""
    return list(_blind_notes)


def run_git(
    *args: str, git: str | None = None, timeout: int = 300, text: bool = True
) -> tuple[int, str, str]:
    """跑一次 git，返回 ``(rc, stdout, stderr)``。

    ``text=True`` 时强制 ``encoding="utf-8", errors="replace"``
    —— Windows 上读 git 输出不这么做会因中文路径 ``UnicodeDecodeError``
    导致 ``stdout is None``（见 `local_cmd_env.md` §4）。

    找不到 git 时返回 ``(127, "", "git 不可用")``（fail-closed，不抛）。
    """
    exe = git or resolve_git_bin()
    if not exe:
        return 127, "", "git 不可用：未解析到任何候选二进制"
    try:
        if text:
            p = subprocess.run(
                [exe, *args],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            )
            return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()
        pb = subprocess.run([exe, *args], capture_output=True, timeout=timeout, check=False)
        return (
            pb.returncode,
            (pb.stdout or b"").decode("utf-8", "replace"),
            (pb.stderr or b"").decode("utf-8", "replace"),
        )
    except (subprocess.SubprocessError, OSError, ValueError) as exc:
        return 127, "", f"git 调用异常：{exc}"


def _prune_empty_probe_dirs(start: Path, stop_exclusive: Path) -> None:
    """从 ``start`` 起向父级逐级删除**空**目录，到 ``stop_exclusive``（不含）为止。

    best-effort：遇到第一个非空目录即停止；任何 ``OSError`` 只打一条可审计的痕迹
    后停止（探针结论不依赖清理是否成功）。用于清掉 ``update-ref -d`` 之后的探针空目录。
    """
    cur = start
    while cur != stop_exclusive and cur != cur.parent:
        try:
            if not cur.is_dir() or any(cur.iterdir()):
                break
            cur.rmdir()
        except OSError as exc:
            print(f"[git_bin] 探针目录清理失败(忽略): {exc}", file=sys.stderr)
            break
        cur = cur.parent


def can_write_multilevel_ref(git_exe: str, timeout: int = 20) -> bool:
    """**唯一**能区分系统 git 与 PortableGit 的功能判据。

    写一个需新建中间目录的多级 ref，再用**另一个**二进制复核是否落地
    （用同一个二进制复核无法识破「同一进程内自洽」的假象）。
    探针 ref 事后由本模块用**复核用的那个二进制** `mv` 走（不留垃圾）。

    PortableGit 的行为：``update-ref`` **rc=0、stderr 全空、但 ref 不落地**。
    """
    import uuid as _uuid

    probe = f"{_PROBE_NS}/{_uuid.uuid4().hex[:12]}/x"
    # 复核者：优先系统位置，避免与被测者同源。
    verifier = next(
        (c for c in _system_git_candidates() if _looks_like_git(c)),
        None,
    )
    if verifier is None or verifier == git_exe:
        verifier = git_exe  # 退化为自复核（可信度下降，仍优于不检）
    try:
        head = subprocess.run(
            [git_exe, "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        ).stdout
        head = (head or "").strip()
        if not head:
            return False
        subprocess.run(
            [git_exe, "update-ref", probe, head],
            capture_output=True,
            timeout=timeout,
            check=False,
        )
        landed = subprocess.run(
            [verifier, "rev-parse", "--verify", "-q", probe],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        )
        ok = landed.returncode == 0 and (landed.stdout or "").strip() == head
        return ok
    except (subprocess.SubprocessError, OSError, ValueError):
        return False
    finally:
        # 清理：用系统 git 删（PortableGit 删多级 ref 同样不可靠）。
        try:
            subprocess.run(
                [verifier, "update-ref", "-d", probe],
                capture_output=True,
                timeout=timeout,
                check=False,
            )
            # update-ref -d 后空目录仍在，一并清掉（尽力而为）。
            #
            # ⚠ 索引**从 `_PROBE_NS` 自身段数推导**，绝不写死数字 —— 历史缺陷
            # （门禁审计 r7 §3.2 / B-03）：这里曾写 `probe.split("/")[2]`，而
            # `_PROBE_NS = "refs/remotes/_gitbin_probe"` 恰好 3 段 ⇒ `[2]` 取到
            # 命名空间段 `_gitbin_probe` 而非 UUID 段 ⇒ 待删目录算错 ⇒ 清理恒 no-op，
            # 探针空目录永久残留。段数一旦再变，「写死 [3]」会重犯同型错误。
            ns_parts = _PROBE_NS.split("/")
            top = probe.split("/")[len(ns_parts)]
            gd = subprocess.run(
                [verifier, "rev-parse", "--git-dir"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            ).stdout
            if gd:
                git_dir = Path((gd or "").strip())
                ns_dir = git_dir / Path(*ns_parts)
                probe_dir = ns_dir / top
                # 上溯边界取 refs/remotes —— 从探针目录逐级删除**空**目录，直到该边界
                # （不含），确保任意深度的命名空间都被清干净、且不误删 refs/remotes 本身。
                _prune_empty_probe_dirs(probe_dir, git_dir / "refs" / "remotes")
                if probe_dir.exists():
                    # 清理是 best-effort（探针 ref 已由 verifier 侧 update-ref -d 删除），
                    # 但**不许静默**：未清掉的目录打一条醒目 WARN 供审计。
                    print(
                        f"[git_bin][WARN] 探针目录未清干净（清理是 best-effort，"
                        f"探针结论不受影响）: {probe_dir}",
                        file=sys.stderr,
                    )
        except (subprocess.SubprocessError, OSError, ValueError) as exc:
            # 探针收尾整体失败同样不影响结论：探针 ref 的存在性由调用方按 sha 判定。
            print(f"[git_bin] 探针收尾失败(忽略): {exc}", file=sys.stderr)


# ── ref 删除的「删后验证」收口（2026-09-20 对象库损坏 / ref 卫生）────────────
#
# 立档理由：裸 `git` 写多级 ref 会 `rc=0` / stderr 全空 / **静默丢弃**（P-20260918-7）⇒
# 删 ref 绝不能只看 `rc`。本函数把「删 → 验证消失 → 残留则 pack-refs → 再验证」做成
# **fail-loud** 的单一入口，并**复用** :func:`resolve_git_bin`（禁裸 git）。


def _ref_path(root: Path | str, name: str, git: str | None = None) -> Path | None:
    """解析仓库内某个 ``.git`` 侧文件路径（``rev-parse --git-path <name>``）。"""
    exe = git or resolve_git_bin()
    if not exe:
        return None
    rc, out, _err = run_git("-C", str(root), "rev-parse", "--git-path", name, git=exe)
    if rc != 0 or not out:
        return None
    p = Path(out)
    if not p.is_absolute():
        p = (Path(root) / p).resolve()
    return p


def _ref_resolvable(root: Path | str, ref: str, git: str | None = None) -> bool:
    """``ref`` 是否仍可枚举（``for-each-ref`` 返回非空即算存在）。"""
    exe = git or resolve_git_bin()
    if not exe:
        return False
    rc, out, _err = run_git("-C", str(root), "for-each-ref", "--format=%(refname)", ref, git=exe)
    return rc == 0 and bool(out.strip())


def _packed_refs_has(root: Path | str, ref: str, git: str | None = None) -> bool:
    """``packed-refs`` 文本里是否仍有 ``ref`` 的残留行（逐行取第二列比对）。"""
    p = _ref_path(root, "packed-refs", git)
    if p is None or not p.is_file():
        return False
    try:
        text = p.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith("^"):
            continue
        parts = line.split()
        if len(parts) >= 2 and parts[1] == ref:
            return True
    return False


def delete_ref_verified(
    root: Path | str,
    ref: str,
    *,
    stale_min: int = 30,
    git: str | None = None,
) -> tuple[int, str]:
    """删除 ``ref`` 并**验证已消失**（含 packed-refs 残留清理）；任一步不过 ⇒ **fail-loud**。

    步骤：① ``update-ref -d <ref>``；② ``for-each-ref`` 验证 ref 已消失；
    ③ 若 ``packed-refs`` 仍有该 ref 残留 ⇒ 在维护锁下 ``pack-refs --all`` 后**再验证**；
    ④ 任一步不通过 ⇒ 返回非 0 + 明确原因（**绝不静默当成功**）。

    ⚠ 必须用 :func:`resolve_git_bin` 取二进制（裸 ``git`` 写多级 ref 会 ``rc=0`` /
    stderr 全空 / 静默丢弃；见 ``.trae/rules/local_cmd_env.md`` §11）。

    返回 ``(rc, message)``：``rc == 0`` 表示已删除并验证通过。
    """
    exe = git or resolve_git_bin()
    if not exe:
        return 127, "git 不可用：未解析到任何候选二进制"
    if not ref.strip():
        return 2, "ref 为空，拒绝删除"

    rc, _out, err = run_git("-C", str(root), "update-ref", "-d", ref, git=exe)
    if rc != 0:
        return rc, f"update-ref -d {ref} 失败：{(err or '').strip()[:200]}"

    if _packed_refs_has(root, ref, exe):
        # packed-refs 残留 ⇒ 锁下 pack-refs --all 重写，再验证（清不掉即 fail-loud）。
        try:
            from git_maint_lock import git_maint_lock
        except ImportError as exc:  # pragma: no cover - 同目录模块，正常可达
            return 1, f"{ref} 在 packed-refs 有残留，但维护锁模块不可用：{exc}"
        with git_maint_lock(op="pack-refs", stale_min=stale_min, root=Path(root)) as held:
            if not held:
                return 1, f"{ref} 在 packed-refs 有残留，但维护静默窗口拒绝 pack-refs ⇒ fail-loud"
            rc2, _o2, err2 = run_git("-C", str(root), "pack-refs", "--all", git=exe)
        if rc2 != 0:
            return rc2, f"pack-refs --all 失败：{(err2 or '').strip()[:200]}"

    if _ref_resolvable(root, ref, exe):
        return 1, f"{ref} 删除后仍可解析（update-ref -d 未落地）⇒ fail-loud"
    if _packed_refs_has(root, ref, exe):
        return 1, f"pack-refs --all 后 {ref} 仍在 packed-refs 有残留 ⇒ fail-loud"
    return 0, f"已删除 {ref} 并验证消失"


@dataclass(frozen=True)
class GitEnvReport:
    """`git_env_report()` 的结构化结果。"""

    resolved: str | None
    version: str
    which: str | None
    portable_risk: bool
    #: True = 多级 ref 写探针通过；None = 未跑探针（未证伪也未证实）
    multilevel_ok: bool | None
    notes: tuple[str, ...]

    @property
    def safe(self) -> bool:
        """结论：是否**可判定**为安全（未跑探针时不得声称安全 —— fail-closed）。"""
        return bool(self.resolved) and self.multilevel_ok is True


def git_env_report(probe: bool = False) -> GitEnvReport:
    """出「本环境 git 是否可靠」的可判定报告。

    ``probe=False`` 时 :attr:`GitEnvReport.multilevel_ok` 为 ``None``
    —— 此时**不得**据以判「安全」（未证伪 ≠ 证实）。
    """
    resolved = resolve_git_bin()
    which = shutil.which("git")
    version = ""
    if resolved:
        try:
            version = (
                subprocess.run(
                    [resolved, "--version"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=10,
                    check=False,
                ).stdout
                or ""
            ).strip()
        except (subprocess.SubprocessError, OSError, ValueError):
            version = ""
    ok: bool | None = None
    if probe and resolved:
        ok = can_write_multilevel_ref(resolved)
    notes = list(blind_notes())
    if (
        which
        and resolved
        and which.replace("/", "\\").lower() == resolved.replace("/", "\\").lower()
    ):
        notes.append("PATH 上的裸 `git` 与解析结果同源 —— 裸调用会命中它；一律用全路径。")
    if which and is_portable_git(which):
        notes.append(f"PATH 首位裸 `git` 是 PortableGit（{which}）⇒ 写多级 ref 会静默丢弃。")
    return GitEnvReport(
        resolved=resolved,
        version=version,
        which=which,
        portable_risk=bool(which and is_portable_git(which)),
        multilevel_ok=ok,
        notes=tuple(notes),
    )


def main(argv: list[str] | None = None) -> int:
    """CLI：``python -m scripts.git_bin [--probe] [--json]``（只读；``--probe`` 会短暂写探针 ref）。"""
    import argparse
    import json

    ap = argparse.ArgumentParser(description="git 二进制解析与环境自检（只读）")
    ap.add_argument("--probe", action="store_true", help="跑多级 ref 写探针（昂贵，会短暂写 ref）")
    ap.add_argument("--json", action="store_true", help="JSON 输出")
    a = ap.parse_args(argv)

    rep = git_env_report(probe=a.probe)
    if a.json:
        print(
            json.dumps(
                {
                    "resolved": rep.resolved,
                    "version": rep.version,
                    "which": rep.which,
                    "portable_risk": rep.portable_risk,
                    "multilevel_ok": rep.multilevel_ok,
                    "safe": rep.safe,
                    "notes": list(rep.notes),
                },
                ensure_ascii=False,
                indent=2,
                allow_nan=False,
            )
        )
    else:
        print("=== git 二进制环境自检 ===")
        print(f"  解析结果：{rep.resolved}")
        print(f"  版本    ：{rep.version or '(未知)'}")
        print(
            f"  PATH 裸 git：{rep.which or '(无)'}{'  ⚠ PortableGit' if rep.portable_risk else ''}"
        )
        print(
            f"  多级 ref 写探针：{rep.multilevel_ok}"
            + ("（未跑；不得据以判安全）" if rep.multilevel_ok is None else "")
        )
        for n in rep.notes:
            print(f"  [note] {n}")
        print(
            f"裁决: {'OK' if rep.safe else ('FAIL' if rep.multilevel_ok is False else 'UNKNOWN')}"
        )
    if rep.multilevel_ok is False:
        return 1
    if not rep.resolved:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
