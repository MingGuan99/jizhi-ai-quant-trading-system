"""发布尝试与消费者共用的 MC 状态，旧快照内容独立保留。"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import logging
import re
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import date_stamp
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.momentum_confirm._chain_observability import _write_heartbeat, _write_json
from my_trader_pkg.intel.momentum_confirm.config import McConfig
from my_trader_pkg.intel.pool_snapshot_immutability import publish_pool_snapshot


logger = logging.getLogger(__name__)
# 当前 XT 产物及已证实的网页旧件；只验证形状，不证明证券或交易所归属。
_ADVANCED_CODE = re.compile(r"[0-9]{6}(?:\.(?:SH|SZ|BJ|XSHG|XSHE))?")


def _read_object(path: Path) -> dict[str, Any]:
    return _decode_object(path.read_bytes(), path)


def _decode_object(raw: bytes, path: Path) -> dict[str, Any]:
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError(f"MC 产物不是对象：{path.name}")
    return data


class ChainAttempt:
    def __init__(self, cfg: McConfig, day: dt.date) -> None:
        self._cfg = cfg
        self._day = day
        directory, stamp = cfg.pool_dir, date_stamp(day)
        self.marker = directory / f"attempt_{stamp}.json"
        self.lock = directory / f"attempt_{stamp}.lock"
        self.intermediate = directory / f"intermediate_{stamp}.json"
        self.advanced = directory / f"advanced_{stamp}.json"

    def state(self) -> dict[str, Any]:
        try:
            marker = _read_object(self.marker)
        except FileNotFoundError:
            return {"stage": "absent"}
        except (OSError, ValueError):
            return {"stage": "unreadable"}
        stage = marker.get("stage")
        attempt_id = marker.get("attempt_id")
        if not isinstance(stage, str) or (
            "reason" in marker and not isinstance(marker["reason"], str)
        ):
            return {"stage": "unreadable"}
        if stage == "advanced":
            # 从无标记旧件晋升时写方显式写入 null，仍必须绑定本次发布的 revision。
            revision = marker.get("revision")
            if "attempt_id" not in marker or not isinstance(revision, str) or not revision.strip():
                return {"stage": "unreadable"}
            if attempt_id is None:
                return marker
        elif stage in {"building_advanced", "advanced_failed"}:
            build_id = marker.get("build_id")
            if "attempt_id" not in marker or not isinstance(build_id, str) or not build_id.strip():
                return {"stage": "unreadable"}
            if attempt_id is None:
                return marker
        elif stage not in ("reading_theme", "intermediate", "failed"):
            return {"stage": "unreadable"}
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            return {"stage": "unreadable"}
        return marker

    def start(self) -> str:
        attempt_id = uuid.uuid4().hex
        with exclusive_file_lock(self.lock):
            _write_json(self.marker, {"attempt_id": attempt_id, "stage": "reading_theme"})
        return attempt_id

    def record_intermediate(
        self,
        attempt_id: str,
        *,
        payload: dict[str, Any] | None,
        reason: str = "",
    ) -> bool:
        with exclusive_file_lock(self.lock):
            if self.state() != {"attempt_id": attempt_id, "stage": "reading_theme"}:
                return False
            stage = "failed"
            if payload is not None:
                _write_json(self.intermediate, {**payload, "attempt_id": attempt_id})
                stage = "intermediate"
            _write_json(self.marker, {"attempt_id": attempt_id, "stage": stage, "reason": reason})
            _write_heartbeat(
                self._cfg,
                self._day,
                "chain",
                {
                    "stage": "intermediate",
                    "attempt_id": attempt_id,
                    "ok": payload is not None,
                    "theme_ok": payload is not None,
                    "note": reason,
                    "entries_n": (payload or {}).get("entries_n", 0),
                    "dq": ((payload or {}).get("dq") or {}).get("status", "ok")
                    if payload
                    else "degraded",
                },
            )
            return True

    def start_advanced(self) -> dict[str, Any]:
        """领取当前中级尝试下的新高级构建。等待时保留旧字节并撤销旧资格。"""
        with exclusive_file_lock(self.lock):
            prior = self.state()
            if prior.get("stage") not in {
                "absent",
                "intermediate",
                "advanced",
                "building_advanced",
                "advanced_failed",
            }:
                return prior
            claim = {
                "attempt_id": prior.get("attempt_id"),
                "stage": "building_advanced",
                "build_id": uuid.uuid4().hex,
            }
            _write_json(self.marker, claim)
            return claim

    def read_intermediate(self, claim: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        if claim.get("stage") != "building_advanced":
            return None, claim.get("reason") or "upstream_attempt_unavailable"
        data, reason = self._read_intermediate(claim)
        return (data, reason) if self.state() == claim else (None, "superseded")

    def _read_intermediate(self, claim: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        try:
            data = _read_object(self.intermediate)
        except FileNotFoundError:
            return None, "no_intermediate"
        except (OSError, ValueError):
            return None, "intermediate_unreadable"
        if data.get("date") != self._day.isoformat() or not isinstance(data.get("entries"), list):
            return None, "intermediate_unreadable"
        if data.get("note") == "theme_pool_query_failed":
            return None, "theme_pool_query_failed"
        if data.get("attempt_id") != claim.get("attempt_id"):
            return None, "upstream_attempt_unavailable"
        return data, ""

    def _write_advanced_heartbeat(self, payload: dict[str, Any]) -> None:
        """业务标记已提交；心跳只做诊断，不能反向改变提交结果。"""
        try:
            _write_heartbeat(self._cfg, self._day, "chain", payload)
        except OSError:
            logger.warning("高级池心跳写入失败 (%s)", self._day, exc_info=True)

    def fail_advanced(self, claim: dict[str, Any], reason: str) -> dict[str, Any]:
        if claim.get("stage") == "building_advanced":
            with exclusive_file_lock(self.lock):
                if self.state() != claim:
                    reason = "superseded"
                else:
                    _write_json(
                        self.marker, {**claim, "stage": "advanced_failed", "reason": reason}
                    )
                    self._write_advanced_heartbeat(
                        {
                            "stage": "advanced",
                            "attempt_id": claim["attempt_id"],
                            "ok": False,
                            "note": reason,
                            "dq": "degraded",
                        },
                    )
        return {
            "date": self._day.isoformat(),
            "stage": "advanced",
            "ok": False,
            "entries": [],
            "note": reason,
        }

    def record_advanced(self, prior: dict[str, Any], payload: dict[str, Any]) -> bool:
        with exclusive_file_lock(self.lock):
            if prior.get("stage") != "building_advanced" or self.state() != prior:
                return False
            # 新的中级结果还未披露。先写文件，再把此次高级标记为可见。
            attempt_id = prior.get("attempt_id")
            revision = uuid.uuid4().hex
            payload.update(attempt_id=attempt_id, revision=revision)
            _write_json(self.advanced, payload)
            _write_json(
                self.marker, {"attempt_id": attempt_id, "stage": "advanced", "revision": revision}
            )
            self._write_advanced_heartbeat(
                {
                    "stage": "advanced",
                    "attempt_id": attempt_id,
                    "revision": revision,
                    "filter_mode": payload["filter_mode"],
                    "admitted_n": payload["admitted_n"],
                    "llm_calls": payload["llm_meta"]["calls"],
                    "dq": (payload.get("dq") or {}).get("status", "ok"),
                },
            )
            return True

    def read_advanced(self) -> tuple[dict[str, Any] | None, str]:
        doc, reason, _ = self.read_advanced_document()
        return doc, reason

    def read_advanced_document(self) -> tuple[dict[str, Any] | None, str, str | None]:
        """同一次读取绑定可消费的高级池、拒绝原因和原始字节摘要。"""
        return self._read_advanced_document(allow_web_legacy=False)

    def read_advanced_for_web_document(self) -> tuple[dict[str, Any] | None, str, str | None]:
        """仅保留既有网页成员及人工预览/部署的无标记旧格式。"""
        return self._read_advanced_document(allow_web_legacy=True)

    def _read_advanced_document(
        self, *, allow_web_legacy: bool
    ) -> tuple[dict[str, Any] | None, str, str | None]:
        state = self.state()
        if state.get("stage") == "unreadable":
            return None, "attempt_unreadable", None
        if state.get("stage") not in ("absent", "advanced"):
            return None, state.get("reason") or "upstream_attempt_unavailable", None
        try:
            raw = self.advanced.read_bytes()
            doc = _decode_object(raw, self.advanced)
        except FileNotFoundError:
            reason = (
                "advanced_empty"
                if state.get("stage") == "absent"
                else "upstream_attempt_unavailable"
            )
            return None, reason, None
        except (ValueError, OSError):
            return None, "advanced_unreadable", None
        if (
            doc.get("attempt_id") != state.get("attempt_id")
            or doc.get("revision") != state.get("revision")
            or self.state() != state
        ):
            return None, "upstream_attempt_unavailable", None
        entries = doc.get("entries")
        accepted_dates: tuple[str, ...] = (self._day.isoformat(),)
        if allow_web_legacy and state.get("stage") == "absent":
            accepted_dates += (date_stamp(self._day),)
        if (
            not isinstance(entries, list)
            or doc.get("date", self._day.isoformat()) not in accepted_dates
            or doc.get("stage", "advanced") != "advanced"
        ):
            return None, "advanced_unreadable", None
        admitted_count = 0
        for entry in entries:
            if not isinstance(entry, dict):
                return None, "advanced_unreadable", None
            code = entry.get("code")
            if not isinstance(code, str) or _ADVANCED_CODE.fullmatch(code) is None:
                return None, "advanced_unreadable", None
            verdict = entry.get("admitted")
            if allow_web_legacy and state.get("stage") == "absent" and "admitted" not in entry:
                final = entry.get("final")
                verdict = final.get("admitted") if isinstance(final, dict) else None
            if type(verdict) is not bool:
                return None, "advanced_unreadable", None
            admitted_count += verdict
        if "dq" in doc:
            dq = doc["dq"]
            if not isinstance(dq, dict) or dq.get("status") not in ("ok", "degraded"):
                return None, "advanced_unreadable", None
        # 兼容件可省略统计；如有声明，必须与实际条目一致。
        for key, count in (
            ("entries_n", len(entries)),
            ("admitted_n", admitted_count),
        ):
            if key in doc and (type(doc[key]) is not int or doc[key] != count):
                return None, "advanced_unreadable", None
        if state.get("stage") == "advanced":
            intermediate, reason = self._read_intermediate(state)
            if intermediate is None:
                return None, reason, None
            if self.state() != state:
                return None, "upstream_attempt_unavailable", None
        return doc, "", hashlib.sha256(raw).hexdigest()

    def launch_refusal(self) -> dict[str, Any] | None:
        """无持仓时的池资格拒拉结果，沿用高级池唯一读取口径。"""
        advanced, reason = self.read_advanced()
        if advanced is None:
            return {"launched": False, "reason": reason, "upstream_failed": True, "accounts": []}
        if not any(entry.get("admitted") for entry in advanced.get("entries", [])):
            return {
                "launched": False,
                "reason": "advanced_empty_and_no_positions (空池合法, 禁止凑池)",
                "accounts": [],
            }
        return None

    def publish_series(
        self,
        expected: dict[str, Any] | None,
        series: int,
        out: dict[str, Any],
        *,
        as_of: dt.datetime,
        conclusion_valid: bool,
    ) -> dict[str, Any]:
        with exclusive_file_lock(self.lock):
            current, note = self.read_advanced()
            if current != expected or (current is None and note != "advanced_empty"):
                out.update(
                    entries=[],
                    entries_n=0,
                    dq="degraded",
                    note=note or "upstream_attempt_superseded",
                )
                conclusion_valid = False
            stamp = date_stamp(self._day)
            _, result = publish_pool_snapshot(
                self._cfg.series_dir / f"series_{series}_{stamp}.json",
                out,
                source=f"mc_series_{series}",
                as_of=as_of,
                conclusion_valid=conclusion_valid,
            )
            return result


def _load_theme_pool(intel_cfg: IntelConfig) -> tuple[list[dict[str, Any]], bool]:
    """消息面主题池活跃条目 (pool_entries exited_at is null), 6 位代码.

    走 ``IntelStore.load_active_pool()`` 权威源, 不再手写 SQL —— 原实现硬编码列名,
    schema 演进 (``store._SCHEMA`` / ``_migrate`` 加列) 时会静默漂移, 属「同语义
    双实现」(审计 2026-08-22)。

    返回 ``(rows, ok)`` —— ``ok=False`` 表示读取故障而非「今日主题池确实为空」:
    早期实现只 ``logger.debug`` 且两种情况产物同形 (counts.theme_n=0), 在
    ``basicConfig(level=INFO)`` 下连日志都不落, 于是 sqlite 锁库/迁移缺列会
    表现为「池链成功但全天零标的」且无任何告警。
    """
    from my_trader_pkg.intel.store import IntelStore

    st: Any = None
    try:
        st = IntelStore(intel_cfg.db_path)
        rows = [
            {
                "code": e.code,
                "name": e.name,
                "theme_id": e.theme_id,
                "pool_tag": e.pool_tag,
                "relevance": e.relevance,
                "business_pct": e.business_pct,
                "event_grade": e.event_grade,
                "reason_summary": e.reason_summary,
                "source_url": e.source_url,
                "magnitude": e.magnitude,
                "source_count": e.source_count,
                "freshness": e.freshness,
                "needs_review": int(e.needs_review),
            }
            for e in st.load_active_pool()
        ]
        return rows, True
    except (sqlite3.Error, OSError, KeyError, ValueError, TypeError) as e:
        logger.warning("主题池读取失败，保留上次已发布中级与高级池: %r", e)
        return [], False
    finally:
        if st is not None:
            with contextlib.suppress(Exception):
                st.close()
