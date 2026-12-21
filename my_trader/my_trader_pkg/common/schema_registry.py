"""跨进程 schema 注册、版本校验与显式迁移。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class SchemaSpec:
    name: str
    version: int
    required_fields: frozenset[str]


class SchemaRegistry:
    def __init__(self) -> None:
        self._schemas: dict[str, dict[int, SchemaSpec]] = {}
        self._migrations: dict[
            tuple[str, int, int], Callable[[dict[str, Any]], dict[str, Any]]
        ] = {}

    def register(self, spec: SchemaSpec) -> None:
        if not spec.name or spec.version < 1:
            raise ValueError("invalid schema spec")
        versions = self._schemas.setdefault(spec.name, {})
        if spec.version in versions and versions[spec.version] != spec:
            raise ValueError(f"schema already registered: {spec.name} v{spec.version}")
        versions[spec.version] = spec

    def register_migration(
        self,
        name: str,
        from_version: int,
        to_version: int,
        fn: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> None:
        if to_version <= from_version or not callable(fn):
            raise ValueError("invalid schema migration")
        self._migrations[(name, from_version, to_version)] = fn

    def validate(self, name: str, payload: dict[str, Any], *, version: int | None = None) -> None:
        if not isinstance(payload, dict):
            raise ValueError("schema payload must be an object")
        actual = int(payload.get("schema_version", version or 0))
        spec = self._schemas.get(name, {}).get(actual)
        if spec is None:
            raise ValueError(f"unsupported schema: {name} v{actual}")
        missing = spec.required_fields - payload.keys()
        if missing:
            raise ValueError(f"missing required fields for {name} v{actual}: {sorted(missing)}")

    def migrate(self, name: str, payload: dict[str, Any], *, target_version: int) -> dict[str, Any]:
        current = int(payload.get("schema_version", 0))
        if current == target_version:
            self.validate(name, payload)
            return dict(payload)
        if current > target_version:
            raise ValueError("downgrade is not supported")
        result = dict(payload)
        while current < target_version:
            step = next((k for k in self._migrations if k[0] == name and k[1] == current), None)
            if step is None:
                raise ValueError(f"missing migration: {name} v{current}->v{target_version}")
            result = dict(self._migrations[step](result))
            current = step[2]
            result["schema_version"] = current
        self.validate(name, result)
        return result


__all__ = ["SchemaRegistry", "SchemaSpec"]
