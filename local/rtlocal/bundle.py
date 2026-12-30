"""Read the pipelines of databricks.yml so the emulator runs what the bundle would deploy."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from . import lakeflow_sql

_VAR = re.compile(r"\$\{var\.([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True)
class PipelineSpec:
    key: str
    name: str
    schema: str
    configuration: dict[str, str]
    sql_files: tuple[Path, ...]

    def parse(self) -> lakeflow_sql.Pipeline:
        pipeline = lakeflow_sql.Pipeline()
        for path in self.sql_files:
            text = lakeflow_sql.substitute(path.read_text(encoding="utf-8"), self.configuration)
            lakeflow_sql.parse(text, pipeline)
        return pipeline


def resolve_variables(bundle: dict, overrides: dict[str, str] | None = None) -> dict[str, str]:
    """Bundle variable values: BUNDLE_VAR_<name> wins, then overrides, then the declared default."""
    values: dict[str, str] = {}
    for name, spec in (bundle.get("variables") or {}).items():
        env = os.environ.get(f"BUNDLE_VAR_{name}")
        if env is not None:
            values[name] = env
        elif overrides and name in overrides:
            values[name] = overrides[name]
        elif isinstance(spec, dict) and "default" in spec:
            values[name] = str(spec["default"])
    return values


def _interpolate(value: str, variables: dict[str, str]) -> str:
    def repl(match: re.Match) -> str:
        name = match.group(1)
        if name not in variables:
            raise KeyError(f"Bundle variable {name!r} has no value. Set BUNDLE_VAR_{name}.")
        return variables[name]

    return _VAR.sub(repl, value)


def load(bundle_path: Path, overrides: dict[str, str] | None = None) -> dict[str, PipelineSpec]:
    bundle = yaml.safe_load(bundle_path.read_text(encoding="utf-8"))
    variables = resolve_variables(bundle, overrides)
    root = bundle_path.parent
    specs: dict[str, PipelineSpec] = {}
    for key, resource in ((bundle.get("resources") or {}).get("pipelines") or {}).items():
        files: list[Path] = []
        for library in resource.get("libraries") or []:
            pattern = ((library.get("glob") or {}).get("include") or "").removeprefix("./")
            if not pattern:
                raise ValueError(f"Pipeline {key}: only glob libraries are supported")
            # A trailing ** means every file below that folder, as in the bundle documentation.
            matches = (root / pattern[:-3]).rglob("*") if pattern.endswith("/**") else root.glob(pattern)
            files += sorted(p for p in matches if p.is_file() and p.suffix == ".sql")
        if not files:
            raise ValueError(f"Pipeline {key} has no SQL source files")
        specs[key] = PipelineSpec(
            key=key,
            name=_interpolate(resource["name"], variables),
            schema=_interpolate(resource["schema"], variables),
            configuration={
                k: _interpolate(str(v), variables) for k, v in (resource.get("configuration") or {}).items()
            },
            sql_files=tuple(files),
        )
    return specs
