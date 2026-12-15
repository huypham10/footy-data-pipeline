from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path

from .errors import PipelineError

DEFAULT_CONFIG = Path("config/pipeline.toml")


@dataclass(frozen=True)
class Config:
    raw: dict
    root: Path  # project root: the folder that contains config/

    def path(self, key: str) -> Path:
        return self.root / self.raw["paths"][key]

    @property
    def sources(self) -> list[dict]:
        return self.raw["sources"]

    def format(self, name: str) -> dict:
        try:
            return self.raw["formats"][name]
        except KeyError:
            raise PipelineError(f"config: unknown source format '{name}'") from None

    @property
    def deductions(self) -> dict:
        return self.raw["deductions"]

    @property
    def teams(self) -> dict:
        return self.raw["teams"]

    @property
    def rules(self) -> dict:
        return self.raw["rules"]


def load_config(path: str | Path | None = None) -> Config:
    path = Path(path or DEFAULT_CONFIG).resolve()
    if not path.exists():
        raise PipelineError(f"config file not found: {path}")
    with path.open("rb") as f:
        raw = tomllib.load(f)
    return Config(raw=raw, root=path.parent.parent)
