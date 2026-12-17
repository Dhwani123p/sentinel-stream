"""Loads config/features.yaml, the single source of truth for feature definitions."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = Path(os.environ.get("SENTINEL_CONFIG_DIR", REPO_ROOT / "config"))


@dataclass(frozen=True)
class FeatureSpec:
    name: str
    key: str  # card | merchant | none
    kind: str  # state | request | stateless
    group: str  # streaming | stateless


@dataclass(frozen=True)
class FeatureConfig:
    version: int
    windows_ms: dict[str, int]
    home_first_n: int
    home_grid_deg: float
    night_hours: frozenset[int]
    min_elapsed_secs_for_speed: float
    categories: tuple[str, ...]
    features: tuple[FeatureSpec, ...]

    @property
    def names(self) -> list[str]:
        return [f.name for f in self.features]

    def names_in_group(self, group: str) -> list[str]:
        return [f.name for f in self.features if f.group == group]

    def category_idx(self, category: str) -> int:
        try:
            return self.categories.index(category)
        except ValueError:
            return -1


@lru_cache(maxsize=4)
def load_feature_config(path: str | None = None) -> FeatureConfig:
    p = Path(path) if path else CONFIG_DIR / "features.yaml"
    raw = yaml.safe_load(p.read_text())
    return FeatureConfig(
        version=int(raw["version"]),
        windows_ms={k: int(v) for k, v in raw["windows_ms"].items()},
        home_first_n=int(raw["home"]["first_n"]),
        home_grid_deg=float(raw["home"]["grid_deg"]),
        night_hours=frozenset(int(h) for h in raw["night_hours"]),
        min_elapsed_secs_for_speed=float(raw["min_elapsed_secs_for_speed"]),
        categories=tuple(raw["categories"]),
        features=tuple(FeatureSpec(**f) for f in raw["features"]),
    )
