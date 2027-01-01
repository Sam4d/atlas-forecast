"""Validated process settings. A worker owns one source month."""

import json
import os
import re
from dataclasses import dataclass, fields
from datetime import datetime
from pathlib import Path

DEFAULT = json.loads(Path("data/manifest.json").read_text())


class ConfigurationError(ValueError):
    pass


@dataclass(frozen=True)
class Settings:
    version: int = 1
    month: str = DEFAULT["partition"]
    root: str = "artifacts"
    workers: int = 2
    memory_mb: int = 1500
    batch_size: int = 16384
    replay_size: int = 100000
    lateness_s: int = 1800
    retries: int = 3
    timeout_s: int = 90
    broker: str = "localhost:19092"
    dsn_env: str = "ATLAS_DSN"

    def __post_init__(self):
        if (
            not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", self.month)
            or not 1900 <= int(self.month[:4]) <= 2200
        ):
            raise ConfigurationError("Expected YYYY-MM between 1900 and 2200")
        if (
            self.version != 1
            or not re.fullmatch(r"[a-zA-Z0-9_./-]+", self.root)
            or ".." in Path(self.root).parts
        ):
            raise ConfigurationError("Unsupported version or artifact path")
        for key, limit in {
            "workers": 64,
            "memory_mb": 65536,
            "batch_size": 1000000,
            "replay_size": 1000000,
            "lateness_s": 86400,
            "retries": 10,
            "timeout_s": 600,
        }.items():
            if not 1 <= getattr(self, key) <= limit:
                raise ConfigurationError(f"{key} must be in 1..{limit}")

    @property
    def source(self):
        return {
            **DEFAULT,
            "partition": self.month,
            "url": DEFAULT["url"].replace(DEFAULT["partition"], self.month),
        }

    def bounds(self, tz):
        start = datetime.fromisoformat(self.month + "-01").replace(tzinfo=tz)
        return start, start.replace(
            year=start.year + start.month // 12, month=start.month % 12 + 1
        )


def load(env=os.environ) -> Settings:
    values = {}
    if env.get("ATLAS_CONFIG"):
        import yaml

        values = yaml.safe_load(Path(env["ATLAS_CONFIG"]).read_text())
        if not isinstance(values, dict):
            raise ConfigurationError("Expected a YAML mapping")
    for field in fields(Settings):
        key = field.name
        value = env.get("ATLAS_" + key.upper(), values.get(key, field.default))
        if field.type is int and isinstance(value, str) and value.isdecimal():
            value = int(value)
        if type(value) is not field.type or value == "":
            raise ConfigurationError(f"Invalid {key}")
        values[key] = value
    try:
        return Settings(**values)
    except TypeError as exc:
        raise ConfigurationError(str(exc)) from exc


settings = load()
