"""Settings and the stage list.

Two things live here:

1. settings, read from the environment or from a .env file next to the project;
2. the pipeline definition, read from config/pipeline.json. That file lists the
   stages in order, so adding a stage later is an edit to the JSON, not to the code.
"""
from __future__ import annotations

import importlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from .base import BaseStage

#: Project root (the folder that holds src/, config/ and .env).
ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "pipeline.json"
ENV_FILE = ROOT / ".env"
PLACEHOLDER = re.compile(r"\$\{([A-Z0-9_]+)\}")


class ConfigError(Exception):
    """The pipeline config is missing, broken, or names a class we cannot use."""


def load_dotenv(path: Optional[Path] = None) -> dict:
    """Read KEY=VALUE lines from .env. A real environment variable always wins."""
    path = Path(path) if path is not None else ENV_FILE
    if not path.is_file():
        return {}
    values = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        values[key] = value
        os.environ.setdefault(key, value)
    return values


@dataclass(frozen=True)
class Settings:
    api_url: str
    api_timeout: float
    api_retries: int
    raw_dir: Path


def load_settings() -> Settings:
    """Read settings and publish them as environment variables for ${...} in the config."""
    load_dotenv()
    api_url = os.getenv("API_URL", "http://127.0.0.1:8000/components")
    timeout = os.getenv("API_TIMEOUT_SECONDS", "10")
    retries = os.getenv("API_RETRIES", "3")
    raw_dir = Path(os.getenv("RAW_DIR", "data/raw"))
    if not raw_dir.is_absolute():
        raw_dir = (ROOT / raw_dir).resolve()
    os.environ.setdefault("API_URL", api_url)
    os.environ.setdefault("API_TIMEOUT_SECONDS", timeout)
    os.environ.setdefault("API_RETRIES", retries)
    os.environ["RAW_DIR"] = str(raw_dir)  # always absolute, so it works from any folder
    return Settings(api_url, float(timeout), int(retries), raw_dir)


def _substitute(value: Any, env: dict) -> Any:
    """Replace every ${NAME} in the config with the matching environment value."""
    if isinstance(value, str):
        def replace(match: "re.Match[str]") -> str:
            key = match.group(1)
            if key not in env:
                raise ConfigError("config/pipeline.json uses ${%s} but that variable is not set" % key)
            return str(env[key])
        return PLACEHOLDER.sub(replace, value)
    if isinstance(value, dict):
        return {key: _substitute(item, env) for key, item in value.items()}
    if isinstance(value, list):
        return [_substitute(item, env) for item in value]
    return value


def load_pipeline_config(path: Optional[Path] = None, env: Optional[dict] = None) -> list:
    """Read config/pipeline.json and return the list of stage specs."""
    path = Path(path) if path is not None else CONFIG_PATH
    if not path.is_file():
        raise ConfigError("missing config file: %s" % path)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError("%s is not valid JSON: %s" % (path, exc)) from exc
    specs = raw.get("stages") if isinstance(raw, dict) else None
    if not isinstance(specs, list) or not specs:
        raise ConfigError("%s must contain a non-empty 'stages' list" % path)
    return _substitute(specs, dict(os.environ if env is None else env))


def import_class(dotted: str) -> type:
    """Turn 'pipeline.storage:JsonlWriter' into the real class object."""
    if ":" not in dotted:
        raise ConfigError("a stage class must look like 'pipeline.module:ClassName', got %r" % dotted)
    module_name, _, class_name = dotted.partition(":")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ConfigError("cannot import %s (%s)" % (module_name, exc)) from exc
    try:
        return getattr(module, class_name)
    except AttributeError as exc:
        raise ConfigError("%s has no class named %s" % (module_name, class_name)) from exc


def build_stages(specs: list) -> list:
    """Create one stage object per spec, in the order the config lists them."""
    stages = []
    for spec in specs:
        if not isinstance(spec, dict) or "class" not in spec:
            raise ConfigError("every stage needs a 'class' field, got %r" % (spec,))
        cls = import_class(spec["class"])
        if not (isinstance(cls, type) and issubclass(cls, BaseStage)):
            raise ConfigError("%s is not a BaseStage subclass" % spec["class"])
        params = spec.get("params") or {}
        try:
            stages.append(cls(**params))
        except TypeError as exc:
            raise ConfigError("bad params for %s: %s" % (spec["class"], exc)) from exc
    return stages
