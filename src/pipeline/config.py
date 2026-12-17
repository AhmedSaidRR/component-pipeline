"""Settings and the pipeline definition.

Two things live here:

1. settings, read from the environment or from a .env file next to the project;
2. the pipeline, read from config/pipeline.json. That file lists the sources and
   the stages in order, so adding or removing a step is an edit to the JSON,
   not to the code.
"""
from __future__ import annotations

import importlib
import json
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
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
    scrape_url: str
    api_timeout: float
    api_retries: int
    raw_dir: Path
    processed_dir: Path
    oracle_user: str
    oracle_password: str
    oracle_dsn: str
    oracle_admin_user: str
    oracle_admin_password: str
    kafka_bootstrap: str
    kafka_topic_prefix: str
    kafka_group_id: str
    pipeline_run_id: str


def _absolute(path_text: str) -> Path:
    path = Path(path_text)
    return path if path.is_absolute() else (ROOT / path).resolve()


def load_settings() -> Settings:
    """Read settings and publish them as environment variables for ${...} in the config."""
    load_dotenv()
    api_url = os.getenv("API_URL", "http://127.0.0.1:8000/components")
    scrape_url = os.getenv("SCRAPE_URL", "http://127.0.0.1:8000/components.html")
    timeout = os.getenv("API_TIMEOUT_SECONDS", "10")
    retries = os.getenv("API_RETRIES", "3")
    raw_dir = _absolute(os.getenv("RAW_DIR", "data/raw"))
    processed_dir = _absolute(os.getenv("PROCESSED_DIR", "data/processed"))
    # These defaults match docker/oracle/docker-compose.yml, so a fresh clone runs
    # against the local container without editing anything. A .env value wins.
    oracle_user = os.getenv("ORACLE_USER", "pipeline")
    oracle_password = os.getenv("ORACLE_PASSWORD", "Supplier#2026")
    oracle_dsn = os.getenv("ORACLE_DSN", "127.0.0.1:1521/FREEPDB1")
    oracle_admin_user = os.getenv("ORACLE_ADMIN_USER", "system")
    oracle_admin_password = os.getenv("ORACLE_ADMIN_PASSWORD", "Oracle123456")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
    kafka_topic_prefix = os.getenv("KAFKA_TOPIC_PREFIX", "components-raw")
    kafka_group_id = os.getenv("KAFKA_GROUP_ID", "component-pipeline")
    # One id per process, so every stage in this run shares one topic name and a
    # second run never reads the first run's messages.
    pipeline_run_id = os.getenv("PIPELINE_RUN_ID") or datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ")
    os.environ.setdefault("API_URL", api_url)
    os.environ.setdefault("SCRAPE_URL", scrape_url)
    os.environ.setdefault("API_TIMEOUT_SECONDS", timeout)
    os.environ.setdefault("API_RETRIES", retries)
    os.environ.setdefault("ORACLE_USER", oracle_user)
    os.environ.setdefault("ORACLE_PASSWORD", oracle_password)
    os.environ.setdefault("ORACLE_DSN", oracle_dsn)
    os.environ.setdefault("ORACLE_ADMIN_USER", oracle_admin_user)
    os.environ.setdefault("ORACLE_ADMIN_PASSWORD", oracle_admin_password)
    os.environ.setdefault("KAFKA_BOOTSTRAP", kafka_bootstrap)
    os.environ.setdefault("KAFKA_TOPIC_PREFIX", kafka_topic_prefix)
    os.environ.setdefault("KAFKA_GROUP_ID", kafka_group_id)
    os.environ["PIPELINE_RUN_ID"] = pipeline_run_id
    # always absolute, so the config works from any working directory
    os.environ["RAW_DIR"] = str(raw_dir)
    os.environ["PROCESSED_DIR"] = str(processed_dir)
    return Settings(api_url, scrape_url, float(timeout), int(retries), raw_dir,
                    processed_dir, oracle_user, oracle_password, oracle_dsn,
                    oracle_admin_user, oracle_admin_password, kafka_bootstrap,
                    kafka_topic_prefix, kafka_group_id, pipeline_run_id)


def _substitute(value: Any, env: dict) -> Any:
    """Replace every ${NAME} in the config with the matching environment value."""
    if isinstance(value, str):
        def replace(match: "re.Match[str]") -> str:
            key = match.group(1)
            if key not in env:
                raise ConfigError("the pipeline config uses ${%s} but that variable is not set" % key)
            return str(env[key])
        return PLACEHOLDER.sub(replace, value)
    if isinstance(value, dict):
        return {key: _substitute(item, env) for key, item in value.items()}
    if isinstance(value, list):
        return [_substitute(item, env) for item in value]
    return value


def load_pipeline_config(path: Optional[Path] = None, env: Optional[dict] = None) -> dict:
    """Read the pipeline file and return {"pipeline", "sources": [...], "stages": [...]}."""
    path = Path(path) if path is not None else CONFIG_PATH
    if not path.is_file():
        raise ConfigError("missing config file: %s" % path)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError("%s is not valid JSON: %s" % (path, exc)) from exc
    if not isinstance(raw, dict):
        raise ConfigError("%s must contain a JSON object" % path)
    sources = raw.get("sources") or []
    stages = raw.get("stages") or []
    if not isinstance(sources, list) or not isinstance(stages, list):
        raise ConfigError("%s: 'sources' and 'stages' must be lists" % path)
    if not sources and not stages:
        raise ConfigError("%s must contain at least one source or stage" % path)
    resolved = dict(os.environ if env is None else env)
    return {
        "pipeline": raw.get("pipeline", path.stem),
        "sources": _substitute(sources, resolved),
        "stages": _substitute(stages, resolved),
    }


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
            raise ConfigError("every source and stage needs a 'class' field, got %r" % (spec,))
        cls = import_class(spec["class"])
        if not (isinstance(cls, type) and issubclass(cls, BaseStage)):
            raise ConfigError("%s is not a BaseStage subclass" % spec["class"])
        params = spec.get("params") or {}
        try:
            stages.append(cls(**params))
        except TypeError as exc:
            raise ConfigError("bad params for %s: %s" % (spec["class"], exc)) from exc
    return stages
