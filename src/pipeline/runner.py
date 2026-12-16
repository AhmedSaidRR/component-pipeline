"""Run the stages listed in config/pipeline.json, one after another."""
from __future__ import annotations

import logging
import sys

from .base import BaseStage, StageError
from .config import ConfigError, build_stages, load_pipeline_config, load_settings


def run_stages(stages: list, data=None):
    """Pass each stage's output as the next stage's input."""
    for stage in stages:
        data = stage.execute(data)
    return data


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    )
    try:
        settings = load_settings()
        specs = load_pipeline_config()
        stages = build_stages(specs)
        print("pipeline: " + " -> ".join(stage.name for stage in stages), flush=True)
        print("source  : " + settings.api_url, flush=True)
        result = run_stages(stages)
    except (ConfigError, StageError) as exc:
        print("FAILED: %s" % exc, flush=True)
        return 1
    print("saved to: %s" % result, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
