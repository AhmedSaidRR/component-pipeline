"""Run the sources and stages listed in the pipeline config, in order."""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Optional

from .base import StageError
from .config import ConfigError, build_stages, load_pipeline_config, load_settings


def run_sources(sources: list) -> list:
    """Run every source and join their records into one list (fan-in)."""
    collected = []
    for source in sources:
        collected.extend(source.execute(None))
    return collected


def run_stages(stages: list, data=None):
    """Pass each stage's output as the next stage's input."""
    for stage in stages:
        data = stage.execute(data)
    return data


def run_pipeline(sources: list, stages: list, data=None):
    """Sources first, then the chain of stages over everything they produced."""
    if sources:
        data = run_sources(sources)
    return run_stages(stages, data)


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Run the component pipeline.")
    parser.add_argument("--config", default=None,
                        help="path to a pipeline json (default: config/pipeline.json)")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    )
    try:
        settings = load_settings()
        config_path = Path(args.config) if args.config else None
        config = load_pipeline_config(config_path)
        sources = build_stages(config["sources"])
        stages = build_stages(config["stages"])
        print("pipeline: %s" % config["pipeline"], flush=True)
        if sources:
            print("sources : %s" % ", ".join(source.name for source in sources), flush=True)
        print("stages  : %s" % " -> ".join(stage.name for stage in stages), flush=True)
        result = run_pipeline(sources, stages)
    except (ConfigError, StageError) as exc:
        print("FAILED: %s" % exc, flush=True)
        return 1

    print("", flush=True)
    print("report:", flush=True)
    for stage in sources + stages:
        note = stage.summary()
        if note:
            print("  %-14s %s" % (stage.name + ":", note), flush=True)
    print("  output:        %s" % result, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
