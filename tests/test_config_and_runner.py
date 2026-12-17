"""Tests for the pipeline config, the stage builder and the runner."""
import json
import os

import pytest

from pipeline.base import BaseStage
from pipeline.config import (
    ConfigError,
    build_stages,
    load_dotenv,
    load_pipeline_config,
)
from pipeline.runner import run_pipeline, run_stages


def write_config(tmp_path, payload):
    path = tmp_path / "pipeline.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_env_placeholders_are_replaced(tmp_path):
    path = write_config(
        tmp_path,
        {"stages": [{"class": "pipeline.storage:JsonlWriter",
                     "params": {"directory": "${RAW_DIR}", "prefix": "x"}}]},
    )
    config = load_pipeline_config(path, env={"RAW_DIR": "/tmp/out"})
    assert config["stages"][0]["params"]["directory"] == "/tmp/out"
    assert config["sources"] == []


def test_missing_env_variable_is_reported(tmp_path):
    path = write_config(
        tmp_path,
        {"stages": [{"class": "pipeline.storage:JsonlWriter", "params": {"directory": "${NOPE}"}}]},
    )
    with pytest.raises(ConfigError, match="NOPE"):
        load_pipeline_config(path, env={})


def test_empty_config_is_rejected(tmp_path):
    path = write_config(tmp_path, {"stages": [], "sources": []})
    with pytest.raises(ConfigError):
        load_pipeline_config(path, env={})


ENV = {
    "API_URL": "http://test/components",
    "SCRAPE_URL": "http://test/components.html",
    "API_TIMEOUT_SECONDS": "5",
    "API_RETRIES": "2",
    "RAW_DIR": "data/raw",
    "PROCESSED_DIR": "data/processed",
}


def test_the_stage2_config_builds_two_sources_and_four_stages():
    from pipeline.config import ROOT
    config = load_pipeline_config(ROOT / "config" / "pipeline_stage2.json", env=ENV)
    sources = build_stages(config["sources"])
    stages = build_stages(config["stages"])
    assert [source.name for source in sources] == ["api_source", "scrape_source"]
    assert [stage.name for stage in stages] == ["jsonl_writer", "normalize", "clean", "jsonl_writer"]
    assert all(isinstance(stage, BaseStage) for stage in sources + stages)
    assert sources[0].url == "http://test/components"
    assert sources[1].url == "http://test/components.html"


def test_the_stage1_config_still_builds():
    from pipeline.config import ROOT
    config = load_pipeline_config(ROOT / "config" / "pipeline_stage1.json", env=ENV)
    assert [source.name for source in build_stages(config["sources"])] == ["api_source"]
    assert [stage.name for stage in build_stages(config["stages"])] == ["jsonl_writer"]


def test_unknown_class_is_reported():
    with pytest.raises(ConfigError):
        build_stages([{"class": "pipeline.nowhere:Nope"}])


def test_a_class_that_is_not_a_stage_is_rejected():
    with pytest.raises(ConfigError, match="BaseStage"):
        build_stages([{"class": "pipeline.config:Settings"}])


def test_runner_passes_output_to_the_next_stage():
    class Double(BaseStage):
        name = "double"

        def run(self, data):
            return data * 2

    class PlusOne(BaseStage):
        name = "plus_one"

        def run(self, data):
            return data + 1

    assert run_stages([Double(), PlusOne()], 5) == 11


def test_runner_joins_every_source_then_runs_the_stages():
    class SourceA(BaseStage):
        name = "source_a"

        def run(self, data):
            return ["a1", "a2"]

    class SourceB(BaseStage):
        name = "source_b"

        def run(self, data):
            return ["b1"]

    class Collect(BaseStage):
        name = "collect"

        def run(self, data):
            return sorted(data)

    assert run_pipeline([SourceA(), SourceB()], [Collect()]) == ["a1", "a2", "b1"]


def test_dotenv_never_overrides_a_real_variable(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text("API_URL=http://from-file\n# a comment\nEMPTY=\n", encoding="utf-8")
    monkeypatch.setenv("API_URL", "http://from-env")
    monkeypatch.delenv("EMPTY", raising=False)
    values = load_dotenv(env_file)
    assert values["API_URL"] == "http://from-file"
    assert os.environ["API_URL"] == "http://from-env"
    assert os.environ["EMPTY"] == ""


ORACLE_ENV = dict(ENV, ORACLE_USER="pipeline", ORACLE_PASSWORD="Supplier#2026",
                  ORACLE_DSN="127.0.0.1:1521/FREEPDB1")


def test_the_stage4_config_adds_the_oracle_source():
    from pipeline.config import ROOT
    config = load_pipeline_config(ROOT / "config" / "pipeline.json", env=ORACLE_ENV)
    sources = build_stages(config["sources"])
    assert [source.name for source in sources] == ["api_source", "scrape_source", "oracle_source"]
    assert sources[2].dsn == "127.0.0.1:1521/FREEPDB1"
    assert "SUPPLIER_PARTS" in sources[2].query
    assert [stage.name for stage in build_stages(config["stages"])] == [
        "jsonl_writer", "spark_clean", "jsonl_writer"]


def test_the_stage3_config_still_runs_the_two_http_sources():
    from pipeline.config import ROOT
    config = load_pipeline_config(ROOT / "config" / "pipeline_stage3.json", env=ORACLE_ENV)
    assert [source.name for source in build_stages(config["sources"])] == [
        "api_source", "scrape_source"]
    assert [stage.name for stage in build_stages(config["stages"])] == [
        "jsonl_writer", "spark_clean", "jsonl_writer"]


def test_the_stage4_pandas_config_uses_the_same_sources_as_the_spark_one():
    from pipeline.config import ROOT
    spark = load_pipeline_config(ROOT / "config" / "pipeline.json", env=ORACLE_ENV)
    pandas = load_pipeline_config(ROOT / "config" / "pipeline_stage4_pandas.json", env=ORACLE_ENV)
    assert ([spec["class"] for spec in spark["sources"]]
            == [spec["class"] for spec in pandas["sources"]])
    assert [stage.name for stage in build_stages(pandas["stages"])] == [
        "jsonl_writer", "normalize", "clean", "jsonl_writer"]
