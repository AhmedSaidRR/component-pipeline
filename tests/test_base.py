"""Tests for the abstract class itself. Offline, no network."""
import pytest

from pipeline.base import BaseSource, BaseStage, StageError


def test_base_stage_cannot_be_instantiated():
    with pytest.raises(TypeError):
        BaseStage()


def test_base_source_cannot_be_instantiated():
    with pytest.raises(TypeError):
        BaseSource()


def test_execute_returns_what_run_returns():
    class Upper(BaseStage):
        name = "upper"

        def run(self, data):
            return data.upper()

    assert Upper().execute("abc") == "ABC"


def test_execute_wraps_errors_in_stage_error():
    class Boom(BaseStage):
        name = "boom"

        def run(self, data):
            raise ValueError("bad input")

    with pytest.raises(StageError, match="boom"):
        Boom().execute(1)


def test_stage_error_is_not_wrapped_twice():
    class Inner(BaseStage):
        name = "inner"

        def run(self, data):
            raise StageError("inner failed")

    with pytest.raises(StageError, match="inner failed"):
        Inner().execute(None)
