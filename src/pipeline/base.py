"""The blueprint every pipeline stage follows.

Every stage in this project is a class that inherits from BaseStage.
A subclass writes only run(). The base class wraps it in execute(), which adds
logging, timing and error handling, so all stages behave the same way.
"""
from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from typing import Any, Generic, Optional, TypeVar

In = TypeVar("In")
Out = TypeVar("Out")


class StageError(Exception):
    """Raised when a stage fails. The message always carries the stage name."""


class BaseStage(ABC, Generic[In, Out]):
    """Abstract stage: takes `In`, returns `Out`."""

    #: Short name used in the logs. Subclasses should set their own.
    name: str = "stage"

    def __init__(self) -> None:
        self.log = logging.getLogger("pipeline." + self.name)

    @abstractmethod
    def run(self, data: In) -> Out:
        """The real work of the stage. Every subclass must write this."""

    def execute(self, data: In) -> Out:
        """Run the stage with timing, logging and error wrapping."""
        self.log.info("start")
        started = time.perf_counter()
        try:
            result = self.run(data)
        except StageError:
            raise
        except Exception as exc:
            self.log.error("failed: %s", exc)
            raise StageError("stage '%s' failed: %s" % (self.name, exc)) from exc
        self.log.info("done in %.2fs", time.perf_counter() - started)
        return result

    def summary(self) -> Optional[str]:
        """One line for the end-of-run report. Stages may override it."""
        return None


class BaseSource(BaseStage[None, list]):
    """A source is a stage with no input that returns a list of records."""

    @abstractmethod
    def run(self, data: None = None) -> list:
        """Fetch records from somewhere and return them as a list of dicts."""
