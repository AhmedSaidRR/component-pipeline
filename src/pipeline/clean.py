"""Stage: clean the canonical records with Pandas and run three quality checks.

The three checks:

1. duplicate part numbers   - keep one row per part, preferring the row that has a price;
2. missing or invalid price - fill with the median price of the same category;
3. unknown lifecycle        - anything outside the known list becomes "Unknown".

Every check counts what it touched, so the run ends with real numbers instead of
"it works".
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import pandas as pd

from .base import BaseStage
from .schema import CANONICAL_FIELDS, KNOWN_LIFECYCLES

COLUMNS = list(CANONICAL_FIELDS)


class CleanStage(BaseStage):
    name = "clean"

    def __init__(self, report_path: Optional[str] = None) -> None:
        super().__init__()
        self.report_path = Path(report_path) if report_path else None
        self.report = {}

    def run(self, records: list) -> list:
        if not isinstance(records, list):
            raise ValueError("CleanStage expects a list of records")
        frame = pd.DataFrame(records, columns=COLUMNS)
        rows_in = len(frame)
        if frame.empty:
            self.report = {"rows_in": 0, "duplicates_removed": 0, "price_imputed": 0,
                           "lifecycle_unknown": 0, "rows_out": 0, "by_source": {}}
            self._write_report()
            return []

        # Check 1: one row per part number, keeping the row that already has a price.
        frame["has_price"] = frame["price_usd"].notna()
        frame = frame.sort_values(["part_number", "has_price"], ascending=[True, False])
        before = len(frame)
        frame = frame.drop_duplicates(subset="part_number", keep="first")
        duplicates_removed = before - len(frame)

        # Check 2: missing, zero or unreadable price -> median of the same category.
        frame["price_usd"] = pd.to_numeric(frame["price_usd"], errors="coerce")
        invalid = frame["price_usd"].isna() | (frame["price_usd"] <= 0)
        price_imputed = int(invalid.sum())
        if price_imputed:
            by_category = frame.groupby("category")["price_usd"].median()
            overall = frame["price_usd"].median()
            frame.loc[invalid, "price_usd"] = (
                frame.loc[invalid, "category"].map(by_category).fillna(overall)
            )

        # Check 3: lifecycle values the warehouse does not recognise.
        unknown = ~frame["lifecycle"].isin(KNOWN_LIFECYCLES)
        lifecycle_unknown = int(unknown.sum())
        frame.loc[unknown, "lifecycle"] = "Unknown"

        frame["price_usd"] = frame["price_usd"].round(2)
        frame = (frame.drop(columns=["has_price"])
                      .sort_values(["category", "part_number"])
                      .reset_index(drop=True))

        self.report = {
            "rows_in": rows_in,
            "duplicates_removed": int(duplicates_removed),
            "price_imputed": price_imputed,
            "lifecycle_unknown": lifecycle_unknown,
            "rows_out": int(len(frame)),
            "by_source": {str(k): int(v) for k, v in frame["source"].value_counts().items()},
        }
        self._write_report()
        self.log.info("quality report: %s", json.dumps(self.report, ensure_ascii=False))
        return frame.to_dict("records")

    def _write_report(self) -> None:
        if self.report_path is None:
            return
        self.report_path.parent.mkdir(parents=True, exist_ok=True)
        self.report_path.write_text(
            json.dumps(self.report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        self.log.info("wrote quality report to %s", self.report_path)

    def summary(self):
        if not self.report:
            return None
        return ("%d in, %d duplicates removed, %d prices filled, "
                "%d unknown lifecycle, %d out" % (
                    self.report["rows_in"], self.report["duplicates_removed"],
                    self.report["price_imputed"], self.report["lifecycle_unknown"],
                    self.report["rows_out"]))
