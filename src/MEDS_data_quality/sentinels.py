"""Sentinel values: numbers that stand for "no value", such as Epic's `9999999` for a non-numeric result.

An ETL that keeps such a number in `numeric_value` makes it a measurement: a threshold ("creatinine above ...") then
counts it as abnormal, and it shifts every mean. Which numbers are sentinels depends on the dataset and sometimes on
the code (a `0` is a missing vital sign in one dataset and a real fluid volume in another), so nothing is a sentinel
unless listed, and `sentinel_code_regex` limits the values to some codes.

`blank_sentinels` applies the rule to one frame of events; the `dq_sentinel_values` stage applies it to every shard.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import polars as pl

from .event_times import GROUP_COLUMN, NO_GROUP

#: What happens to sentinel values: only counted, or replaced by null. The event stays, with its `text_value`.
SENTINEL_ACTIONS = ("report", "blank")


@dataclass(frozen=True)
class Sentinels:
    """The `values` that mean "no value", for the codes `code_regex` is found in (None: every code)."""

    values: tuple[float, ...]
    code_regex: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "sentinel_values": list(self.values),
            "sentinel_code_regex": self.code_regex,
        }


def resolve_sentinels(options: Mapping[str, Any]) -> Sentinels:
    """The rule of the stage options `sentinel_values` (a number or a list) and `sentinel_code_regex`.

    Examples:
        >>> resolve_sentinels({"sentinel_values": 9999999})
        Sentinels(values=(9999999.0,), code_regex=None)
        >>> resolve_sentinels({})
        Traceback (most recent call last):
            ...
        ValueError: sentinel_values is not set: list the numbers that mean "no value" in this dataset, e.g. [9999999].
        >>> resolve_sentinels({"sentinel_values": [0], "sentinel_code_regex": "("})
        Traceback (most recent call last):
            ...
        ValueError: sentinel_code_regex: '(' is not a regular expression (missing ), unterminated subpattern at position 0).
    """
    values = options.get("sentinel_values")
    values = [values] if isinstance(values, int | float | str) else list(values or [])
    if not values:
        raise ValueError(
            'sentinel_values is not set: list the numbers that mean "no value" in this dataset, e.g. [9999999].'
        )
    numbers = tuple(float(v) for v in values)
    if not all(math.isfinite(v) for v in numbers):
        raise ValueError(f"sentinel_values: {values} must be finite numbers.")
    regex = options.get("sentinel_code_regex")
    if regex is not None:
        try:
            re.compile(regex)
        except re.error as e:
            raise ValueError(
                f"sentinel_code_regex: {regex!r} is not a regular expression ({e})."
            ) from None
    return Sentinels(numbers, regex)


def blank_sentinels(
    df: pl.DataFrame | pl.LazyFrame,
    sentinels: Sentinels,
    *,
    group_by: str | None = "source_block",
    action: str = "report",
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Count the sentinel values of the MEDS events `df` and, with `action` `blank`, make their `numeric_value` null.
    Returns the events, all of them and in their order, and the counts. Values are compared as MEDS stores them, in
    32 bits.

    Examples:
        >>> df = pl.DataFrame({
        ...     "subject_id": [1, 1, 1], "code": ["LAB//CREA", "LAB//CREA", "VITAL//HR"],
        ...     "numeric_value": pl.Series([9999999, 1.5, 0], dtype=pl.Float32),
        ... })
        >>> out, counts = blank_sentinels(df, Sentinels((9999999.0,)), group_by="code", action="blank")
        >>> out["numeric_value"].to_list()
        [None, 1.5, 0.0]
        >>> counts
        {'events': 3, 'numeric_values': 3, 'values_flagged': 1, 'by_group': {'LAB': 1}, 'values_blanked': 1}
        >>> blank_sentinels(df, Sentinels((0.0,), "^LAB//"), group_by=None)[1]
        {'events': 3, 'numeric_values': 3, 'values_flagged': 0, 'values_blanked': 0}
    """
    if action not in SENTINEL_ACTIONS:
        raise ValueError(
            f"sentinel_action must be one of {SENTINEL_ACTIONS}, got {action!r}."
        )
    df = df.lazy().collect()
    if "numeric_value" not in df.columns:
        df = df.with_columns(numeric_value=pl.lit(None, pl.Float32))
    values = pl.Series(sentinels.values, dtype=pl.Float32).to_list()
    is_sentinel = (
        pl.col("numeric_value").cast(pl.Float32).is_in(values).fill_null(False)
    )
    if sentinels.code_regex is not None:
        is_sentinel = is_sentinel & pl.col("code").str.contains(sentinels.code_regex)
    flags = df.filter(is_sentinel)
    counts: dict[str, Any] = {
        "events": df.height,
        "numeric_values": df["numeric_value"].count(),
        "values_flagged": flags.height,
    }
    if group_by is not None and group_by in df.columns:
        group = pl.col(group_by).cast(pl.String).str.extract(r"^([^/]*)", 1)
        by_group = flags.group_by(group.fill_null(NO_GROUP).alias(GROUP_COLUMN)).len()
        counts["by_group"] = dict(by_group.sort(GROUP_COLUMN).iter_rows())
    counts["values_blanked"] = flags.height if action == "blank" else 0
    if action == "blank":
        df = df.with_columns(
            numeric_value=pl.when(~is_sentinel).then(pl.col("numeric_value"))
        )
    return df, counts
