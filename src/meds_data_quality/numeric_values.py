"""Placeholder numeric values: a number such as 9999999 that stands for "no result" among a code's real values.

Source systems write a fixed number where a result is missing, refused or out of range, and an ETL that copies it
makes it the highest value the code ever had. A value is a candidate when its absolute value is all nines with at
least `min_nines` digits (9999, 99999, ...) or when it is one of `placeholder_values`. A candidate of a code is
flagged when every other value of that code is far below it: the largest absolute value among the code's values
that are not candidates is below `max_other_ratio` (a tenth) of the candidate's, or the code has no other value.
So 9999999 is flagged for a lab whose results stay below a thousand, and 9999 is not flagged for a code whose
values reach 1,000: there it may be a true reading.

The largest other value of a code may be in another shard than the candidate, so the check has two passes:
`count_values` over each frame of events, such as a MEDS data shard, then `merge_counts` and `flag_placeholders`
over all of them. `placeholder_report` gives the counts as they are recorded, without the small cells. Nothing is
dropped or changed. A subject's events must all be in one frame, as in a MEDS data shard, for the subjects of
several frames to add up.

In a `Float32` column, which MEDS uses for `numeric_value`, all-nines numbers of eight or more digits are not
stored as such (99999999 is stored as 100000000). Candidates are compared, and reported, as the column stores them.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

import polars as pl

#: The fewest digits of an all-nines value that make it a candidate.
MIN_NINES = 4
#: The most digits of an all-nines candidate: the longest a 64-bit float holds exactly.
MAX_NINES = 15
#: A candidate is flagged when the largest other value of its code is below this share of it.
MAX_OTHER_RATIO = 0.1
#: The columns of the per-frame counts: `value` is null in the row of a code's other (not candidate) values.
COUNTS_SCHEMA = {
    "code": pl.String,
    "value": pl.Float64,
    "events": pl.Int64,
    "subjects": pl.Int64,
    "max_abs": pl.Float64,
}


def candidate_values(
    dtype: pl.DataType, values: Sequence[float] = (), min_nines: int = MIN_NINES
) -> pl.Series:
    """The candidate values as a column of `dtype` stores them: plus and minus the all-nines numbers of
    `min_nines` to `MAX_NINES` digits, and `values`.

    Examples:
        >>> candidate_values(pl.Float64, [-1], min_nines=14).to_list()
        [-999999999999999.0, -99999999999999.0, -1.0, 99999999999999.0, 999999999999999.0]
        >>> [v for v in candidate_values(pl.Float32, min_nines=7).to_list() if 0 < v < 1e10]
        [9999999.0, 100000000.0, 1000000000.0]
        >>> candidate_values(pl.Float64, min_nines=0)
        Traceback (most recent call last):
            ...
        ValueError: min_nines must be at least 1, got 0.
    """
    if min_nines < 1:
        raise ValueError(f"min_nines must be at least 1, got {min_nines}.")
    nines = [float(10**k - 1) for k in range(min_nines, MAX_NINES + 1)]
    numbers = [*nines, *(-n for n in nines), *(float(v) for v in values)]
    return pl.Series("value", numbers, pl.Float64).cast(dtype).unique().sort()


def count_values(
    df: pl.DataFrame | pl.LazyFrame,
    values: Sequence[float] = (),
    min_nines: int = MIN_NINES,
) -> pl.LazyFrame:
    """The first pass, over the MEDS events `df` (`subject_id`, `code`, `numeric_value`): per code, one row for
    each candidate value (`value`) and one for all its other values (`value` null), with the number of `events`,
    of `subjects`, and the largest absolute value `max_abs`. Null, NaN and infinite values are not counted.

    Examples:
        >>> df = pl.DataFrame({
        ...     "subject_id": [1, 1, 2, 2, 3, 3],
        ...     "code": ["LAB//A", "LAB//A", "LAB//A", "LAB//A", "LAB//B", "LAB//B"],
        ...     "numeric_value": [5.5, 9999999.0, 9999999.0, -120.0, None, 9999.0],
        ... }, schema_overrides={"numeric_value": pl.Float32})
        >>> count_values(df).collect().rows()
        [('LAB//A', None, 2, 2, 120.0), ('LAB//A', 9999999.0, 2, 2, 9999999.0), ('LAB//B', 9999.0, 1, 1, 9999.0)]
    """
    lf = df.lazy()
    dtype = lf.collect_schema()["numeric_value"]
    if dtype not in (pl.Float32, pl.Float64):
        dtype = pl.Float64
    candidates = candidate_values(dtype, values, min_nines)
    stored = pl.col("_dq_value")
    return (
        lf.select(
            "subject_id", "code", pl.col("numeric_value").cast(dtype).alias("_dq_value")
        )
        .filter(stored.is_finite())
        .with_columns(
            pl.when(stored.is_in(candidates.implode()))
            .then(stored)
            .cast(pl.Float64)
            .alias("value")
        )
        .group_by("code", "value")
        .agg(
            pl.len().alias("events"),
            pl.col("subject_id").n_unique().alias("subjects"),
            stored.abs().max().alias("max_abs"),
        )
        .cast(COUNTS_SCHEMA)
        .sort("code", "value")
    )


def merge_counts(per_frame: Iterable[pl.DataFrame | pl.LazyFrame]) -> pl.DataFrame:
    """The `count_values` of several frames as those of one: events and subjects summed, `max_abs` the largest.
    Subjects add up only when no subject is in two frames.

    Examples:
        >>> one = pl.DataFrame({"code": ["A", "A"], "value": [None, 9999.0], "events": [5, 3], "subjects": [2, 3],
        ...                     "max_abs": [40.0, 9999.0]}, schema=COUNTS_SCHEMA)
        >>> two = pl.DataFrame({"code": ["A"], "value": [None], "events": [1], "subjects": [1],
        ...                     "max_abs": [1200.0]}, schema=COUNTS_SCHEMA)
        >>> merge_counts([one, two]).rows()
        [('A', None, 6, 3, 1200.0), ('A', 9999.0, 3, 3, 9999.0)]
        >>> merge_counts([]).schema == pl.Schema(COUNTS_SCHEMA)
        True
    """
    frames = [frame.lazy().cast(COUNTS_SCHEMA) for frame in per_frame]
    if not frames:
        return pl.DataFrame(schema=COUNTS_SCHEMA)
    return (
        pl.concat(frames)
        .group_by("code", "value")
        .agg(pl.col("events").sum(), pl.col("subjects").sum(), pl.col("max_abs").max())
        .sort("code", "value")
        .collect()
    )


def flag_placeholders(
    counts: pl.DataFrame | pl.LazyFrame, max_other_ratio: float = MAX_OTHER_RATIO
) -> pl.DataFrame:
    """The second pass, over the (merged) `count_values` of a whole dataset: the candidate values of a code whose
    other values all stay below `max_other_ratio` of the candidate, in absolute value, or that has no other value.
    One row per code and value, with its `events` and `subjects`, the code's `code_events` (all its numeric values)
    and the `other_events` and `other_subjects` of the code's values that are not candidates.

    Examples:
        >>> df = pl.DataFrame({
        ...     "subject_id": [1, 2, 3, 4, 5, 6, 7],
        ...     "code": ["LAB//A", "LAB//A", "LAB//A", "LAB//B", "LAB//B", "LAB//C", "LAB//C"],
        ...     "numeric_value": [5.5, 9999999.0, 9999999.0, 9999.0, 1000.0, 9999.0, 999.0],
        ... })
        >>> flag_placeholders(count_values(df)).select("code", "value", "events", "subjects", "code_events").rows()
        [('LAB//A', 9999999.0, 2, 2, 3), ('LAB//C', 9999.0, 1, 1, 2)]
    """
    counts = counts.lazy()
    is_candidate = pl.col("value").is_not_null()
    others = counts.filter(~is_candidate).select(
        "code",
        pl.col("events").alias("other_events"),
        pl.col("subjects").alias("other_subjects"),
        pl.col("max_abs").alias("max_other"),
    )
    code_events = counts.group_by("code").agg(
        pl.col("events").sum().alias("code_events")
    )
    return (
        counts.filter(is_candidate)
        .join(others, on="code", how="left")
        .join(code_events, on="code", how="left")
        .filter(
            pl.col("max_other").is_null()
            | (pl.col("max_other") < max_other_ratio * pl.col("value").abs())
        )
        .select(
            "code",
            "value",
            "events",
            "subjects",
            "code_events",
            pl.col("other_events").fill_null(0),
            pl.col("other_subjects").fill_null(0),
        )
        .sort("code", "value")
        .collect()
    )


def placeholder_report(flagged: pl.DataFrame, min_cell: int) -> dict[str, Any]:
    """The `flag_placeholders` rows as they are recorded. A code and value is listed in `by_code` only with at
    least `min_cell` events and `min_cell` subjects; `withheld` is how many are not. `codes_flagged` and
    `events_flagged` count the listed ones only, so a withheld cell cannot be worked out from a total. The
    `share_of_code_events` (of the code's numeric values) is null unless the code's other values are also at least
    `min_cell` events of `min_cell` subjects, since it gives their number away.

    Examples:
        >>> flagged = pl.DataFrame({
        ...     "code": ["LAB//A", "LAB//B", "LAB//C"], "value": [9999999.0, 9999999.0, 9999.0],
        ...     "events": [30, 9, 40], "subjects": [12, 9, 3], "code_events": [400, 500, 45],
        ...     "other_events": [370, 491, 5], "other_subjects": [50, 60, 2],
        ... })
        >>> placeholder_report(flagged, 10)
        {'codes_flagged': 1, 'events_flagged': 30, 'withheld': 2, 'by_code': [{'code': 'LAB//A', 'value': 9999999, 'events': 30, 'subjects': 12, 'share_of_code_events': 0.075}]}
        >>> report = placeholder_report(flagged, 1)
        >>> report["codes_flagged"], report["events_flagged"], report["withheld"]
        (3, 79, 0)
        >>> [row["share_of_code_events"] for row in report["by_code"]]
        [0.075, 0.018, 0.8889]
    """
    by_code = []
    for row in flagged.sort("code", "value").iter_rows(named=True):
        if min_cell > 1 and min(row["events"], row["subjects"]) < min_cell:
            continue
        share = None
        if min_cell <= 1 or min(row["other_events"], row["other_subjects"]) >= min_cell:
            share = round(row["events"] / row["code_events"], 4)
        value = row["value"]
        by_code.append(
            {
                "code": row["code"],
                "value": int(value) if value.is_integer() else value,
                "events": row["events"],
                "subjects": row["subjects"],
                "share_of_code_events": share,
            }
        )
    return {
        "codes_flagged": len({row["code"] for row in by_code}),
        "events_flagged": sum(row["events"] for row in by_code),
        "withheld": flagged.height - len(by_code),
        "by_code": by_code,
    }


def report_placeholders(
    df: pl.DataFrame | pl.LazyFrame, options: Mapping[str, Any], min_cell: int
) -> dict[str, Any]:
    """The whole check over one frame that holds a dataset's events: `count_values`, `flag_placeholders` and
    `placeholder_report`, with the `options` `placeholder_values`, `min_nines` and `max_other_ratio`."""
    counts = count_values(
        df,
        options.get("placeholder_values") or (),
        int(options.get("min_nines", MIN_NINES)),
    )
    flagged = flag_placeholders(
        counts, float(options.get("max_other_ratio", MAX_OTHER_RATIO))
    )
    return placeholder_report(flagged, min_cell)
