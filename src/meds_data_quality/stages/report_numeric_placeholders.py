"""The `dq_report_numeric_placeholders` stage: count the numeric values that look like placeholders, per code.

A MEDS-Transforms data stage like `dq_filter_event_times`, but it only reports: every shard is written to the
stage's output as it is. The rule is that of `meds_data_quality.numeric_values`. It needs the whole dataset (the
largest value of a code may be in another shard than its placeholder), so each shard's counts go to
`<output_dir>/<stage>/dq_counts/` in two files, before the shard is written: `<shard>.arrow`, a row per code and
candidate value and a row per code for its other values, and `<shard>.json`, the header and the totals.
`dq_finalize_metadata` merges them, decides, and records the result in `metadata/dataset.json`.
"""

from __future__ import annotations

import logging
from functools import partial
from pathlib import Path
from typing import Any

import polars as pl
from MEDS_transforms.mapreduce import map_stage
from MEDS_transforms.stages import Stage

from ..numeric_values import MAX_OTHER_RATIO, MIN_NINES, count_values
from ..record import MIN_CELL, counts_dir, resolve_min_cell, write_shard_counts
from . import check_new_output, copy_meds_shard, input_shard, plain, write_meds_shard

logger = logging.getLogger(__name__)

STAGE_NAME = "dq_report_numeric_placeholders"
CHECK = "numeric_placeholders"
#: The stage's options and defaults.
DEFAULT_CONFIG: dict[str, Any] = {
    "placeholder_values": [],
    "min_nines": MIN_NINES,
    "max_other_ratio": MAX_OTHER_RATIO,
    "min_cell": MIN_CELL,
    "public_data": False,
}


def resolve_settings(options: dict[str, Any]) -> dict[str, Any]:
    """The settings as they are recorded, from the stage options; an error for one that cannot be used.

    Examples:
        >>> resolve_settings({**DEFAULT_CONFIG, "placeholder_values": 9999999})
        {'placeholder_values': [9999999.0], 'min_nines': 4, 'max_other_ratio': 0.1, 'min_cell': 10}
        >>> resolve_settings({**DEFAULT_CONFIG, "max_other_ratio": 2})
        Traceback (most recent call last):
            ...
        ValueError: dq_report_numeric_placeholders: max_other_ratio must be above 0 and at most 1, got 2.0.
    """
    values = options["placeholder_values"]
    if values is None:
        values = []
    elif isinstance(values, int | float | str):
        values = [values]
    ratio = float(options["max_other_ratio"])
    if not 0 < ratio <= 1:
        raise ValueError(
            f"{STAGE_NAME}: max_other_ratio must be above 0 and at most 1, got {ratio}."
        )
    min_nines = int(options["min_nines"])
    if min_nines < 1:
        raise ValueError(
            f"{STAGE_NAME}: min_nines must be at least 1, got {min_nines}."
        )
    return {
        "placeholder_values": sorted(float(v) for v in values),
        "min_nines": min_nines,
        "max_other_ratio": ratio,
        "min_cell": resolve_min_cell(
            options["min_cell"], options["public_data"], STAGE_NAME
        ),
    }


def count_shard(
    df: pl.DataFrame | pl.LazyFrame, settings: dict[str, Any]
) -> tuple[pl.LazyFrame, pl.DataFrame, dict[str, int]]:
    """A shard's events as they are, its `count_values` table and its totals. Only the columns counted are loaded."""
    events = df.lazy()
    table = count_values(
        events, settings["placeholder_values"], settings["min_nines"]
    ).collect()
    counts = {
        "events": events.select(pl.len()).collect().item(),
        "numeric_events": int(table["events"].sum()),
    }
    return events, table, counts


def write_shard(
    result: tuple[pl.LazyFrame, pl.DataFrame, dict[str, int]],
    out_fp: Path,
    *,
    stage_cfg: Any,
    counts_root: Path,
    header: dict[str, Any],
) -> None:
    """Write a shard's value table and counts, then the shard (MEDS data schema; copied if it can be), each through a
    staged file."""
    events, table, counts = result
    shard = out_fp.relative_to(stage_cfg.output_dir).with_suffix("")
    # Not a .parquet file: the next stage takes every one in this stage's folder for a data shard.
    table_fp = counts_root / f"{shard}.arrow"
    table_fp.parent.mkdir(parents=True, exist_ok=True)
    staged = table_fp.with_suffix(".arrow.tmp")
    try:
        table.write_ipc(staged)
        staged.replace(table_fp)
    finally:
        staged.unlink(missing_ok=True)
    write_shard_counts(counts_root, shard.as_posix(), header, counts)
    if not copy_meds_shard(input_shard(stage_cfg, out_fp), out_fp):
        write_meds_shard(events.collect(), out_fp)
    # No count of candidates here: a shard's are small cells, and logs are read and passed on.
    logger.info(
        f"{shard}: {counts['numeric_events']:,} numeric values of {counts['events']:,} events counted."
    )


def _main(cfg: Any) -> None:
    """Count, per code, the numeric values that look like placeholders; no event is dropped or changed.

    Options:

    - `placeholder_values` ([]): values that are candidates besides the all-nines numbers.
    - `min_nines` (4): the fewest digits of an all-nines number (9999) that make it a candidate, whatever its sign.
    - `max_other_ratio` (0.1): a candidate is flagged when the largest absolute value among the code's values
      that are not candidates is below this share of the candidate's, or when the code has no other value.
    - `min_cell` (10): a code and value is listed only with this many events and this many subjects; a lower
      number needs `public_data: true`.

    The counts of each shard go to `<output_dir>/<stage>/dq_counts/`; `dq_finalize_metadata` merges them, applies
    the rule over the whole dataset and records the result in `metadata/dataset.json`.
    """
    stage_cfg = cfg.stage_cfg
    check_new_output(cfg, STAGE_NAME)
    settings = resolve_settings(
        {
            name: plain(stage_cfg.get(name, default))
            for name, default in DEFAULT_CONFIG.items()
        }
    )
    header = {
        "check": CHECK,
        "stage": cfg.stage,
        "action": "report",
        "settings": settings,
    }

    # MEDS-Transforms takes a compute function of the frame alone (it reads the parameter names).
    def compute(df):
        return count_shard(df, settings)

    map_stage(
        cfg,
        compute,
        write_fn=partial(
            write_shard,
            stage_cfg=stage_cfg,
            counts_root=counts_dir(cfg.output_dir, cfg.stage),
            header=header,
        ),
    )


main = Stage.register(
    main_fn=_main,
    stage_name=STAGE_NAME,
    is_metadata=False,
    default_config=DEFAULT_CONFIG,
)
