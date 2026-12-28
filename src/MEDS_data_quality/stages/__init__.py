"""The MEDS-Transforms stages of MEDS-data-quality, registered in the `MEDS_transforms.stages` entry-point group.

- `dq_filter_event_times` (data stage): drops, or only counts, events with implausible times in every shard.
- `dq_sentinel_values` (data stage): counts, or blanks, numbers that stand for "no value".
- `dq_finalize_metadata` (metadata stage): checks the structure of the result, carries the input's `metadata/` over
  to the output and records the data stages' counts in its `dataset.json`.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from pathlib import Path
from typing import Any

import meds
import polars as pl
import pyarrow.parquet as pq
from MEDS_transforms.mapreduce import map_stage

from ..record import counts_dir, write_json_atomic

logger = logging.getLogger(__name__)


def check_new_output(cfg: Any, stage: str) -> None:
    """Refuse a run that would write over its input: the stages write a new dataset, never in place."""
    stage_cfg = cfg.stage_cfg
    pairs = [(cfg.get("input_dir"), cfg.get("output_dir"))]
    pairs.append((stage_cfg.get("data_input_dir"), stage_cfg.get("output_dir")))
    for source, target in pairs:
        if source is not None and target is not None:
            if Path(source).resolve() == Path(target).resolve():
                raise ValueError(
                    f"{stage}: the output {target} is the input; give a new output_dir. The stages write a "
                    "corrected copy and never change a dataset in place."
                )


def plain(value: Any) -> Any:
    """`value` from a stage config as a plain Python value (a list for a list)."""
    if isinstance(value, Sequence) and not isinstance(value, str):
        return [plain(v) for v in value]
    return value


def read_options(cfg: Any, defaults: Mapping[str, Any]) -> dict[str, Any]:
    """The stage's options, as plain values: those of its config, else `defaults`."""
    return {
        name: plain(cfg.stage_cfg.get(name, default))
        for name, default in defaults.items()
    }


def write_shard(
    result: tuple[pl.DataFrame, dict[str, Any]],
    out_fp: Path,
    *,
    data_root: Path,
    counts_root: Path,
    header: dict[str, Any],
) -> None:
    """Write a shard's counts, then the shard (MEDS data schema), each through a staged file."""
    events, counts = result
    shard = out_fp.relative_to(data_root).with_suffix("")
    write_json_atomic(
        counts_root / f"{shard}.json",
        {**header, "shard": shard.as_posix(), "counts": counts},
    )
    table = meds.DataSchema.align(events.to_arrow())
    out_fp.parent.mkdir(parents=True, exist_ok=True)
    staged = out_fp.with_suffix(f"{out_fp.suffix}.tmp")
    try:
        pq.write_table(table, staged)
        os.replace(staged, out_fp)
    finally:
        staged.unlink(missing_ok=True)
    logger.info(f"{shard}: {summary(counts)}.")


def summary(counts: Mapping[str, Any]) -> str:
    """The counts of what a check looked at, flagged and changed, in one line.

    Examples:
        >>> summary({"events": 2000, "events_flagged": 12, "by_reason": {"after_max": 12}, "events_dropped": 0})
        '2,000 events, 12 events flagged, 0 events dropped'
    """
    names = ("events", "events_flagged", "events_dropped", "values_flagged", "values_blanked")  # fmt: skip
    return ", ".join(
        f"{counts[n]:,} {n.replace('_', ' ')}" for n in names if n in counts
    )


def map_check(
    cfg: Any,
    check: str,
    action: str,
    settings: Mapping[str, Any],
    compute: Callable[[pl.LazyFrame], tuple[pl.DataFrame, dict[str, Any]]],
) -> None:
    """Run a data quality check over every shard with MEDS-Transforms' `map_stage`: `compute` returns a shard's events
    and counts, which are written with the `check`, `action` and `settings` that `dq_finalize_metadata` records."""
    header = {
        "check": check,
        "stage": cfg.stage,
        "action": action,
        "settings": dict(settings),
    }
    map_stage(
        cfg,
        compute,
        write_fn=partial(
            write_shard,
            data_root=Path(cfg.stage_cfg.output_dir),
            counts_root=counts_dir(cfg.output_dir, cfg.stage),
            header=header,
        ),
    )
