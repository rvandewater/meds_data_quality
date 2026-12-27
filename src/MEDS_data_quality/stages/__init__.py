"""The MEDS-Transforms stages of MEDS-data-quality, registered in the `MEDS_transforms.stages` entry-point group.

- `dq_filter_event_times` (data stage): drops, or only counts, events with implausible times in every shard.
- `dq_report_numeric_placeholders` (data stage): counts numeric values that look like placeholders, per code.
- `dq_finalize_metadata` (metadata stage): carries the input's `metadata/` over to the output and records the
  data stages' counts in its `dataset.json`.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import meds
import polars as pl
import pyarrow.parquet as pq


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


def write_meds_shard(df: pl.DataFrame, out_fp: Path) -> None:
    """Write the events `df` to `out_fp` in the MEDS data schema, through a staged file."""
    table = meds.DataSchema.align(df.to_arrow())
    out_fp.parent.mkdir(parents=True, exist_ok=True)
    staged = out_fp.with_suffix(f"{out_fp.suffix}.tmp")
    try:
        pq.write_table(table, staged)
        os.replace(staged, out_fp)
    finally:
        staged.unlink(missing_ok=True)


def plain(value: Any) -> Any:
    """`value` from a stage config as a plain Python value (a list for a list)."""
    if isinstance(value, Sequence) and not isinstance(value, str):
        return [plain(v) for v in value]
    return value
