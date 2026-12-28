"""The MEDS-Transforms stages of meds_data_quality, registered in the `MEDS_transforms.stages` entry-point group.

- `dq_filter_event_times` (data stage): drops, or only counts, events with implausible times in every shard.
- `dq_report_numeric_placeholders` (data stage): counts numeric values that look like placeholders, per code.
- `dq_finalize_metadata` (metadata stage): carries the input's `metadata/` over to the output and records the
  data stages' counts in its `dataset.json`.
"""

from __future__ import annotations

import os
import shutil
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


def input_shard(stage_cfg: Any, out_fp: Path) -> Path | None:
    """The input file of the output shard `out_fp`; None when the stage's events are only a part of it."""
    if stage_cfg.get("train_only", False):
        return None
    return Path(stage_cfg.data_input_dir) / out_fp.relative_to(stage_cfg.output_dir)


def copy_meds_shard(in_fp: Path | None, out_fp: Path) -> bool:
    """Copy the shard `in_fp` to `out_fp` byte for byte, through a staged file, if `write_meds_shard` would write the
    same table: its columns and types are those of the MEDS data schema and no required value is null. False, and
    nothing written, otherwise."""
    if in_fp is None or not in_fp.is_file():
        return False
    schema = pq.read_schema(in_fp)
    if not meds.DataSchema.align(schema.empty_table()).schema.equals(schema):
        return False
    required = pl.scan_parquet(in_fp, glob=False).select("subject_id", "code")
    if any(required.null_count().collect().row(0)):
        return False
    out_fp.parent.mkdir(parents=True, exist_ok=True)
    staged = out_fp.with_suffix(f"{out_fp.suffix}.tmp")
    try:
        shutil.copyfile(in_fp, staged)
        os.replace(staged, out_fp)
    finally:
        staged.unlink(missing_ok=True)
    return True


def plain(value: Any) -> Any:
    """`value` from a stage config as a plain Python value (a list for a list)."""
    if isinstance(value, Sequence) and not isinstance(value, str):
        return [plain(v) for v in value]
    return value
