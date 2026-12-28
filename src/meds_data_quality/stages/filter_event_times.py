"""The `dq_filter_event_times` stage: drop, or only count, events with implausible times in every data shard.

A MEDS-Transforms data stage: it reads each shard of the stage's input (`data_input_dir`) and writes it to the
stage's output, in parallel workers and resumable, through MEDS-Transforms' `map_stage`. The rules are those of
`meds_data_quality.event_times`. Each shard's counts go to `<output_dir>/<stage>/dq_counts/` before the shard is
written; `dq_finalize_metadata` merges them into `metadata/dataset.json`. Shards are written in the MEDS data
schema (`meds.DataSchema`), as MEDS-Extract's `finalize_MEDS_data` writes them.
"""

from __future__ import annotations

import logging
from functools import partial
from pathlib import Path
from typing import Any

import meds
import polars as pl
from MEDS_transforms.mapreduce import map_stage
from MEDS_transforms.stages import Stage

from ..event_times import ACTIONS, check_event_times, counts_header, resolve_window
from ..record import (
    MIN_CELL,
    counts_dir,
    read_dataset_metadata,
    resolve_min_cell,
    write_shard_counts,
)
from . import check_new_output, copy_meds_shard, input_shard, plain, write_meds_shard

logger = logging.getLogger(__name__)

STAGE_NAME = "dq_filter_event_times"
#: The stage's options and defaults: every rule is off.
DEFAULT_CONFIG: dict[str, Any] = {
    "action": "drop",
    "event_time_min": None,
    "event_time_max": None,
    "drop_events_before_birth": False,
    "birth_margin_days": 0,
    "birth_codes": [meds.birth_code],
    "death_codes": [meds.death_code],
    "report_placeholder_birth_years": [1900],
    "report_events_after_death": False,
    "death_margin_days": 1,
    "min_cell": MIN_CELL,
    "public_data": False,
    "group_by": "source_block",
}


def write_shard(
    result: tuple[pl.LazyFrame, pl.Series | None, dict[str, Any]],
    out_fp: Path,
    *,
    stage_cfg: Any,
    counts_root: Path,
    header: dict[str, Any],
) -> None:
    """Write a shard's counts, then the shard (MEDS data schema), each through a staged file. A shard that keeps all
    its events is copied if it can be."""
    events, keep, counts = result
    shard = out_fp.relative_to(stage_cfg.output_dir).with_suffix("")
    write_shard_counts(counts_root, shard.as_posix(), header, counts)
    if keep is not None:
        write_meds_shard(events.collect().filter(keep), out_fp)
    elif not copy_meds_shard(input_shard(stage_cfg, out_fp), out_fp):
        write_meds_shard(events.collect(), out_fp)
    reasons = ", ".join(f"{r} {n:,}" for r, n in counts["by_reason"].items()) or "none"
    logger.info(
        f"{shard}: {counts['events_flagged']:,} of {counts['events']:,} events flagged ({reasons}), "
        f"{counts['events_dropped']:,} dropped."
    )


def _main(cfg: Any) -> None:
    """Drop, or only count, events with implausible times, in every data shard.

    Options (each rule is off by default; set at least one):

    - `action`: `drop` (default) drops the flagged events; `report` only counts them and leaves the data unchanged.
    - `event_time_min`: flag timed events before this ISO date or datetime (`before_min`).
    - `event_time_max`: flag timed events after this ISO datetime, or after the end of this date;
      `dataset_version` takes the input's `dataset_version` (metadata/dataset.json), which must then be a date
      or datetime (`after_max`).
    - `drop_events_before_birth` and `birth_margin_days` (0): flag timed events earlier than the subject's
      birth minus the margin, e.g. 270 to keep prenatal records (`before_birth`).
    - `birth_codes` (`[MEDS_BIRTH]`) and `death_codes` (`[MEDS_DEATH]`): the codes of births and deaths, for a
      dataset that uses others.
    - `report_placeholder_birth_years` ([1900]): flag nothing; count the subjects born in these years, or before
      `event_time_min`'s year.
    - `report_events_after_death` and `death_margin_days` (1): flag nothing; count the timed events later than the
      subject's latest death plus the margin, and their subjects (`after_death`, `after_death_subjects`).
      They are never dropped, whatever `action` is. Both are recorded as `<10` unless both are at least
      `min_cell` (10); a lower `min_cell` needs `public_data: true`.
    - `group_by` (`source_block`): also count by this column: the table of a `source_block` (all before its
      last `/`), or any other column up to its first `/`; a dataset without it is not grouped; null: no grouping.

    Untimed events and birth and death events are never flagged, and no subject is dropped. An event
    that breaks several rules is counted under the first of `before_min`, `after_max`, `before_birth`. The
    counts of each shard go to `<output_dir>/<stage>/dq_counts/`; `dq_finalize_metadata` records them in
    `metadata/dataset.json`.
    """
    stage_cfg = cfg.stage_cfg
    check_new_output(cfg, STAGE_NAME)
    options = {
        name: plain(stage_cfg.get(name, default))
        for name, default in DEFAULT_CONFIG.items()
    }
    action = options["action"]
    if action not in ACTIONS:
        raise ValueError(
            f"{STAGE_NAME}: action must be one of {list(ACTIONS)}, got {action!r}."
        )
    dataset, _, _ = read_dataset_metadata(
        Path(stage_cfg.metadata_input_dir) / Path(meds.dataset_metadata_filepath).name
    )
    window = resolve_window(options, dataset)
    if not (window.active or window.report_after_death):
        raise ValueError(
            f"{STAGE_NAME}: no rule is set. Set event_time_min, event_time_max, drop_events_before_birth or "
            "report_events_after_death."
        )
    group_by = options["group_by"]
    header = counts_header(window, cfg.stage, action=action, group_by=group_by)
    if window.report_after_death:
        header["settings"]["min_cell"] = resolve_min_cell(
            options["min_cell"], options["public_data"], STAGE_NAME
        )

    def compute(df):
        events = df.lazy()
        return events, *check_event_times(events, window, group_by, action)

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
