"""The `dq_filter_event_times` stage: drop, or only count, events with implausible times in every data shard.

A MEDS-Transforms data stage: it reads each shard of the stage's input (`data_input_dir`) and writes it to the
stage's output, in parallel workers and resumable, through MEDS-Transforms' `map_stage`. The rules are those of
`MEDS_data_quality.event_times`. Each shard's counts go to `<output_dir>/<stage>/dq_counts/` before the shard is
written; `dq_finalize_metadata` merges them into `metadata/dataset.json`. Shards are written in the MEDS data
schema (`meds.DataSchema`), as MEDS-Extract's `finalize_MEDS_data` writes them.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import meds
from MEDS_transforms.stages import Stage

from ..event_times import ACTIONS, filter_event_times, resolve_window
from ..record import read_dataset_metadata
from . import check_new_output, map_check, read_options

STAGE_NAME = "dq_filter_event_times"
CHECK = "event_times"
#: The stage's options and defaults: every rule is off.
DEFAULT_CONFIG: dict[str, Any] = {
    "action": "drop",
    "event_time_min": None,
    "event_time_max": None,
    "drop_events_before_birth": False,
    "birth_margin_days": 0,
    "drop_events_after_death": False,
    "death_margin_days": 1,
    "birth_codes": [meds.birth_code],
    "death_codes": [meds.death_code],
    "report_placeholder_birth_years": [1900],
    "group_by": "source_block",
}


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
    - `drop_events_after_death` and `death_margin_days` (1): flag timed events later than the subject's death plus
      the margin (`after_death`). Deaths known by date only are often placed at midnight, before the day's events.
    - `birth_codes` (`[MEDS_BIRTH]`) and `death_codes` (`[MEDS_DEATH]`): the codes of births and deaths.
    - `report_placeholder_birth_years` ([1900]): flag nothing; count the subjects born in these years, or before
      `event_time_min`'s year.
    - `group_by` (`source_block`): also count by this column, up to its first `/` (the table of a
      `source_block`); a dataset without it is not grouped; null: no grouping.

    Untimed events and the birth and death events are never flagged, and no subject is dropped. An event that breaks
    several rules is counted under the first of `before_min`, `after_max`, `before_birth`, `after_death`. The counts of each shard go to `<output_dir>/<stage>/dq_counts/`; `dq_finalize_metadata` records them in
    `metadata/dataset.json`.
    """
    stage_cfg = cfg.stage_cfg
    check_new_output(cfg, STAGE_NAME)
    options = read_options(cfg, DEFAULT_CONFIG)
    action = options["action"]
    if action not in ACTIONS:
        raise ValueError(
            f"{STAGE_NAME}: action must be one of {list(ACTIONS)}, got {action!r}."
        )
    dataset, _, _ = read_dataset_metadata(
        Path(stage_cfg.metadata_input_dir) / Path(meds.dataset_metadata_filepath).name
    )
    window = resolve_window(options, dataset)
    if not window.active:
        raise ValueError(
            f"{STAGE_NAME}: no rule is set. Set event_time_min, event_time_max, "
            "drop_events_before_birth or drop_events_after_death."
        )
    group_by = options["group_by"]

    def compute(df):
        return filter_event_times(df, window, group_by=group_by, action=action)

    settings = {**window.to_dict(), "group_by": group_by}
    map_check(cfg, CHECK, action, settings, compute)


main = Stage.register(
    main_fn=_main,
    stage_name=STAGE_NAME,
    is_metadata=False,
    default_config=DEFAULT_CONFIG,
)
