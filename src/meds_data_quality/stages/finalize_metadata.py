"""The `dq_finalize_metadata` stage: the input's metadata, carried over, with the data quality record.

MEDS-Transforms passes only `codes.parquet` from one metadata stage to the next, so a pipeline of data stages ends
without the rest of `metadata/`. This stage copies every file of its input metadata (`codes.parquet`,
`subject_splits.parquet`, `dataset.json`, ...) to its `reducer_output_dir`, and appends a record per data quality
stage that ran before it to `dataset.json` (`meds_data_quality.record`).

When other metadata stages follow (such as suMEDS's `sumeds_normalize_units` and `sumeds_enrich`), it also writes
everything but `codes.parquet` to the pipeline's `metadata/` at once: the last metadata stage then writes its
`codes.parquet` beside them, and `sumeds_enrich` finds the `dataset.json` to record its enrichment in. Subjects are
never dropped, so the splits stay valid; `codes.parquet` is copied unchanged.

Before it writes anything, it checks the result: the structure of the shards (`meds_data_quality.structure`), and that
no stage dropped an implausible share of the events. A run that fails here leaves an output without `dataset.json`,
which is not a complete MEDS dataset.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path
from typing import Any

import meds
from MEDS_transforms.configs.stage import StageConfig
from MEDS_transforms.stages import Stage

from ..record import (
    RECORD_KEY,
    append_records,
    counts_dir,
    make_record,
    merge_stage_counts,
)
from ..structure import check_structure, problems
from . import check_new_output, plain

logger = logging.getLogger(__name__)

STAGE_NAME = "dq_finalize_metadata"
#: The stage's options and defaults.
DEFAULT_CONFIG: dict[str, Any] = {
    "max_dropped_share": 0.5,
    "check_structure": True,
    "strict_structure": False,
}
DATASET_JSON = Path(meds.dataset_metadata_filepath).name
CODES = Path(meds.code_metadata_filepath).name


def stages_before(cfg: Any) -> list[str]:
    """The names of the pipeline's stages that run before this one."""
    names = []
    for stage in cfg.get("stages") or []:
        name = StageConfig.from_arg(stage).name
        if name == cfg.stage:
            break
        names.append(name)
    return names


def write_metadata(
    source: Path, destination: Path, records: list[dict[str, Any]], codes: bool = True
) -> None:
    """Copy the metadata in `source` (with `codes.parquet` only if `codes`) to `destination`, and its
    `dataset.json` with `records` appended."""
    if source.resolve() != destination.resolve():
        skip = [DATASET_JSON] if codes else [DATASET_JSON, CODES]
        shutil.copytree(
            source,
            destination,
            dirs_exist_ok=True,
            ignore=lambda folder, names: skip if Path(folder) == source else [],
        )
    append_records(source / DATASET_JSON, destination / DATASET_JSON, records)


def check_dropped_share(record: dict[str, Any], limit: float | None) -> None:
    """Refuse a stage's `record` when it dropped more than the share `limit` of the events (None: no limit).

    Examples:
        >>> record = {"stage": "dq_filter_event_times", "counts": {"events": 100, "events_dropped": 98}}
        >>> check_dropped_share(record, None)
        >>> check_dropped_share(record, 0.5)
        Traceback (most recent call last):
            ...
        ValueError: dq_filter_event_times dropped 98 of 100 events, more than max_dropped_share (0.5). Are the dates of this dataset shifted, so that a calendar date is no bound for them? No metadata was written. Run again with other rules and a new output_dir or, if this is right, with a higher max_dropped_share.
    """
    events = record["counts"].get("events", 0)
    dropped = record["counts"].get("events_dropped", 0)
    if limit is not None and dropped > limit * events:
        raise ValueError(
            f"{record['stage']} dropped {dropped:,} of {events:,} events, more than max_dropped_share ({limit}). Are "
            "the dates of this dataset shifted, so that a calendar date is no bound for them? No metadata was "
            "written. Run again with other rules and a new output_dir or, if this is right, with a higher "
            "max_dropped_share."
        )


def structure_record(
    data_dir: Path, metadata_dir: Path, strict: bool
) -> dict[str, Any]:
    """The record of `check_structure` over the result; with `strict`, an error when it has problems."""
    counts = check_structure(data_dir, metadata_dir)
    if found := problems(counts):
        text = ", ".join(f"{n:,} {name.replace('_', ' ')}" for name, n in found.items())
        if strict:
            raise ValueError(
                f"{STAGE_NAME}: the dataset has structure problems: {text}. No metadata was written."
            )
        logger.warning(f"The dataset has structure problems: {text}.")
    header = {
        "check": "structure",
        "stage": STAGE_NAME,
        "action": "report",
        "settings": {"strict_structure": strict},
    }
    return make_record(header, counts, len(list(data_dir.rglob("*.parquet"))))


def _main(cfg: Any) -> None:
    """Carry the input's metadata over to the output, and record the data quality stages that ran before.

    Every file of `metadata_input_dir` is copied to `reducer_output_dir`, and when that is not the pipeline's
    `metadata/` (other metadata stages follow), every file but `codes.parquet` to `metadata/` as well. The
    per-shard counts of each earlier stage of the pipeline are merged and appended to the `meds_data_quality`
    list of `dataset.json`, which keeps every other key.

    Options:

    - `max_dropped_share` (0.5): stop when a stage dropped more than this share of the events; null: no limit.
    - `check_structure` (true): check the structure of the resulting dataset and record it.
    - `strict_structure` (false): stop when that check finds a problem, instead of recording it.
    """
    if cfg.get("worker", 0) != 0:
        return
    stage_cfg = cfg.stage_cfg
    check_new_output(cfg, STAGE_NAME)
    options = {
        name: plain(stage_cfg.get(name, default))
        for name, default in DEFAULT_CONFIG.items()
    }
    source = Path(stage_cfg.metadata_input_dir)
    records = []
    for name in stages_before(cfg):
        if (record := merge_stage_counts(counts_dir(cfg.output_dir, name))) is not None:
            check_dropped_share(record, options["max_dropped_share"])
            records.append(record)
            counts = record["counts"]
            logger.info(
                f"{name}: {record['check']} ({record['action']}) over {record['shards']} shards: "
                f"{counts.get('events_flagged', 0):,} events flagged, {counts.get('events_dropped', 0):,} dropped."
            )
    if not records:
        logger.warning(
            f"{STAGE_NAME}: no data quality counts from the stages before it; none recorded."
        )
    if options["check_structure"]:
        records.append(
            structure_record(
                Path(stage_cfg.data_input_dir),
                source,
                bool(options["strict_structure"]),
            )
        )
    destination = Path(stage_cfg.reducer_output_dir)
    write_metadata(source, destination, records)
    final = Path(cfg.output_dir) / Path(meds.code_metadata_filepath).parent
    if destination.resolve() != final.resolve():
        write_metadata(source, final, records, codes=False)
    logger.info(
        f"Recorded {len(records)} data quality record(s) under {RECORD_KEY} in {final / DATASET_JSON}."
    )


main = Stage.register(
    main_fn=_main,
    stage_name=STAGE_NAME,
    is_metadata=True,
    default_config=DEFAULT_CONFIG,
)
