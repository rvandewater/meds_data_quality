"""The structure of a MEDS dataset: what readers rely on and a schema check of one file cannot see.

A MEDS dataset keeps all events of a subject in one shard, contiguous and sorted by time, puts each subject in the
split `subject_splits.parquet` gives it, and describes its codes in `codes.parquet`. `check_structure` counts where
that does not hold. It reads three columns of one shard at a time and changes nothing.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import meds
import polars as pl
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

#: The counts of `check_structure` that are problems when they are not 0; the others describe the dataset.
PROBLEMS = (
    "shards_with_other_columns",
    "shards_with_split_subjects",
    "shards_not_sorted_by_time",
    "subjects_in_several_shards",
    "subjects_in_several_splits",
    "subjects_without_split",
    "subjects_in_another_split",
    "codes_without_metadata",
)


def check_structure(data_dir: Path, metadata_dir: Path) -> dict[str, Any]:
    """The structure counts of the shards in `data_dir` and the metadata in `metadata_dir`:

    - `shards_with_other_columns`: shards whose columns or types differ from the first shard's;
    - `shards_with_split_subjects`: shards in which a subject's events are not contiguous;
    - `shards_not_sorted_by_time`: shards in which a subject's events are not in time order, untimed events first;
    - `subjects_in_several_shards`, `subjects_in_several_splits` (of `subject_splits.parquet`);
    - `subjects_without_split`, and `subjects_in_another_split`: in a shard outside the folder of their split. Only
      checked when there is a `subject_splits.parquet`, the second only for shards in a folder named after a split;
    - `codes_without_metadata`: codes of the data that `codes.parquet` lacks; all of them without that file;
    - `codes`, `events`, `subjects`, `untimed_events` and `untimed_by_prefix`, which are not problems. An untimed
      event is visible at every prediction time, so only static facts should be untimed.
    """
    files = sorted(data_dir.rglob("*.parquet"))
    counts: dict[str, Any] = dict.fromkeys((*PROBLEMS, "events", "untimed_events"), 0)
    untimed_by_prefix: dict[str, int] = {}
    subjects, codes, first_schema = [], set(), None
    for fp in files:
        schema = {f.name: f.type for f in pq.read_schema(fp)}
        first_schema = first_schema or schema
        counts["shards_with_other_columns"] += schema != first_schema
        events = pl.read_parquet(fp, columns=["subject_id", "time", "code"])
        same = pl.col("subject_id") == pl.col("subject_id").shift(1)
        t, before = pl.col("time"), pl.col("time").shift(1)
        order = events.select(
            runs=(~same.fill_null(False)).sum(),
            subjects=pl.col("subject_id").n_unique(),
            unsorted=(
                same & ((t < before) | (t.is_null() & before.is_not_null()))
            ).any(),
        ).row(0, named=True)
        counts["shards_with_split_subjects"] += order["runs"] != order["subjects"]
        counts["shards_not_sorted_by_time"] += bool(order["unsorted"])
        counts["events"] += events.height
        untimed = events.filter(t.is_null())
        counts["untimed_events"] += untimed.height
        prefix = pl.col("code").str.extract(r"^([^/]*)", 1)
        for name, n in untimed.group_by(prefix).len().iter_rows():
            untimed_by_prefix[name] = untimed_by_prefix.get(name, 0) + n
        codes.update(events["code"].unique())
        subjects.append(
            events.select("subject_id")
            .unique()
            .with_columns(folder=pl.lit(fp.relative_to(data_dir).parts[0]))
        )
    counts["untimed_by_prefix"] = untimed_by_prefix
    counts["codes"] = len(codes)

    seen = (
        pl.concat(subjects)
        if subjects
        else pl.DataFrame(schema={"subject_id": pl.Int64, "folder": pl.String})
    )
    counts["subjects"] = seen["subject_id"].n_unique()
    counts["subjects_in_several_shards"] = _repeated(seen)
    splits_fp = metadata_dir / Path(meds.subject_splits_filepath).name
    if splits_fp.is_file():
        splits = pl.read_parquet(splits_fp, columns=["subject_id", "split"]).unique()
        counts["subjects_in_several_splits"] = _repeated(splits)
        counts["subjects_without_split"] = seen.join(
            splits, on="subject_id", how="anti"
        )["subject_id"].n_unique()
        in_folders = seen.filter(
            pl.col("folder").is_in(splits["split"].unique().to_list())
        )
        counts["subjects_in_another_split"] = (
            in_folders.join(
                splits,
                left_on=["subject_id", "folder"],
                right_on=["subject_id", "split"],
                how="anti",
            )
            .join(splits, on="subject_id", how="semi")["subject_id"]
            .n_unique()
        )
    codes_fp = metadata_dir / Path(meds.code_metadata_filepath).name
    described = (
        set(pl.read_parquet(codes_fp, columns=["code"])["code"])
        if codes_fp.is_file()
        else set()
    )
    counts["codes_without_metadata"] = len(codes - described)
    return counts


def _repeated(df: pl.DataFrame) -> int:
    """How many subjects have more than one row in `df`."""
    return df.group_by("subject_id").len().filter(pl.col("len") > 1).height


def problems(counts: dict[str, Any]) -> dict[str, int]:
    """The counts of `check_structure` that are problems.

    Examples:
        >>> problems({"events": 5, "shards_not_sorted_by_time": 1, "codes_without_metadata": 0})
        {'shards_not_sorted_by_time': 1}
    """
    return {name: counts[name] for name in PROBLEMS if counts.get(name)}
