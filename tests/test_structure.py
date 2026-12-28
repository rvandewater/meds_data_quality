"""The structure of a dataset, over synthetic MEDS datasets."""

from datetime import datetime as dt
from pathlib import Path

import meds
import polars as pl
import pytest
from conftest import run_pipeline, write_meds

from meds_data_quality.structure import check_structure, problems


def _events(subject: int, *rows: tuple) -> pl.DataFrame:
    """Events of one subject: (time, code, numeric value, text value)."""
    return pl.DataFrame(
        [(subject, *row) for row in rows],
        schema={
            "subject_id": pl.Int64,
            "time": pl.Datetime("us"),
            "code": pl.String,
            "numeric_value": pl.Float32,
            "text_value": pl.String,
        },
        orient="row",
    )


def _lab(subject: int, *days: int) -> pl.DataFrame:
    return _events(subject, *((dt(2020, 1, d), "LAB//x", None, None) for d in days))


@pytest.mark.parametrize(
    "shards, found",
    [
        ({"train/0": [_lab(1, 1, 2), _lab(2, 1)], "held_out/0": [_lab(3, 1)]}, {}),
        ({"train/0": [_lab(1, 2, 1)]}, {"shards_not_sorted_by_time": 1}),
        (
            {"train/0": [_lab(1, 1), _lab(2, 1), _lab(1, 2)]},
            {"shards_with_split_subjects": 1},
        ),
        (
            {"train/0": [_lab(1, 1)], "train/1": [_lab(1, 2)]},
            {"subjects_in_several_shards": 1},
        ),
        # In both folders and both splits, so in none that is not its own.
        (
            {"train/0": [_lab(1, 1)], "held_out/0": [_lab(1, 2)]},
            {"subjects_in_several_shards": 1, "subjects_in_several_splits": 1},
        ),
    ],
)
def test_structure_problems(tmp_path: Path, shards, found):
    write_meds(tmp_path, {f"{k}.parquet": pl.concat(v) for k, v in shards.items()})
    assert problems(check_structure(tmp_path / "data", tmp_path / "metadata")) == found


def test_structure_against_metadata(tmp_path: Path):
    """Subjects without a split or in another one's folder, an undescribed code, and an extra column."""
    write_meds(
        tmp_path,
        {
            "train/0.parquet": pl.concat([_lab(1, 1), _lab(2, 1)]),
            "held_out/0.parquet": _lab(3, 1),
        },
    )
    pl.DataFrame(
        {"subject_id": [1, 3, 9], "split": ["held_out", "held_out", "train"]}
    ).write_parquet(tmp_path / meds.subject_splits_filepath)
    pl.DataFrame({"code": ["other"]}).write_parquet(
        tmp_path / meds.code_metadata_filepath
    )
    fp = tmp_path / "data" / "held_out" / "0.parquet"
    pl.read_parquet(fp).with_columns(extra=pl.lit(1)).write_parquet(fp)
    assert problems(check_structure(tmp_path / "data", tmp_path / "metadata")) == {
        "shards_with_other_columns": 1,
        "subjects_without_split": 1,
        "subjects_in_another_split": 1,
        "codes_without_metadata": 1,
    }


def test_strict_structure_stops_the_pipeline(tmp_path: Path):
    source, output = tmp_path / "meds", tmp_path / "checked"
    write_meds(source, {"train/0.parquet": _lab(1, 2, 1)})
    run = run_pipeline(
        "event_times_report.yaml", source, output, "event_time_min=1900-01-01", "strict_structure=true",
    )  # fmt: skip
    assert run.returncode != 0
    assert "structure problems: 1 shards not sorted by time" in run.log
    assert not (output / meds.dataset_metadata_filepath).exists()
