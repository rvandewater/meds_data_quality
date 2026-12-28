"""The implausible event times: the per-frame rules, and the `event_times` pipelines over a synthetic MEDS dataset."""

import json
from datetime import datetime as dt
from pathlib import Path

import meds
import polars as pl
import pyarrow.parquet as pq
import pytest
from conftest import run_pipeline, write_meds

from MEDS_data_quality.event_times import TimeWindow, filter_event_times
from MEDS_data_quality.structure import problems


def _events(subject: int, birth: dt) -> pl.DataFrame:
    """One subject's MEDS events (synthetic): static, birth, a placeholder date, a prenatal record, an earlier one,
    a normal event, a visit on the export date and a scheduled one after it, and a death after the export date."""
    rows = [
        (None, "GENDER//F", "person/gender"),
        (birth, "MEDS_BIRTH", "person/birth"),
        (dt(1800, 1, 1), "LOINC//placeholder", "observation/observation"),
        (
            birth.replace(year=birth.year - 1, month=6),
            "LOINC//prenatal",
            "measurement/measurement",
        ),
        (birth.replace(year=birth.year - 2), "LOINC//early", "measurement/measurement"),
        (dt(2020, 5, 1, 12), "LOINC//normal", "measurement/measurement"),
        (dt(2026, 12, 11, 23, 0), "Visit//OP", "visit_occurrence/visit"),
        (dt(2027, 1, 3, 9), "Visit//OP", "visit_occurrence/visit"),
        (dt(2027, 2, 1), "MEDS_DEATH", "death/death"),
    ]
    return pl.DataFrame(
        {
            "subject_id": [subject] * len(rows),
            "time": [r[0] for r in rows],
            "code": [r[1] for r in rows],
            "numeric_value": [None] * len(rows),
            "source_block": [r[2] for r in rows],
        },
        schema_overrides={"time": pl.Datetime("us"), "numeric_value": pl.Float32},
    )


COMMON = ["LOINC//normal", "Visit//OP", "MEDS_DEATH"]


@pytest.mark.parametrize(
    "window, kept, by_group",
    [
        # Subject 1's prenatal record is within the margin; subject 2's (1899) is before event_time_min, the first
        # reason that applies.
        (
            TimeWindow(dt(1900, 1, 1), dt(2026, 12, 11, 23, 59, 59, 999999), True, 300),
            [
                ["GENDER//F", "MEDS_BIRTH", "LOINC//prenatal", *COMMON],
                ["GENDER//F", "MEDS_BIRTH", *COMMON],
            ],
            {
                "measurement": {"before_min": 2, "before_birth": 1},
                "observation": {"before_min": 2},
                "visit_occurrence": {"after_max": 2},
            },
        ),
        # Without a margin the prenatal records go too, and so do the placeholder dates, which are before birth.
        (
            TimeWindow(drop_before_birth=True),
            [["GENDER//F", "MEDS_BIRTH", *COMMON[:1], "Visit//OP", *COMMON[1:]]] * 2,
            {"measurement": {"before_birth": 4}, "observation": {"before_birth": 2}},
        ),
        # With nothing set, nothing is flagged.
        (TimeWindow(), None, {}),
    ],
)
def test_filter_event_times_rules_and_counts(window, kept, by_group):
    df = pl.concat([_events(1, dt(1990, 3, 1)), _events(2, dt(1900, 1, 1))])
    out, counts = filter_event_times(df, window)
    # Static, birth and death events stay whatever their time, and the kept events keep their order and columns.
    if kept is None:
        assert out.equals(df)
    else:
        assert out.columns == df.columns
        assert [
            out.filter(pl.col("subject_id") == s)["code"].to_list() for s in (1, 2)
        ] == kept
    assert counts["by_group"] == by_group
    assert (
        counts["events_dropped"] == counts["events_flagged"] == df.height - out.height
    )
    # Subject 2's 1900 birth year is a placeholder; no subject loses every event.
    assert counts["placeholder_birth_year_subjects"] == 1
    assert counts["subjects_all_events_flagged"] == 0


@pytest.mark.parametrize("action", ["drop", "report"])
def test_event_times_pipeline(tmp_path: Path, action: str):
    """`event_times.yaml` (and its report-only twin) through MEDS-Transforms, into a new, valid MEDS dataset."""
    shards = {
        "train/0.parquet": pl.concat(
            [_events(1, dt(1990, 3, 1)), _events(2, dt(1900, 1, 1))]
        ),
        "held_out/0.parquet": _events(3, dt(1985, 7, 1)),
    }
    source, output = tmp_path / "meds", tmp_path / "checked"
    write_meds(source, shards)
    pipeline = "event_times.yaml" if action == "drop" else "event_times_report.yaml"
    run = run_pipeline(
        pipeline, source, output,
        "event_time_min=1900-01-01", "event_time_max=dataset_version", "drop_events_before_birth=true",
    )  # fmt: skip
    assert run.returncode == 0, run.log

    # A complete, valid MEDS dataset: the same shards, the metadata carried over, every file in its MEDS schema.
    assert sorted(
        p.relative_to(output / "data").as_posix()
        for p in (output / "data").rglob("*.parquet")
    ) == sorted(shards)
    for name in shards:
        meds.DataSchema.validate(pq.read_table(output / "data" / name))
    meds.CodeMetadataSchema.validate(
        pq.read_table(output / meds.code_metadata_filepath)
    )
    assert pq.read_table(output / meds.subject_splits_filepath).equals(
        pq.read_table(source / meds.subject_splits_filepath)
    )
    dataset = json.loads((output / meds.dataset_metadata_filepath).read_text())
    meds.DatasetMetadataSchema.validate(dataset)
    assert {
        k: dataset[k] for k in ("dataset_name", "dataset_version", "etl_name")
    } == json.loads((source / meds.dataset_metadata_filepath).read_text())
    assert "meds_data_quality" not in json.loads(
        (source / meds.dataset_metadata_filepath).read_text()
    )

    after = {name: pl.read_parquet(output / "data" / name) for name in shards}
    if action == "report":
        assert all(after[n].equals(df) for n, df in shards.items())
    else:
        # Without a margin, the prenatal records go too; the visit on the export date stays.
        assert after["held_out/0.parquet"]["code"].to_list() == [
            "GENDER//F",
            "MEDS_BIRTH",
            *COMMON,
        ]
        assert (
            after["train/0.parquet"]["code"].to_list()
            == ["GENDER//F", "MEDS_BIRTH", *COMMON] * 2
        )

    record, structure = dataset["meds_data_quality"]
    assert {k: record[k] for k in ("check", "stage", "action", "shards")} == {
        "check": "event_times",
        "stage": "dq_filter_event_times",
        "action": action,
        "shards": 2,
    }
    assert record["settings"]["event_time_max"] == "2026-12-11T23:59:59.999999"
    assert record["settings"]["event_time_max_from"] == "dataset_version"
    counts = record["counts"]
    assert counts["by_reason"] == {"after_max": 3, "before_birth": 4, "before_min": 5}
    assert counts["by_group"] == {
        "measurement": {"before_birth": 4, "before_min": 2},
        "observation": {"before_min": 3},
        "visit_occurrence": {"after_max": 3},
    }
    assert (counts["events"], counts["events_flagged"]) == (27, 12)
    assert counts["events_dropped"] == (12 if action == "drop" else 0)
    # The deaths after the export date are kept, and counted.
    assert counts["anchors_outside_window"] == {"death_after_max": 3}
    assert structure["check"] == "structure"
    # The fixture's events are out of time order on purpose, until the ones that are too early are dropped.
    assert problems(structure["counts"]) == (
        {} if action == "drop" else {"shards_not_sorted_by_time": 2}
    )
    assert structure["counts"]["untimed_by_prefix"] == {"GENDER": 3}
    assert counts["placeholder_birth_year_subjects"] == 1


def _subject(rows: list[tuple[dt | None, str]], subject: int = 1) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "subject_id": [subject] * len(rows),
            "time": [t for t, _ in rows],
            "code": [c for _, c in rows],
        },
        schema_overrides={"time": pl.Datetime("us")},
    )


def test_events_after_death_keep_the_margin():
    df = _subject(
        [
            (dt(2020, 1, 1), "MEDS_DEATH"),  # a date-only death, at midnight
            (dt(2020, 1, 1, 9), "LAB//same_day"),
            (dt(2020, 1, 2), "LAB//at_the_margin"),
            (dt(2020, 1, 15), "BILL//weeks"),
            (dt(2020, 6, 1), "BILL//months"),
        ]
    )
    kept, counts = filter_event_times(
        df, TimeWindow(drop_after_death=True), group_by=None
    )
    assert kept["code"].to_list() == [
        "MEDS_DEATH",
        "LAB//same_day",
        "LAB//at_the_margin",
    ]
    assert counts["by_reason"] == {"after_death": 2}
    assert counts["after_death_by_delay"] == {
        "up_to_1_day": 2,
        "1_to_30_days": 1,
        "over_60_days": 1,
    }
    assert counts["subjects_with_events_after_death"] == 1


def test_implausible_birth_or_death_does_not_empty_the_subject():
    """A death in 1800 or a birth in 2122 says nothing about the other events."""
    df = _subject(
        [
            (dt(1800, 1, 1), "MEDS_DEATH"),
            (dt(2020, 1, 1), "LAB//x"),
            (dt(2122, 1, 1), "MEDS_BIRTH"),
        ]
    )
    window = TimeWindow(
        dt(1900, 1, 1), dt(2026, 1, 1), drop_before_birth=True, drop_after_death=True
    )
    kept, counts = filter_event_times(df, window)
    assert kept.equals(df)
    assert counts["anchors_outside_window"] == {
        "birth_after_max": 1,
        "death_before_min": 1,
    }


def test_birth_codes_of_the_dataset():
    df = _subject([(dt(1980, 1, 1), "LAB//early"), (dt(1990, 1, 1), "SNOMED/3950001")])
    _, counts = filter_event_times(df, TimeWindow(drop_before_birth=True))
    assert (counts["events_flagged"], counts["subjects_without_birth"]) == (0, 1)
    window = TimeWindow(drop_before_birth=True, birth_codes=("SNOMED/3950001",))
    kept, counts = filter_event_times(df, window)
    assert kept["code"].to_list() == ["SNOMED/3950001"]
    assert counts["subjects_without_birth"] == 0


def test_date_shifted_dataset_is_refused(tmp_path: Path):
    """An export date is no bound for dates shifted into the future: the run stops, without a dataset.json, and can
    be finished with a higher limit."""
    source, output = tmp_path / "meds", tmp_path / "checked"
    shifted = _subject(
        [(dt(2100, 1, 1), "MEDS_BIRTH")] + [(dt(2150, 1, d), "LAB//x") for d in range(1, 9)]
    )  # fmt: skip
    write_meds(source, {"train/0.parquet": shifted})
    args = ("event_times.yaml", source, output, "event_time_max=dataset_version")
    run = run_pipeline(*args)
    assert run.returncode != 0
    assert "dropped 8 of 9 events, more than max_dropped_share (0.5)" in run.log
    assert not (output / meds.dataset_metadata_filepath).exists()
    run = run_pipeline(*args, "max_dropped_share=1")
    assert run.returncode == 0, run.log
    assert (output / meds.dataset_metadata_filepath).is_file()
