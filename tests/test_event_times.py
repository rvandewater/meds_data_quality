"""The implausible event times: the per-frame rules, and the `event_times` pipelines over a synthetic MEDS dataset."""

import json
import subprocess
from datetime import datetime as dt
from pathlib import Path

import meds
import polars as pl
import pyarrow.parquet as pq
import pytest

from MEDS_data_quality.event_times import TimeWindow, filter_event_times
from MEDS_data_quality.record import merge_stage_counts, write_json_atomic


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


def _after_death_events() -> pl.DataFrame:
    """Three subjects: one that died on 10 January 2020 at noon, with records around the death and the margins;
    one without a death; one with two deaths a month apart and a birth after them."""
    death = dt(2020, 1, 10, 12)
    rows = [
        (1, None, "GENDER//F"),
        (1, dt(1950, 1, 1), "MEDS_BIRTH"),
        (1, dt(2020, 1, 9), "LAB//before"),
        (1, death, "MEDS_DEATH"),
        (1, death, "LAB//at_death"),
        (1, dt(2020, 1, 11, 12), "LAB//one_day"),
        (1, dt(2020, 1, 11, 12, 0, 0, 1), "LAB//one_day_and_a_bit"),
        (1, dt(2020, 1, 15, 12), "LAB//five_days"),
        (1, dt(2020, 1, 17, 12), "BILL//seven_days"),
        (1, dt(2020, 1, 17, 13), "BILL//seven_days_and_an_hour"),
        (2, dt(2020, 1, 1), "LAB//no_death"),
        (2, dt(2030, 1, 1), "LAB//no_death"),
        (3, dt(2020, 1, 1), "MEDS_DEATH"),
        (3, dt(2020, 1, 20), "LAB//between_deaths"),
        (3, dt(2020, 2, 1), "MEDS_DEATH"),
        (3, dt(2020, 2, 10), "LAB//after_both"),
        # A birth dated after the death is wrong, but it is the subject's anchor and is not counted.
        (3, dt(2020, 2, 20), "MEDS_BIRTH"),
    ]
    return pl.DataFrame(
        rows,
        schema={"subject_id": pl.Int64, "time": pl.Datetime("us"), "code": pl.String},
        orient="row",
    )


@pytest.mark.parametrize(
    "margin, after_death, subjects",
    [
        # Later than the death plus the margin: exactly one day after is not, a microsecond more is. Of two
        # deaths the later one counts. The deaths themselves, births and untimed events never do.
        (1, 5, 2),
        (0, 6, 2),
        (7, 2, 2),
        (30, 0, 0),
    ],
)
def test_events_after_death_are_counted(margin, after_death, subjects):
    df = _after_death_events()
    window = TimeWindow(report_after_death=True, death_margin_days=margin)
    out, counts = filter_event_times(df, window)
    assert (counts["after_death"], counts["after_death_subjects"]) == (
        after_death,
        subjects,
    )
    # Counted only: nothing is flagged or dropped, with either action.
    assert out.equals(df) and counts["events_flagged"] == counts["events_dropped"] == 0
    assert filter_event_times(df, window, action="report")[1] == counts


def test_events_after_death_are_not_dropped_and_off_by_default():
    df = _after_death_events()
    _, counts = filter_event_times(df, TimeWindow(time_max=dt(2025, 1, 1)))
    assert "after_death" not in counts and "after_death_subjects" not in counts
    # With another rule that drops, the events after death stay, and are counted over all events: the one of
    # 2030 is dropped for its time, and no subject of it has a death.
    window = TimeWindow(time_max=dt(2020, 1, 16), report_after_death=True)
    out, counts = filter_event_times(df, window)
    assert counts["by_reason"] == {"after_max": 5}
    assert (counts["after_death"], counts["after_death_subjects"]) == (5, 2)
    assert "LAB//five_days" in out["code"] and "BILL//seven_days" not in out["code"]


@pytest.mark.parametrize(
    "per_shard, min_cell, recorded",
    [
        ([(6, 5), (6, 5)], 10, (12, 10)),
        ([(6, 5), (6, 4)], 10, ("<10", "<10")),
        ([(5, 5), (4, 5)], 10, ("<10", "<10")),
        ([(0, 0), (0, 0)], 10, ("<10", "<10")),
        ([(6, 5), (6, 4)], 1, (12, 9)),
        ([(0, 0), (0, 0)], 1, (0, 0)),
        ([(15, 12), (15, 12)], 20, (30, 24)),
        ([(15, 12), (4, 7)], 20, ("<20", "<20")),
    ],
)
def test_after_death_small_cells_are_withheld_in_the_record(
    tmp_path: Path, per_shard, min_cell, recorded
):
    """The per-shard counts are exact; the record states them only as a cell of `min_cell` events and subjects."""
    header = {
        "check": "event_times",
        "stage": "dq_filter_event_times",
        "action": "report",
        "settings": {"report_events_after_death": True, "min_cell": min_cell},
    }
    for shard, (events, subjects) in enumerate(per_shard):
        counts = {
            "events": 100,
            "events_flagged": 3,
            "after_death": events,
            "after_death_subjects": subjects,
        }
        write_json_atomic(
            tmp_path / f"train/{shard}.json", {**header, "counts": counts}
        )
    counts = merge_stage_counts(tmp_path)["counts"]
    assert (counts["after_death"], counts["after_death_subjects"]) == recorded
    # The counts of the other rules are recorded as before.
    assert (counts["events"], counts["events_flagged"]) == (200, 6)


def _write_meds(root: Path, shards: dict[str, pl.DataFrame]) -> None:
    """A synthetic MEDS dataset in `root`, in the MEDS schemas."""
    for name, df in shards.items():
        (root / "data" / name).parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(meds.DataSchema.align(df.to_arrow()), root / "data" / name)
    (root / "metadata").mkdir()
    codes = sorted(set(pl.concat(shards.values())["code"]))
    pq.write_table(
        meds.CodeMetadataSchema.align(
            pl.DataFrame(
                {
                    "code": codes,
                    "description": codes,
                    "parent_codes": [None] * len(codes),
                }
            ).to_arrow()
        ),
        root / meds.code_metadata_filepath,
    )
    splits = [
        (s, name.split("/")[0])
        for name, df in shards.items()
        for s in df["subject_id"].unique()
    ]
    pq.write_table(
        meds.SubjectSplitSchema.align(
            pl.DataFrame(
                splits, schema=["subject_id", "split"], orient="row"
            ).to_arrow()
        ),
        root / meds.subject_splits_filepath,
    )
    (root / meds.dataset_metadata_filepath).write_text(
        json.dumps(
            {
                "dataset_name": "synthetic",
                "dataset_version": "2026-12-11",
                "etl_name": "test",
            }
        )
    )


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
    _write_meds(source, shards)
    pipeline = "event_times.yaml" if action == "drop" else "event_times_report.yaml"
    run = subprocess.run(
        [
            "MEDS_transform-pipeline", f"pkg://MEDS_data_quality.pipelines.{pipeline}", "--overrides",
            f"input_dir={source}", f"output_dir={output}",
            "++stage_cfg.event_time_min=1900-01-01", "++stage_cfg.event_time_max=dataset_version",
            "++stage_cfg.drop_events_before_birth=true",
        ],
        capture_output=True,
        text=True,
    )  # fmt: skip
    log = output / ".logs" / "pipeline.log"
    assert run.returncode == 0, run.stderr + (log.read_text() if log.is_file() else "")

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

    [record] = dataset["meds_data_quality"]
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
    assert counts["placeholder_birth_year_subjects"] == 1
