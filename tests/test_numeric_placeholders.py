"""The numeric placeholders: the rule, the small cells, and the report pipelines over a synthetic MEDS dataset with
planted placeholders and events after death. With `MEDS_DQ_PUBLIC_DEMOS` set to the folders of public MEDS demo
datasets (separated like `PATH`), the same is run on them and on a planted copy of the first."""

import json
import os
import shutil
import subprocess
from datetime import datetime as dt
from datetime import timedelta
from pathlib import Path

import meds
import polars as pl
import pyarrow.parquet as pq
import pytest
from conftest import write_meds

from meds_data_quality.numeric_values import (
    count_values,
    flag_placeholders,
    merge_counts,
    placeholder_report,
    report_placeholders,
)

PLACEHOLDER = 9999999
PIPELINES = "pkg://meds_data_quality.pipelines."
DEMOS = [
    Path(p) for p in os.environ.get("MEDS_DQ_PUBLIC_DEMOS", "").split(os.pathsep) if p
]
ALL_CELLS = ["++stage_cfg.min_cell=1", "++stage_cfg.public_data=true"]


def _values(
    rows: list[tuple[int, str, float | None]], dtype=pl.Float32
) -> pl.DataFrame:
    """Events from (subject, code, value) rows."""
    return pl.DataFrame(
        {
            "subject_id": [r[0] for r in rows],
            "code": [r[1] for r in rows],
            "numeric_value": pl.Series(
                [None if r[2] is None else float(r[2]) for r in rows], dtype=pl.Float64
            ).cast(dtype),
        }
    )


def _flagged(df: pl.DataFrame, **options) -> list[tuple[str, float, int, int]]:
    """The code, value, events and subjects that `df` has flagged, every cell listed."""
    report = report_placeholders(df, options, min_cell=1)
    return [
        (r["code"], r["value"], r["events"], r["subjects"]) for r in report["by_code"]
    ]


def test_a_candidate_is_flagged_only_far_above_the_other_values():
    def reach(top):
        return _values([(1, "X", 9999), (2, "X", 12.5), (3, "X", top)])

    # The other values must stay below a tenth of the candidate: 999.9 for 9999.
    assert _flagged(reach(1000)) == []
    assert _flagged(reach(999.5)) == [("X", 9999, 1, 1)]
    assert _flagged(reach(-1000)) == []
    assert _flagged(reach(4999.25), max_other_ratio=0.5) == [("X", 9999, 1, 1)]
    assert _flagged(reach(4999.5), max_other_ratio=0.5) == []
    # A code with nothing but the candidate is flagged; a code without a candidate never is.
    assert _flagged(_values([(1, "X", 9999), (2, "X", 9999), (2, "Y", 50)])) == [
        ("X", 9999, 2, 2)
    ]


def test_which_values_are_candidates():
    rows = [(1, "X", 3.5), (2, "X", 7.0)]

    def flagged(value, **options):
        return _flagged(_values([*rows, (3, "X", value)]), **options)

    # All nines with at least four digits, whatever the sign; not 999, 9998 or 99999.5 unless they are listed.
    assert flagged(9999) == [("X", 9999, 1, 1)]
    assert flagged(-99999) == [("X", -99999, 1, 1)]
    assert flagged(999) == flagged(9998) == flagged(99999.5) == flagged(10000) == []
    assert flagged(999, min_nines=3) == [("X", 999, 1, 1)]
    assert flagged(99999, min_nines=6) == []
    assert flagged(8888, placeholder_values=[8888]) == [("X", 8888, 1, 1)]
    assert flagged(-8888, placeholder_values=[8888]) == []
    # A listed value is held to the same rule: it must be far above the code's other values.
    assert flagged(8, placeholder_values=[8]) == []
    # Float32 stores 99999999 as 100000000, and it is found and reported as stored.
    assert flagged(99999999) == [("X", 100000000, 1, 1)]
    assert _flagged(_values([*rows, (3, "X", 99999999)], pl.Float64)) == [
        ("X", 99999999, 1, 1)
    ]


def test_counts_per_code_and_value():
    df = _values(
        [
            *[(s, "X", PLACEHOLDER) for s in (1, 1, 2, 3)],
            *[(s, "X", 99999) for s in (3, 4)],
            *[
                (s, "X", v)
                for s, v in ((1, 4.0), (5, 6.0), (5, None), (6, float("nan")))
            ],
            (6, "X", float("inf")),
            *[(s, "Y", PLACEHOLDER) for s in (7, 8)],
            (7, "Y", 4000000.0),
            (9, "Z", 100.0),
        ]
    )
    # A code's candidates do not shield one another: both are far above its other values. Events and subjects are
    # those of the code and value; null, NaN and infinite values are no values. Y's own values reach 4,000,000.
    assert _flagged(df) == [("X", 99999, 2, 2), ("X", PLACEHOLDER, 4, 3)]
    flagged = flag_placeholders(count_values(df))
    assert (
        flagged.select("code_events", "other_events", "other_subjects").rows()
        == [(8, 2, 2)] * 2
    )


def test_the_largest_other_value_may_be_in_another_frame():
    planted = _values([(s, "X", PLACEHOLDER) for s in (1, 2, 3)] + [(1, "X", 20.0)])
    low = _values([(4, "X", 80.0), (5, "X", PLACEHOLDER), (5, "Y", PLACEHOLDER)])
    high = _values([(6, "X", 1.5e6), (7, "Y", 3.0)])
    merged = merge_counts([count_values(planted), count_values(low)])
    assert flag_placeholders(merged).select(
        "code", "events", "subjects", "code_events", "other_events", "other_subjects"
    ).rows() == [("X", 4, 4, 6, 2, 2), ("Y", 1, 1, 1, 0, 0)]
    # X's values reach 1,500,000 in the third frame, so 9999999 is not far above them; Y is still flagged.
    merged = merge_counts(count_values(f) for f in (planted, low, high))
    assert flag_placeholders(merged).select("code", "events", "code_events").rows() == [
        ("Y", 1, 2)
    ]


def _row(code, events, subjects, other_events=500, other_subjects=50):
    return {
        "code": code,
        "value": float(PLACEHOLDER),
        "events": events,
        "subjects": subjects,
        "code_events": events + other_events,
        "other_events": other_events,
        "other_subjects": other_subjects,
    }


def test_small_cells_are_withheld_and_not_in_the_totals():
    flagged = pl.DataFrame(
        [
            _row("enough", 30, 12),
            _row("few events", 9, 9),
            _row("few subjects", 30, 9),
            _row("just enough", 10, 10),
            _row("others few events", 40, 20, other_events=9, other_subjects=9),
            _row("others few subjects", 40, 20, other_events=30, other_subjects=9),
            _row("no others", 40, 20, other_events=0, other_subjects=0),
        ]
    )
    report = placeholder_report(flagged, min_cell=10)
    listed = {r["code"]: r for r in report["by_code"]}
    assert sorted(listed) == [
        "enough",
        "just enough",
        "no others",
        "others few events",
        "others few subjects",
    ]
    assert listed["enough"] == {
        "code": "enough",
        "value": PLACEHOLDER,
        "events": 30,
        "subjects": 12,
        "share_of_code_events": round(30 / 530, 4),
    }
    # The totals are those of the listed cells, so the withheld ones cannot be worked out from them.
    assert report["withheld"] == 2
    assert report["codes_flagged"] == 5
    assert report["events_flagged"] == 30 + 10 + 40 * 3
    # A share would give away how many other values the code has; it is withheld when those are a small cell.
    assert [listed[c]["share_of_code_events"] for c in sorted(listed)][2:] == [None] * 3

    everything = placeholder_report(flagged, min_cell=1)
    assert (everything["withheld"], everything["codes_flagged"]) == (0, 7)
    assert everything["events_flagged"] == int(flagged["events"].sum())
    assert all(r["share_of_code_events"] is not None for r in everything["by_code"])


def _synthetic() -> dict[str, pl.DataFrame]:
    """Forty subjects in three shards: a static value, a birth, four results of each of four labs (all below
    900), a result without a number, and for every third subject a death with a record later that day."""
    frames: dict[str, list[pl.DataFrame]] = {}
    for subject in range(1, 41):
        shard = (
            "train/0" if subject <= 20 else "train/1" if subject <= 30 else "held_out/0"
        )
        start = dt(2020, 1, 1) + timedelta(days=subject)
        rows = [(None, "HEIGHT", 150.0 + subject), (dt(1960, 1, 1), "MEDS_BIRTH", None)]
        for visit in range(4):
            for lab in range(4):
                value = float((subject * 7 + visit * 13 + lab * 29) % 890) + 1
                rows.append(
                    (start + timedelta(days=visit), f"LAB//{'ABCD'[lab]}", value)
                )
        rows.append((start + timedelta(days=3, hours=1), "LAB//TEXT", None))
        if subject % 3 == 1:
            death = start + timedelta(days=5)
            rows.append((death, "MEDS_DEATH", None))
            rows.append((death + timedelta(hours=20), "NOTE//DISCHARGE", None))
        frames.setdefault(f"{shard}.parquet", []).append(
            pl.DataFrame(
                {
                    "subject_id": [subject] * len(rows),
                    "time": [r[0] for r in rows],
                    "code": [r[1] for r in rows],
                    "numeric_value": [r[2] for r in rows],
                },
                schema_overrides={
                    "time": pl.Datetime("us"),
                    "numeric_value": pl.Float32,
                },
            )
        )
    return {name: pl.concat(parts) for name, parts in frames.items()}


def _spread(subjects: pl.Series, n: int) -> pl.Series:
    """`n` of the sorted `subjects`, evenly spread, so that they are in several shards."""
    subjects = subjects.unique().sort()
    return subjects.gather_every(max(len(subjects) // n, 1)).head(n)


def _plant(
    shards: dict[str, pl.DataFrame],
) -> tuple[dict[str, pl.DataFrame], list[str]]:
    """`shards` with planted faults, and the three codes used, in order: 30 values of the first over 12 subjects
    and 9 of the second over 9 subjects set to 9999999; 12 values of the third over 12 subjects set to 9999 and
    one more to 1,000; and for 12 subjects that died an event of the first code five days after `MEDS_DEATH`."""
    df = pl.concat(
        [f.with_columns(pl.lit(name).alias("_shard")) for name, f in shards.items()]
    ).with_row_index("_row")
    numeric = df.filter(
        pl.col("numeric_value").is_finite() & pl.col("time").is_not_null()
    )
    # Codes whose values stay far below the planted ones, of enough subjects, in the order of their names.
    eligible = (
        numeric.group_by("code")
        .agg(
            pl.col("subject_id").n_unique().alias("n"),
            pl.col("numeric_value").abs().max().alias("top"),
        )
        .filter((pl.col("n") >= 13) & (pl.col("top") < 900))
        .sort("code")["code"]
    )

    def take(code: str, events: int, subjects: int) -> pl.DataFrame | None:
        """`events` rows of `code` over exactly `subjects` subjects (each subject's first rows first), or None."""
        rows = numeric.filter(pl.col("code") == code)
        chosen = _spread(rows["subject_id"], subjects)
        rows = (
            rows.filter(pl.col("subject_id").is_in(chosen.implode()))
            .with_columns(
                pl.col("_row").rank("ordinal").over("subject_id").alias("_nth")
            )
            .sort("_nth", "subject_id")
            .head(events)
        )
        if rows.height < events or rows["subject_id"].n_unique() != subjects:
            return None
        return rows

    plan = [(30, 12, PLACEHOLDER), (9, 9, PLACEHOLDER), (12, 12, 9999)]
    codes, new_values = [], {}
    for code in eligible:
        if len(codes) == len(plan):
            break
        events, subjects, value = plan[len(codes)]
        if (rows := take(code, events, subjects)) is None:
            continue
        new_values.update(dict.fromkeys(rows["_row"], float(value)))
        if (
            len(codes) == 2
        ):  # a true value of 1,000, for a subject without a planted 9999
            other = numeric.filter(
                (pl.col("code") == code)
                & ~pl.col("subject_id").is_in(rows["subject_id"].implode())
            )
            new_values[other["_row"][-1]] = 1000.0
        codes.append(code)
    assert len(codes) == len(plan), (
        "The dataset has no three codes to plant the faults in."
    )
    planted = df.with_columns(
        pl.col("_row")
        .replace_strict(new_values, default=None, return_dtype=pl.Float32)
        .fill_null(pl.col("numeric_value"))
        .alias("numeric_value")
    )
    deaths = df.filter(pl.col("code") == meds.death_code).unique(
        "subject_id", keep="last"
    )
    late = deaths.filter(
        pl.col("subject_id").is_in(_spread(deaths["subject_id"], 12).implode())
    )
    assert late.height == 12, "The dataset has no twelve subjects with a death."
    late = late.with_columns(
        pl.col("time") + pl.duration(days=5),
        pl.lit(codes[0]).alias("code"),
        pl.lit(None, pl.Float32).alias("numeric_value"),
    )
    planted = pl.concat([planted, late]).sort(
        "subject_id", "time", nulls_last=False, maintain_order=True
    )
    return (
        {
            name: planted.filter(pl.col("_shard") == name).drop("_row", "_shard")
            for name in shards
        },
        codes,
    )


def _run(
    pipeline: str, source: Path, output: Path, *overrides: str
) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            "MEDS_transform-pipeline", f"{PIPELINES}{pipeline}", "--overrides",
            f"input_dir={source}", f"output_dir={output}", *overrides,
        ],
        capture_output=True,
        text=True,
        check=False,
    )  # fmt: skip


def _record(pipeline: str, source: Path, output: Path, *overrides: str) -> dict:
    """Run `pipeline` and return its one new record, after checking that the output's shards are the input's."""
    run = _run(pipeline, source, output, *overrides)
    log = output / ".logs" / "pipeline.log"
    assert run.returncode == 0, run.stderr + (log.read_text() if log.is_file() else "")
    shards = sorted(
        p.relative_to(source / "data") for p in (source / "data").rglob("*.parquet")
    )
    assert shards == sorted(
        p.relative_to(output / "data") for p in (output / "data").rglob("*.parquet")
    )
    for shard in shards:
        given = pl.read_parquet(source / "data" / shard)
        written = pl.read_parquet(output / "data" / shard)
        # The MEDS columns are written first, wherever the input has them.
        assert sorted(written.columns) == sorted(given.columns), shard
        assert written.select(given.columns).equals(given), shard
    before = json.loads((source / meds.dataset_metadata_filepath).read_text())
    after = json.loads((output / meds.dataset_metadata_filepath).read_text())
    meds.DatasetMetadataSchema.validate(after)
    earlier = before.get("meds_data_quality", [])
    assert after["meds_data_quality"][: len(earlier)] == earlier
    record, structure = after["meds_data_quality"][len(earlier) :]
    assert structure["check"] == "structure"
    return record


def _check_planted(
    source: Path, planted: Path, out: Path, base: dict | None = None
) -> tuple[str, str, str]:
    """Both report pipelines over `planted` (`_plant` of the dataset in `source`) find what was planted, on top of
    what `source` holds (`base`: its two records with every cell listed; None: nothing)."""
    shards = {
        p.relative_to(source / "data").as_posix(): pl.read_parquet(p)
        for p in sorted((source / "data").rglob("*.parquet"))
    }
    planted_shards, (first, second, third) = _plant(shards)
    shutil.copytree(source / "metadata", planted / "metadata")
    for name, df in planted_shards.items():
        (planted / "data" / name).parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(meds.DataSchema.align(df.to_arrow()), planted / "data" / name)
    before = {
        (r["code"], r["value"]): r for r in (base["values"]["by_code"] if base else [])
    }
    assert not any(code in (first, second, third) for code, _ in before)

    record = _record("numeric_placeholders_report.yaml", planted, out / "values")
    assert (record["check"], record["action"]) == ("numeric_placeholders", "report")
    assert record["settings"] == {
        "placeholder_values": [],
        "min_nines": 4,
        "max_other_ratio": 0.1,
        "min_cell": 10,
    }
    counts = record["counts"]
    # The first code is reported with its 30 events and 12 subjects, the second is withheld (9 events), and the
    # third is not flagged at all for its 9999: its true values reach 1,000.
    kept = [r for r in before.values() if min(r["events"], r["subjects"]) >= 10]
    [row] = [r for r in counts["by_code"] if r["code"] == first]
    assert {k: row[k] for k in ("value", "events", "subjects")} == {
        "value": PLACEHOLDER,
        "events": 30,
        "subjects": 12,
    }
    all_values = pl.concat(planted_shards.values()).filter(
        (pl.col("code") == first) & pl.col("numeric_value").is_finite()
    )
    others = all_values.filter(pl.col("numeric_value") != PLACEHOLDER)
    # The share is withheld when the code's other values are a small cell themselves.
    shown = min(others.height, others["subject_id"].n_unique()) >= 10
    share = round(30 / all_values.height, 4) if shown else None
    assert row["share_of_code_events"] == share
    assert sorted(r["code"] for r in counts["by_code"]) == sorted(
        [first, *(r["code"] for r in kept)]
    )
    assert counts["withheld"] == 1 + len(before) - len(kept)
    assert counts["codes_flagged"] == 1 + len({r["code"] for r in kept})
    assert counts["events_flagged"] == 30 + sum(r["events"] for r in kept)
    assert counts["events"] == sum(df.height for df in planted_shards.values())

    # With every cell listed (the data are public or synthetic), the second code shows, and the third still not.
    record = _record(
        "numeric_placeholders_report.yaml", planted, out / "values_all", *ALL_CELLS
    )
    listed = {r["code"]: r for r in record["counts"]["by_code"]}
    assert (listed[second]["events"], listed[second]["subjects"]) == (9, 9)
    assert third not in listed and record["counts"]["withheld"] == 0
    assert len(listed) == 2 + len(before)

    record = _record(
        "event_times_report.yaml",
        planted,
        out / "times",
        "++stage_cfg.report_events_after_death=true",
    )
    assert (record["check"], record["action"]) == ("event_times", "report")
    assert (
        record["settings"]["death_margin_days"] == 1
        and record["settings"]["min_cell"] == 10
    )
    counts = record["counts"]
    events, subjects = (
        base["times"][k] if base else 0 for k in ("after_death", "after_death_subjects")
    )
    late = pl.concat(planted_shards.values()).filter(
        pl.col("time")
        > pl.col("time")
        .filter(pl.col("code") == meds.death_code)
        .max()
        .over("subject_id")
        + pl.duration(days=1)
    )
    assert (late.height, late["subject_id"].n_unique()) == (
        events + 12,
        counts["after_death_subjects"],
    )
    assert counts["after_death"] == events + 12
    assert subjects <= counts["after_death_subjects"] <= subjects + 12
    assert (counts["events_flagged"], counts["events_dropped"]) == (0, 0)
    return first, second, third


def test_report_pipelines_find_the_planted_faults(tmp_path: Path):
    source = tmp_path / "meds"
    write_meds(source, _synthetic())
    # The synthetic dataset itself has neither fault: nothing to list, and the empty cell is withheld.
    record = _record(
        "numeric_placeholders_report.yaml", source, tmp_path / "clean_values"
    )
    assert {
        k: record["counts"][k]
        for k in ("by_code", "codes_flagged", "events_flagged", "withheld")
    } == {
        "by_code": [],
        "codes_flagged": 0,
        "events_flagged": 0,
        "withheld": 0,
    }
    assert (
        record["counts"]["events"],
        record["counts"]["numeric_events"],
        record["shards"],
    ) == (788, 680, 3)
    record = _record(
        "event_times_report.yaml",
        source,
        tmp_path / "clean_times",
        "++stage_cfg.report_events_after_death=true",
    )
    assert (
        record["counts"]["after_death"],
        record["counts"]["after_death_subjects"],
    ) == ("<10", "<10")

    first, second, third = _check_planted(source, tmp_path / "planted", tmp_path)
    after = json.loads(
        (tmp_path / "times" / meds.dataset_metadata_filepath).read_text()
    )
    assert after["meds_data_quality"][-2]["counts"]["after_death"] == 12
    assert after["meds_data_quality"][-2]["counts"]["after_death_subjects"] == 12

    # The options reach the rule. With 1,000 listed as a placeholder it no longer shields the 9999 of the third
    # code, and with the other values allowed up to 95% of a candidate it is flagged itself.
    options = [
        "++stage_cfg.placeholder_values=[1000]",
        "++stage_cfg.max_other_ratio=0.95",
        *ALL_CELLS,
    ]
    record = _record(
        "numeric_placeholders_report.yaml",
        tmp_path / "planted",
        tmp_path / "options",
        *options,
    )
    assert record["settings"] == {
        "placeholder_values": [1000.0],
        "min_nines": 4,
        "max_other_ratio": 0.95,
        "min_cell": 1,
    }
    assert [
        (r["code"], r["value"], r["events"], r["subjects"])
        for r in record["counts"]["by_code"]
    ] == [
        (first, PLACEHOLDER, 30, 12),
        (second, PLACEHOLDER, 9, 9),
        (third, 1000, 1, 1),
        (third, 9999, 12, 12),
    ]
    # With seven nines needed, 9999 is a value like any other, far above 1,000.
    record = _record(
        "numeric_placeholders_report.yaml",
        tmp_path / "planted",
        tmp_path / "nines",
        "++stage_cfg.min_nines=7",
        *options,
    )
    assert [r["code"] for r in record["counts"]["by_code"]] == [first, second]


def test_small_cells_need_the_public_data_option(tmp_path: Path):
    source = tmp_path / "meds"
    write_meds(source, _synthetic())
    for pipeline, overrides in (
        ("numeric_placeholders_report.yaml", []),
        ("event_times_report.yaml", ["++stage_cfg.report_events_after_death=true"]),
    ):
        output = tmp_path / pipeline
        run = _run(pipeline, source, output, "++stage_cfg.min_cell=1", *overrides)
        assert run.returncode != 0
        log = output / ".logs" / "pipeline.log"
        assert "public_data=true" in run.stderr + (
            log.read_text() if log.is_file() else ""
        )
        assert not (output / meds.dataset_metadata_filepath).exists()


@pytest.mark.skipif(not DEMOS, reason="MEDS_DQ_PUBLIC_DEMOS is not set")
@pytest.mark.parametrize("demo", DEMOS, ids=lambda p: p.name)
def test_public_demo(demo: Path, tmp_path: Path):
    """Both report pipelines leave every shard of a public demo unchanged and write a record; in a planted copy of
    the first demo they find what was planted on top of what the demo holds."""
    values = _record(
        "numeric_placeholders_report.yaml", demo, tmp_path / "v", *ALL_CELLS
    )
    times = _record(
        "event_times_report.yaml",
        demo,
        tmp_path / "t",
        "++stage_cfg.report_events_after_death=true",
        *ALL_CELLS,
    )
    rows = (
        pl.scan_parquet(demo / "data" / "**" / "*.parquet")
        .select(pl.len())
        .collect()
        .item()
    )
    assert values["counts"]["events"] == times["counts"]["events"] == rows
    assert values["counts"]["withheld"] == 0
    assert (
        times["counts"]["after_death"] >= times["counts"]["after_death_subjects"] >= 0
    )
    if demo == DEMOS[0]:
        base = {"values": values["counts"], "times": times["counts"]}
        _check_planted(demo, tmp_path / "planted", tmp_path, base)


@pytest.mark.parametrize("placeholders_first", [False, True])
def test_the_checks_run_together_in_any_order(tmp_path: Path, placeholders_first):
    """The tables of the placeholder check, in its stage's folder, are not taken for data by the next stage or the
    structure check; also when the last data stage is not the last of the data quality stages."""
    source, output = tmp_path / "meds", tmp_path / "out"
    write_meds(source, _synthetic())
    checks = ["  - dq_filter_event_times:\n      action: report\n      report_events_after_death: true\n",
              "  - dq_report_numeric_placeholders\n"]  # fmt: skip
    if placeholders_first:
        checks.reverse()
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(
        "input_dir: ???\noutput_dir: ???\nstages:\n" + "".join(checks) + "  - dq_finalize_metadata\n"
    )  # fmt: skip
    run = subprocess.run(
        ["MEDS_transform-pipeline", str(pipeline), "--overrides", f"input_dir={source}", f"output_dir={output}"],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    log = output / ".logs" / "pipeline.log"
    assert run.returncode == 0, run.stderr + (log.read_text() if log.is_file() else "")
    shards = {p.relative_to(source / "data") for p in (source / "data").rglob("*.parquet")}  # fmt: skip
    assert {p.relative_to(output / "data") for p in (output / "data").rglob("*.parquet")} == shards  # fmt: skip
    records = json.loads((output / meds.dataset_metadata_filepath).read_text())
    found = {r["check"]: r["counts"] for r in records["meds_data_quality"]}
    assert set(found) == {"event_times", "numeric_placeholders", "structure"}
    events = sum(df.height for df in _synthetic().values())
    assert {c["events"] for c in found.values()} == {events}
