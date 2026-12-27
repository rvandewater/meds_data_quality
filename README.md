# MEDS-data-quality

Data quality checks, corrections and assurances for any [MEDS](https://github.com/Medical-Event-Data-Standard/meds)
dataset, as [MEDS-Transforms](https://github.com/mmcdermott/MEDS_transforms) stages, with ready-made pipelines that
run over an existing MEDS dataset and write a corrected one, and a record of what was checked in its
`metadata/dataset.json`. It works with [suMEDS](https://github.com/rvandewater/suMEDS): its stages run in the same
pipelines, and both record what they did side by side in `dataset.json`.

The checks read only MEDS columns (`subject_id`, `time`, `code`, ...) and `dataset.json`, so they work for the output
of any ETL. The first check drops events with implausible times, and can count the events after a subject's death;
the second counts numeric values that look like placeholders, such as 9999999 among a lab's results.

## Install

```bash
pip install "MEDS-data-quality @ git+https://github.com/rvandewater/MEDS_data_quality"
```

It needs Python 3.11 or later and installs MEDS-Transforms 0.7 (the version MEDS-Extract 0.9 uses) and suMEDS 0.6.
The stages are registered in the `MEDS_transforms.stages` entry-point group, so `MEDS_transform-pipeline` and
`MEDS_transform-stage` find them once the package is installed.

## Pipelines

Each pipeline reads the MEDS dataset in `input_dir` and writes a new one to `output_dir`; it never changes the
input. Stage options are given as `++stage_cfg.<option>=<value>` overrides: MEDS-Transforms reads a stage's
settings from the pipeline file itself, and passes these overrides to every stage, which reads only its own options.

**Drop implausible event times** (`event_times.yaml`):

```bash
MEDS_transform-pipeline pkg://MEDS_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

**Only count them** (`event_times_report.yaml`, the same options): the output has the same events, and the counts.
With `++stage_cfg.report_events_after_death=true` it also counts the events after death, alone or with the rules
above.

**Count placeholder numeric values** (`numeric_placeholders_report.yaml`): the output has the same events, and the
codes that hold a number such as 9999999 far above all their other values. On the public MIMIC-IV demo (2.2, in
MEDS form), where every cell may be listed:

```bash
MEDS_transform-pipeline pkg://MEDS_data_quality.pipelines.numeric_placeholders_report.yaml --overrides \
  input_dir=/path/to/mimic-iv-demo-meds output_dir=/path/to/checked \
  ++stage_cfg.min_cell=1 ++stage_cfg.public_data=true
```

It finds one code: the urine specific gravity, whose values lie between 1.005 and 1.035, has 999999 twice.

```json
"counts": {
  "by_code": [
    {"code": "ICU_CHART//227471//UNK", "value": 999999, "events": 2, "subjects": 2, "share_of_code_events": 0.025}
  ],
  "codes_flagged": 1,
  "events": 1025796,
  "events_flagged": 2,
  "numeric_events": 409038,
  "withheld": 0
}
```

Without the two last overrides a code is listed only with at least 10 events and 10 subjects, and this one is
counted under `withheld`.

**Drop them, then normalise units and enrich the codes with suMEDS** (`event_times_sumeds.yaml`): after the two
stages above, `sumeds_normalize_units` gives each unit of `codes.parquet` one UCUM spelling, and `sumeds_enrich` adds
descriptions and parent codes, with the options of `suMEDS-enrich` (`rules`, `offline`, `packs`, `strict`, ...):

```bash
MEDS_transform-pipeline pkg://MEDS_data_quality.pipelines.event_times_sumeds.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true ++stage_cfg.rules=MIMIC-IV
```

The output is a complete MEDS dataset: `data/` with the same shards, and `metadata/` with the input's
`codes.parquet`, `subject_splits.parquet` and `dataset.json` (plus any other files), the record appended to
`dataset.json`. Every shard is written in the MEDS data schema. As in any MEDS-Transforms pipeline, `output_dir`
also holds `.logs/`, a folder per intermediate stage (the per-shard counts are in
`dq_filter_event_times/dq_counts/`), and the last data stage's Hydra logs in `data/.logs/`; add
`cleanup_intermediates=true` to the overrides to remove the stage folders after a successful run (the counts are
in `dataset.json` by then). For parallel workers, pass MEDS-Transforms a stage runner file,
`--stage_runner_fp runner.yaml`, holding `parallelize: {n_workers: 4, launcher: joblib}` (the launcher needs
`MEDS-transforms[local_parallelism]`). A run started again skips the stages and shards it already finished.
`codes.parquet` is copied unchanged, even for a code that loses all its events.

## Stages

### `dq_filter_event_times` (data stage)

Drops, or only counts, events with implausible times in every data shard. Real datasets carry times no prediction
should see: placeholder dates far in the past (an observation in 1800, a birth year of 1900) or the future (a visit
in 2122), scheduled appointments and planned ends after the export date, and events before birth.

| Option                           | Default        | Flags (reason)                                                                                                                                                             |
| -------------------------------- | -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `action`                         | `drop`         | `drop` drops the flagged events; `report` only counts them and leaves the data unchanged                                                                                  |
| `event_time_min`                 | off            | timed events before this ISO date or datetime (`before_min`)                                                                                                               |
| `event_time_max`                 | off            | timed events after this ISO datetime, or after the end of this date; `dataset_version` takes `dataset.json`'s `dataset_version`, and is an error if that is not a date (`after_max`) |
| `drop_events_before_birth`       | `false`        | timed events earlier than the subject's `MEDS_BIRTH` minus `birth_margin_days` (`before_birth`)                                                                            |
| `birth_margin_days`              | `0`            | how many days before birth are still kept, e.g. `270` for prenatal records                                                                                                 |
| `report_placeholder_birth_years` | `[1900]`       | nothing: counts the subjects born in these years, or before `event_time_min`'s year                                                                                        |
| `report_events_after_death`      | `false`        | nothing: counts the timed events later than the subject's `MEDS_DEATH` plus `death_margin_days`, and their subjects (`after_death`, `after_death_subjects`)               |
| `death_margin_days`              | `1`            | how many days after death are not counted: a death known by its date only is at midnight, and the records of that day are not after it                                    |
| `min_cell`                       | `10`           | nothing: `after_death` and `after_death_subjects` are recorded as `<10` unless both are at least this; below 10 needs `public_data: true`                                 |
| `group_by`                       | `source_block` | nothing: also counts by this column, up to its first `/` (the table of a MEDS-Extract `source_block`, the prefix of a `code`); a dataset without the column is not grouped; `null`: no grouping |

- Every rule is off by default, and the stage stops with an error when none is set.
- Events after death are only counted, never dropped, whatever `action` is, and whether or not another rule flags
  them: `report_events_after_death` follows `report_placeholder_birth_years`, not the rules that `action` applies to.
  A subject's death is its latest `MEDS_DEATH` time; a subject without one has no event after death. The count
  is not in `events_flagged`, `by_reason` or `by_group`, so a withheld count cannot be worked out from them.
  Records filed after death (autopsy, billing, results that came back late) are real; a longer margin leaves
  them out.
- Untimed (static) events and the `MEDS_BIRTH` and `MEDS_DEATH` events are never flagged, and subjects are not
  filtered: the splits stay as they are. A subject without such events could lose all of its events;
  `subjects_all_events_flagged` counts those.
- An event that breaks several rules is counted once, under the first of `before_min`, `after_max`, `before_birth`.
- A subject's birth is its earliest `MEDS_BIRTH` time; a subject without one has no event before birth.

Each shard is read lazily, flagged with Polars expressions, and collected once to be written, as MEDS-Transforms'
own stages do. Its counts are written to `<output_dir>/<stage>/dq_counts/<shard>.json` before the shard, so every
finished shard has its counts.

### `dq_report_numeric_placeholders` (data stage)

Counts, per code, the numeric values that look like placeholders; it drops and changes nothing. Source systems
write a fixed number where a result is missing, refused or out of range, and an ETL that copies it makes it the
highest value the code ever had: 9999999 among lab results below a thousand.

| Option               | Default | Meaning                                                                                                                                              |
| -------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `placeholder_values` | `[]`    | values that are candidates besides the all-nines numbers                                                                                             |
| `min_nines`          | `4`     | the fewest digits of an all-nines number that make it a candidate, whatever its sign (9999, -99999, ...)                                             |
| `max_other_ratio`    | `0.1`   | a candidate is flagged when the largest absolute value among the code's values that are not candidates is below this share of the candidate's        |
| `min_cell`           | `10`    | a code and value is listed only with this many events and this many subjects                                                                         |
| `public_data`        | `false` | must be `true` for a `min_cell` below 10                                                                                                             |

- A value is a candidate by how it is written; it is flagged by the code's other values. 9999 is flagged for a
  code whose other values stay below 999.9 and not for one whose values reach 1,000, where it may be a true
  reading. A code with no other value at all is flagged. Values of `placeholder_values` are held to the same rule.
- The largest other value of a code may be in another shard than the candidate, so there are two passes: each
  shard writes a table (a row per code and candidate value, and a row per code for its other values) to
  `<output_dir>/<stage>/dq_counts/<shard>.parquet`, and `dq_finalize_metadata` merges the tables, applies the rule
  and records the result. Subjects are added up over shards, which is right when no subject is in two shards.
- MEDS stores `numeric_value` as `Float32`, which holds all-nines numbers of up to seven digits. 99999999 is stored
  as 100000000, and is matched and reported as stored.
- Some flagged values are true. An identifier kept as a number (a bed or a device number) has no size, so 9999
  among numbers below 1,000 is listed, and the code's name shows what it is. A reading at the limit of a device or
  an assay (9999 mL, an upper limit of quantification) is listed when the other readings stay below a tenth of it,
  and is then a capped value rather than a measured one. A true count or amount that happens to be all nines is
  listed only if 10 events of 10 subjects have exactly that value and nothing else of the code comes near it.
  That is why the stage only reports.
- Left out: dropping or nulling the values, placeholders that are not far above the other values (`-1`, `0`,
  `999` for a code with values in the thousands), fractional ones (`999.9`), units, and plausible ranges per code.

### `dq_finalize_metadata` (metadata stage)

Copies the input's metadata to the output, merges the per-shard counts of the data quality stages that ran before it
in the pipeline into one record each, and appends those to `dataset.json`. MEDS-Transforms passes only
`codes.parquet` from one metadata stage to the next; when other metadata stages follow (such as suMEDS's), this stage
writes `dataset.json` and the other files to the output's `metadata/` at once, so the last stage's `codes.parquet`
lands beside them and `sumeds_enrich` records its enrichment in the same `dataset.json`. No options.

## The record

`metadata/dataset.json` gets a list under `meds_data_quality`, one record per data quality stage, in the order they
were applied; a dataset checked again (say, reported, then dropped) keeps the earlier records. Every other key is
kept, as suMEDS does for its `sumeds_enrichment` record: the file is validated as MEDS dataset metadata, written
atomically, and keeps its layout. A record holds aggregate counts only: no subject or time, and no value but a
placeholder value that enough events share. The counts of the time rules (`by_reason`, `by_group`, ...) are exact,
since the record lives with the data; apply your small-cell rules before sharing it on its own. The newer counts
are recorded without their small cells: `after_death` and `after_death_subjects` are `"<10"` unless both are at
least `min_cell` (no events is a small cell too), and a placeholder value is listed only with `min_cell` events and
`min_cell` subjects. The totals `codes_flagged` and `events_flagged` of the placeholder record count the listed
values only, `withheld` says how many flagged code and value pairs are not listed, and a `share_of_code_events`
(of the code's numeric values) is `null` when it would give away a small number of other values. The per-shard
files in `<stage>/dq_counts/` are exact and belong with the data, not in a report; `cleanup_intermediates=true`
removes them.

```json
{
  "dataset_name": "...",
  "dataset_version": "2026-12-11",
  "meds_data_quality": [
    {
      "check": "event_times",
      "stage": "dq_filter_event_times",
      "action": "drop",
      "settings": {
        "event_time_min": "1900-01-01T00:00:00",
        "event_time_max": "2026-12-11T23:59:59.999999",
        "event_time_max_from": "dataset_version",
        "drop_events_before_birth": true,
        "birth_margin_days": 0,
        "report_placeholder_birth_years": [1900],
        "report_events_after_death": false,
        "death_margin_days": 1,
        "group_by": "source_block"
      },
      "counts": {
        "by_group": {
          "measurement": {"before_birth": 4, "before_min": 2},
          "observation": {"before_min": 3},
          "visit_occurrence": {"after_max": 3}
        },
        "by_reason": {"after_max": 3, "before_birth": 4, "before_min": 5},
        "events": 27,
        "events_dropped": 12,
        "events_flagged": 12,
        "placeholder_birth_year_subjects": 1,
        "subjects_all_events_flagged": 0
      },
      "shards": 2,
      "meds_data_quality_version": "0.1.0",
      "recorded_at": "2026-12-18T14:44:05Z"
    }
  ]
}
```

With `action: report`, `events_dropped` is 0 and `events_flagged` says what `drop` would drop.

## In an ETL build

MEDS-Extract 0.9 runs extension stages of a spec's `etl:` block, but only metadata stages after the build:
`etl.post_stages` must be main stages registered with `is_metadata=True`, which edit the finished `metadata/` in
place. `dq_filter_event_times` is a data stage, so `meds-extract-run` rejects it before doing any work:

```text
etl.post_stages stage 'dq_filter_event_times' is a main stage registered with is_metadata=False; post_stages must be
main stages (a function named `main`) registered with is_metadata=True.
```

Run a pipeline on the build's output instead; it writes a corrected copy and leaves the build as it is:

```bash
meds-extract-run spec=OMOP output_dir=/tmp/omop_meds do_download=false input_dir=/path/to/omop_input \
  dataset_version=2026-12-11
MEDS_transform-pipeline pkg://MEDS_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/tmp/omop_meds output_dir=/tmp/omop_meds_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

Give the ETL the export date as `dataset_version` to use `event_time_max=dataset_version`.

## Adding a check

1. Write the check over one frame of events as Polars expressions in a module of its own, like
   `MEDS_data_quality/event_times.py` (rules, counts, and a doctest or two).
2. Add a data stage in `MEDS_data_quality/stages/` that calls MEDS-Transforms' `map_stage` and writes each shard's
   counts to `record.counts_dir(output_dir, stage)` before the shard, with a `check` name, the `action` and the
   resolved `settings` (see `stages/filter_event_times.py`). `dq_finalize_metadata` merges and records any such
   stage that runs before it. Counts are summed over shards; a check that must see the whole dataset before it
   decides also writes a table per shard and adds a function to `record.FINISH`, which is also where a check
   withholds its small cells (see `stages/report_numeric_placeholders.py`).
3. Register it in `pyproject.toml` under `[project.entry-points."MEDS_transforms.stages"]`, and add a pipeline in
   `MEDS_data_quality/pipelines/`, ending with `dq_finalize_metadata`.

## Development

```bash
uv sync
uv run pytest                          # doctests of src/ and the tests, including pipelines run end to end
uv run pre-commit run --all-files
```

The report pipelines are also tested on public MEDS demo datasets, and on a copy of the first with planted
placeholders and events after death, when `MEDS_DQ_PUBLIC_DEMOS` names their folders (separated like `PATH`):

```bash
MEDS_DQ_PUBLIC_DEMOS=/path/to/mimic-iv-demo-meds:/path/to/eicu-demo-meds uv run pytest tests/test_numeric_placeholders.py
```

## Roadmap

Checks and corrections:

- **Events after death**: counted now (`report_events_after_death`). Still open: dropping them, as the other half
  of OMOP_MEDS's post-check `life`, and counting them by table, which needs a rule for the small cells of a
  breakdown.
- **Duplicate events**: identical `subject_id`, `time`, `code` and values, counted and optionally dropped.
- **Implausible numeric values**: fixed plausible ranges per code (and unit), as opposed to MEDS-Transforms'
  `occlude_outliers`, which occludes values far from a mean fitted on the training split.
- **Placeholder values and dates**: all-nines numbers far above a code's other values are counted now
  (`dq_report_numeric_placeholders`). Still open: nulling them, sentinels that are not large (`-1`, `0`), and the
  share of dates at midnight or on the first of a month or year.
- **Visit end before start**: for datasets with visit start and end codes, the codes given as options.
- **Dataset-agnostic checks of OMOP_MEDS's post-check**: shards with the same schema, shards sorted by subject and
  time, no subject in two splits, only static codes untimed, every code in `codes.parquet`. Most are assurances
  (report only) rather than corrections.
- **An in-place variant for ETL builds**: a metadata-registered post-stage that rewrites the finished shards, if
  checks inside `meds-extract-run` turn out to be needed.

suMEDS:

- suMEDS summaries and code catalogs could show the `meds_data_quality` record of the dataset they summarise.
- A plausible-range check could take its ranges from suMEDS code statistics (numeric quantiles per code).
- `codes.parquet` could carry per-code counts of the flagged events, next to suMEDS's code metadata.
