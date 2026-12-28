# Pipelines

Each pipeline reads the MEDS dataset in `input_dir` and writes a new one to `output_dir`; it never changes the
input. Stage options are given as `++stage_cfg.<option>=<value>` overrides: MEDS-Transforms reads a stage's
settings from the pipeline file itself, and passes these overrides to every stage, which reads only its own options.

**Drop implausible event times** (`event_times.yaml`):

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

**Only count them** (`event_times_report.yaml`, the same options): the output has the same events, and the counts.
With `++stage_cfg.report_events_after_death=true` it also counts the events after death, alone or with the rules above.

**Every check, changing nothing** (`all_checks_report.yaml`): counts events after death and
[placeholder values](checks/numeric-placeholders.md) and checks the structure. It needs no option, also for a
date-shifted dataset; the rules for event times can be added:

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.all_checks_report.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked
```

**Count placeholder numeric values** (`numeric_placeholders_report.yaml`): that check alone.

**Drop them, then normalise units and enrich the codes with suMEDS** (`event_times_sumeds.yaml`): after the two
stages above, `sumeds_normalize_units` gives each unit of `codes.parquet` one UCUM spelling, and `sumeds_enrich` adds
descriptions and parent codes, with the options of `suMEDS-enrich` (`rules`, `offline`, `packs`, `strict`, ...):

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times_sumeds.yaml --overrides \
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
