# In an ETL build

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
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/tmp/omop_meds output_dir=/tmp/omop_meds_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

Give the ETL the export date as `dataset_version` to use `event_time_max=dataset_version`.

An ETL that rewrites its data shards anyway can apply a check in that rewrite, at no extra pass, and leave the same
record as the pipeline. Per shard, `event_times.filter_event_times(df, window)` returns the events kept and the
counts, and `record.write_shard_counts` writes the counts with `event_times.counts_header(window, stage)` before the
shard is swapped in. Once every shard is done, `record.merge_stage_counts` merges them into the run's record, and
`record.append_records(fp, fp, [record], replace=True)` adds it to the build's `dataset.json`; `replace` keeps one
record when the stage runs again. [OMOP_MEDS](https://github.com/rvandewater/OMOP_MEDS) does this in its
`omop_codes_metadata` stage, with the options of `dq_filter_event_times` but `action` and `group_by`.
