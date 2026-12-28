# The result: dropped share and structure

The stage `dq_finalize_metadata`, a metadata stage, ends every pipeline.

Before it writes anything, it checks the result, so a run that fails here leaves an output without a `dataset.json`:

| Option              | Default | What it does                                                                               |
| ------------------- | ------- | ------------------------------------------------------------------------------------------ |
| `max_dropped_share` | `0.5`   | stops when a stage dropped more than this share of the events; `null`: no limit            |
| `check_structure`   | `true`  | checks the structure of the resulting dataset and records it, as `check: structure`        |
| `strict_structure`  | `false` | stops when the structure has a problem, instead of recording it and logging a warning      |

The structure check reads three columns of one shard at a time. These counts are problems when they are not 0:
`shards_with_other_columns` (or types), `shards_with_split_subjects` (a subject's events are not contiguous),
`shards_not_sorted_by_time`, `subjects_in_several_shards`, `subjects_in_several_splits`, `subjects_without_split`,
`subjects_in_another_split` (a shard outside the folder of their split) and `codes_without_metadata` (not in
`codes.parquet`). It also counts the untimed events per code prefix, which only static facts should be.

## When it reports something

- **`codes_without_metadata`**: MEDS requires `codes.parquet` to hold every code of the data, also those without a
  description. A dataset that lists only some can still be read, but `strict_structure=true` refuses it.
- **`shards_not_sorted_by_time`** and **`shards_with_split_subjects`** matter most: readers rely on the order.
- **`max_dropped_share`** usually means a calendar bound on a date-shifted dataset. See
  [Event times](event-times.md).

The check does not see one patient under two subject ids, or events with the same time in an arbitrary order.

## Carrying the metadata over

Copies the input's metadata to the output, merges the per-shard counts of the data quality stages that ran before it
in the pipeline into one record each, and appends those to `dataset.json`. MEDS-Transforms passes only
`codes.parquet` from one metadata stage to the next; when other metadata stages follow (such as suMEDS's), this stage
writes `dataset.json` and the other files to the output's `metadata/` at once, so the last stage's `codes.parquet`
lands beside them and `sumeds_enrich` records its enrichment in the same `dataset.json`.
