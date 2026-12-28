# The record

`metadata/dataset.json` gets a list under `meds_data_quality`, one record per data quality stage, in the order they
were applied; a dataset checked again (say, reported, then dropped) keeps the earlier records. Every other key is
kept, as suMEDS does for its `sumeds_enrichment` record: the file is validated as MEDS dataset metadata, written
atomically, and keeps its layout. A record holds aggregate counts only: no subject, time or value. They are exact,
since the record lives with the data; apply your small-cell rules before sharing it on its own.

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
        "birth_codes": ["MEDS_BIRTH"],
        "death_codes": ["MEDS_DEATH"],
        "report_placeholder_birth_years": [1900],
        "group_by": "source_block"
      },
      "counts": {
        "anchors_outside_window": {"death_after_max": 3},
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
        "subjects": 3,
        "subjects_all_events_flagged": 0,
        "subjects_without_birth": 0
      },
      "shards": 2,
      "meds_data_quality_version": "0.1.0",
      "recorded_at": "2026-12-18T14:44:05Z"
    }
  ]
}
```

A second record, with `check: structure`, follows it. With `action: report`, `events_dropped` is 0 and `events_flagged` says what `drop` would drop.

## Privacy

A record holds aggregate counts, table names and code prefixes, and no subject, time or value. The counts are **exact**,
and can be small: `"before_birth": 4` is a statement about four events. The record travels with the dataset, whose users
can count the same. Before you copy it elsewhere, such as a paper, an issue or a log, apply the small-cell rule of your
data use agreement.
