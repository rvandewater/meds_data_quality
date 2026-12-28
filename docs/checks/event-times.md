# Event times

The stage `dq_filter_event_times`, a data stage.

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
| `public_data` | `false` | nothing: must be `true` for a `min_cell` below 10 |
| `group_by`                       | `source_block` | nothing: also counts by this column: the table of a MEDS-Extract `source_block` (all before its last `/`, such as `hosp/admissions`), or any other column up to its first `/` (the prefix of a `code`); a dataset without the column is not grouped; `null`: no grouping |

`birth_codes` (`[MEDS_BIRTH]`) and `death_codes` (`[MEDS_DEATH]`) name the birth and death events of a dataset that
uses other codes, e.g. `'++stage_cfg.birth_codes=[SNOMED/3950001]'`. Without them `before_birth` finds no birth and flags
nothing; `subjects_without_birth` counts the subjects it cannot check.

- **Date-shifted datasets.** Many de-identified datasets move their dates, often into the 2100s. A calendar date is
  no bound for them: leave `event_time_min` and `event_time_max` unset. `dq_finalize_metadata` stops a run that
  dropped more than half of the events.
- A birth or death outside `event_time_min` and `event_time_max` is kept and counted (`anchors_outside_window`). A
  birth after `event_time_max` is not used to flag the subject's other events.
- Every rule is off by default, and the stage stops with an error when none is set.
- Events after death are only counted, never dropped, whatever `action` is, and whether or not another rule flags
  them: `report_events_after_death` follows `report_placeholder_birth_years`, not the rules that `action` applies to.
  A subject's death is its latest death; one before `event_time_min` is not used; a subject without one has no event after death. The count
  is not in `events_flagged`, `by_reason` or `by_group`, so a withheld count cannot be worked out from them.
  Records filed after death (autopsy, billing, results that came back late) are real; a longer margin leaves
  them out.
- Untimed (static) events and the `MEDS_BIRTH` and `MEDS_DEATH` events are never flagged, and subjects are not
  filtered: the splits stay as they are. A subject without such events could lose all of its events;
  `subjects_all_events_flagged` counts those.
- An event that breaks several rules is counted once, under the first of `before_min`, `after_max`, `before_birth`.
- A subject's birth is its earliest `MEDS_BIRTH` time; a subject without one has no event before birth.

Only the columns the rules read are loaded. A shard that keeps all its events is copied byte for byte when it is in the
MEDS data schema already; any other is loaded whole and written anew. A shard's counts are written to
`<output_dir>/<stage>/dq_counts/<shard>.json` before the shard, so every finished shard has its counts.

## When a flag is wrong

- **Births are often estimates.** Many datasets release an age, a band or a year, so `MEDS_BIRTH` can be months or years
  off, and real events then lie before it. Give a `birth_margin_days` that covers the uncertainty.
- **Planned events are not errors.** An appointment or a planned end after the export date is correct in the source;
  it is dropped because it did not happen yet.
- **Relative times.** Some ETLs place every subject at one invented date, so a bound says nothing about their events.

Start with `event_times_report.yaml` and read the counts per table before dropping anything.

## Where this occurs

The EHR dataset quirks catalogue lists datasets under
[placeholder times](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/placeholder-timestamps/),
[events outside the stay or after death](https://www.rpvandewater.com/ehr-dataset-quirks/problems/quality/events-outside-stay/),
[date shifting](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/date-shifted/) and
[age representation](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/age-capped/).
