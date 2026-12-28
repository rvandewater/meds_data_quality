# Numeric placeholders

The stage `dq_report_numeric_placeholders`, a data stage, with the pipeline `numeric_placeholders_report.yaml`.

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
  `<output_dir>/<stage>/dq_counts/<shard>.arrow`, and `dq_finalize_metadata` merges the tables, applies the rule
  and records the result. Subjects are added up over shards, which is right when no subject is in two shards.
- MEDS stores `numeric_value` as `Float32`, which holds all-nines numbers of up to seven digits. 99999999 is stored
  as 100000000, and is matched and reported as stored.
- Left out: dropping or nulling the values, placeholders that are not far above the other values (`-1`, `0`,
  `999` for a code with values in the thousands), fractional ones (`999.9`), units, and plausible ranges per code.

## When a flag is wrong

Some flagged values are true. An identifier kept as a number (a bed or a device number) has no size, so 9999
among numbers below 1,000 is listed, and the code's name shows what it is. A reading at the limit of a device or
an assay (9999 mL, an upper limit of quantification) is listed when the other readings stay below a tenth of it,
and is then a capped value rather than a measured one. A true count or amount that happens to be all nines is
listed only if 10 events of 10 subjects have exactly that value and nothing else of the code comes near it.
That is why the stage only reports.

## Example

On the public MIMIC-IV demo (2.2, in MEDS form), where every cell may be listed:

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.numeric_placeholders_report.yaml --overrides \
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

## Where this occurs

NWICU ([NWICU-Q004](https://www.rpvandewater.com/ehr-dataset-quirks/findings/NWICU-Q004/)) and MOVER ([MOVER-Q008](https://www.rpvandewater.com/ehr-dataset-quirks/findings/MOVER-Q008/)) keep Epic's 9999999 as a lab
value. A threshold task then counts those results as abnormal. More under
[value conventions](https://www.rpvandewater.com/ehr-dataset-quirks/problems/coding/value-conventions/).
