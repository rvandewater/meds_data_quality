# meds_data_quality

Data quality checks and corrections for any [MEDS](https://medical-event-data-standard.github.io/) dataset, as
[MEDS-Transforms](https://github.com/mmcdermott/MEDS_transforms) stages. A pipeline reads a dataset, writes a checked
copy, and records what it checked and changed in the copy's `metadata/dataset.json`.

- [Getting started](getting-started.md): install, a first run, choosing the rules
- [Checks](checks/index.md): what each one flags, its options, and when a flag is wrong
- [The record](record.md): what `dataset.json` says afterwards
- [Coverage](coverage.md): which known EHR data problems are checked, and which are not

## What it does not do

- It knows nothing about a dataset beyond its MEDS columns and `dataset.json`. Known particularities of public
  datasets are in the [EHR dataset quirks catalogue](https://www.rpvandewater.com/ehr-dataset-quirks/).
- It does not say that a dataset is fit for a task. A clean record means these checks found nothing.
- Units and code metadata are [suMEDS](https://github.com/rvandewater/suMEDS)'s job; outliers relative to the training
  split are MEDS-Transforms' (`occlude_outliers`); changes between two builds of an ETL are
  [meds_summary_stats](https://github.com/Medical-Event-Data-Standard/meds_summary_stats)'s.
