# meds_data_quality

Data quality checks, corrections and assurances for any [MEDS](https://github.com/Medical-Event-Data-Standard/meds)
dataset, as [MEDS-Transforms](https://github.com/mmcdermott/MEDS_transforms) stages, with ready-made pipelines that
run over an existing MEDS dataset and write a corrected one, and a record of what was checked in its
`metadata/dataset.json`. It works with [suMEDS](https://github.com/rvandewater/suMEDS): its stages run in the same
pipelines, and both record what they did side by side in `dataset.json`.

The checks read only MEDS columns (`subject_id`, `time`, `code`, ...) and `dataset.json`, so they work for the output
of any ETL. It checks event times, events after death, placeholder numbers
such as 9999999, and the structure of the dataset.

## Install

```bash
pip install "meds_data_quality @ git+https://github.com/rvandewater/meds_data_quality"
```

It needs Python 3.11 or later and installs MEDS-Transforms 0.7 (the version MEDS-Extract 0.9 uses) and suMEDS 0.6.
The stages are registered in the `MEDS_transforms.stages` entry-point group, so `MEDS_transform-pipeline` and
`MEDS_transform-stage` find them once the package is installed.

## Use

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.all_checks_report.yaml --overrides \
  input_dir=/path/to/MEDS output_dir=/path/to/MEDS_checked
```

This writes a copy of the dataset, changes no event, and records what it found under `meds_data_quality` in the copy's
`metadata/dataset.json`. `event_times.yaml` drops events with implausible times, by the rules you set. For a dataset with real
dates, add `++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version`; leave these out when the
dates are shifted.

## Documentation

**<https://www.rpvandewater.com/meds_data_quality/>**, or the sources in [`docs/`](https://github.com/rvandewater/meds_data_quality/tree/main/docs):

- [Getting started](https://www.rpvandewater.com/meds_data_quality/getting-started/) and [pipelines](https://www.rpvandewater.com/meds_data_quality/pipelines/)
- [Checks](https://www.rpvandewater.com/meds_data_quality/checks/), their options, and when a flag is wrong
- [The record](https://www.rpvandewater.com/meds_data_quality/record/) in `dataset.json`
- [Coverage](https://www.rpvandewater.com/meds_data_quality/coverage/): which known EHR data problems are checked, and which are not
- [In an ETL build](https://www.rpvandewater.com/meds_data_quality/etl/) and the [Python API](https://www.rpvandewater.com/meds_data_quality/reference/)
- [Development](https://www.rpvandewater.com/meds_data_quality/development/): adding a check, releasing, the roadmap
