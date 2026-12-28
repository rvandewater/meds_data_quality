# Getting started

## Install

```bash
pip install "meds_data_quality @ git+https://github.com/rvandewater/meds_data_quality"
```

It needs Python 3.11 or later and installs MEDS-Transforms 0.7 (the version MEDS-Extract 0.9 uses) and suMEDS 0.6.
The stages are registered in the `MEDS_transforms.stages` entry-point group, so `MEDS_transform-pipeline` and
`MEDS_transform-stage` find them once the package is installed.

## A first run

Any MEDS dataset works; the openly available
[MIMIC-IV demo in MEDS](https://www.physionet.org/content/mimic-iv-demo-meds/) needs no credentials. Its dates are
shifted, so no calendar bound applies. This pipeline changes nothing:

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.all_checks_report.yaml --overrides \
  input_dir=/path/to/mimic-iv-demo-meds output_dir=/tmp/demo_checked \
  ++stage_cfg.drop_events_before_birth=true
```

Then read what was found:

```bash
python -c "import json; print(json.dumps(json.load(open('/tmp/demo_checked/metadata/dataset.json'))['meds_data_quality'], indent=2))"
```

There are three records: `event_times`, with the flagged events and those after death, `numeric_placeholders`, and
`structure`, with what is wrong with the layout of
the dataset. [The record](record.md) explains the fields.

## Choosing the rules

1. **Are the dates real?** If they are shifted or invented, leave `event_time_min` and `event_time_max` unset.
2. **How exact are the births?** If they come from ages, set `birth_margin_days` to the uncertainty.
3. **Which codes mark birth and death?** If not `MEDS_BIRTH` and `MEDS_DEATH`, set `birth_codes` and `death_codes`.
4. **Report first.** Use `event_times_report.yaml`, read the counts per table, then drop.

The [EHR dataset quirks catalogue](https://www.rpvandewater.com/ehr-dataset-quirks/) answers the first three for many
public datasets.
