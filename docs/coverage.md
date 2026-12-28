# Coverage

The [EHR dataset quirks catalogue](https://www.rpvandewater.com/ehr-dataset-quirks/) sorts what is known to go wrong in public EHR datasets into 48 problems. This
page says what this package does about each, as of the catalogue of 2026-12-20. The classification is a judgement
made from the definition of each problem, not a measurement. No problem is covered in full.

## Partly checked

| Problem | What is checked |
| --- | --- |
| [Events outside the stay or after death](https://www.rpvandewater.com/ehr-dataset-quirks/problems/quality/events-outside-stay/) | Events before birth, and events after death (only counted). Not events outside a stay. |
| [Placeholder times (midnight, offset zero)](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/placeholder-timestamps/) | Placeholder dates outside the bounds you set, and placeholder birth years. Not midnight or offset zero. |
| [Known data errors](https://www.rpvandewater.com/ehr-dataset-quirks/problems/quality/known-errors/) | Implausible dates, placeholder numbers and a broken structure. Not other implausible values, duplicates or contradicting records. |
| [Split leakage and patient overlap](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/split/) | A subject in several splits or shards. Not one patient under two subject ids, or overlap between datasets. |
| [Date shifting](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/date-shifted/) | A run that a calendar bound would empty is stopped. Whether dates are shifted is not detected. |
| [Value conventions](https://www.rpvandewater.com/ehr-dataset-quirks/problems/coding/value-conventions/) | Numbers such as 9999999 far above a code's other values (only counted). Not -1, 0 or categories stored as numbers. |

The structure check also covers what the catalogue has no problem for: shards with other columns, subjects that are not
contiguous, events out of time order, and codes missing from `codes.parquet`.

## Visible in a MEDS dataset, not checked

| Problem | What a check could look at |
| --- | --- |
| [Date-only events](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/date-only/) | The share of events at 00:00:00 or 23:59:59, per table. |
| [Simultaneous events and ordering](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/ties-ordering/) | How many events share a time with others, above all with a discharge or death. |
| [Relative time only](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/relative-time/) | Many subjects with the same first time. |
| [Coarse or irregular time resolution](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/resolution/) | Times that fall on whole hours or days. |
| [Events stamped at the end of the stay](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/end-of-stay-timestamp/) | Codes that occur only at the time of a discharge; needs the discharge codes. |
| [De-identification artefacts](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/deid-artefact/) | Discharges on one calendar date. Most other artefacts are not visible. |
| [Definition of patients, admissions and stays](https://www.rpvandewater.com/ehr-dataset-quirks/problems/structure/stay-definition/) | Stays that end before they start or overlap; needs the stay codes. |
| [Mixed units for one item](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/mixed-units/) | Values of one code on two scales. Unit spellings are suMEDS's. |
| [Units missing](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/units/) | Codes with values and no unit; units are suMEDS's. |

## Not something a check here can find

These concern the source, the ETL or the study design. A MEDS dataset alone does not show them, so read the catalogue's
page for your dataset.

- **Information leakage:** [Codes recorded after the fact](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/late-timestamped-codes/); [Outcome information in admission-time or static rows](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/outcome-in-static/); [Label derivable from a code](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/label-in-codes/); [Source and completeness of death information](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/death-source/); [Static fields computed with future information](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/future-info-static/); [Cohort selected on future information](https://www.rpvandewater.com/ehr-dataset-quirks/problems/leakage/cohort-selection/).
- **Time representation:** [Age capping and age representation](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/age-capped/); [Measurement time versus recording time](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/charttime-vs-storetime/); [Time zones and daylight saving](https://www.rpvandewater.com/ehr-dataset-quirks/problems/time/timezone/).
- **Missing data:** [Missing modality](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/modality/); [Table not released or not mapped](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/table/); [Clinical concept absent or not identifiable](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/concept-absent/); [Aggregated or downsampled values](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/sampling-aggregation/); [Censored, binned or clipped values](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/censored-values/); [Informative missingness](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/informative/); [Partial cohort](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/partial-cohort/); [Missing or unreliable links](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/linkage/); [No or limited follow-up after discharge](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/death-followup/); [Dropped or unmapped by the ETL](https://www.rpvandewater.com/ehr-dataset-quirks/problems/missing/etl-dropped/).
- **Coding systems, units and values:** [Local item identifiers](https://www.rpvandewater.com/ehr-dataset-quirks/problems/coding/local-ids/); [ICD versions and national variants](https://www.rpvandewater.com/ehr-dataset-quirks/problems/coding/icd-version-mix/); [Standard vocabularies](https://www.rpvandewater.com/ehr-dataset-quirks/problems/coding/standard-vocab/); [Free text and non-English content used as codes](https://www.rpvandewater.com/ehr-dataset-quirks/problems/coding/free-text/).
- **Data quality:** [Change of source system or practice](https://www.rpvandewater.com/ehr-dataset-quirks/problems/quality/source-system-change/); [Limits of synthetic data](https://www.rpvandewater.com/ehr-dataset-quirks/problems/quality/synthetic-fidelity/); [Documentation disagrees with data or code](https://www.rpvandewater.com/ehr-dataset-quirks/problems/quality/documentation-drift/).
- **ETL particulars:** [Known ETL bug](https://www.rpvandewater.com/ehr-dataset-quirks/problems/etl/known-bug/); [ETL design choice](https://www.rpvandewater.com/ehr-dataset-quirks/problems/etl/design-choice/); [Differences between ETL versions](https://www.rpvandewater.com/ehr-dataset-quirks/problems/etl/version-drift/).
- **MEDS-DEV status:** [MEDS-DEV task support](https://www.rpvandewater.com/ehr-dataset-quirks/problems/meds-dev/task-support/); [MEDS-DEV predicates](https://www.rpvandewater.com/ehr-dataset-quirks/problems/meds-dev/predicates/).
- **Identity and versions:** [Access procedure and obstacles](https://www.rpvandewater.com/ehr-dataset-quirks/problems/identity/access/); [Changes between dataset versions](https://www.rpvandewater.com/ehr-dataset-quirks/problems/identity/version-change/).
