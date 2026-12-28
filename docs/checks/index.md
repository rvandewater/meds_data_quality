# Checks

| Check | Stage | Changes the data | On by default |
| --- | --- | --- | --- |
| [Event times](event-times.md) | `dq_filter_event_times` | drops the flagged events, or only counts them with `action: report` | no rule is: set at least one |
| [Events after death](event-times.md) | `dq_filter_event_times` | no; only counts | no: `report_events_after_death` |
| [Numeric placeholders](numeric-placeholders.md) | `dq_report_numeric_placeholders` | no; only counts | yes, in its stage |
| [Dropped share](result.md) | `dq_finalize_metadata` | no; stops the run | yes |
| [Structure](result.md) | `dq_finalize_metadata` | no; records, or stops the run with `strict_structure` | yes |

The pipeline `all_checks_report.yaml` runs them all without an option and changes nothing.

Every check follows the same rules:

- The input is never changed; a pipeline writes a new dataset.
- No subject is removed, and static, birth and death events are never dropped.
- What was checked, with which settings and with what result, is written to [the record](../record.md).

[What is not checked](../coverage.md) is as important as what is.
