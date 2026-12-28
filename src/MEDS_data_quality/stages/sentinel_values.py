"""The `dq_sentinel_values` stage: count, or blank, numbers that stand for "no value" in every data shard.

The rule is that of `MEDS_data_quality.sentinels`; shards and counts are written as `dq_filter_event_times` does.
"""

from __future__ import annotations

from typing import Any

from MEDS_transforms.stages import Stage

from ..sentinels import SENTINEL_ACTIONS, blank_sentinels, resolve_sentinels
from . import check_new_output, map_check, read_options

STAGE_NAME = "dq_sentinel_values"
CHECK = "sentinel_values"
#: The stage's options and defaults. The action has a name of its own, as an override reaches every stage.
DEFAULT_CONFIG: dict[str, Any] = {
    "sentinel_action": "report",
    "sentinel_values": None,
    "sentinel_code_regex": None,
    "group_by": "source_block",
}


def _main(cfg: Any) -> None:
    """Count, or blank, numbers that stand for "no value", in every data shard.

    Options:

    - `sentinel_values`: the numbers, e.g. `[9999999]`. Required.
    - `sentinel_action`: `report` (default) only counts them; `blank` makes their `numeric_value` null. The event and
      its `text_value` stay.
    - `sentinel_code_regex`: only for codes this regular expression is found in, e.g. `^VITAL//`; null: every code.
    - `group_by` (`source_block`): also count by this column, up to its first `/`, as `dq_filter_event_times` does.
    """
    check_new_output(cfg, STAGE_NAME)
    options = read_options(cfg, DEFAULT_CONFIG)
    action, group_by = options["sentinel_action"], options["group_by"]
    if action not in SENTINEL_ACTIONS:
        raise ValueError(
            f"{STAGE_NAME}: sentinel_action must be one of {list(SENTINEL_ACTIONS)}, got {action!r}."
        )
    sentinels = resolve_sentinels(options)

    def compute(df):
        return blank_sentinels(df, sentinels, group_by=group_by, action=action)

    settings = {**sentinels.to_dict(), "group_by": group_by}
    map_check(cfg, CHECK, action, settings, compute)


main = Stage.register(
    main_fn=_main,
    stage_name=STAGE_NAME,
    is_metadata=False,
    default_config=DEFAULT_CONFIG,
)
