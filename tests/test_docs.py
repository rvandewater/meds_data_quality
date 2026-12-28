"""The documentation names every stage, option and default, and every pipeline."""

import json
from importlib.resources import files
from pathlib import Path

import pytest

from meds_data_quality.stages import (
    filter_event_times,
    finalize_metadata,
    report_numeric_placeholders,
)

DOCS = Path(__file__).parents[1] / "docs"


@pytest.mark.parametrize(
    "module, page",
    [
        (filter_event_times, "event-times.md"),
        (finalize_metadata, "result.md"),
        (report_numeric_placeholders, "numeric-placeholders.md"),
    ],
)
def test_every_option_is_documented(module, page):
    text = (DOCS / "checks" / page).read_text()
    assert f"`{module.STAGE_NAME}`" in text
    for option, default in module.DEFAULT_CONFIG.items():
        shown = "off" if default is None else default
        shown = shown if isinstance(shown, str) else json.dumps(shown)
        lines = [line for line in text.splitlines() if f"`{option}`" in line]
        assert any(shown.replace('"', "") in line for line in lines), (
            f"{page}: {option} (default {shown}) is not documented."
        )


def test_every_pipeline_is_documented():
    text = (DOCS / "pipelines.md").read_text()
    for fp in files("meds_data_quality.pipelines").iterdir():
        if fp.name.endswith(".yaml"):
            assert f"`{fp.name}`" in text, fp.name
