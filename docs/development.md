# Development

## Adding a check

1. Write the check over one frame of events as Polars expressions in a module of its own, like
   `meds_data_quality/event_times.py` (rules, counts, and a doctest or two).
2. Add a data stage in `meds_data_quality/stages/` that calls MEDS-Transforms' `map_stage` and writes each shard's
   counts to `record.counts_dir(output_dir, stage)` before the shard, with a `check` name, the `action` and the
   resolved `settings` (see `stages/filter_event_times.py`). `dq_finalize_metadata` merges and records any such
   stage that runs before it. Counts are summed over shards; a check that must see the whole dataset before it
   decides also writes a table per shard and adds a function to `record.FINISH`, which is also where a check
   withholds its small cells (see `stages/report_numeric_placeholders.py`).
3. Register it in `pyproject.toml` under `[project.entry-points."MEDS_transforms.stages"]`, and add a pipeline in
   `meds_data_quality/pipelines/`, ending with `dq_finalize_metadata`.
4. Document it: a page in `docs/checks/` with the options and their defaults, when a flag is wrong, and where it occurs;
   a row in `docs/checks/index.md`; and its problems in `docs/coverage.md`. `tests/test_docs.py` fails for an option that
   is not documented.

## Working on the package

```bash
uv sync
uv run pytest                          # doctests of src/ and the tests, including pipelines run end to end
uv run pre-commit run --all-files
```


The report pipelines are also tested on public MEDS demo datasets, and on a copy of the first with planted
placeholders and events after death, when `MEDS_DQ_PUBLIC_DEMOS` names their folders (separated like `PATH`):

```bash
MEDS_DQ_PUBLIC_DEMOS=/path/to/mimic-iv-demo-meds:/path/to/eicu-demo-meds uv run pytest tests/test_numeric_placeholders.py
```

The documentation is built with [Zensical](https://zensical.org/) from `docs/` and `zensical.toml`:

```bash
uv run --group docs zensical serve            # preview
uv run --group docs zensical build --strict   # as CI does: broken links fail
```

## Release

Releases are tag-driven. Pushing a tag `X.Y.Z` runs `.github/workflows/python-build.yaml`: it checks that the tag
equals the `[project] version`, builds the distributions, publishes them to
[PyPI](https://pypi.org/p/meds-data-quality) with trusted publishing, and creates the GitHub release with Sigstore
signatures. Bump and commit the version before tagging:

```bash
uv version --bump patch  # or minor/major
uv run pytest
uv build --clear
git add pyproject.toml uv.lock
git commit -m "Release $(uv version --short)"
VERSION=$(uv version --short)
git tag -a "$VERSION" -m "Release $VERSION"
git push origin main "$VERSION"
```

The first release, 0.1.0, is already the version in `pyproject.toml`: skip the bump and the commit. Before it, add
a pending trusted publisher on PyPI once (Account settings, Publishing, a GitHub publisher): project name
`meds-data-quality`, owner `rvandewater`, repository name `meds_data_quality`, workflow name `python-build.yaml`,
environment name `pypi`.

## Roadmap

Checks and corrections:

- **Events after death**: counted now (`report_events_after_death`). Still open: dropping them, as the other half
  of OMOP_MEDS's post-check `life`, and counting them by table, which needs a rule for the small cells of a
  breakdown.
- **Duplicate events**: identical `subject_id`, `time`, `code` and values, counted and optionally dropped.
- **Implausible numeric values**: fixed plausible ranges per code (and unit), as opposed to MEDS-Transforms'
  `occlude_outliers`, which occludes values far from a mean fitted on the training split.
- **Placeholder values and dates**: all-nines numbers far above a code's other values are counted now
  (`dq_report_numeric_placeholders`). Still open: nulling them, sentinels that are not large (`-1`, `0`), and the
  share of dates at midnight or on the first of a month or year.
- **Visit end before start**: for datasets with visit start and end codes, the codes given as options.
- **An in-place variant for ETL builds**: a metadata-registered post-stage that rewrites the finished shards, if
  checks inside `meds-extract-run` turn out to be needed.

suMEDS:

- suMEDS summaries and code catalogs could show the `meds_data_quality` record of the dataset they summarise.
- A plausible-range check could take its ranges from suMEDS code statistics (numeric quantiles per code).
- `codes.parquet` could carry per-code counts of the flagged events, next to suMEDS's code metadata.
