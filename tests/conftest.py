"""Synthetic MEDS datasets, and the pipelines run over them."""

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import meds
import polars as pl
import pyarrow.parquet as pq


def write_meds(root: Path, shards: dict[str, pl.DataFrame]) -> None:
    """A synthetic MEDS dataset in `root`, in the MEDS schemas."""
    for name, df in shards.items():
        (root / "data" / name).parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(meds.DataSchema.align(df.to_arrow()), root / "data" / name)
    (root / "metadata").mkdir()
    codes = sorted(set(pl.concat(shards.values())["code"]))
    pq.write_table(
        meds.CodeMetadataSchema.align(
            pl.DataFrame(
                {
                    "code": codes,
                    "description": codes,
                    "parent_codes": [None] * len(codes),
                }
            ).to_arrow()
        ),
        root / meds.code_metadata_filepath,
    )
    splits = [
        (s, name.split("/")[0])
        for name, df in shards.items()
        for s in df["subject_id"].unique()
    ]
    pq.write_table(
        meds.SubjectSplitSchema.align(
            pl.DataFrame(
                splits, schema=["subject_id", "split"], orient="row"
            ).to_arrow()
        ),
        root / meds.subject_splits_filepath,
    )
    (root / meds.dataset_metadata_filepath).write_text(
        json.dumps(
            {
                "dataset_name": "synthetic",
                "dataset_version": "2026-12-11",
                "etl_name": "test",
            }
        )
    )


def run_pipeline(pipeline: str, source: Path, output: Path, *options: str):
    """Run a packaged pipeline with the stage `options`; its `returncode`, and its `log` with stderr."""
    run = subprocess.run(
        [
            "MEDS_transform-pipeline", f"pkg://MEDS_data_quality.pipelines.{pipeline}", "--overrides",
            f"input_dir={source}", f"output_dir={output}", *(f"++stage_cfg.{o}" for o in options),
        ],
        capture_output=True,
        text=True,
        check=False,
    )  # fmt: skip
    log = output / ".logs" / "pipeline.log"
    return SimpleNamespace(
        returncode=run.returncode,
        log=run.stderr + (log.read_text() if log.is_file() else ""),
    )
