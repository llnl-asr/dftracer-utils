# SPDX-License-Identifier: MIT
"""Typed artifact sample: ty checks this clean and each assert_type holds."""

from pathlib import Path
from typing import Dict, List, Union

import pandas as pd
import polars as pl
from typing_extensions import assert_type

from dftracer.utils import (
    Artifact,
    ArtifactBatch,
    ArtifactItem,
    ArtifactReport,
    DataFrame,
    LazyFrame,
)

run = Artifact(Path("run.dfa"))
Artifact("run.dfa", trusted=True)
frame = DataFrame.from_dict({"a": [1]})

assert_type(run.save("t", frame), None)
run.save("t", frame.lazy(), meta={"filter": "io", "steps": [1, 2]})
run.save("t", pd.DataFrame({"a": [1]}), partition=0)
run.save("t", pl.DataFrame({"a": [1]}), partition=1, num_partitions=4, meta={"rank": 1})
run.save("n", "text")
run.save("b", b"blob")
run.save("b", bytearray(b"blob"), media_type="image/png")
run.save("b", memoryview(b"blob"), media_type="image/png")

assert_type(run.read("t"), Union[DataFrame, str, bytes])
assert_type(run.read_table("t"), DataFrame)
assert_type(run.read_text("n"), str)
assert_type(run.read_bytes("b"), bytes)
assert_type(run.scan("t"), LazyFrame)
assert_type(run.list(), List[ArtifactItem])
assert_type(run.list()[0].partitions, Union[int, None])

with run.batch() as batch:
    assert_type(batch, ArtifactBatch)
    batch.save("t", frame, meta={"a": 1})
    batch.save("b", b"blob", media_type="image/png")
    batch.remove("n")

names: Dict[str, int] = {item.name: item.size for item in run.list()}
run.remove("t")
run.compact()
assert_type(run.verify(), ArtifactReport)
assert_type(run.verify().ok, bool)
assert_type(run.verify().problems, List[str])
