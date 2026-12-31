# SPDX-License-Identifier: MIT
"""Deliberately-wrong typed artifact usage: ty must flag each case below."""

from dftracer.utils import Artifact, DataFrame

run = Artifact("run.dfa")
frame = DataFrame.from_dict({"a": [1]})

run.save("t", frame, media_type="image/png")  # media_type with a table
run.save("n", "text", meta={"a": 1})  # meta with a note
run.save("n", "text", partition=0)  # partition with a note
run.save("n", "text", media_type="text/plain")  # media_type with a note
run.save("b", b"blob", partition=0)  # partition with a blob
run.save("t", frame, num_partitions=4)  # num_partitions without partition
run.save("d", {"a": [1]})  # a dict is no table
with run.batch() as batch:
    batch.save("n", "text", meta={"a": 1})  # meta with a note in a batch
Artifact("run.dfa", True)  # trusted without its name
