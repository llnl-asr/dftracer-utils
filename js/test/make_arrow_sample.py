# SPDX-License-Identifier: MIT
"""Writes arrow_sample.arrows, one column for each type that the reader knows:
uv run --no-project --with pyarrow python js/test/make_arrow_sample.py"""

from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa

BIG = f"[12345678901234567890, 1e400, {'9' * 310}]"
COLUMNS = {
    "none": pa.array([None, None, None], pa.null()),
    "flag": pa.array([True, None, False]),
    "i8": pa.array([-1, None, 127], pa.int8()),
    "u8": pa.array([1, None, 255], pa.uint8()),
    "i16": pa.array([-1, None, 32767], pa.int16()),
    "u16": pa.array([1, None, 65535], pa.uint16()),
    "i32": pa.array([-1, None, 2**31 - 1], pa.int32()),
    "u32": pa.array([1, None, 2**32 - 1], pa.uint32()),
    "i64": pa.array([-1, None, 2**53 - 1], pa.int64()),
    "u64": pa.array([1, None, 2**64 - 1], pa.uint64()),
    "f16": pa.array([1.5, None, -0.25], pa.float16()),
    "f32": pa.array([1.5, None, -0.25], pa.float32()),
    "f64": pa.array([0.1, None, float("inf")]),
    "ascii": pa.array(["a", None, "bc"]),
    "text": pa.array(["\u00e9", None, "\U0001f600b"], pa.large_string()),
    "bytes": pa.array([b"\x00\xff", None, b""]),
    "two_bytes": pa.array([b"ab", None, b"cd"], pa.binary(2)),
    "decimal": pa.array([Decimal("-1.05"), None, Decimal("12.00")], pa.decimal128(10, 2)),
    "hundreds": pa.array([Decimal(-10500), None, Decimal(0)], pa.decimal128(10, -2)),
    "day": pa.array([date(1970, 1, 2), None, date(1969, 12, 31)]),
    "clock": pa.array([time(0, 0, 1), None, time(1)], pa.time32("s")),
    "when": pa.array([datetime(1970, 1, 1, 0, 0, 1), None, None], pa.timestamp("ms")),
    "length": pa.array([timedelta(seconds=1), None, None], pa.duration("us")),
    "list": pa.array([[1, None], None, []], pa.list_(pa.int64())),
    "big_list": pa.array([["a"], None, ["b", "c"]], pa.large_list(pa.string())),
    "pair": pa.array([[1, 2], None, [3, 4]], pa.list_(pa.int32(), 2)),
    "struct": pa.array([{"x": 1, "y": {"z": "q"}}, None, {"x": None, "y": None}]),
    "map": pa.array([[("k", 1)], None, []], pa.map_(pa.string(), pa.int64())),
    "json": pa.array(['{"a": [1, null]}', None, BIG], pa.json_()),
    "__proto__": pa.array(["own", "own", "own"]),
}

if __name__ == "__main__":
    table = pa.table(COLUMNS)
    with pa.ipc.new_stream(Path(__file__).with_name("arrow_sample.arrows"), table.schema) as out:
        out.write_table(table)
        out.write_table(table.slice(2))
