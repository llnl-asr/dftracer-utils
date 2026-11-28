#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""``LazyFrame.explain`` shows what a plugin file format says about its plan, and
``explain(analyze=True)`` runs the plan and adds the rows and time of each stage,
the filters the format took and the counters it added.

The format is ``tests/plugins/sdk_chunked_format_plugin.cpp``: 4 rows per chunk,
one ``id`` column, an explain hook and a ``chunks`` counter.
"""

from contextlib import contextmanager

import dftracer.utils as dft
from dftracer.utils.plugins import Plugins

from .common import sdk_plugin, sdk_rows_and_index

_PLUGIN, pytestmark = sdk_plugin("sdk_chunked_format_plugin")


@contextmanager
def _scanned(tmp_path):
    """The scan of a fresh 16-row SDK trace and its built index, with the plugin
    registered: the plugin host holds its library until the block ends."""
    rows, index_dir = sdk_rows_and_index(tmp_path, "sdk", "SDKC", 16)
    plugins = Plugins([_PLUGIN])
    try:
        with dft.index.Indexer([str(rows)], index_dir=str(index_dir)) as indexer:
            indexer.build()
        yield dft.scan_file(str(rows), str(index_dir))
    finally:
        del plugins


def test_explain_shows_the_format_lines(tmp_path):
    with _scanned(tmp_path) as scan:
        plan = scan.filter(dft.col("id") > 12).explain()
        assert "file format 'sdk_chunked': chunks=1 of 4 read; rows_per_chunk=4" in plan


def test_explain_analyze_counts_what_the_run_did(tmp_path):
    with _scanned(tmp_path) as scan:
        lf = scan.filter(dft.col("id") > 12)
        text = lf.explain(analyze=True)
        assert "pushed filter 0: no" in text
        assert "scan: rows out 4, time (incl. inputs) " in text
        assert "filter: rows in 4, rows out 4, time (incl. inputs) " in text
        assert "counter sdk_chunked.chunks: 1" in text
        # A plain explain runs nothing and has no run lines.
        assert "analyze:" not in lf.explain()
