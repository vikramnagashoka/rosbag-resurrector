"""An index whose first writer was killed before close() opens again.

Would catch: DuckDB 1.5 failing to replay a WAL that both creates the
tables and writes rows ("Failure while replaying WAL file ... no default
database set"), so a first `scan` or `watch` stopped by SIGKILL, or by the
terminal closing, left an index every later command died on.
"""

from __future__ import annotations

import signal
import subprocess
import sys
import textwrap

import pytest

from resurrector.core.dataset import DatasetManager
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path

WRITE_THEN_DIE = textwrap.dedent("""
    import os, signal, sys
    from resurrector.core.dataset import DatasetManager
    from resurrector.ingest.indexer import BagIndex
    from resurrector.ingest.parser import parse_bag
    from resurrector.ingest.scanner import scan_path

    index = BagIndex(sys.argv[1])
    for scanned in scan_path(sys.argv[2]):
        bag_id = index.upsert_bag(scanned, parse_bag(scanned.path).get_metadata())
        index.update_health_score(bag_id, 99)
        index.add_tag(bag_id, "task", "pick")
        index.add_annotation(bag_id, 1, "note")
    datasets = DatasetManager(sys.argv[1])
    datasets.create("before")
    os.kill(os.getpid(), signal.SIGKILL)
""")


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL")
def test_index_killed_before_close_opens_again(tmp_path):
    bag = generate_bag(tmp_path / "b.mcap", BagConfig(duration_sec=0.5))
    db = tmp_path / "index.db"
    proc = subprocess.run([sys.executable, "-c", WRITE_THEN_DIE, str(db), str(bag)],
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == -signal.SIGKILL, proc.stderr
    index = BagIndex(db)
    try:
        assert index.count() == 1
    finally:
        index.close()


@pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL")
@pytest.mark.parametrize("before", [0, 1, 2], ids=["new index", "one bag before", "two bags before"])
def test_an_index_whose_writer_was_killed_takes_new_bags(tmp_path, before):
    # Would catch: DuckDB losing the ID counters of a killed writer, so every bag, tag and dataset
    # after that failed with 'Duplicate key "id: 2"', on every try from then on.
    folder = tmp_path / "bags"
    for name in "abc":
        generate_bag(folder / f"{name}.mcap", BagConfig(duration_sec=0.3))
    db = tmp_path / "index.db"
    for n in range(before):  # each closed as it should be
        index = BagIndex(db)
        bag_id, _ = index_bag(index, scan_path(generate_bag(tmp_path / f"old{n}.mcap", BagConfig(duration_sec=0.3)))[0])
        index.add_tag(bag_id, "task", "old")
        index.add_annotation(bag_id, 1, "old")
        index.close()
        datasets = DatasetManager(db)
        datasets.create(f"old{n}")
        datasets.close()
    proc = subprocess.run([sys.executable, "-c", WRITE_THEN_DIE, str(db), str(folder)],
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == -signal.SIGKILL, proc.stderr
    new = generate_bag(tmp_path / "new.mcap", BagConfig(duration_sec=0.3))
    index = BagIndex(db)
    bag_id, _ = index_bag(index, scan_path(new)[0])
    index.add_tag(bag_id, "task", "place")
    index.add_annotation(bag_id, 1, "new")
    assert bag_id == before + 4 and len(index.get_bag(bag_id)["topics"]) == 6
    index.close()
    datasets = DatasetManager(db)
    datasets.create("after")
    assert {d["name"] for d in datasets.list_datasets()} == {"before", "after", *(f"old{n}" for n in range(before))}
    datasets.close()
