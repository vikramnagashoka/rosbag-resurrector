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

from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex

WRITE_THEN_DIE = textwrap.dedent("""
    import os, signal, sys
    from resurrector.ingest.indexer import BagIndex
    from resurrector.ingest.parser import parse_bag
    from resurrector.ingest.scanner import scan_path

    index = BagIndex(sys.argv[1])
    scanned = scan_path(sys.argv[2])[0]
    bag_id = index.upsert_bag(scanned, parse_bag(scanned.path).get_metadata())
    index.update_health_score(bag_id, 99)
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
