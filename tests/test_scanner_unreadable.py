"""scan_path skips a bag or folder it can't read and goes on.

Before: one chmod-000 bag under a folder made scan_path raise
PermissionError from the fingerprint read, so scan, health <dir>,
index-frames <dir> and watch stopped for the whole folder. A chmod-000
subfolder raised on 3.10-3.12 (pathlib's is_file) and was dropped without
a word on 3.13+ (rglob).
"""

from __future__ import annotations

import logging
import os
import sys

import pytest

from resurrector.ingest.scanner import scan, scan_path

# chmod 000 doesn't stop root, and Windows ignores it.
pytestmark = pytest.mark.skipif(
    sys.platform == "win32" or (hasattr(os, "geteuid") and os.geteuid() == 0),
    reason="needs POSIX permissions enforced for this user",
)


@pytest.fixture
def folder(tmp_path):
    """a.mcap, locked.mcap (chmod 000), z.mcap, sub/ (chmod 000) holding a bag, and a ROS 2 dir bag."""
    root = tmp_path / "bags"
    (root / "sub").mkdir(parents=True)
    for name in ("a.mcap", "locked.mcap", "z.mcap", "sub/inner.mcap"):
        (root / name).write_bytes(b"\x89MCAP0\r\n" + name.encode())
    ros2 = root / "run1"
    ros2.mkdir()
    (ros2 / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: sqlite3\n")
    (ros2 / "run1_0.db3").write_bytes(b"sqlite")
    (root / "locked.mcap").chmod(0)
    (root / "sub").chmod(0)
    yield root
    (root / "locked.mcap").chmod(0o644)
    (root / "sub").chmod(0o755)


def test_skips_what_it_cant_read_and_returns_the_rest(folder):
    # Would catch: PermissionError out of scan_path for one bag.
    skipped = []
    found = scan_path(folder, on_error=lambda p, e: skipped.append((p, type(e))))
    assert [f.path.name for f in found] == ["a.mcap", "run1", "z.mcap"]
    assert sorted(skipped) == [(folder / "locked.mcap", PermissionError), (folder / "sub", PermissionError)]


def test_default_logs_a_warning(folder, caplog):
    # Library callers (the dashboard, `from resurrector import scan`) get
    # the readable bags and a warning per skipped path, not an exception.
    with caplog.at_level(logging.WARNING, logger="resurrector.ingest.scanner"):
        found = scan(folder)
    assert len(found) == 3
    messages = [r.getMessage() for r in caplog.records]
    assert any("locked.mcap" in m and "Permission denied" in m for m in messages), messages
    assert any(m.startswith(f"Skipped {folder / 'sub'},") for m in messages), messages


def test_unreadable_bag_given_directly(folder):
    skipped = []
    assert scan_path(folder / "locked.mcap", on_error=lambda p, e: skipped.append(p)) == []
    assert skipped == [folder / "locked.mcap"]


def test_unreadable_ros2_bag_directory(folder):
    # A .db3 bag directory is fingerprinted from its metadata.yaml.
    (folder / "run1" / "metadata.yaml").chmod(0)
    try:
        skipped = []
        found = scan_path(folder, on_error=lambda p, e: skipped.append(p))
    finally:
        (folder / "run1" / "metadata.yaml").chmod(0o644)
    assert [f.path.name for f in found] == ["a.mcap", "z.mcap"]
    assert folder / "run1" in skipped


def test_unreadable_file_in_an_mcap_bag_directory_given_directly(tmp_path):
    # Would catch: one unreadable .mcap of a rosbag2 MCAP-storage directory
    # dropping the directory's other files.
    bag = tmp_path / "run2"
    bag.mkdir()
    (bag / "metadata.yaml").write_text("rosbag2_bagfile_information:\n  storage_identifier: mcap\n")
    for name in ("run2_0.mcap", "run2_1.mcap", "run2_2.mcap"):
        (bag / name).write_bytes(b"x")
    (bag / "run2_1.mcap").chmod(0)
    try:
        skipped = []
        found = scan_path(bag, on_error=lambda p, e: skipped.append(p))
    finally:
        (bag / "run2_1.mcap").chmod(0o644)
    assert [f.path.name for f in found] == ["run2_0.mcap", "run2_2.mcap"]
    assert skipped == [bag / "run2_1.mcap"]


def test_readable_folder_is_unchanged(tmp_path):
    # Control: the walk that replaced rglob finds the same bags, ROS 2
    # directory bags as one entry, nested folders included.
    root = tmp_path / "bags"
    (root / "deep" / "deeper").mkdir(parents=True)
    for name in ("a.mcap", "deep/b.bag", "deep/deeper/c.MCAP", "notes.txt"):
        (root / name).write_bytes(b"x")
    ros2 = root / "deep" / "run1"
    ros2.mkdir()
    (ros2 / "metadata.yaml").write_text("storage_identifier: sqlite3\n")
    (ros2 / "run1_0.db3").write_bytes(b"x")
    found = scan_path(root, on_error=lambda p, e: pytest.fail(f"skipped {p}: {e}"))
    assert sorted(f.path.relative_to(root.resolve()).as_posix() for f in found) == [
        "a.mcap", "deep/b.bag", "deep/deeper/c.MCAP", "deep/run1"]


def test_folder_listable_but_not_enterable_is_reported_once(tmp_path):
    # Would catch: a folder left at r-- by `chmod -R 644` (names listable,
    # entries not) reported as three paths, one a .txt, on 3.10-3.12, and
    # its bag dropped without a word on 3.13+.
    root = tmp_path / "bags"
    (root / "run1").mkdir(parents=True)
    (root / "top.mcap").write_bytes(b"x")
    (root / "run1" / "run1.mcap").write_bytes(b"x")
    (root / "run1" / "notes.txt").write_bytes(b"x")
    (root / "run1").chmod(0o644)
    try:
        skipped = []
        found = scan_path(root, on_error=lambda p, e: skipped.append((p, type(e))))
    finally:
        (root / "run1").chmod(0o755)
    assert [f.path.name for f in found] == ["top.mcap"]
    assert skipped == [(root / "run1", PermissionError)]


def test_tilde_is_expanded(tmp_path, monkeypatch):
    # Would catch: scan("~/recordings"), the docstring's own example,
    # raising FileNotFoundError for a literal "~" folder.
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / "recordings").mkdir()
    (tmp_path / "recordings" / "a.mcap").write_bytes(b"x")
    assert [f.path.name for f in scan("~/recordings")] == ["a.mcap"]
