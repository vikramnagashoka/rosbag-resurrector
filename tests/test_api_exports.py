"""Where the dashboard's exports go, and what they say about it.

Catches an export that replaced an older file without a word, a file name
that was ignored, and topics left out with nothing said.
"""

from __future__ import annotations

import polars as pl
import pytest
from fastapi.testclient import TestClient

from resurrector.dashboard.api import app
from resurrector.demo.sample_bag import BagConfig, generate_bag
from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.run_bags import write_run


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
    return TestClient(app, raise_server_exceptions=False)


def _index(*paths) -> list[int]:
    index = BagIndex()
    try:
        return [index_bag(index, scan_path(p)[0])[0] for p in paths]
    finally:
        index.close()


@pytest.fixture
def runs(client, tmp_path):
    return _index(*(write_run(tmp_path / f"run_{n}.mcap", [(i / 10, n * 100.0 + i) for i in range(20)])
                    for n in (1, 2)))


def _trim(client, bag_id, out, start=0, end=1, **more):
    return client.post(f"/api/bags/{bag_id}/trim", json={
        "start_sec": start, "end_sec": end, "topics": ["/signal"], "format": "csv", "output_path": str(out), **more})


def _in_use(r, *words) -> bool:
    detail = r.json()["detail"]
    return r.status_code == 409 and detail["kind"] == "output_in_use" and all(w in detail["message"] for w in words)


def test_a_trim_goes_to_the_file_named_and_asks_before_replacing_it(client, runs, tmp_path):
    out = tmp_path / "first_window.csv"
    assert _trim(client, runs[0], out).json()["output"] == str(out)
    before = out.read_text()
    assert _in_use(_trim(client, runs[0], out, 1, 2), str(out), "there already")
    assert out.read_text() == before
    assert _trim(client, runs[0], out, 1, 2, overwrite=True).status_code == 200
    assert out.read_text() != before
    # The same for a bag file, which was replaced whole.
    out = tmp_path / "clip.mcap"
    assert _trim(client, runs[0], out, format="mcap").status_code == 200
    assert _in_use(_trim(client, runs[1], out, format="mcap"), "there already")


def test_another_bags_export_is_not_replaced_unasked(client, runs, tmp_path):
    def export(bag_id, **more):
        return client.post(f"/api/bags/{bag_id}/export", params={
            "topics": "/signal", "format": "parquet", "output_dir": str(tmp_path / "out"), **more})

    assert export(runs[0]).json()["replaced"] is False
    assert export(runs[0], downsample_hz=1).json()["replaced"] is True  # the same bag again: its own files
    assert _in_use(export(runs[1]), "run_1.mcap", "nothing was written")
    assert pl.read_parquet(tmp_path / "out" / "signal.parquet")["data"][0] == 100
    assert export(runs[1], overwrite=True).status_code == 200
    assert pl.read_parquet(tmp_path / "out" / "signal.parquet")["data"][0] == 200


def test_an_array_you_added_to_a_store_is_not_called_an_old_file(client, runs, tmp_path):
    """The button overwrites the export; the array moves to the new one."""
    pytest.importorskip("zarr")
    out = tmp_path / "out"

    def export(**more):
        return client.post(f"/api/bags/{runs[0]}/export", params={
            "topics": "/signal", "format": "zarr", "output_dir": str(out), **more})

    assert export().status_code == 200
    (out / "signal.zarr" / "label").mkdir()
    (out / "signal.zarr" / "label" / "0").write_text("mine")
    assert _in_use(export(downsample_hz=2), "signal.zarr/label", "or overwrite the export and keep what you added.")
    assert export(downsample_hz=2, overwrite=True).status_code == 200
    assert (out / "signal.zarr" / "label" / "0").read_text() == "mine"


@pytest.mark.parametrize("fmt", ["csv", "mcap"])
def test_a_trim_names_what_it_left_out(client, tmp_path, fmt):
    [bag] = _index(generate_bag(tmp_path / "demo.mcap", BagConfig(duration_sec=2.0)))
    topics = ["/imu/data", "/tf", "/camera/rgb"]
    r = _trim(client, bag, tmp_path / ("clip.mcap" if fmt == "mcap" else "clip"), topics=topics, format=fmt)
    assert r.status_code == 200, r.text
    assert r.json()["skipped_topics"] == [{"topic": "/tf", "reason": "no messages"}]
    left_out = [(f["topic"], f["fields"]) for f in r.json()["fields_left_out"]]
    covariances = ["orientation_covariance", "angular_velocity_covariance", "linear_acceleration_covariance"]
    assert left_out == ([] if fmt == "mcap" else [("/imu/data", covariances), ("/camera/rgb", ["data"])])
    assert all("(the pixels)" in f["note"] for f in r.json()["fields_left_out"] if f["topic"] == "/camera/rgb")


def test_a_trim_of_several_topics_leaves_a_full_export_alone(client, tmp_path):
    # Would catch: out/clip.csv putting imu_data.csv loose in out/, over the
    # full export's 1,000 rows, because no clip.csv was there to ask about.
    [bag] = _index(generate_bag(tmp_path / "demo.mcap", BagConfig(duration_sec=2.0)))
    out, topics = tmp_path / "out", ["/imu/data", "/joint_states"]
    r = client.post(f"/api/bags/{bag}/export", params={
        "topics": ",".join(topics), "format": "csv", "output_dir": str(out)})
    assert r.status_code == 200, r.text
    full = (out / "imu_data.csv").read_text()
    r = _trim(client, bag, out / "clip.csv", topics=topics)
    assert r.json()["output"] == str(out / "clip")
    # The export's own folder, or one with files of the user's own: asks.
    assert _in_use(_trim(client, bag, out, topics=topics), "demo.mcap")
    (tmp_path / "mine").mkdir()
    (tmp_path / "mine" / "imu_data.csv").write_text("typed by hand")
    assert _in_use(_trim(client, bag, tmp_path / "mine", topics=topics), "already holds imu_data.csv")
    r = client.post(f"/api/bags/{bag}/export", params={"format": "csv", "output_dir": str(tmp_path / "mine")})
    assert _in_use(r, "already holds imu_data.csv")
    assert (tmp_path / "mine" / "imu_data.csv").read_text() == "typed by hand"
    assert (out / "imu_data.csv").read_text() == full
    assert _trim(client, bag, out, topics=topics, overwrite=True).status_code == 200


def test_a_bag_that_is_gone_is_not_called_a_folder_problem(client, runs, tmp_path):
    (tmp_path / "run_1.mcap").unlink()
    export = client.post(f"/api/bags/{runs[0]}/export", params={"output_dir": str(tmp_path / "out")})
    for r in (export, _trim(client, runs[0], tmp_path / "x.csv")):
        assert r.status_code == 404 and r.json()["detail"].startswith("This bag's file is gone"), r.text


def test_another_bag_of_the_same_name_is_another_bag(client, tmp_path):
    # Would catch: run_b/run.mcap exported over run_a/run.mcap's files without
    # asking, because the folder's record knew only the file name.
    first, second = _index(*(write_run(tmp_path / f"run_{n}" / "run.mcap", [(i / 10, v + i) for i in range(20)])
                             for n, v in (("a", 100.0), ("b", 200.0))))
    out = tmp_path / "out"

    def export(bag_id):
        return client.post(f"/api/bags/{bag_id}/export", params={"topics": "/signal", "output_dir": str(out)})

    assert export(first).status_code == 200
    assert export(first).status_code == 200  # again: its own files
    assert _in_use(export(second), "another run.mcap")
    assert pl.read_parquet(out / "signal.parquet")["data"][0] == 100
    # What tells them apart isn't where they are: the folder may be shared.
    assert "run_a" not in (out / ".resurrector-export.json").read_text()


@pytest.mark.parametrize("route", ["export", "trim", "dataset"])
def test_a_format_that_takes_fewer_messages_says_so(client, runs, tmp_path, monkeypatch, route):
    """Would catch: "Something went wrong in the dashboard (LargeTopicError)"."""
    monkeypatch.setattr("resurrector.core.export.NUMPY_HARD_CAP", 10)
    if route == "export":
        r = client.post(f"/api/bags/{runs[0]}/export", params={"format": "numpy", "output_dir": str(tmp_path / "out")})
    elif route == "trim":
        r = _trim(client, runs[0], tmp_path / "out", end=2, format="numpy")
    else:
        client.post("/api/datasets", json={"name": "d"})
        def add(version):
            return client.post("/api/datasets/d/versions", json={
                "version": version, "bag_refs": [{"path": str(tmp_path / "run_1.mcap")}], "export_format": "numpy"})
        refused = add("0")   # its export could only fail
        assert refused.status_code == 413 and "at most 10 rows" in refused.json()["detail"], refused.text
        with monkeypatch.context() as m:
            m.setattr("resurrector.core.export.NUMPY_HARD_CAP", 100)
            assert add("1").status_code == 200
        r = client.post("/api/datasets/d/versions/1/export", json={"output_dir": str(tmp_path / "out")})
    assert r.status_code == 413 and "at most 10 rows" in r.json()["detail"], r.text
    assert "parquet" in r.json()["detail"]
    assert not list(tmp_path.glob("out/**/*.npz"))


@pytest.mark.parametrize("raised", ["SyncBufferExceededError", "SyncOutOfOrderError", "SyncSchemaDriftError"])
def test_why_topics_cannot_be_aligned_reaches_the_page(client, runs, tmp_path, monkeypatch, raised):
    """The synced view said it; an export of the same topics was "Something went wrong"."""
    from resurrector.core import exceptions
    from resurrector.core.bag_frame import BagFrame

    kind = getattr(exceptions, raised)

    def sync(self, *args, **kwargs):
        error = kind.__new__(kind)
        Exception.__init__(error, "/signal is why")
        raise error

    monkeypatch.setattr(BagFrame, "sync", sync)
    monkeypatch.setattr("resurrector.core.export.Exporter.export", sync)
    for r in (client.get(f"/api/bags/{runs[0]}/sync", params={"topics": "/signal"}),
              client.post(f"/api/bags/{runs[0]}/export", params={"sync": True, "output_dir": str(tmp_path / "out")})):
        assert r.status_code == 422 and "/signal is why" in r.json()["detail"], r.text


@pytest.mark.parametrize("route", ["export", "dataset"])
@pytest.mark.parametrize("name", ["run_1.mcap", "notes.txt"])
def test_an_output_folder_that_is_a_file(client, runs, tmp_path, route, name):
    """Would catch: "Can't open run_1.mcap: not a directory" and a 500 for an export into the bag itself."""
    (tmp_path / "notes.txt").write_text("mine")
    before = (tmp_path / name).read_bytes()
    if route == "export":
        r = client.post(f"/api/bags/{runs[0]}/export", params={"output_dir": str(tmp_path / name)})
    else:
        r = client.post("/api/datasets/d/versions/1/export", json={"output_dir": str(tmp_path / name)})
    assert r.status_code == 400 and "is a file. Choose a folder" in r.json()["detail"], r.text
    assert (tmp_path / name).read_bytes() == before


@pytest.mark.parametrize("value", ["false", "no", 0, 1, []])
def test_overwrite_is_true_or_false(client, runs, tmp_path, value):
    """Would catch: a file replaced by a request that said "overwrite": "false"."""
    out = tmp_path / "mine.csv"
    out.write_text("mine")
    trimmed = _trim(client, runs[0], out, overwrite=value)
    client.post("/api/datasets", json={"name": "d"})
    client.post("/api/datasets/d/versions", json={"version": "1", "bag_refs": [{"path": str(tmp_path / "run_1.mcap")}]})
    exported = client.post("/api/datasets/d/versions/1/export", json={"output_dir": str(tmp_path / "o"), "overwrite": value})
    for r in (trimmed, exported):
        assert r.status_code == 400 and "'overwrite' must be true or false" in r.json()["detail"], r.text
    assert out.read_text() == "mine"


def test_an_export_aligns_with_the_method_that_was_picked(client, tmp_path):
    """Would catch: "interpolate" picked in the dialog, and the nearest values in the file."""
    from tests.fixtures.run_bags import T0
    from mcap_ros2.writer import Writer

    path = tmp_path / "two.mcap"
    with open(path, "wb") as f:
        w = Writer(f)
        schema = w.register_msgdef("std_msgs/msg/Float64", "float64 data")
        for ms in range(0, 1000, 10):
            if ms % 100 == 0:
                w.write_message("/slow", schema, {"data": float(ms)}, T0 + ms * 10**6, T0)
            w.write_message("/fast", schema, {"data": float(ms)}, T0 + ms * 10**6, T0)
        w.finish()
    [bag] = _index(path)

    def at_40_ms(**more):
        out = tmp_path / str(more.get("sync_method"))
        r = client.post(f"/api/bags/{bag}/export", params={"sync": True, "output_dir": str(out), **more})
        assert r.status_code == 200, r.text
        return pl.read_parquet(out / "synced.parquet")["slow__data"][4]

    assert at_40_ms() == 0
    assert at_40_ms(sync_method="interpolate") == pytest.approx(40)
    r = client.post(f"/api/bags/{bag}/export", params={"sync": True, "sync_method": "linear", "output_dir": str(tmp_path / "x")})
    assert r.status_code == 400 and "sample_and_hold" in r.json()["detail"]


@pytest.mark.parametrize("roots", ["not set", "set"])
def test_the_pages_own_suggestions_can_be_written(client, tmp_path, monkeypatch, roots):
    """RESURRECTOR_ALLOWED_ROOTS replaces the default folders. Would catch: "Open in Jupyter", the
    export dialogs' ./export/<bag> and the Datasets page's ./datasets all refused once it is set."""
    bags = tmp_path / "bags"
    (tmp_path / "start").mkdir()
    bags.mkdir()
    monkeypatch.chdir(tmp_path / "start")
    if roots == "set":
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(bags))
    else:
        monkeypatch.delenv("RESURRECTOR_ALLOWED_ROOTS")
    bag_id, = _index(write_run(bags / "run.mcap", [(i / 10, float(i)) for i in range(20)]))
    paths = client.get("/api/system/paths").json()
    assert paths["output_base"] == ("." if roots == "not set" else str(bags.resolve()))

    r = _trim(client, bag_id, f"{paths['jupyter_folder']}/{bag_id}_signal.parquet", format="parquet")
    assert r.status_code == 200, r.text
    assert pl.read_parquet(r.json()["output"]).height > 0
    r = client.post(f"/api/bags/{bag_id}/export", params={"output_dir": f"{paths['output_base']}/export/run"})
    assert r.status_code == 200, r.text
    client.post("/api/datasets", json={"name": "d"})
    client.post("/api/datasets/d/versions", json={"version": "1", "bag_refs": [{"path": str(bags / "run.mcap")}]})
    r = client.post("/api/datasets/d/versions/1/export", json={"output_dir": f"{paths['output_base']}/datasets"})
    assert r.status_code == 200, r.text


def test_the_jupyter_folder_opens_nothing_else(client, tmp_path, monkeypatch):
    bags = tmp_path / "bags"
    bags.mkdir()
    monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(bags))
    bag_id, = _index(write_run(bags / "run.mcap", [(i / 10, float(i)) for i in range(20)]))
    jupyter = tmp_path / "state" / "jupyter"
    jupyter.mkdir(parents=True)
    (tmp_path / "outside").mkdir()
    (jupyter / "link").symlink_to(tmp_path / "outside")
    for out in (jupyter.parent / "x.csv", jupyter / ".." / "x.csv", jupyter / "link" / "x.csv", f"{jupyter}2/x.csv"):
        assert _trim(client, bag_id, out).status_code in (400, 403), out
    # An export or a scan has no business there.
    assert client.post(f"/api/bags/{bag_id}/export", params={"output_dir": str(jupyter)}).status_code == 403
    assert not list((tmp_path / "outside").iterdir())
