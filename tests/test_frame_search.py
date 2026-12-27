"""Frame search without the CLIP model: which frames are indexed, how results
are grouped and told, and what the CLI and dashboard say.

A stand-in for CLIP scores a frame by the colours in it, on CLIP's own scale:
every frame gets some score for every query, and a frame that shows what was
asked for gets a clearly higher one. The tests with the real model are in
test_vision.py.
"""

from __future__ import annotations

import asyncio
import json
import socket
import subprocess
import sys
import threading
import time
import types

import duckdb
import httpx
import numpy as np
import pytest
from typer.testing import CliRunner

import resurrector.core.vision as vision
from resurrector.cli.main import app as cli
from resurrector.core.bag_frame import BagFrame
from resurrector.core.exceptions import ClipModelError
from resurrector.core.vision import FrameSampler, FrameSearchEngine
from resurrector.ingest import indexer
from resurrector.ingest.indexer import BagIndex
from resurrector.ingest.parser import parse_bag
from resurrector.ingest.scanner import scan_path
from tests.test_images import T0, raw_msg, write_images

SIZE = 96
COLOURS = {"red": (230, 20, 20), "blue": (20, 20, 230)}


class ColourClip:
    """CLIPEmbedder's interface. "red" and "blue" are the things it knows."""

    built = 0

    def __init__(self, *args, **kwargs):
        type(self).built += 1

    def embed_images_batch(self, images, batch_size=32):
        out = np.zeros((len(images), 512), np.float32)
        out[:, 0] = 1.0
        for i, img in enumerate(images):
            for k, rgb in enumerate(COLOURS.values(), 1):
                out[i, k] = 2.0 * bool((np.abs(img.astype(int) - rgb).max(axis=-1) < 10).any())
        return out

    def embed_text(self, text):
        q = np.zeros(512, np.float32)
        q[0], q[1 + list(COLOURS).index(text)] = 0.4, 1.0
        return q


def camera(seconds: float, hz: float, shown=(), px: int = 14) -> list[bytes]:
    """A still room. ``shown`` is (colour, from, to) in seconds: a square of
    ``px`` pixels (2% of the picture by default) in view for that long."""
    room = np.random.default_rng(3).integers(90, 130, (SIZE, SIZE, 3), np.uint8)
    msgs = []
    for i in range(int(seconds * hz)):
        a = room.copy()
        for colour, t0, t1 in shown:
            if t0 <= i / hz < t1:
                a[40:40 + px, 60:60 + px] = COLOURS[colour]
        msgs.append(raw_msg("rgb8", a.tobytes(), SIZE * 3, h=SIZE, w=SIZE))
    return msgs


@pytest.fixture
def bag(tmp_path):
    """20 s from two fixed cameras; a small red sign is in /front's view from 8 to 11 s."""
    return write_images(tmp_path / "bag.mcap", {
        "/front": camera(20, 10, [("red", 8, 11)]),
        "/rear": camera(20, 10),
    })


def add_to_index(index: BagIndex, path) -> int:
    return index.upsert_bag(scan_path(path)[0], parse_bag(path).get_metadata())


@pytest.fixture
def index(tmp_path):
    index = BagIndex(tmp_path / "index.db")
    yield index
    index.close()


def seconds(rows) -> list[float]:
    return [round((r[0] - T0) / 1e9, 3) for r in rows]


class TestWhichFrames:
    def kept(self, tmp_path, msgs, hz=10.0, **options):
        path = write_images(tmp_path / "cam.mcap", {"/cam": msgs}, hz=hz)
        return seconds(FrameSampler(**options).sample(BagFrame(path)["/cam"]))

    def test_a_small_object_on_a_fixed_camera(self, tmp_path):
        """Would catch: one frame kept of the whole recording, because the change was
        averaged over the picture (and so nothing to find)."""
        kept = self.kept(tmp_path, camera(20, 10, [("red", 8.3, 11.0)]))
        in_view = [t for t in kept if 8.3 <= t < 11.0]
        assert in_view[0] <= 8.5 and in_view[-1] >= 10.7

    def test_a_still_scene_keeps_a_frame_a_second_and_its_end(self, tmp_path):
        kept = self.kept(tmp_path, camera(10, 10))
        assert max(np.diff(kept)) <= 1.0 and len(kept) <= 12
        assert kept[0] == 0.0 and kept[-1] >= 9.7

    def test_samples_at_the_asked_rate(self, tmp_path):
        """Would catch: 5 Hz becoming 4 Hz on a 12 Hz camera, each frame's lateness added to the next."""
        kept = self.kept(tmp_path, camera(10, 12), hz=12, enable_change_detection=False)
        assert len(kept) == 50

    def test_only_sampled_frames_are_decoded(self, tmp_path, monkeypatch):
        decoded = []
        real = vision._decode
        monkeypatch.setattr(vision, "_decode", lambda msg: decoded.append(1) or real(msg))
        self.kept(tmp_path, camera(10, 30), hz=30, target_hz=2.0)
        assert len(decoded) == 20

    def test_frame_index_counts_damaged_frames(self, tmp_path):
        """Would catch: a result opening an earlier frame than the one that matched, by the
        number of damaged frames before it."""
        msgs = camera(2, 10)
        msgs[3] = msgs[3][:60]
        path = write_images(tmp_path / "cam.mcap", {"/cam": msgs})
        sampler = FrameSampler(target_hz=10, enable_change_detection=False)
        frames = list(sampler.sample(BagFrame(path)["/cam"]))
        assert [f[1] for f in frames] == [i for i in range(20) if i != 3]
        assert (sampler.sampled, sampler.damaged) == (19, 1)

    @pytest.mark.parametrize("hz", [0, -1, float("nan")])
    def test_a_rate_of_zero_is_refused(self, hz):
        with pytest.raises(ValueError, match="more than 0"):
            FrameSampler(target_hz=hz)


class TestIndexing:
    def test_every_camera_then_only_what_is_missing(self, bag, index):
        """Would catch: only the first image topic indexed, and the others never:
        the next run said the bag was done."""
        bag_id = add_to_index(index, bag)
        engine = FrameSearchEngine(index, ColourClip())
        [rear] = engine.index_topics(bag_id, bag, topic="/rear")
        front, again = sorted(engine.index_topics(bag_id, bag), key=lambda r: r.topic)
        assert front.topic == "/front" and front.indexed > 20 and front.existing == 0
        assert (again.topic, again.indexed, again.existing) == ("/rear", 0, rear.indexed)
        assert index.frame_embedding_counts() == {bag_id: {"/front": front.indexed, "/rear": rear.indexed}}

    @pytest.mark.parametrize("stop", [RuntimeError, KeyboardInterrupt])
    def test_force_keeps_the_old_embeddings_until_the_new_are_ready(self, bag, index, stop):
        """Would catch: --force deleting first, so an error or Ctrl+C left nothing to search."""
        bag_id = add_to_index(index, bag)
        before = FrameSearchEngine(index, ColourClip()).index_bag(bag_id, bag, topic="/front")

        class Stops(ColourClip):
            batches = 0

            def embed_images_batch(self, images, batch_size=32):
                self.batches += 1
                if self.batches == 3:
                    raise stop("no")
                return super().embed_images_batch(images)

        with pytest.raises(stop):
            FrameSearchEngine(index, Stops()).index_bag(bag_id, bag, topic="/front", force=True, batch_size=4)
        assert index.count_frame_embeddings(bag_id, "/front") == before
        fewer = FrameSearchEngine(index, ColourClip()).index_bag(
            bag_id, bag, topic="/front", force=True, sample_hz=0.5)
        assert fewer < before and index.count_frame_embeddings(bag_id) == fewer

    def test_bad_options_are_refused_before_anything_changes(self, bag, index):
        bag_id = add_to_index(index, bag)
        engine = FrameSearchEngine(index, ColourClip())
        n = engine.index_bag(bag_id, bag)
        for bad in ({"sample_hz": 0}, {"batch_size": 0}, {"topic": "/nope"}):
            with pytest.raises(ValueError):
                engine.index_bag(bag_id, bag, force=True, **bad)
        assert index.count_frame_embeddings(bag_id) == n

    def test_why_a_camera_has_no_frames(self, tmp_path, index):
        """Would catch: a bare 0, the same for an empty camera, one it can't read and one already done."""
        path = write_images(tmp_path / "odd.mcap", {
            "/empty": [], "/nv21": [raw_msg("nv21", b"\0" * 6912, SIZE)], "/cut": [camera(1, 1)[0][:60]]})
        results = FrameSearchEngine(index, ColourClip()).index_topics(add_to_index(index, path), path)
        why = {r.topic: r.reason for r in results}
        assert why["/empty"] == "it has no messages"
        assert "nv21" in why["/nv21"]
        assert why["/cut"] == "none of its 1 frames can be decoded"

    def test_a_changed_file_drops_the_old_recordings_frames(self, bag, index):
        """Would catch: a new recording under an old name found by what the old one showed."""
        bag_id = add_to_index(index, bag)
        FrameSearchEngine(index, ColourClip()).index_bag(bag_id, bag)
        assert add_to_index(index, bag) == bag_id and index.count_frame_embeddings(bag_id) > 0
        write_images(bag, {"/front": camera(5, 10)})
        assert add_to_index(index, bag) == bag_id and index.count_frame_embeddings(bag_id) == 0


class TestSearch:
    @pytest.fixture
    def engine(self, bag, index):
        engine = FrameSearchEngine(index, ColourClip())
        engine.index_bag(add_to_index(index, bag), bag)
        return engine

    def test_time_in_the_bag_and_how_many_matched(self, engine):
        """Would catch: results that only gave epoch seconds, and a count that was the
        number shown."""
        best = engine.search("red", top_k=2)
        assert len(best) == 2 and best.total > 40  # every frame clears 0.15, as with CLIP
        assert best[0].topic == "/front" and 8 <= best[0].offset_sec < 11
        assert best[0].timestamp_ns == T0 + round(best[0].offset_sec * 1e9)
        close = engine.search("red", top_k=2, min_similarity=0.8)
        assert len(close) == 2 and close.total == sum(8 <= r.offset_sec < 11 for r in engine.search("red", top_k=100)
                                                      if r.topic == "/front")
        assert engine.search("red", min_similarity=0.999).total == 0

    @pytest.mark.parametrize("top_k", [1, 2, 5, 50])
    def test_a_clip_is_the_same_whatever_top_k_is(self, engine, top_k):
        """Would catch: clips made from the top_k * 5 best frames, so their ends moved with
        top_k; and one clip over the whole recording, since every frame clears 0.15."""
        clip = engine.search_temporal("red", top_k=top_k)[0]
        assert clip.topic == "/front"
        assert (clip.start_offset_sec, clip.end_offset_sec) == (8.0, pytest.approx(10.8, abs=0.11))
        assert clip.frame_count >= 3
        assert clip.start_timestamp_ns <= clip.peak_timestamp_ns <= clip.end_timestamp_ns
        assert clip.peak_frame_index == round((clip.peak_timestamp_ns - T0) / 1e8)

    def test_a_pause_splits_clips(self, tmp_path, index):
        path = write_images(tmp_path / "twice.mcap", {
            "/cam": camera(20, 10, [("red", 2, 4), ("red", 5.5, 7), ("red", 14, 16)])})
        engine = FrameSearchEngine(index, ColourClip())
        engine.index_bag(add_to_index(index, path), path)

        def clips(**options):
            found = engine.search_temporal("red", **options)
            assert found.total == len(found)
            return sorted((round(c.start_offset_sec), round(c.end_offset_sec)) for c in found)

        assert clips() == [(2, 7), (14, 16)]
        assert clips(clip_duration_sec=1.0) == [(2, 4), (6, 7), (14, 16)]
        assert engine.search_temporal("red", clip_duration_sec=1.0, top_k=1).total == 3

    def test_an_index_with_wide_spacing_still_gives_clips(self, index, bag):
        """Embeddings one per 5 s (a low --sample-hz) are neighbours, not a clip each."""
        bag_id = add_to_index(index, bag)
        clip = ColourClip()
        red = clip.embed_images_batch([np.full((4, 4, 3), COLOURS["red"], np.uint8)])[0]
        times = [T0 + i * 5_000_000_000 for i in range(4)]
        index.upsert_frame_embeddings(bag_id, "/front", times, [0, 50, 100, 150], [red.tolist()] * 4)
        [found] = FrameSearchEngine(index, clip).search_temporal("red")
        assert (found.start_offset_sec, found.end_offset_sec, found.frame_count) == (0, 15, 4)

    def test_saved_results_say_what_was_not_saved(self, engine, bag, tmp_path):
        """Would catch: "Saved 2 results" with an empty folder after the bag was moved."""
        frames, out = engine.search("red", top_k=2), tmp_path / "out"
        vision.save_search_results(frames, "red", out)
        [first, _] = json.loads((out / "results.json").read_text())["results"]
        assert (out / first["saved_file"]).stat().st_size > 0 and "error" not in first
        assert (first["offset_sec"], first["timestamp_ns"]) == (frames[0].offset_sec, frames[0].timestamp_ns)
        bag.unlink()
        vision.save_search_results(frames, "red", out, overwrite=True)
        for entry in json.loads((out / "results.json").read_text())["results"]:
            assert entry["saved_file"] is None and "bag.mcap" in entry["error"]

    @pytest.mark.parametrize("listed", [True, False], ids=["this version's", "0.9.0's"])
    def test_a_second_search_is_not_mixed_with_the_first(self, engine, tmp_path, listed):
        """Would catch: the pictures of two searches in one folder, with a results.json that lists one."""
        from resurrector.core.exceptions import EarlierExportError

        many, one, out = engine.search("red", top_k=3), engine.search("red", top_k=1), tmp_path / "out"
        vision.save_search_results(many, "a red box", out)
        (out / "notes.txt").write_text("mine")
        if not listed:
            (out / ".resurrector-export.json").unlink()
        files = {p.name: p.read_bytes() for p in out.iterdir()}
        with pytest.raises(EarlierExportError, match="another search"):
            vision.save_search_results(one, "a person", out)
        assert {p.name: p.read_bytes() for p in out.iterdir()} == files
        vision.save_search_results(one, "a person", out, overwrite=True)
        entries = json.loads((out / "results.json").read_text())["results"]
        assert sorted(p.name for p in out.glob("*.jpg")) == [e["saved_file"] for e in entries] and len(entries) == 1
        assert (out / "notes.txt").read_text() == "mine"

    def test_a_results_json_of_yours_stays(self, engine, tmp_path):
        """Would catch: --save into a project folder replacing its results.json."""
        from resurrector.core.exceptions import EarlierExportError

        (tmp_path / "results.json").write_text('{"accuracy": 0.9}')
        with pytest.raises(EarlierExportError):
            vision.save_search_results(engine.search("red", top_k=1), "red", tmp_path)
        assert (tmp_path / "results.json").read_text() == '{"accuracy": 0.9}'


class TestModel:
    @pytest.fixture
    def loads(self, monkeypatch):
        """Stands in for sentence_transformers; returns what each load was asked for."""
        asked = []

        class SentenceTransformer:
            error: Exception | None = None

            def __init__(self, name, device=None, local_files_only=False):
                asked.append("cache" if local_files_only else "download")
                if self.error:
                    raise self.error

        monkeypatch.setitem(sys.modules, "sentence_transformers",
                            types.SimpleNamespace(SentenceTransformer=SentenceTransformer))
        monkeypatch.setattr(vision, "_hub_answers", lambda: True)
        return asked, SentenceTransformer

    def test_a_cached_model_needs_no_internet(self, loads):
        """Would catch: a downloaded model that won't load on a robot without internet,
        because the hub is asked about it first."""
        vision.CLIPEmbedder()._ensure_loaded()
        assert loads[0] == ["cache"]

    def test_no_model_and_no_internet(self, loads):
        """Would catch: a page of httpx or huggingface_hub traceback."""
        loads[1].error = OSError("We couldn't connect to 'https://huggingface.co'")
        with pytest.raises(ClipModelError) as e:
            vision.CLIPEmbedder()._ensure_loaded()
        assert loads[0] == ["cache", "download"]
        assert "600 MB" in str(e.value) and "Connect to the internet" in str(e.value)
        assert "huggingface.co'" not in str(e.value) and "\n" not in str(e.value)

    def test_a_hub_that_never_answers_is_asked_for_nothing(self, loads, monkeypatch):
        """Would catch: 15 minutes of retries, file by file, behind a firewall that drops packets."""
        loads[1].error = OSError("not in the cache")
        monkeypatch.setattr(vision, "_hub_answers", lambda: False)
        with pytest.raises(ClipModelError, match="Connect to the internet"):
            vision.CLIPEmbedder()._ensure_loaded()
        assert loads[0] == ["cache"]

    @pytest.mark.parametrize("hub, answers", [("silent", False), ("an error", True), ("nobody there", True), ("offline", True)])
    def test_whether_the_hub_says_anything(self, monkeypatch, hub, answers):
        with socket.create_server(("127.0.0.1", 0)) as server:
            def refuse():
                conn, _ = server.accept()
                conn.recv(1000)
                conn.sendall(b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n")
                conn.close()

            if hub == "an error":
                threading.Thread(target=refuse, daemon=True).start()
            port = server.getsockname()[1] if hub != "nobody there" else 1
            monkeypatch.setitem(sys.modules, "huggingface_hub", types.SimpleNamespace(constants=types.SimpleNamespace(
                HF_HUB_OFFLINE=hub == "offline", ENDPOINT=f"http://127.0.0.1:{port}")))
            began = time.monotonic()
            assert vision._hub_answers(within_sec=0.5) == answers
            assert time.monotonic() - began < 5

    def test_one_model_is_kept_between_searches_then_let_go(self, monkeypatch):
        """Would catch: the model loaded again for every dashboard search (2 s and 600 MB
        each), several at once, or held for good after one search."""
        monkeypatch.setattr(vision, "_shared", None)
        monkeypatch.setattr(vision, "CLIPEmbedder", ColourClip)
        ColourClip.built, inside, most = 0, [], []

        def use():
            with vision.shared_embedder(idle_sec=0.3):
                inside.append(1)
                most.append(len(inside))
                time.sleep(0.01)
                inside.pop()

        threads = [threading.Thread(target=use) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert ColourClip.built == 1 and max(most) == 1
        deadline = time.monotonic() + 10
        while vision._shared is not None and time.monotonic() < deadline:
            time.sleep(0.02)
        assert vision._shared is None
        use()
        assert ColourClip.built == 2


class TestCommands:
    @pytest.fixture
    def run(self, tmp_path, monkeypatch):
        monkeypatch.setattr(vision, "CLIPEmbedder", ColourClip)

        def run(*args, exit_code=0):
            result = CliRunner().invoke(cli, [str(a) for a in (*args, "--db", tmp_path / "index.db")],
                                        env={"COLUMNS": "200"})
            assert result.exit_code == exit_code, result.output
            assert "Traceback" not in result.output
            return result
        return run

    def test_index_frames_says_what_happened_to_each_camera(self, run, bag):
        run("scan", bag)
        out = run("index-frames", bag).stdout
        assert "bag.mcap /front: " in out and "bag.mcap /rear: " in out
        assert "looked the same as the ones before them" in out
        out = run("index-frames", bag).stdout
        assert out.count("already indexed (") == 2 and "Add --force to index it again" in out
        assert "Indexed 0" not in out

    @pytest.mark.parametrize("interrupt", [KeyboardInterrupt, duckdb.InterruptException])
    def test_ctrl_c_stops_and_says_what_is_done(self, run, tmp_path, monkeypatch, interrupt):
        """Would catch: DuckDB's own exception for Ctrl+C taken for a fault in one bag, and
        the command going on to the next."""
        (tmp_path / "bags").mkdir()
        for name in "abc":
            write_images(tmp_path / "bags" / f"{name}.mcap",
                         {"/cam": camera(0.1, 10)})
        run("scan", tmp_path / "bags")
        write, calls = indexer._insert_embeddings, []

        def stop_at_b(*args, **kwargs):
            calls.append(1)
            if len(calls) == 2:
                raise interrupt("INTERRUPT Error: Interrupted!")
            return write(*args, **kwargs)

        monkeypatch.setattr(indexer, "_insert_embeddings", stop_at_b)
        result = run("index-frames", tmp_path / "bags", exit_code=130)
        assert "Stopped. Indexed 1 frames from 1 of 3 bag(s); run it again for the rest." in result.output
        assert "Error" not in result.output and len(calls) == 2

    def test_bags_with_nothing_to_index(self, run, tmp_path):
        """Would catch: exit 0 and "Indexed 0 frames" for a camera that recorded nothing."""
        path = write_images(tmp_path / "empty.mcap", {"/cam": []})
        run("scan", path)
        assert "/cam: 0 frames indexed: it has no messages" in run("index-frames", path, exit_code=1).stdout
        path = write_images(tmp_path / "none.mcap", {})
        run("scan", path)
        assert "none.mcap: no image topics, nothing to index" in run("index-frames", path).stdout

    def test_damaged_frames_name_their_bag(self, run, tmp_path, caplog):
        cut = raw_msg("rgb8", b"\0" * 10, SIZE * 3, h=SIZE, w=SIZE)
        (tmp_path / "bags").mkdir()
        for name in "ab":
            write_images(tmp_path / "bags" / f"{name}.mcap", {"/cam": [*camera(0.2, 10), cut]})
        run("scan", tmp_path / "bags")
        run("index-frames", tmp_path / "bags", "--sample-hz", 10)
        for name in "ab":
            assert f"{name}.mcap: 1 frame(s) on /cam couldn't be decoded and were skipped." in caplog.messages

    def test_a_bad_rate_leaves_the_index_alone(self, run, bag, tmp_path):
        """Would catch: --force --sample-hz 0 deleting the embeddings, then dividing by zero."""
        run("scan", bag)
        run("index-frames", bag)
        err = run("index-frames", bag, "--force", "--sample-hz", 0, exit_code=1).stderr
        assert err.strip() == "--sample-hz must be more than 0, not 0. The default is 5."
        index = BagIndex(tmp_path / "index.db")
        assert index.count_frame_embeddings() > 0
        index.close()

    def test_the_index_is_free_while_clip_runs(self, run, bag, tmp_path, monkeypatch):
        """Would catch: the dashboard and every other command locked out for the minutes
        index-frames takes (DuckDB: one process at a time)."""
        opened = []

        class Checks(ColourClip):
            def embed_images_batch(self, images, batch_size=32):
                code = "import duckdb, sys; duckdb.connect(sys.argv[1]).execute('SELECT count(*) FROM bags')"
                opened.append(subprocess.run([sys.executable, "-c", code, str(tmp_path / "index.db")],
                                             capture_output=True).returncode)
                return super().embed_images_batch(images)

        run("scan", bag)
        monkeypatch.setattr(vision, "CLIPEmbedder", Checks)
        run("index-frames", bag)
        assert opened == [0, 0]

    def test_search_frames(self, run, bag, tmp_path):
        run("scan", bag)
        run("index-frames", bag)
        out = run("search-frames", "red", "-k", 2).stdout
        assert "Time in bag" in out and "bag.mcap" in out and "/front" in out
        assert "The best 2 of " in out and "--top-k" in out
        out = run("search-frames", "red", "--clips", "-k", 1).stdout
        assert "8.0" in out and "10." in out
        out = run("search-frames", "red", "-k", 2, "--save", tmp_path / "out").stdout
        assert "Saved 2 of 2 frames" in out
        bag.unlink()
        result = run("search-frames", "red", "-k", 2, "--save", tmp_path / "out", exit_code=1)
        assert "Saved 0 of 2 frames" in result.output

    def test_no_model_and_no_internet(self, run, bag, monkeypatch):
        class Offline(ColourClip):
            def embed_images_batch(self, images, batch_size=32):
                raise ClipModelError("clip-ViT-B-32")

        run("scan", bag)
        monkeypatch.setattr(vision, "CLIPEmbedder", Offline)
        err = run("index-frames", bag, exit_code=1).stderr
        assert err.startswith("The CLIP model clip-ViT-B-32 (about 600 MB) isn't on this machine")


class TestDashboard:
    @pytest.fixture
    def db(self, tmp_path, monkeypatch, bag):
        db = tmp_path / "index.db"
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", str(tmp_path))
        monkeypatch.setattr(vision, "CLIPEmbedder", ColourClip)
        monkeypatch.setattr(vision, "_shared", None)
        monkeypatch.setattr("resurrector.dashboard.api._index_no_wait_until", 0.0)
        index = BagIndex(db)
        bag_id = add_to_index(index, bag)
        FrameSearchEngine(index, ColourClip()).index_bag(bag_id, bag, topic="/front")
        index.close()
        return db

    @pytest.fixture
    def get(self, db):
        from fastapi.testclient import TestClient

        from resurrector.dashboard.api import app
        return TestClient(app).get

    def test_frames_and_clips(self, get):
        body = get("/api/search/frames", params={"q": "red", "top_k": 2, "min_similarity": 0.8}).json()
        assert len(body["results"]) == 2 < body["total"]
        r = body["results"][0]
        assert (r["bag_name"], r["topic"]) == ("bag.mcap", "/front") and 8 <= r["offset_sec"] < 11
        assert r["timestamp_ns"] == T0 + round(r["offset_sec"] * 1e9)
        assert get(r["thumbnail_url"]).status_code == 200
        body = get("/api/search/frames", params={"q": "red", "clips": True}).json()
        [c] = body["results"]
        assert body["total"] == 1 and c["start_offset_sec"] == 8.0 and c["end_offset_sec"] < 11
        assert get(c["thumbnail_url"]).status_code == 200

    def test_a_partly_indexed_bag_is_still_to_do(self, get):
        """Would catch: a bag with one camera of two indexed listed as done, so a search
        that can't see the other camera looks complete."""
        status = get("/api/search/index-status").json()
        assert [b["missing_topics"] for b in status["unindexed_bags"]] == [["/rear"]]
        assert len(status["indexed_bags"]) == 1
        bag_id = status["indexed_bags"][0]["bag_id"]
        assert get(f"/api/bags/{bag_id}/frame-index-status").json()["topics_missing"] == ["/rear"]

    def test_model_not_downloaded(self, get, monkeypatch):
        """Would catch: a 500 "Internal Server Error" for a machine without internet."""
        class Offline(ColourClip):
            def embed_text(self, text):
                raise ClipModelError("clip-ViT-B-32")

        monkeypatch.setattr(vision, "CLIPEmbedder", Offline)
        r = get("/api/search/frames", params={"q": "red"})
        assert r.status_code == 503 and r.json()["detail"]["kind"] == "clip_model_unavailable"
        assert "Connect to the internet" in r.json()["detail"]["message"]

    def test_a_slow_search_doesnt_hold_up_other_requests(self, db, monkeypatch):
        """Would catch: every page frozen while the first search loads CLIP."""
        from resurrector.dashboard.api import app

        started, other_done = threading.Event(), threading.Event()

        class Slow(ColourClip):
            def embed_text(self, text):
                started.set()
                assert other_done.wait(20), "the other request had to wait for the search"
                return super().embed_text(text)

        monkeypatch.setattr(vision, "CLIPEmbedder", Slow)

        async def both():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://127.0.0.1") as c:
                search = asyncio.create_task(c.get("/api/search/frames", params={"q": "red"}))
                while not started.is_set():
                    await asyncio.sleep(0.01)
                bags = await c.get("/api/bags")
                other_done.set()
                return bags.status_code, (await search).status_code

        assert asyncio.run(both()) == (200, 200)

    @pytest.mark.skipif(sys.platform == "win32", reason="the PID comes from DuckDB on POSIX")
    def test_an_index_in_use_is_named_and_a_brief_hold_is_waited_out(self, get, db):
        """Would catch: 500s on every page while another command has the index, even for
        the moment `index-frames` stores a camera."""
        def hold(sec):
            p = subprocess.Popen([sys.executable, "-c",
                                  "import duckdb, sys, time; c = duckdb.connect(sys.argv[1]); print('ready', flush=True); "
                                  "time.sleep(float(sys.argv[2]))", str(db), str(sec)], stdout=subprocess.PIPE, text=True)
            assert p.stdout.readline().strip() == "ready"
            return p

        with hold(0.7):
            assert get("/api/bags").status_code == 200
        with hold(60) as holder:
            try:
                for path in ("/api/bags", "/api/datasets", "/api/search/index-status", "/api/search/frames?q=red"):
                    r = get(path)
                    assert r.status_code == 503, path
                    detail = r.json()["detail"]
                    assert detail["kind"] == "index_busy" and f"(PID {holder.pid})" in detail["message"]
            finally:
                holder.kill()

    def test_a_search_term_it_cant_read(self, get):
        """Would catch: 500 for health:abc in the Library's search box."""
        for path in ("/api/bags?search=health:abc", "/api/search?q=health:abc"):
            r = get(path)
            assert r.status_code == 400 and "health:abc" in r.json()["detail"]
            # Would catch: a mistyped filter answered with "No bags match".
            r = get(path.replace("health:abc", "heath:>80"))
            assert r.status_code == 400
            assert r.json()["detail"] == "Unknown filter 'heath' in 'heath:>80'. Use topic, health, after, before or tag."
        for path_text in ("C:\\bags", "/bags/12:30.mcap", "run_12:30.mcap", "2026-01-01T12:30"):
            assert get("/api/bags", params={"search": path_text}).json() == []
        assert get("/api/bags", params={"search": "health:>=80"}).status_code == 200
