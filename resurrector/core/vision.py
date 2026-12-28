"""Semantic frame search: pick frames, embed them with CLIP, search by text.

- FrameSampler: the frames of a camera topic worth indexing
- CLIPEmbedder: CLIP embeddings of images and text, computed on this machine
- FrameSearchEngine: index bags and search them in plain English

Requires: pip install 'rosbag-resurrector[vision]'
"""

from __future__ import annotations

import gc
import json
import tempfile
import threading
import urllib.request
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np

from resurrector.core.bag_text import sec_text, short_names
from resurrector.core.capabilities import load_extra
from resurrector.core.exceptions import ClipModelError, UnsupportedImageEncodingError
from resurrector.core.part import part_logger
from resurrector.core.paths import user_path
from resurrector.core.topic_names import comma_note
from resurrector.core.units import number, sec_to_ns, whole_number
from resurrector.ingest.images import to_display

if TYPE_CHECKING:
    from resurrector.core.bag_frame import BagFrame, TopicView
    from resurrector.ingest.indexer import BagIndex, OnDemandIndex

logger = part_logger("resurrector.core.vision")


# --- Result dataclasses ---

@dataclass
class FrameSearchResult:
    """A single frame matching a search query."""
    bag_id: int
    bag_path: str
    topic: str
    timestamp_ns: int
    similarity: float
    frame_index: int
    bag_start_ns: int = 0

    @property
    def offset_sec(self) -> float:
        """Seconds from the start of the bag, the time every other command takes."""
        return (self.timestamp_ns - self.bag_start_ns) / 1e9

    @property
    def timestamp_sec(self) -> float:
        """The frame's recorded time in epoch seconds."""
        return self.timestamp_ns / 1e9


@dataclass
class ClipSearchResult:
    """A temporal clip (group of consecutive matching frames)."""
    bag_id: int
    bag_path: str
    topic: str
    start_timestamp_ns: int
    end_timestamp_ns: int
    avg_similarity: float
    peak_similarity: float
    frame_count: int
    bag_start_ns: int = 0
    # The best-matching frame, to show for the clip.
    peak_timestamp_ns: int = 0
    peak_frame_index: int = 0

    @property
    def start_offset_sec(self) -> float:
        """Seconds from the start of the bag to the clip's first matching frame."""
        return (self.start_timestamp_ns - self.bag_start_ns) / 1e9

    @property
    def end_offset_sec(self) -> float:
        """Seconds from the start of the bag to the clip's last matching frame."""
        return (self.end_timestamp_ns - self.bag_start_ns) / 1e9

    @property
    def start_sec(self) -> float:
        """The clip's recorded start in epoch seconds."""
        return self.start_timestamp_ns / 1e9

    @property
    def end_sec(self) -> float:
        """The clip's recorded end in epoch seconds."""
        return self.end_timestamp_ns / 1e9

    @property
    def duration_sec(self) -> float:
        return (self.end_timestamp_ns - self.start_timestamp_ns) / 1e9


class SearchResults(list):
    """The best matches, as a list. ``total`` is how many there were before
    the ``top_k`` cut."""

    def __init__(self, results: list, total: int):
        super().__init__(results)
        self.total = total


@dataclass
class TopicIndexResult:
    """What :meth:`FrameSearchEngine.index_topics` did with one image topic."""
    topic: str
    indexed: int = 0    # embeddings stored by this run
    sampled: int = 0    # frames looked at, at the sample rate
    existing: int = 0   # embeddings that were already there; the topic was left alone
    reason: str = ""    # why there are none, in words


# --- Frame Sampler ---

class FrameSampler:
    """The frames of an image topic worth indexing.

    Looks at ``target_hz`` frames a second. With change detection on, a frame
    that looks like the last one kept is left out, except that:

    - "looks like" is judged tile by tile (an 8x8 grid over the picture), so
      a small object that enters a still scene counts as a change. An average
      over the whole picture hides it.
    - one frame is kept at least every ``max_gap_sec``, whatever it looks like.
    - the last frame of a still stretch is kept too, so the index holds both
      ends of it.

    Frames that aren't looked at aren't decoded.

    Args:
        target_hz: Frames per second to look at.
        skip_threshold: Mean squared difference (0-1) in the most changed
            tile from which a frame counts as changed.
        enable_change_detection: False keeps every frame looked at.
        max_gap_sec: Longest time without a kept frame.

    After ``sample()`` has run, ``sampled`` is how many frames it looked at
    and ``damaged`` how many of those didn't decode.
    """

    _TILES = 8
    _TILE_PX = 8

    def __init__(
        self,
        target_hz: float = 5.0,
        skip_threshold: float = 0.02,
        enable_change_detection: bool = True,
        max_gap_sec: float = 1.0,
    ):
        if not target_hz > 0:
            raise ValueError(f"The sample rate must be more than 0 frames per second, not {target_hz}.")
        self.target_hz = target_hz
        self.skip_threshold = skip_threshold
        self.enable_change_detection = enable_change_detection
        self.max_gap_sec = max_gap_sec
        self.sampled = 0
        self.damaged = 0

    def sample(
        self, topic_view: "TopicView",
    ) -> Iterator[tuple[int, int, np.ndarray]]:
        """Yield (timestamp_ns, frame_index, frame_array) for each frame to index.

        ``frame_index`` counts every message on the topic, as the dashboard's
        frame viewer does.
        """
        self.sampled = self.damaged = 0
        interval_ns = max(1, int(1e9 / self.target_hz))
        # Half an interval of slack: a camera's frames never land exactly on the second.
        max_gap_ns = sec_to_ns(self.max_gap_sec) - interval_ns // 2
        next_ns: int | None = None
        kept: np.ndarray | None = None  # small copy of the last changed frame
        kept_ns = 0
        still: tuple[int, int, np.ndarray] | None = None  # newest frame left out since then

        for frame_index, msg in enumerate(topic_view.iter_messages()):
            ts = msg.timestamp_ns
            if next_ns is not None and ts < next_ns:
                continue
            arr = _decode(msg)
            if arr is None:
                self.damaged += 1
                continue  # the next frame stands in for it
            # Steps along a fixed grid. Counting from each frame instead would
            # add its lateness every time and land below target_hz.
            next_ns = ts if next_ns is None else next_ns
            next_ns += ((ts - next_ns) // interval_ns + 1) * interval_ns
            self.sampled += 1
            frame = (ts, frame_index, arr)
            if not self.enable_change_detection:
                yield frame
                continue
            small = self._shrink(arr)
            changed = kept is None or self._changed(small, kept)
            if not changed and ts - kept_ns < max_gap_ns:
                still = frame
                continue
            if changed and still is not None:
                yield still
            yield frame
            kept, kept_ns, still = small, ts, None
        if still is not None:
            yield still

    def _shrink(self, arr: np.ndarray) -> np.ndarray:
        """64x64 pixels picked from the frame, 8 bits each, for comparing frames."""
        n = self._TILES * self._TILE_PX
        h, w = arr.shape[:2]
        return to_display(arr[np.arange(n) * h // n][:, np.arange(n) * w // n])

    def _changed(self, a: np.ndarray, b: np.ndarray) -> bool:
        if a.shape != b.shape:
            return True
        t, px = self._TILES, self._TILE_PX
        diff = (a.astype(np.float32) - b) / 255
        tiles = (diff * diff).reshape(t, px, t, px, -1).mean(axis=(1, 3, 4))
        return bool(tiles.max() >= self.skip_threshold)


def _decode(msg: Any) -> np.ndarray | None:
    from resurrector.ingest.parser import get_compressed_image_array, get_image_array

    return get_compressed_image_array(msg) if "_compressed_data_offset" in msg.data else get_image_array(msg)


# --- CLIP Embedder ---

class CLIPEmbedder:
    """CLIP embeddings for images and text, computed on this machine.

    Needs the [vision] extra (sentence-transformers). The model, about 600 MB,
    downloads on first use and is read from the local cache after that.
    """

    MODEL_NAME = "clip-ViT-B-32"
    EMBEDDING_DIM = 512

    def __init__(
        self,
        backend: str = "auto",
        model_name: str | None = None,
        device: str | None = None,
    ):
        if backend not in ("auto", "local"):
            from resurrector.core.invocation import extra_install

            why = ("OpenAI has no image embedding model, so it can't search frames"
                   if backend == "openai" else f"There is no {backend!r} backend")
            raise ValueError(f"{why}; use CLIP, which runs on this machine: {extra_install('vision').command}")
        self.backend = backend
        self.model_name = model_name or self.MODEL_NAME
        self.device = device
        self._model = None

    def _ensure_loaded(self):
        """Load the model on first use.

        Raises:
            MissingExtraError: The [vision] extra isn't installed.
            ClipModelError: The model isn't cached and can't be downloaded.
        """
        if self._model is not None:
            return
        SentenceTransformer = load_extra("sentence_transformers", "vision", "Semantic search").SentenceTransformer
        # The cache first: with a plain load, the hub is asked about a cached
        # model every time, and without internet that load fails.
        try:
            self._model = SentenceTransformer(self.model_name, device=self.device, local_files_only=True)
            return
        except (OSError, ValueError, TypeError) as e:  # TypeError: before sentence-transformers 2.7
            logger.info("CLIP model not loaded from the local cache: %s", e)
        if not _hub_answers():
            raise ClipModelError(self.model_name)
        try:
            self._model = SentenceTransformer(self.model_name, device=self.device)
        except Exception as e:
            # The hub client raises OSError, httpx and RuntimeError for "no internet".
            logger.info("CLIP model download failed", exc_info=True)
            raise ClipModelError(self.model_name) from e

    def embed_image(self, image: np.ndarray) -> np.ndarray:
        """Embed a single image. Returns float32 array of shape (EMBEDDING_DIM,)."""
        return self.embed_images_batch([image])[0]

    def embed_images_batch(
        self, images: list[np.ndarray], batch_size: int = 32,
    ) -> np.ndarray:
        """Embed a batch of images. Returns float32 array of shape (N, EMBEDDING_DIM)."""
        self._ensure_loaded()
        from PIL import Image as PILImage

        results = []
        for i in range(0, len(images), batch_size):
            batch = [PILImage.fromarray(to_display(img)).convert("RGB") for img in images[i:i + batch_size]]
            results.append(self._model.encode(batch, convert_to_numpy=True, batch_size=batch_size))
        return np.vstack(results).astype(np.float32)

    def embed_text(self, text: str) -> np.ndarray:
        """Embed a text query. Returns float32 array of shape (EMBEDDING_DIM,)."""
        self._ensure_loaded()
        return self._model.encode(text, convert_to_numpy=True).astype(np.float32).flatten()


def _hub_answers(within_sec: float = 15.0) -> bool:
    """Whether the Hugging Face hub says anything at all, be it an error.

    Behind a firewall that drops packets the hub client waits and tries again
    for every file of a model, which took over 15 minutes to end in "no".
    """
    from huggingface_hub import constants

    if constants.HF_HUB_OFFLINE:
        return True  # the client asks nothing, and says so itself
    answered = threading.Event()

    def ask() -> None:
        try:
            urllib.request.urlopen(constants.ENDPOINT, timeout=within_sec).close()
        except Exception as e:
            if isinstance(getattr(e, "reason", e), TimeoutError):
                return
        answered.set()

    # A thread, as the timeout is for each of the hub's addresses and leaves out the name lookup.
    threading.Thread(target=ask, daemon=True).start()
    return answered.wait(within_sec)


# One model for a server that searches now and then (the dashboard): loading it
# takes seconds and it holds about 600 MB, so it's shared, and dropped when no
# search has come for a while.
_shared_lock = threading.Lock()
_shared: CLIPEmbedder | None = None
_shared_timer: threading.Timer | None = None


@contextmanager
def shared_embedder(idle_sec: float = 600.0) -> Iterator[CLIPEmbedder]:
    """This process's one :class:`CLIPEmbedder`, for one caller at a time.

    ``idle_sec`` after the last use the model's memory is released; the next
    use loads it again.
    """
    global _shared, _shared_timer
    with _shared_lock:
        if _shared_timer is not None:
            _shared_timer.cancel()
        if _shared is None:
            _shared = CLIPEmbedder()
        try:
            yield _shared
        finally:
            _shared_timer = threading.Timer(idle_sec, _release_shared)
            _shared_timer.args = (_shared_timer,)
            _shared_timer.daemon = True
            _shared_timer.start()


def _release_shared(timer: threading.Timer) -> None:
    global _shared
    with _shared_lock:
        if _shared_timer is timer:  # else a search came in while this one waited for the lock
            _shared = None
            gc.collect()


# --- Frame Search Engine ---

# A clip holds the frames that score at least this share of the topic's best
# frame for the query. A fixed score can't do it: CLIP gives any picture 0.15
# to 0.25 for any text, so every frame of a recording passed and one clip
# covered all of it.
CLIP_SHARE_OF_BEST = 0.9


class FrameSearchEngine:
    """Index bags' camera frames and search them by description.

    ``index`` is an open :class:`~resurrector.ingest.indexer.BagIndex`, or an
    :class:`~resurrector.ingest.indexer.OnDemandIndex` for a job that runs for
    minutes: DuckDB lets one process at a time have the index open, and with
    that one other programs get their turn while CLIP runs.
    """

    def __init__(self, index: "BagIndex | OnDemandIndex", embedder: CLIPEmbedder | None = None):
        self._index = index
        self._embedder = embedder

    def _get_embedder(self) -> CLIPEmbedder:
        if self._embedder is None:
            self._embedder = CLIPEmbedder()
        return self._embedder

    def index_bag(
        self,
        bag_id: int,
        bag_path: str | Path,
        topic: str | None = None,
        sample_hz: float = 5.0,
        batch_size: int = 32,
        force: bool = False,
    ) -> int:
        """Index a bag's camera frames. Returns how many were indexed.

        0 also means there was nothing to do; :meth:`index_topics` takes the
        same arguments and says what happened to each topic.

        Args:
            bag_id: DuckDB bag ID.
            bag_path: Path to the bag file.
            topic: Image topic to index. None = every image topic.
            sample_hz: Frame sampling rate.
            batch_size: Embedding batch size.
            force: Index again, replacing a topic's existing embeddings.
        """
        return sum(r.indexed for r in self.index_topics(
            bag_id, bag_path, topic=topic, sample_hz=sample_hz, batch_size=batch_size, force=force))

    def index_topics(
        self,
        bag_id: int,
        bag_path: str | Path,
        topic: str | None = None,
        sample_hz: float = 5.0,
        batch_size: int = 32,
        force: bool = False,
        on_progress: Callable[[str, float], None] | None = None,
    ) -> list[TopicIndexResult]:
        """:meth:`index_bag`, with one result per image topic.

        A topic's embeddings are stored together once all of them exist, so
        an interrupted run leaves the topic as it was.

        Args:
            on_progress: Called with (topic, share of the bag's work done, 0 to 1).
        """
        from resurrector.core.bag_frame import BagFrame

        sampler = FrameSampler(target_hz=sample_hz)  # refuses a bad rate before anything is read
        batch_size = whole_number("batch_size", batch_size)
        bf = BagFrame(bag_path)
        times = {t.name: (t.first_time_ns, t.last_time_ns) for t in bf.topics if bf[t.name].is_image_topic}
        cameras = list(times)
        if topic is not None and topic not in cameras:
            raise ValueError(no_image_topic(bf, topic, cameras))

        names = [topic] if topic is not None else cameras
        results = []
        for i, name in enumerate(names):
            existing = self._index.count_frame_embeddings(bag_id, name)
            if existing and not force:
                results.append(TopicIndexResult(name, existing=existing))
                continue
            first, last = times[name]

            def progress(timestamp_ns: int) -> None:
                if on_progress:
                    share = (timestamp_ns - first) / (last - first) if first is not None and last > first else 0.0
                    on_progress(name, (i + share) / len(names))

            results.append(self._index_topic(bag_id, bf[name], sampler, batch_size, progress))
        return results

    def _index_topic(
        self, bag_id: int, view: "TopicView", sampler: FrameSampler, batch_size: int,
        progress: Callable[[int], None],
    ) -> TopicIndexResult:
        if not view.message_count:
            return TopicIndexResult(view.name, reason="it has no messages")
        embedder = self._get_embedder()

        with _EmbeddingFile() as done:
            batch: list[tuple[int, int, np.ndarray]] = []

            def embed() -> None:
                done.add([f[0] for f in batch], [f[1] for f in batch],
                         embedder.embed_images_batch([f[2] for f in batch], batch_size))
                progress(batch[-1][0])
                batch.clear()

            try:
                for frame in sampler.sample(view):
                    batch.append(frame)
                    if len(batch) >= batch_size:
                        embed()
                if batch:
                    embed()
            except UnsupportedImageEncodingError as e:
                return TopicIndexResult(view.name, sampled=sampler.sampled, reason=str(e))
            if sampler.damaged:
                logger.warning("%d frame(s) on %s couldn't be decoded and were skipped.", sampler.damaged, view.name)
            if not len(done):
                return TopicIndexResult(view.name, reason=f"none of its {view.message_count:,} frames can be decoded")
            stored = self._index.replace_frame_embeddings(bag_id, view.name, done)
        logger.info("Indexed %d frames from %s", stored, view.name)
        return TopicIndexResult(view.name, indexed=stored, sampled=sampler.sampled)

    def search(
        self,
        query: str,
        top_k: int = 20,
        bag_id: int | None = None,
        min_similarity: float = 0.15,
    ) -> SearchResults:
        """The ``top_k`` frames that match a description best.

        ``.total`` on the returned list is how many frames reached
        ``min_similarity``.
        """
        top_k = whole_number("top_k", top_k)
        query_emb = self._get_embedder().embed_text(query)
        rows = self._index.search_embeddings(
            query_embedding=query_emb.tolist(),
            top_k=top_k,
            bag_id=bag_id,
            min_similarity=min_similarity,
        )
        return SearchResults([
            FrameSearchResult(
                bag_id=r["bag_id"],
                bag_path=r["bag_path"],
                topic=r["topic"],
                timestamp_ns=r["timestamp_ns"],
                similarity=r["similarity"],
                frame_index=r["frame_index"],
                bag_start_ns=r["bag_start_ns"],
            )
            for r in rows
        ], rows[0]["total_matches"] if rows else 0)

    def search_temporal(
        self,
        query: str,
        clip_duration_sec: float = 2.0,
        top_k: int = 10,
        bag_id: int | None = None,
        min_similarity: float = 0.15,
    ) -> SearchResults:
        """The ``top_k`` clips that match a description best.

        A clip is a run of matching frames on one topic with no more than
        ``clip_duration_sec`` between them (or one and a half times the
        spacing of the topic's indexed frames, if that's longer). A frame
        matches when it reaches ``min_similarity`` and 90% of the topic's best
        score for this query. Every match is used, whatever ``top_k`` is, so a
        clip has the same start, end and score in any search that shows it.

        Sorted by average similarity. ``.total`` on the returned list is how
        many clips there were.
        """
        max_gap_ns, top_k = sec_to_ns(number("clip_duration_sec", clip_duration_sec)), whole_number("top_k", top_k)
        query_emb = self._get_embedder().embed_text(query)
        rows = self._index.search_clips(
            query_embedding=query_emb.tolist(), max_gap_ns=max_gap_ns, top_k=top_k,
            bag_id=bag_id, min_similarity=min_similarity, share_of_best=CLIP_SHARE_OF_BEST,
        )
        return SearchResults([
            ClipSearchResult(
                bag_id=r["bag_id"],
                bag_path=r["bag_path"],
                topic=r["topic"],
                start_timestamp_ns=r["start_ns"],
                end_timestamp_ns=r["end_ns"],
                avg_similarity=r["avg_similarity"],
                peak_similarity=r["peak_similarity"],
                frame_count=r["frame_count"],
                bag_start_ns=r["bag_start_ns"],
                peak_timestamp_ns=r["peak_ns"],
                peak_frame_index=r["peak_frame_index"],
            )
            for r in rows
        ], rows[0]["total_clips"] if rows else 0)


def no_image_topic(bf: "BagFrame", topic: str, cameras: list[str]) -> str:
    """Why ``topic`` can't be used as an image topic of ``bf``, and what can."""
    why = "is not an image topic" if topic in bf.topic_names else f"is not in {bf.path.name}"
    have = f"Image topics in it: {', '.join(cameras)}." if cameras else "It has no image topics."
    return f"Topic '{topic}' {why}. {have}{comma_note([topic], bf.topic_names)}"


class _EmbeddingFile:
    """A topic's embeddings in a temporary file until all of them exist, so
    memory holds one batch however long the recording is."""

    _ROW = np.dtype([("timestamp_ns", "<i8"), ("frame_index", "<i8"),
                     ("embedding", "<f4", (CLIPEmbedder.EMBEDDING_DIM,))])

    def __enter__(self) -> "_EmbeddingFile":
        self._file = tempfile.TemporaryFile(prefix="resurrector-")
        self._rows = 0
        return self

    def __exit__(self, *exc: object) -> None:
        self._file.close()

    def __len__(self) -> int:
        return self._rows

    def add(self, timestamps_ns: list[int], frame_indices: list[int], embeddings: np.ndarray) -> None:
        rows = np.empty(len(timestamps_ns), self._ROW)
        rows["timestamp_ns"], rows["frame_index"], rows["embedding"] = timestamps_ns, frame_indices, embeddings
        self._file.write(rows.tobytes())
        self._rows += len(rows)

    def __iter__(self) -> Iterator[tuple[np.ndarray, np.ndarray, np.ndarray]]:
        self._file.seek(0)
        while data := self._file.read(self._ROW.itemsize * 1024):
            rows = np.frombuffer(data, self._ROW)
            yield rows["timestamp_ns"], rows["frame_index"], rows["embedding"]


def save_search_results(
    results: list[FrameSearchResult] | list[ClipSearchResult],
    query: str,
    save_dir: str | Path,
    extract_clips: bool = False,
    overwrite: bool = False,
) -> Path:
    """Save search results to disk with extracted frames/clips and metadata.

    ``results.json`` lists every result. One whose picture or clip couldn't be
    saved (its bag was moved, say) has ``saved_file`` null and the reason in
    ``error``.

    Args:
        results: Search results to save.
        query: The search query text.
        save_dir: Directory to save results.
        extract_clips: If True and results are ClipSearchResult, extract MP4 clips.
        overwrite: Replace what is in the way in ``save_dir``, and remove an
            earlier search's pictures, instead of raising
            :class:`~resurrector.core.exceptions.EarlierExportError`.

    Returns:
        Path to the save directory.
    """
    from resurrector.core.exceptions import EarlierExportError
    from resurrector.core.export_listing import read_json
    from resurrector.core.output_folder import output_folder

    save_dir = user_path(save_dir)
    before = read_json(save_dir / "results.json")
    before = before if isinstance(before, dict) and isinstance(before.get("results"), list) else {}
    if before and before.get("query") != query and not overwrite:
        raise EarlierExportError(save_dir, f"{save_dir} holds the results of another search ({before.get('query')!r}), "
                                           f"so nothing was written.", ["results.json"], other_recording=True)
    earlier = [e["saved_file"] for e in before.get("results", []) if isinstance(e, dict) and e.get("saved_file")]
    writes = ["results.json", *(_saved_name(rank, r) for rank, r in enumerate(results, 1))]
    about = {"format": "mp4" if extract_clips else "jpeg", "topics": sorted({r.topic for r in results}),
             "bags": sorted(short_names(str(r.bag_path) for r in results).values())}
    with output_folder(save_dir, writes, overwrite=overwrite, about=about,
                       # From before 0.10.0, which kept no listing.
                       earlier=["results.json", *earlier] if before and overwrite else ()) as folder:
        _write_search_results(results, query, folder, extract_clips)
    logger.info("Saved %d results to %s", len(results), save_dir)
    return save_dir


def _saved_name(rank: int, r: FrameSearchResult | ClipSearchResult) -> str:
    stem = f"{rank:02d}_{Path(r.bag_path).stem}"
    if isinstance(r, ClipSearchResult):
        return f"{stem}_{sec_text(r.start_offset_sec, 1)}s-{sec_text(r.end_offset_sec, 1)}s.mp4"
    return f"{stem}_{sec_text(r.offset_sec, 1)}s.jpg"


def _write_search_results(results: list, query: str, save_dir: Path, extract_clips: bool) -> None:
    entries = []

    for rank, r in enumerate(results, 1):
        is_clip = isinstance(r, ClipSearchResult)
        name = _saved_name(rank, r)
        if is_clip:
            entry = {
                "rank": rank,
                "similarity": round(r.avg_similarity, 4),
                "peak_similarity": round(r.peak_similarity, 4),
                "bag_path": r.bag_path,
                "topic": r.topic,
                "start_offset_sec": round(r.start_offset_sec, 3),
                "end_offset_sec": round(r.end_offset_sec, 3),
                "duration_sec": round(r.duration_sec, 2),
                "start_timestamp_ns": r.start_timestamp_ns,
                "end_timestamp_ns": r.end_timestamp_ns,
                "start_timestamp_sec": round(r.start_sec, 2),
                "end_timestamp_sec": round(r.end_sec, 2),
                "frame_count": r.frame_count,
            }
            save = _save_clip
        else:
            entry = {
                "rank": rank,
                "similarity": round(r.similarity, 4),
                "bag_path": r.bag_path,
                "topic": r.topic,
                "offset_sec": round(r.offset_sec, 3),
                "timestamp_ns": r.timestamp_ns,
                "timestamp_sec": round(r.timestamp_sec, 2),
                "frame_index": r.frame_index,
            }
            save = _save_frame

        if extract_clips or not is_clip:
            entry["saved_file"] = None
            try:
                save(r, save_dir / name)
                entry["saved_file"] = name
            except Exception as e:  # one bad result must not lose the others
                entry["error"] = str(e)
        entries.append(entry)

    results_json = {
        "query": query,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "result_count": len(entries),
        "results": entries,
    }
    (save_dir / "results.json").write_text(json.dumps(results_json, indent=2), encoding="utf-8")


def _save_frame(r: FrameSearchResult, path: Path) -> None:
    from PIL import Image as PILImage

    from resurrector.core.bag_frame import BagFrame
    from resurrector.ingest.frame_index import read_single_frame

    BagFrame(r.bag_path)  # says so when the bag isn't there any more
    arr, _ = read_single_frame(r.bag_path, r.topic, r.timestamp_ns)
    if arr is None:
        raise ValueError(f"{Path(r.bag_path).name} has no frame on {r.topic} at {sec_text(r.offset_sec)} s. "
                         f"If the bag changed, scan it and run index-frames again.")
    PILImage.fromarray(to_display(arr)).save(path, quality=90)


def _save_clip(r: ClipSearchResult, path: Path) -> None:
    from resurrector.core.bag_frame import BagFrame
    from resurrector.core.export import Exporter

    # A second more on each side, so a one-frame clip still plays.
    clip = BagFrame(r.bag_path).time_slice(max(0.0, r.start_offset_sec - 1.0), r.end_offset_sec + 1.0)
    Exporter().export_video(clip[r.topic], path, overwrite=True)
