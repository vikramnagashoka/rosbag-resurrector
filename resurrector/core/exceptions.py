"""Custom exceptions raised by core APIs.

Centralized so callers can catch a small, well-named hierarchy
instead of TypeError / RuntimeError / ValueError grab-bags. Every
exception here corresponds to a documented contract violation; if
you're catching one, you should be able to point at the contract
that was crossed.
"""

from __future__ import annotations

import errno
import os
import shlex
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from resurrector.core.bag_text import sec_text
from resurrector.core.invocation import command_line
from resurrector.core.topic_names import comma_note, not_synced


class ResurrectorError(Exception):
    """Base class for resurrector-specific errors.

    Catch this to handle anything resurrector raises explicitly,
    without swallowing generic Python errors.
    """


class LargeTopicError(ResurrectorError):
    """Raised when an eager API would materialize a too-large topic.

    The bag-as-dataframe contract is "memory bounded by chunk size,
    not topic size" — see the README "Performance contract" section.
    Eager APIs (``to_polars``, ``to_pandas``, ``to_numpy``) refuse
    topics above ``LARGE_TOPIC_THRESHOLD`` (default 1_000_000 messages)
    unless the caller passes ``force=True`` to opt in. A NumPy export of a
    topic over ``NUMPY_HARD_CAP`` rows is refused too; that has no opt-in.

    Attributes
    ----------
    topic_name : str
    message_count : int
        In the time slice, when one was read.
    threshold : int
    export_format : str or None
        The format that can't hold the topic, or None for an eager read.
    """

    def __init__(self, topic_name: str, message_count: int, threshold: int,
                 export_format: str | None = None):
        self.topic_name = topic_name
        self.message_count = message_count
        self.threshold = threshold
        self.export_format = export_format
        if export_format is not None:
            name = {"numpy": "NumPy"}.get(export_format, export_format)
            text = (
                f"A {name} export holds at most {threshold:,} rows of a topic, and "
                f"{topic_name} has {message_count:,} messages. Use format=\"parquet\" "
                f"(--format parquet of export and dataset add-version), which takes any number, or export "
                f"a shorter time range."
            )
        else:
            text = (
                f"{topic_name} has {message_count:,} messages, more than the {threshold:,} "
                f"that load into memory at once. Read it in pieces with "
                f".iter_chunks(chunk_size=...), query it on disk with "
                f".materialize_ipc_cache(), or read less of it with bf.time_slice(start, end). "
                f"To load it all anyway, pass force=True."
            )
        super().__init__(text)


class MissingExtraError(ResurrectorError, ImportError):
    """A feature needs an optional extra that isn't installed.

    The message ends with the command that adds the extra to this copy of
    Resurrector, however it was installed (see
    :func:`resurrector.core.invocation.extra_install`): a bare ``pip install``
    misses a uv tool, a pipx venv, a uv venv without pip, and the desktop app.

    Also an ``ImportError``, so callers that already turn ImportError into a
    clean message (the CLI, the dashboard's 503s, the agent tools'
    ``missing_extra``) keep doing so.

    Parameters
    ----------
    extra, feature : str
        The extra (``"vision-lite"``) and what needs it (``"Video export"``).
    needs : str
        What's missing, phrased to follow "<feature> needs". Defaults to
        "the [<extra>] extra".
    python : str
        A Python version (``"3.12"``) the extra needs, given only when this
        interpreter can't use it. Installers that pick their own Python get
        it; otherwise the message says to switch first.
    python_where : str
        Where the extra works, for that "Use <where>, then: ..." line.
        Defaults to "Python <python>+". Given without ``python`` when no
        Python version helps on this platform.

    Attributes
    ----------
    extra, feature : str
    python : str or None
    install_command : str
        One copy-pasteable line. When ``python_where`` is set, it's what to
        run after switching (for a new environment on that Python, or for
        pipx after ``pipx reinstall --python``), not a fix on its own.
    install_note : str
        Text to show beside the command ("" when none).
    python_where : str
        Where to switch to first, or "" when ``install_command`` works as is.
    fix : str
        ``install_command``, "Use <python_where>, then: <install_command>",
        or "Run <command that switches>, then: <install_command>".
    """

    def __init__(self, extra: str, feature: str, needs: str = "", *, python: str | None = None,
                 python_where: str = ""):
        from resurrector.core.invocation import extra_install, pip_install_command

        self._init = ((extra, feature, needs), {"python": python, "python_where": python_where})
        self.extra = extra
        self.feature = feature
        self.python = python
        install = extra_install(extra, python=python) if python or not python_where else None
        self.install_command = install.command if install else pip_install_command(extra)
        self.install_note = install.note if install else ""
        if install is not None and install.first:
            # Two steps (pipx: move the venv to that Python, then add the
            # extra). "then:" also tells the dashboard this install's plain
            # command alone won't do it.
            self.python_where = python_where or f"Python {python}+"
            self.fix = f"Run {install.first}, then: {self.install_command}"
            how = self.fix
        elif install is None or (python and not install.switches_python):
            self.python_where = python_where or f"Python {python}+"
            self.fix = f"Use {self.python_where}, then: {self.install_command}"
            how = self.fix
        else:
            self.python_where = ""
            self.fix = self.install_command
            how = f"Install with: {self.install_command}"
        lines = [f"{feature} needs {needs or f'the [{extra}] extra'}. {how}"]
        if self.install_note:
            lines.append(self.install_note)
        self.message = "\n".join(lines)
        super().__init__(self.message)

    def __reduce__(self):
        # ImportError's own reduce would call cls(message); a worker process
        # raising this must unpickle in the parent.
        import functools

        args, kwargs = self._init
        return functools.partial(type(self), **kwargs), args


class ClipModelError(ResurrectorError, OSError):
    """The CLIP model isn't on this machine and can't be downloaded."""

    def __init__(self, model_name: str):
        self.model_name = model_name
        super().__init__(
            f"The CLIP model {model_name} (about 600 MB) isn't on this machine and couldn't be downloaded. "
            f"Connect to the internet and try again; it's needed once. Or copy the Hugging Face cache folder "
            f"(~/.cache/huggingface) from a machine that has it and set HF_HOME to the copy."
        )


class TopicNotFoundError(ResurrectorError, KeyError, ValueError):
    """An export named topics the bag doesn't have.

    Raised before anything is written. Exports used to log a missing topic
    and skip it, so a typo exported nothing and still reported success.
    A ``KeyError`` (what ``BagFrame[topic]`` raises) and a ``ValueError``
    (what the CLI and the dashboard's 400 already handle).
    """

    def __init__(self, missing: list[str], available: list[str], bag: str | os.PathLike):
        self.missing = list(missing)
        self.available = list(available)
        self.bag = bag
        names = ", ".join(repr(t) for t in self.missing)
        noun = "Topic" if len(self.missing) == 1 else "Topics"
        verb = "is" if len(self.missing) == 1 else "are"
        self.message = (
            f"{noun} {names} {verb} not in {os.path.basename(os.fspath(bag))}, "
            f"so nothing was exported. Topics in it: {', '.join(self.available) or 'none'}."
            f"{comma_note(self.missing, self.available)}"
        )
        super().__init__(self.message)

    def __str__(self) -> str:
        # KeyError's own __str__ would quote the whole message.
        return self.message


class AnchorNotSyncedError(ResurrectorError, KeyError, ValueError):
    """The anchor of a sync isn't one of the topics synced to it.

    A ``KeyError`` (what ``bf.sync`` raised for it) and a ``ValueError``
    (what an export did).
    """

    def __init__(self, anchor: str, topics: Iterable[str]):
        self.anchor = anchor
        self.topics = list(dict.fromkeys(topics))
        self.message = not_synced(anchor, self.topics)
        super().__init__(self.message)

    def __str__(self) -> str:
        # KeyError's own __str__ would quote the whole message.
        return self.message


class EmptyExportError(ResurrectorError, ValueError):
    """Every topic selected for an export has no messages (in the bag, or
    in the exported time range), so no file was written.

    A topic with no messages is skipped (with a warning) when other topics
    have data; this is raised only when nothing at all could be written,
    instead of reporting a successful export of nothing. ``anchor`` is the
    topic without a message when the others of a synced table have some, and
    ``outcome`` what didn't happen.
    """

    def __init__(self, topics: list[str], bag: str | os.PathLike, anchor: str | None = None,
                 outcome: str = "no file was written"):
        self.topics = list(topics)
        self.bag = bag
        self.anchor = anchor
        names = ", ".join(repr(t) for t in self.topics)
        name = os.path.basename(os.fspath(bag))
        self.message = (
            f"No messages to export from {name}: "
            f"{names} {'has' if len(self.topics) == 1 else 'have'} none in the "
            f"exported range, so {outcome}."
        ) if anchor is None else (
            f"No rows to export from {name}: each one is a message on the anchor, and "
            f"{anchor!r} has none in the exported range, so {outcome}. Choose another anchor."
        )
        super().__init__(self.message)


class BagNotFoundError(ResurrectorError, FileNotFoundError):
    """There's no bag at ``path``: a wrong path, or one that was moved or deleted."""

    def __init__(self, path: str | os.PathLike, what: str = "Bag file"):
        self.path = path
        super().__init__(f"{what} not found: {os.fspath(path)}")


class NotABagError(ResurrectorError, ValueError):
    """What is at a path isn't one bag that opens: a folder without a recording
    or with several, or a file of another kind. The message says what to pass."""


class BagEndingError(ResurrectorError, ValueError):
    """A bag was to be written under a name that nothing would open it by."""

    def __init__(self, path: str | os.PathLike, better: str | os.PathLike):
        self.path = path
        super().__init__(f"Can't write a bag as {os.fspath(path)}: only a name that ends in .mcap opens again. "
                         f"Use {os.fspath(better)}.")


class InvalidNameError(ResurrectorError, ValueError):
    """A dataset, version or split name that can't be a folder name.

    Each names a folder of the export and, for datasets, a part of a
    dashboard address, so ``a/b`` could be stored but never opened, and
    ``../b`` would write outside the output folder.
    """

    def __init__(self, kind: str, name: object):
        self.kind = kind
        self.name = name
        super().__init__(
            f"{name!r} can't be a {kind} name, because it names a folder. Use up to 100 letters, digits, "
            f"spaces and . _ - + @ ( ) ' , and don't start or end with a dot or a space."
        )


class EarlierExportError(ResurrectorError, FileExistsError):
    """Files are in the way that this export may not replace, or that it
    would leave beside its own: another recording's export, a file the
    export didn't write or that changed since, one with a topic this export
    doesn't have, an earlier export's files this one has no new version of,
    or arrays someone added to a Zarr store for other rows.

    Raised before anything is written. A ``FileExistsError``: the dashboard
    answers it with a 409, like a LeRobot export into a folder in use.

    Attributes:
        output: The folder, or the file.
        problem: What is there, one sentence.
        files: The files in the way, relative to ``output``.
        other_recording: The folder holds an export of another recording,
            or of another part of this one.
        stays: ``overwrite`` keeps them: they are arrays someone added to a
            Zarr store, which may not fit the rows of the new one.
        choose: What to pick instead: "another output folder".
    """

    def __init__(
        self, output: str | os.PathLike, problem: str, files: Iterable[str] = (), *,
        other_recording: bool = False, remove: bool = False, stays: bool = False, choose: str = "another output folder",
    ):
        self.output = output
        self.problem = problem
        self.files = list(files)
        self.other_recording = other_recording
        self.stays = stays
        self.choose = choose
        them = "them" if len(self.files) != 1 else "it"
        overwrite = f"move {them} to the new one" if stays else f"{'remove' if remove else 'replace'} {them}"
        self.message = (
            f"{problem} Choose {choose} to keep {'both' if remove or other_recording or stays else them}, "
            f"or pass overwrite=True (--overwrite) to {overwrite}."
        )
        super().__init__(self.message)

    def __str__(self) -> str:
        return self.message


class FolderInUseError(ResurrectorError, OSError):
    """Another export was moving its files into the folder, and nothing here
    tells whether it still is: it ran on another machine or in another
    container, or the disk has no locks. Which files are there may be half of
    two exports, so nothing reads or writes them until that is known.

    Attributes:
        minutes: From then on it counts as cut off, and its moves are undone.
    """

    def __init__(self, folder: str | os.PathLike, minutes: int):
        self.minutes = minutes
        super().__init__(
            errno.EBUSY, f"another export was moving its files in, and nothing here tells whether it was cut off "
            f"({minutes} min from now it counts as that)", str(folder))

    def __str__(self) -> str:
        return f"Can't use {self.filename}: {self.strerror}."


class EpisodeTooLargeError(ResurrectorError, ValueError):
    """One RLDS episode needs a bigger record than TFRecord readers can open.

    RLDS keeps a whole episode in one record, and tensorflow can't parse one
    of 2 GB or more. Raised before that record is written.
    """

    def __init__(self, what: str, steps: int, columns: int, limit: int):
        self.steps = steps
        self.columns = columns
        self.limit = limit
        super().__init__(
            f"{what} doesn't fit in one RLDS episode: RLDS keeps an episode in one record, which can hold "
            f"{limit / 2**30:.3g} GB, and this one passed that by step {steps:,} ({columns} columns). "
            f"Nothing was written. Export fewer topics, a lower rate (downsample_hz, --downsample) or a shorter "
            f"time range, or use format=\"parquet\" (--format parquet), which has no limit. The options are those "
            f"of export and dataset add-version."
        )


class NotAnActionError(ResurrectorError, ValueError):
    """An action topic of a LeRobot or RLDS dataset with data that an action
    has no place for (pixels, points, a trajectory), so that the action would
    be what else is in the message, or nothing. Also one without a message, or
    a value, where the dataset has rows.

    ``topics`` is ``{topic: what's wrong with it}`` and ``why`` all of that,
    without the way out. ``nothing_left`` is whether none of them has
    anything for the action. ``option`` exports them all the same.
    ``advice`` is what to do about it, by default to choose another topic.
    """

    def __init__(self, topics: Mapping[str, str], option: str, nothing_left: bool = False, advice: str = (
            "The action should be the command the robot was given, such as joint targets or a velocity: choose a topic that has it "
            "as single numbers.")):
        self.topics = dict(topics)
        self.option = option
        self.nothing_left = nothing_left
        self.advice = advice
        self.why = " ".join([*self.topics.values(), advice])
        super().__init__(f"{self.why} {self.way_out(f'use {option}')}")

    def way_out(self, how: str) -> str:
        """How to export them all the same, where ``how`` does it."""
        if self.nothing_left:
            return f"To export it anyway, {how}."
        return f"If what is left is that command, or you want it anyway, {how}."


class EpisodeMismatchError(ResurrectorError, ValueError):
    """Bags that can't be episodes of one LeRobot dataset, which gives
    every episode the same fields and image sizes; or, with ``splits``, the
    splits of one bag, where a policy trained on one can't take another.

    ``differences`` pairs each bag that isn't like ``first`` with what
    differs; ``same`` is the topics that are alike in every bag.
    """

    def __init__(self, first: str, differences: list[tuple[str, list[str]]], same: list[str], splits: bool = False):
        self.first = first
        self.differences = differences
        self.same = same
        shown = "; ".join(f"{bag} {', '.join(said)}" for bag, said in differences[:5])
        if len(differences) > 5:
            shown += f"; {len(differences) - 5} more {'splits' if splits else 'bags'} differ too"
        rule = ("A policy trained on one split of a LeRobot export can only run on another with the same fields and "
                "image sizes" if splits else "Every episode of a LeRobot dataset has the same fields and image sizes")
        super().__init__(
            f"{rule}. Compared with {first}, {shown}. Nothing was exported. " + (
                f"To {'split this bag' if splits else 'use these bags together'}, take only the topics that are alike "
                f"in all of them: {' '.join(f'-t {t}' for t in same)} (topics=[...] in Python)."
                if same else "No topic is alike in all of them, so export " + (
                    "the bag without a split." if splits else "them as separate datasets.")
            )
        )


@dataclass(frozen=True)
class UndecodableTopic:
    """A topic whose message type has no decoder, and why."""

    topic: str
    message_type: str
    reason: str
    # Whether loading .msg definitions could help: not when the messages
    # aren't ROS 2's serialization at all, or their type isn't known.
    loadable: bool = True
    # The bag's definition of it was in a part that is damaged.
    damaged: bool = False


COPY_AGAIN = "Copy the bag again from where it was recorded if you can."


def went_without(topics: Sequence[UndecodableTopic], of: str = "") -> str:
    """What an export or a playback says of the topics it goes on without; ``of`` names the bag."""
    said = f"Left out {', '.join(sorted(t.topic for t in topics))}{of and f' of {of}'}: the message type can't be decoded"
    if why := "; ".join(dict.fromkeys(t.reason for t in topics if t.damaged)):
        return f"{said}; {why}. {COPY_AGAIN}"
    return f"{said}. The health checks still cover {'it' if len(topics) == 1 else 'them'}."


def before_an_export(topics: Sequence[UndecodableTopic]) -> str:
    """What helps before an export that needs these topics, as the start of a sentence that ends in another way out."""
    helps = [*([COPY_AGAIN[:-1]] if any(t.damaged for t in topics) else []),
             *(["Load their message definitions before it"] if any(t.loadable for t in topics) else [])]
    return f"{'. '.join(helps)}, or make" if helps else "No definitions can help with that: make"


def anchor_problem(t: UndecodableTopic) -> str:
    """Why a sync can't take the topic ``t`` as its anchor."""
    return (f"The anchor {t.topic} can't be decoded ({t.message_type}: {t.reason}), so it can't set the rows of "
            f"the synced table.")


class DecodersStillLoadingError(ResurrectorError):
    """A thread waited for the decoder files of ``variable``, which another
    one has been loading for ``seconds``. Reading without them could give other
    fields than the user's decoder does."""

    def __init__(self, variable: str, seconds: float):
        super().__init__(
            f"The decoder files in {variable} have been loading for {seconds:g} seconds, so nothing was read. Try again when "
            f"they are done. A file that reads a recording in threads of its own never is: read it in the file's own thread, "
            f"or outside the file.")


class UndecodableTopicError(ResurrectorError, ValueError):
    """An API that reads message fields was asked for topics whose
    message type can't be decoded.

    Raised before anything is read or written. ``iter_chunks``,
    ``to_polars``, ``sync`` and every export raise it, instead of
    returning frames with only ``timestamp_ns``. ``iter_messages`` still
    yields these messages, raw bytes included, and the health checks
    cover them, since they need only timestamps and sizes.

    Attributes
    ----------
    topics : list[UndecodableTopic]
    anchor : str | None
        The sync's anchor when that is the topic, which no export can leave out.
    """

    def __init__(self, topics: list[UndecodableTopic], export: bool = False, anchor: str | None = None):
        self.topics = list(topics)
        self.anchor = anchor
        n = len(self.topics)
        width = max(len(t.topic) for t in self.topics) if self.topics else 0
        lines = [
            f"{n} topic{'' if n == 1 else 's'} use{'s' if n == 1 else ''} a message "
            f"type Resurrector can't decode, so {'its' if n == 1 else 'their'} "
            f"fields can't be read:"
        ]
        lines += [f"  {t.topic:<{width}}  {t.message_type}: {t.reason}" for t in self.topics]
        if anchor is not None:
            lines = [anchor_problem(t) for t in self.topics]
        it = "it" if n == 1 else "them"
        other, covers = "Or", f"; health_report() still covers {it}"
        if damaged := any(t.damaged for t in self.topics):
            lines.append(COPY_AGAIN)
            covers = ""  # it raises
        if any(t.loadable for t in self.topics):
            lines.append(
                "Load the message definitions with resurrector.load_decoders(path): a "
                "folder of .msg files (your ROS workspace or an installed share/ "
                "folder), or a Python file that calls register_decoder."
            )
        elif not damaged:
            other = "No definitions can help with that:"
        if anchor is not None:
            lines.append(f"{other} choose another anchor.")
        elif export:
            lines.append(
                f"{other} pass skip_undecodable=True to export the other topics{covers}."
            )
        else:
            lines.append(f"{other} leave {it} out{covers}.")
        self.message = "\n".join(lines)
        super().__init__(self.message)

    def __str__(self) -> str:
        return self.message


class DecodeFailedError(ResurrectorError, ValueError):
    """Not one message of a topic decoded, so there is no table to give.

    Raised by ``iter_chunks`` and everything built on it (``to_polars``,
    ``sync``, exports) at the end of the topic. Single messages that don't
    decode are null rows and a warning; when every one fails, the definition
    doesn't describe the data.
    """

    def __init__(self, topic: str, message_type: str, error: str, bag: str | os.PathLike):
        self.topic = topic
        self.message_type = message_type
        self.error = error
        self.bag = bag
        super().__init__(
            f"No message on {topic} in {os.path.basename(os.fspath(bag))} could be decoded as {message_type} (the first: {error}). "
            f"If its definition was loaded from .msg files, load the version it was recorded with, "
            f"or leave the topic out."
        )


class SyncBufferExceededError(ResurrectorError):
    """Raised when a streaming sync with ``out_of_order="reorder"`` holds
    back more than ``max_buffer_messages`` samples of a topic to sort them.
    Matching needs two per topic, so nothing else fills a buffer.
    """

    def __init__(
        self,
        topic_name: str,
        buffer_size: int,
        max_buffer_messages: int,
        suggestion: str = "",
    ):
        self.topic_name = topic_name
        self.buffer_size = buffer_size
        self.max_buffer_messages = max_buffer_messages
        suggestion = suggestion or (
            "Lower max_lateness_ms=, or raise max_buffer_messages=."
        )
        super().__init__(
            f"Sync buffer for topic {topic_name!r} hit "
            f"{buffer_size:,} messages "
            f"(max_buffer_messages={max_buffer_messages:,}). {suggestion}"
        )


class SyncOutOfOrderError(ResurrectorError):
    """Raised when streaming sync sees a backwards-in-time timestamp.

    Only raised when ``out_of_order='error'`` (the streaming default).
    Use ``out_of_order='warn_drop'`` to silently drop regressing
    samples, or ``out_of_order='reorder'`` for a watermark-bounded
    reorder buffer.
    """

    def __init__(self, topic_name: str, prev_ts: int, regressing_ts: int):
        self.topic_name = topic_name
        self.prev_ts = prev_ts
        self.regressing_ts = regressing_ts
        delta_ms = (prev_ts - regressing_ts) / 1e6
        super().__init__(
            f"Topic {topic_name!r} produced an out-of-order timestamp: "
            f"{regressing_ts} after {prev_ts} ({sec_text(delta_ms)} ms backwards). "
            f"Pass out_of_order='reorder' (with max_lateness_ms=) to "
            f"tolerate, or 'warn_drop' to drop regressing samples."
        )


class SyncSchemaDriftError(ResurrectorError):
    """Raised when a topic's column changes dtype partway through a
    streaming sync.

    The streaming engine fixes every output column's dtype from the
    topic's first 50,000 messages. Later values that dtype can't hold would
    otherwise fail inside polars or be silently truncated: text beside
    numbers, and in ``iter_synchronize()``, whose chunks all have the same
    columns, also floats after ints in an integer column, or values after
    nothing but nulls.
    """

    def __init__(self, topic_name: str, column: str, expected: str, got: str, addable: bool = False):
        self.topic_name = topic_name
        self.column = column
        self.expected = expected
        self.got = got
        super().__init__(
            f"Topic {topic_name!r} column {column!r} changed dtype mid-stream: "
            f"{expected} at first, {got} later. The streaming sync "
            f"engine fixes each column's dtype from the topic's first messages "
            f"and can't hold these values. Leave {topic_name!r} out of the "
            f"sync, or, in Python, pass "
            + ("late_columns='add' to iter_synchronize(): the column then gets a wider dtype from that chunk on." if addable else
               "engine='eager' to bf.sync() if the topics fit in memory (it unifies dtypes across the whole topic).")
        )


class LeRobotFrameShapeError(ResurrectorError, ValueError):
    """A camera topic's frames are a size LeRobot can't store faithfully.

    For the first bag, raised before the dataset directory is created; a
    later bag's error removes the partial dataset. Each rule below is a
    failure measured against LeRobot 0.6.1, not a guess:

    - Height 1: LeRobot reads ``(1, W, 3)`` as single-channel, its image
      writer drops every frame, and ``save_episode()`` dies with
      FileNotFoundError. The 1x1 placeholder demo bags hit this.
    - Height 3: read as channels-first ``(3, H, W)`` and transposed, so
      image mode silently stores wrong pixels and video mode crashes.
    - Video mode, height under ``min_height`` or width under 4: the
      encoder refuses it. Width 4 to ``min_width - 1``: the encoder
      never returns.

    ``min_width`` / ``min_height`` are the video encoder's limits, measured
    and defined in :mod:`resurrector.core.lerobot_export`. ``bag`` is the
    source bag's path. ``demo_sample`` says ``resurrector demo`` wrote it: only
    then does a 1x1 error tell the user to regenerate it with
    ``resurrector demo -o <bag>``, so a user's own recording is never named
    there. With no ``bag``, the hint names ``resurrector demo`` generically.

    ``program`` starts that command and ``quote`` quotes the bag's path in
    it. The defaults suit the user's own terminal (the CLI); the dashboard
    uses :meth:`for_program` to name this install by full path, since a
    bare ``resurrector`` may not be on the PATH of the terminal the user
    pastes into.

    Also a ``ValueError``, so callers that already map ValueError to a
    clean error (the CLI, the dashboard's 400) keep doing so.
    """

    def __init__(
        self,
        topic: str,
        shape: tuple[int, ...],
        use_videos: bool,
        *,
        min_width: int,
        min_height: int,
        bag: str | os.PathLike | None = None,
        demo_sample: bool = False,
        program: str = "resurrector",
        quote: Callable[[str], str] = shlex.quote,
    ):
        self.topic = topic
        self.shape = tuple(shape)
        self.use_videos = use_videos
        self.min_width = min_width
        self.min_height = min_height
        self.bag = bag
        self.demo_sample = demo_sample
        h, w = self.shape[:2]
        # What image mode does with this height; None when it stores it fine.
        image_problem = {
            1: "LeRobot reads a 1-pixel-high frame as single-channel and fails to write it",
            3: "LeRobot reads a 3-pixel-high frame as channels-first and stores it transposed",
        }.get(h)
        alternative = ""
        if use_videos:
            need = (f"LeRobot's AV1 video encoder needs frames at least {min_width} "
                    f"pixels wide and {min_height} pixels high")
            if image_problem:
                need += f", and PNG images can't hold them either: {image_problem}"
            else:
                # The CLI, dashboard and BagFrame.export always encode video;
                # only a direct export_lerobot() call can choose PNG.
                alternative = (" PNG images take frames this size; to store them instead, "
                               "call the Python API: from resurrector import BagFrame; "
                               "from resurrector.core.lerobot_export import export_lerobot; "
                               "export_lerobot([BagFrame(bag)], topics, output_dir, "
                               "use_videos=False).")
        else:
            need = f"{image_problem}; PNG images need a height of 2 or at least 4 pixels"
        hint = ""
        if (h, w) == (1, 1) and (demo_sample or not bag):
            regen = (f"`{program} demo -o {quote(os.fspath(bag))}`" if bag
                     else f"`{program} demo` (or `{program} demo -o <bag>` for another path)")
            hint = (" 1x1 frames usually mean a demo bag written by an install without "
                    f"Pillow: regenerate it with {regen}.")
        super().__init__(
            f"Camera topic {topic!r} has {h}x{w} (height x width) frames: "
            f"{need}. Leave the topic out of the export or resize its "
            f"images.{alternative}{hint}"
        )

    def for_program(
        self, program: str, quote: Callable[[str], str] = shlex.quote,
    ) -> LeRobotFrameShapeError:
        """The same error, with its ``demo`` command started by ``program``
        and the bag's path quoted by ``quote``."""
        return type(self)(
            self.topic, self.shape, self.use_videos,
            min_width=self.min_width, min_height=self.min_height,
            bag=self.bag, demo_sample=self.demo_sample,
            program=program, quote=quote,
        )


class LeRobotFrameFormatError(ResurrectorError, ValueError):
    """A camera topic's pixels can't become 8-bit RGB without losing values.

    LeRobot export stores every camera as 8-bit RGB (LeRobot 0.6.1's image
    and video features crash on a uint16 frame and on a 2-channel one).
    Gray, gray+alpha, RGB(A)/BGR(A) and 1-bit frames convert losslessly
    (alpha is dropped); anything else raises this before the dataset
    directory is created. A plain cast would wrap 16-bit values (300 -> 44),
    and scaling 16-bit or float data to 8 bits turns metric depth (16UC1
    millimeters, 32FC1 meters) into a near-black, coarsely stepped image,
    so neither is done silently.

    Also a ``ValueError``, for the same reason as :class:`LeRobotFrameShapeError`.
    """

    def __init__(self, topic: str | None, dtype: str, shape: tuple[int, ...]):
        self.topic = topic
        self.dtype = str(dtype)
        self.shape = tuple(shape)
        who = f"Camera topic {topic!r}" if topic else "A camera topic"
        if self.dtype != "uint8":
            problem = (
                f"has {self.dtype} frames (shape {self.shape}): LeRobot export "
                "stores cameras as 8-bit RGB, and converting these pixels to "
                "8 bits would wrap or flatten their values (16-bit depth in "
                "millimeters, for example, becomes a near-black image)"
            )
        else:
            problem = (
                f"has frames of shape {self.shape}, which isn't height x width "
                "with 1 to 4 channels"
            )
        super().__init__(
            f"{who} {problem}. Leave the topic out of the export or convert "
            "its images to 8-bit gray or RGB first."
        )


class UnsupportedImageEncodingError(ResurrectorError, ValueError):
    """An image topic's frames are in an encoding Resurrector can't turn into pixels.

    Raised on the first such frame, so a camera that can't be read never
    looks like one that recorded nothing. ``video``: ``encoding`` is a video
    codec, whose frames need the ones before them.
    """

    def __init__(self, topic: str | None, encoding: str, readable: str, video: bool = False):
        self.topic = topic
        self.encoding = encoding
        frames = f"Frames on {topic}" if topic else "These frames"
        super().__init__(
            f"{frames} are encoded {encoding!r}, a video codec, which Resurrector can't decode. It reads {readable}. "
            f"Decode the video with ffmpeg or its image_transport plugin and record it as one of those."
            if video else
            f"{frames} are encoded {encoding!r}, which Resurrector "
            f"can't turn into pixels. It reads {readable}. iter_messages() still gives the raw bytes."
        )


class SyncBoundaryError(ResurrectorError):
    """Raised when interpolation can't bracket an anchor timestamp.

    Only raised when ``boundary='error'``. Default is ``boundary='null'``
    which emits a missing value at the boundaries instead (NaN in
    numeric columns).
    """

    def __init__(self, topic_name: str, anchor_ts: int, position: str):
        self.topic_name = topic_name
        self.anchor_ts = anchor_ts
        self.position = position  # "before_first" | "after_last" | "no_data"
        super().__init__(
            f"Interpolation failed for topic {topic_name!r} at anchor "
            f"timestamp {anchor_ts}: {position}. "
            f"Pass boundary='null' (default), 'drop', or 'hold' to tolerate."
        )


class InvalidTimeWindowError(ResurrectorError, ValueError):
    """Raised when a time window to explain or report on holds no time.

    It ends at or before its start, or lies outside the bag. A ValueError
    too, so existing ``except ValueError`` handlers keep working.
    """

    def __init__(self, start_sec: float, end_sec: float, duration_sec: float):
        self.start_sec = start_sec
        self.end_sec = end_sec
        self.duration_sec = duration_sec
        if start_sec > duration_sec:
            problem = f"The window starts at {start_sec:g} s, after the bag ends"
        elif end_sec < 0:
            problem = f"The window ends at {end_sec:g} s, before the bag starts"
        elif end_sec <= start_sec:
            problem = f"The window ends at {end_sec:g} s, which isn't after its start at {start_sec:g} s"
        else:
            problem = f"The window {start_sec:g} to {end_sec:g} s isn't in the bag"
        super().__init__(
            f"{problem}. Pick a window between 0 and {sec_text(duration_sec, 3)} s, "
            f"counted from the bag's first message."
        )


class AgentInstallError(ResurrectorError):
    """``resurrector agent install / uninstall`` refused, or a host CLI it ran failed.

    The installer plans every change before it writes, so a refusal means
    nothing was written; the message names the file and what to do next.
    """


class AgentConfigError(AgentInstallError):
    """A host config ``agent install`` won't edit: not valid JSON or TOML, JSON
    with comments, or a ``resurrector`` definition it can't change without
    touching the user's settings. The message carries the entry to paste
    by hand when there is one.
    """


class PathNotAllowedError(ResurrectorError, ValueError):
    """A path is outside the folders Resurrector may read or write.

    Raised by :func:`resurrector.core.paths.validate_path`. The dashboard
    maps ``reason="outside_roots"`` to HTTP 403 and the others to 400;
    the agent tools return it as the ``path_not_allowed`` error.

    Attributes
    ----------
    path : str
    reason : str
        ``"traversal"`` (a ``..`` component), ``"invalid"`` (a null
        character, which no file name can have) or ``"outside_roots"``.
    allowed_roots : list
    how : str
        How to allow it as well, see
        :func:`~resurrector.core.paths.how_to_allow`.
    """

    def __init__(self, path: str, reason: str, allowed_roots: list | None = None, how: str = ""):
        self.path = path
        self.how = how
        self.reason = reason
        self.allowed_roots = list(allowed_roots or [])
        if reason == "traversal":
            message = "Path must not contain '..' components"
        elif reason == "invalid":
            message = f"{path!r} isn't a path: it has a null character in it."
        else:
            roots_str = ", ".join(str(r) for r in self.allowed_roots) or "none"
            message = (
                f"Path '{path}' is outside the allowed roots. "
                f"Currently allowed: {roots_str}. "
                + (how or "RESURRECTOR_ALLOWED_ROOTS replaces that list")
            )
        super().__init__(message)


# ---------------------------------------------------------------- datasets
# Raised by resurrector.core.dataset.DatasetManager, which re-exports them.


class DatasetNotFoundError(ResurrectorError, KeyError):
    """A dataset, or a version of one, that the index doesn't have.

    A ``KeyError``, which :meth:`~resurrector.core.dataset.DatasetManager.create_version`
    and :meth:`~resurrector.core.dataset.DatasetManager.export_version`
    raised before this class (the dashboard answers it with a 404).
    """

    def __init__(self, name: str, version: str | None = None):
        self.name = name
        self.version = version
        if version is None:
            self.message = f"Dataset '{name}' not found"
        else:
            self.message = f"Version '{version}' not found for dataset '{name}'"
        super().__init__(self.message)

    def __str__(self) -> str:
        # KeyError's own __str__ would quote the whole message.
        return self.message


class DatasetExistsError(ResurrectorError, ValueError):
    """:meth:`~resurrector.core.dataset.DatasetManager.create` named a
    dataset that exists, or
    :meth:`~resurrector.core.dataset.DatasetManager.create_version` a
    version the dataset already has.

    A ``ValueError``. The dashboard answers it with a 409.

    ``taken`` is the name that is there if it differs, in upper and lower
    case only: on macOS and Windows both would export to one folder.
    """

    def __init__(self, name: str, version: str | None = None, taken: str | None = None):
        self.name = name
        self.version = version
        if taken not in (None, name if version is None else version):
            of = f"Dataset '{name}' has a version" if version is not None else "There is a dataset"
            self.message = (f"{of} '{taken}' already, and on macOS and Windows '{name if version is None else version}' "
                            f"would export to the same folder")
        elif version is None:
            self.message = f"Dataset '{name}' already exists"
        else:
            self.message = f"Dataset '{name}' already has version '{version}'"
        super().__init__(self.message)


class InvalidDatasetVersionError(ResurrectorError, ValueError):
    """:meth:`~resurrector.core.dataset.DatasetManager.create_version` got
    settings its export would fail on: a bag path that isn't there, a
    topic a bag doesn't have, a format no exporter writes, or an unknown
    sync method. Raised before
    anything is stored, so the mistake shows when the version is added,
    not at ``export_version``. The dashboard answers it with a 400.

    Attributes:
        missing_bags: Bag paths that don't exist.
        unknown_topics: ``(bag, topics it doesn't have, topics it has)``
            for each bag that lacks one.
        export_format: The unknown format as text (``"None"`` for a
            ``None`` format), or ``None`` if the format is fine.
        sync_method: The unknown sync method as text, or ``None`` if it
            is fine.
    """

    def __init__(
        self,
        missing_bags: list[str] | None = None,
        export_format: str | None = None,
        sync_method: str | None = None,
        unknown_topics: list[tuple[str, list[str], list[str]]] | None = None,
    ):
        # Imported here: export and sync import this module.
        from resurrector.core.export import EXPORT_FORMATS
        from resurrector.core.sync import unknown_method

        self.missing_bags = list(missing_bags or [])
        self.export_format = export_format
        self.sync_method = sync_method
        self.unknown_topics = list(unknown_topics or [])
        parts = []
        if self.missing_bags:
            noun = "Bag" if len(self.missing_bags) == 1 else "Bags"
            parts.append(f"{noun} not found: {', '.join(self.missing_bags)}.")
        if export_format is not None:
            parts.append(f"Unknown export format '{export_format}'; "
                         f"choose one of: {', '.join(EXPORT_FORMATS)}.")
        if sync_method is not None:
            parts.append(unknown_method(sync_method))
        for bag, topics, available in self.unknown_topics:
            parts.append(f"{os.path.basename(bag)} has no {', '.join(topics)}. "
                         f"Topics in it: {', '.join(available) or 'none'}.{comma_note(topics, available)}")
        self.message = " ".join(parts)
        super().__init__(self.message)


class IndexUnusableError(ResurrectorError):
    """The bag index can't be read: damaged, on a full disk, or open in
    another program. ``problem`` says which, and what to do."""

    def __init__(self, path: object, problem: str):
        self.path = path
        self.problem = problem
        super().__init__(f"Can't read the index {path}: {problem}")


class BagChangedError(ResurrectorError, ValueError):
    """A dataset version's bag isn't the file it was when the version was
    made, so its export would hold other data under the same version."""

    def __init__(self, bag: str | os.PathLike, dataset: str, version: str):
        self.bag = bag
        super().__init__(
            f"{os.fspath(bag)} has changed since version '{version}' of '{dataset}' was made, so exporting it "
            f"would give different data under the same version. Nothing was exported. Put the original bag "
            f"back, or add a new version with this one."
        )


class InvalidRepoIdError(ResurrectorError, ValueError):
    """A Hugging Face repo id that isn't ``owner/name``. Raised before
    anything is written or uploaded, dry run included."""

    def __init__(self, repo_id: object):
        self.repo_id = repo_id
        super().__init__(
            f"{repo_id!r} isn't a Hugging Face repo id. Use owner/name, such as my-org/pick-place, with "
            f"letters, digits, '-', '_' and '.' in each part."
        )


class NotADatasetError(ResurrectorError, ValueError):
    """A folder ``publish`` can't put in one repo: there is no data in it, or
    the datasets are in folders inside it. Raised before anything is written
    or uploaded, dry run included.

    ``inside`` is those folders, relative to ``folder``."""

    def __init__(self, folder: Path, inside: Sequence[str] = (), *, lerobot: bool = False):
        self.folder, self.inside = folder, list(inside)
        if not inside:
            super().__init__(f"There is no data in {folder}. Give the folder that `resurrector export` or "
                             f"`dataset export` wrote.")
            return
        shown = str(folder / self.inside[0]) if len(self.inside) == 1 else ", ".join(self.inside[:5])
        more = f" and {len(self.inside) - 5} more" if len(self.inside) > 5 else ""
        if lerobot:
            what = ("holds LeRobot datasets in folders of their own" if len(self.inside) > 1
                    else "holds a LeRobot dataset in a folder of its own")
            super().__init__(f"{folder} {what}, and LeRobot loads one dataset per repo. Publish "
                             f"{'each to a repo of its own' if len(self.inside) > 1 else 'that folder'}: {shown}{more}.")
        else:
            super().__init__(f"{folder} isn't a dataset itself. Publish the dataset inside it: {shown}{more}."
                             if len(self.inside) == 1 else
                             f"{folder} isn't a dataset itself. Publish the datasets inside it, each to a repo of "
                             f"its own: {shown}{more}.")


class PublishError(ResurrectorError):
    """Hugging Face refused or never got an upload, or the dataset folder
    has a README.md of its own where the card goes. The message says what to
    do about it; the folder is untouched but for its card."""


class ContractError(ResurrectorError, ValueError):
    """A contract that can't be used: not valid JSON or YAML, an unknown
    key, or a value of the wrong type.

    Unknown keys are refused rather than ignored: a misspelled rule
    (``min_rate_hz`` instead of ``rate_hz.min``) would otherwise be dropped
    and the CI gate would pass every bag. Keys that start with ``_`` are
    notes and are allowed anywhere.

    Attributes:
        problem: What's wrong, one line.
        where: Which part of the contract (``topic /camera, rate_hz.min``), or None.
        path: The contract file, or None when it came from a dict.
    """

    def __init__(self, problem: str, where: str | None = None, path: str | None = None):
        self.problem = problem
        self.where = where
        self.path = None if path is None else str(path)
        loc = ", ".join(x for x in (self.path, where) if x)
        self.message = f"{loc}: {problem}" if loc else problem
        super().__init__(self.message)


class BenchmarkFileError(ResurrectorError, ValueError):
    """A metric spec or baseline file that can't be used: not valid JSON, or
    an entry that would make a metric pass without being compared.

    Attributes:
        problem: What's wrong, one line.
        path: The file, or None when it came from a dict.
    """

    def __init__(self, problem: str, path: str | None = None):
        self.problem = problem
        self.path = None if path is None else str(path)
        self.message = f"{path}: {problem}" if path else problem
        super().__init__(self.message)


class UnreadableBagError(ResurrectorError, ValueError):
    """A bag that can't be read: empty, not an MCAP file, cut off mid-write,
    or without the index every reader needs.

    A ``ValueError``: the dashboard's export route answers one with a 400,
    as it does for other problems with the bags' contents.

    Attributes:
        path: The bag's path, as the caller gave it.
        reason: The reader's error (``struct.error`` or ``McapError``).
        why: What's wrong with the file and what to do.
        also: The errors of other bags the same call couldn't read (a diff of two damaged ones).
    """

    also: tuple[UnreadableBagError, ...] = ()

    def __str__(self) -> str:
        return " ".join([super().__str__(), *map(str, self.also)])

    def __init__(self, path: str, reason: BaseException, why: str | None = None):
        self.path = str(path)
        self.reason = reason
        self.why = why or _why_unreadable(self.path)
        self.message = f"Can't read {self.path}: {self.why}"
        super().__init__(self.message)


class IncompleteBagError(UnreadableBagError):
    """One of a split recording's files isn't in its folder. The others read;
    this is for what would take one of them for all of the recording: a
    comparison of two bags, or a ``baseline`` that later ones are compared
    with. ``reason`` is the FileNotFoundError."""

    def __init__(self, path: str, note: str, baseline: bool = False):
        super().__init__(path, FileNotFoundError(note), (
            f"{note} Copy it into the folder. To {'use' if baseline else 'compare'} this file as it is, "
            f"copy the file to another folder and {'use' if baseline else 'compare'} the copy."))
        self.message = f"Can't {'make a baseline from' if baseline else 'compare'} {self.path}: {self.why}"
        self.args = (self.message,)


DAMAGED_PARTS_NAMED = 5  # of a bag damaged in many places


class DamagedBagError(UnreadableBagError):
    """One part of a bag is damaged; the rest, if there is any, still reads.

    Raised when a read reaches a chunk whose bytes don't match their
    checksum, don't decompress, or don't parse. A read that doesn't need
    that chunk (another time range) works.

    Attributes:
        start_sec, end_sec: The damaged part, in seconds from the bag's start.
            A read that ends at ``start_sec`` or starts at ``end_sec`` leaves it out.
        before, after: Whether the bag has messages before and after that part.
            With neither, as in a short bag of one chunk, no time range helps.
        parts: Every damaged part that is known, as ``(start_sec, end_sec)``.
        all_parts: Whether ``parts`` is all there is. A read stops at the
            first; a scan and a health check find them all.
        reasons: What is wrong in them, each kind of damage once.
        anywhere: Messages are missing and nothing in the file tells where,
            so that no part of it is known to be whole.
    """

    def __init__(self, path: str, reason: BaseException, start_sec: float, end_sec: float,
                 bag_end_sec: float | None = None, anywhere: bool = False):
        self.reason = reason
        self.anywhere = anywhere
        self.start_sec = start_sec
        self.end_sec = end_sec
        self.before = start_sec > 0
        self.after = bag_end_sec is None or end_sec <= bag_end_sec
        self.parts = [(start_sec, end_sec)]
        self.all_parts = False
        self.reasons = [str(reason)]
        self._explain(path)

    def _explain(self, path: str) -> None:
        how, rest = "(--start and --end of export and report, or time_slice(start, end) in Python)", ""
        if self.before or self.after:
            rest = (f" The rest of it still reads, with a time range that leaves {'those parts' if self.parts[1:] else 'that part'} "
                    f"out {how}." if self.all_parts else
                    f" A time range that leaves that part out {how} still reads, unless there is more damage: "
                    f"`{command_line('health', Path(path))}` names all of it.")
        if self.anywhere:
            rest = (" The mcap command-line tool (https://mcap.dev/guides/cli) can save the messages that are there: "
                    f"mcap recover {shlex.quote(str(path))} -o fixed.mcap")
        super().__init__(path, self.reason, f"{self.what} {COPY_AGAIN}{rest}")

    def together_with(self, others: list[DamagedBagError]) -> DamagedBagError:
        """This error for the bag's ``others`` too, its damaged parts after
        this one."""
        last = max(others, key=lambda e: e.end_sec, default=self)
        parts: list[tuple[float, float]] = []
        for start, end in sorted([self.parts[0], *(e.parts[0] for e in others)]):
            if parts and start <= parts[-1][1]:
                parts[-1] = (parts[-1][0], max(end, parts[-1][1]))
            else:
                parts.append((start, end))
        return DamagedBagError.known(self.path, {
            "parts": parts, "before": self.before, "after": last.after,
            "anywhere": any(e.anywhere for e in (self, *others)),
            "reasons": list(dict.fromkeys(why for e in (self, *others) for why in e.reasons))}, self.reason)

    def as_known(self) -> dict:
        """All there is to say of the bag's damage, for :meth:`known`. As JSON
        it can be kept, so that nothing has to read the bag for it again."""
        return {"parts": self.parts, "before": self.before, "after": self.after, "reasons": self.reasons,
                "anywhere": self.anywhere}

    @classmethod
    def known(cls, path: str, damage: dict, reason: BaseException | None = None) -> DamagedBagError:
        """The error for a bag whose damage is all known."""
        parts = [(float(start), float(end)) for start, end in damage["parts"]]
        e = cls(path, reason or ValueError(damage["reasons"][0]), *parts[0])
        e.parts, e.before, e.after, e.reasons = parts, damage["before"], damage["after"], list(damage["reasons"])
        e.all_parts, e.anywhere = True, damage.get("anywhere", False)
        e._explain(path)
        return e

    @property
    def readable(self) -> list[tuple[float | None, float | None]]:
        """The time ranges ``(start, end)`` between the known parts, in
        seconds. None is the bag's own start or end."""
        ranges: list[tuple[float | None, float | None]] = [(None, self.parts[0][0])] if self.before else []
        ranges += [(end, start) for (_, end), (start, _) in zip(self.parts, self.parts[1:])]
        return ranges + ([(self.parts[-1][1], None)] if self.after else [])

    @property
    def what(self) -> str:
        why = "; ".join(self.reasons)
        if self.anywhere:
            return f"some of its messages are missing, and nothing tells which ({why})."
        if not (self.before or self.after):
            return f"all of its data is damaged ({why})."
        return f"its data {self.where} is damaged ({why})."

    @property
    def where(self) -> str:
        """The damaged parts, as "from 1.000 s to 2.000 s and from ..."."""
        named = [f"from {sec_text(start, 3)} s to {sec_text(end, 3)} s" for start, end in self.parts[:DAMAGED_PARTS_NAMED]]
        if more := len(self.parts) - len(named):
            named.append(f"in {more} more part{'s' if more > 1 else ''}")
        return named[0] if len(named) == 1 else f"{', '.join(named[:-1])} and {named[-1]}"


class ImpossibleTimeError(UnreadableBagError):
    """A message's log time is 2**63 ns or later (the year 2262), which no
    table, index or plot can hold. In practice the recorder's clock, or the
    program that wrote the file, was wrong.

    Attributes:
        topic: The first such message's topic.
        log_time_ns: Its log time.
        before_sec: A time range that ends here leaves every such message out,
            in seconds from the bag's start; None when no message comes before.
    """

    def __init__(self, path: str, topic: str, log_time_ns: int, before_sec: float | None):
        self.topic = topic
        self.log_time_ns = log_time_ns
        self.before_sec = before_sec
        rest = (
            "No message comes before it, so the times have to be fixed where the bag was written."
            if before_sec is None else
            f"The messages before it still read, with a time range that ends by {sec_text(before_sec, 3)} s "
            f"(--end {sec_text(before_sec, 3)} of export and report, or time_slice(0, {sec_text(before_sec, 3)}) in Python)."
        )
        super().__init__(path, ValueError(f"log time {log_time_ns}"), (
            f"{topic} has a message at log time {log_time_ns} ns, past the year 2262, "
            f"so it isn't a real time. {rest}"
        ))


class ConversionError(ResurrectorError, NotImplementedError):
    """A ``.bag`` or ``.db3`` recording that couldn't be converted to MCAP.

    A ``NotImplementedError`` (and so a ``RuntimeError``), which opening one
    has always raised.

    Attributes:
        path: The recording.
        why: What went wrong and what to do.
        missing: What has to be installed first (``"mcap"``, ``"ros2"`` or
            ``"ros2-mcap-plugin"``), or None when the converter ran and failed.
    """

    def __init__(self, path: str | os.PathLike, why: str, missing: str | None = None):
        self.path = os.fspath(path)
        self.why = why
        self.missing = missing
        self.message = f"Can't read {self.path}: {why}"
        super().__init__(self.message)


def bag_problem(e: BaseException) -> str:
    """What's wrong with a bag that failed to open or read, and what to do,
    for a line that already names the bag."""
    if getattr(e, "why", None):
        return e.why
    if isinstance(e, OSError) and e.strerror:
        return e.strerror.lower()  # its own text repeats the path
    text = str(e)
    if isinstance(e, (ResurrectorError, ValueError, NotImplementedError, OSError)) and text:
        return text
    return f"{type(e).__name__}: {text}" if text else type(e).__name__


def _why_unreadable(path: str) -> str:
    try:
        with open(path, "rb") as f:
            head = f.read(8)
    except OSError:
        head = None
    if head == b"":
        return "the file is empty (0 bytes)"
    if head is not None and head != b"\x89MCAP0\r\n":
        return "it isn't an MCAP file"
    return (
        "it was cut off or damaged, or is still being recorded, so it has no usable index. If the "
        "recording is over, the mcap command-line tool (https://mcap.dev/guides/cli) can usually "
        f"rebuild it: mcap recover {shlex.quote(path)} -o fixed.mcap"
    )
