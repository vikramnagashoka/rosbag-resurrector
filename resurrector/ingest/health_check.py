"""Automated quality validation for bag files.

Gives a health score (0-100) per bag and per topic, and an issue for
everything that lowers it:

- Missing messages: single drops (counted) and time gaps (listed)
- Rate changes: a stretch where a topic published more slowly, or faster
- Silences that every topic shares: the recorder's or its clock's, so told once
  for the bag and not as a gap of each topic
- Out-of-order timestamps: a log time that steps back in the file, and a
  ``header.stamp`` that steps back, stands still or is unset on some messages
  (types that start with a Header)
- Log times that can't be right: 0, a month or more from the rest of the bag,
  or the same for every message
- Topics that start late, end early or recorded nothing
- Message size anomalies

One pass over message headers, with memory bounded per topic: messages wait
in a small buffer (``TopicHealthState``), are judged a block at a time
against the topic's typical interval and size, and only counters and the
worst events are kept. ``BagFrame.health_report()`` drives it; the bulk
``HealthChecker.run_all_checks(topic_timestamps=...)`` runs the same code on
timestamps the caller collected.

Topics without a steady rate (events, logs) and latched topics have no rate
to fall short of, so those checks skip them. Where several nodes publish on one
topic (``/tf``), or one with very uneven intervals, what is steady is how many
messages come in a while, and that is judged (see :mod:`resurrector.ingest.pace`).

Times alone can't tell everything apart. A topic that lost most of its messages
looks like one that publishes now and then, two nodes with different rates like
one that lost every third message, and a node that pauses in every cycle like one
that lost those: a WARNING names both readings, and costs one point. What a score leaves out (a topic with under 10 messages, stamps of
another clock) is an INFO issue that names the topics.

A recorder's clock that was set back is told once for the bag, and the topics are
judged as if it hadn't been (see :mod:`resurrector.ingest.clock`).
"""

from __future__ import annotations

import copy
import heapq
import html
import math
from array import array
from bisect import bisect_left
from dataclasses import dataclass, field, fields
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, NamedTuple, Sequence

import numpy as np

from resurrector.core.bag_text import length_text, rate_text, time_text
from resurrector.core.units import at_most, ms_to_ns, number, sec_to_ns
from resurrector.ingest.clock import Clock, undo_in
from resurrector.ingest.pace import FAR_NS as _FAR_NS
from resurrector.ingest.pace import SHORTEST_PERIOD_NS as _SHORTEST_PERIOD_NS
from resurrector.ingest.pace import FEW_INTERVALS, Counts, Pauses, Stretch, Tally, at_the_same_time, pace_of
from resurrector.ingest.pace import sent_every, typical_interval  # noqa: F401 (for callers from before 0.10)


class Severity(Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


@dataclass
class HealthIssue:
    """A single quality issue detected in a bag or topic.

    ``start_time_ns``/``end_time_ns`` are the messages' own times. A float
    of today's epoch seconds is off by up to 120 ns, so it can't be turned
    back into them.
    """
    check_name: str
    severity: Severity
    message: str
    topic: str | None = None
    start_time_sec: float | None = None
    end_time_sec: float | None = None
    details: dict[str, Any] = field(default_factory=dict)
    start_time_ns: int | None = None
    end_time_ns: int | None = None


def _span_of(start_ns: int, end_ns: int) -> dict[str, Any]:
    """An issue's time fields: epoch seconds, and the exact nanoseconds."""
    start_ns, end_ns = int(start_ns), int(end_ns)
    return {"start_time_sec": start_ns / 1e9, "end_time_sec": end_ns / 1e9,
            "start_time_ns": start_ns, "end_time_ns": end_ns}


@dataclass
class HealthResult:
    """Result of a single health check."""
    check_name: str
    passed: bool
    score: int  # 0-100
    issues: list[HealthIssue] = field(default_factory=list)
    details: dict[str, Any] = field(default_factory=dict)

    # Short on purpose, here and below: a topic can have 100 issues or more,
    # and the dataclass's own repr would print each of them.
    def __repr__(self) -> str:
        return f"HealthResult({self.check_name!r}, score={self.score}, {_tally(self.issues)})"


@dataclass
class TopicHealth:
    """Health summary for a single topic."""
    topic: str
    score: int
    results: list[HealthResult] = field(default_factory=list)
    issues: list[HealthIssue] = field(default_factory=list)
    empty: bool = False  # recorded no messages: nothing to score, left out of the bag's average

    @property
    def state(self) -> str:
        """One word for a table: EMPTY, OK, or WARN, BAD or ERROR with the score.

        An issue counts whatever the score: a two-second outage in a long
        bag is an error at 96.
        """
        if self.empty:
            return "EMPTY"
        severities = {i.severity for i in self.issues}
        if severities & {Severity.ERROR, Severity.CRITICAL}:
            return f"ERROR({self.score})"
        if self.score < 70:
            return f"BAD({self.score})"
        return f"WARN({self.score})" if self.score < 90 or Severity.WARNING in severities else "OK"

    def __repr__(self) -> str:
        score = "empty" if self.empty else f"score={self.score}"
        return f"TopicHealth({_cut(self.topic)!r}, {score}, {_tally(self.issues)})"


@dataclass
class BagHealthReport:
    """Complete health report for a bag file."""
    score: int  # None in the CLI's stand-in for a bag that can't be judged
    topic_scores: dict[str, TopicHealth] = field(default_factory=dict)
    results: list[HealthResult] = field(default_factory=list)
    issues: list[HealthIssue] = field(default_factory=list)
    recommendations: list[str] = field(default_factory=list)
    bag_start_ns: int = 0
    ignored_topics: list[str] = field(default_factory=list)  # the bag's topics that HealthConfig.ignore_topics names

    @property
    def warnings(self) -> list[HealthIssue]:
        return [i for i in self.issues if i.severity == Severity.WARNING]

    @property
    def errors(self) -> list[HealthIssue]:
        return [i for i in self.issues if i.severity in (Severity.ERROR, Severity.CRITICAL)]

    def issues_by_check(self) -> list[HealthIssue]:
        """The issues with one line per topic and check, most severe first.

        This is what the terminal and a notebook show. A topic with 80 gaps
        has 80 entries in ``issues`` and one here: how many there are, the
        longest and when it was, and the messages missing in all. Its
        severity is that of the worst one.
        """
        lines = []
        for th in self.topic_scores.values():
            told = [_in_one_line(r, self.bag_start_ns / 1e9) for r in th.results if r.issues]
            lines += told or th.issues  # a topic without messages has a note and no results
        lines += [i for i in self.issues if i.topic is None]
        return _worst_first(lines)

    def _worst_topics(self) -> list[TopicHealth]:
        scored = [th for th in self.topic_scores.values() if not th.empty and th.score < 100]
        return sorted(scored, key=lambda th: th.score)

    def __repr__(self) -> str:
        worst = ", ".join(f"{_cut(th.topic)} {th.score}" for th in self._worst_topics()[:5])
        return (f"BagHealthReport(score={self.score}, topics={len(self.topic_scores)}, {_tally(self.issues)}"
                + (f", worst: {worst}" if worst else "") + ")")

    def _repr_html_(self) -> str:
        """What a notebook shows: the score, and the first lines of ``issues_by_check()``."""
        def cell(tag: str, text: str, style: str = "") -> str:
            return (f'<{tag} style="text-align:left;vertical-align:top;padding:4px 8px;'
                    f'border-bottom:1px solid rgba(128,128,128,0.4);{style}">{html.escape(text)}</{tag}>')

        lines = [i for i in self.issues_by_check() if i.severity is not Severity.INFO]
        rows = "".join("<tr>" + "".join((
            cell("td", i.severity.value.upper()),
            cell("td", _cut(i.topic or "-", 200), "font-family:monospace;overflow-wrap:anywhere;"),
            cell("td", i.check_name),
            cell("td", _cut(i.message, 400)),
        )) + "</tr>" for i in lines[:_HTML_LINES])
        table = (
            '<table style="border-collapse:collapse;font-size:13px"><thead><tr>'
            + "".join(cell("th", t) for t in ("Severity", "Topic", "Check", "What was found"))
            + f"</tr></thead><tbody>{rows}</tbody></table>"
        ) if rows else "<div>Nothing wrong found.</div>"
        more = len(lines) - _HTML_LINES
        return (
            f"<div><div><b>Health: {self.score}/100</b> &nbsp;|&nbsp; {len(self.topic_scores)} topics "
            f"&nbsp;|&nbsp; {len(self.errors)} errors &nbsp;|&nbsp; {len(self.warnings)} warnings</div>{table}"
            + (f"<div>and {more} more: report.issues_by_check() has them, report.issues every single one</div>"
               if more > 0 else "") + "</div>"
        )


# From harmless to worst.
_RANK = list(Severity)
# How many lines a notebook shows.
_HTML_LINES = 20


def _cut(text: str, length: int = 80) -> str:
    """Names and messages come from the bag and can be any length."""
    return text if len(text) <= length else text[:length - 3] + "..."


def _worst_first(issues: list[HealthIssue]) -> list[HealthIssue]:
    return sorted(issues, key=lambda i: -_RANK.index(i.severity))


def _tally(issues: list[HealthIssue]) -> str:
    errors = sum(i.severity in (Severity.ERROR, Severity.CRITICAL) for i in issues)
    warnings = sum(i.severity is Severity.WARNING for i in issues)
    return f"errors={errors}, warnings={warnings}, notes={len(issues) - errors - warnings}"


@dataclass
class HealthConfig:
    """Configurable thresholds for health checks: ``bf.health_report(config=HealthConfig(...))``.

    Override defaults for different robot platforms — a humanoid at 200Hz IMU
    needs different thresholds than a drone at 10Hz lidar. "Typical interval"
    below is the time between most of a topic's messages: the median, without
    the intervals that lost messages made longer.
    """
    # Message rate stability: flag a stretch whose intervals are all longer than
    # the typical one by more than this drop in rate. Where several nodes publish, or
    # one unevenly, how many messages come is judged, from 8% fewer on unless you set this...
    rate_drop_threshold: float = 0.25  # 25% drop
    rate_drop_window_ms: float = 500.0  # ...if the stretch lasts longer than this

    # Time gaps: list intervals > gap_multiplier * typical interval. A single
    # missing message makes one of about 2: it counts as missing (from 1.5 on,
    # whatever you set), but is only listed if you set this under 2.
    gap_multiplier: float = 2.0

    # Topic completeness: flag if topic starts/ends beyond this fraction of bag duration
    completeness_threshold: float = 0.05  # 5%

    # Message size anomalies: flag if size deviates more than this fraction from median
    size_deviation_threshold: float = 0.5  # 50%

    # Topics to leave out: no score, no issues. For one that publishes only on
    # events, whose silences look like gaps.
    ignore_topics: Sequence[str] = ()

    # A silence shared by every topic (a pause, or a clock that was set): the shortest to flag, in seconds
    clock_jump_min_sec: float = 1.0
    # ...and at least this many of the fastest topic's typical intervals
    clock_jump_multiplier: float = 100.0

    # Minimum messages per topic to run rate/gap/start/end checks
    min_messages_for_rate_check: int = 10
    min_messages_for_size_check: int = 10

    # Weights for aggregate scoring
    weights: dict[str, int] = field(default_factory=lambda: {
        "message_rate_stability": 25,
        "time_gaps": 25,
        "timestamp_ordering": 20,
        "topic_completeness": 15,
        "message_size_anomalies": 15,  # only in the total: odd sizes are a warning, a point at most
    })

    # When missing messages are an ERROR, which fails `qc --fail-on-error`,
    # and not a WARNING: a gap that lasts this long, and 5 typical intervals
    # (of a topic judged by how many messages come, 5 of its longest usual silences)
    # or more (set it to 0 to go by those 5 alone), or a slower rate with that
    # long between its messages...
    gap_error_min_sec: float = 1.0
    # ...or a topic that lost this share of its messages, in gaps and drops together.
    loss_error_threshold: float = 0.2  # 20%
    # Out-of-order log times: an ERROR from this step back on. Less is a recorder
    # with several threads or queues, and reading a bag puts it right: it sorts.
    out_of_order_error_min_ms: float = 100.0

    def __post_init__(self) -> None:
        if isinstance(self.ignore_topics, str):
            raise TypeError(f"ignore_topics must be a list of topic names, not one string: "
                            f"pass [{self.ignore_topics!r}].")
        for f in fields(self):
            if isinstance(f.default, (int, float)):
                number(f.name, getattr(self, f.name))
        for check, weight in self.weights.items():
            number(f"weights[{check!r}]", weight, finite=True)


# ---------------------------------------------------------------------------
# Streaming state
# ---------------------------------------------------------------------------

# How many of a topic's silences are kept, to find those that every topic shares.
_MOST_SILENCES = 2048

# Fewer than this say less: see _count_steady.
_FEW_MESSAGES = 60

# How many issues to list per check per topic: the largest ones. The rest
# are counted, and one summary issue gives the totals.
MAX_INLINE_ISSUES = 100

# Messages of a topic are judged this many at a time, with NumPy. Bigger blocks
# are hardly faster, and with hundreds of topics their buffers add up.
BLOCK_MESSAGES = 128
# Without a typical interval up front, a topic waits for this many messages
# and is judged by their median: exact for every topic with no more than that.
EXACT_MESSAGES = 1024

# How many slow intervals may wait to become a rate drop: 500 ms of a 16 kHz topic.
_LONGEST_WAIT = 8192

# A silence of this many typical intervals or more is an outage.
_OUTAGE = 5.0
# A rate drop is this many long intervals in a row; fewer are gaps. As long as
# outages, but all alike: this many.
_MIN_SLOW_RUN, _MIN_IDLE_RUN = 3, 10
# How many intervals before a long one can make up for it.
_LOOK_BACK = 6
# A rise in the rate brings at least this many messages more than usual.
_FAST_BY = 3.0
# Times stepping back by less are how a multi-threaded recorder writes, not a fault.
_BACKSTEP_NS = 1_000_000
# header.stamp stepping back on more than this share of a topic's messages
# means several publishers on it, each with its own delay.
_MANY_PUBLISHERS = 0.05

_NEVER = 2**62
_YEAR_2000_NS = 946_684_800 * 10**9
# A message of a send that comes within so many sends was late, not lost.
_MADE_UP_IN = 8
# A topic whose messages all came within this is one burst, not a rate.
_ONE_BURST_NS = 10_000_000

# header.stamp standing still for this long, over this many messages.
_STUCK_NS, _STUCK_MESSAGES = 10**9, 10

# Topics that publish once and stay latched, whatever else is recorded.
_LATCHED = {"tf_static", "robot_description", "map", "map_metadata"}
# Topics of every ROS 2 node that carry events: never sent at a rate.
_EVENTS = {"rosout", "parameter_events"}

# What share of the checks' score each fault costs. Missing messages: with
# their weight of 25 in 100, the topic loses one point per percent missing,
# and isn't capped at those 25. The same for a topic that is gone before the
# end, whose check has a weight of 15.
_GAP_COST, _END_COST, _RATE_COST, _ORDER_COST = 4, 100 / 15, 2, 10
# So many drops, for more than half of the time in all, are one of two rates.
_SWINGS = 10
# The most that silences of the whole recording and a clock set back cost the bag: a
# point per percent of silence, and _STEP_COST for each step back.
_PAUSE_COST, _STEP_COST = 20, 5

# Of a topic judged by its count: from this share of messages more or fewer on, its rate changed,
# so that one node of twelve that stops is told. A rate_drop_threshold you set counts here too.
_LEAST_CHANGE = 0.08
# From this spread of a sender's intervals on, a few are 1.5 times as long by chance.
_UNEVEN = 1 / 7
# How near its end a recording may lose a topic before that's told, whatever the length.
_LATEST_END_NS = 10 * 10**9


class _Largest:
    """Counts events and keeps the largest, with their times. Reserve a place
    for each possible recorder pause until we know which gaps belong to the topic."""

    __slots__ = ("count", "first", "last", "_heap", "reserve")

    def __init__(self, reserve: int = 0) -> None:
        self.reserve = reserve
        self.count = 0
        self.first: int | None = None  # start of the earliest event
        self.last: int | None = None   # end of the latest one
        self._heap: list[tuple] = []

    def add(self, size: float, start: int, end: int, *details: Any) -> None:
        self.count += 1
        self.first = start if self.first is None else min(self.first, start)
        self.last = end if self.last is None else max(self.last, end)
        item = (size, start, end, *details)
        if len(self._heap) < MAX_INLINE_ISSUES + self.reserve:
            heapq.heappush(self._heap, item)
        elif item > self._heap[0]:
            heapq.heapreplace(self._heap, item)

    def __len__(self) -> int:
        return len(self._heap)

    def remove(self, item: tuple) -> None:
        if item in self._heap:
            self._heap.remove(item)
            heapq.heapify(self._heap)
        self.count -= 1
        if self.count == len(self._heap):  # else the ends are those of one that isn't listed
            self.first = min((e[1] for e in self._heap), default=None)
            self.last = max((e[2] for e in self._heap), default=None)

    def listed(self, *, include_reserve: bool = False) -> list[tuple]:
        """``(size, start, end, *details)`` of the kept events, in time order."""
        events = self._heap
        if not include_reserve and len(events) > MAX_INLINE_ISSUES:
            events = heapq.nlargest(MAX_INLINE_ISSUES, events)
        return sorted(events, key=lambda e: (e[1], e[2]))


class _Stretches(_Largest):
    """Stretches above the usual rate, or below it: ``(length, start, end, messages)``."""

    __slots__ = ("_one",)

    def __init__(self) -> None:
        super().__init__()
        self._one: tuple[tuple, int, int] | None = None  # the last one, its intervals, how many the topic had at its end

    def join(self, start: int, end: int, n: int, upto: int, state: TopicHealthState, config: HealthConfig) -> None:
        """Add one of ``n`` intervals, of which the last is the topic's ``upto``-th, or make the last one that
        much longer: they are one, cut in two by a message that came late, unless the usual rate came back in
        between."""
        if self._one is not None:
            last, n_last, upto_last = self._one
            between, sent = start - last[2], upto - n - upto_last
            usual = abs(sent * state.interval_ns - between) < config.rate_drop_threshold * between
            silent = sent * last[0] / n_last < 0.5 * between
            if not usual and (between <= ms_to_ns(config.rate_drop_window_ms, bound="max") or not silent):
                self.remove(last)
                start, n = last[1], upto - upto_last + n_last
        item = (end - start, start, end, n * state.each)
        self.add(*item)
        self._one = item, n, upto


def _with_silences(spans: np.ndarray, times: np.ndarray, at_least: float) -> np.ndarray:
    """``spans``, rows of [last message before, first after], and those of ``at_least`` ns
    between these sorted times: the _MOST_SILENCES longest, in time order."""
    d = np.diff(times)
    long = np.flatnonzero((d >= at_least) & (d <= _FAR_NS))
    if not len(long):
        return spans
    spans = np.concatenate([spans, np.stack([times[long], times[long + 1]], axis=1)])
    longest = np.argsort(spans[:, 0] - spans[:, 1], kind="stable")[:_MOST_SILENCES]
    return spans[np.sort(longest)]


def _int64s() -> array:
    return array("q")


@dataclass
class TopicHealthState:
    """Running per-topic state for streaming health analysis.

    Messages wait in a buffer of at most a few blocks and are then folded
    into counters and bounded lists of the worst events, so memory doesn't
    depend on how many messages the topic has or how broken it is.

    Everything is judged against ``interval_ns``, the topic's typical
    (median) interval: given up front (``judge_by`` a sample of the whole
    recording, or an expected rate), or else that of the first EXACT_MESSAGES.
    An average (count / duration) won't do: every drop and gap makes it
    longer, so the damage hides itself.
    """
    interval_ns: float | None = None
    typical_size: float | None = None
    # The caller named the rate: a topic that never reaches it is slow, not irregular.
    expected: bool = False
    nodes: int = 0  # how many publish on the topic, by the recording; 0 if it doesn't say
    # The rest of the topic's Pace, with ``interval_ns``.
    steps_ns: float | None = None
    each: float = 1.0
    together_ns: float = 0.0
    whole: bool = False
    most: int = 0
    vary: float = 0.0
    counted: bool = False
    in_turn: tuple[int, int] | None = None
    lost_of: tuple[int, float] | None = None
    unsure: bool = False
    uneven: float = 0.0
    when_done: bool = False

    # Judging a part of a recording: the topic has messages before it, or after it. Where the
    # part begins and ends, if that's known of the topic: a silence there is one.
    runs_before: bool = False
    runs_after: bool = False
    begins_ns: int | None = None
    ends_ns: int | None = None
    known: bool = False  # the pace is that of the whole recording: the part has too few messages to tell
    recorded_hz: float = 0.0  # its average over the whole recording

    count: int = 0
    begun: bool = False  # it has a message with a time
    first_ts: int = 0  # earliest and latest log time; not the 0 of a clock that wasn't set
    last_ts: int = 0
    zeros: int = 0  # messages with log time 0
    eras: list[list[int]] = field(default_factory=list)  # [first, last, count] per stretch _FAR_NS from the next

    # Waiting messages, in file order, and the sorted times still to judge.
    times: array = field(default_factory=_int64s)
    sizes: array = field(default_factory=_int64s)
    stamps: array = field(default_factory=_int64s)
    judge_at: int = 0
    pending: np.ndarray | None = None
    # Of messages sent several at a time: those that wait, the send that isn't over as
    # [first, last, messages], and the last message of each send, by its first.
    held: np.ndarray = field(default_factory=lambda: np.zeros(0, dtype=np.int64))
    send: list[int] | None = None
    ends: dict[int, int] = field(default_factory=dict)
    sends: Counts | None = None  # how many sends when, if not each has as many messages
    # How many messages came when, whatever the pace: see _judge_by_count.
    tally: Tally = field(default_factory=Tally)
    by_count: bool = False  # whether _judge_by_count is done
    maybe_lost: float = 0.0  # this share of them is missing, unless they come many at a time
    shows: float = 1.0  # judged by count: the smallest share of the messages whose loss for half of the time does
    larger: int = 0  # sends of more messages than ``each``, if every one should have as many
    pauses: Pauses | None = None
    usually: float = 0.0  # how many messages come at a time, usually and not on average

    # Intervals judged so far, and how they compare to the typical one.
    silences: np.ndarray = field(default_factory=lambda: np.zeros((0, 2), np.int64))  # see _with_silences
    left_out: int = 0  # ns of silence that every topic shares, so not this one's fault (see _leave_out)
    intervals: int = 0
    steady_intervals: int = 0   # near the typical interval, or near those around them (see _count_steady)
    uncounted: np.ndarray = field(default_factory=lambda: np.zeros(0, dtype=np.int64))  # the last ones, still to compare
    outages: int = 0            # _OUTAGE times it or more
    outage_ns: int = 0
    shortest_ns: int | None = None
    longest: tuple[int, int] = (0, 0)  # (interval, start)
    steady_from: int | None = None  # start of the first one that was about typical
    paced_from: int | None = None  # start of the first slower stretch with a pace of its own

    # Missing messages: in gaps and drops, and what the slower stretches lack.
    missing: int = 0
    lacking: float = 0.0
    gaps: _Largest = field(default_factory=_Largest)
    drops: _Largest = field(default_factory=_Largest)  # too short to list as gaps
    before: list[int] = field(default_factory=list)  # last intervals before `pending` that no gap used
    open_gap: _LongInterval | None = None  # the messages after it are still to come
    used: int = 0  # how many of the first intervals in `pending` made up for a gap already
    # The times just before `pending` that `open_gap` waits with, and which of the intervals are in a slow run.
    waiting: tuple[np.ndarray, np.ndarray] | None = None

    # Rate drops.
    slow: _Stretches = field(default_factory=_Stretches)
    slow_ns: int = 0
    fewer_ns: int = 0  # what of it was found by how many messages came, and how many fewer they were
    fewer: float = 0.0
    open_slow: tuple[int, int, bool] | None = None  # (start, intervals, any as long as an outage) of a stretch still going
    fast: _Stretches = field(default_factory=_Stretches)  # stretches above the typical rate
    fast_ns: int = 0
    open_fast: _FastStretch | None = None
    earlier: np.ndarray = field(default_factory=lambda: np.zeros(0, dtype=np.int64))  # the last 2 times before `pending`

    # Order in the file.
    prev_log: int | None = None
    log_back: _Largest = field(default_factory=_Largest)
    misplaced: set[int] = field(default_factory=set)  # one was logged at a wrong time after each of these: it isn't missing
    prev_stamp: tuple[int, int] | None = None  # (stamp, log time)
    stamp_count: int = 0
    stamp_back: _Largest = field(default_factory=_Largest)
    stamps_unset: int = 0
    stamps_set: int = 0
    # Messages with a new stamp, and of those a second or more behind the log time, or ahead: [count, sum of it]
    stamps_new: int = 0
    behind: list[int] = field(default_factory=lambda: [0, 0])
    ahead: list[int] = field(default_factory=lambda: [0, 0])
    stamp_since: tuple[int, int, int] | None = None  # (first log time, messages, last) with the stamp it has now
    stuck: _Largest = field(default_factory=_Largest)

    # Set once finished: the topic has a steady rate, so its gaps mean something;
    # every message has the same time; how many have one that can't be right.
    finished: bool = False
    steady: bool = False
    stopped: bool = False
    wrong_times: int = 0

    def judge_by(self, intervals: np.ndarray | Sequence[np.ndarray], sizes: np.ndarray | None = None) -> None:
        """Take the topic's pace, and its usual size, from these messages of it: one
        array of intervals in the order they came, or runs of them."""
        for name, value in vars(pace_of(intervals, self.nodes)).items():
            setattr(self, name, value)
        if sizes is not None and len(sizes):
            self.typical_size = _middle(sizes)

    @property
    def seen(self) -> int:
        """How many messages came, with those that wait to be judged."""
        return self.count + len(self.times)

    @property
    def dated(self) -> int:
        """How many messages have a log time that can be right."""
        return self.count - self.wrong_times

    # Message sizes.
    size_count: int = 0
    size_sum: int = 0
    size_min: int = 0
    size_max: int = 0
    size_off: int = 0        # messages far from the typical size
    size_changes: int = 0    # times the size went from typical to far off
    size_was_off: bool = False
    size_larger: int = 0     # of size_off
    size_apart: tuple[int, float, float] = (0, 0.0, 0.0)  # when the last change was; the sum of the times between, of their squares
    size_jumped: bool = False  # from one message to the next, by a quarter of the typical size or more
    prev_size: int | None = None
    size_off_span: tuple[int, int] | None = None


def too_few(state: TopicHealthState, config: HealthConfig) -> bool:
    """Whether the messages of a part of a recording are too few to tell the topic's pace, if the rest can."""
    return state.seen < max(config.min_messages_for_rate_check, FEW_INTERVALS)


def judge_by_the_rest(
    state: TopicHealthState, topic: str, config: HealthConfig, runs: list[np.ndarray], count: int, span_ns: int,
) -> None:
    """For a part of a recording that has too few messages of a topic to tell its pace, or
    none: take it from the rest, ``count`` messages over ``span_ns`` with these runs of
    intervals, if the topic has a steady one there."""
    if (not too_few(state, config) or count < config.min_messages_for_rate_check or state.interval_ns is not None
            or _is_latched(topic) or _is_events(topic)):
        return
    pace = pace_of(runs, state.nodes)
    if pace.steps_ns is None and pace.uneven < 0.35 and count / pace.each * pace.interval_ns > 0.3 * span_ns:
        for name, value in vars(pace).items():
            setattr(state, name, value)
        state.known = True


def _middle(sizes: np.ndarray) -> float:
    """The median, and of two in the middle the smaller: not one between them that no message has."""
    return float(np.partition(sizes, (len(sizes) - 1) // 2)[(len(sizes) - 1) // 2])


def update_state(
    state: TopicHealthState,
    topic: str,
    timestamp_ns: int,
    message_size: int | None,
    config: HealthConfig,
    expected_interval_ns: float | None = None,
    stamp_ns: int | None = None,
) -> None:
    """Add one message to the topic's running state.

    Call it in the order the messages sit in the file: a log time that
    steps back is an ordering fault. O(1), a few appends; every
    BLOCK_MESSAGES messages the waiting ones are judged together.

    Args:
        state: Mutable per-topic state object.
        topic: Topic name. Unused; kept for callers from before 0.10.
        timestamp_ns: Message log time.
        message_size: Payload size in bytes, or None to skip the size check.
        config: Health thresholds. Use the same one for every message.
        expected_interval_ns: 1e9 / the rate this topic should have, if you
            know it. Left out, the topic's own typical interval is used.
        stamp_ns: The message's ``header.stamp``: None for a type without
            one, 0 if unset. Pass it for all of a topic's messages or none.
    """
    if expected_interval_ns is not None and state.interval_ns is None:
        state.interval_ns, state.expected = expected_interval_ns, True
    state.times.append(timestamp_ns)
    if message_size is not None:
        state.sizes.append(message_size)
    if stamp_ns is not None:
        state.stamps.append(stamp_ns)
    if len(state.times) >= (state.judge_at or _first_block(state)):
        _judge(state, config)


def _first_block(state: TopicHealthState) -> int:
    known = state.interval_ns is not None and state.typical_size is not None
    state.judge_at = BLOCK_MESSAGES if known else EXACT_MESSAGES
    return state.judge_at


def _judge(state: TopicHealthState, config: HealthConfig, final: bool = False) -> None:
    """Fold the waiting messages into the counters. Unless ``final``, the
    newest few wait on: what they say depends on the ones after them."""
    state.judge_at = BLOCK_MESSAGES
    times = np.zeros(0, dtype=np.int64)
    if state.times:
        times = np.array(state.times, dtype=np.int64)
        sizes = np.array(state.sizes, dtype=np.int64)
        stamps = np.array(state.stamps, dtype=np.int64)
        del state.times[:], state.sizes[:], state.stamps[:]
        _check_order(state, times, stamps)
        if len(sizes) == len(times):
            _check_sizes(state, times, sizes, config)
        state.count += len(times)
        state.zeros += len(times) - np.count_nonzero(times)
        if state.zeros > 1:  # no clock yet, or a paused simulation: no rate to judge
            times = times[times != 0]
        times = np.sort(times)
        _note_eras(state, times[times != 0])
        if state.interval_ns is None and len(times) > 1:
            d = np.diff(times)
            if len(d := d[d <= _FAR_NS]):
                state.judge_by(d)
        if len(times):
            lo, hi = int(times[0]), int(times[-1])
            state.silences = _with_silences(state.silences, times if not state.begun else np.concatenate(
                [[state.last_ts], times[times > state.last_ts]]), sec_to_ns(config.clock_jump_min_sec, bound="min"))
            state.gaps.reserve = state.drops.reserve = len(state.silences)
            state.first_ts = min(state.first_ts, lo) if state.begun else lo
            state.last_ts, state.begun = max(state.last_ts, hi), True
    if not state.expected:
        state.tally.add(times, final)
    if state.counted:
        return
    if state.together_ns:
        times = _sends(state, times, final)
        if len(times) and not state.whole:
            state.sends = state.sends or Counts(int(times[0]))
            state.sends.add(times)
    if len(times):
        if state.pending is not None:
            # A message older than what was judged already can't be placed any more.
            times = np.sort(np.concatenate([state.pending, times[times >= state.pending[0]]]))
        state.pending = times
    t = state.pending
    if t is None or len(t) < 2:
        return
    if t[-1] - t[0] > _FAR_NS:
        # Nothing is missing between two settings of the clock: judge each side alone.
        *before, t = np.split(t, np.flatnonzero(np.diff(t) > _FAR_NS) + 1)
        for part in before:
            state.pending = part
            _check_intervals(state, config, final=True)
            state.before, state.used = [], 0
            state.earlier = state.earlier[:0]
        state.pending = t
    _check_intervals(state, config, final)
    if state.ends or state.misplaced:
        waiting = {start for _, start, _ in state.open_gap.parts} if state.open_gap is not None else set()
        state.ends = {first: last for first, last in state.ends.items() if first >= state.pending[0] or first in waiting}
        state.misplaced = {at for at in state.misplaced if at >= state.pending[0] or at in waiting}


def _sends(state: TopicHealthState, times: np.ndarray, final: bool) -> np.ndarray:
    """Of a topic whose messages come several at a time: when each send began. If every one
    has as many (``whole``), counts what the others lack."""
    t = everything = np.sort(np.concatenate([state.held, times]))
    # The newest may be out of order, and say whether what the sends before them lack only came late.
    ready = len(t) if final else max(0, len(t) - max(16, (_MADE_UP_IN + 2 if state.whole else 2) * math.ceil(state.each)))
    t, state.held = t[:ready], t[ready:].copy()
    if not ready:
        return t
    begins = np.flatnonzero(np.diff(t, prepend=state.send[1] if state.send else t[0] - _FAR_NS) > state.together_ns)
    sizes = np.diff(np.concatenate([[0], begins, [ready]]))  # the first of them belong to the send before
    lasts = t[np.concatenate([begins, [ready]]) - 1]
    if state.send:
        n = state.send[2]
        state.send = [state.send[0], int(lasts[0]) if sizes[0] else state.send[1], n + int(sizes[0]), state.send[3]]
        if len(begins):
            _end_send(state, *state.send[:3], everything, -n)
    for i in np.flatnonzero(sizes[1:-1] != state.each).tolist() if state.whole else ():
        _end_send(state, int(t[begins[i]]), int(lasts[i + 1]), int(sizes[i + 1]), everything, int(begins[i]))
    since = np.diff(t[begins], prepend=state.send[0] if state.send else t[begins[:1]]) / state.interval_ns
    long = np.flatnonzero(since[1:] > 1.5)
    state.ends.update(zip(t[begins[long]].tolist(), lasts[long + 1].tolist()))
    before, due = (state.send[2] - int(sizes[0]), state.send[3]) if state.send else (0, 1)
    due = np.concatenate([[due], np.maximum(1, np.round(since))])
    if len(begins):
        state.send = [int(t[begins[-1]]), int(t[-1]), int(sizes[-1]), int(due[-1])]
    # More messages at once than a send has are several sends that were held up, and came late. After a silence,
    # those that were due in it, if there are as many as those would have, give or take.
    first = np.concatenate([[-before], begins])  # of each send
    if not (np.concatenate([begins, [ready]]) - first > state.most).any():
        return t[begins]
    nth, due = np.arange(1, ready + 1) - np.repeat(first, sizes), np.repeat(due, sizes)
    sends = _sends_in(state, nth, due)
    more = np.diff(sends, prepend=_sends_in(state, np.array([max(1, before)]), due[:1]))
    more[begins] = 0
    return np.sort(np.concatenate([t[begins], np.repeat(t, more.astype(np.int64))]))


def _sends_in(state: TopicHealthState, n: np.ndarray, due: np.ndarray) -> np.ndarray:
    """How many sends so many messages at once are, when ``due`` of them were."""
    sends = np.maximum(1, n // state.each)
    return np.where(n >= np.where(due > 1, state.most + 1, 2 * state.most), sends, 1)


def _end_send(state: TopicHealthState, first: int, last: int, n: int, times: np.ndarray, at: int) -> None:
    """A send of ``n`` messages is over: its first is ``times[at]``, or came so many before them."""
    state.ends[first] = last
    state.larger += state.whole and state.each < n < 2 * state.most
    # The recording may begin within one.
    if state.whole and n < state.each and first != state.first_ts:
        k = np.arange(1, _MADE_UP_IN + 1)
        if (np.searchsorted(times, first + (k - 0.25) * state.interval_ns) - at >= k * state.each).any():
            return  # the others came late
        state.missing += int(state.each) - n
        state.drops.add(0, first, last, int(state.each) - n, 0)


def _stalled_together(states: dict[str, TopicHealthState], config: HealthConfig) -> dict[str, float]:
    """The topics whose regular pauses are the recorder's, and how long those are at least: every topic is
    silent then, and they have different rates. Those of one node, or of one topic alone, can be how it sends."""
    judged = {t: s for t, s in states.items() if s.interval_ns and not _is_latched(t) and not _is_events(t)
              and s.dated >= config.min_messages_for_rate_check}
    found = {t: p for t, s in judged.items() if (p := s.tally.pauses())}
    if len(found) < 2:
        return {}
    usual = {t: s.tally.usual_interval() for t, s in judged.items()}
    fastest = min(found, key=usual.__getitem__)
    length, every = found[fastest].length, found[fastest].every
    pauses = judged[fastest].tally.silences(0.7 * length, 1.4 * length)
    tell = [t for t in judged if usual[t] < 0.5 * length]  # the others are too slow to
    then = {t for t in {*tell, *found} if at_the_same_time(pauses, judged[t].tally.silences(0.5 * length), every)}
    sent = [judged[t].dated for t in then]
    several = max(sent, default=0) >= 1.3 * min(sent, default=0) > 0
    return dict.fromkeys(then, 0.7 * length) if several and then.issuperset(tell) else {}


def _judge_by_count(state: TopicHealthState, topic: str, config: HealthConfig, stalls_ns: float = np.inf) -> None:
    """Judge the topic by how many messages came, if its intervals say nothing: those of several nodes
    on one topic, or of one that sends in batches, or unevenly. Unless their number is uneven, too:
    those are events, and nobody knows how many there should be. ``stalls_ns``: silences of this length
    or more are the recorder's (:func:`_stalled_together`), so the messages in them are lost."""
    if state.by_count:
        return
    state.by_count = True
    if state.interval_ns is None or state.expected or _is_latched(topic) or _is_events(topic):
        return
    least = config.rate_drop_threshold
    least = _LEAST_CHANGE if least == HealthConfig.rate_drop_threshold else min(least, 1e9)
    if state.sends is not None and len(state.tally.eras) == 1:
        at_a_time = state.tally.eras[0].judge_sends(state.sends, least)
        if not at_a_time.changes:  # as with one message for each object that is tracked
            state.usually = at_a_time.rate
            _add_changes(state, at_a_time.fewer, at_a_time.more, config)
    outage_ns = state.tally.outage_from(_outage_ns(state, config))
    in_steps, pauses = False, None if stalls_ns < np.inf else state.tally.pauses()
    if state.together_ns or pauses and state.counted and not pauses.even:
        pauses = None  # those of several nodes, or of one that sends in batches
    many_at_a_time, maybe_lost = False, 0.0
    if not state.counted:
        if uneven := _uneven(state, topic, between_silences=True):
            in_steps = uneven == _in_steps(state) if state.steps_ns else False
        elif not pauses or state.interval_ns < _SHORTEST_PERIOD_NS:
            # The sample was wrong, if most of the time more came than it says, or more at a time.
            if state.fast_ns <= 0.8 * _own_span(state) and state.larger <= max(2, 0.01 * state.dated / state.each):
                maybe_lost = state.tally.many_at_a_time(state.interval_ns, state.each, outage_ns, state.nodes)
            many_at_a_time = maybe_lost is not None
            if state.when_done and many_at_a_time and maybe_lost <= 1.5 * state.uneven ** 2:
                maybe_lost = 0.0  # some just took longer
            if many_at_a_time:
                pauses = None
            elif not pauses:
                return
    found = state.tally.judge(state.interval_ns if state.counted else None, pauses, config.gap_multiplier, least,
                              outage_ns, stalls_ns, many_at_a_time or state.unsure)
    if found is None or not (state.counted or pauses or found.steady
                             or found.steady_batches and (many_at_a_time or state.unsure)):
        return
    if not state.counted:
        state.counted, state.in_turn, state.lost_of, state.uneven, state.together_ns = True, None, None, 0.0, 0.0
        state.steps_ns, state.unsure, state.usually = state.steps_ns if in_steps else None, False, 0.0
    state.pauses, state.maybe_lost, state.shows = pauses, maybe_lost or 0.0, found.shows
    state.interval_ns, state.each = found.usual_ns, found.rate * found.usual_ns
    state.steady_from = state.first_ts
    state.missing, state.lacking, state.gaps, state.drops = 0, 0.0, _Largest(len(state.silences)), _Largest()
    state.slow, state.slow_ns, state.fewer, state.fewer_ns = _Stretches(), 0, 0.0, 0
    state.fast, state.fast_ns = _Stretches(), 0
    if pauses and pauses.lost:
        state.missing, state.drops.count = pauses.lost, pauses.drops
        state.drops.first, state.drops.last = state.first_ts, state.last_ts
    window = ms_to_ns(config.rate_drop_window_ms, bound="max")
    for start, end, due, late in found.silences:
        length, missing = end - start, max(0, round(due) - 1)
        state.missing += missing - late
        if missing > late or length > window:
            state.gaps.add(length, start, end, missing - late,
                           min(length, (missing - late + 1) / found.rate) if late else length)
    # Of the shorter ones that aren't listed, as many were made up for by what came late.
    if due := sum(max(0, round(s.due) - 1) for s in found.silences):
        state.gaps.count += round(found.more_silences[0] * state.gaps.count / len(found.silences))
        state.missing += round(found.more_silences[1] * state.missing / due)
    _add_changes(state, found.fewer, found.more, config)


def _add_changes(state: TopicHealthState, fewer: list[Stretch], more: list[Stretch], config: HealthConfig) -> None:
    """Note the stretches in which fewer or more messages came than usual."""
    window = ms_to_ns(config.rate_drop_window_ms, bound="max")
    for s in fewer:
        if s.sent_ns > window:
            state.slow.add(s.sent_ns, s.start, s.end, s.messages)
            state.slow_ns += s.sent_ns
            state.fewer_ns += s.sent_ns
            state.fewer += s.off
            state.lacking += s.off
    for s in more:
        if s.sent_ns > window:
            state.fast.add(s.sent_ns, s.start, s.end, s.messages)
            state.fast_ns += s.sent_ns


def _note_eras(state: TopicHealthState, times: np.ndarray) -> None:
    """Add sorted log times to ``state.eras``."""
    if not len(times):
        return
    for part in ([times] if times[-1] - times[0] <= _FAR_NS
                 else np.split(times, np.flatnonzero(np.diff(times) > _FAR_NS) + 1)):
        state.eras = _joined([*state.eras, [int(part[0]), int(part[-1]), len(part)]])


def _joined(eras: list[list[int]]) -> list[list[int]]:
    """The stretches of time in order, those within ``_FAR_NS`` of each other as one."""
    out: list[list[int]] = []
    for first, last, n in sorted(eras):
        if out and first - out[-1][1] <= _FAR_NS:
            out[-1] = [out[-1][0], max(out[-1][1], last), out[-1][2] + n]
        else:
            out.append([first, last, n])
    return out


def _real_span(states: Iterable[TopicHealthState]) -> tuple[int, int] | None:
    """The bag's own time, when some messages lie outside it: from the first
    to the last log time of the stretch that holds the most messages, or the
    most after 2000 (a computer without a clock battery starts in 1970). None
    when nothing is wrong, and when no message has a time."""
    states = list(states)
    eras = _joined([e for s in states for e in s.eras])
    if not eras or (len(eras) == 1 and not any(_unset(s, eras[0][0]) for s in states)):
        return None
    first, last, _ = max(eras, key=lambda e: (e[0] >= _YEAR_2000_NS, e[2], e[0]))
    return first, last


def _unset(state: TopicHealthState, first: int) -> int:
    """How many messages have log time 0 because the recorder had no clock
    yet. ``first`` is the bag's first real time. A simulation starts at 0,
    with one message a topic, or with several while it's paused; what comes
    a second or more later then is a recorder that joined one."""
    return state.zeros if first > _FAR_NS or (state.zeros > 1 and first > 10**9) else 0


def _check_order(state: TopicHealthState, times: np.ndarray, stamps: np.ndarray) -> None:
    before = times[:1] if state.prev_log is None else [state.prev_log]
    log = np.concatenate([before, times])
    for i in np.flatnonzero(log[:-1] - log[1:] > _BACKSTEP_NS):
        state.log_back.add(int(log[i] - log[i + 1]), int(log[i]), int(log[i]))
        state.misplaced.update(log[max(0, i - 1):i + 1].tolist())  # the time of the next is too early, or of this one too late
    state.prev_log = int(times[-1])

    if len(stamps) != len(times):
        return
    is_set = stamps != 0  # a node that leaves the stamp unset sends 0
    stamps, at = stamps[is_set], times[is_set]
    state.stamps_unset += len(times) - len(stamps)
    if not len(stamps):
        return
    state.stamps_set += len(stamps)
    # One that stands still falls behind without its clock being wrong.
    new = np.diff(stamps, prepend=stamps[0] - 1 if state.prev_stamp is None else state.prev_stamp[0]) != 0
    lag = (at - stamps)[new]
    state.stamps_new += len(lag)
    for total, off in ((state.behind, lag[lag >= 10**9]), (state.ahead, -lag[lag <= -10**9])):
        total[0] += len(off)
        total[1] += sum(off.tolist())
    _find_stuck_stamps(state, stamps, at)
    if state.prev_stamp is not None:
        stamps = np.concatenate([[state.prev_stamp[0]], stamps])
        at = np.concatenate([[state.prev_stamp[1]], at])
    else:
        state.stamp_count = 1
    for i in np.flatnonzero(stamps[:-1] - stamps[1:] > _BACKSTEP_NS):
        state.stamp_back.add(int(stamps[i] - stamps[i + 1]), int(at[i + 1]), int(at[i + 1]))
    state.stamp_count += len(stamps) - 1
    state.prev_stamp = (int(stamps[-1]), int(at[-1]))


def _find_stuck_stamps(state: TopicHealthState, stamps: np.ndarray, at: np.ndarray) -> None:
    """Note where header.stamp stays the same while messages keep coming.
    ``state.prev_stamp`` is still the one before these."""
    if state.stamp_since is not None and state.prev_stamp[0] != stamps[0]:
        _end_stuck(state)
    firsts = np.concatenate([[0], np.flatnonzero(np.diff(stamps)) + 1])
    counts = np.diff(np.append(firsts, len(stamps)))
    last = len(firsts) - 1
    for i in sorted({0, last, *np.flatnonzero(counts >= _STUCK_MESSAGES).tolist()}):
        since, n, _ = state.stamp_since or (int(at[firsts[i]]), 0, 0)
        state.stamp_since = (since, n + int(counts[i]), int(at[firsts[i] + counts[i] - 1]))
        if i < last:
            _end_stuck(state)


def _end_stuck(state: TopicHealthState) -> None:
    if state.stamp_since is None:
        return
    (since, n, until), state.stamp_since = state.stamp_since, None
    if n >= _STUCK_MESSAGES and until - since >= _STUCK_NS:
        state.stuck.add(until - since, since, until, n)


def _check_sizes(state: TopicHealthState, times: np.ndarray, sizes: np.ndarray, config: HealthConfig) -> None:
    if state.typical_size is None:
        state.typical_size = _middle(sizes)
    lo, hi = int(sizes.min()), int(sizes.max())
    state.size_min = min(state.size_min, lo) if state.size_count else lo
    state.size_max = max(state.size_max, hi) if state.size_count else hi
    state.size_count += len(sizes)
    state.size_sum += int(sizes.sum())
    before = sizes[0] if state.prev_size is None else state.prev_size
    if np.abs(np.diff(sizes, prepend=before)).max() >= 0.25 * state.typical_size:
        state.size_jumped = True
    state.prev_size = int(sizes[-1])
    limit = state.typical_size * config.size_deviation_threshold
    if state.typical_size <= 0 or at_most(max(hi - state.typical_size, state.typical_size - lo), limit):
        state.size_was_off = False
        return
    off = ~at_most(np.abs(sizes - state.typical_size), limit)
    was = np.concatenate([[state.size_was_off], off[:-1]])
    state.size_off += int(off.sum())
    state.size_larger += int((off & (sizes > state.typical_size)).sum())
    changes = times[off & ~was]
    if len(changes):
        last, total, squares = state.size_apart
        apart = np.diff(changes, prepend=last if state.size_changes else changes[0]) / 1e9
        state.size_apart = int(changes[-1]), total + float(apart.sum()), squares + float((apart ** 2).sum())
        state.size_changes += len(changes)
    state.size_was_off = bool(off[-1])
    where = times[off]
    start = int(where.min()) if state.size_off_span is None else min(state.size_off_span[0], int(where.min()))
    end = int(where.max()) if state.size_off_span is None else max(state.size_off_span[1], int(where.max()))
    state.size_off_span = (start, end)


def _check_intervals(state: TopicHealthState, config: HealthConfig, final: bool) -> None:
    """Judge the intervals between the pending times against the typical one.

    Three things can make an interval long, told apart here:

    - 3 or more long ones in a row, lasting longer than the window: the
      topic published more slowly for a while (a rate drop).
    - A long one that the short ones around it make up for: the message was
      late, or a queue was held up and then flushed. Nothing is missing.
    - Any other: messages are missing.
    """
    t = state.pending
    d = np.diff(t)
    if not len(d) or state.interval_ns is None:
        return
    period = state.interval_ns
    # The last few intervals wait for the ones after them.
    stop = len(d) if final else len(d) - 8
    if stop <= 0:
        return
    in_slow_run = None
    if period > 0:
        slow_from = period / (1.0 - config.rate_drop_threshold) if config.rate_drop_threshold < 1 else np.inf
        outage_from = period * max(_OUTAGE, config.gap_multiplier)
        stop, in_slow_run = _find_rate_drops(state, t, d, stop, slow_from, outage_from, config, final)
        _find_missing(state, t, d, stop, in_slow_run, period, config, final)
        if stop <= 0:
            return
        if slow_from < np.inf:
            _find_fast_stretches(state, t, d[:stop], config, final)
    judged = d[:stop]
    state.intervals += stop
    _count_steady(state, judged, final)
    if state.steady_from is None and (steady := (judged >= 0.5 * period) & (judged <= 1.5 * period)).any():
        state.steady_from = int(t[steady.argmax()])
    out = judged >= _OUTAGE * period
    if in_slow_run is not None:
        out &= ~in_slow_run[:stop]
    state.outages += int(out.sum())
    state.outage_ns += int(judged[out].sum())
    shortest = int(judged.min())
    state.shortest_ns = shortest if state.shortest_ns is None else min(state.shortest_ns, shortest)
    k = int(judged.argmax())
    if judged[k] > state.longest[0] or not state.longest[1]:
        state.longest = (int(judged[k]), int(t[k]))
    state.earlier = np.concatenate([state.earlier, t[max(0, stop - 2):stop]])[-2:]
    state.pending = t[stop:].copy()  # not a view, which keeps all of ``t``


def _count_steady(state: TopicHealthState, judged: np.ndarray, final: bool) -> None:
    """Count the intervals within half of the typical one or, in a group of
    BLOCK_MESSAGES of which most aren't, within a quarter of the group's median.
    So a topic that ran at three rates has a steady one, too, and a log hasn't.
    Of a few events, half are that much alike by chance: those have to be more so."""
    d = np.concatenate([state.uncounted, judged])
    whole = len(d) // BLOCK_MESSAGES * BLOCK_MESSAGES
    groups, state.uncounted = [d[:whole].reshape(-1, BLOCK_MESSAGES)], d[whole:].copy()
    if final and whole < len(d):
        groups.append(d[whole:].reshape(1, -1))
        state.uncounted = d[:0]
    for group in groups:
        within = 0.35 if group.shape[1] < _FEW_MESSAGES else 0.5
        n = (np.abs(group - state.interval_ns) <= within * state.interval_ns).sum(axis=1)
        if (most_not := n < 0.5 * group.shape[1]).any():
            middle = np.median(group[most_not], axis=1, keepdims=True)
            n[most_not] = np.maximum(n[most_not], (np.abs(group[most_not] - middle) <= 0.25 * middle).sum(axis=1))
        state.steady_intervals += int(n.sum())


def _by_chance(state: TopicHealthState, n: int, off: float, of: int) -> bool:
    """Whether ``n`` intervals in a row of a node that sends when it is done can be longer or shorter by ``off`` usual
    ones in all by chance. The more came (``of``), the more chances: some in a row that all took long come once an hour."""
    chances = 3 + math.log(of + 1)
    return state.when_done and off <= state.uneven * max(6 * n ** 0.5, (2 * n * chances) ** 0.5 + chances)


def _record_slow(state: TopicHealthState, start: int, end: int, n: int, upto: int, config: HealthConfig) -> None:
    fewer = (end - start) / state.interval_ns - n
    if _by_chance(state, n, fewer, state.intervals + upto):
        return
    state.slow.join(start, end, n, state.intervals + upto, state, config)
    state.slow_ns += end - start
    state.lacking += max(0.0, fewer * state.each)
    if n >= _MIN_IDLE_RUN and state.paced_from is None:
        state.paced_from = start


@dataclass
class _FastStretch:
    """A stretch that may be faster than the typical rate: how far its messages
    are ahead of the slowest rate that counts, now and at their furthest."""
    start: int
    before: int  # the interval before it
    ahead: float = 0.0
    n: int = 0
    most: float = 0.0
    end: int = 0
    n_at_end: int = 0


def _find_fast_stretches(
    state: TopicHealthState, t: np.ndarray, d: np.ndarray, config: HealthConfig, final: bool,
) -> None:
    """Note where the topic came faster than its typical rate for a while: one at
    100 Hz for ten seconds and at 30 Hz for sixty is typically at 30.

    Judged by how many messages came, not by each interval: those of a sender
    that is off by a tenth now and then are as long as the typical one.
    """
    period = state.interval_ns
    gain = period * (1.0 - config.rate_drop_threshold) - d
    # Falling behind by this much since its best ends a stretch.
    slack = _FAST_BY * period
    run = state.open_fast
    last_interval = int(t[0] - state.earlier[-1]) if len(state.earlier) else 0
    ahead = np.cumsum(gain) + (run.ahead if run else 0.0)
    lowest = np.minimum.accumulate(np.minimum(ahead, 0.0))
    since_low = ahead - lowest
    k = np.arange(len(d))
    # How many messages came early since then, as _end_fast counts them.
    early = since_low / period + config.rate_drop_threshold * (k - np.maximum.accumulate(np.where(since_low <= 0, k, -1)))
    if run is not None and lowest[-1] == 0 and since_low.min() > 0 and (
            np.maximum(np.maximum.accumulate(ahead), run.most) - ahead).max() <= slack:
        k = int(ahead.argmax())  # all of these belong to the stretch
        if ahead[k] > run.most:
            run.most, run.end = float(ahead[k]), int(t[k + 1])
            run.n_at_end = run.n + k + 1
        run.ahead, run.n = float(ahead[-1]), run.n + len(d)
    elif run is not None or early.max() > _FAST_BY:
        for i, g in enumerate(gain.tolist()):
            if run is None:
                if g <= 0:
                    continue
                run = _FastStretch(int(t[i]), int(d[i - 1]) if i else last_interval)
            run.ahead, run.n = run.ahead + g, run.n + 1
            if run.ahead > run.most:
                run.most, run.end, run.n_at_end = run.ahead, int(t[i + 1]), run.n
            elif run.ahead <= 0 or run.most - run.ahead > slack:
                _end_fast(state, run, i + 1, config)
                run = None
    elif since_low[-1] > 0:  # one may be starting
        i = len(d) - int((since_low[::-1] <= 0).argmax()) if (since_low <= 0).any() else 0
        k = i + int(since_low[i:].argmax())
        run = _FastStretch(
            int(t[i]), int(d[i - 1]) if i else last_interval, float(since_low[-1]), len(d) - i,
            float(since_low[k]), int(t[k + 1]), k + 1 - i)
    if run is not None and final:
        _end_fast(state, run, len(d), config)
        run = None
    state.open_fast = run


def _end_fast(state: TopicHealthState, run: _FastStretch, upto: int, config: HealthConfig) -> None:
    """Count the stretch if it lasted, unless its messages are those of a long interval
    just before it, come late."""
    length = run.end - run.start
    early = run.n_at_end - length / state.interval_ns  # so many more than usual
    late = run.before / state.interval_ns
    late += _give_or_take(state, late)
    at = state.intervals + upto - run.n + run.n_at_end
    if (run.n_at_end >= 2 * _LOOK_BACK and length > ms_to_ns(config.rate_drop_window_ms, bound="max")
            and early > max(_FAST_BY, 1.02 * late + 1) and not _by_chance(state, run.n_at_end, early, at)):
        state.fast.join(run.start, run.end, run.n_at_end, at, state, config)
        state.fast_ns += length


def _give_or_take(state: TopicHealthState, sends: float) -> float:
    """How far off the number of sends is that messages are taken for, when they came at
    once: some have more messages than others."""
    return 3 * state.vary * sends ** 0.5


def _find_rate_drops(
    state: TopicHealthState, t: np.ndarray, d: np.ndarray, stop: int,
    slow_from: float, outage_from: float, config: HealthConfig, final: bool,
) -> tuple[int, np.ndarray | None]:
    """Record the stretches of slow intervals that end before ``stop``.

    Returns where judging may go on to (a stretch too short to call yet is
    left for the next block) and which intervals belong to a rate drop.

    An interval is slow if it is long, or a bit long and so is the average of the
    5 around it: at 70 Hz instead of 100, one in four of a sender whose times
    vary by a tenth of the interval isn't long by itself. One as long as an outage
    is slow only among others like it (see _idle_paces).
    """
    at, n_before = np.concatenate([state.earlier, t]), len(state.earlier)
    k = np.arange(stop) + n_before
    a, b = np.maximum(k - 2, 0), np.minimum(k + 3, len(at) - 1)
    is_long = d[:stop] > slow_from
    is_slow = is_long | ((d[:stop] > 1.05 * state.interval_ns) & (at[b] - at[a] > slow_from * (b - a)))
    outages = np.flatnonzero(d[:stop] >= outage_from)
    idle = outages[:0]
    if len(outages):
        around = np.lib.stride_tricks.sliding_window_view(np.pad(np.diff(at), 2, mode="edge"), 5)[outages + n_before]
        usual = np.median(around, axis=1)
        idle = outages[np.abs(d[outages] - usual) <= 0.5 * usual]
        is_slow[outages] = False
        is_slow[idle] = True
        stop, idle = _idle_paces(state, is_slow, idle, stop, final)
        if not stop:
            return 0, None
    slow = np.flatnonzero(is_slow[:stop])
    carried, state.open_slow = state.open_slow, None
    if carried is not None and (not len(slow) or slow[0] != 0):
        _record_slow(state, carried[0], int(t[0]), carried[1], 0, config)
        carried = None
    if not len(slow):
        return stop, None
    in_run = np.zeros(len(d), dtype=bool)
    starts = np.concatenate([[0], np.flatnonzero(np.diff(slow) > 1) + 1])  # of each stretch, in `slow`
    firsts, lasts = slow[starts], slow[np.append(starts[1:], len(slow)) - 1]
    open_end = lasts[-1] == stop - 1 and not final
    # A stretch counts from the interval on that makes it one, whatever comes after it.
    n_long = np.concatenate([[0], np.cumsum(is_long[:stop])])
    first = np.repeat(firsts, np.diff(np.append(starts, len(slow))))
    length = t[slow + 1] - t[first]
    long_enough = np.logical_or.reduceat(
        (n_long[slow + 1] - n_long[first] >= _MIN_SLOW_RUN) & (length > ms_to_ns(config.rate_drop_window_ms, bound="max")), starts)
    if carried is not None:
        long_enough[0] = True
    for r in np.flatnonzero(long_enough):
        a, b = int(firsts[r]), int(lasts[r])
        in_run[a:b + 1] = True
        start, n, at_idle = int(t[a]), b - a + 1, bool(((idle >= a) & (idle <= b)).any())
        if a == 0 and carried is not None:
            start, n, at_idle = carried[0], n + carried[1], at_idle or carried[2]
        if open_end and r == len(firsts) - 1:
            state.open_slow = (start, n, at_idle)
        else:
            _record_slow(state, start, int(t[b + 1]), n, b + 1, config)
    # Wait to see how long the last stretch gets, but not forever: a config
    # with a huge window would keep the whole topic waiting.
    if open_end and not long_enough[-1] and stop - firsts[-1] < _LONGEST_WAIT:
        stop = int(firsts[-1])
    return stop, in_run


def _idle_paces(
    state: TopicHealthState, is_slow: np.ndarray, idle: np.ndarray, stop: int, final: bool,
) -> tuple[int, np.ndarray]:
    """Tell a topic that idles from one that cuts out: intervals as long as outages
    (``idle``) that lie within a slow stretch, _MIN_IDLE_RUN intervals or more from
    the first of them to the last, are a pace. The others are silences, and are
    taken out of ``is_slow``. Returns where judging may go on to, and those left."""
    if not len(idle):
        return stop, idle
    ends = np.flatnonzero(is_slow & ~np.append(is_slow[1:], False))
    stretch = np.searchsorted(ends, idle)
    starts = np.concatenate([[0], np.flatnonzero(np.diff(stretch)) + 1])
    first, last = idle[starts], idle[np.append(starts[1:], len(idle)) - 1]
    few = last - first + 1 < _MIN_IDLE_RUN
    if state.open_slow is not None and state.open_slow[2] and is_slow[:first[0]].all():
        few[0] = False  # it was a pace before this block
    if few[-1] and not final and ends[stretch[-1]] == stop - 1 and stop - first[-1] < _LONGEST_WAIT:
        stop, few[-1] = int(first[-1]), False  # more of them may come
    idle_left = ~np.repeat(few, np.diff(np.append(starts, len(idle))))
    is_slow[idle[~idle_left]] = False
    return stop, idle[idle_left & (idle < stop)]


def _find_missing(
    state: TopicHealthState, t: np.ndarray, d: np.ndarray, stop: int, in_slow_run: np.ndarray | None,
    period: float, config: HealthConfig, final: bool,
) -> None:
    """Count the messages missing from the intervals before ``stop``, and
    record each place as a gap or as a drop."""
    count_from = period * min(config.gap_multiplier, 1.5)
    if state.uneven > _UNEVEN or state.when_done:
        count_from = max(count_from, period * _longest_usual(state))
    slow = np.zeros(len(d), dtype=bool) if in_slow_run is None else in_slow_run
    if state.waiting is not None:
        earlier_t, earlier_slow = state.waiting
        t, slow, stop, state.waiting = np.append(earlier_t, t), np.append(earlier_slow, slow), stop + len(earlier_t), None
        d = np.diff(t)
    is_long = d > count_from

    def settle(g: _LongInterval, j: int) -> int | None:
        """Let the intervals from ``j`` on make up for ``g``, then record it. None: the next block decides."""
        while g.open and j < len(d):
            if not is_long[j]:
                g.add(int(d[j]), period)
            elif slow[j]:
                break
            elif g.goes_on(int(d[j]), period):
                g.add_long(int(d[j]), int(t[j]), int(t[j + 1]), period)
            elif g.silent:
                both, k = with_the_next(g, j)
                if both.open and k == len(d) and not final and k - j < BLOCK_MESSAGES:
                    state.open_gap, state.before, state.used = g, [], max(0, j - stop)
                    if j < stop:
                        state.waiting = t[j:stop].copy(), slow[j:stop].copy()
                    return None
                if both.missing == 0:
                    g, j = both, k
                break
            else:
                break
            j += 1
        if g.open and j == len(d) and not final:
            state.open_gap = g  # the next block decides
            return j
        if g.open and j == len(d) and g.catching_up and state.runs_after:
            g.missing = 0  # the rest of the queue is in the next part of the recording
        _record_missing(state, g, config)
        return j

    def with_the_next(g: _LongInterval, j: int) -> tuple[_LongInterval, int]:
        """``g`` and the long interval ``j`` right after it as one, with what the messages after them make
        up for, and where that ends: both were late if it is all."""
        both = copy.copy(g)
        both.parts = list(g.parts)
        while both.open and j < len(d) and (not is_long[j] or both.silent):
            if is_long[j]:
                both.add_long(int(d[j]), int(t[j]), int(t[j + 1]), period)
            else:
                both.add(int(d[j]), period)
            j += 1
        return both, j

    before = state.before
    used = state.used
    if state.open_gap is not None:
        g, state.open_gap = state.open_gap, None
        used = settle(g, used)
        if used is None:
            return
    for i in np.flatnonzero(is_long[:stop] & ~slow[:stop]).tolist():
        if i < used:
            continue  # it came before the queue of the one before was empty
        g = _LongInterval(int(d[i]), int(t[i]), int(t[i + 1]), period, state.uneven)
        # Messages that came early just before make up for it too.
        earlier = d[max(used, i - _LOOK_BACK):i].tolist()
        if used == 0 and i < _LOOK_BACK:
            earlier = (before + earlier)[-_LOOK_BACK:]
        for interval in reversed(earlier):
            if not g.open or interval > count_from:
                break
            g.add(interval, period)
        g.reopen()
        used = settle(g, i + 1)
        if used is None:
            return
    if stop > 0:
        kept = d[max(used, stop - _LOOK_BACK):stop].tolist()
        state.before = (before + kept)[-_LOOK_BACK:] if used == 0 else kept
    state.used = max(0, used - stop)


def _longest_usual(state: TopicHealthState) -> float:
    """How many typical intervals long one is by chance. What a computation takes varies by a factor."""
    return math.exp(5.3 * state.uneven) if state.when_done else 1 + 3.5 * state.uneven


def _record_missing(state: TopicHealthState, g: _LongInterval, config: HealthConfig) -> None:
    period, mult = state.interval_ns, config.gap_multiplier
    if not g.nothing_late and g.missing <= 0.02 * g.n + _give_or_take(state, g.n):
        g.missing = 0  # of 500 that came late, the estimate is off by a few
    left = g.missing
    for length, first, end in reversed(g.parts):
        # A queue that is full loses the last ones.
        lost = _fit_in(length, period) if g.nothing_late else min(left, _fit_in(length, period)) if len(g.parts) > 1 else left
        left -= lost
        if lost and first in state.misplaced:
            lost -= 1
        # What of the time stayed empty: messages that came late don't count.
        gone = length if lost == _fit_in(length, period) else (lost + 1) * period
        missing = round(lost * state.each)
        start = state.ends.get(first, first)
        state.missing += missing
        if length >= period * _OUTAGE and not at_most(length, period * mult):
            # Held up and then all delivered: worth a line only if it lasted.
            listed = lost > 0 or length > ms_to_ns(config.rate_drop_window_ms, bound="max")
        elif mult < 2:  # asks for every missing message by name
            listed = lost > 0 and not at_most(length, period * mult)
        else:  # one missing message is a drop, two or more in a row are a gap
            listed = lost >= 2 and not at_most(length, period * max(mult, 2.5))
        if listed:
            state.gaps.add(end - start, start, end, missing, gone)
        elif lost:
            state.drops.add(end - start, start, end, missing, gone)


def _fit_in(length: float, period: float) -> int:
    """How many messages are missing from an interval this long."""
    return max(0, int(length / period + 0.5) - 1)


class _LongInterval:
    """How many messages fit in a long interval and the ones around it,
    against how many came. Another long one that begins before the queue of
    the first is empty belongs to it: ``parts`` has each as (length, start, end)."""

    __slots__ = ("parts", "total", "n", "missing", "nothing_late", "on_time", "budget", "slowest_queue", "uneven", "silent")

    @property
    def open(self) -> bool:
        """Whether the next interval could still make up for this one."""
        return self.missing > 0 and self.budget > 0 and self.on_time < (4 if self.missing < 4 else 8)

    @property
    def catching_up(self) -> bool:
        """Whether the messages that didn't come were still coming at last."""
        return not self.nothing_late and self.on_time == 0

    def goes_on(self, interval: int, period: float) -> bool:
        """Whether another long interval belongs to this one. Right after it, only if it isn't short, too:
        two messages lost one after the other are no queue."""
        return self.catching_up or self.silent and min(self.missing, _fit_in(interval, period)) >= 3

    def __init__(self, length: int, start: int, end: int, period: float, uneven: float = 0.0) -> None:
        self.parts = [(length, start, end)]
        self.total, self.n = length, 1
        self.missing, self.uneven = _fit_in(length, period), uneven
        self.nothing_late = True
        self.reopen()

    def reopen(self) -> None:
        """Start looking in the other direction."""
        self.on_time = 0  # intervals in a row that made up for nothing
        self.silent = True  # and not one came since the last long interval
        # How many more to look at: a long queue may empty at only 1.2 times the rate.
        self.budget = (3 if self.missing < 3 else 6) * self.missing + 4
        self.slowest_queue = 0.75 if self.missing < 3 else max(0.75, 0.9 - 0.5 * self.uneven)

    def add_long(self, interval: int, start: int, end: int, period: float) -> None:
        self.parts.append((interval, start, end))
        self.total += interval
        self.n += 1
        self.missing = max(0, int(self.total / period + 0.5) - self.n)
        self.reopen()

    def add(self, interval: int, period: float) -> None:
        self.total += interval
        self.n += 1
        missing = max(0, int(self.total / period + 0.5) - self.n)
        if missing < self.missing:
            self.missing, self.nothing_late = missing, False
        self.on_time = self.on_time + 1 if interval >= self.slowest_queue * period else 0
        self.silent = False
        self.budget -= 1


def _is_latched(topic: str) -> bool:
    return topic.rsplit("/", 1)[-1] in _LATCHED


def _is_events(topic: str) -> bool:
    return topic.rsplit("/", 1)[-1] in _EVENTS


def _uneven(state: TopicHealthState, topic: str, *, between_silences: bool = False) -> str | None:
    """Why a topic has no steady rate to judge, or None if it has one
    (``between_silences``: while it sends, however little that is)."""
    if state.expected or not state.intervals:
        return None
    if _is_events(topic):
        return "Its messages are events"
    if state.counted or state.known:
        return None
    unsteady = state.unsure or state.interval_ns <= 0 or state.steady_intervals < 0.5 * state.intervals
    if state.steps_ns is not None and (unsteady or state.steps_ns < 0.75 * state.interval_ns):
        return _in_steps(state)
    if unsteady:
        return (f"Messages don't come at a steady rate (intervals from {_ms(state.shortest_ns)} "
                f"to {_ms(state.longest[0])}), as with events, or when most messages of an uneven sender are lost")
    if between_silences:
        return None
    # Events: a handful of messages at a time, silent most of the time.
    # Few silences, or many messages between them, are a sensor cutting out.
    span, count = _own_span(state), state.dated
    if span <= _ONE_BURST_NS:
        return f"All {count} messages came within {_ms(span)}"
    if state.outage_ns > 0.5 * span and count <= (20 if state.outages >= 5 else 6) * (state.outages + 1) and state.outages >= 2:
        if state.steps_ns is not None:
            return _in_steps(state)
        bursts = state.outages + 1
        return f"Messages come in {bursts} bursts of about {round(count / bursts)}"
    return None


def lost_or_now_and_then(steps_ns: float, count: int, span_ns: int) -> str:
    """What :func:`sent_every` means for ``count`` messages over ``span_ns``."""
    sent = 1 + span_ns / steps_ns
    return (f"The intervals are multiples of {_ms(steps_ns)}: either the topic was sent at "
            f"~{rate_text(1e9 / steps_ns)}Hz and lost {_percent(max(0, sent - count), sent)} of its "
            f"messages, or it only publishes now and then")


def _in_steps(state: TopicHealthState) -> str:
    return lost_or_now_and_then(state.steps_ns, state.dated, _own_span(state))


class _When:
    """Seconds from the bag's start, by its log times, of a time as it is judged:
    without what a clock that was set back took off (see :class:`Clock`)."""

    def __init__(self, zero_ns: int, clock: Clock | None = None) -> None:
        self.zero_ns, self.clock = zero_ns, clock or Clock()

    def sec(self, ns: int) -> float:
        return (self.clock.log_time(ns) - self.zero_ns) / 1e9

    def put_back(self, issues: Iterable[HealthIssue]) -> None:
        """Give the issues the log times of what they are about."""
        for i in {id(i): i for i in issues}.values() if self.clock.steps else ():
            if i.start_time_ns is not None:
                start, end = self.clock.log_time(i.start_time_ns), self.clock.log_time(i.end_time_ns)
                if end < start:  # from before a step to after it: up to the step
                    end = next(s.before for s in self.clock.steps if s.from_ns > i.start_time_ns)
                for name, value in _span_of(start, max(start, end)).items():
                    setattr(i, name, value)


def _own_span(state: TopicHealthState) -> int:
    """From the topic's first message to its last, without the silences all topics share."""
    return state.last_ts - state.first_ts - state.left_out


def _outage_ns(state: TopicHealthState, config: HealthConfig) -> float:
    """From how long on a time without a message is an ERROR."""
    return max(sec_to_ns(config.gap_error_min_sec, bound="min"), _OUTAGE * state.interval_ns)


def _ms(ns: float | None) -> str:
    return f"{rate_text((ns or 0) / 1e6)}ms"  # its digits suit any small number


def _in_turn_text(missing: int, of: int) -> str:
    return f"every {of}{_ORDINAL.get(of % 10 if of not in (11, 12, 13) else 0, 'th')} message is missing" if missing == 1 else (
        f"the same {missing} of every {of} messages are missing")


_ONE_STOPPED = ", as when one of several nodes stops"
_ORDINAL = {1: "st", 2: "nd", 3: "rd"}


def _length(ms: float) -> str:
    return f"{ms / 1000:.1f}s" if ms >= 1000 else f"{ms:.0f}ms" if ms >= 1 else _ms(ms * 1e6)


def _percent(part: float, whole: float) -> str:
    p = 100 * part / whole
    return f"{p:.1f}%" if p >= 0.1 else f"{p:.2g}%"


def _count(n: int, noun: str) -> str:
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _result(check: str, score: float, issues: list[HealthIssue], **details: Any) -> tuple[HealthResult, float]:
    """A check's result, and its score before it's cut to 0-100."""
    fine = all(i.severity is Severity.INFO for i in issues)
    cut = max(0, int(score if fine else min(score, 99)))  # 100 is a check without a warning
    return HealthResult(check, passed=score >= 100 and fine, score=cut, issues=issues, details=details), score


def finalize_state(
    state: TopicHealthState,
    topic: str,
    bag_start_ns: int,
    bag_end_ns: int,
    config: HealthConfig,
    expected_hz: float | None = None,
    part: str = "bag",
    real_span: tuple[int, int] | None = None,
    shared: Sequence[tuple[int, int]] = (),
    when: _When | None = None,
) -> TopicHealth:
    """Judge what's left in the buffer and turn a topic's state into its result.

    ``real_span``: the bag's first and last log time without those that can't
    be right (:func:`_real_span`); None: they all can. ``shared``: the silences
    of every topic, which aren't this one's fault (:func:`_shared_silences`). ``when``:
    for the times in a message, if they don't simply count from ``bag_start_ns``.

    A score under 100 always comes with an issue that explains it.
    """
    _finish(state, config, expected_hz)
    _judge_by_count(state, topic, config)
    when = when or _When(bag_start_ns)

    if state.count == 0 and state.known and state.begins_ns is not None and state.ends_ns is not None:
        silent = state.ends_ns - state.begins_ns
        if silent > max(2.5, config.gap_multiplier) * state.interval_ns:
            result, _ = _result("time_gaps", 0, [HealthIssue(
                "time_gaps", Severity.ERROR if silent >= _outage_ns(state, config) else Severity.WARNING,
                f"No messages in this {part}, though the topic sends one every {_ms(state.interval_ns / state.each)} "
                f"elsewhere in the recording", topic=topic, **_span_of(state.begins_ns, state.ends_ns),
                details={"gap_duration_ms": silent / 1e6, "estimated_missing": int(silent / state.interval_ns * state.each)},
            )], missing=int(silent / state.interval_ns * state.each), messages=0, gaps=1, drops=0, slower=0)
            return TopicHealth(topic=topic, score=0, results=[result], issues=result.issues)
    if state.count == 0:
        first, last = real_span or (bag_start_ns, bag_end_ns)
        if state.known and state.runs_before != state.runs_after and (
                last - first > max(2.5, config.gap_multiplier) * state.interval_ns):
            # As in _completeness_result: one that stopped for good is an ERROR, one that starts late isn't.
            ended = state.runs_before
            stopped = _result("topic_completeness", 100 * (1 - _END_COST) if ended else 0, [HealthIssue(
                "topic_completeness",
                Severity.ERROR if ended and last - first >= _outage_ns(state, config) else Severity.WARNING,
                f"No messages in this {part}: the topic {'stopped before' if ended else 'starts after'} it",
                topic=topic, **_span_of(first, last))])
            return _scored(topic, [stopped if name == "topic_completeness" else _result(name, 100, [])
                                   for name in HealthConfig().weights], config)
        return TopicHealth(topic=topic, score=100, empty=True, issues=[HealthIssue(
            check_name="topic_completeness", severity=Severity.INFO,
            message=(f"No messages in this {part}" if state.runs_before or state.runs_after
                     else "Recorded no messages"), topic=topic,
        )])
    wrong_times = _wrong_time_issues(state, topic, real_span)
    latched = (state.dated < 2 and not state.known) or _is_latched(topic)
    if latched and not wrong_times:
        return TopicHealth(topic=topic, score=100)

    enough = not latched and (state.known or state.dated >= config.min_messages_for_rate_check)
    state.stopped = enough and state.first_ts == state.last_ts and state.dated >= config.min_messages_for_rate_check
    uneven = _uneven(state, topic) if enough and not state.stopped else None
    has_rate = enough and uneven is None and bool(state.interval_ns)
    state.steady = has_rate
    whole = not latched and uneven is None
    first, last = real_span or (bag_start_ns, bag_end_ns)
    scored = [
        _rate_result(state, topic, uneven, config, when, first, last) if has_rate or uneven
        else _result("message_rate_stability", 100, []),
        _gap_result(state, topic, config) if has_rate else _result("time_gaps", 100, []),
        _order_result(state, topic, config, when, wrong_times),
        _completeness_result(state, topic, first, last, config, has_rate, part, shared) if whole
        else _result("topic_completeness", 100, []),
        _size_result(state, topic, config) if whole else _result("message_size_anomalies", 100, []),
    ]
    return _scored(topic, scored, config)


def _scored(topic: str, scored: list[tuple[HealthResult, float]], config: HealthConfig) -> TopicHealth:
    """The topic's result from those of its checks, each with its score before it was cut to 0-100."""
    results = [r for r, _ in scored]
    issues = [i for r in results for i in r.issues]

    # Messages that are gone can cost more than the check's weight (see _GAP_COST).
    weights = {r.check_name: config.weights.get(r.check_name, 10) for r in results}
    total = sum(weights.values())
    points = sum((s if r.check_name in ("time_gaps", "topic_completeness") else max(0, s)) * weights[r.check_name]
                 for r, s in scored)
    score = max(0, int(points / total + 1e-9)) if total > 0 else 100
    if any(i.severity is not Severity.INFO for i in issues):  # 100 is a topic without a warning
        score = min(score, 99)
    return TopicHealth(topic=topic, score=score, results=results, issues=issues)


def _finish(state: TopicHealthState, config: HealthConfig, expected_hz: float | None) -> None:
    """Judge what's still waiting. Does nothing the second time."""
    if state.finished:
        return
    if expected_hz and state.interval_ns is None:
        state.interval_ns, state.expected = 1e9 / expected_hz, True
    _judge(state, config, final=True)
    _end_stuck(state)
    state.finished = True


def _wrong_time_issues(
    state: TopicHealthState, topic: str, real_span: tuple[int, int] | None,
) -> list[HealthIssue]:
    """The messages whose log time isn't within ``real_span``, a line for
    those without a time, those before it and those after it."""
    if real_span is None:
        return []
    first, last = real_span
    found = []
    if n := _unset(state, first):
        found.append((n, 0, 0, f"{_count(n, 'message')} {'has' if n == 1 else 'have'} log time 0: "
                               "the recorder had no clock yet"))
    for eras, days, side in (
        ([e for e in state.eras if e[1] < first], lambda e: first - e[-1][1], "before"),
        ([e for e in state.eras if e[0] > last], lambda e: e[0][0] - last, "after"),
    ):
        if eras:
            n = sum(e[2] for e in eras)
            found.append((n, eras[0][0], eras[-1][1], (
                f"{_count(n, 'message')} {'is' if n == 1 else 'are'} dated {_date(eras[0][0])}, "
                f"{days(eras) // (86_400 * 10**9):,} days {side} the rest of the bag")))
    state.wrong_times = sum(f[0] for f in found)
    if right := [e for e in state.eras if first <= e[0] <= last]:
        state.first_ts = max(state.first_ts, right[0][0])
        state.last_ts = right[-1][1]
    return [HealthIssue("timestamp_ordering", Severity.ERROR, message, topic=topic, **_span_of(start, end),
                        details={"wrong_times": n}) for n, start, end, message in found]


def _date(ns: int) -> str:
    return datetime.fromtimestamp(ns // 10**9, timezone.utc).strftime("%Y-%m-%d")


def _rate_result(
    state: TopicHealthState, topic: str, uneven: str | None, config: HealthConfig,
    when: _When, bag_start_ns: int, bag_end_ns: int,
) -> tuple[HealthResult, float]:
    check = "message_rate_stability"
    if uneven is not None:
        longest, at = state.longest
        message = (f"{uneven}, so the rate, gap, start, end and size checks don't apply. Longest silence: "
                   f"{length_text(longest / 1e9)}, from {length_text(when.sec(at))}.")
        late, early = when.sec(state.first_ts), when.sec(state.last_ts)
        if (bag_end_ns - bag_start_ns) - (state.last_ts - state.first_ts) > (
                config.completeness_threshold * (bag_end_ns - bag_start_ns)):
            message += f" All messages are between {length_text(late)} and {length_text(early)}."
        unsure = state.steps_ns is not None and not _is_events(topic)
        issue = HealthIssue(check, Severity.WARNING if unsure else Severity.INFO, message, topic=topic,
                            **(_span_of(state.first_ts, state.last_ts) if unsure else _span_of(at, at + longest)))
        return _result(check, 100, [issue], irregular=True, sending_hz=state.tally.rate_while_sending())

    expected = 1e9 / state.interval_ns * (state.usually or state.each)
    span, outage_ns = _own_span(state), _outage_ns(state, config)
    idles = _idles(state)
    one_of_several = bool(state.fewer_ns) and state.nodes != 1 and not state.steps_ns and not state.pauses
    issues = _how_it_was_judged(state, topic, expected)
    swings = idles and state.slow.count >= _SWINGS
    if swings:
        slow = 1e9 * sum(n for _, _, _, n in state.slow.listed()) / sum(length for length, *_ in state.slow.listed())
        issues.append(HealthIssue(
            check, Severity.WARNING,
            f"The rate went from ~{rate_text(expected)}Hz to ~{rate_text(slow)}Hz and back {state.slow.count} times, and was "
            f"the lower one for {_percent(state.slow_ns, span)} of the time: either messages were lost then, or the "
            "topic has two rates, so the score leaves it out",
            topic=topic, **_span_of(state.slow.first, state.slow.last),
            details={"count": state.slow.count, "actual_hz": slow, "expected_hz": expected},
        ))
    issues += [HealthIssue(
        check_name=check,
        severity=Severity.ERROR if not state.counted and not idles and at_most(
            outage_ns, length / (n / state.each)) else Severity.WARNING,
        message=(f"Message rate dropped to {rate_text(n / (length / 1e9))}Hz "
                 f"(expected ~{rate_text(expected)}Hz) for {length / 1e6:.0f}ms"
                 + (_ONE_STOPPED if one_of_several else "")),
        topic=topic,
        **_span_of(start, end),
        details={"actual_hz": n / (length / 1e9), "expected_hz": expected},
    ) for length, start, end, n in ([] if swings else state.slow.listed())]
    if state.slow.count > len(state.slow) and not swings:
        issues.append(HealthIssue(
            check, Severity.WARNING,
            f"The rate dropped {state.slow.count} times, for {_percent(state.slow_ns, span)} of the time; "
            f"the {len(state.slow)} longest are listed",
            topic=topic, **_span_of(state.slow.first, state.slow.last),
            details={"count": state.slow.count, "expected_hz": expected},
        ))
    if state.fast.count:
        length, start, end, n = max(state.fast.listed())
        hz = n / (length / 1e9)
        times = "" if state.fast.count == 1 else (
            f". It rose {state.fast.count} times, for {length_text(state.fast_ns / 1e9)} in all; this is the longest")
        issues.append(HealthIssue(
            check, Severity.WARNING,
            f"Message rate rose to {rate_text(hz)}Hz ({'expected' if state.expected else 'usually'} ~{rate_text(expected)}Hz) for {length_text(length / 1e9)} "
            f"at {time_text(when.sec(start))}{times}",
            topic=topic, **_span_of(start, end),
            details={"rise_hz": hz, "expected_hz": expected, "count": state.fast.count},
        ))
    here, due = state.tally.rate_while_sending(), state.recorded_hz * span / 1e9
    # A part that is slower from its start to its end is steady by itself. Silences elsewhere only lower the average.
    if (here < (1 - config.rate_drop_threshold) * state.recorded_hz and due - state.dated > 3 * due ** 0.5):
        issues.append(HealthIssue(
            check, Severity.INFO, f"~{rate_text(here)}Hz in this part of the recording, and ~{rate_text(state.recorded_hz)}Hz "
            "on average over all of it", topic=topic, **_span_of(state.first_ts, state.last_ts),
            details={"actual_hz": here, "recorded_hz": state.recorded_hz}))
    changed = _RATE_COST * state.fast_ns / span if span else 0.0
    if idles and not swings:  # else the messages that a slower stretch lacks are missing ones, and cost what those do
        changed += _RATE_COST * (state.slow_ns - state.fewer_ns) / span + _GAP_COST * state.fewer / (state.dated + state.fewer)
    score = max(0.0, 100 * (1 - changed))
    return _result(check, score, issues, significant_drops=state.slow.count, slow_sec=state.slow_ns / 1e9,
                   rises=state.fast.count, one_of_several=one_of_several, sending_hz=here,
                   may_lack=(two_ways.share, two_ways.instead) if (two_ways := _two_ways(state)) else None)


class _TwoWays(NamedTuple):
    """What a topic's times say that can be loss, and can be how it is."""
    text: str
    share: float  # of its messages that would be lost
    instead: str  # what else it can be


def _two_ways(state: TopicHealthState) -> _TwoWays | None:
    if state.in_turn:
        missing, of = state.in_turn
        nodes = state.nodes != 1 and (missing > 1 or of <= 4)  # more of two nodes' messages don't fall into step
        one = "a sensor read by a slightly faster loop" if missing == 1 else "a node that sends several in a row and then pauses"
        others = f"two nodes with different rates, or {one}," if nodes else one
        return _TwoWays(f"It looks as if {_in_turn_text(missing, of)}; {others} can look like that, too", missing / of,
                        "several nodes publish on it" if nodes else f"it is {one}")
    if state.pauses and state.pauses.even and state.pauses.length <= 0.55 * state.pauses.every:
        length, every, interval = state.pauses.length, state.pauses.every, state.pauses.interval
        fit_in = max(1.0, length / interval - 1)  # between the last one before it and the first after
        return _TwoWays(f"It looks as if ~{fit_in:.0f} messages are missing every {_ms(every)}; a node that sends "
                        f"{(every - length) / interval + 1:.0f} in a row and then pauses can look like that, too", length / every,
                        "it pauses that often")
    if state.lost_of:
        of, share = state.lost_of
        return _TwoWays(f"Up to {of} messages come at a time, {of * (1 - share):.3g} on average: either {share:.0%} of them "
                        "were lost, or the number sent varies", share, "the number it sends varies")
    if state.maybe_lost:
        return _TwoWays(f"Between its messages is time for ~{state.maybe_lost / (1 - state.maybe_lost):.0%} more: either they "
                        "were lost, or several nodes publish on it, one of them many messages at a time", state.maybe_lost,
                        "one of several nodes sends many at a time")
    if state.counted and state.steps_ns:
        sent = _own_span(state) / state.steps_ns
        return _TwoWays(_in_steps(state), max(0.0, 1 - state.dated / sent), "it only publishes now and then")
    return None


def _idles(state: TopicHealthState) -> bool:
    """Whether a slower stretch may be how it is: it was slower most of the time, as when nothing happens,
    or sends when it is done with something."""
    return not state.expected and (state.when_done or state.slow_ns > 0.5 * _own_span(state))


def _how_it_was_judged(state: TopicHealthState, topic: str, hz: float) -> list[HealthIssue]:
    """What the checks can't tell of a topic whose intervals differ, as a note."""
    severity = Severity.INFO
    if two_ways := _two_ways(state):
        severity = Severity.WARNING
        message = f"{two_ways.text}, so the score leaves it out"
    elif state.pauses:
        message = (f"Messages come about {state.pauses.messages:.0f} at a time, every {_ms(state.pauses.every)}, so the topic is "
                   f"judged by how many come, ~{rate_text(hz)} a second. "
                   + ("If the first or last of them are lost, that doesn't show" if state.pauses.even else
                      "Messages lost now and then don't show"))
    elif state.together_ns and not state.whole:
        message = (f"The number of messages sent at a time varies, {state.each:.3g} on average and up to {state.most}, "
                   "so lost ones don't show")
    elif state.counted:
        why = (f"{state.nodes} nodes publish on the topic" if state.nodes > 1
               else "The time between messages varies, as when several nodes publish on the topic")
        stops = (f"a node with less than {math.ceil(100 * state.shows - 1e-6)}% of them that stops" if state.shows < 0.9
                 else "one of the nodes that stops" + ": they are too few" * (state.shows <= 1))
        message = (f"{why}, so it is judged by how many come, ~{rate_text(hz)} a second. Messages lost now and "
                   f"then, or all the time, don't show, nor does {stops}")
    elif state.uneven > 1.5 * _UNEVEN and not state.expected:
        message = (f"The time between messages varies by about {state.uneven:.0%}, so a single missing one may "
                   f"not show" + (": more may be missing than were counted" if state.missing else ""))
    else:
        return []
    return [HealthIssue("message_rate_stability", severity, message, topic=topic,
                        **_span_of(state.first_ts, state.last_ts), details={"hz": hz, "nodes": state.nodes})]


def _gap_result(state: TopicHealthState, topic: str, config: HealthConfig) -> tuple[HealthResult, float]:
    """The gaps and the missing messages.

    What counts for an ERROR is the time or the share of the topic that is
    gone, not the number of messages in a row: 5 of a 1 kHz IMU are 6 ms.
    """
    check = "time_gaps"
    # What the slower stretches lack is missing, too.
    n_slow = 0 if _idles(state) else state.slow.count
    missing_in_all = state.missing + (round(state.lacking) if n_slow else 0)
    total = missing_in_all + state.dated
    lost = missing_in_all / max(1, total)
    too_many = max(1, config.loss_error_threshold * total)
    outage_ns = _outage_ns(state, config)
    # From here on the topic had a pace, its usual one or a slower one.
    going = min((at for at in (state.steady_from, state.paced_from) if at is not None), default=None)
    issues, late = [], 0
    for length, start, end, missing, gone in state.gaps.listed():
        if missing:
            told = f"~{missing} missing message{'' if missing == 1 else 's'}"
        else:
            told = "none missing: the messages came late"
        severe = missing and (gone >= outage_ns or at_most(too_many, missing))
        # A node that sends a message or two before it gets going is late, not broken.
        if severe and not state.runs_before and going is not None and end <= going:
            severe = False
            late += missing
            told += ", before the topic reached its usual rate"
        issues.append(HealthIssue(
            check_name=check,
            severity=Severity.ERROR if severe else Severity.WARNING,
            message=f"Gap of {_ms(length)} detected ({told})",
            topic=topic,
            **_span_of(start, end),
            details={"gap_duration_ms": length / 1e6, "estimated_missing": missing},
        ))
    unlisted = state.gaps.count - len(issues)
    too_much = at_most(too_many, missing_in_all - late)
    if state.drops.count or unlisted or (too_much and (len(issues) > 1 or n_slow)):
        # The gaps above don't tell it all: give the totals.
        places = []
        if state.drops.count:
            places.append(_count(state.drops.count, "short drop"))
        if state.gaps.count:
            places.append(_count(state.gaps.count, "gap")
                          + (f", of which the {len(issues)} longest are listed" if unlisted else ""))
        if n_slow:
            places.append(f"{n_slow} slower stretch{'es' * (n_slow > 1)}")
        where = " and ".join(filter(None, (", ".join(places[:-1]), places[-1])))
        parts = [p for p in (state.drops, state.gaps, state.slow) if p.count]
        issues.append(HealthIssue(
            check_name=check,
            severity=Severity.ERROR if too_much else Severity.WARNING if lost >= 0.01 else Severity.INFO,
            message=(f"About {missing_in_all} of {total} messages missing "
                     f"({_percent(missing_in_all, total)}), in {where}{_besides(state.left_out)}. "
                     f"Typical interval: {_ms(state.pauses.interval if state.pauses and state.pauses.even else state.interval_ns)}"),
            topic=topic,
            **_span_of(min(p.first for p in parts), max(p.last for p in parts)),
            details={"missing": missing_in_all, "missing_percent": 100 * missing_in_all / total,
                     "drops": state.drops.count, "gaps": state.gaps.count},
        ))
    return _result(check, 100 * (1 - _GAP_COST * lost), issues, missing=missing_in_all, messages=state.dated,
                   gaps=state.gaps.count, drops=state.drops.count, slower=n_slow, left_out=state.left_out)


def _besides(left_out_ns: int) -> str:
    """What the number of messages that a topic misses doesn't count."""
    return f", besides those of the {length_text(left_out_ns / 1e9)} in which no topic has a message" if left_out_ns else ""


def _order_result(
    state: TopicHealthState, topic: str, config: HealthConfig, when: _When, wrong_times: list[HealthIssue],
) -> tuple[HealthResult, float]:
    check = "timestamp_ordering"
    if state.stopped:
        return _result(check, 0, [*wrong_times, HealthIssue(
            check, Severity.ERROR,
            f"All {state.dated} messages have the same log time, so their rate and gaps can't be checked",
            topic=topic, **_span_of(state.first_ts, state.last_ts),
        )], log_back=0, stamp_back=0)
    severe_ns = ms_to_ns(config.out_of_order_error_min_ms, bound="min")
    issues = [HealthIssue(
        check_name=check,
        severity=Severity.ERROR if jump >= severe_ns else Severity.WARNING,
        message=f"Out-of-order timestamp: jumped backwards by {_ms(jump)}",
        topic=topic,
        **_span_of(start, end),
        details={"jump_ms": -jump / 1e6},
    ) for jump, start, end in state.log_back.listed()]
    bad = state.log_back.count
    if bad > len(issues):
        issues.append(HealthIssue(
            check, max((i.severity for i in issues), key=_RANK.index),
            f"Log time jumped backwards {bad} times; the {len(issues)} largest jumps are listed",
            topic=topic, **_span_of(state.log_back.first, state.log_back.last),
            details={"count": bad},
        ))
    n = state.stamp_back.count
    if n:
        largest = max(jump for jump, _, _ in state.stamp_back.listed())
        message = f"header.stamp went backwards {'once' if n == 1 else f'{n} times'}, by up to {_ms(largest)}"
        many = state.stamp_count >= 20 and n > _MANY_PUBLISHERS * state.stamp_count
        if many:
            message += ". This often, it usually means several nodes publish on the topic"
        else:
            bad = max(bad, n)  # a message stored too late steps back in both: one fault
        issues.append(HealthIssue(
            check, Severity.INFO if many else Severity.WARNING, message, topic=topic,
            **_span_of(state.stamp_back.first, state.stamp_back.last),
            details={"count": n, "jump_ms": -largest / 1e6},
        ))
    if state.stuck.count:
        length, start, end, n = max(state.stuck.listed())
        issues.append(HealthIssue(
            check, Severity.WARNING,
            f"header.stamp stood still for {length_text(length / 1e9)} at {time_text(when.sec(start))} "
            f"while {n:,} messages came"
            + (f", and {state.stuck.count - 1} more time{'s' * (state.stuck.count > 2)}" if state.stuck.count > 1 else ""),
            topic=topic, **_span_of(start, end),
            details={"stuck_sec": length / 1e9, "messages": n, "count": state.stuck.count},
        ))
    if state.stamps_unset and state.stamps_set:
        share = state.stamps_unset / state.count
        issues.append(HealthIssue(
            check, Severity.WARNING if share >= 0.01 else Severity.INFO,
            f"header.stamp is not set (0) on {state.stamps_unset:,} of {state.count:,} messages",
            topic=topic, **_span_of(state.first_ts, state.last_ts),
            details={"stamps_unset": state.stamps_unset},
        ))
    bad += state.wrong_times
    return _result(check, 100 * (1 - _ORDER_COST * bad / max(state.count - 1, 1)), wrong_times + issues,
                   log_back=state.log_back.count, stamp_back=state.stamp_back.count)


def _completeness_result(
    state: TopicHealthState, topic: str, bag_start_ns: int, bag_end_ns: int,
    config: HealthConfig, has_rate: bool, part: str, shared: Sequence[tuple[int, int]],
) -> tuple[HealthResult, float]:
    """Whether the topic covers the recording, give or take its own interval.

    Under min_messages_for_rate_check messages nobody can tell a sensor that
    stopped from a node that had little to say, and neither for a few
    messages right at the start: those are only mentioned.
    """
    check = "topic_completeness"

    def between(start: int, end: int) -> int:
        """How long, without the silences every topic shares."""
        return end - start - sum(b - a for a, b in shared if start <= a and b <= end)

    bag_ns = between(bag_start_ns, bag_end_ns)
    if bag_ns <= 0 or not state.interval_ns or (not has_rate and state.dated < 5):
        return _result(check, 100, [])
    tolerance = max(bag_ns * config.completeness_threshold, 1.5 * state.interval_ns)
    # 5% of an hour is three minutes. Nodes start late, but that long before the end none stops for good.
    at_the_end = max(1.5 * state.interval_ns, min(
        bag_ns * config.completeness_threshold, _LATEST_END_NS * config.completeness_threshold / 0.05))
    delay, early = between(bag_start_ns, state.first_ts), between(state.last_ts, bag_end_ns)
    unsure = not has_rate or (between(bag_start_ns, state.last_ts) <= tolerance and state.dated < 20)
    severity = Severity.INFO if unsure else Severity.WARNING
    issues, cost = [], 0.0
    if not at_most(delay, tolerance) and not unsure and not state.runs_before:
        cost += delay / bag_ns
        issues.append(HealthIssue(
            check_name=check,
            severity=severity,
            message=f"Topic starts {length_text(delay / 1e9)} after {part} start",
            topic=topic,
            **_span_of(bag_start_ns, state.first_ts),
            details={"delay_sec": delay / 1e9},
        ))
    if not at_most(early, at_the_end) and not state.runs_after:
        cost += _END_COST * early / bag_ns
        # A few seconds before the end, the nodes may have been stopped before the recorder.
        died = min(config.loss_error_threshold * bag_ns, max(_LATEST_END_NS, _outage_ns(state, config)))
        issues.append(HealthIssue(
            check_name=check,
            severity=Severity.ERROR if not unsure and at_most(died, early) else severity,
            message=(f"Topic ends {length_text(early / 1e9)} before {part} end"
                     + (f". With {state.dated} messages, that may be all it had to send" if unsure else "")),
            topic=topic,
            **_span_of(state.last_ts, bag_end_ns),
            details={"early_sec": early / 1e9},
        ))
    return _result(check, 100 if unsure else 100 * (1 - cost), issues)


def _size_result(state: TopicHealthState, topic: str, config: HealthConfig) -> tuple[HealthResult, float]:
    check = "message_size_anomalies"
    if state.size_count < config.min_messages_for_size_check or not state.size_off:
        return _result(check, 100, [])
    # A type with lists or strings in it (diagnostics, markers) changes size
    # all the time; a fault or a new setting changes it once or now and then.
    # But not like a clock, as a second node on /tf does, and a fault makes
    # messages smaller, where the key frames of a video are larger.
    # A list with nothing in it and a picture of the dark are smaller too, so
    # that's a warning, however many there are.
    n, (_, apart, squares) = state.size_changes, state.size_apart
    regular = squares / (n - 1) <= 1.1 * (apart / (n - 1)) ** 2 if n >= 10 else False
    larger, smaller = state.size_larger, state.size_off - state.size_larger
    varies = n >= 3 and n > 0.01 * state.size_count or regular or n >= 10 and larger >= 0.9 * state.size_off
    drifts = not state.size_jumped
    if drifts:
        severity = Severity.INFO
        message = (f"Message size drifts, never by much at once ({state.size_min} to {state.size_max} bytes, "
                   f"median: {state.typical_size:.0f} bytes): normal for compressed images")
    elif varies:
        severity = Severity.INFO
        message = (f"Message size often changes ({state.size_min} to {state.size_max} bytes, usually "
                   f"{state.typical_size:.0f}): normal for a type with lists or text in it, "
                   f"a sign of corrupt messages in any other")
    elif not smaller:
        severity = Severity.WARNING
        message = (f"{_count(state.size_off, 'message')} larger than usual (up to {state.size_max} bytes, usually "
                   f"{state.typical_size:.0f}): a longer list or text, or a setting that changed")
    else:
        severity = Severity.WARNING
        size = (f"of another size than usual ({smaller} smaller, {larger} larger; {state.size_min} to {state.size_max}" if larger else
                f"smaller than usual (down to {state.size_min}")
        message = (f"{_count(state.size_off, 'message')} {size} bytes, usually {state.typical_size:.0f}): a "
                   f"{'shorter or longer' if larger else 'shorter'} list or text, a compressed picture with less in it, "
                   f"a setting that changed, or messages cut short")
    issue = HealthIssue(
        check_name=check,
        severity=severity,
        message=message,
        topic=topic,
        **_span_of(state.size_off_span[0], state.size_off_span[1]),
        details={
            "anomaly_count": state.size_off,
            "smaller_count": smaller,
            "median_size": state.typical_size,
            "mean_size": state.size_sum / state.size_count,
            "min_size": float(state.size_min),
            "max_size": float(state.size_max),
        },
    )
    return _result(check, 100, [issue])


def _in_one_line(result: HealthResult, bag_start_sec: float) -> HealthIssue:
    """Everything a check found on a topic as one issue, for people to read."""
    issues, found = result.issues, result.details
    shown = worst = max(issues, key=lambda i: _RANK.index(i.severity))  # the first of the worst
    message = "; ".join(i.message for i in issues)

    def at() -> str:
        return f"at {time_text(shown.start_time_sec - bag_start_sec)}"

    if result.check_name == "time_gaps":
        where = []
        if found["gaps"]:
            shown = max((i for i in issues if "gap_duration_ms" in i.details),
                        key=lambda i: i.details["gap_duration_ms"])
            longest = f"{_length(shown.details['gap_duration_ms'])} {at()}"
            where.append(f"1 gap of {longest}" if found["gaps"] == 1 else
                         f"{found['gaps']} gaps, the longest {longest}")
        if found["drops"]:
            where.append(_count(found["drops"], "short drop"))
        if found["slower"]:
            where.append(f"{found['slower']} slower stretch{'es' * (found['slower'] > 1)}")
        missing, total = found["missing"], found["missing"] + found["messages"]
        message = worst.message if not found["messages"] else ", and ".join(where) + ": " + (
            f"about {missing} of {total} messages missing ({_percent(missing, total)}){_besides(found['left_out'])}" if missing
            else "none missing, the messages came late")
    elif result.check_name == "message_rate_stability" and found.get("significant_drops"):
        n = found["significant_drops"]
        shown = max((i for i in issues if "actual_hz" in i.details), key=lambda i: i.end_time_sec - i.start_time_sec)
        longest = (f"to {rate_text(shown.details['actual_hz'])}Hz "
                   f"(expected ~{rate_text(shown.details['expected_hz'])}Hz) for "
                   f"{_length(1000 * (shown.end_time_sec - shown.start_time_sec))} {at()}")
        message = f"The rate dropped {longest}" if n == 1 else (
            f"The rate dropped {n} times, for {length_text(found['slow_sec'])} in all, the longest time {longest}")
        if found["one_of_several"]:
            message += _ONE_STOPPED
        # What isn't about a drop: a rise, or that every third message may be missing.
        message += "".join(f"; {i.message}" for i in issues if i.severity is not Severity.INFO
                           and not {"actual_hz", "count"} & i.details.keys() or "rise_hz" in i.details)
    elif result.check_name == "timestamp_ordering" and found["log_back"]:
        n = found["log_back"]
        jumps = [i for i in issues if "jump_ms" in i.details and not i.message.startswith("header.stamp")]
        shown = max(jumps, key=lambda i: -i.details["jump_ms"])
        told = [f"Log time jumped backwards {'once, by' if n == 1 else f'{n} times, by up to'} "
                f"{_ms(-1e6 * shown.details['jump_ms'])} {at()}"]
        wrong = [i.message for i in issues if "wrong_times" in i.details]
        message = "; ".join(wrong + told + [i.message for i in issues if i.message.startswith("header.stamp")])
    elif result.check_name == "message_size_anomalies":
        message += f", first {at()}"
    return HealthIssue(result.check_name, worst.severity, message, topic=worst.topic,
                       start_time_sec=shown.start_time_sec, end_time_sec=shown.end_time_sec,
                       start_time_ns=shown.start_time_ns, end_time_ns=shown.end_time_ns)


def _shared_silences(
    states: dict[str, TopicHealthState], config: HealthConfig, real_span: tuple[int, int] | None,
) -> list[tuple[int, int]]:
    """The times in which no topic has a message, though two or more had a steady
    rate until then, and one goes on with its own at the end. One topic going quiet
    is its sensor; all of them at once is the recorder or its clock."""
    first, last = real_span or (-_NEVER, _NEVER)
    ends = {t: (max(s.first_ts, first), min(s.last_ts, last)) for t, s in states.items() if s.dated}
    steady = [t for t in ends if not _is_latched(t)
              and (states[t].known or states[t].dated >= config.min_messages_for_rate_check)
              and states[t].interval_ns and _uneven(states[t], t, between_silences=True) is None]
    # Where a part of a recording begins or ends, a topic that runs on is silent from there, or to there.
    outer = {t: (states[t].begins_ns if states[t].begins_ns is not None else -_NEVER,
                 states[t].ends_ns if states[t].ends_ns is not None else _NEVER) for t in ends}
    # Those with the fewest silences first: after two topics of a sound recording nothing is left.
    shared: list[tuple[int, int]] = [(-_NEVER, _NEVER)]
    for t in sorted(ends, key=lambda t: len(states[t].silences)):
        silences, (start, end) = states[t].silences, ends[t]
        own = [(outer[t][0], start), *((a, b) for a, b in silences.tolist() if a >= start and b <= end), (end, outer[t][1])]
        shared = _overlaps(shared, own)
        if not shared:
            return []
    found = []
    for a, b in shared:
        if a == -_NEVER or b == _NEVER:
            continue
        stopped, resumed, paced = [], False, False
        for t in steady:
            s, (start, end) = states[t], ends[t]
            if s.interval_ns >= 0.5 * (b - a):
                continue  # too slow to tell
            spans = [(outer[t][0], start), *s.silences.tolist(), (end, outer[t][1])]
            before, after = next((x, y) for x, y in spans if x <= a and b <= y)
            if a - before <= 2 * s.interval_ns:
                stopped.append(s.interval_ns / s.each)
                paced = paced or _uneven(s, t) is None
            resumed = resumed or after - b <= 2 * s.interval_ns
        # Of topics that all send now and then, as detections do, none shows that the recorder stopped.
        if (len(stopped) >= 2 and paced and resumed and b - a >= sec_to_ns(config.clock_jump_min_sec, bound="min")
                and at_most(config.clock_jump_multiplier * min(stopped), b - a)):
            found.append((a, b))
    return found


def _overlaps(xs: list[tuple[int, int]], ys: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Where two sorted lists of spans overlap."""
    out, i, j = [], 0, 0
    while i < len(xs) and j < len(ys):
        a, b = max(xs[i][0], ys[j][0]), min(xs[i][1], ys[j][1])
        if a < b:
            out.append((a, b))
        if xs[i][1] < ys[j][1]:
            i += 1
        else:
            j += 1
    return out


def _silent_at_the_edges(state: TopicHealthState, config: HealthConfig) -> None:
    """Count as gaps what a part of a recording lacks of a topic that runs on beyond it."""
    if not state.interval_ns or not state.begun:
        return
    times = config.gap_multiplier if state.counted else max(2.5, config.gap_multiplier, _longest_usual(state))
    for start, end in ((state.begins_ns, state.first_ts), (state.last_ts, state.ends_ns)):
        if start is not None and end is not None and end - start > times * state.interval_ns:
            missing = max(1, int((end - start) / state.interval_ns * state.each))
            state.missing += missing
            state.gaps.add(end - start, start, end, missing, end - start)


def _leave_out(
    state: TopicHealthState, topic: str, shared: list[tuple[int, int]], config: HealthConfig,
) -> set[tuple[int, int]]:
    """Take silences that every topic shares out of what this one is blamed for.
    Returns those in which it lost messages."""
    lost = set()
    for a, b in shared:
        if state.first_ts <= a < b <= state.last_ts:
            state.left_out += b - a
            if state.outages and b - a >= _OUTAGE * state.interval_ns:
                state.outages, state.outage_ns = state.outages - 1, max(0, state.outage_ns - (b - a))
    if not shared:
        return lost
    # One sensor outage may span several recorder pauses. Keep its original
    # log times, but estimate its loss from the time actually recorded.
    for kind in (state.gaps, state.drops):
        for gap in kind.listed(include_reserve=True):
            length, start, end, missing, empty = gap
            i = bisect_left(shared, (start,))
            if i == len(shared) or shared[i][1] > end:
                continue
            paused = 0
            while i < len(shared) and shared[i][1] <= end:
                a, b = shared[i]
                # There was a message at each end of a pause. Exclude only
                # the sends due strictly inside it, even at the fastest rate.
                first = math.floor((a - start) / state.interval_ns) + 1
                paused += max(0, math.ceil((b - start) / state.interval_ns) - first)
                if missing and state.interval_ns < 0.5 * (b - a) and _uneven(state, topic) is None:
                    lost.add((a, b))
                i += 1
            kind.remove(gap)
            state.missing -= missing
            rest = length - paused * state.interval_ns
            if rest > max(2.5, config.gap_multiplier) * state.interval_ns and missing:
                missing = min(missing, round(_fit_in(rest, state.interval_ns) * state.each))
                if missing:
                    state.missing += missing
                    state.gaps.add(length, start, end, missing, max(0, empty - paused * state.interval_ns))
    return lost


def _silence_issues(
    shared: list[tuple[int, int]], lost: set[tuple[int, int]], when: _When, config: HealthConfig,
) -> list[HealthIssue]:
    return [HealthIssue(
        check_name="timestamp_ordering",
        severity=Severity.ERROR if (a, b) in lost and b - a >= sec_to_ns(config.gap_error_min_sec, bound="min") else Severity.WARNING,
        message=(f"No topic has a message for {length_text((b - a) / 1e9)}, from {time_text(when.sec(a))} on: the "
                 + ("recording was paused or stalled, or the recorder's clock was set forward" if (a, b) in lost else
                    "recorder stalled, and the messages came late")),
        **_span_of(a, b),
        details={"jump_sec": (b - a) / 1e9},
    ) for a, b in shared]


def _step_issues(when: _When) -> list[HealthIssue]:
    return [HealthIssue(
        check_name="timestamp_ordering", severity=Severity.ERROR,
        message=(f"The log times of all topics step back by {length_text(s.back_ns / 1e9)}, from "
                 f"{time_text((s.before - when.zero_ns) / 1e9)} to {time_text((s.after - when.zero_ns) / 1e9)}: the recorder's "
                 "clock was set back, or two recordings were joined. The topics are judged as if it hadn't been"),
        **_span_of(s.before, s.before), details={"back_sec": s.back_ns / 1e9},
    ) for s in when.clock.steps]


def naming(text: str, found: dict[str, Any]) -> str:
    """``text: /a (9), /b (2)``, the first ten topics of ``found`` with their values."""
    named = [f"{t} ({v})" if v != "" else t for t, v in found.items()]
    return f"{text}: {', '.join(named[:10])}" + (f" and {len(named) - 10} more" if len(named) > 10 else "")


def _not_checked(
    states: dict[str, TopicHealthState], topics: dict[str, TopicHealth], config: HealthConfig,
) -> list[HealthIssue]:
    """What a score of 100 leaves out: the topics with too few messages to
    judge, and header stamps that aren't the time of recording. One line each,
    whatever the number of topics."""
    def note(check: str, found: dict[str, Any], text: str) -> list[HealthIssue]:
        return [HealthIssue(check, Severity.INFO, naming(text, found), details={"topics": found})] if found else []

    judged = {t: s for t, s in states.items() if not topics[t].empty and not _is_latched(t)}
    few = {t: s.dated for t, s in judged.items()
           if s.dated < config.min_messages_for_rate_check and not s.wrong_times and not s.known}
    unset = {t: "" for t, s in judged.items() if s.stamps_unset and not s.stamps_set}
    # A message sent once before the recording began has an old stamp, and rightly so.
    apart = {}
    for t, s in judged.items():
        sides = [f"{length_text(total / n / 1e9)} {side}" + (f" on {_percent(n, s.stamps_new)} of its messages" if n < s.stamps_new else "")
                 for (n, total), side in ((s.behind, "behind"), (s.ahead, "ahead"))
                 if n and n >= 0.2 * s.stamps_new]  # fewer were held up in a queue
        if sides and t not in few:
            apart[t] = ", ".join(sides)
    return [
        *note("message_rate_stability", few,
              f"Under {config.min_messages_for_rate_check} messages, too few to check the rate, gaps and start"),
        *note("timestamp_ordering", unset, "header.stamp is never set (0)"),
        *note("timestamp_ordering", apart, "header.stamp is a second or more off the log time: another computer's clock, or a node that "
              "gives its output the time of its input"),
    ]


# ---------------------------------------------------------------------------
# HealthChecker
# ---------------------------------------------------------------------------

class HealthChecker:
    """Run all quality checks, on running states or on collected timestamps.

    To score a bag, with your own thresholds or the defaults, use
    ``bf.health_report(config=HealthConfig(...))``.
    """

    def __init__(self, config: HealthConfig | None = None):
        self.config = config or HealthConfig()

    @property
    def WEIGHTS(self) -> dict[str, int]:
        return self.config.weights

    def run_all_checks(
        self,
        topic_timestamps: dict[str, list[int]],
        topic_message_sizes: dict[str, list[int]] | None = None,
        bag_start_ns: int = 0,
        bag_end_ns: int = 0,
        expected_frequencies: dict[str, float] | None = None,
    ) -> BagHealthReport:
        """Score timestamps (and sizes) you collected yourself.

        For a bag, ``bf.health_report()`` does it in one pass without
        holding them. The checks are the same code on both paths; only
        ``header.stamp`` isn't checked here.

        Args:
            topic_timestamps: Each topic's log times in ns, in the order
                they were written. One that steps back is out of order.
            topic_message_sizes: Each topic's payload sizes, in the same order.
            bag_start_ns, bag_end_ns: The recording's first and last log time.
            expected_frequencies: The rate a topic should have, in Hz. Left
                out, a topic is judged against its own typical rate.
        """
        if not isinstance(topic_timestamps, dict):
            raise TypeError(
                "run_all_checks takes {topic: [timestamps]}. To score a bag with this config, "
                "call bf.health_report(config=checker.config)."
            )
        sizes = topic_message_sizes or {}
        topic_times, clock = undo_in(
            {topic: np.array([int(t) for t in times], dtype=np.int64) for topic, times in topic_timestamps.items()},
            ms_to_ns(self.config.out_of_order_error_min_ms, bound="min"))
        states = {topic: self._state(times, sizes.get(topic)) for topic, times in topic_times.items()}
        return self.run_streaming(states, bag_start_ns, bag_end_ns, expected_frequencies, clock=clock)

    def _state(self, times: Sequence[int], sizes: Sequence[int] | None = None) -> TopicHealthState:
        """A state holding a whole topic, still to be judged."""
        state = TopicHealthState()
        state.times.extend(int(t) for t in times)
        if sizes is not None and len(sizes) == len(times):
            state.sizes.extend(int(n) for n in sizes)
        return state

    def run_streaming(
        self,
        states: dict[str, TopicHealthState],
        bag_start_ns: int,
        bag_end_ns: int,
        expected_frequencies: dict[str, float] | None = None,
        part: str = "bag",
        clock: Clock | None = None,
        zero_ns: int | None = None,
    ) -> BagHealthReport:
        """Turn states filled with ``update_state`` into the report.

        The bag's score is the average of its topics', leaving out those
        that recorded nothing, less up to 20 for silences that all of them
        share and a clock that was set back. A bag without a single message scores 0.
        ``part`` is what the messages call it: a bag, or a time slice, whose
        seconds count from the bag's start, ``zero_ns``, as everywhere else.
        ``clock``: if the states' times are without the steps back that it found.
        """
        zero_ns = bag_start_ns if zero_ns is None else zero_ns
        when = _When(zero_ns, clock)
        all_results: list[HealthResult] = []
        all_issues: list[HealthIssue] = []
        topic_healths: dict[str, TopicHealth] = {}

        for topic, state in states.items():
            _finish(state, self.config, expected_frequencies.get(topic) if expected_frequencies else None)
        stalled = _stalled_together(states, self.config)
        for topic, state in states.items():
            _judge_by_count(state, topic, self.config, stalled.get(topic, np.inf))
            _silent_at_the_edges(state, self.config)
        # An ignored topic isn't judged, but its messages show that the recorder ran.
        real_span = _real_span(states.values())
        shared = _shared_silences(states, self.config, real_span)
        ignored = sorted(t for t in states if t in self.config.ignore_topics)
        states = {t: s for t, s in states.items() if t not in ignored}
        lost = set().union(*(_leave_out(state, topic, shared, self.config) for topic, state in states.items()))
        first_ns, last_ns = bag_start_ns, bag_end_ns
        if when.clock.steps and any(s.begun for s in states.values()):
            first_ns, last_ns = (pick(pick(s.first_ts, s.last_ts) for s in states.values() if s.begun) for pick in (min, max))
        for topic, state in states.items():
            th = finalize_state(
                state, topic,
                bag_start_ns=first_ns,
                bag_end_ns=last_ns,
                config=self.config,
                part=part,
                real_span=real_span,
                shared=shared,
                when=when,
            )
            topic_healths[topic] = th
            all_results.extend(th.results)
            all_issues.extend(th.issues)
        all_issues.extend(_silence_issues(shared, lost, when, self.config))
        when.put_back(all_issues)
        all_issues.extend(_step_issues(when))
        all_issues.extend(_not_checked(states, topic_healths, self.config))

        scores = [th.score for th in topic_healths.values() if not th.empty]
        if scores:
            # What no topic is blamed for: a point per percent, not more than _PAUSE_COST for a
            # clock that was set, which can be any length.
            paused = sum(b - a for a, b in lost) / max(1, last_ns - first_ns)
            cost = min(_PAUSE_COST, math.ceil(100 * paused) + _STEP_COST * len(when.clock.steps))
            bag_score = max(0, sum(scores) // len(scores) - max(cost, 1 if shared else 0))
        else:
            bag_score = 0
            all_issues.append(HealthIssue(
                "topic_completeness", Severity.ERROR,
                f"The {part} has no messages" + (" on the topics that aren't ignored" if ignored else "")))

        return BagHealthReport(
            score=bag_score,
            topic_scores=topic_healths,
            results=all_results,
            issues=_worst_first(all_issues),
            recommendations=_recommendations(states, topic_healths, zero_ns, real_span) + [
                "Every topic was silent at the same time. Look at the recorder first: its log, its disk, and whether the "
                "computer's clock was set then (NTP) or the simulation paused. If one device sends all of these "
                "topics, its connection may have dropped."] * bool(shared) + [
                "The recorder's clock was set back while it recorded, so two moments of the recording have the same log time: "
                "a time range, a plot or a synchronized table mixes them. Set the clock (NTP, chrony) before recording, "
                "and use the part before or after the step."] * bool(when.clock.steps),
            bag_start_ns=zero_ns,
            ignored_topics=ignored,
        )

    # -----------------------------------------------------------------
    # One check at a time
    # -----------------------------------------------------------------

    def _one(self, check: str, topic: str, times, expected_hz=None, sizes=None, start=0, end=0) -> HealthResult:
        th = finalize_state(self._state(times, sizes), topic, start, end, self.config, expected_hz)
        return next((r for r in th.results if r.check_name == check), HealthResult(check, True, 100))

    def check_message_rate_stability(
        self, topic: str, timestamps_ns: np.ndarray, expected_hz: float | None,
    ) -> HealthResult:
        """Stretches where the topic published more slowly than it should."""
        return self._one("message_rate_stability", topic, timestamps_ns, expected_hz)

    def check_time_gaps(
        self, topic: str, timestamps_ns: np.ndarray, expected_hz: float | None,
    ) -> HealthResult:
        """Missing messages and gaps."""
        return self._one("time_gaps", topic, timestamps_ns, expected_hz)

    def check_timestamp_ordering(self, topic: str, timestamps_ns: np.ndarray) -> HealthResult:
        """Log times that step back."""
        return self._one("timestamp_ordering", topic, timestamps_ns)

    def check_topic_completeness(
        self, topic: str, timestamps_ns: np.ndarray, bag_start_ns: int, bag_end_ns: int,
    ) -> HealthResult:
        """Topics that start late or end early."""
        return self._one("topic_completeness", topic, timestamps_ns, start=bag_start_ns, end=bag_end_ns)

    def check_message_size_anomalies(self, topic: str, sizes: np.ndarray) -> HealthResult:
        """Sudden changes in message size."""
        times = range(0, len(sizes) * 1_000_000_000, 1_000_000_000)
        return self._one("message_size_anomalies", topic, times, sizes=sizes)


MISSING_FILE_ADVICE = ("Copy the missing part of the recording into its folder: the score, rates and "
                       "durations are those of this file alone.")


def missing_file_issue(path: Path) -> HealthIssue | None:
    """What a split recording at ``path`` lacks. An ERROR: the score is that of
    the file that was read, and nobody can tell what the missing one held. A
    WARNING when only the files' numbers show it, which can be numbered by hand."""
    from resurrector.ingest.scanner import missing_note, numbering_note

    if note := missing_note(path):
        return HealthIssue("missing_file", Severity.ERROR, note)
    note = numbering_note(path)
    return HealthIssue("missing_file", Severity.WARNING, note) if note else None


def _recommendations(
    states: dict[str, TopicHealthState], topics: dict[str, TopicHealth],
    bag_start_ns: int, real_span: tuple[int, int] | None,
) -> list[str]:
    """What to do about each kind of problem found."""
    def found(check: str, *severities: Severity) -> list[str]:
        return [t for t, th in topics.items()
                if any(i.check_name == check and i.severity in severities for i in th.issues)]

    def named(names: list[str]) -> str:
        shown = ", ".join(names[:3])
        rest = f" and {len(names) - 3} more" if len(names) > 3 else ""
        return f"Topic{'s' if len(names) > 1 else ''} {shown}{rest}"

    bad = (Severity.WARNING, Severity.ERROR, Severity.CRITICAL)
    recs = []
    if wrong := [t for t in topics if states[t].wrong_times]:
        # To the millisecond, outwards: the range must hold every other message.
        start, end = ((ns - bag_start_ns) // 10**6 / 1000 for ns in real_span)
        times = [s.eras for s in states.values()]
        after = any(e and e[-1][1] > real_span[1] for e in times)
        before = (any(_unset(s, real_span[0]) for s in states.values())
                  or any(e and e[0][0] < real_span[0] for e in times))
        options = [f"--start {start:.3f}"] * before + [f"--end {end + 0.001:.3f}"] * after
        recs.append(f"{named(wrong)}: log times that can't be right. The recorder's clock was wrong or not set yet "
                    "(with use_sim_time, before the first /clock). Leave those messages out: export with "
                    f"{' '.join(options)}, or read a time_slice in Python.")
    if stopped := [t for t in topics if states[t].stopped]:
        recs.append(f"{named(stopped)}: one log time for every message. The clock stood still during the recording "
                    "(use_sim_time without a running /clock), or the program that wrote the bag didn't set it.")
    lossy = found("time_gaps", *bad)
    if gapped := [t for t in lossy if states[t].gaps.count]:
        recs.append(f"{named(gapped)} {'has' if len(gapped) == 1 else 'have'} time gaps. "
                    "Check the sensor's connection and its driver's log at those times. "
                    "If a topic only publishes on events, leave it out: --ignore-topic of health and qc, "
                    "or HealthConfig(ignore_topics=[...]) in Python.")
    if dropped := [t for t in lossy if not states[t].gaps.count]:
        recs.append(f"{named(dropped)} lost messages one at a time. The recorder or the network can't keep up: "
                    "record with a larger --max-cache-size, to a faster disk, or with fewer topics.")
    uneven = found("message_rate_stability", *bad)
    if slow := [t for t in uneven if states[t].slow_ns]:
        recs.append(f"{named(slow)}: the rate dropped for a while. "
                    "Check what else was using the CPU or the network then"
                    + (", and that every node that publishes on the topic was running (ros2 topic info --verbose)."
                       if any(states[t].counted for t in slow) else "."))
    if fast := [t for t in uneven if states[t].fast_ns and not states[t].slow_ns]:
        recs.append(f"{named(fast)}: the rate rose for a while. Check whether a second node published on the topic "
                    "then, or which rate the publisher is set to: the slower one may be the fault.")
    if steps := [t for t in uneven if states[t].steps_ns is not None]:
        recs.append(f"{named(steps)}: compare with the rate the publisher is set to. If it is the one named, messages "
                    "are lost: a contract that expects that rate tells every time (resurrector contract check "
                    "--fail-on-violation). If the topic comes on events, leave it out "
                    "with --ignore-topic, or HealthConfig(ignore_topics=[...]) in Python.")
    if turns := [t for t in uneven if _two_ways(states[t]) and states[t].steps_ns is None]:
        recs.append(f"{named(turns)}: count the nodes that publish on the topic (ros2 topic info --verbose), and look up how "
                    "the node sends. If it is one with a steady rate, messages are missing. A contract with that rate "
                    "and a narrow range tells every time (resurrector contract init --rate-tolerance 0.05, then check).")
    unordered = found("timestamp_ordering", *bad)
    if back := [t for t in unordered if any(
            i.severity is Severity.ERROR and "jump_ms" in i.details for i in topics[t].issues)]:
        recs.append(f"{named(back)}: out-of-order timestamps. The recorder's clock was set back, or messages "
                    "from several machines or queues were mixed.")
    mixed = [t for t in unordered if t not in back and states[t].log_back.count]
    if often := [t for t in mixed if states[t].log_back.count > _MANY_PUBLISHERS * states[t].count]:
        recs.append(f"{named(often)}: log times step back all the time. Check that one node publishes on the topic, "
                    "and the program that wrote or merged the bag. Reading a bag sorts them.")
    if mixed := [t for t in mixed if t not in often]:
        recs.append(f"{named(mixed)}: some messages were stored slightly out of order, as a recorder with "
                    "several threads does. Nothing to do: reading a bag sorts them.")
    # Where the log times step back too, the messages were only stored in the wrong order.
    if stuck := [t for t in unordered if states[t].stuck.count]:
        recs.append(f"{named(stuck)}: header.stamp stood still while messages came. Check whether the driver sent "
                    "its last reading again and again, or stopped setting the stamp.")
    if stamps := [t for t in unordered if not states[t].log_back.count and states[t].stamp_back.count]:
        recs.append(f"{named(stamps)}: header.stamp goes backwards. Check that the publisher's clock is "
                    "synced (NTP or PTP) and that one node publishes at a time.")
    late = [t for t, th in topics.items() if any("delay_sec" in i.details for i in th.issues)]
    if late:
        recs.append(f"{named(late)} started late. Start all nodes before recording begins.")
    early = [t for t, th in topics.items()
             if any("early_sec" in i.details and i.severity in bad for i in th.issues)]
    if early:
        recs.append(f"{named(early)} stopped before the recording ended. "
                    "Check whether the sensor or its node died then.")
    if sizes := found("message_size_anomalies", *bad):
        short = any(i.details.get("smaller_count") for t in sizes for i in topics[t].issues)
        recs.append(f"{named(sizes)}: the message size changed suddenly. Check what changed then: how much there was to "
                    f"send{',' if short else ' or'} a setting (resolution, encoding){', or messages cut short' if short else ''}.")
    return recs
