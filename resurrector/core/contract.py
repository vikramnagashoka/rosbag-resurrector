"""Bag Contracts (v0.7.1 — demand-validated from outreach).

Turn "does this run look sane?" into a **versioned spec teams enforce in CI.**

A contract declares what a good bag looks like: expected topics, their
message types, acceptable rate ranges, and required TF frames. ``init``
infers a contract from known-good bags; ``check`` validates a candidate bag
against it and exits non-zero on violation.

Relationship to ``benchmark`` (v0.7): benchmark is numeric-metrics-vs-baseline;
a contract is the *declarative, human-editable, git-versionable* framing of
the same CI-gating job — readable enough that a team owns it as a spec file.

Format: YAML (nicer to hand-edit) or JSON, by file extension.
"""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from resurrector.core.bag_text import length_text, rate_text, rates_apart, short_repr
from resurrector.core.exceptions import ContractError, bag_problem
from resurrector.core.paths import user_path
from resurrector.core.scene import TF_TOPICS, frame_names, tf_left_out
from resurrector.core.small_file import write_whole
from resurrector.core.units import at_most, number
from resurrector.ingest.health_check import HealthConfig, Severity, _is_latched, sent_every
from resurrector.ingest.parser import MCAPParser, TopicInfo, parse_bag
from resurrector.ingest.scanner import missing_note, say_missing

logger = logging.getLogger("resurrector.core.contract")

# Default rate tolerance when inferring: widen the observed [min,max] by ±20%
# so normal run-to-run jitter doesn't trip the contract.
_DEFAULT_RATE_TOLERANCE = 0.2

# rosbag2 writes the durability as the RMW number or, since Jazzy, by name.
_TRANSIENT_LOCAL = re.compile(r"durability:\s*(1|transient_local)\b")

# The keys a contract may use, per level. Anything else is refused (see
# ContractError); a key starting with "_" is a note and is skipped.
CONTRACT_KEYS = ("version", "topics", "tf_frames")
TOPIC_KEYS = ("type", "rate_hz")
RATE_KEYS = ("min", "max")


def _rounded(hz: float, whole) -> float:
    """``hz`` to 2 decimals, or 3 digits that count: a frame a minute isn't 0.02 Hz."""
    scale = 10 ** max(2, 2 - math.floor(math.log10(hz))) if hz > 0 else 1
    return whole(hz * scale) / scale


def _kind(v: Any) -> str:
    return {dict: "a mapping", list: "a list", str: "a string", bool: "true/false",
            type(None): "null"}.get(type(v), type(v).__name__)


def _keys(d: Any, allowed: tuple[str, ...], where: str | None) -> dict:
    """``d`` as a dict whose keys are all in ``allowed`` (notes, ``_``-keys, dropped)."""
    if d is None:
        return {}
    if not isinstance(d, dict):
        raise ContractError(f"expected a mapping, got {_kind(d)}", where)
    for k in d:
        if not isinstance(k, str) or not (k in allowed or k.startswith("_")):
            raise ContractError(
                f"unknown key {k!r}; allowed: {', '.join(allowed)} (start a key with _ for a note)", where)
    return {k: v for k, v in d.items() if not k.startswith("_")}


def _rate(v: Any, where: str) -> float | None:
    if v is None:
        return None
    try:
        hz = number(where, v, least=None, finite=True)
    except ValueError:
        raise ContractError(f"{v!r} is not a number of Hz (write 25.0, not \"25 Hz\"; null for no limit)",
                            where) from None
    if hz < 0:
        raise ContractError(f"{v} is under 0, which no rate is (null for no limit)", where)
    return hz


@dataclass
class TopicContract:
    message_type: str | None = None
    min_rate_hz: float | None = None
    max_rate_hz: float | None = None

    def rate_limits(self, name: str = "?") -> tuple[float | None, float | None]:
        """``(min, max)``, None for no limit. An infinite one is no limit either.

        Raises :class:`ContractError` when one isn't a number, or no rate is within both.
        """
        where = f"topic {name}, rate_hz"
        lo = _rate(None if self.min_rate_hz == -math.inf else self.min_rate_hz, f"{where}.min")
        hi = _rate(None if self.max_rate_hz == math.inf else self.max_rate_hz, f"{where}.max")
        if lo is not None and hi is not None and lo > hi:
            raise ContractError(f"min {lo} is above max {hi}, so every bag would fail", where)
        return lo, hi

    def to_dict(self, name: str = "?") -> dict[str, Any]:
        d: dict[str, Any] = {}
        if self.message_type is not None:
            d["type"] = self.message_type
        lo, hi = self.rate_limits(name)
        if lo is not None or hi is not None:
            # Rounded outwards: a min rounded up would fail the bag it came from.
            d["rate_hz"] = {
                "min": _rounded(lo, math.floor) if lo is not None else None,
                "max": _rounded(hi, math.ceil) if hi is not None else None,
            }
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any], name: str = "?") -> "TopicContract":
        """Raises :class:`ContractError` on an unknown key or a value of the wrong type."""
        where = f"topic {name}"
        d = _keys(d, TOPIC_KEYS, where)
        rate = _keys(d.get("rate_hz"), RATE_KEYS, f"{where}, rate_hz")
        lo, hi = cls(min_rate_hz=rate.get("min"), max_rate_hz=rate.get("max")).rate_limits(name)
        mtype = d.get("type")
        if mtype is not None and not isinstance(mtype, str):
            raise ContractError(f"type must be a message type string, got {_kind(mtype)}", f"{where}, type")
        return cls(message_type=mtype, min_rate_hz=lo, max_rate_hz=hi)


@dataclass
class Contract:
    version: int = 1
    topics: dict[str, TopicContract] = field(default_factory=dict)
    tf_frames: list[str] = field(default_factory=list)
    # What infer_contract has to say about the ranges; not part of the file.
    notes: list[str] = field(default_factory=list, compare=False)
    # The files missing from the recordings it was made from: a note in the file.
    missing_parts: list[str] = field(default_factory=list, compare=False)

    __repr__ = short_repr

    def to_dict(self) -> dict[str, Any]:
        """The contract as plain values, as :func:`save_contract` writes them."""
        return {
            "version": self.version,
            **({"_missing_parts": self.missing_parts} if self.missing_parts else {}),
            "topics": {name: tc.to_dict(name) for name, tc in self.topics.items()},
            "tf_frames": sorted(self.tf_frames),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Contract":
        """Raises :class:`ContractError` on an unknown key or a value of the wrong type."""
        missing = d.get("_missing_parts") if isinstance(d, dict) else None
        d = _keys(d, CONTRACT_KEYS, None)
        version = d.get("version", 1)
        if isinstance(version, bool) or version not in (1, "1"):
            raise ContractError(f"version {version!r} isn't one this resurrector reads (1)", "version")
        frames = d.get("tf_frames") or []
        if not isinstance(frames, list) or not all(isinstance(f, str) for f in frames):
            raise ContractError("tf_frames must be a list of frame names", "tf_frames")
        topics = d.get("topics") or {}
        if not isinstance(topics, dict):
            raise ContractError(f"expected a mapping of topic names, got {_kind(topics)}", "topics")
        if odd := [name for name in topics if not isinstance(name, str)]:
            raise ContractError(f"a topic's name is text, got {odd[0]!r} (put it in quotes)", "topics")
        return cls(
            topics={
                name: TopicContract.from_dict(tc, name)
                for name, tc in topics.items() if not name.startswith("_")
            },
            tf_frames=list(frames),
            missing_parts=[str(m) for m in missing] if isinstance(missing, list) else [],
        )


@dataclass
class ContractViolation:
    # missing_topic | no_messages | wrong_type | rate_low | rate_high | missing_tf_frame | bag_unreadable
    code: str
    topic: str | None
    message: str
    severity: str = "error"

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code, "topic": self.topic,
            "message": self.message, "severity": self.severity,
        }


@dataclass
class ContractResult:
    """``notes`` tells what to know of the contract itself: that a file was
    missing from a recording it was made from. That is no violation."""
    bag_path: str
    violations: list[ContractViolation] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    __repr__ = short_repr

    @property
    def passed(self) -> bool:
        return not self.violations

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_path": self.bag_path,
            "passed": self.passed,
            "n_violations": len(self.violations),
            "violations": [v.to_dict() for v in self.violations],
            **({"notes": self.notes} if self.notes else {}),
        }

    def to_json(self, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


# ---------------------------------------------------------------------------
# TF frame discovery
# ---------------------------------------------------------------------------


def _discover_tf_frames(parser: MCAPParser, wanted: Iterable[str] = ()) -> set[str]:
    """The TF frame names (parent + child) on /tf_static and /tf.

    Reads every message, as a node that starts late brings its frames late;
    with ``wanted``, until it has seen all of those.
    """
    frames: set[str] = set()
    missing = set(wanted)
    for topic in TF_TOPICS:
        for msg in parser.read_messages(topics=[topic]):
            for transform in msg.data.get("transforms", ()):
                frames.update(frame_names(transform))
            if wanted and not missing - frames:
                return frames
    frames.discard("")
    return frames


# ---------------------------------------------------------------------------
# Infer
# ---------------------------------------------------------------------------


def typical_rate_hz(topic: TopicInfo) -> float | None:
    """The rate another recording of ``topic`` should have too, or None.

    None for a latched topic (by its name, its QoS, or ROS 1's own flag) and
    for one with under 10 messages: they publish when something starts or
    changes, so their rate falls as the recording gets longer. (The health
    check has one bag only: it goes by the name and by how steady the
    messages came, and still reports a 1 Hz costmap that stops.)
    """
    qos = topic.channel_metadata
    if (topic.message_count < HealthConfig.min_messages_for_rate_check
            or _is_latched(topic.name) or qos.get("latching") == "1"
            or _TRANSIENT_LOCAL.search(qos.get("offered_qos_profiles", ""))):
        return None
    return topic.frequency_hz or None


def _until_the_end(topic: TopicInfo, bag_end_ns: int) -> float | None:
    """The average rate from the first message up to the end of the bag, None where there is none:
    lower than ``frequency_hz`` for a topic that stopped before that. Nodes may start late."""
    if not topic.frequency_hz or topic.first_time_ns is None or bag_end_ns <= topic.last_time_ns:
        return topic.frequency_hz or None
    return min(topic.frequency_hz, 1e9 * topic.message_count / (bag_end_ns - topic.first_time_ns))


def _by_health(path: Path) -> tuple[dict[str, float], dict[str, tuple[float, str]], dict[str | None, str]]:
    """By the bag's health: each topic's rate without its silences, which a recording without one has;
    what share of its messages each that lost some is missing, and what else that may be; and the worst
    that was found of each topic, and of the whole recording (None). That reads all of the bag, so a
    damaged one is an error here."""
    from resurrector.core.bag_frame import BagFrame

    sending, lost, worst = {}, {}, {}
    report = BagFrame(path).health_report()
    for issue in report.issues_by_check():  # the most severe first
        if issue.severity is not Severity.INFO and issue.check_name != "message_size_anomalies":  # a contract has no sizes
            worst.setdefault(issue.topic, issue.message)
    for t, th in report.topic_scores.items():
        found = {name: value for r in th.results for name, value in r.details.items()}
        sending[t] = found.get("sending_hz", 0.0)
        if found.get("may_lack"):
            share, instead = found["may_lack"]
            lost[t] = share, f", or {instead}"
        elif found.get("missing"):
            lost[t] = found["missing"] / (found["missing"] + found["messages"]), ""
    return sending, lost, worst


def most_have_a_typical_rate(recordings: list[TopicInfo]) -> bool:
    """Whether to compare the rates of one topic across bags. More than half
    of ``recordings`` decide, so one bag where a camera sent four frames is
    compared, and ``/tf_static`` isn't."""
    return 2 * sum(typical_rate_hz(t) is not None for t in recordings) > len(recordings)


def infer_contract(
    bags: list[str | Path],
    rate_tolerance: float = _DEFAULT_RATE_TOLERANCE,
) -> Contract:
    """Infer a contract from known-good bags.

    A topic is **required** if it recorded messages in *every* provided bag
    (the strict, useful default: a topic missing from one good run isn't a
    guarantee, and a channel declared with no messages isn't either). Its
    rate range is the observed [min, max] across bags, widened by
    ``rate_tolerance`` so normal jitter passes. A topic that was silent for a
    while in a good bag, or stopped, has a low rate there; its range goes up to
    the rate it sent at, and ``notes`` says so. A topic that has no typical
    rate in one of the bags (:func:`typical_rate_hz`) gets no range. Required
    TF frames are those present in every bag.

    Raises ``ValueError`` if no bags are given, or for a ``rate_tolerance``
    that isn't from 0 up to 1 (it would allow no rate, or any), and
    :class:`UnreadableBagError` for a bag with a damaged part: what it lost
    would be missing from the contract.
    """
    given = rate_tolerance
    try:
        rate_tolerance = number("rate_tolerance", given)
    except ValueError:
        rate_tolerance = 1.0
    if not rate_tolerance < 1:
        raise ValueError(f"rate_tolerance must be from 0 up to 1 (0.2 is ±20%), got {given!r}")
    paths = [user_path(b) for b in bags]
    if not paths:
        raise ValueError("infer_contract needs at least one good bag")

    # Per-bag topic→(type, rate); per-bag frame sets.
    per_bag_topics: list[dict[str, tuple[str, float | None, float, float]]] = []  # and up to the bag's end
    per_bag_frames: list[set[str]] = []
    left_out: dict[str, None] = {}
    lossy: dict[str, str] = {}
    lost: dict[str, tuple[float, str, str]] = {}  # (share, bag, what else it may be)
    missing_parts: dict[str, None] = {}
    worst: list[dict[str | None, str]] = []
    for p in paths:
        if note := say_missing(p, log=False):
            missing_parts[note] = None
        parser = parse_bag(p)
        sending_hz, lost_here, worst_here = _by_health(p)
        worst.append(worst_here)
        for t, (share, instead) in lost_here.items():
            lost[t] = max(lost.get(t, (0.0, "", "")), (share, p.name, instead))
        per_bag_topics.append({
            ti.name: (ti.types, hz := typical_rate_hz(ti), sending_hz.get(ti.name, 0.0) if hz else 0.0,
                      _until_the_end(ti, parser.get_metadata().end_time_ns) if hz else 0.0)
            for ti in parser.get_metadata().topics if ti.message_count > 0
        })
        lossy.update({ti.name: p.name for ti in parser.get_metadata().topics
                      if typical_rate_hz(ti) and sent_every(parser.interval_runs(ti.name))})
        per_bag_frames.append(_discover_tf_frames(parser))
        left_out.update(dict.fromkeys(tf_left_out(parser.get_metadata().topics)))

    # Required topics = intersection across all bags.
    common = set(per_bag_topics[0])
    for d in per_bag_topics[1:]:
        common &= set(d)

    topics: dict[str, TopicContract] = {}
    notes = [f"{note} The contract is that of the files that are there." for note in missing_parts]
    if left_out:
        notes.append(f"The frames on {', '.join(left_out)} aren't in the contract: only /tf and /tf_static are read for them.")
    noted: set[str] = set()
    for name in sorted(common):
        told = len(notes)
        types = {d[name][0] for d in per_bag_topics}
        rates = [d[name][1] for d in per_bag_topics]
        tc = TopicContract(
            message_type=next(iter(types)) if len(types) == 1 else None,
        )
        if all(rates):
            lo, hi = min(d[name][3] for d in per_bag_topics), max(rates)
            silent = False
            sending, slow, bag = max((d[name][2], d[name][1], p.name) for d, p in zip(per_bag_topics, paths))
            if sending > hi * (1 + rate_tolerance):
                hi, silent = sending, True
                notes.append(f"{name} has silences in {bag}: {rate_text(slow)} Hz over the bag, {rate_text(sending)} Hz "
                             f"without them. Its range takes in both; raise its rate_hz min for such a bag to fail.")
            tc.min_rate_hz = max(0.0, lo * (1 - rate_tolerance))
            tc.max_rate_hz = hi * (1 + rate_tolerance)
        if name in lossy:
            notes.append(f"{name} lost many of its messages in {lossy[name]}, or only publishes now and then (see the "
                         f"bag's health). Its range is that of what was recorded: if messages were lost, leave the bag "
                         f"out, or raise the range to the rate the topic is sent at.")
        # With that much lost, a bag with every message may be above the range.
        elif all(rates) and not silent and name in lost and (share := lost[name][0]) >= min(
                0.1, rate_tolerance / (1 + rate_tolerance)):
            _, bag, instead = lost[name]
            notes.append(f"{name} lost about {share:.0%} of its messages in {bag}{instead} (see the bag's health). Its range "
                         f"is that of what was recorded: {'if they were lost, ' if instead else ''}leave the bag out, or "
                         f"raise the range to the rate the topic is sent at.")
        topics[name] = tc
        if len(notes) > told or not all(rates):
            noted.add(name)
    for p, found in zip(paths, worst):
        rest = [found[None]] if None in found else []
        if rest := rest + [f"{name}: {found[name]}" for name in sorted(common - noted) if name in found]:
            notes.append(f"The health report of {p.name} has warnings or errors, and the ranges are those of what was recorded. "
                         + "; ".join(rest[:3]) + (f"; and {len(rest) - 3} more" if len(rest) > 3 else ""))

    return Contract(version=1, topics=topics, tf_frames=sorted(set.intersection(*per_bag_frames)), notes=notes,
                    missing_parts=list(missing_parts))


# ---------------------------------------------------------------------------
# Check
# ---------------------------------------------------------------------------


def _made_without(contract: Contract) -> list[str]:
    return [f"The contract may lack what a missing file held. When it was made: {note}" for note in contract.missing_parts]


def check_contract(bag_path: str | Path, contract: Contract) -> ContractResult:
    """Validate a bag against a contract. Collects all violations (doesn't
    stop at the first), so a CI run reports everything wrong at once.

    A split recording with a file missing is one (``bag_incomplete``): nobody
    can tell what that file held."""
    bag_path = user_path(bag_path)
    result = ContractResult(bag_path=str(bag_path), notes=_made_without(contract))

    def unreadable(e: Exception) -> ContractResult:
        result.violations.append(ContractViolation(
            code="bag_unreadable", topic=None,
            message=f"Could not read the bag: {bag_problem(e)}",
        ))
        return result

    if note := missing_note(bag_path):
        result.violations.append(ContractViolation(code="bag_incomplete", topic=None, message=note))
    try:
        parser = parse_bag(bag_path)
        parser.read_through()
        meta = parser.get_metadata()
    except Exception as e:
        return unreadable(e)

    by_name = {ti.name: ti for ti in meta.topics}

    for name, tc in contract.topics.items():
        ti = by_name.get(name)
        lo, hi = tc.rate_limits(name)
        if ti is None:
            result.violations.append(ContractViolation(
                code="missing_topic", topic=name,
                message=f"Required topic {name!r} is absent",
            ))
            continue
        if tc.message_type and ti.types != tc.message_type:
            result.violations.append(ContractViolation(
                code="wrong_type", topic=name,
                message=(
                    f"{name}: type {ti.types!r} != "
                    f"contract {tc.message_type!r}"
                ),
            ))
        if not ti.message_count:
            result.violations.append(ContractViolation(
                code="no_messages", topic=name,
                message=f"Required topic {name!r} is declared but recorded no messages",
            ))
            continue
        hz = ti.frequency_hz
        if (hz is None or hz <= 0) and lo is not None:
            # Under 2 messages (or all at one time) there is no rate; a
            # camera that died after one frame must not pass a minimum.
            result.violations.append(ContractViolation(
                code="rate_low", topic=name,
                message=(
                    f"{name}: {ti.message_count} message(s), no measurable rate; "
                    f"contract min {rate_text(lo)} Hz"
                ),
            ))
        if hz is not None and hz > 0:
            if lo is not None and not at_most(lo, hz):
                rate, limit = rates_apart(hz, lo)
                result.violations.append(ContractViolation(
                    code="rate_low", topic=name,
                    message=f"{name}: {rate} Hz below contract min {limit} Hz",
                ))
            elif lo is not None and not at_most(lo, whole := _until_the_end(ti, meta.end_time_ns)):
                rate, limit = rates_apart(whole, lo)
                result.violations.append(ContractViolation(
                    code="rate_low", topic=name,
                    message=(f"{name}: stopped {length_text((meta.end_time_ns - ti.last_time_ns) / 1e9)} before the bag's end, "
                             f"so {rate} Hz on average up to there, below contract min {limit} Hz"),
                ))
            if hi is not None and not at_most(hz, hi):
                rate, limit = rates_apart(hz, hi)
                result.violations.append(ContractViolation(
                    code="rate_high", topic=name,
                    message=f"{name}: {rate} Hz above contract max {limit} Hz",
                ))

    if contract.tf_frames:
        present = _discover_tf_frames(parser, contract.tf_frames)
        other = tf_left_out(parser.get_metadata().topics)
        where = f" on /tf or /tf_static, and {', '.join(other)} isn't read for frames" if other else ""
        for frame in contract.tf_frames:
            if frame not in present:
                result.violations.append(ContractViolation(
                    code="missing_tf_frame", topic=None,
                    message=f"Required TF frame {frame!r} not found{where}",
                ))

    return result


# ---------------------------------------------------------------------------
# Load / save (YAML or JSON, by extension)
# ---------------------------------------------------------------------------


def _is_yaml(path: Path) -> bool:
    return path.suffix.lower() in (".yaml", ".yml")


def _no_yaml(doing: str) -> RuntimeError:
    """The error for a .yaml contract without pyyaml, with this install's own command:
    a bare pip may reach another Python."""
    from resurrector.core.invocation import package_install_command

    command = package_install_command("pyyaml")
    install = f"install it with `{command}`, or " if command else ""
    return RuntimeError(f"{doing} a .yaml contract needs pyyaml: {install}use a .json contract, which needs nothing.")


def save_contract(contract: Contract, path: str | Path) -> Path:
    """Write a contract: YAML for ``.yaml`` and ``.yml``, JSON for any other
    name. A file that is there is replaced. Returns the path."""
    path = user_path(path)
    data = contract.to_dict()
    if _is_yaml(path):
        try:
            import yaml
        except ImportError as e:
            raise _no_yaml("Writing") from e
        text = yaml.safe_dump(data, sort_keys=False, width=math.inf)
    else:
        text = json.dumps(data, indent=2)
    return write_whole(path, text)


def load_contract(path: str | Path) -> Contract:
    """Read a contract file (.yaml/.yml, else JSON).

    Raises:
        ContractError: not UTF-8, invalid JSON/YAML, a repeated or unknown key, a
            value of the wrong type, or a contract that requires nothing.
    """
    path = user_path(path)
    try:
        text = path.read_text(encoding="utf-8-sig")  # -sig: PowerShell 5 writes a BOM
    except UnicodeDecodeError as e:
        raise ContractError(f"not UTF-8 text ({e.reason} at byte {e.start})", path=path) from None

    def duplicate(key: str, where: str | None = None) -> ContractError:
        return ContractError(f"duplicate key {key!r}. Specify each key only once.", where, path)

    if _is_yaml(path):
        try:
            import yaml
        except ImportError as e:
            raise _no_yaml("Reading") from e

        class ContractLoader(yaml.SafeLoader):
            def compose_mapping_node(self, anchor):
                # Check explicit keys before PyYAML expands << merges. A single
                # local override of an inherited default is valid.
                node = super().compose_mapping_node(anchor)
                seen = set()
                for key, _ in node.value:
                    if isinstance(key, yaml.ScalarNode):
                        # SafeLoader rewrites !!value keys to strings when it
                        # flattens the mapping, so they can replace plain keys.
                        tag = "tag:yaml.org,2002:str" if key.tag == "tag:yaml.org,2002:value" else key.tag
                        identity = (tag, key.value)
                        if identity in seen:
                            raise duplicate(key.value, f"line {key.start_mark.line + 1}")
                        seen.add(identity)
                return node

        try:
            data = yaml.load(text, Loader=ContractLoader)
        except yaml.YAMLError as e:
            raise ContractError(f"not valid YAML: {' '.join(str(e).split())}", path=path) from None
    else:
        def unique_mapping(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
            result = {}
            for key, value in pairs:
                if key in result:
                    raise duplicate(key)
                result[key] = value
            return result

        try:
            data = json.loads(text, object_pairs_hook=unique_mapping)
        except json.JSONDecodeError as e:
            raise ContractError(f"not valid JSON: {e.msg} at line {e.lineno} column {e.colno}",
                                path=path) from None
    try:
        contract = Contract.from_dict(data)
    except ContractError as e:
        raise ContractError(e.problem, e.where, path) from None
    if not contract.topics and not contract.tf_frames:
        raise ContractError("it requires no topics and no TF frames, so every bag would pass", path=path)
    for note in _made_without(contract):
        logger.warning("%s: %s", Path(path).name, note)
    return contract
