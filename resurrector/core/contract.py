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
import math
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from resurrector.core.bag_text import rate_text, rates_apart
from resurrector.core.exceptions import ContractError, UnreadableBagError, bag_problem
from resurrector.core.paths import user_path
from resurrector.core.small_file import write_whole
from resurrector.core.units import at_most
from resurrector.ingest.health_check import HealthConfig, _is_latched
from resurrector.ingest.parser import TopicInfo, parse_bag

# How many /tf messages to sample when discovering frames. Frames are
# near-static, so a sample is plenty and keeps discovery memory-bounded.
_TF_SAMPLE_LIMIT = 500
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
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        raise ContractError(f"{v!r} is not a number of Hz (write 25.0, not \"25 Hz\"; null for no limit)", where)
    return float(v)


@dataclass
class TopicContract:
    message_type: str | None = None
    min_rate_hz: float | None = None
    max_rate_hz: float | None = None

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {}
        if self.message_type is not None:
            d["type"] = self.message_type
        if self.min_rate_hz is not None or self.max_rate_hz is not None:
            # Rounded outwards: a min rounded up would fail the bag it came from.
            d["rate_hz"] = {
                "min": math.floor(self.min_rate_hz * 100) / 100 if self.min_rate_hz is not None else None,
                "max": math.ceil(self.max_rate_hz * 100) / 100 if self.max_rate_hz is not None else None,
            }
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any], name: str = "?") -> "TopicContract":
        """Raises :class:`ContractError` on an unknown key or a value of the wrong type."""
        where = f"topic {name}"
        d = _keys(d, TOPIC_KEYS, where)
        rate = _keys(d.get("rate_hz"), RATE_KEYS, f"{where}, rate_hz")
        lo = _rate(rate.get("min"), f"{where}, rate_hz.min")
        hi = _rate(rate.get("max"), f"{where}, rate_hz.max")
        if lo is not None and hi is not None and lo > hi:
            raise ContractError(f"min {lo} is above max {hi}, so every bag would fail", f"{where}, rate_hz")
        mtype = d.get("type")
        if mtype is not None and not isinstance(mtype, str):
            raise ContractError(f"type must be a message type string, got {_kind(mtype)}", f"{where}, type")
        return cls(message_type=mtype, min_rate_hz=lo, max_rate_hz=hi)


@dataclass
class Contract:
    version: int = 1
    topics: dict[str, TopicContract] = field(default_factory=dict)
    tf_frames: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "topics": {name: tc.to_dict() for name, tc in self.topics.items()},
            "tf_frames": sorted(self.tf_frames),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Contract":
        """Raises :class:`ContractError` on an unknown key or a value of the wrong type."""
        d = _keys(d, CONTRACT_KEYS, None)
        try:
            version = int(d.get("version", 1))
        except (TypeError, ValueError):
            raise ContractError(f"version must be 1, got {d.get('version')!r}", "version") from None
        if version != 1:
            raise ContractError(f"version {version} isn't one this resurrector reads (1)", "version")
        frames = d.get("tf_frames") or []
        if not isinstance(frames, list) or not all(isinstance(f, str) for f in frames):
            raise ContractError("tf_frames must be a list of frame names", "tf_frames")
        topics = d.get("topics") or {}
        if not isinstance(topics, dict):
            raise ContractError(f"expected a mapping of topic names, got {_kind(topics)}", "topics")
        return cls(
            version=version,
            topics={
                name: TopicContract.from_dict(tc, name)
                for name, tc in topics.items() if not str(name).startswith("_")
            },
            tf_frames=list(frames),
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
    bag_path: str
    violations: list[ContractViolation] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.violations

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_path": self.bag_path,
            "passed": self.passed,
            "n_violations": len(self.violations),
            "violations": [v.to_dict() for v in self.violations],
        }

    def to_json(self, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


# ---------------------------------------------------------------------------
# TF frame discovery
# ---------------------------------------------------------------------------


def _discover_tf_frames(bag_path: str | Path) -> set[str]:
    """Collect TF frame names (parent + child) from /tf and /tf_static.

    Bounded: reads all of /tf_static (tiny) and samples up to
    ``_TF_SAMPLE_LIMIT`` /tf messages. Best-effort: returns whatever it
    parses (TF parsing failures shouldn't sink a contract run). Only a
    damaged bag raises: the frames it lost aren't frames it never had.
    """
    from resurrector.core.scene import parse_tf_message

    frames: set[str] = set()
    try:
        parser = parse_bag(bag_path)
    except Exception:
        return frames

    topic_names = {ti.name for ti in parser.get_metadata().topics}
    for topic, is_static, limit in (
        ("/tf_static", True, None),
        ("/tf", False, _TF_SAMPLE_LIMIT),
    ):
        if topic not in topic_names:
            continue
        n = 0
        try:
            for msg in parser.read_messages(topics=[topic]):
                if msg.raw_data is None:
                    continue
                for tf in parse_tf_message(msg.raw_data, is_static=is_static):
                    frames.add(tf.parent_frame)
                    frames.add(tf.child_frame)
                n += 1
                if limit is not None and n >= limit:
                    break
        except UnreadableBagError:
            raise
        except Exception:
            continue
    frames.discard("")
    return frames


# ---------------------------------------------------------------------------
# Infer
# ---------------------------------------------------------------------------


def typical_rate_hz(topic: TopicInfo) -> float | None:
    """The rate another recording of ``topic`` should have too, or None.

    None for a latched topic (by its name, its QoS, or ROS 1's own flag) and
    for one with under 10 messages: they publish when something starts or
    changes, so their rate falls as the recording gets longer. The health
    check doesn't judge them on rate either.
    """
    qos = topic.channel_metadata
    if (topic.message_count < HealthConfig.min_messages_for_rate_check
            or _is_latched(topic.name) or qos.get("latching") == "1"
            or _TRANSIENT_LOCAL.search(qos.get("offered_qos_profiles", ""))):
        return None
    return topic.frequency_hz or None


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
    ``rate_tolerance`` so normal jitter passes. A topic that has no typical
    rate in one of the bags (:func:`typical_rate_hz`) gets no range. Required
    TF frames are those present in every bag.

    Raises ``ValueError`` if no bags are given, or for a ``rate_tolerance``
    that isn't from 0 up to 1 (it would allow no rate, or any).
    """
    if not 0 <= rate_tolerance < 1:
        raise ValueError(f"rate_tolerance must be from 0 up to 1 (0.2 is ±20%), got {rate_tolerance}")
    paths = [user_path(b) for b in bags]
    if not paths:
        raise ValueError("infer_contract needs at least one good bag")

    # Per-bag topic→(type, rate); per-bag frame sets.
    per_bag_topics: list[dict[str, tuple[str, float | None]]] = []
    per_bag_frames: list[set[str]] = []
    for p in paths:
        meta = parse_bag(p).get_metadata()
        per_bag_topics.append({
            ti.name: (ti.message_type, typical_rate_hz(ti)) for ti in meta.topics if ti.message_count > 0
        })
        per_bag_frames.append(_discover_tf_frames(p))

    # Required topics = intersection across all bags.
    common = set(per_bag_topics[0])
    for d in per_bag_topics[1:]:
        common &= set(d)

    topics: dict[str, TopicContract] = {}
    for name in sorted(common):
        types = {d[name][0] for d in per_bag_topics}
        rates = [d[name][1] for d in per_bag_topics]
        tc = TopicContract(
            message_type=next(iter(types)) if len(types) == 1 else None,
        )
        if all(rates):
            lo, hi = min(rates), max(rates)
            tc.min_rate_hz = max(0.0, lo * (1 - rate_tolerance))
            tc.max_rate_hz = hi * (1 + rate_tolerance)
        topics[name] = tc

    # Required frames = intersection (only meaningful if at least one bag had TF).
    frames_with_tf = [f for f in per_bag_frames if f]
    if frames_with_tf:
        common_frames = set(frames_with_tf[0])
        for f in frames_with_tf[1:]:
            common_frames &= f
    else:
        common_frames = set()

    return Contract(version=1, topics=topics, tf_frames=sorted(common_frames))


# ---------------------------------------------------------------------------
# Check
# ---------------------------------------------------------------------------


def check_contract(bag_path: str | Path, contract: Contract) -> ContractResult:
    """Validate a bag against a contract. Collects all violations (doesn't
    stop at the first), so a CI run reports everything wrong at once."""
    bag_path = user_path(bag_path)
    result = ContractResult(bag_path=str(bag_path))

    def unreadable(e: Exception) -> ContractResult:
        result.violations.append(ContractViolation(
            code="bag_unreadable", topic=None,
            message=f"Could not read the bag: {bag_problem(e)}",
        ))
        return result

    try:
        meta = parse_bag(bag_path).get_metadata()
    except Exception as e:
        return unreadable(e)

    by_name = {ti.name: ti for ti in meta.topics}

    for name, tc in contract.topics.items():
        ti = by_name.get(name)
        if ti is None:
            result.violations.append(ContractViolation(
                code="missing_topic", topic=name,
                message=f"Required topic {name!r} is absent",
            ))
            continue
        if tc.message_type and ti.message_type != tc.message_type:
            result.violations.append(ContractViolation(
                code="wrong_type", topic=name,
                message=(
                    f"{name}: type {ti.message_type!r} != "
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
        if (hz is None or hz <= 0) and tc.min_rate_hz is not None:
            # Under 2 messages (or all at one time) there is no rate; a
            # camera that died after one frame must not pass a minimum.
            result.violations.append(ContractViolation(
                code="rate_low", topic=name,
                message=(
                    f"{name}: {ti.message_count} message(s), no measurable rate; "
                    f"contract min {rate_text(tc.min_rate_hz)} Hz"
                ),
            ))
        if hz is not None and hz > 0:
            if tc.min_rate_hz is not None and not at_most(tc.min_rate_hz, hz):
                rate, limit = rates_apart(hz, tc.min_rate_hz)
                result.violations.append(ContractViolation(
                    code="rate_low", topic=name,
                    message=f"{name}: {rate} Hz below contract min {limit} Hz",
                ))
            if tc.max_rate_hz is not None and not at_most(hz, tc.max_rate_hz):
                rate, limit = rates_apart(hz, tc.max_rate_hz)
                result.violations.append(ContractViolation(
                    code="rate_high", topic=name,
                    message=f"{name}: {rate} Hz above contract max {limit} Hz",
                ))

    if contract.tf_frames:
        try:
            present = _discover_tf_frames(bag_path)
        except UnreadableBagError as e:
            return unreadable(e)
        for frame in contract.tf_frames:
            if frame not in present:
                result.violations.append(ContractViolation(
                    code="missing_tf_frame", topic=None,
                    message=f"Required TF frame {frame!r} not found",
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
    path = user_path(path)
    data = contract.to_dict()
    if _is_yaml(path):
        try:
            import yaml
        except ImportError as e:
            raise _no_yaml("Writing") from e
        text = yaml.safe_dump(data, sort_keys=False)
    else:
        text = json.dumps(data, indent=2)
    return write_whole(path, text)


def load_contract(path: str | Path) -> Contract:
    """Read a contract file (.yaml/.yml, else JSON).

    Raises:
        ContractError: not UTF-8, not valid JSON/YAML, an unknown key, a
            value of the wrong type, or a contract that requires nothing.
    """
    path = user_path(path)
    try:
        text = path.read_text(encoding="utf-8-sig")  # -sig: PowerShell 5 writes a BOM
    except UnicodeDecodeError as e:
        raise ContractError(f"not UTF-8 text ({e.reason} at byte {e.start})", path=path) from None
    if _is_yaml(path):
        try:
            import yaml
        except ImportError as e:
            raise _no_yaml("Reading") from e
        try:
            data = yaml.safe_load(text)
        except yaml.YAMLError as e:
            raise ContractError(f"not valid YAML: {' '.join(str(e).split())}", path=path) from None
    else:
        try:
            data = json.loads(text)
        except json.JSONDecodeError as e:
            raise ContractError(f"not valid JSON: {e.msg} at line {e.lineno} column {e.colno}",
                                path=path) from None
    try:
        contract = Contract.from_dict(data)
    except ContractError as e:
        raise ContractError(e.problem, e.where, path) from None
    if not contract.topics and not contract.tf_frames:
        raise ContractError("it requires no topics and no TF frames, so every bag would pass", path=path)
    return contract
