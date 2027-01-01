"""Common robotics data transforms.

Provides utilities for:
- Quaternion to Euler angle conversion
- Coordinate frame transforms
- Image decompression
- Point cloud conversions
- Downsampling
- Unit conversions
"""

from __future__ import annotations

import difflib
import functools
import math
import operator
import re
from typing import Any, Iterable, Iterator

import numpy as np
import polars as pl

from resurrector.core.streaming import as_floats, concat_chunks, fitting, for_expression, kept_beside
from resurrector.core.units import number
from resurrector.ingest.parser import flatten_into


def quaternion_to_euler(
    qx: float | np.ndarray,
    qy: float | np.ndarray,
    qz: float | np.ndarray,
    qw: float | np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Convert quaternion (x, y, z, w) to Euler angles (roll, pitch, yaw) in radians.

    Uses the ZYX (yaw-pitch-roll) convention common in robotics. The
    quaternion needn't have unit length; an all-zero one, which is no
    rotation, gives NaN. At a pitch of +/-90 degrees only roll and yaw
    together are defined: roll is 0 and yaw carries both, so the angles
    still rebuild the same rotation.
    """
    q = np.stack(np.broadcast_arrays(
        *(np.asarray(v, dtype=float) for v in (qx, qy, qz, qw))))
    with np.errstate(invalid="ignore"):  # 0/0 is the NaN described above
        qx, qy, qz, qw = q / np.sqrt((q * q).sum(axis=0))

    # Roll (x-axis rotation)
    sinr_cosp = 2.0 * (qw * qx + qy * qz)
    cosr_cosp = 1.0 - 2.0 * (qx * qx + qy * qy)
    roll = np.arctan2(sinr_cosp, cosr_cosp)

    # Pitch (y-axis rotation). arctan2, because arcsin loses precision near
    # 90 degrees and fails when rounding takes its argument past 1.
    cosp = np.hypot(sinr_cosp, cosr_cosp)
    pitch = np.arctan2(2.0 * (qw * qy - qz * qx), cosp)

    # Yaw (z-axis rotation)
    siny_cosp = 2.0 * (qw * qz + qx * qy)
    cosy_cosp = 1.0 - 2.0 * (qy * qy + qz * qz)
    yaw = np.arctan2(siny_cosp, cosy_cosp)

    # Near +/-90 degrees both arctan2 calls above see only rounding noise.
    locked = cosp < 1e-7
    roll = np.where(locked, 0.0, roll)[()]  # [()] keeps scalars scalar
    yaw = np.where(
        locked,
        np.arctan2(2.0 * (qw * qz - qx * qy), 1.0 - 2.0 * (qx * qx + qz * qz)),
        yaw,
    )[()]
    return roll, pitch, yaw


def euler_to_quaternion(
    roll: float | np.ndarray,
    pitch: float | np.ndarray,
    yaw: float | np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Convert Euler angles (roll, pitch, yaw) to quaternion (x, y, z, w)."""
    roll, pitch, yaw = (np.asarray(v, dtype=float) for v in (roll, pitch, yaw))

    cr = np.cos(roll / 2)
    sr = np.sin(roll / 2)
    cp = np.cos(pitch / 2)
    sp = np.sin(pitch / 2)
    cy = np.cos(yaw / 2)
    sy = np.sin(yaw / 2)

    qw = cr * cp * cy + sr * sp * sy
    qx = sr * cp * cy - cr * sp * sy
    qy = cr * sp * cy + sr * cp * sy
    qz = cr * cp * sy - sr * sp * cy

    return qx, qy, qz, qw


def radians_to_degrees(rad: float | np.ndarray) -> np.ndarray:
    """Convert radians to degrees."""
    return np.degrees(np.asarray(rad, dtype=float))


def degrees_to_radians(deg: float | np.ndarray) -> np.ndarray:
    """Convert degrees to radians."""
    return np.radians(np.asarray(deg, dtype=float))


def add_euler_columns(df: pl.DataFrame, prefix: str = "orientation") -> pl.DataFrame:
    """Add roll/pitch/yaw columns from quaternion columns in a DataFrame.

    Expects columns: {prefix}.x, {prefix}.y, {prefix}.z, {prefix}.w
    Adds columns: {prefix}.roll, {prefix}.pitch, {prefix}.yaw
    """
    qx = df[f"{prefix}.x"].to_numpy()
    qy = df[f"{prefix}.y"].to_numpy()
    qz = df[f"{prefix}.z"].to_numpy()
    qw = df[f"{prefix}.w"].to_numpy()

    roll, pitch, yaw = quaternion_to_euler(qx, qy, qz, qw)

    return df.with_columns([
        pl.Series(f"{prefix}.roll", roll),
        pl.Series(f"{prefix}.pitch", pitch),
        pl.Series(f"{prefix}.yaw", yaw),
    ])


def check_rate(hz: float, name: str = "target_hz") -> None:
    """Raise ValueError unless ``hz`` is a rate something can be resampled to."""
    if not 0 < number(name, hz, None) < math.inf:
        raise ValueError(f"{name} must be above 0 messages per second, got {hz:g}.")


def downsample_temporal(
    df: pl.DataFrame,
    target_hz: float,
    timestamp_col: str = "timestamp_ns",
) -> pl.DataFrame:
    """Downsample a DataFrame to a target frequency.

    Selects the nearest message to each target timestamp.
    """
    check_rate(target_hz)
    if df.height == 0:
        return df

    return concat_chunks(iter_downsample_temporal([df], target_hz, timestamp_col))


def iter_downsample_temporal(
    chunks: Iterable[pl.DataFrame],
    target_hz: float,
    timestamp_col: str = "timestamp_ns",
) -> Iterator[pl.DataFrame]:
    """Streaming :func:`downsample_temporal` over a sequence of chunks.

    Yields exactly the rows ``downsample_temporal(pl.concat(chunks))``
    selects, in order, without concatenating. The target grid starts at
    the first row of the stream and carries across chunk boundaries, so
    unlike downsampling each chunk on its own, chunking doesn't shift
    or drop samples.

    Of two rows as near to a target the later one is taken, and of rows with
    the same time the first, or the last where the target comes after them.
    Timestamps must be non-decreasing, except that the grid starts again where
    they go back by more than one step of it, as between two joined bags of
    which the later is read first. Empty chunks are skipped.

    Memory: one chunk and one carried row. Each row is checked for a target
    it is the nearest to, rather than each target for its nearest row: a
    high rate over a long silence has billions of those.
    """
    check_rate(target_hz)
    interval_ns = int(min(max(1e9 / target_hz, 1.0), 2.0**62))
    start = 0
    carry: pl.DataFrame | None = None  # the last row, which a later target can still pick
    carry_taken = False

    for chunk in _split_where_time_goes_back(chunks, timestamp_col, interval_ns):
        if chunk is None:
            carry, carry_taken = None, False
            continue
        if carry is None:
            start = int(chunk[timestamp_col][0])
            work = chunk
        else:
            # A column that starts partway through the stream is null in the
            # carried row, which takes the chunk's dtypes where they differ.
            work = concat_chunks([carry, chunk])
        since = work[timestamp_col].to_numpy() - start
        before, after = since[:-1], since[1:]
        # The first target later than one row, and the last by the next row.
        first = (before // interval_ns + 1) * interval_ns
        last = after // interval_ns * interval_ns
        take = np.zeros(work.height, dtype=bool)
        take[0] = carry is None  # the grid starts there
        take[:-1] |= first - before < after - first
        take[1:] |= (last > before) & (last - before >= after - last)
        take[0] &= not carry_taken
        if take.any():
            yield work.filter(pl.Series(take))
        carry, carry_taken = work[-1:], bool(take[-1])


def _split_where_time_goes_back(
    chunks: Iterable[pl.DataFrame], timestamp_col: str, by_ns: int,
) -> Iterator[pl.DataFrame | None]:
    """The rows of ``chunks``, with None in between where the time goes back by more than ``by_ns``."""
    last = None
    for chunk in chunks:
        if chunk.height == 0:
            continue
        times = chunk[timestamp_col].to_numpy()
        starts = [0, *(np.flatnonzero(times[1:] < times[:-1] - by_ns) + 1).tolist()]
        for start, end in zip(starts, [*starts[1:], chunk.height]):
            if start or last is not None and times[0] < last - by_ns:
                yield None
            yield chunk[start:end]
        last = times[-1]


def laser_scan_to_cartesian(
    ranges: np.ndarray,
    angle_min: float,
    angle_max: float,
    angle_increment: float | None = None,
) -> np.ndarray:
    """Convert laser scan polar coordinates to Cartesian (x, y) points.

    Args:
        ranges: One range per ray (``sensor_msgs/LaserScan.ranges``).
        angle_min: Angle of the first ray, in radians.
        angle_max: Angle of the last ray, in radians.
        angle_increment: Angle between rays. Pass the message's own value
            when you have it; by default the rays are spread evenly from
            ``angle_min`` to ``angle_max``.

    Returns:
        Array of shape (N, 2) with x, y coordinates.

    Example::

        scan = next(bf["/lidar/scan"].iter_messages()).data
        points = laser_scan_to_cartesian(
            scan["ranges"], scan["angle_min"], scan["angle_max"], scan["angle_increment"])
    """
    ranges = np.asarray(ranges, dtype=float)
    n = len(ranges)
    if angle_increment is None:
        angle_increment = (angle_max - angle_min) / max(n - 1, 1)
    angles = angle_min + np.arange(n) * angle_increment

    x = ranges * np.cos(angles)
    y = ranges * np.sin(angles)

    return np.column_stack([x, y])


# ---------------------------------------------------------------------------
# Math / transform editor (v0.4.0)
#
# Two surfaces:
#   1. apply_transform(df, column, op, **params) — common menu operations
#      (derivative / integral / moving_average / low_pass / scale / abs / shift)
#   2. apply_polars_expression(df, expr) — escape hatch for power users
#      who want a Polars expression. Only what validate_polars_expression
#      lists runs: numbers, text, operators and polars methods on columns.
# ---------------------------------------------------------------------------


# Each with the parameter it takes and that parameter's default.
_TRANSFORM_OPS: dict[str, tuple[str, float] | None] = {
    "derivative": None,
    "integral": None,
    "moving_average": ("window", 5),
    "low_pass": ("alpha", 0.1),
    "scale": ("factor", 1.0),
    "abs": None,
    "shift": ("periods", 1),
}


def _param(op: str, params: dict[str, Any]) -> Any:
    """The value of the parameter ``op`` takes: whole where its default is."""
    takes = _TRANSFORM_OPS[op]
    if odd := [name for name in params if takes is None or name != takes[0]]:
        raise TypeError(f"{op} takes {f'only {takes[0]!r}' if takes else 'no parameters'}, not {odd[0]!r}.")
    if takes is None:
        return None
    name, default = takes
    value = params.get(name, default)
    whole = isinstance(default, int)
    try:
        x = float(value)
    except (TypeError, ValueError, OverflowError):
        x = math.nan
    if not math.isfinite(x) or whole and x != int(x):
        raise ValueError(f"{name} must be a {'whole ' if whole else ''}number, got {value!r}.")
    return int(x) if whole else x


def apply_transform(
    df: pl.DataFrame,
    column: str,
    op: str,
    **params: Any,
) -> pl.Series:
    """Apply a named transform to one numeric column. Returns a new Series.

    ``timestamp_ns`` must exist in ``df`` for time-derivative/integral.
    Operators:

    - ``derivative`` — d(col)/dt with respect to timestamp_ns, from the
      message before (in units of col / second). The first message has none,
      nor has one with the same time as the message before
    - ``integral`` — cumulative trapezoidal integral wrt timestamp_ns
    - ``moving_average`` — rolling mean; param ``window=N`` (samples)
    - ``low_pass`` — single-pole IIR low-pass; param ``alpha=0..1``
      (smaller = more smoothing)
    - ``scale`` — multiply by ``factor`` (default 1.0)
    - ``abs`` — element-wise absolute value
    - ``shift`` — lag/lead by ``periods`` (default 1)

    A message without a value (missing, NaN or infinite) has no result
    either. ``low_pass`` and ``integral`` go on after it as if it weren't
    there. Results are 64-bit floats, so they round whole numbers past 2**53;
    ``derivative`` takes the differences first, which keeps a counter's steps.

    Raises:
        ValueError: The column isn't there or isn't numbers, or a parameter
            can't be used.
        TypeError: A parameter the operator doesn't take.
    """
    if op not in _TRANSFORM_OPS:
        raise ValueError(
            f"Unknown transform op: {op!r}. Supported: {sorted(_TRANSFORM_OPS)}"
        )
    if column not in df.columns:
        raise ValueError(f"Column not in frame: {column!r}")

    param = _param(op, params)
    s = df.get_column(column)
    if op == "derivative" and s.dtype.is_integer():
        # Subtract each adjacent pair before rounding. A fixed origin would
        # lose small steps on the far side of a counter reset.
        s = s.cast(pl.Int128).diff().cast(pl.Float64)
    else:
        s = as_floats(s)
        if op == "derivative":
            s = s.diff()

    if op == "abs":
        return s.abs().alias(f"abs({column})")
    if op == "scale":
        return (s * param).alias(f"{column}*{param}")
    if op == "shift":
        return s.shift(max(-s.len(), min(param, s.len()))).alias(f"shift({column},{param})")
    if op == "moving_average":
        if param < 1:
            raise ValueError("A moving average needs a window of 1 message or more.")
        return s.rolling_mean(min(param, s.len() + 1)).alias(f"ma({column},{param})")
    if op == "low_pass":
        alpha = param
        if not 0.0 < alpha <= 1.0:
            raise ValueError(f"alpha must be in (0, 1]; got {alpha}")
        # Single-pole IIR: y[n] = alpha*x[n] + (1-alpha)*y[n-1]
        x = s.to_numpy().astype(float)
        y = np.full_like(x, np.nan)
        seen = np.flatnonzero(np.isfinite(x))
        # Over the values there are: one NaN fed back would make the rest NaN.
        smooth = x[seen[0]] if len(seen) else 0.0
        for i in seen:
            smooth = y[i] = alpha * x[i] + (1.0 - alpha) * smooth
        return pl.Series(f"lpf({column},{alpha})", y)
    if op in {"derivative", "integral"}:
        if "timestamp_ns" not in df.columns:
            raise ValueError(
                f"{op} requires a 'timestamp_ns' column for time reference"
            )
        # Differences are taken in whole nanoseconds: a clock time as a float
        # of seconds is only good to 0.2 microseconds.
        t_ns = df.get_column("timestamp_ns").cast(pl.Int64).to_numpy()
        x = s.to_numpy().astype(float)
        if op == "derivative":
            deriv = np.full_like(x, np.nan)
            dt = np.diff(t_ns)
            later = np.flatnonzero(dt > 0)
            deriv[later + 1] = x[later + 1] / (dt[later] / 1e9)
            return pl.Series(f"d({column})/dt", deriv)
        # integral: cumulative trapezoid over the values there are, so one NaN
        # doesn't make the rest of the sum NaN.
        cum = np.full_like(x, np.nan)
        seen = np.flatnonzero(np.isfinite(x))
        if len(seen):
            x = x[seen]
            cum[seen] = np.concatenate([[0.0], np.cumsum((x[1:] + x[:-1]) * 0.5 * (np.diff(t_ns[seen]) / 1e9))])
        return pl.Series(f"int({column})dt", cum)
    raise AssertionError(f"unreachable: {op}")  # pragma: no cover


# An expression is Python code that comes from a text field, a request or a
# message, so only what is listed here runs: numbers, text, operators, and
# polars methods on columns.
_SAFE_PL_NAMES = {
    "col", "lit", "when", "concat_str", "min_horizontal", "max_horizontal",
    "sum_horizontal", "mean_horizontal", "any_horizontal", "all_horizontal",
}
_SELECTORS = {
    "all", "alpha", "alphanumeric", "array", "binary", "boolean", "by_dtype", "by_index", "by_name", "categorical",
    "contains", "date", "datetime", "decimal", "digit", "duration", "ends_with", "enum", "exclude", "first", "float",
    "integer", "last", "list", "matches", "nested", "numeric", "signed_integer", "starts_with", "string", "struct",
    "temporal", "time", "unsigned_integer",
}
_DTYPES = {name for name, kind in vars(pl).items()
           if isinstance(kind, type) and issubclass(kind, pl.DataType)} - {"Object", "DataType", "Unknown"}
# Polars methods that call a Python function, load a library, read or write a
# file, or print. Nothing can follow one of these either.
_NOT_OF_A_COLUMN = {
    "deserialize", "ext", "from_json", "inspect", "map", "map_batches", "map_elements", "map_fields", "meta", "pipe",
    "pipe_with_dtype", "register_plugin", "rolling_map",
}


# Python, polars and the checks below each go down an expression level by
# level.
_MAX_LEVELS = 1000
TOO_DEEP = ("nested too deep to be read. Each | or & adds a level: to compare a field with many values, "
            "use one .is_in([...])")


def parse_expression(text: str):
    """The syntax tree of an expression. ``ValueError`` when it isn't one, or
    is nested so deep that reading it would take all the time or memory."""
    import ast

    try:
        tree = ast.parse(text, mode="eval")
    except SyntaxError as e:
        raise ValueError(f"not a valid expression: {e.msg}") from e
    except (MemoryError, RecursionError):
        tree = None  # the parser's own limit
    level, depth = [tree] if tree else [], 0
    while level and depth <= _MAX_LEVELS:
        level, depth = [child for node in level for child in ast.iter_child_nodes(node)], depth + 1
    if tree is None or depth > _MAX_LEVELS:
        raise ValueError(TOO_DEEP)
    return tree


def _grouped(tree):
    """``a | b | c | d`` as ``(a | b) | (c | d)``: the same value, 40 times as
    fast with 1,000 conditions, since polars takes the square of the depth."""
    import ast

    done = set()
    for node in ast.walk(tree):
        if node in done or not (isinstance(node, ast.BinOp) and isinstance(node.op, (ast.BitOr, ast.BitAnd))):
            continue
        parts, left = [], node
        while isinstance(left, ast.BinOp) and type(left.op) is type(node.op):
            done.add(left)
            parts.append(left.right)
            left = left.left
        parts = [left, *reversed(parts)]
        while len(parts) > 2:
            pairs = [ast.copy_location(ast.BinOp(a, node.op, b), node) for a, b in zip(parts[::2], parts[1::2])]
            parts = pairs + parts[2 * len(pairs):]
        node.left, node.right = parts
    return tree


COMPARE_METHODS = {"eq", "ne", "lt", "le", "gt", "ge", "is_between", "is_in"}


def nan_matches_nothing(tree):
    """The expression ``tree`` with a call of ``_no_nan`` around each side of a comparison.

    Polars orders NaN above every number, so ``x > 0.9`` would hold for it.
    ``_no_nan`` makes it null, which matches nothing, whichever arithmetic it
    came from. ``x.is_nan()`` is not a comparison and still finds it;
    ``eq_missing`` and ``ne_missing`` are asked to match what is missing.
    """
    import ast

    def wrapped(side):
        name = ast.copy_location(ast.Name("_no_nan", ast.Load()), side)
        return ast.copy_location(ast.Call(name, [side], []), side)

    for node in ast.walk(tree):
        if isinstance(node, ast.Compare):
            node.left, node.comparators = wrapped(node.left), [wrapped(c) for c in node.comparators]
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in COMPARE_METHODS:
            node.func.value, node.args = wrapped(node.func.value), [wrapped(a) for a in node.args]
        elif not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                  and node.func.attr in ("when", "filter")):  # when(x=5) compares too
            continue
        if isinstance(node, ast.Call):
            for keyword in node.keywords:  # x.lt(other=y)
                keyword.value = wrapped(keyword.value)
    return tree


_WHOLE_OPS = {"Add": "add", "Sub": "sub", "Mult": "mul", "FloorDiv": "floordiv", "Mod": "mod", "LShift": "lshift"}
_BIT_OPS = {"BitAnd": "and_", "BitOr": "or_", "BitXor": "xor"}


def whole_numbers_dont_wrap(tree):
    """The expression ``tree`` with its arithmetic and its calls replaced by calls of what :func:`names_for` has,
    for a table from :func:`~resurrector.core.streaming.for_expression`.

    Polars counts in as many bits as a value has and says nothing when they
    run out: ``x.len() - 5000`` of 2,000 messages would be 4294964296.
    """
    import ast

    instead: dict[ast.AST, ast.AST] = {}

    def call(node, name, *args, **given):
        args = [a if isinstance(a, ast.AST) else ast.Constant(a) for a in args]
        made = ast.Call(ast.Name(name, ast.Load()), args, given.get("keywords", []))
        for part in (made, made.func, *args):
            if not hasattr(part, "lineno"):
                ast.copy_location(part, node)
        return made

    def counted(side) -> bool:  # beside a number or a result, & and | are of numbers, not of conditions
        return isinstance(side, ast.Constant) or isinstance(side, ast.Call) and isinstance(side.func, ast.Name) and (
            side.func.id in ("_worked", "_power", "_minus", "_called"))

    # From the leaves up, without recursion: a long sum is a deep tree.
    for node in reversed(list(ast.walk(tree))):
        for name, value in ast.iter_fields(node):
            if isinstance(value, list):
                value[:] = [instead.get(v, v) if isinstance(v, ast.AST) else v for v in value]
            elif value in instead:
                setattr(node, name, instead[value])
        if isinstance(node, ast.BinOp):
            op = type(node.op).__name__
            if op == "Pow":
                instead[node] = call(node, "_power", node.left, node.right)
            elif op in _WHOLE_OPS or op in _BIT_OPS and (counted(node.left) or counted(node.right)):
                instead[node] = call(node, "_worked", _WHOLE_OPS.get(op) or _BIT_OPS[op], node.left, node.right)
        elif isinstance(node, ast.UnaryOp):
            if isinstance(node.op, ast.USub) and not isinstance(node.operand, ast.Constant):
                instead[node] = call(node, "_minus", node.operand)
            elif isinstance(node.op, ast.UAdd):
                instead[node] = node.operand
            elif isinstance(node.op, ast.Invert):
                node.operand = call(node, "_own", node.operand)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            of, name, given = node.func.value, node.func.attr, [*node.args, *(k.value for k in node.keywords)]
            if isinstance(of, ast.Name) and name == "col":
                if not all(isinstance(a, ast.Constant) and _is_plain(a.value) for a in given):
                    instead[node] = call(node, "_columns", *node.args)
            elif isinstance(of, ast.Attribute) and of.attr == "selectors":
                instead[node] = call(node, "_selected", node)
            elif name in _WHOLE_OPS.values() and len(given) == 1:
                instead[node] = call(node, "_worked", name, of, *given)
            elif name == "pow" and len(given) == 1:
                instead[node] = call(node, "_power", of, *given)
            elif name == "neg" and not given:
                instead[node] = call(node, "_minus", of)
            else:
                if name in ("product", "cum_prod", "interpolate_by", "ewm_mean_by"):
                    of = call(of, "_float", of)
                elif name in ("arg_min", "arg_max"):
                    of = call(of, "_ordered", of)
                elif name.startswith("bitwise_") or name in ("not_", "reinterpret", "lower_bound", "upper_bound"):
                    of = call(of, "_own", of)
                if name.endswith("_by") and name.startswith(("rolling_", "interpolate_", "ewm_")):
                    node.args[:1] = [call(a, "_time", a) for a in node.args[:1]]
                    for keyword in node.keywords:
                        if keyword.arg == "by":
                            keyword.value = call(keyword.value, "_time", keyword.value)
                instead[node] = call(node, "_called", of, name, *node.args, keywords=node.keywords)
    return tree


def _is_plain(name) -> bool:
    """Whether ``pl.col(name)`` is one column: not ``*`` nor a pattern."""
    return isinstance(name, str) and name != "*" and not name.startswith("^")


# These add up many values. A topic has fewer than 2**40 messages.
_ADD_UP = {"sum", "cum_sum", "rolling_sum", "rolling_sum_by", "dot", "sum_horizontal", "mean_horizontal"}


ROW_WISE_METHODS = {
    "abs", "sqrt", "pow", "exp", "log", "log10", "sin", "cos", "tan", "sign", "round", "floor",
    "ceil", "clip", "cast", "alias", "is_null", "is_not_null", "is_nan", "is_not_nan",
    "is_finite", "is_infinite", "is_between", "is_in", "fill_nan", "not_", "and_", "or_",
    "xor", "eq", "ne", "lt", "le", "gt", "ge", "add", "sub", "mul", "truediv", "floordiv",
    "mod", "neg", "then", "otherwise", "when",
}


@functools.lru_cache(maxsize=128)
def _power_limit(degree: int) -> int:
    """Largest magnitude whose positive power fits in a signed Int128."""
    low, high = 0, 1 << ((127 + degree - 1) // degree)
    while high - low > 1:
        mid = (low + high) // 2
        if mid**degree < 2**127:
            low = mid
        else:
            high = mid
    return low


class _Numbers:
    """What an expression from :func:`whole_numbers_dont_wrap` calls, for a
    table whose columns have the types ``own`` before
    :func:`~resurrector.core.streaming.for_expression`. ``None``: they aren't
    known yet, and only what the expression says is checked.

    A whole number is worked out in 128 bits. ``most`` keeps how large each
    can get. If the types alone can't prove a product fits, check the
    operands before falling back to a float. This matters for a small value
    in a UInt64 column and for Int64 columns inferred from smaller types.
    """

    def __init__(self, own, nan: bool = True, table: pl.DataFrame | None = None):
        self.table = table
        self.split: pl.Series | None = None
        self.row_wise = True
        self.checked_values = False  # the expression cannot be reused on another table
        self.nan = nan  # whether a column can hold one; arithmetic can make one either way
        self.own = None if own is None else dict(own)
        self.columns = for_expression(pl.LazyFrame(schema=own or {}))
        self.most: dict[int, tuple[Any, int]] = {}  # by id, with the expression, so that the id stays its own
        self.types: dict[int, tuple[Any, list]] = {}
        self.beside: set[str] = set()  # the columns that for_expression is to keep as they were, too
        self.every = False  # whether it can use columns that its root_names() don't say

    # What a value is.

    def kinds(self, side) -> list:
        """The types of an expression's columns."""
        if id(side) not in self.types:
            self.types[id(side)] = side, self.columns.select(side).collect_schema().dtypes()
        return self.types[id(side)][1]

    def whole(self, side, booleans: bool = False) -> bool:
        if isinstance(side, pl.Expr) and not isinstance(side, pl.selectors.Selector):
            return self.own is not None and all(
                t.is_integer() or booleans and t == pl.Boolean for t in self.kinds(side))
        return type(side) is int or booleans and type(side) is bool

    def largest(self, value) -> int:
        """No whole number in ``value`` is further from 0."""
        if isinstance(value, (bool, int)):
            return abs(value)
        if isinstance(value, dict):
            return self.largest([*value, *value.values()])
        if isinstance(value, (list, tuple, set)):
            return max(map(self.largest, value), default=0)
        if isinstance(value, str):  # .then("speed") is the column
            return _largest(self.own[value]) if self.own and value in self.own else 0
        known = self.most.get(id(value), (None, 0))[1]
        if not isinstance(value, pl.Expr) or self.own is None:
            return known
        kinds = self.kinds(value)
        if pl.Int128 in kinds:
            if known:
                return known
            # As wide as the columns it is made of were.
            names = value.meta.root_names()
            kinds = [t for n, t in self.own.items() if t.is_integer() and (n in names or not names)]
        return max((_largest(t) for t in kinds), default=0)

    def measured(self, side) -> int:
        """Tighten a bound only where a type's full range could overflow."""
        if not isinstance(side, pl.Expr):
            return self.largest(side)
        self.checked_values = True
        if self.table is None:
            return self.largest(side)
        column = self.column(side)
        if column is not None:
            values = [self.table[column]]
        else:
            # Measure the operand itself: (counter - start) can be small
            # despite a large bound for each term.
            ready = for_expression(self.table.lazy(), self.beside)
            values = ready.select(side).collect(engine="in-memory").get_columns()
        return max((max(abs(v.min() or 0), abs(v.max() or 0)) for v in values), default=0)

    def some_fit(self, too_large: pl.Expr) -> bool:
        """Check the bound on each row. Remember the first operation
        that needs different arithmetic on different rows.
        """
        if self.table is None or not self.row_wise:
            return False
        ready = for_expression(self.table.lazy(), self.beside)
        flags = ready.select(too_large.fill_null(False)).collect(engine="in-memory")
        if flags.width != 1 or flags.height != self.table.height:
            return False
        mask = flags.to_series()
        if not mask.any():
            return True
        if self.split is None and not mask.all():
            self.split = mask
        return False

    def keep(self, made, largest: int, kinds: list | None = None):
        self.most[id(made)] = made, largest
        if kinds:
            self.types[id(made)] = made, kinds
        return made

    # The same value in another type.

    def wide(self, side):
        return side.cast(pl.Int128) if isinstance(side, pl.Expr) and self.whole(side) else side

    def real(self, side):
        if isinstance(side, (list, tuple)):
            return [self.real(s) for s in side]
        if isinstance(side, str):
            side = pl.col(side)
        return side.cast(pl.Float64) if isinstance(side, pl.Expr) else float(side)

    def as_float(self, side):
        return side.cast(pl.Float64) if self.whole(side) else side

    def as_recorded(self, side):  # for what depends on how many bits there are
        name = self.column(side)
        return side if name is None else side.cast(self.own[name])

    def time(self, by):  # the types that a window can go by
        by = self.as_recorded(pl.col(by) if isinstance(by, str) else by)
        ready = (pl.Int64, pl.Int32, pl.UInt64, pl.UInt32)
        return by.cast(pl.Int64) if self.whole(by) and self.kinds(by)[0] not in ready else by

    def ordered(self, side):  # polars 1.33 has no arg_max of Int128: any 64 bits as those of Int64, the lowest first
        def in_order(values):
            return pl.select((values - pl.lit((values.min() or 0) + 2**63, pl.Int128)).cast(pl.Int64)).to_series()

        return (side.map_batches(in_order, return_dtype=pl.Int64)
                if side.meta.root_names() and self.whole(side) else side)

    def no_nan(self, side):
        if not isinstance(side, pl.Expr) or self.own is None or not self.nan and self.column(side):
            return side
        # fill_nan takes numbers only, so the type decides.
        return side.fill_nan(None) if any(t.is_float() for t in self.kinds(side)) else side

    # Columns are asked for by the types they were recorded with.

    def column(self, side) -> str | None:
        """The name, if ``side`` is a column as it is."""
        names = side.meta.root_names() if isinstance(side, pl.Expr) else []
        return names[0] if len(names) == 1 and names[0] in (self.own or ()) and side.meta.eq(pl.col(names[0])) else None

    def names(self, *what) -> list[str]:
        return pl.LazyFrame(schema=self.own).select(*what).collect_schema().names()

    def columns_of(self, *what):
        if self.own is None:
            return pl.col(*what)
        names = self.names(pl.col(*what))
        self.every = self.every or len(names) != 1
        return pl.col(names[0] if len(names) == 1 else names)

    def selected(self, selector):
        self.every = True
        return selector if self.own is None else pl.selectors.by_name(*self.names(selector))

    # What the expression does.

    def called(self, of, name: str, /, *args, **given):
        if name not in ROW_WISE_METHODS and not (of is pl and name in _SAFE_PL_NAMES):
            self.row_wise = False
        if name == "rolling":
            return self.rolling(of, *args, **given)
        if name == "exclude" and self.own is not None:
            args = [n for a in _flat(args) for n in (
                self.names(pl.col(a)) if isinstance(a, (type, pl.DataType)) else [a])]
            if not args:
                return of
        largest = max(map(self.largest, (of, args, given)))
        if name == "dot" or name.endswith("_horizontal"):
            largest = self.largest([*args, *given.values()]) * (self.largest(of) if name == "dot" else 1)
        elif of is not pl and not isinstance(of, pl.Expr) and id(of) not in self.most:
            largest = 2**127  # .list or .struct: what is in there isn't known
        if name in _ADD_UP:
            largest *= 2**40
            if largest >= 2**127:
                if name == "dot" or name.endswith("_horizontal"):
                    args = [self.real(a) for a in args]
                    given = {k: self.real(v) if k in ("other", "exprs") else v for k, v in given.items()}
                of = self.as_float(of)
        elif name == "diff":
            largest *= 2
        return self.keep(getattr(of, name)(*args, **given), largest)

    def rolling(self, of, index_column, **given):
        # polars 1.33 takes only a name there, and no version an Int128.
        name = index_column if isinstance(index_column, str) else self.column(index_column)
        if self.own is not None and name in self.own and self.own[name].is_integer():
            self.beside.add(name)
            self.columns = for_expression(pl.LazyFrame(schema=self.own), self.beside)
            index_column = kept_beside(name)
        return self.keep(of.rolling(index_column, **given), self.largest(of))

    def worked(self, name: str, a, b):
        do = getattr(operator, name)
        if not (isinstance(a, pl.Expr) or isinstance(b, pl.Expr)):
            if name == "lshift" and type(a) is type(b) is int and b >= 0:
                return a * self.power(2, b)
            if name == "mul" and not all(isinstance(v, (int, float)) for v in (a, b)):
                raise TypeError("only numbers can be multiplied")  # "a" * 10**10 would take all the memory
            return do(a, b)
        chosen = [isinstance(v, pl.selectors.Selector) for v in (a, b)]
        if all(chosen):
            return do(a, b)  # a set of columns without some
        a, b = (v.as_expr() if c else v for v, c in zip((a, b), chosen))
        if not (self.whole(a, booleans=True) and self.whole(b, booleans=True)):
            real = any(type(v) is float or isinstance(v, pl.Expr) and self.own is not None and any(
                t.is_float() for t in self.kinds(v)) for v in (a, b))
            return self.keep(do(a, b), 0, [pl.Float64] if real else None)
        most = self.largest(a), self.largest(b)
        largest = most[0] * most[1] if name == "mul" else most[0] if name == "floordiv" else sum(most)
        if name == "mod":
            largest = most[1]
        if largest >= 2**127 and name in ("mul", "add", "sub"):
            left, right = self.measured(a), self.measured(b)
            largest = left * right if name == "mul" else left + right
            if largest >= 2**127 and self.table is not None and max(most) < 2**127:
                # The two largest values need not occur on the same row.
                x, y = (self.wide(v) if isinstance(v, pl.Expr) else pl.lit(v, pl.Int128) for v in (a, b))
                limit = pl.lit(2**127 - 1, pl.Int128)
                if name == "mul":
                    overflow = x.abs() > limit // y.abs()
                else:
                    same_sign = (x < 0) == (y < 0)
                    overflow = (same_sign if name == "add" else ~same_sign) & (x.abs() > limit - y.abs())
                if self.some_fit(overflow):
                    largest = 2**127 - 1
        if largest >= 2**127:
            return do(self.real(a), self.real(b))
        kinds = [pl.Int128] if self.whole(a) or self.whole(b) else [pl.Boolean] if name in _BIT_OPS.values() else None
        return self.keep(do(self.wide(a), self.wide(b)), largest, kinds)

    def power(self, base, exponent):
        base = base.as_expr() if isinstance(base, pl.selectors.Selector) else base
        if not (isinstance(base, pl.Expr) or isinstance(exponent, pl.Expr)):
            if type(base) is int and type(exponent) is int and base.bit_length() * exponent > 4096:
                raise OverflowError(f"{base} ** {exponent} is too large a number")
            return base ** exponent
        if not (self.whole(base) and self.whole(exponent)):
            return base ** exponent
        if type(exponent) is int and 0 <= exponent < 127:
            largest = self.largest(base) ** exponent
            if largest >= 2**127:
                largest = self.measured(base) ** exponent
            if largest >= 2**127 and self.table is not None:
                limit = pl.lit(_power_limit(exponent), pl.Int128)
                if self.some_fit(self.wide(base).abs() > limit):
                    largest = 2**127 - 1
            if largest < 2**127:
                return self.keep(self.wide(base) ** exponent, largest, [pl.Int128])
        return self.real(base) ** self.real(exponent)

    def minus(self, side):
        return self.worked("mul", side, -1) if isinstance(side, pl.Expr) and self.whole(side) else -side


def _flat(values) -> list:
    return [v for value in values for v in (_flat(value) if isinstance(value, (list, tuple)) else [value])]


def _largest(kind) -> int:
    """How far from 0 a number of this type can be."""
    if not kind.is_integer():
        return 1 if kind == pl.Boolean else 2**127
    bits = int(str(kind).lstrip("UInt"))
    return 2**bits - 1 if kind.is_unsigned_integer() else 2 ** (bits - 1)


def make_expression(
    code, own, no_nan=None, nan: bool = True, table: pl.DataFrame | None = None, positions: np.ndarray | None = None,
    *, inputs: dict[str, pl.Expr] | None = None,
) -> tuple[Any, _Numbers]:
    """What the code from :func:`compile_expression` stands for, on a table whose columns have the types
    ``own``, and what it needs of :func:`~resurrector.core.streaming.for_expression` (``beside``).

    ``own=None`` checks what the expression says by itself. ``no_nan`` makes
    NaN null on each side of a comparison; without one, :meth:`_Numbers.no_nan` does.
    ``nan``: whether the columns can hold one. ``positions`` gives the original
    row numbers when evaluating one group of a chunk.
    """
    n = _Numbers(own, nan, table)
    clean = n.no_nan if no_nan is None else lambda side: no_nan(side, positions)
    expr = eval(code, {  # noqa: S307 - validate_polars_expression let it through
        "__builtins__": {}, "pl": pl, "_no_nan": clean, "_worked": n.worked, "_power": n.power,
        "_minus": n.minus, "_called": n.called, "_float": n.as_float, "_own": n.as_recorded, "_time": n.time,
        "_ordered": n.ordered, "_columns": n.columns_of, "_selected": n.selected,
    }, inputs or {})
    if n.split is not None and n.row_wise:
        # Re-evaluate each group independently, including the rest of the
        # predicate. Different operands can overflow on different rows.
        groups = []
        for mask in (n.split, ~n.split):
            rows = table.filter(mask)
            selected = np.flatnonzero(mask) if positions is None else positions[mask.to_numpy()]
            part, needs = make_expression(code, own, no_nan=no_nan, nan=nan, table=rows, positions=selected)
            ready = for_expression(rows.lazy(), needs.beside)
            values = ready.select(part).collect(engine="in-memory")
            if values.width != 1 or values.height != rows.height:
                return expr, n
            groups.append(values)
        order = np.empty(table.height, dtype=np.int64)
        order[np.concatenate([np.flatnonzero(n.split), np.flatnonzero(~n.split)])] = np.arange(table.height)
        expr = pl.lit(pl.concat(groups, how="vertical_relaxed").to_series().gather(order))
    return expr, n


def compile_expression(tree):
    """The code of a ``tree`` that passed :func:`validate_polars_expression`, for :func:`make_expression`."""
    try:
        return compile(whole_numbers_dont_wrap(_grouped(nan_matches_nothing(tree))), "<expression>", "eval")
    except (MemoryError, RecursionError) as e:  # Python 3.10 goes down the tree with what is left of its stack
        raise ValueError(TOO_DEEP) from e


def validate_polars_expression(expr_str: str):
    """The syntax tree of an expression that may run: numbers, text and
    operators, ``pl.col(...)`` with the others of ``_SAFE_PL_NAMES``, and polars
    methods on those.

    Raises ``ValueError`` for anything else: another name, an attribute that
    starts with ``_``, a method that calls a function or touches a file, and
    methods of anything but a column (``"{0}".format(pl)``).

    Use this directly when you want to validate a user-supplied
    expression before applying it (e.g. at WS subscribe time, before
    storing the filter). Don't use it as a one-shot check — also call
    ``apply_polars_expression`` against a real DataFrame to catch
    runtime problems (missing columns, type mismatches).
    """
    if not expr_str or not expr_str.strip():
        raise ValueError("expression cannot be empty")

    import ast

    allowed = (
        ast.Expression, ast.BinOp, ast.UnaryOp, ast.BoolOp, ast.Compare, ast.Call, ast.keyword, ast.Attribute, ast.Name,
        ast.Constant, ast.List, ast.Tuple, ast.Set, ast.Dict,
        ast.operator, ast.unaryop, ast.boolop, ast.cmpop, ast.expr_context,
    )
    tree = parse_expression(expr_str)
    nodes = list(ast.walk(tree))
    for node in nodes:
        if isinstance(node, ast.Name) and node.id != "pl":
            raise ValueError(
                f"Disallowed name in expression: {node.id!r}. Write a "
                f"column as pl.col(\"{node.id}\"); 'pl' is the only name there is."
            )
    columns = set()  # what methods can be called on
    for node in reversed(nodes):  # a method's column before the method
        if not isinstance(node, allowed) or isinstance(node, ast.Call) and not isinstance(node.func, ast.Attribute):
            raise ValueError(f"{ast.unparse(node)[:60]!r} can't be used in an expression: it takes numbers, text, "
                             "operators, and polars methods on pl.col(\"...\")")
        if isinstance(node, (ast.BinOp, ast.UnaryOp, ast.Compare)):
            columns.add(node)
        elif isinstance(node, ast.Call):
            if node.func in columns or _of_pl(node.func) in _SAFE_PL_NAMES:
                columns.add(node)
            else:
                name = ast.unparse(node.func)
                raise ValueError(
                    f"{name} is not in the allowlist: "
                    f"{', '.join('pl.' + n for n in sorted(_SAFE_PL_NAMES))}. "
                    f"Methods chained on pl.col(...) all work, like pl.col(\"x\").mean()."
                )
        elif isinstance(node, ast.Attribute):
            of, name = node.value, node.attr
            if name.startswith("_") or name in _NOT_OF_A_COLUMN and of in columns:
                raise ValueError(f".{name} isn't allowed in an expression, which can only work out values. "
                                 "It has no functions, files or names that start with _.")
            if (of in columns or _of_pl(of) == "col"
                    or _of_pl(of) == "selectors" and name in _SELECTORS):
                columns.add(node)
            elif not isinstance(of, ast.Name) or name not in {*_SAFE_PL_NAMES, *_DTYPES, "selectors"}:
                what = ast.unparse(node)
                raise ValueError(f"{what if len(what) < 60 else '.' + name} is not in the allowlist: methods work on "
                                 "columns, like pl.col(\"x\").mean()")
    return tree


def _of_pl(node) -> str | None:
    """``name`` for the syntax tree of ``pl.name``."""
    import ast

    return node.attr if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) else None


def apply_polars_expression(
    df: pl.DataFrame, expr_str: str, alias: str | None = None,
) -> pl.Series:
    """Evaluate a user-supplied Polars expression and return the result Series.

    It takes what :func:`validate_polars_expression` lets through: numbers,
    text, operators and polars methods on columns. Examples:

    .. code-block:: python

        apply_polars_expression(df, 'pl.col("x") * 2')
        apply_polars_expression(df, 'pl.col("x").rolling_mean(10)')
        apply_polars_expression(df, '(pl.col("x").pow(2) + pl.col("y").pow(2)).sqrt()')

    NaN matches no comparison: ``pl.col("x") > 0.9`` is null for it, and
    ``pl.col("x").is_nan()`` finds it. Whole numbers are worked out in 128
    bits, and the result has that type when 64 don't hold it. Where 128
    might not hold it (a product of a column, a large power), it's a
    float.

    Raises ``ValueError`` if the expression uses a forbidden name or the
    Polars evaluation fails. Never raises raw ``SyntaxError`` /
    ``AttributeError`` — those are wrapped so the API can return clean
    400 responses.
    """
    import ast

    tree = validate_polars_expression(expr_str)
    code = compile_expression(tree)

    try:
        expr, needs = make_expression(code, df.schema, table=df)
        if needs.split is not None and not needs.row_wise:
            # Reduce the reassembled predicate even if the summary is
            # aliased or compared. compile_expression has already validated
            # and rewritten method calls as _called(operand, method, ...).
            inputs = {}
            for node in ast.walk(tree):
                if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                        and node.func.id == "_called" and isinstance(node.args[1], ast.Constant)
                        and node.args[1].value in {"sum", "min", "max", "mean", "median", "any", "all", "count"}):
                    continue
                operand = node.args[0]
                part = compile(ast.Expression(operand), "<expression>", "eval")
                value, used = make_expression(part, df.schema, table=df)
                if used.split is not None and used.row_wise:
                    key = f"_input{len(inputs)}"
                    inputs[key] = value
                    node.args[0] = ast.copy_location(ast.Name(key, ast.Load()), operand)
            if inputs:
                code = compile(tree, "<expression>", "eval")
                expr, needs = make_expression(code, df.schema, table=df, inputs=inputs)
        # Lazily, the columns that the expression doesn't use are left as they are.
        # Polars 2's own choice, "streaming", adds up in the order its threads
        # end: the last digits of a mean or a sum differ from run to run.
        result_df = for_expression(df.lazy(), needs.beside).select(expr).collect(engine="in-memory")
    except (Exception, pl.exceptions.PanicException) as e:  # noqa: BLE001
        raise ValueError(f"expression error: {_expression_problem(e, df)}") from e

    if result_df.width != 1:
        raise ValueError(
            f"expression must produce a single column; got {result_df.width}. "
            f"Name one with pl.col(\"...\")."
        )
    series = fitting(result_df.to_series(0))
    if alias:
        series = series.alias(alias)
    return series


def _expression_problem(e: Exception, df: pl.DataFrame) -> str:
    """What's wrong with an expression polars refused, in a sentence or two."""
    text = str(e)
    if isinstance(e, pl.exceptions.ColumnNotFoundError):
        asked = re.search(r'"([^"]*)"', text)
        name = asked.group(1) if asked else ""
        columns = [c for c in df.columns if c != "timestamp_ns"]
        close = difflib.get_close_matches(name, columns, n=3, cutoff=0.5) or [
            c for c in columns if name and name.lower() in c.lower()][:3]
        hint = (f"Did you mean {' or '.join(close)}?" if close else
                f"It has {', '.join(columns[:8])}{' and more' if len(columns) > 8 else ''}.")
        return f"there's no column {name!r} here. {hint}"
    if isinstance(e, AttributeError):
        asked = re.search(r"has no attribute '(\w+)'", text)
        if asked:
            return f"Polars has no .{asked.group(1)} to use there. Check the spelling of the method."
    if "truth value of an Expr is ambiguous" in text:
        return ('Python\'s "and", "or", "not" and "0 < x < 5" don\'t work on columns. Write & for and, | for or, ~ for '
                'not, with each comparison in brackets: (pl.col("x") > 0) & (pl.col("x") < 5)')
    if isinstance(e, pl.exceptions.PanicException):
        return f"Polars {pl.__version__} can't work this out ({text.strip()}). Write it another way."
    # The first line says what; the rest repeats the expression.
    return text.strip().split("\n")[0] or type(e).__name__


def evaluate_message_filter(msg_data: dict, expr_str: str, timestamp_ns: int | None = None) -> bool:
    """Apply a Polars-expression filter to a single message dict.

    Used by the bridge's per-message filtering path: the WS subscribe
    payload can include a per-topic filter expression; the server runs
    it for each message and drops messages where the result is False.

    The expression evaluates in the same sandbox, and NaN counts the same
    way, as in :func:`apply_polars_expression`. The columns are those of the
    topic's table (``linear_acceleration.x``, ``position.0``; ``timestamp_ns``
    is the log time, a field with that name ``msg.timestamp_ns``).

    Args:
        msg_data: The decoded message body (``Message.data``).
        timestamp_ns: Its log time (``Message.timestamp_ns``).
        expr_str: A Polars expression that produces a boolean. e.g.
            ``"pl.col('linear_acceleration.x').abs() > 5"``.

    Returns:
        True if the message passes the filter, False otherwise.
        Filters that error (missing column, type mismatch) return False
        — fail-closed so a malformed expression doesn't accidentally
        forward everything. :func:`filter_message` says why.

    Raises:
        ValueError: For sandbox violations or invalid syntax (caller
            should catch and turn into a 400 / WS error message).
    """
    return filter_message(msg_data, expr_str, explain=False, timestamp_ns=timestamp_ns)[0]


@functools.lru_cache(maxsize=256)
def _checked(expr_str: str):
    return compile_expression(validate_polars_expression(expr_str))


@functools.lru_cache(maxsize=256)
def _expression(expr_str: str, columns: tuple, nan: bool):
    """What a filter's text stands for, and what makes a message's table the one for it. Kept:
    with an ``.is_in()`` of 2,000 values, making it takes 80 times as long as
    using it, and the bridge uses it for every message."""
    schema = dict(columns)
    code = _checked(expr_str)
    expr, needs = make_expression(code, schema, nan=nan)
    if needs.checked_values:
        def evaluate(table):
            actual, required = make_expression(code, schema, nan=nan, table=table)
            return for_expression(table, required.beside).select(actual)
        return evaluate
    used = list(schema) if needs.every or not isinstance(expr, pl.Expr) else expr.meta.root_names()
    if not needs.beside and not any(schema[name].is_integer() for name in used if name in schema):
        return lambda table: table.select(expr)
    kept = [name for name in schema if name in used or name in needs.beside]
    return lambda table: for_expression(table.select(kept), needs.beside).select(expr)


def filter_message(
    msg_data: dict, expr_str: str, explain: bool = True, timestamp_ns: int | None = None,
) -> tuple[bool, str | None]:
    """:func:`evaluate_message_filter`, and why the filter can't be applied to
    this message (None when it can). Without ``explain`` always None: finding
    the reason takes ten times as long as the filter."""
    if not expr_str or not expr_str.strip():
        return True, None  # Empty filter = pass everything

    # Validate AST first — sandbox violations (forbidden names, bad
    # imports, syntax errors) raise ValueError regardless of message
    # contents so the caller can reject the filter outright. We avoid
    # using apply_polars_expression() here because it wraps ALL errors
    # as ValueError, conflating sandbox violations with per-message
    # runtime errors.
    _checked(expr_str)

    row = {} if timestamp_ns is None else {"timestamp_ns": timestamp_ns}
    before = len(row)
    flatten_into(msg_data, row)
    if len(row) == before:  # fail closed
        return False, "its messages have no single values to filter by." if explain else None

    df = pl.DataFrame()
    try:
        df = pl.DataFrame([row])
        nan = any(v != v for v in row.values())
        evaluate = _expression(expr_str, tuple(df.schema.items()), nan)
        result_df = evaluate(df)
    except (Exception, pl.exceptions.PanicException) as e:
        # Polars errors (column not found in this particular message,
        # type mismatch, malformed input) → fail-closed for THIS
        # message. Don't reject the filter — another message on the
        # same topic might have the referenced column.
        return False, _expression_problem(e, df) if explain else None

    if result_df.height == 0 or result_df.width == 0:
        return False, None
    return bool(result_df.to_series(0)[0]), None
