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
import re
from typing import Any, Iterable, Iterator

import numpy as np
import polars as pl

from resurrector.core.streaming import as_floats, concat_chunks, first_whole, fitting, for_expression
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
    if not 0 < hz < math.inf:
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
    Timestamps must be non-decreasing. Empty chunks are skipped.

    Memory: one chunk and one carried row. Each row is checked for a target
    it is the nearest to, rather than each target for its nearest row: a
    high rate over a long silence has billions of those.
    """
    check_rate(target_hz)
    interval_ns = int(min(max(1e9 / target_hz, 1.0), 2.0**62))
    start = 0
    carry: pl.DataFrame | None = None  # the last row, which a later target can still pick
    carry_taken = False

    for chunk in chunks:
        if chunk.height == 0:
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
#      who want a Polars expression. Sandboxed against arbitrary code
#      execution by parsing through a strict allowlisted namespace.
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
    s = as_floats(s, less=first_whole(s) if op == "derivative" else 0)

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
            deriv[later + 1] = np.diff(x)[later] / (dt[later] / 1e9)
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


# Polars expression sandbox. We allow only a small allowlist of names so
# someone typing into the dashboard textbox can't `__import__('os').system(...)`.
# pl.col(...), pl.lit(...), arithmetic, common methods. Everything else raises.

_SAFE_PL_NAMES = {
    "col", "lit", "when", "concat_str", "min_horizontal", "max_horizontal",
    "sum_horizontal", "mean_horizontal",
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


_WHOLE_OPS = {"Add": "add", "Sub": "sub", "Mult": "mul", "FloorDiv": "floordiv", "Mod": "mod"}


def whole_numbers_dont_wrap(tree):
    """The expression ``tree`` with its arithmetic in 128 bits, for a table from
    :func:`~resurrector.core.streaming.for_expression`. :func:`names_for` has what it calls.

    Polars counts in 32 bits without a sign, so ``x.len() - 5000`` of 2,000
    messages would be 4294964296: ``_wide`` widens what a method returned
    before anything is added to it. What doesn't fit in 128 bits either, a
    product of all messages or a power of 3 or more, is a float. The rest is
    what polars has no Int128 for: a minus sign, the time a window goes by,
    and on 1.33 ``arg_max``.
    """
    import ast

    instead: dict[ast.AST, ast.AST] = {}

    def call(node, name, *args):
        return ast.copy_location(ast.Call(ast.copy_location(ast.Name(name, ast.Load()), node), list(args), []), node)

    def wide(side):
        column = isinstance(side, ast.Call) and isinstance(side.func, ast.Attribute) and side.func.attr == "col"
        return call(side, "_wide", side) if isinstance(side, ast.Call) and not column else side

    # From the leaves up, without recursion: a long sum is a deep tree.
    for node in reversed(list(ast.walk(tree))):
        for name, value in ast.iter_fields(node):
            if isinstance(value, list):
                value[:] = [instead.get(v, v) if isinstance(v, ast.AST) else v for v in value]
            elif value in instead:
                setattr(node, name, instead[value])
        if isinstance(node, ast.BinOp):
            if isinstance(node.op, ast.Pow):
                instead[node] = call(node, "_power", node.left, node.right)
            elif type(node.op).__name__ in _WHOLE_OPS:
                node.left, node.right = wide(node.left), wide(node.right)
        elif isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
            if not isinstance(node.operand, ast.Constant):
                instead[node] = call(node, "_minus", node.operand)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            of, name, given = node.func.value, node.func.attr, [*node.args, *(k.value for k in node.keywords)]
            if name in _WHOLE_OPS.values():
                node.func.value, node.args = wide(of), [wide(a) for a in node.args]
                for keyword in node.keywords:
                    keyword.value = wide(keyword.value)
            elif name == "pow" and len(given) == 1:
                instead[node] = call(node, "_power", of, *given)
            elif name == "neg" and not given:
                instead[node] = call(node, "_minus", of)
            elif name in ("product", "cum_prod"):
                node.func.value = call(of, "_float", of)
            elif name in ("arg_min", "arg_max"):
                node.func.value = call(of, "_ordered", of)
            elif name.endswith("_by") and name.startswith(("rolling_", "interpolate_", "ewm_")):
                if name.startswith("ewm_"):
                    node.func.value = call(of, "_float", of)
                node.args[:1] = [call(a, "_time", a) for a in node.args[:1]]
                for keyword in node.keywords:
                    if keyword.arg == "by":
                        keyword.value = call(keyword.value, "_time", keyword.value)
            elif name.startswith("bitwise_") or name in ("reinterpret", "lower_bound", "upper_bound"):
                node.func.value = call(of, "_own", of)
    return tree


def names_for(schema, own=None) -> dict[str, Any]:
    """What an expression from :func:`whole_numbers_dont_wrap` calls, for a table with
    these columns. ``own``: the types they had before :func:`for_expression`."""
    columns = pl.LazyFrame(schema=schema)

    def whole(side) -> bool:
        if not isinstance(side, pl.Expr):
            return type(side) is int
        return all(t.is_integer() for t in columns.select(side).collect_schema().dtypes())

    def wide(side):
        return side.cast(pl.Int128) if isinstance(side, pl.Expr) and whole(side) else side

    def as_recorded(side):  # what depends on how many bits there are
        name = next((n for n in own or () if side.meta.eq(pl.col(n))), None)
        return side if name is None else side.cast(own[name])

    def narrow(side):
        return side.cast(pl.Int64) if whole(side) else side

    def in_order(values):  # any 64 bits as those of Int64, the lowest first
        return pl.select((values - pl.lit((values.min() or 0) + 2**63, pl.Int128)).cast(pl.Int64)).to_series()

    def power(base, exponent):
        if not (whole(base) and whole(exponent)):
            return base ** exponent
        if type(exponent) is int and 0 <= exponent <= 2:
            return wide(base) ** exponent
        base = base.cast(pl.Float64) if isinstance(base, pl.Expr) else float(base)
        return base ** (exponent.cast(pl.Float64) if isinstance(exponent, pl.Expr) else float(exponent))

    return {
        "_wide": wide, "_power": power,
        "_minus": lambda side: wide(side) * -1 if isinstance(side, pl.Expr) else -side,
        "_float": lambda side: side.cast(pl.Float64) if whole(side) else side,
        "_ordered": lambda side: (side.map_batches(in_order, return_dtype=pl.Int64)
                                  if side.meta.root_names() and whole(side) else side),
        "_own": as_recorded,
        "_time": lambda by: narrow(pl.col(by) if isinstance(by, str) else by),
    }


def _made(code, own, nan: bool = True) -> Any:
    """What the compiled expression stands for on :func:`for_expression` of a table with these columns.
    ``nan``: whether they can hold one; arithmetic can make one either way."""
    columns = for_expression(pl.LazyFrame(schema=own))

    def no_nan(side):
        if not isinstance(side, pl.Expr):
            return side
        if not nan and any(side.meta.eq(pl.col(name)) for name in side.meta.root_names()):
            return side  # a column as it is
        # fill_nan takes numbers only, so the type decides.
        floats = any(t.is_float() for t in columns.select(side).collect_schema().dtypes())
        return side.fill_nan(None) if floats else side

    return eval(code, {"__builtins__": {}, "pl": pl, "_no_nan": no_nan, **names_for(columns.collect_schema(), own)}, {})


def _compiled(expr_str: str):
    """The code of an expression that passed the sandbox. ``ValueError`` if it doesn't."""
    tree = validate_polars_expression(expr_str)
    try:
        return compile(_grouped(nan_matches_nothing(whole_numbers_dont_wrap(tree))), "<expression>", "eval")
    except (MemoryError, RecursionError) as e:  # Python 3.10 goes down the tree with what is left of its stack
        raise ValueError(TOO_DEEP) from e


def validate_polars_expression(expr_str: str):
    """AST-walk a Polars expression string to enforce the sandbox.

    Raises ``ValueError`` for any sandbox violation (forbidden name,
    attribute access on something other than ``pl``, import statement,
    pl.* function not in the allowlist). Returns the parsed AST so
    callers can avoid double-parsing.

    Use this directly when you want to validate a user-supplied
    expression before applying it (e.g. at WS subscribe time, before
    storing the filter). Don't use it as a one-shot check — also call
    ``apply_polars_expression`` against a real DataFrame to catch
    runtime problems (missing columns, type mismatches).
    """
    if not expr_str or not expr_str.strip():
        raise ValueError("expression cannot be empty")

    import ast

    tree = parse_expression(expr_str)
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            if node.id != "pl":
                raise ValueError(
                    f"Disallowed name in expression: {node.id!r}. Write a "
                    f"column as pl.col(\"{node.id}\"); 'pl' is the only name there is."
                )
        if isinstance(node, ast.Attribute):
            # pl.col, pl.col().rolling_mean, etc. — allow attribute walks but
            # check if the leftmost is something other than 'pl'.
            base = node
            while isinstance(base, ast.Attribute):
                base = base.value
            if isinstance(base, ast.Name) and base.id != "pl":
                raise ValueError(
                    f"Attribute access not allowed on: {base.id!r}"
                )
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            raise ValueError("import statements are not allowed")
        if isinstance(node, ast.Call):
            # pl.col(...) and similar — guard top-level pl.<name> calls
            # against the allowlist of "well known polars functions".
            if (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "pl"
                and node.func.attr not in _SAFE_PL_NAMES
            ):
                raise ValueError(
                    f"pl.{node.func.attr} is not in the allowlist: "
                    f"{', '.join('pl.' + n for n in sorted(_SAFE_PL_NAMES))}. "
                    f"Methods chained on pl.col(...) all work, like pl.col(\"x\").mean()."
                )
    return tree


def apply_polars_expression(
    df: pl.DataFrame, expr_str: str, alias: str | None = None,
) -> pl.Series:
    """Evaluate a user-supplied Polars expression and return the result Series.

    The expression runs in a strict namespace exposing only ``pl`` (with
    a name allowlist) — no builtins, no module access. Examples:

    .. code-block:: python

        apply_polars_expression(df, 'pl.col("x") * 2')
        apply_polars_expression(df, 'pl.col("x").rolling_mean(10)')
        apply_polars_expression(df, '(pl.col("x").pow(2) + pl.col("y").pow(2)).sqrt()')

    NaN matches no comparison: ``pl.col("x") > 0.9`` is null for it, and
    ``pl.col("x").is_nan()`` finds it. Whole numbers are worked out in 128
    bits, and the result has that type when 64 don't hold it.

    Raises ``ValueError`` if the expression uses a forbidden name or the
    Polars evaluation fails. Never raises raw ``SyntaxError`` /
    ``AttributeError`` — those are wrapped so the API can return clean
    400 responses.
    """
    code = _compiled(expr_str)

    try:
        table = for_expression(df.lazy())  # the columns that the expression doesn't use are left as they are
        result_df = table.select(_made(code, df.schema)).collect()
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


_checked = functools.lru_cache(maxsize=256)(_compiled)


@functools.lru_cache(maxsize=256)
def _expression(expr_str: str, columns: tuple, nan: bool) -> tuple[Any, pl.Expr | None]:
    """What a filter's text stands for, and the columns to widen for it. Kept:
    with an ``.is_in()`` of 2,000 values, making it takes 80 times as long as
    using it, and the bridge uses it for every message."""
    schema = dict(columns)
    expr = _made(_checked(expr_str), schema, nan)
    used = expr.meta.root_names() if isinstance(expr, pl.Expr) else []
    every = any(name == "*" or name.startswith("^") for name in used)
    whole = [name for name, t in schema.items() if t.is_integer() and (every or name in used)]
    return expr, pl.col(whole).cast(pl.Int128) if whole else None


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
        expr, whole = _expression(expr_str, tuple(df.schema.items()), nan)
        result_df = (df if whole is None else df.with_columns(whole)).select(expr)
    except (Exception, pl.exceptions.PanicException) as e:
        # Polars errors (column not found in this particular message,
        # type mismatch, malformed input) → fail-closed for THIS
        # message. Don't reject the filter — another message on the
        # same topic might have the referenced column.
        return False, _expression_problem(e, df) if explain else None

    if result_df.height == 0 or result_df.width == 0:
        return False, None
    return bool(result_df.to_series(0)[0]), None
