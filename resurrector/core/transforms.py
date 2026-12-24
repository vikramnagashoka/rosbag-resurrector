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
import math
import re
from typing import Any, Iterable, Iterator

import numpy as np
import polars as pl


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

    timestamps = df[timestamp_col].to_numpy()
    start = timestamps[0]
    end = timestamps[-1]
    interval_ns = int(1e9 / target_hz)

    target_times = np.arange(start, end + 1, interval_ns)  # the last sample can be a target too
    indices = np.searchsorted(timestamps, target_times)
    indices = np.clip(indices, 0, len(timestamps) - 1)

    # Check if previous index is closer
    for i in range(len(indices)):
        idx = indices[i]
        if idx > 0:
            d1 = abs(timestamps[idx] - target_times[i])
            d2 = abs(timestamps[idx - 1] - target_times[i])
            if d2 < d1:
                indices[i] = idx - 1

    # Remove duplicates while preserving order
    unique_indices = list(dict.fromkeys(indices.tolist()))
    return df[unique_indices]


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
    or drop samples. Memory: one chunk plus at most two carried rows.

    A target is resolved once a strictly later timestamp has arrived, so
    its right neighbour is known; one equal to the stream's last timestamp,
    at the end. Timestamps must be non-decreasing, as for
    :func:`downsample_temporal`.

    Empty chunks are skipped. If no row is selected, one empty frame
    with the input schema is yielded, so a writer still creates its file.
    """
    check_rate(target_hz)
    interval_ns = int(1e9 / target_hz)
    start: int | None = None
    next_k = 0  # grid index of the first unresolved target
    carry: pl.DataFrame | None = None
    carry_index = np.empty(0, dtype=np.int64)
    rows_seen = 0
    last_emitted = -1
    empty: pl.DataFrame | None = None
    emitted_any = False

    for chunk in chunks:
        if chunk.height == 0:
            continue
        if empty is None:
            empty = chunk.clear()
        chunk_ts = chunk[timestamp_col].to_numpy()
        if start is None:
            start = int(chunk_ts[0])
        chunk_index = np.arange(rows_seen, rows_seen + chunk.height, dtype=np.int64)
        rows_seen += chunk.height

        if carry is None:
            work, ts, index = chunk, chunk_ts, chunk_index
        else:
            # A column that starts partway through the stream is null in the
            # carried rows, which take the chunk's dtypes where they differ.
            work = pl.concat(
                [carry, chunk],
                how="vertical" if carry.schema == chunk.schema else "diagonal_relaxed",
            )
            ts = np.concatenate([carry[timestamp_col].to_numpy(), chunk_ts])
            index = np.concatenate([carry_index, chunk_index])

        newest = int(ts[-1])
        resolvable = -(-(newest - start) // interval_ns)  # targets < newest
        if resolvable > next_k:
            targets = start + np.arange(next_k, resolvable, dtype=np.int64) * interval_ns
            idx = np.searchsorted(ts, targets)
            d_at = np.abs(ts[idx] - targets)
            d_before = np.abs(ts[np.maximum(idx - 1, 0)] - targets)
            picks = np.where((idx > 0) & (d_before < d_at), idx - 1, idx)
            # Picks never move backwards, so dedup is "newer than the last".
            picked = index[picks]
            fresh = picked > np.concatenate(([last_emitted], picked[:-1]))
            last_emitted = max(last_emitted, int(picked[-1]))
            next_k = resolvable
            if fresh.any():
                emitted_any = True
                yield work[picks[fresh]]

        # Keep what an unresolved target (>= newest) can still pick: the
        # first row of the trailing run at ``newest`` (where searchsorted
        # lands for a target equal to it) and the last row (left
        # neighbour of the next chunk's first row).
        run_start = int(np.searchsorted(ts, newest))
        keep = [run_start] if run_start == len(ts) - 1 else [run_start, len(ts) - 1]
        carry = work[keep]
        carry_index = index[keep]

    if carry is None:
        return
    if (newest - start) % interval_ns == 0 and carry_index[0] > last_emitted:
        yield carry[:1]
    elif not emitted_any:
        yield empty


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


_TRANSFORM_OPS = {
    "derivative",
    "integral",
    "moving_average",
    "low_pass",
    "scale",
    "abs",
    "shift",
}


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
    there.
    """
    if op not in _TRANSFORM_OPS:
        raise ValueError(
            f"Unknown transform op: {op!r}. Supported: {sorted(_TRANSFORM_OPS)}"
        )
    if column not in df.columns:
        raise ValueError(f"Column not in frame: {column!r}")

    s = df.get_column(column).cast(pl.Float64, strict=False)

    if op == "abs":
        return s.abs().alias(f"abs({column})")
    if op == "scale":
        factor = float(params.get("factor", 1.0))
        return (s * factor).alias(f"{column}*{factor}")
    if op == "shift":
        periods = int(params.get("periods", 1))
        return s.shift(periods).alias(f"shift({column},{periods})")
    if op == "moving_average":
        window = max(1, int(params.get("window", 5)))
        return s.rolling_mean(window).alias(f"ma({column},{window})")
    if op == "low_pass":
        alpha = float(params.get("alpha", 0.1))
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
            with np.errstate(invalid="ignore"):  # inf - inf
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

    try:
        tree = ast.parse(expr_str, mode="eval")
    except SyntaxError as e:
        raise ValueError(f"not a valid expression: {e.msg}") from e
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

    Raises ``ValueError`` if the expression uses a forbidden name or the
    Polars evaluation fails. Never raises raw ``SyntaxError`` /
    ``AttributeError`` — those are wrapped so the API can return clean
    400 responses.
    """
    tree = validate_polars_expression(expr_str)

    # Evaluate in a namespace that exposes only ``pl``.
    safe_globals = {"__builtins__": {}, "pl": pl}
    try:
        expr = eval(compile(tree, "<expression>", "eval"), safe_globals, {})
        result_df = df.select(expr)
    except Exception as e:  # noqa: BLE001
        raise ValueError(f"expression error: {_expression_problem(e, df)}") from e

    if result_df.width != 1:
        raise ValueError(
            f"expression must produce a single column; got {result_df.width}. "
            f"Name one with pl.col(\"...\")."
        )
    series = result_df.to_series(0)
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
    # The first line says what; the rest repeats the expression.
    return text.strip().split("\n")[0] or type(e).__name__


def _flatten_for_filter(d: dict, out: dict, prefix: str = "") -> None:
    """Flatten a nested message dict for filter evaluation.

    Matches the dot-notation convention used by ``BagFrame.iter_chunks()``
    so a filter expression like ``pl.col("linear_acceleration.x")`` works
    against both streamed DataFrames and per-message filter contexts.
    """
    for key, value in d.items():
        if key.startswith("_"):
            continue
        full_key = f"{prefix}{key}" if not prefix else f"{prefix}.{key}"
        if isinstance(value, dict):
            _flatten_for_filter(value, out, full_key)
        elif isinstance(value, (int, float, bool, str)) or value is None:
            out[full_key] = value
        # Lists / arrays are skipped at the per-message level — filters
        # operating on them are rare and would need a different codepath.


def evaluate_message_filter(msg_data: dict, expr_str: str) -> bool:
    """Apply a Polars-expression filter to a single message dict.

    Used by the bridge's per-message filtering path: the WS subscribe
    payload can include a per-topic filter expression; the server runs
    it for each message and drops messages where the result is False.

    The expression evaluates in the same sandbox as
    :func:`apply_polars_expression` (AST allowlist, no builtins). The
    message dict is flattened with dot notation
    (``linear_acceleration.x`` etc.) so column references match
    what users see in the dashboard's transform editor.

    Args:
        msg_data: The decoded message body (``Message.data``).
        expr_str: A Polars expression that produces a boolean. e.g.
            ``"pl.col('linear_acceleration.x').abs() > 5"``.

    Returns:
        True if the message passes the filter, False otherwise.
        Filters that error (missing column, type mismatch) return False
        — fail-closed so a malformed expression doesn't accidentally
        forward everything.

    Raises:
        ValueError: For sandbox violations or invalid syntax (caller
            should catch and turn into a 400 / WS error message).
    """
    if not expr_str or not expr_str.strip():
        return True  # Empty filter = pass everything

    # Validate AST first — sandbox violations (forbidden names, bad
    # imports, syntax errors) raise ValueError regardless of message
    # contents so the caller can reject the filter outright. We avoid
    # using apply_polars_expression() here because it wraps ALL errors
    # as ValueError, conflating sandbox violations with per-message
    # runtime errors.
    tree = validate_polars_expression(expr_str)

    flat: dict = {}
    _flatten_for_filter(msg_data, flat)
    if not flat:
        return False  # No fields to filter on; fail closed

    safe_globals = {"__builtins__": {}, "pl": pl}
    try:
        df = pl.DataFrame([flat])
        expr = eval(compile(tree, "<filter>", "eval"), safe_globals, {})
        result_df = df.select(expr)
    except Exception:
        # Polars errors (column not found in this particular message,
        # type mismatch, malformed input) → fail-closed for THIS
        # message. Don't reject the filter — another message on the
        # same topic might have the referenced column.
        return False

    if result_df.height == 0 or result_df.width == 0:
        return False
    val = result_df.to_series(0)[0]
    if val is None:
        return False
    return bool(val)
