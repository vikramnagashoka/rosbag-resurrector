"""Pixels of ``sensor_msgs`` image messages as NumPy arrays.

One set of rules for every consumer (``iter_images``, frame and video
export, semantic search, reports, the dashboard, the agent tools, LeRobot):

- Colour is always RGB or RGBA, whatever order the camera recorded. An
  OpenCV type name (``8UC3``) doesn't say the order: those keep the recorded one.
- A row is ``step`` bytes long, so padded rows don't shear the image.
- Values keep their type: depth in millimetres (``16UC1``) stays uint16, in
  metres (``32FC1``) stays float32. :func:`to_display` makes an 8-bit
  picture of any of them.
- An encoding that can't be read raises
  :class:`~resurrector.core.exceptions.UnsupportedImageEncodingError`; a
  damaged frame in a readable one is None. Callers can tell "this camera
  can't be read" from "this frame is broken", and neither looks like an
  empty topic.
"""

from __future__ import annotations

import io
import re
import struct

import numpy as np

from resurrector.core.exceptions import UnsupportedImageEncodingError

# name -> (dtype, channels, order that makes it RGB)
_PLAIN: dict[str, tuple[str, int, list[int] | None]] = {
    "mono8": ("u1", 1, None), "mono16": ("u2", 1, None),
    "rgb8": ("u1", 3, None), "rgb16": ("u2", 3, None),
    "bgr8": ("u1", 3, [2, 1, 0]), "bgr16": ("u2", 3, [2, 1, 0]),
    "rgba8": ("u1", 4, None), "rgba16": ("u2", 4, None),
    "bgra8": ("u1", 4, [2, 1, 0, 3]), "bgra16": ("u2", 4, [2, 1, 0, 3]),
}
# OpenCV type names (16UC1, 32FC1): the values as recorded, channel order unknown.
_OPENCV = re.compile(r"(8U|8S|16U|16S|32S|32F|64F)C([1-4])$")
_OPENCV_DTYPE = {"8U": "u1", "8S": "i1", "16U": "u2", "16S": "i2", "32S": "i4", "32F": "f4", "64F": "f8"}
_BAYER = re.compile(r"bayer_(rggb|bggr|gbrg|grbg)(8|16)$")
# Where U, Y0, V, Y1 sit in each four-byte pair of pixels.
_YUV422 = {
    "yuv422": (0, 1, 2, 3), "uyvy": (0, 1, 2, 3),
    "yuv422_yuy2": (1, 0, 3, 2), "yuyv": (1, 0, 3, 2),
}

READABLE_ENCODINGS = (
    "rgb8, bgr8, rgba8, bgra8 and their 16-bit forms, mono8, mono16, 8UC1 to 64FC4 (16UC1 and 32FC1 depth "
    "included), bayer_*8, bayer_*16, yuv422 and yuv422_yuy2"
)
_PNG_MAGIC = b"\x89PNG"
# As a format names it, or its encoder (ffmpeg_image_transport): h264, H.265, hevc_nvenc, libx264, libsvtav1.
_VIDEO = re.compile(r"[hx]\.?26[1-6]|hevc|\bavc|av1|vp[89]|mpeg-?[124]", re.IGNORECASE)


def readable_encoding(encoding: str) -> bool:
    """Whether :func:`decode_raw` reads ``encoding``."""
    return bool(encoding in _PLAIN or encoding in _YUV422 or _OPENCV.match(encoding) or _BAYER.match(encoding))


def decode_raw(
    pixels: bytes | memoryview, encoding: str, height: int, width: int, step: int = 0, big_endian: bool = False,
    topic: str | None = None,
) -> np.ndarray | None:
    """A raw image's pixels as HxW or HxWxC; None when there are fewer bytes than the size needs."""
    bayer = _BAYER.match(encoding)
    if encoding in _PLAIN:
        dtype, channels, order = _PLAIN[encoding]
    elif bayer:
        dtype, channels, order = ("u1" if bayer[2] == "8" else "u2"), 1, None
    elif encoding in _YUV422:
        dtype, channels, order = "u1", 2, None
    elif m := _OPENCV.match(encoding):
        dtype, channels, order = _OPENCV_DTYPE[m[1]], int(m[2]), None
    else:
        raise UnsupportedImageEncodingError(topic, encoding, READABLE_ENCODINGS)

    dt = np.dtype(dtype).newbyteorder(">" if big_endian else "<")
    row = width * channels * dt.itemsize
    step = step or row
    if not height or not width or step < row or len(pixels) < step * (height - 1) + row:
        return None
    arr = np.ndarray((height, width, channels), dt, pixels, strides=(step, channels * dt.itemsize, dt.itemsize))
    if bayer:
        return _demosaic(arr[..., 0].astype(dt.newbyteorder("="), copy=False), bayer[1])
    if encoding in _YUV422:
        return _yuv422_to_rgb(arr.reshape(height, width * 2) if step == row else np.ascontiguousarray(arr).reshape(
            height, width * 2), _YUV422[encoding])
    if order is not None:
        arr = arr[..., order]
    if channels == 1:
        arr = arr[..., 0]
    # Callers hand these to Pillow, OpenCV and torch, which want packed, native-endian memory.
    return np.ascontiguousarray(arr, dtype=dt.newbyteorder("="))


def decode_compressed(data: bytes, fmt: str, topic: str | None = None) -> np.ndarray | None:
    """A CompressedImage's bytes (JPEG, PNG, compressedDepth) as an array; None when damaged.

    Raises UnsupportedImageEncodingError for a video codec, whose frames
    aren't pictures of their own."""
    from PIL import Image

    scale = None
    if "compresseddepth" in fmt.lower():
        # compressed_depth_image_transport: int32 format, float32 a, float32 b, then a PNG.
        if len(data) < 12:
            return None
        _, a, b = struct.unpack_from("<iff", data)
        data = data[12:]
        if not data.startswith(_PNG_MAGIC):
            raise UnsupportedImageEncodingError(topic, fmt, "compressedDepth with PNG data")
        scale = (a, b) if fmt.strip().upper().startswith("32FC1") else None
    try:
        img = Image.open(io.BytesIO(data))
        if img.mode not in ("1", "L", "LA", "RGB", "RGBA") and not img.mode.startswith(("I", "F")):
            img = img.convert("RGB")  # palette, CMYK, YCbCr: the numbers alone aren't colours
        arr = np.array(img)
    except Exception:
        if _VIDEO.search(fmt):
            raise UnsupportedImageEncodingError(
                topic, fmt, "JPEG and PNG pictures, compressedDepth and raw images", video=True) from None
        return None
    if arr.dtype == np.int32 and arr.min(initial=0) >= 0 and arr.max(initial=0) <= 65535:
        arr = arr.astype(np.uint16)  # some Pillow versions open a 16-bit PNG as 32-bit
    if scale is not None:
        raw = arr.astype(np.float32)
        with np.errstate(divide="ignore", invalid="ignore"):
            arr = np.where(raw > 0, scale[0] / (raw - scale[1]), np.nan).astype(np.float32)
    return arr


def _shown(arr: np.ndarray) -> np.ndarray:
    """The channels a picture shows: gray, or red, green and blue. Not alpha,
    and not the second one of two."""
    return arr if arr.ndim == 2 else arr[..., 0] if arr.shape[2] <= 2 else arr[..., :3]


def value_range(arr: np.ndarray) -> tuple[float, float] | None:
    """Smallest and largest real reading in the picture (finite, not 0: depth cameras send 0 for none), or None."""
    arr = _shown(arr)
    ok = arr[np.isfinite(arr) & (arr != 0)]
    return (float(ok.min()), float(ok.max())) if ok.size else None


def to_display(arr: np.ndarray, limits: tuple[float, float] | None = None) -> np.ndarray:
    """An 8-bit gray or RGB picture of a decoded frame.

    8-bit frames keep their values (alpha is dropped), and 16-bit colour the
    upper 8 of its 16 bits, or of 12 when no value needs more. Anything else
    is scaled from ``limits`` (default: this frame's own range) to 1-255 (128
    where they are one value), with 0 for pixels that have no reading; pass the same ``limits`` for every
    frame of a recording, or the same scene is brighter in one than in the next.
    """
    arr = _shown(arr)
    if arr.dtype == np.bool_:
        return np.ascontiguousarray(arr.astype(np.uint8) * 255)
    if arr.ndim == 3 and arr.dtype == np.uint16:
        # Stretched to its range, the colours would change. 10- and 12-bit
        # cameras leave the upper bits empty.
        high = limits[1] if limits else arr.max(initial=0)
        arr = (arr >> (8 if high > 4095 else 4)).astype(np.uint8)
    if arr.dtype == np.uint8:
        return np.ascontiguousarray(arr)
    limits = limits or value_range(arr)
    if limits is None:
        return np.zeros(arr.shape, np.uint8)
    lo, hi = limits
    v = arr.astype(np.float64)
    ok = np.isfinite(v) & (v != 0)
    out = np.zeros(arr.shape, np.uint8)
    if hi > lo:
        out[ok] = np.clip(1 + (v[ok] - lo) / (hi - lo) * 254, 1, 255).astype(np.uint8)
    else:
        out[ok] = 128
    return out


def to_png(arr: np.ndarray, limits: tuple[float, float] | None = None) -> np.ndarray:
    """``arr`` in the closest form a PNG holds: 16-bit gray for depth and mono16, else
    8-bit, as :func:`to_display` makes it with ``limits``.

    Float depth in metres becomes 16-bit millimetres, the ROS convention
    for integer depth (REP 118); 0 means no reading.
    """
    if arr.ndim == 3 and arr.shape[2] == 4 and arr.dtype == np.uint8:
        return arr
    if arr.ndim == 2 and arr.dtype == np.uint16:
        return arr
    if arr.ndim == 2 and arr.dtype.kind == "f":
        mm = np.where(np.isfinite(arr), arr * 1000.0, 0)
        return np.clip(np.rint(mm), 0, 65535).astype(np.uint16)
    return to_display(arr, limits)


def _demosaic(raw: np.ndarray, pattern: str) -> np.ndarray:
    """Bilinear colour from a Bayer mosaic. ``pattern`` is ROS's: the top-left 2x2, row by row."""
    h, w = raw.shape
    out = np.empty((h, w, 3), raw.dtype)
    kernels = {"g": ((0, 1, 0), (1, 4, 1), (0, 1, 0)), "rb": ((1, 2, 1), (2, 4, 2), (1, 2, 1))}
    for c, name in enumerate("rgb"):
        plane = np.zeros((h, w), np.float32)
        have = np.zeros((h, w), np.float32)
        for i, p in enumerate(pattern):
            if p == name:
                plane[i // 2::2, i % 2::2] = raw[i // 2::2, i % 2::2]
                have[i // 2::2, i % 2::2] = 1
        k = kernels["g" if name == "g" else "rb"]
        # Dividing by the weight actually present makes the edges right too.
        out[..., c] = np.rint(_filter3(plane, k) / np.maximum(_filter3(have, k), 1)).astype(raw.dtype)
    return out


def _filter3(a: np.ndarray, k: tuple) -> np.ndarray:
    p = np.pad(a, 1)
    h, w = a.shape
    return sum(k[i][j] * p[i:i + h, j:j + w] for i in range(3) for j in range(3) if k[i][j])


def _yuv422_to_rgb(row: np.ndarray, at: tuple[int, int, int, int]) -> np.ndarray:
    """BT.601 limited range, as OpenCV converts these. ``row`` is HxW*2 bytes."""
    h, w = row.shape[0], row.shape[1] // 2
    even = row[:, : w // 2 * 4].reshape(h, w // 2, 4).astype(np.float32)
    u, y0, v, y1 = (even[..., i] for i in at)
    y = np.stack([y0, y1], axis=-1).reshape(h, -1)
    u, v = (np.repeat(x, 2, axis=1) - 128 for x in (u, v))
    y = 1.164 * (y - 16)
    rgb = np.stack([y + 1.596 * v, y - 0.392 * u - 0.813 * v, y + 2.017 * u], axis=-1)
    return np.clip(np.rint(rgb), 0, 255).astype(np.uint8)
