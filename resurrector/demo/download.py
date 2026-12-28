"""Real-data sample bag downloader for `resurrector demo --download`.

Why this exists: the synthetic sample bag (``sample_bag.py``) is fast to
generate and good for smoke tests, but every camera frame is one solid
colour. That makes the dashboard's CLIP-powered semantic frame search return
visually meaningless results — bad demo. This module fetches a real
public-domain robotics dataset so demos and the search GIF actually
look impressive.

Default sample: HKU FAST-LIVO ``hku2`` (Hong Kong University campus walking
sequence with LiDAR + camera + IMU). 844 MB MCAP. License is
CC-BY-NC-4.0 — fine for non-commercial demos with attribution.

Source: https://huggingface.co/datasets/DapengFeng/MCAP
"""

from __future__ import annotations

import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from resurrector.core.paths import resurrector_home, user_path

# Public, CC-BY-NC-4.0 sample. ~844 MB, real urban campus footage with
# people, buildings, and indoor/outdoor scenes — CLIP-friendly content.
DEFAULT_SAMPLE_URL = (
    "https://huggingface.co/datasets/DapengFeng/MCAP/resolve/main/"
    "FAST-LIVO/hku2/hku2_0.mcap?download=true"
)
DEFAULT_SAMPLE_FILENAME = "hku2.mcap"
# Sanity bound for the default sample — refuse anything outrageously off
# (corrupted download, a redirect to an HTML page, etc.). Real file is ~844 MB.
MIN_EXPECTED_SIZE_BYTES = 500_000_000   # 500 MB
MAX_EXPECTED_SIZE_BYTES = 2_000_000_000  # 2 GB

# Every complete MCAP starts and ends with these.
MCAP_MAGIC = b"\x89MCAP0\r\n"

LICENSE_NOTE = (
    "Sample data: HKU FAST-LIVO dataset, CC-BY-NC-4.0\n"
    "  https://huggingface.co/datasets/DapengFeng/MCAP\n"
    "  Non-commercial use only. Attribute as 'HKU FAST-LIVO dataset' in any\n"
    "  public demo, screenshot, or screencast."
)


@dataclass
class DownloadResult:
    """Outcome of a download_sample() call."""
    path: Path
    bytes_downloaded: int
    skipped: bool  # True if file already existed at the target path


def sample_filename(url: str) -> str:
    """What to save the bag at ``url`` as when no path is given."""
    if url == DEFAULT_SAMPLE_URL:
        return DEFAULT_SAMPLE_FILENAME
    name = Path(urllib.parse.unquote(urllib.parse.urlparse(url).path)).name
    return name if name.lower().endswith(".mcap") else "sample.mcap"


def _problem(path: Path, url: str) -> str | None:
    """Why the file at ``path`` isn't the bag ``url`` promises, or None when it is.

    The default sample's size is known; any other bag only has to be a
    complete MCAP."""
    size = path.stat().st_size
    if url == DEFAULT_SAMPLE_URL:
        if MIN_EXPECTED_SIZE_BYTES <= size <= MAX_EXPECTED_SIZE_BYTES:
            return None
        return (
            f"Downloaded file size {size:,} bytes is outside the "
            f"expected range [{MIN_EXPECTED_SIZE_BYTES:,}, "
            f"{MAX_EXPECTED_SIZE_BYTES:,}]. Likely a redirect to an HTML "
            f"page or wrong URL. URL: {url}"
        )
    with open(path, "rb") as f:
        head = f.read(len(MCAP_MAGIC))
        f.seek(max(0, size - len(MCAP_MAGIC)))
        tail = f.read()
    if head != MCAP_MAGIC:
        return (f"{url} isn't an MCAP bag, so it wasn't kept. Check that the link is "
                f"to the file itself, not to a web page about it.")
    if tail != MCAP_MAGIC:
        return f"{url} sent {size:,} bytes, which is only part of a bag. Try again."
    return None


def download_sample(
    target: Path | None = None,
    url: str = DEFAULT_SAMPLE_URL,
    progress_callback=None,
    force: bool = False,
) -> DownloadResult:
    """Fetch a real-data sample MCAP bag for demos.

    Idempotent: if ``target`` already exists and is the right size (for
    another ``url``: is a complete MCAP), returns immediately with
    ``skipped=True``. No re-download.

    Args:
        target: Destination path. Defaults to :func:`sample_filename` in
            ``~/.resurrector/samples`` (``RESURRECTOR_HOME`` moves it).
        url: Source URL. Defaults to the HKU FAST-LIVO hku2 sample.
        progress_callback: Optional callable invoked as ``cb(bytes_so_far,
            total_bytes)`` after each chunk. Use this to wire a Rich progress
            bar. ``total_bytes`` may be 0 if the server doesn't send a
            Content-Length header.
        force: Re-download even if the file already exists at ``target``.

    Returns:
        ``DownloadResult`` with the final path, byte count, and skipped flag.

    Raises:
        urllib.error.URLError: Network / DNS / TLS failure.
        urllib.error.HTTPError: Non-2xx HTTP response.
        ValueError: What came isn't the bag: a redirect to an HTML page, a
            partial download, or a wrong URL. Nothing is kept.
    """
    if target is None:
        target = resurrector_home() / "samples" / sample_filename(url)

    target = user_path(target)
    target.parent.mkdir(parents=True, exist_ok=True)

    # Treat any plausible existing file as "already downloaded"; users who
    # hit a corrupted state can pass force=True or rm it.
    if target.exists() and not force and _problem(target, url) is None:
        return DownloadResult(
            path=target,
            bytes_downloaded=target.stat().st_size,
            skipped=True,
        )

    # Stream to a temp path next to the target, atomic-rename on success
    # so an interrupted download never leaves a half-file at the final path.
    tmp_path = target.with_suffix(target.suffix + ".partial")
    bytes_so_far = 0
    chunk_size = 1024 * 1024  # 1 MB chunks

    try:
        with urllib.request.urlopen(url) as resp:
            # Server may or may not send a Content-Length header
            total_str = resp.headers.get("Content-Length")
            total = int(total_str) if total_str and total_str.isdigit() else 0

            with open(tmp_path, "wb") as out:
                while True:
                    chunk = resp.read(chunk_size)
                    if not chunk:
                        break
                    out.write(chunk)
                    bytes_so_far += len(chunk)
                    if progress_callback is not None:
                        progress_callback(bytes_so_far, total)
    except BaseException:
        # Clean up partial file on any failure (Ctrl+C too) so the next run starts fresh
        tmp_path.unlink(missing_ok=True)
        raise

    # Sanity check before atomic rename — refuse what isn't the bag
    if problem := _problem(tmp_path, url):
        tmp_path.unlink(missing_ok=True)
        raise ValueError(problem)

    tmp_path.replace(target)

    return DownloadResult(
        path=target,
        bytes_downloaded=bytes_so_far,
        skipped=False,
    )
