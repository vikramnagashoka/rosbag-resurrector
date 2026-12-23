"""Print the glibc version a PyInstaller executable needs, e.g. ``2.35``.

    python packaging/ubuntu/libc_needed.py dist/ubuntu/resurrector

build_deb.sh writes it into the package's dependency on libc6, so dpkg
refuses a machine whose glibc is too old instead of installing a command
that can't start. The version comes from every library packed inside the
executable, not only the executable itself: the libraries of the build
machine (libpython, libstdc++) usually need the newest one.

Needs PyInstaller (to read the archive) and objdump, which PyInstaller
itself needs on Linux.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
from pathlib import Path


def versions(objdump: str) -> set[tuple[int, int]]:
    """The glibc versions in ``objdump -p`` output (its "Version References")."""
    found = {(int(a), int(b)) for a, b in re.findall(r"\bGLIBC_(\d+)\.(\d+)", objdump)}
    if "GLIBC_ABI_DT_RELR" in objdump:  # packed relocations, which glibc 2.36 introduced
        found.add((2, 36))
    return found


def _objdump(path: Path) -> str:
    return subprocess.run(["objdump", "-p", str(path)], check=True, capture_output=True, text=True).stdout


def libc_needed(exe: Path) -> tuple[int, int]:
    from PyInstaller.archive.readers import CArchiveReader

    found = versions(_objdump(exe))
    archive = CArchiveReader(str(exe))
    with tempfile.TemporaryDirectory() as tmp:
        lib = Path(tmp) / "lib"
        for name, entry in archive.toc.items():
            if entry[-1] not in ("b", "x"):  # packed as a library or as a data file
                continue
            data = archive.extract(name)
            if data[:4] == b"\x7fELF":
                lib.write_bytes(data)
                found |= versions(_objdump(lib))
    if not found:
        raise SystemExit(f"Error: {exe} names no glibc version; is it a Linux executable?")
    return max(found)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    print("%d.%d" % libc_needed(Path(sys.argv[1])))
