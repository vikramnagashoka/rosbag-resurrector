"""Print the glibc version a PyInstaller folder needs, e.g. ``2.35``.

    python3 packaging/ubuntu/libc_needed.py dist/ubuntu/resurrector

build_deb.sh writes it into the package's dependency on libc6, so dpkg
refuses a machine whose glibc is too old instead of installing a command
that can't start. The version comes from every library in the folder, not
only the executable: the build machine's own (libstdc++) usually need the
newest one. Uses objdump, which PyInstaller needs on Linux too.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path


def versions(objdump: str) -> set[tuple[int, int]]:
    """The glibc versions in ``objdump -p`` output (its "Version References")."""
    found = {(int(a), int(b)) for a, b in re.findall(r"\bGLIBC_(\d+)\.(\d+)", objdump)}
    if "GLIBC_ABI_DT_RELR" in objdump:  # packed relocations, which glibc 2.36 introduced
        found.add((2, 36))
    return found


def _is_elf(path: Path) -> bool:
    if path.is_symlink() or not path.is_file():
        return False
    with path.open("rb") as f:
        return f.read(4) == b"\x7fELF"


def libc_needed(folder: Path) -> tuple[int, int]:
    found: set[tuple[int, int]] = set()
    for path in folder.rglob("*"):
        if _is_elf(path):
            found |= versions(subprocess.run(["objdump", "-p", str(path)], check=True, capture_output=True,
                                             text=True).stdout)
    if not found:
        raise SystemExit(f"Error: no Linux program or library in {folder} names a glibc version.")
    return max(found)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    print("%d.%d" % libc_needed(Path(sys.argv[1])))
