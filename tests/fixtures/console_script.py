"""A ``resurrector`` console script shaped like the one pip writes, for tests."""

from __future__ import annotations

import sys
from pathlib import Path


def write_console_script(folder: Path) -> Path:
    """``folder/resurrector``, an executable script that runs the CLI with this interpreter."""
    folder.mkdir(parents=True, exist_ok=True)
    script = folder / "resurrector"
    script.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        "from resurrector.cli.main import app\n"
        "sys.exit(app())\n"
    )
    script.chmod(0o755)
    return script
