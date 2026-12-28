"""Guards on what PyPI and installers see: pyproject.toml, README.md and
the native packages built from packaging/.

These read the source files, not installed metadata, so a regression
shows up in the default suite before a release is built:

- Dependency specs must resolve without warnings. Typer dropped its
  ``all`` extra once rich + shellingham became default dependencies, and
  uv warns about the missing extra on every install.
- The license must be a PEP 639 SPDX expression. setuptools deprecated
  the TOML-table form and ``License ::`` classifiers (builds stop
  working after 2027-02-18).
- README.md is the PyPI project page, and PyPI has no repo checkout
  behind it, so a path-relative link like ``[x](ARCHITECTURE.md)`` 404s
  there. Only absolute URLs and in-page ``#anchors`` are allowed.
- The .deb and .dmg built from packaging/ must carry the same license
  and version as the wheel.
- ``resurrector.__version__`` (what ``--version`` and the frozen app
  report) must match pyproject's version.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from packaging.requirements import Requirement

if sys.version_info >= (3, 11):
    import tomllib
else:  # pytest depends on tomli below 3.11, so it is always importable here.
    import tomli as tomllib

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def pyproject() -> dict:
    with open(REPO_ROOT / "pyproject.toml", "rb") as f:
        return tomllib.load(f)


def _requirement(specs: list[str], name: str) -> Requirement:
    matches = [r for r in map(Requirement, specs) if r.name == name]
    assert len(matches) == 1, f"expected one {name!r} requirement, got {matches}"
    return matches[0]


def test_typer_requirement_needs_no_extra(pyproject):
    typer = _requirement(pyproject["project"]["dependencies"], "typer")
    assert typer.extras == set(), (
        f"{typer} names an extra; typer removed 'all' in 0.12.0, when rich + "
        "shellingham became default dependencies, so uv warns on install"
    )
    # 0.11.1 is the last release with the extra; rich/shellingham lived only there.
    assert not typer.specifier.contains("0.11.1")


@pytest.mark.parametrize("name, too_old, oldest, breaks", [
    ("polars", "1.32.3", "1.33.0", "find_events can't compare a mode with a list of texts"),
    ("duckdb", "1.2.1", "1.2.2", "scanning a bag again fails on its primary key"),
    ("mcap", "1.3.1", "1.4.0", "a file whose chunks have no message index reads as empty"),
    ("typer", "0.17.0", "0.18.0", "--help runs its examples together"),
    ("pyarrow", "15.0.2", "16.0.0", "a text column whose type changes can't be written"),
])
def test_minimums_are_versions_that_work(pyproject, name, too_old, oldest, breaks):
    """Would have caught: minimums nobody had installed. pip keeps an older
    release that satisfies them, and 446 tests failed on the oldest set."""
    requirement = _requirement(pyproject["project"]["dependencies"], name)
    assert not requirement.specifier.contains(too_old), breaks
    assert requirement.specifier.contains(oldest)


def test_yaml_contracts_need_no_extra_and_watch_still_installs(pyproject):
    """Would have caught: `contract init`, which writes YAML by default, failing on a plain install;
    and `pip install 'rosbag-resurrector[watch]'` pulling in a package nothing imports."""
    _requirement(pyproject["project"]["dependencies"], "pyyaml")
    assert pyproject["project"]["optional-dependencies"]["watch"] == []


def test_dunder_version_matches_pyproject(pyproject):
    """Would catch: a release bump that edits one of the two, so the wheel
    says 0.8.6 and `resurrector --version` says 0.8.5."""
    source = (REPO_ROOT / "resurrector" / "__init__.py").read_text()
    match = re.search(r'^__version__ = "([^"]+)"$', source, re.MULTILINE)
    assert match, "resurrector/__init__.py has no __version__ line"
    assert match.group(1) == pyproject["project"]["version"]


def test_license_is_spdx_expression(pyproject):
    project = pyproject["project"]
    assert project["license"] == "MIT", "use a PEP 639 SPDX string, not a table"
    for pattern in project["license-files"]:
        assert list(REPO_ROOT.glob(pattern)), f"license-files {pattern!r} matches nothing"
    license_classifiers = [c for c in project["classifiers"] if c.startswith("License ::")]
    assert license_classifiers == [], (
        "License classifiers are deprecated alongside an SPDX license expression"
    )


def test_build_backend_supports_pep639(pyproject):
    setuptools = _requirement(pyproject["build-system"]["requires"], "setuptools")
    # setuptools < 77 rejects a string `project.license` outright.
    assert not setuptools.specifier.contains("76.1.0")
    # 77.0.0-77.0.2 were the first PEP 639 releases; 77.0.3 fixed their
    # license-file glob errors and the opaque ImportError on packaging<24.2.
    assert not setuptools.specifier.contains("77.0.2")
    assert setuptools.specifier.contains("77.0.3")


_FENCED_BLOCK = re.compile(r"^(```|~~~).*?^\1", re.MULTILINE | re.DOTALL)
_CODE_SPAN = re.compile(r"`[^`\n]*`")
_LINK_TARGETS = (
    re.compile(r"\]\(\s*<?([^)\s>]+)"),                    # [text](target), ![alt](target)
    re.compile(r"^ {0,3}\[[^\]]+\]:\s*<?([^\s>]+)", re.M),  # [ref]: target
    re.compile(r"""\b(?:href|src)\s*=\s*["']([^"']+)""", re.I),  # raw HTML
)
_ALLOWED = re.compile(r"^(https?://|mailto:|#)")


def _readme_link_targets() -> list[str]:
    text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    text = _CODE_SPAN.sub("", _FENCED_BLOCK.sub("", text))
    return [m for pattern in _LINK_TARGETS for m in pattern.findall(text)]


def test_readme_link_scanner_sees_links():
    # Sanity floor so a broken regex can't make the next test vacuous. The
    # README has a dozen https links (badges, releases, docs); a regex that
    # stopped matching inline links would see none of them.
    https_links = [t for t in _readme_link_targets() if t.startswith("https://")]
    assert len(https_links) >= 5, https_links


def test_readme_has_no_path_relative_links():
    relative = [t for t in _readme_link_targets() if not _ALLOWED.match(t)]
    assert relative == [], (
        "README.md is rendered on PyPI, where path-relative links 404. Use "
        "https://github.com/vikramnagashoka/rosbag-resurrector/blob/main/<path> "
        f"(or /tree/main/<dir> for directories). Offending targets: {relative}"
    )


def test_cli_help_renders_with_rich_markdown_mode():
    """`--help` still goes through Rich with rich_markup_mode="markdown".

    rich is a direct dependency, so dropping typer's extra must not
    change this. Markdown mode is what keeps pip-extra brackets like
    ``[all-exports]`` from being parsed as Rich markup and stripped.
    """
    from typer.testing import CliRunner

    from resurrector.cli.main import app

    result = CliRunner().invoke(app, ["export", "--help"])
    assert result.exit_code == 0, result.output
    # Typer forces ANSI styling under GITHUB_ACTIONS; compare plain text.
    plain = re.sub(r"\x1b\[[0-9;]*m", "", result.output)
    assert "╭─ Options" in plain  # Rich panel; plain Click prints "Options:"
    assert "[all-exports]" in plain


def test_readme_names_the_pythons_the_package_is_tested_on(pyproject):
    """Would have caught: "Requires Python 3.10+", read on a Python too new for h5py's wheels."""
    minors = [int(c.rpartition("3.")[2]) for c in pyproject["project"]["classifiers"] if "Python :: 3." in c]
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert f"Requires Python 3.{min(minors)} to 3.{max(minors)} " in readme


def test_readme_example_count_matches_examples_dir():
    text = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    claims = [
        int(n)
        for pattern in (
            r"\b(\d+) standalone exploration scripts\b",
            r"\ball (\d+) exit 0\b",
        )
        for n in re.findall(pattern, text)
    ]
    assert claims, (
        "README no longer states how many example scripts there are; "
        "update or delete this test"
    )
    actual = len(list((REPO_ROOT / "examples").glob("[0-9][0-9]_*.py")))
    assert claims == [actual] * len(claims), (
        f"README claims {claims} example scripts; examples/ has {actual} "
        "numbered scripts"
    )


def test_packaging_has_no_proprietary_license():
    hits = [
        f"{path.relative_to(REPO_ROOT)}:{lineno}"
        for path in sorted((REPO_ROOT / "packaging").rglob("*"))
        if path.is_file()
        for lineno, line in enumerate(
            path.read_text(encoding="utf-8", errors="replace").splitlines(), 1
        )
        if "proprietary" in line.lower()
    ]
    assert hits == [], f"the project is MIT-licensed; found 'Proprietary' at {hits}"


def test_deb_license_matches_pyproject(pyproject):
    script = (REPO_ROOT / "packaging" / "ubuntu" / "build_deb.sh").read_text()
    licenses = re.findall(r"--license\s+[\"']?([^\"'\s]+)", script)
    assert licenses == [pyproject["project"]["license"]]


def test_deb_description_names_what_it_leaves_out():
    """The build has no torch and no LeRobot, and `apt show` promised semantic search."""
    text = re.search(r'--description "(.+)"', (REPO_ROOT / "packaging/ubuntu/build_deb.sh").read_text())[1].lower()
    has, _, needs_pip = text.rpartition(". ")
    assert "semantic" not in has and "frame search" not in has and "lerobot" not in has
    assert needs_pip.startswith("the optional extras (frame search") and needs_pip.endswith("need the pip install.")


def _run_in_scratch_checkout(tmp_path: Path, script: str, *args: str) -> str:
    """Run a packaging script from a copy of the repo that has no build output.

    Each script derives the repo root from its own location, so a copy
    under tmp_path with pyproject.toml beside it runs exactly as in a real
    checkout, but stops at the missing PyInstaller binary instead of
    building anything.
    """
    for rel in (script, "pyproject.toml"):
        dest = tmp_path / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / rel, dest)
    env = {k: v for k, v in os.environ.items() if k not in {"VERSION", "MAKEFLAGS", "MAKELEVEL"}}
    if script.endswith("Makefile"):
        cmd = ["make", "-n", "-C", str((tmp_path / script).parent), *args]
    else:
        cmd = ["bash", str(tmp_path / script), *args]
    result = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=60)
    return result.stdout + result.stderr


needs_bash = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
needs_make = pytest.mark.skipif(shutil.which("make") is None, reason="needs make")


@needs_bash
@pytest.mark.parametrize(
    ("script", "label"),
    [
        ("packaging/ubuntu/build_deb.sh", "rosbag-resurrector_{v}"),
        ("packaging/macos/create_dmg.sh", "RosBag-Resurrector-v{v}-macos"),
    ],
)
def test_package_scripts_default_to_pyproject_version(pyproject, tmp_path, script, label):
    out = _run_in_scratch_checkout(tmp_path, script)
    assert label.format(v=pyproject["project"]["version"]) in out, out
    # An explicit version (what CI passes from the tag) still wins.
    out = _run_in_scratch_checkout(tmp_path, script, "9.9.9")
    assert label.format(v="9.9.9") in out, out


@needs_make
@pytest.mark.parametrize(
    ("target", "script"),
    [("ubuntu", "build_deb.sh"), ("macos", "create_dmg.sh")],
)
def test_makefile_defaults_to_pyproject_version(pyproject, tmp_path, target, script):
    # Always from a folder with a space in its name. Would catch: make's
    # dir/abspath splitting the checkout path on spaces, so VERSION came out
    # empty and the package scripts ran from the wrong folder.
    checkout = tmp_path / "AI projects" / "repo"
    out = _run_in_scratch_checkout(checkout, "packaging/Makefile", target)
    version = pyproject["project"]["version"]
    assert f'bash "{checkout}/packaging"/{target}/{script} {version}\n' in out, out
