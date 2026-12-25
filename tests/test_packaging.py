"""The native-package build (packaging/Makefile, the DMG and .deb scripts,
README's build steps) and the e2e dashboard launcher.

These run the real Makefile and shell scripts from a scratch copy of the
repo, with stubs for npm, pip, pyinstaller, fpm, create-dmg, docker and the
OS's own tools first on PATH, so nothing gets built and no fpm, dpkg or
Docker is needed. The scratch
checkout's path has a space in it on purpose: make's word functions split
such paths, which pointed `make clean`'s `rm -rf` at the folder
above the checkout.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX build scripts")

REPO_ROOT = Path(__file__).resolve().parents[1]
LAUNCHER = REPO_ROOT / "resurrector" / "dashboard" / "app" / "e2e" / "run-dashboard.sh"

BASH = shutil.which("bash")
MAKE = shutil.which("make")
needs_bash = pytest.mark.skipif(BASH is None, reason="needs bash")
needs_make = pytest.mark.skipif(BASH is None or MAKE is None, reason="needs make and bash")

# What a packaging run reads, copied into each scratch checkout.
_PACKAGING_FILES = (
    "pyproject.toml",
    "packaging/Makefile",
    "packaging/macos/create_dmg.sh",
    "packaging/macos/Info.plist",
    "packaging/ubuntu/build_deb.sh",
    "packaging/ubuntu/build_in_container.sh",
    "packaging/ubuntu/libc_needed.py",
    "packaging/ubuntu/postinst.sh",
    "packaging/ubuntu/test_deb.sh",
)

_PACKAGE_SCRIPT = {"macos": "macos/create_dmg.sh", "ubuntu": "ubuntu/build_deb.sh"}

_STUBS = {
    # Records its arguments, then writes a fake --onedir folder where --distpath
    # says, and with --windowed the .app beside it. Like PyInstaller, it won't
    # replace that folder without --noconfirm.
    "pyinstaller": """#!/bin/sh
printf '%s\\n' "$@" > "$STUB_LOG/pyinstaller.args"
while [ $# -gt 0 ]; do
  case "$1" in
    --distpath) dist="$2" ;; --windowed) app=1 ;; --noconfirm) yes=1 ;;
  esac
  shift
done
exe() { mkdir -p "$(dirname "$1")" && printf '#!/bin/sh\\n' > "$1" && chmod +x "$1"; }
if [ -d "$dist/resurrector" ] && [ -z "$yes" ]; then echo "ERROR: The output directory is not empty" >&2; exit 1; fi
rm -rf "$dist/resurrector" "$dist/resurrector.app"
exe "$dist/resurrector/resurrector"
mkdir -p "$dist/resurrector/_internal" && echo lib > "$dist/resurrector/_internal/libduckdb.so"
[ -n "$app" ] || exit 0
in="$dist/resurrector.app/Contents"
exe "$in/MacOS/resurrector"
mkdir -p "$in/Frameworks" "$in/Resources/skills"
echo lib > "$in/Frameworks/libduckdb.dylib"
ln -s ../Resources/skills "$in/Frameworks/skills"
""",
    # What each bundled library was built for: the newest is 14.0. The second
    # is how linkers before macOS 10.14 wrote it; 9.9 sorts last as text.
    "otool": """#!/bin/sh
cat <<'END'
      cmd LC_BUILD_VERSION
    minos 11.0
      sdk 15.5
      cmd LC_VERSION_MIN_MACOSX
  version 9.9
      sdk 15.5
      cmd LC_SOURCE_VERSION
  version 99.0
      cmd LC_BUILD_VERSION
    minos 14.0
END
""",
    # Records its arguments and, when it signs, the Info.plist it seals.
    "codesign": """#!/bin/sh
echo "$*" >> "$STUB_LOG/codesign.log"
for arg; do app="$arg"; done
case "$1" in --force) cp "$app/Contents/Info.plist" "$STUB_LOG/signed.plist" ;; esac
""",
    "dpkg": """#!/bin/sh
[ "$1" = --print-architecture ] && echo "${STUB_ARCH:-amd64}"
""",
    # build_deb.sh asks libc_needed.py, which has its own tests.
    "python3": """#!/bin/sh
case "$1" in */libc_needed.py) echo 2.34 ;; *) echo "unexpected: python3 $*" >&2; exit 1 ;; esac
""",
    "docker": """#!/bin/sh
printf '%s\\n' "$@" > "$STUB_LOG/docker.args"
echo "$*" >> "$STUB_LOG/docker.log"
""",
    # Records its arguments, snapshots the -C staging tree and writes the -p
    # package. Like fpm without --force, it won't overwrite a package.
    "fpm": """#!/bin/sh
printf '%s\\n' "$@" > "$STUB_LOG/fpm.args"
while [ $# -gt 0 ]; do
  case "$1" in -C) staging="$2" ;; -p) out="$2" ;; esac
  shift
done
if [ -e "$out" ]; then echo "File already exists, refusing to continue: $out" >&2; exit 1; fi
rm -rf "$STUB_LOG/fpm-staging" && cp -Rp "$staging" "$STUB_LOG/fpm-staging" && : > "$out"
""",
    # Needs the dashboard app's folder, like npm ci; `run build` writes the
    # bundle next to it, where the Makefile looks.
    "npm": """#!/bin/sh
[ -f package.json ] || { echo "npm error: no package.json in $PWD" >&2; exit 1; }
echo "$PWD npm $*" >> "$STUB_LOG/npm.log"
if [ "$1 $2" = "run build" ]; then mkdir -p ../static && echo '<!doctype html>' > ../static/index.html; fi
""",
    # Needs the repo root, like pip install -e .
    "pip": """#!/bin/sh
[ -f pyproject.toml ] || { echo "ERROR: $PWD does not appear to be a Python project" >&2; exit 1; }
echo "$PWD pip $*" >> "$STUB_LOG/pip.log"
""",
    # Records its arguments and writes the DMG (the second-to-last one).
    # Like create-dmg without --overwrite, it won't overwrite a DMG.
    "create-dmg": """#!/bin/sh
printf '%s\\n' "$@" > "$STUB_LOG/create-dmg.args"
for arg; do dmg="$last"; last="$arg"; done
if [ -e "$dmg" ]; then echo "Output file already exists." >&2; exit 1; fi
: > "$dmg"
""",
}


def _write_exe(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)
    return path


def _same(a: str | Path, b: str | Path) -> bool:
    return Path(a).resolve() == Path(b).resolve()


def _values(args: list[str], flag: str) -> list[str]:
    return [args[i + 1] for i, a in enumerate(args[:-1]) if a == flag]


def _script_dist(package: str) -> str:
    """The folder a packaging script reads the executable from, e.g. dist/macos."""
    text = (REPO_ROOT / "packaging" / _PACKAGE_SCRIPT[package]).read_text()
    match = re.search(r'^DIST_DIR="\$ROOT_DIR/([^"]+)"$', text, re.MULTILINE)
    assert match, f"no DIST_DIR line in packaging/{_PACKAGE_SCRIPT[package]}"
    return match.group(1)


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    root = tmp_path / "my checkout" / "repo"
    for rel in _PACKAGING_FILES:
        dest = root / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / rel, dest)
    static = root / "resurrector" / "dashboard" / "static" / "index.html"
    static.parent.mkdir(parents=True)
    static.write_text("<!doctype html>")
    app = root / "resurrector" / "dashboard" / "app"
    app.mkdir()
    (app / "package.json").write_text("{}")
    return root


@pytest.fixture
def stub_log(tmp_path: Path) -> Path:
    log = tmp_path / "stub-log"
    log.mkdir()
    return log


@pytest.fixture
def env(tmp_path: Path, stub_log: Path) -> dict[str, str]:
    bin_dir = tmp_path / "stub-bin"
    for name, text in _STUBS.items():
        _write_exe(bin_dir / name, text)
    skip = {"VERSION", "UNAME", "MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEFILES"}
    env = {k: v for k, v in os.environ.items() if k not in skip}
    env["PATH"] = f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"
    env["STUB_LOG"] = str(stub_log)
    return env


# How people run the Makefile: CI's `cd packaging && make <target>`, and
# `make -f` from the repo root or with an absolute path.
_INVOCATIONS = {
    "in-packaging": lambda root: (root / "packaging", []),
    "f-from-root": lambda root: (root, ["-f", "packaging/Makefile"]),
    "f-absolute": lambda root: (root.parent, ["-f", str(root / "packaging" / "Makefile")]),
}


def _make(root: Path, env: dict, *args: str, style: str = "in-packaging",
          dry_run: bool = False) -> subprocess.CompletedProcess:
    cwd, prefix = _INVOCATIONS[style](root)
    cmd = [MAKE, "--no-print-directory", *(["-n"] if dry_run else []), *prefix, *args]
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=60)


def _commands(out: str) -> list[list[str]]:
    """The shell commands `make -n` printed, one argv each."""
    return [shlex.split(line) for line in out.replace("\\\n", " ").splitlines() if line.strip()]


def _pyinstaller_calls(out: str) -> list[tuple[Path, list[str]]]:
    """(working directory, arguments) of each pyinstaller command."""
    calls = []
    for argv in _commands(out):
        if "pyinstaller" in argv:
            i = argv.index("pyinstaller")
            assert argv[0] == "cd" and argv[2:i] == ["&&"], argv
            calls.append((Path(argv[1]), argv[i + 1:]))
    return calls


@needs_make
@pytest.mark.parametrize("style", sorted(_INVOCATIONS))
@pytest.mark.parametrize("uname", ["Darwin", "Linux"])
@pytest.mark.parametrize("target", ["build-base", "macos", "ubuntu", "macos-release"])
def test_pyinstaller_writes_where_the_package_script_reads(checkout, env, target, uname, style):
    """Would catch: build-base writing dist/darwin while create_dmg.sh reads
    dist/macos, a target whose executable has no dashboard, and a checkout
    path with a space reaching pyinstaller as two arguments."""
    result = _make(checkout, env, target, f"UNAME={uname}", style=style, dry_run=True)
    assert result.returncode == 0, result.stderr
    if target == "build-base":
        package = {"Darwin": "macos", "Linux": "ubuntu"}[uname]
    else:
        package = target.removesuffix("-release")

    [(cwd, args)] = _pyinstaller_calls(result.stdout)
    assert _same(cwd, checkout)
    [distpath] = _values(args, "--distpath")
    assert _same(distpath, checkout / _script_dist(package))
    data = {dest: src for src, dest in (spec.split(":") for spec in _values(args, "--add-data"))}
    # The agent skills: without them the frozen `resurrector mcp` serves no
    # prompts and `agent install` installs no skills.
    for dest in ("resurrector/dashboard/static", "resurrector/bridge/web", "resurrector/agent/skills"):
        assert dest in data, args
        assert _same(cwd / data[dest], checkout / dest)
    assert {"mcp", "mcp_types", "cryptography"} <= set(_values(args, "--hidden-import")), args
    # A onefile executable unpacks itself on every start: 11 to 21 s per command on macOS, 2 to 5 on Linux.
    assert "--onedir" in args and "--onefile" not in args

    scripts = [argv[1] for argv in _commands(result.stdout) if argv[0] == "bash"]
    if target == "build-base":
        assert scripts == []
    else:
        assert len(scripts) == 1 and _same(scripts[0], checkout / "packaging" / _PACKAGE_SCRIPT[package])


@needs_make
@pytest.mark.parametrize(
    ("target", "uname"),
    [("macos", "Darwin"), ("macos-release", "Darwin"), ("ubuntu", "Linux")],
)
def test_package_target_packages_the_executable_it_built(checkout, env, stub_log, target, uname):
    """Runs the target end to end with stub pyinstaller, create-dmg and fpm.

    Would catch the Makefile and a packaging script disagreeing on the dist
    folder, which a dry run of either side alone can't see.
    """
    result = _make(checkout, env, target, f"UNAME={uname}", "VERSION=1.2.3")
    assert result.returncode == 0, result.stdout + result.stderr
    if uname == "Darwin":
        app = checkout / "dist" / "macos" / "RosBag Resurrector.app"
        args = (stub_log / "create-dmg.args").read_text().splitlines()
        assert _same(args[-2], checkout / "dist" / "macos" / "RosBag-Resurrector-v1.2.3-macos.dmg")
        assert _same(args[-1], app)
        assert os.access(app / "Contents" / "MacOS" / "resurrector", os.X_OK)
        plist = (app / "Contents" / "Info.plist").read_text()
        assert "<string>1.2.3</string>" in plist and "__" not in plist
        # The libraries' newest minimum, not a number someone typed (it said 11.0).
        assert re.search(r"<key>LSMinimumSystemVersion</key>\s*<string>14\.0</string>", plist)
        # Signed after the last change to the bundle, then checked.
        assert (stub_log / "signed.plist").read_text() == plist
        signed, checked = (stub_log / "codesign.log").read_text().splitlines()
        assert signed == f"--force --sign - {app}" and checked == f"--verify --deep --strict {app}"
        # A copy that followed this link would hold the data twice and break the signature.
        assert (app / "Contents" / "Frameworks" / "skills").is_symlink()
    else:
        # Through the link, with the libraries beside the program.
        command = (stub_log / "fpm-staging" / "usr" / "bin" / "resurrector").resolve(strict=True)
        assert os.access(command, os.X_OK) and (command.parent / "_internal" / "libduckdb.so").is_file()
        args = (stub_log / "fpm.args").read_text().splitlines()
        assert _values(args, "-v") == ["1.2.3"]


@needs_make
@pytest.mark.parametrize(
    ("target", "uname", "needs"),
    [
        ("macos", "Linux", "on macOS"),
        ("macos-release", "Linux", "on macOS"),
        ("ubuntu", "Darwin", "on Linux"),
        ("build-base", "FreeBSD", "macOS or Linux"),
        ("all", "FreeBSD", "macOS or Linux"),
    ],
)
def test_target_refuses_an_os_it_cannot_build_for(checkout, env, stub_log, target, uname, needs):
    """PyInstaller builds for the OS it runs on. Would catch `make ubuntu` on
    a Mac packaging a macOS executable into a .deb."""
    result = _make(checkout, env, target, f"UNAME={uname}")
    assert result.returncode != 0
    assert needs in result.stderr, result.stderr
    assert list(stub_log.iterdir()) == [], "pyinstaller ran before the OS check"


@needs_make
@pytest.mark.parametrize("uname", ["Darwin", "Linux"])
def test_missing_executable_message_names_a_command_that_fixes_it(checkout, env, uname):
    """Runs the command the script's error names, then the script again.

    Would catch: "Run 'make build-base' first" when there is no Makefile at
    the repo root and build-base wrote dist/darwin or dist/linux.
    """
    package = {"Darwin": "macos", "Linux": "ubuntu"}[uname]
    script = [BASH, str(checkout / "packaging" / _PACKAGE_SCRIPT[package]), "1.2.3"]
    first = subprocess.run(script, cwd=checkout, env=env, capture_output=True, text=True, timeout=60)
    assert first.returncode == 1
    advice = re.search(r": (make [^(]+?) \(from the repo root\)", first.stdout)
    assert advice, first.stdout

    built = subprocess.run([*shlex.split(advice.group(1)), "--no-print-directory", f"UNAME={uname}"],
                           cwd=checkout, env=env, capture_output=True, text=True, timeout=60)
    assert built.returncode == 0, built.stdout + built.stderr
    again = subprocess.run(script, cwd=checkout, env=env, capture_output=True, text=True, timeout=60)
    assert again.returncode == 0, again.stdout + again.stderr


@needs_make
@pytest.mark.parametrize("style", sorted(_INVOCATIONS))
def test_missing_dashboard_message_names_a_command_that_fixes_it(checkout, env, stub_log, style):
    """Runs the command the Makefile's error names, from where make ran, then
    make again.

    Would catch: `cd resurrector/dashboard/app && ...`, which only works from
    the repo root, while CI runs make from packaging/.
    """
    (checkout / "resurrector" / "dashboard" / "static" / "index.html").unlink()
    first = _make(checkout, env, "build-base", "UNAME=Linux", style=style)
    assert first.returncode != 0
    assert not (stub_log / "pyinstaller.args").exists(), "pyinstaller ran without a dashboard"
    advice = re.search(r"^Build it: (.+)$", first.stderr, re.MULTILINE)
    assert advice, first.stderr

    cwd, _ = _INVOCATIONS[style](checkout)
    fixed = subprocess.run([BASH, "-c", advice.group(1)], cwd=cwd, env=env, capture_output=True,
                           text=True, timeout=60)
    assert fixed.returncode == 0, fixed.stderr
    again = _make(checkout, env, "build-base", "UNAME=Linux", style=style)
    assert again.returncode == 0, again.stdout + again.stderr


@needs_make
@pytest.mark.parametrize(("target", "uname"), [("macos", "Darwin"), ("ubuntu", "Linux")])
def test_rebuilding_a_package_replaces_the_old_one(checkout, env, target, uname):
    """fpm and create-dmg won't overwrite their output. Would catch a second
    `make -C packaging ubuntu` stopping at fpm until `make clean`."""
    for _ in range(2):
        result = _make(checkout, env, target, f"UNAME={uname}", "VERSION=1.2.3")
        assert result.returncode == 0, result.stdout + result.stderr


def _readme_build_steps() -> list[str]:
    """The commands in README's build-from-a-checkout block, comments dropped."""
    text = (REPO_ROOT / "README.md").read_text()
    match = re.search(r"Then run these from the repo root, in a venv:\n\n```bash\n(.*?)```", text, re.DOTALL)
    assert match, "no build-from-a-checkout block in README.md"
    return [cmd for line in match.group(1).splitlines() if (cmd := line.split("#")[0].strip())]


@needs_make
@pytest.mark.parametrize(("uname", "package"), [("Darwin", "macos"), ("Linux", "ubuntu")])
def test_readme_build_steps_work_in_one_shell(checkout, env, stub_log, tmp_path, uname, package):
    """Runs README's steps in order in one shell, as someone pasting them
    would, with npm, pip, pyinstaller and the packagers stubbed.

    Would catch: a step that leaves the shell in another folder (`cd
    resurrector/dashboard/app && ...` made pip and make fail after it).
    """
    (checkout / "resurrector" / "dashboard" / "static" / "index.html").unlink()
    _write_exe(tmp_path / "os" / "uname", f"#!/bin/sh\necho {uname}\n")
    env = {**env, "PATH": f"{tmp_path / 'os'}{os.pathsep}{env['PATH']}"}
    other = {"macos": "ubuntu", "ubuntu": "macos"}[package]
    steps = [s for s in _readme_build_steps() if not (s.startswith("make ") and s.endswith(f" {other}"))]
    assert any(s.startswith("make ") for s in steps), steps

    result = subprocess.run([BASH, "-ec", "\n".join(steps)], cwd=checkout, env=env,
                            capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert (stub_log / "pip.log").read_text().startswith(f"{checkout} pip install -e .")
    built = {"macos": "RosBag-Resurrector-v*-macos.dmg", "ubuntu": "rosbag-resurrector_*_amd64.deb"}[package]
    assert len(list((checkout / "dist" / package).glob(built))) == 1


def test_the_makefile_is_the_only_pyinstaller_recipe():
    """Would catch a second recipe drifting from the Makefile's: the old
    packaging/resurrector.spec built without the dashboard when it wasn't
    built yet, and listed the hidden imports by hand."""
    assert list((REPO_ROOT / "packaging").rglob("*.spec")) == []


def _inside(path: str, root: Path) -> str:
    """``path`` relative to ``root``, or the absolute path when it is outside."""
    resolved = Path(path).resolve()
    try:
        return resolved.relative_to(root.resolve()).as_posix()
    except ValueError:
        return str(resolved)


@needs_make
@pytest.mark.parametrize("style", sorted(_INVOCATIONS))
def test_clean_removes_only_build_output(checkout, env, style):
    """Would catch: in a checkout whose path has a space, `make clean`
    running `rm -rf` on the folder above it (make's dir/abspath split the
    path into words)."""
    result = _make(checkout, env, "clean", style=style, dry_run=True)
    assert result.returncode == 0, result.stderr
    removed = [a for argv in _commands(result.stdout) if argv[0] == "rm"
               for a in argv[1:] if not a.startswith("-")]
    assert sorted(_inside(p, checkout) for p in removed) == ["*.spec", "build", "dist"]


@needs_make
@pytest.mark.parametrize("style", sorted(_INVOCATIONS))
def test_obfuscate_reads_and_writes_inside_the_checkout(checkout, env, style):
    result = _make(checkout, env, "obfuscate", style=style, dry_run=True)
    assert result.returncode == 0, result.stderr
    [argv] = [a for a in _commands(result.stdout) if "pyarmor" in a]
    assert argv[0] == "cd" and argv[2] == "&&" and _same(argv[1], checkout)
    assert _inside(_values(argv, "--output")[0], checkout) == "dist/obfuscated"
    assert _inside(argv[-1], checkout) == "resurrector"


@needs_make
def test_makefile_refuses_to_run_outside_a_checkout(tmp_path, env):
    """A Makefile copied out of the repo (or a root that can't be found)
    must stop before any recipe, not `rm -rf` whatever is one folder up."""
    stray = tmp_path / "stray"
    stray.mkdir()
    shutil.copy2(REPO_ROOT / "packaging" / "Makefile", stray / "Makefile")
    result = subprocess.run([MAKE, "-n", "--no-print-directory", "clean"], cwd=stray, env=env,
                            capture_output=True, text=True, timeout=60)
    assert result.returncode != 0
    assert "rm " not in result.stdout
    assert "repo root" in result.stderr


@needs_bash
def test_deb_installs_the_command_at_usr_bin(tmp_path, env, stub_log):
    """Would catch: staging the executable under /usr/local, which Debian
    packages must not install into (Policy 9.1.2, lintian
    dir-or-file-in-usr-local)."""
    root = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "packaging" / "ubuntu", root / "packaging" / "ubuntu")
    (root / "pyproject.toml").write_text('[project]\nname = "x"\nversion = "1.2.3"\n')
    _write_exe(root / "dist" / "ubuntu" / "resurrector" / "resurrector", "#!/bin/sh\n")

    result = subprocess.run([BASH, str(root / "packaging" / "ubuntu" / "build_deb.sh")],
                            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "/usr/bin/resurrector" in result.stdout

    staged = stub_log / "fpm-staging"
    tree = sorted(p.relative_to(staged).as_posix() for p in staged.rglob("*"))
    assert tree == ["usr", "usr/bin", "usr/bin/resurrector", "usr/lib", "usr/lib/rosbag-resurrector",
                    "usr/lib/rosbag-resurrector/resurrector"]
    assert os.access(staged / "usr" / "bin" / "resurrector", os.X_OK)

    args = (stub_log / "fpm.args").read_text().splitlines()
    [after_install] = _values(args, "--after-install")
    assert _same(after_install, root / "packaging" / "ubuntu" / "postinst.sh")
    assert _values(args, "-t") == ["deb"]
    assert _values(args, "-v") == ["1.2.3"]
    assert _values(args, "--depends") == ["libc6 >= 2.34"]  # what libc_needed.py said
    assert args[-1] == "."


@needs_bash
@pytest.mark.parametrize("version, debian", [("0.10.0", "0.10.0"), ("0.10.0rc1", "0.10.0~rc1"),
                                             ("0.10.0b2", "0.10.0~b2"), ("0.10.0.dev3", "0.10.0~dev3"),
                                             ("0.10.0.post1", "0.10.0.post1")])
def test_deb_of_a_release_candidate_sorts_before_the_release(tmp_path, env, stub_log, version, debian):
    """Would catch: 0.10.0rc1, which dpkg sorts after 0.10.0, so apt keeps the candidate. The file
    keeps the tag's spelling; CI uploads it by that name."""
    root = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "packaging" / "ubuntu", root / "packaging" / "ubuntu")
    (root / "pyproject.toml").write_text(f'[project]\nname = "x"\nversion = "{version}"\n')
    _write_exe(root / "dist" / "ubuntu" / "resurrector" / "resurrector", "#!/bin/sh\n")
    r = subprocess.run([BASH, str(root / "packaging" / "ubuntu" / "build_deb.sh")],
                       cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stdout + r.stderr
    args = (stub_log / "fpm.args").read_text().splitlines()
    assert _values(args, "-v") == [debian]
    assert _values(args, "-p")[0].endswith(f"rosbag-resurrector_{version}_amd64.deb")


@needs_bash
@pytest.mark.parametrize("arch", ["amd64", "arm64"])
def test_deb_is_for_the_machine_it_was_built_on(tmp_path, env, stub_log, arch):
    """Would catch: an ARM executable in a package labelled amd64, which the
    machine that built it refuses and an x86 machine installs."""
    root = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "packaging" / "ubuntu", root / "packaging" / "ubuntu")
    (root / "pyproject.toml").write_text('[project]\nname = "x"\nversion = "1.2.3"\n')
    _write_exe(root / "dist" / "ubuntu" / "resurrector" / "resurrector", "#!/bin/sh\n")
    r = subprocess.run([BASH, str(root / "packaging" / "ubuntu" / "build_deb.sh")], cwd=tmp_path,
                       env={**env, "STUB_ARCH": arch}, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stdout + r.stderr
    args = (stub_log / "fpm.args").read_text().splitlines()
    assert _values(args, "--architecture") == [arch]
    assert _values(args, "-p")[0].endswith(f"rosbag-resurrector_1.2.3_{arch}.deb")


def test_upgrade_keeps_usr_local_bin(tmp_path):
    """Would catch: an upgrade from 0.9.0 leaving no /usr/local/bin. dpkg removes the folder
    with the old command when nothing else is in it. Runs postinst.sh on a scratch folder."""
    folder = tmp_path / "usr" / "local" / "bin"
    script = (REPO_ROOT / "packaging" / "ubuntu" / "postinst.sh").read_text().replace("/usr/local/bin", str(folder))
    for _ in range(2):  # dpkg may run it again
        subprocess.run(["/bin/sh", "-c", script], check=True, capture_output=True, timeout=30)
        assert folder.is_dir() and folder.stat().st_mode & 0o777 == 0o755


# ---------------------------------------------------------------- the release .deb


def test_libc_dependency_covers_the_bundled_libraries(tmp_path):
    """Would catch: a dependency read from the executable alone (or typed in: it said 2.17).
    dpkg then installs a command that stops with "GLIBC_2.38 not found"."""
    elf = b"\x7fELF"
    for name, content in {
        "resurrector": elf + b" GLIBC_2.2.5 GLIBC_2.17", "_internal/libstdc++.so.6": elf + b" GLIBC_2.9 GLIBC_2.35",
        "_internal/x/ext.so": elf + b" GLIBC_2.17", "_internal/notes.txt": b"built with GLIBC_2.99",
    }.items():
        (tmp_path / "app" / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / "app" / name).write_bytes(content)
    # Prints the file, like objdump prints its version references.
    _write_exe(tmp_path / "bin" / "objdump", '#!/bin/sh\nshift; tail -c +5 "$1"\n')

    def needed() -> str:
        return subprocess.run([sys.executable, str(REPO_ROOT / "packaging/ubuntu/libc_needed.py"), str(tmp_path / "app")],
                              env={**os.environ, "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}"},
                              check=True, capture_output=True, text=True, timeout=60).stdout.strip()

    assert needed() == "2.35"
    (tmp_path / "app" / "_internal" / "new.so").write_bytes(elf + b" GLIBC_ABI_DT_RELR")
    assert needed() == "2.36"


@needs_make
@pytest.mark.parametrize("uname", ["Darwin", "Linux"])
def test_release_deb_is_built_on_the_oldest_ubuntu_the_readme_names(checkout, env, stub_log, uname):
    """Would catch: the release .deb built on the CI runner's Ubuntu, which then starts on
    no older one, and a checkout path with a space reaching docker as two arguments."""
    result = _make(checkout, env, "ubuntu-release", f"UNAME={uname}", "VERSION=1.2.3")
    assert result.returncode == 0, result.stdout + result.stderr
    args = (stub_log / "docker.args").read_text().splitlines()
    source, out = _values(args, "-v")
    assert source.endswith(":/src:ro") and _same(source.removesuffix(":/src:ro"), checkout)
    assert out.endswith(":/out") and _same(out.removesuffix(":/out"), checkout / _script_dist("ubuntu"))
    image, *command = args[args.index("bash") - 1:]
    assert command == ["bash", "/src/packaging/ubuntu/build_in_container.sh", "1.2.3"]
    assert image == "ubuntu:" + min(re.findall(r"Ubuntu (\d\d\.\d\d)", _standalone_section()))


@needs_make
def test_the_deb_is_started_on_every_release_the_readme_names(checkout, env, stub_log):
    result = _make(checkout, env, "test-deb", "VERSION=1.2.3")
    assert result.returncode == 0, result.stdout + result.stderr
    runs = (stub_log / "docker.log").read_text().splitlines()
    images = [re.search(r"\S+(?= sh /packaging/test_deb\.sh 1\.2\.3$)", run).group() for run in runs]
    named = {f"{name.lower()}:{version}" for name, version in
             re.findall(r"(Ubuntu|Debian) (\d\d(?:\.\d\d)?)", _standalone_section())}
    assert set(images) == named | {"ubuntu:24.04"}


def _standalone_section() -> str:
    """README's table of what each download runs on."""
    return re.search(r"### Standalone binaries\n(.*?)\n\*\*", (REPO_ROOT / "README.md").read_text(), re.DOTALL).group(1)


def test_release_workflow_starts_each_package_before_uploading_it():
    """Would catch: a .deb that installs and never starts reaching the release page (0.9.0 on Ubuntu 22.04)."""
    yaml = pytest.importorskip("yaml")
    jobs = yaml.safe_load((REPO_ROOT / ".github/workflows/build-packages.yml").read_text())["jobs"]
    for job, needed in (("build-ubuntu", ["make ubuntu-release", "smoke_frozen.py", "make test-deb"]),
                        ("build-macos", ["make macos-release", "smoke_frozen.py", "LSMinimumSystemVersion"])):
        steps = [step.get("run") or step["uses"] for step in jobs[job]["steps"]]
        order = [next(i for i, text in enumerate(steps) if word in text)
                 for word in [*needed, "actions/upload-artifact"]]
        assert order == sorted(order), steps


# --- e2e launcher (resurrector/dashboard/app/e2e/run-dashboard.sh) ---

# The resurrector package this checkout's launcher should test.
THIS_CHECKOUT = REPO_ROOT / "resurrector"


def _fake_install(bin_dir: Path, runs: Path | None = THIS_CHECKOUT, python: bool = True) -> Path:
    """A resurrector (and its python) that log how they were called.

    ``runs`` is the package folder the python reports importing, the way the
    launcher asks it; ``python=False`` is a frozen binary or a bare link.
    """
    log = '#!/bin/sh\necho "$0 $*" >> "$STUB_LOG/launcher.log"\n'
    _write_exe(bin_dir / "resurrector", log)
    if python:
        answer = shlex.quote(str(runs) if runs else "")
        _write_exe(bin_dir / "python",
                   f'#!/bin/sh\nif [ "$1" = -c ]; then printf "%s\\n" {answer}; exit 0; fi\n' + log.split("\n", 1)[1])
    return bin_dir


def _launcher_env(tmp_path: Path, stub_log: Path, home: Path, path_dirs=(), tmpdir_suffix: str = "",
                  **extra: str) -> dict[str, str]:
    """PATH holds only dirname, mktemp and rm besides ``path_dirs``; TMPDIR is tmp_path/tmpdir."""
    tools = tmp_path / "tools"
    if not tools.exists():
        tools.mkdir()
        for tool in ("dirname", "mktemp", "rm"):
            os.symlink(shutil.which(tool), tools / tool)
    scratch = tmp_path / "tmpdir"
    scratch.mkdir(exist_ok=True)
    home.mkdir(parents=True, exist_ok=True)
    return {
        "PATH": os.pathsep.join([*map(str, path_dirs), str(tools)]),
        "HOME": str(home),
        "TMPDIR": str(scratch) + tmpdir_suffix,
        "STUB_LOG": str(stub_log),
        **extra,
    }


def _run_launcher(tmp_path: Path, stub_log: Path, home: Path, path_dirs=(), tmpdir_suffix: str = "",
                  cwd: Path | None = None, **extra: str):
    """Run the launcher to the end (the stub dashboard exits at once)."""
    env = _launcher_env(tmp_path, stub_log, home, path_dirs, tmpdir_suffix, **extra)
    return subprocess.run([BASH, str(LAUNCHER)], cwd=cwd, env=env, capture_output=True, text=True, timeout=60)


def _launcher_calls(stub_log: Path) -> list[str]:
    log = stub_log / "launcher.log"
    return log.read_text().splitlines() if log.exists() else []


def _all_from(calls: list[str], bin_dir: Path) -> bool:
    return bool(calls) and all(c.startswith(f"{bin_dir}/") for c in calls)


def _dev_venv_bin(home: Path) -> Path:
    return home / ".venvs" / "resurrector" / "bin"


@needs_bash
def test_launcher_prefers_an_activated_venv_over_the_dev_venv(tmp_path, stub_log):
    """In a git worktree, the dev venv runs the main checkout's code.

    Would catch: e2e serving the main checkout's backend and dashboard bundle
    while the fixture scripts come from the worktree, with no warning.
    """
    home = tmp_path / "home"
    _fake_install(_dev_venv_bin(home), runs=tmp_path / "main-checkout" / "resurrector")
    activated = _fake_install(tmp_path / "worktree-venv" / "bin")
    result = _run_launcher(tmp_path, stub_log, home, [activated])
    assert result.returncode == 0, result.stderr
    calls = _launcher_calls(stub_log)
    assert _all_from(calls, activated), calls
    assert "resurrector dashboard --port 8967" in calls[-1]
    assert f"e2e: using {activated / 'resurrector'}" in result.stderr


@needs_bash
def test_launcher_takes_its_port_from_rr_e2e_port(tmp_path, stub_log):
    """Would catch: two checkouts' e2e runs on one machine fighting for port 8967."""
    ci_bin = _fake_install(tmp_path / "ci-python" / "bin")
    result = _run_launcher(tmp_path, stub_log, tmp_path / "home", [ci_bin], RR_E2E_PORT="9369")
    assert result.returncode == 0, result.stderr
    assert " dashboard --port 9369 " in _launcher_calls(stub_log)[-1]


@needs_bash
@pytest.mark.parametrize("released", ["other-package", "no-python"])
def test_launcher_skips_an_install_of_other_code(tmp_path, stub_log, released):
    """Would catch: e2e running a released resurrector on PATH (pipx, or the
    macOS app's /usr/local/bin link with no python next to it) instead of
    this checkout's dev venv."""
    home = tmp_path / "home"
    venv_bin = _fake_install(_dev_venv_bin(home))
    other = _fake_install(tmp_path / "released" / "bin",
                          runs=tmp_path / "site-packages" / "resurrector", python=released != "no-python")
    result = _run_launcher(tmp_path, stub_log, home, [other])
    assert result.returncode == 0, result.stderr
    assert _all_from(_launcher_calls(stub_log), venv_bin)


@needs_bash
def test_launcher_refuses_when_nothing_runs_this_checkout(tmp_path, stub_log):
    """A worktree with no venv of its own: the dev venv is the main checkout's.

    Would catch: falling back to it anyway and testing the wrong code.
    """
    home = tmp_path / "home"
    main = tmp_path / "main-checkout" / "resurrector"
    venv_bin = _fake_install(_dev_venv_bin(home), runs=main)
    result = _run_launcher(tmp_path, stub_log, home)
    assert result.returncode == 1
    assert f"{venv_bin / 'resurrector'} runs {main}" in result.stderr
    assert "python3 -m venv .venv" in result.stderr and "RESURRECTOR_BIN" in result.stderr
    # Reinstalling the dev venv from a worktree would take it from the main checkout.
    assert os.path.join("~", ".venvs", "resurrector", "bin", "pip") not in result.stderr
    assert _launcher_calls(stub_log) == []


@needs_bash
def test_launcher_uses_path_without_a_dev_venv(tmp_path, stub_log):
    """CI has no dev venv: `pip install -e ".[dev]"` puts resurrector on PATH."""
    ci_bin = _fake_install(tmp_path / "ci-python" / "bin")
    result = _run_launcher(tmp_path, stub_log, tmp_path / "home", [ci_bin])
    assert result.returncode == 0, result.stderr
    assert _all_from(_launcher_calls(stub_log), ci_bin)


@needs_bash
def test_launcher_honours_resurrector_bin_first(tmp_path, stub_log):
    """An explicit override is used as is (e.g. to test a wheel install), and
    the launcher says when it isn't this checkout."""
    home = tmp_path / "home"
    _fake_install(_dev_venv_bin(home))
    wheel = tmp_path / "wheel-venv" / "site-packages" / "resurrector"
    chosen = _fake_install(tmp_path / "wheel-venv" / "bin", runs=wheel)
    result = _run_launcher(tmp_path, stub_log, home, [_fake_install(tmp_path / "other" / "bin")],
                           RESURRECTOR_BIN=str(chosen / "resurrector"))
    assert result.returncode == 0, result.stderr
    assert _all_from(_launcher_calls(stub_log), chosen)
    assert f"runs {wheel}, not this checkout" in result.stderr


@needs_bash
def test_launcher_refuses_a_resurrector_bin_it_cannot_run(tmp_path, stub_log):
    """Would catch: a mistyped RESURRECTOR_BIN silently falling through to
    whatever else the launcher finds."""
    usable = _fake_install(tmp_path / "usable" / "bin")
    result = _run_launcher(tmp_path, stub_log, tmp_path / "home", [usable],
                           RESURRECTOR_BIN=str(tmp_path / "typo" / "resurrector"))
    assert result.returncode == 1
    assert f"RESURRECTOR_BIN={tmp_path / 'typo' / 'resurrector'} is not an executable file" in result.stderr
    assert _launcher_calls(stub_log) == []


@needs_bash
def test_launcher_error_names_the_dev_venv(tmp_path, stub_log):
    """Would catch: the error recommending the old /tmp venv CLAUDE.md
    retired, which `/tmp` cleanups kept deleting."""
    result = _run_launcher(tmp_path, stub_log, tmp_path / "home")
    assert result.returncode == 1
    assert os.path.join("~", ".venvs", "resurrector") in result.stderr
    assert "v060" not in result.stderr
    assert _launcher_calls(stub_log) == []


@needs_bash
def test_launcher_makes_its_temp_folder_under_tmpdir(tmp_path, stub_log):
    """Would catch: `mktemp -t`, which on macOS ignores TMPDIR, so every
    launcher test left a folder in the real temp dir; and a TMPDIR with a
    trailing slash giving a `tmpdir//resurrector-e2e-*` path."""
    ci_bin = _fake_install(tmp_path / "ci-python" / "bin")
    # macOS sets TMPDIR with a trailing slash.
    result = _run_launcher(tmp_path, stub_log, tmp_path / "home", [ci_bin], tmpdir_suffix="/")
    assert result.returncode == 0, result.stderr
    [scan] = [c.split()[2] for c in _launcher_calls(stub_log) if c.split()[1] == "scan"]
    # The logged string, not a Path: pathlib folds the '//'.
    name = Path(scan).name
    assert scan == f"{tmp_path / 'tmpdir'}/{name}" and name.startswith("resurrector-e2e-")


@needs_bash
@pytest.mark.parametrize("exit_code", [0, 3])
def test_launcher_removes_its_temp_folder_when_the_dashboard_exits(tmp_path, stub_log, exit_code):
    """Would catch: `exec`ing the dashboard, which drops the EXIT trap, so
    every e2e run left a 9-16 MB resurrector-e2e-* folder in TMPDIR. The
    dashboard's exit status (e.g. port 8967 taken) is the launcher's."""
    ci_bin = _fake_install(tmp_path / "ci-python" / "bin")
    with (ci_bin / "resurrector").open("a") as stub:
        stub.write(f'if [ "$1" = dashboard ]; then exit {exit_code}; fi\n')
    result = _run_launcher(tmp_path, stub_log, tmp_path / "home", [ci_bin])
    assert result.returncode == exit_code, result.stderr
    assert any(" dashboard --port 8967 " in c for c in _launcher_calls(stub_log))
    assert list((tmp_path / "tmpdir").iterdir()) == []


def _gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


@needs_bash
@pytest.mark.parametrize("target", ["launcher", "process-group"])
def test_launcher_stops_the_dashboard_and_cleans_up_on_sigterm(tmp_path, stub_log, target):
    """Playwright stops the web server with SIGTERM to its process group
    (webServer.gracefulShutdown); a plain `kill` reaches the launcher alone,
    which must pass it on.

    Would catch: `exec`ing the dashboard (the trap never runs, the folder
    stays), or a launcher that exits without stopping its dashboard child.
    """
    ci_bin = _fake_install(tmp_path / "ci-python" / "bin")
    pid_file = stub_log / "dashboard.pid"
    # The dashboard keeps running until signalled; exec keeps the recorded pid.
    with (ci_bin / "resurrector").open("a") as stub:
        stub.write(f'if [ "$1" = dashboard ]; then echo $$ > {shlex.quote(str(pid_file))}; '
                   f'exec {shlex.quote(shutil.which("sleep"))} 60; fi\n')
    env = _launcher_env(tmp_path, stub_log, tmp_path / "home", [ci_bin])
    proc = subprocess.Popen([BASH, str(LAUNCHER)], env=env, start_new_session=True,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    dashboard = None
    try:
        deadline = time.monotonic() + 30
        while dashboard is None and time.monotonic() < deadline and proc.poll() is None:
            text = pid_file.read_text().strip() if pid_file.exists() else ""
            dashboard = int(text) if text else None
            time.sleep(0.05)
        assert dashboard is not None, f"the dashboard never started: {proc.stderr.read() if proc.poll() is not None else ''}"
        [made] = (tmp_path / "tmpdir").iterdir()

        if target == "launcher":
            proc.send_signal(signal.SIGTERM)
        else:
            os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=10)

        assert _gone(dashboard), "the dashboard outlived the launcher"
        assert not made.exists()
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        if dashboard is not None and not _gone(dashboard):
            os.kill(dashboard, signal.SIGKILL)
        proc.stderr.close()


@needs_bash
def test_launcher_asks_python_from_outside_the_checkout(tmp_path, stub_log):
    """`python -c` also imports from the current folder, so run from the repo
    root it would report this checkout for any python. Would catch: a
    released install passing the check because of where the launcher ran."""
    home = tmp_path / "home"
    venv_bin = _fake_install(_dev_venv_bin(home))
    released = _fake_install(tmp_path / "released" / "bin")
    # Like python -c: the current folder's resurrector, else site-packages'.
    _write_exe(released / "python", '#!/bin/sh\nif [ "$1" = -c ]; then\n'
               '  if [ -d resurrector ]; then (cd resurrector && pwd -P); else echo /site-packages/resurrector; fi\n'
               '  exit 0\nfi\necho "$0 $*" >> "$STUB_LOG/launcher.log"\n')
    result = _run_launcher(tmp_path, stub_log, home, [released], cwd=REPO_ROOT)
    assert result.returncode == 0, result.stderr
    assert _all_from(_launcher_calls(stub_log), venv_bin)


# ---------------------------------------------------------------- smoke_frozen.py
#
# The release jobs run packaging/smoke_frozen.py on the built DMG / .deb
# executable. It speaks to any resurrector executable, so here it runs on
# this install's console script.


def _this_install_executable() -> Path:
    for name in ("resurrector", "resurrector.exe"):
        script = Path(sys.executable).parent / name
        if script.is_file() and os.access(script, os.X_OK):
            return script
    pytest.skip("no resurrector console script next to this python")


def _smoke_frozen(exe: Path) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(REPO_ROOT / "packaging" / "smoke_frozen.py"), str(exe)],
                          capture_output=True, text=True, timeout=300)


def test_smoke_frozen_passes_on_a_working_install():
    """Would catch: the release smoke failing every build because its own checks are wrong."""
    proc = _smoke_frozen(_this_install_executable())
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "13 tools, 5 prompts" in proc.stdout
    assert "server entry + 5 skills, nothing written" in proc.stdout


@pytest.mark.skipif(BASH is None, reason="needs a POSIX shell for the noisy wrapper")
def test_smoke_frozen_fails_on_stdout_noise(tmp_path):
    """Would catch: the smoke passing an executable that prints on stdout before the
    handshake (a host sees a broken JSON-RPC stream)."""
    noisy = tmp_path / "noisy"
    noisy.mkdir()
    exe = noisy / "resurrector"
    exe.write_text(f"#!/bin/sh\necho 'loading...'\nexec {shlex.quote(str(_this_install_executable()))} \"$@\"\n")
    exe.chmod(0o755)
    proc = _smoke_frozen(exe)
    assert proc.returncode == 1
    assert "non-JSON on stdout" in proc.stderr
