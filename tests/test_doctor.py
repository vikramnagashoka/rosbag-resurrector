"""Tests for `resurrector doctor` environment check."""

from __future__ import annotations

import importlib.util
import io
import os
import sys
from pathlib import Path

import pytest

from rich.console import Console

from resurrector.ingest.indexer import BagIndex
from resurrector.cli.doctor import (
    CheckResult,
    _check_allowed_roots,
    _check_index_path,
    _check_module,
    _check_python,
    render,
    run_all_checks,
)


class TestIndividualChecks:
    def test_python_version_pass(self):
        result = _check_python()
        assert result.status == "pass"

    def test_module_pass_for_bundled(self):
        # mcap is always installed as a core dep
        result = _check_module("mcap", "MCAP", "fix hint")
        assert result.status == "pass"

    def test_module_warn_for_missing(self):
        result = _check_module(
            "this_package_does_not_exist_xyz", "Ghost", "install ghost",
        )
        assert result.status == "warn"
        assert "install ghost" in result.fix_hint

    def test_index_path_runs(self):
        r = _check_index_path()
        assert r.status in {"pass", "warn", "fail"}


class TestIndexLocation:
    """Would catch: "Index location OK" for a ~/.resurrector the user can't write (what old .deb
    installs under `sudo -E` left behind: every scan then fails), and a check of ~/.resurrector
    while the CLI uses RESURRECTOR_HOME or RESURRECTOR_DB_PATH."""

    needs_permissions = pytest.mark.skipif(
        os.name == "nt" or (hasattr(os, "geteuid") and os.geteuid() == 0),
        reason="POSIX permissions as a non-root user",
    )

    @pytest.fixture(autouse=True)
    def _env(self, monkeypatch):
        for var in ("RESURRECTOR_HOME", "RESURRECTOR_DB_PATH"):
            monkeypatch.delenv(var, raising=False)

    def test_follows_resurrector_home_and_db_path(self, tmp_path, monkeypatch):
        home = tmp_path / "state"
        home.mkdir()
        monkeypatch.setenv("RESURRECTOR_HOME", str(home))
        assert str(home) in _check_index_path().detail
        db = tmp_path / "custom" / "idx.db"
        db.parent.mkdir()
        BagIndex(db).close()
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        r = _check_index_path()
        assert r.status == "pass" and str(db) in r.detail

    def test_first_run_passes(self, tmp_path, monkeypatch):
        # Would catch: a warning on every fresh install ("does not exist yet
        # ... no action needed"), when nothing is wrong.
        monkeypatch.setenv("RESURRECTOR_HOME", str(tmp_path / "new" / ".resurrector"))
        r = _check_index_path()
        assert r.status == "pass" and "the first scan creates it" in r.detail

    @needs_permissions
    def test_first_run_in_a_folder_you_cant_write_fails(self, tmp_path, monkeypatch):
        # Control: the missing folder must be one that scan can create.
        locked = tmp_path / "locked"
        locked.mkdir()
        monkeypatch.setenv("RESURRECTOR_HOME", str(locked / ".resurrector"))
        locked.chmod(0o555)
        try:
            r = _check_index_path()
        finally:
            locked.chmod(0o755)
        assert r.status == "fail" and "can't be created" in r.detail

    @pytest.mark.parametrize("how", ["not-an-index", "opens-but-rows-unreadable"])
    def test_damaged_index_fails_and_says_what_to_do(self, how, tmp_path, monkeypatch):
        # Would catch: doctor passing an index that list, search and the
        # dashboard can't read, so nothing said why they failed.
        db = tmp_path / "index.db"
        if how == "not-an-index":
            db.write_bytes(b"x" * 5000)
        else:
            index = BagIndex(db)
            index.conn.execute("INSERT INTO bags (id, path) SELECT i, md5(i::VARCHAR) FROM range(20000) t(i)")
            index.close()
            data = db.read_bytes()
            first = 3 * 4096 + 256 * 1024  # DuckDB's headers and its first block, which holds the table list
            db.write_bytes(data[:first] + bytes(len(data) - first))
            import duckdb

            try:
                duckdb.connect(str(db), read_only=True).close()
            except duckdb.IOException:
                pytest.skip("this DuckDB finds the damage when it opens the file")
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(db))
        r = _check_index_path()
        assert r.status == "fail" and str(db) in r.detail and "\n" not in r.detail
        assert "resurrector scan" in r.fix_hint

    @needs_permissions
    def test_unwritable_home_fails_with_chown(self, tmp_path, monkeypatch):
        home = tmp_path / "home" / ".resurrector"
        home.mkdir(parents=True)
        monkeypatch.setenv("RESURRECTOR_HOME", str(home))
        home.chmod(0o555)
        try:
            r = _check_index_path()
        finally:
            home.chmod(0o755)
        assert r.status == "fail" and "not writable" in r.detail
        assert r.fix_hint == f'sudo chown -R "$USER" {home}'

    @needs_permissions
    def test_unwritable_index_file_fails(self, tmp_path, monkeypatch):
        home = tmp_path / ".resurrector"
        home.mkdir()
        db = home / "index.db"
        db.write_bytes(b"x")
        monkeypatch.setenv("RESURRECTOR_HOME", str(home))
        db.chmod(0o444)
        try:
            r = _check_index_path()
        finally:
            db.chmod(0o644)
        assert r.status == "fail" and str(db) in r.detail

    @needs_permissions
    def test_custom_db_folder_is_never_chowned(self, tmp_path, monkeypatch):
        shared = tmp_path / "data"
        shared.mkdir()
        monkeypatch.setenv("RESURRECTOR_DB_PATH", str(shared / "idx.db"))
        shared.chmod(0o555)
        try:
            r = _check_index_path()
        finally:
            shared.chmod(0o755)
        assert r.status == "fail" and "chown" not in r.fix_hint and "RESURRECTOR_DB_PATH" in r.fix_hint

    def test_allowed_roots_reads_env(self, monkeypatch):
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", os.sep + "tmp")
        r = _check_allowed_roots()
        assert r.status == "pass"
        assert "1 root" in r.detail or "tmp" in r.detail

    @pytest.mark.skipif(os.name == "nt", reason="POSIX filesystem root")
    def test_allowed_roots_warns_when_nothing_is_allowed(self, monkeypatch):
        """Would catch: "OK, 1 root(s): ." for a dashboard started in /, which allows nothing."""
        monkeypatch.setenv("RESURRECTOR_ALLOWED_ROOTS", ".")
        monkeypatch.chdir("/")
        r = _check_allowed_roots()
        assert r.status == "warn" and "allows no folder" in r.detail and "absolute" in r.fix_hint


class TestRunAllChecks:
    def test_returns_checks_with_required_fields(self):
        results = run_all_checks()
        assert len(results) > 5
        for r in results:
            assert isinstance(r, CheckResult)
            assert r.status in {"pass", "warn", "fail"}
            assert r.name
            assert r.detail

    def test_includes_core_checks(self):
        results = run_all_checks()
        names = {r.name for r in results}
        assert "Python" in names
        assert "MCAP parser" in names
        assert "DuckDB index" in names


class TestRender:
    def test_pip_extras_brackets_preserved(self, monkeypatch):
        # Square brackets in Rich are markup syntax. Without escape() the
        # render strips "[vision]" / "[all-exports]" etc. and the user sees
        # `pip install rosbag-resurrector` — same command they already ran.
        results = [
            CheckResult(
                "Zarr export", "warn", "zarr not installed",
                "pip install rosbag-resurrector[all-exports]",
                tier="optional",
            ),
        ]
        buf = io.StringIO()
        # Patch the module-level Console to write into our buffer
        import resurrector.cli.doctor as doc
        monkeypatch.setattr(
            doc, "Console", lambda: Console(file=buf, width=200, force_terminal=False)
        )
        render(results)
        out = buf.getvalue()
        assert "[all-exports]" in out, (
            f"pip extras bracket eaten by Rich markup parser; output was:\n{out}"
        )

    def test_every_extra_has_a_row(self, monkeypatch):
        # Would catch: an extra `doctor` says nothing of ([copilot] and
        # [publish]), though the README sends you there for which are active.
        import re
        extras = set(re.findall(r"rosbag-resurrector\[([a-z0-9-]+)\]'` \|", (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")))
        assert len(extras) == 7
        found = importlib.util.find_spec
        absent = {"cv2", "sentence_transformers", "zarr", "lerobot", "tensorflow", "anthropic", "huggingface_hub", "rosbags"}
        monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name in absent else found(name, *a))
        for name in absent:
            monkeypatch.setitem(sys.modules, name, None)
        monkeypatch.setattr("shutil.which", lambda *a, **k: None)
        said = " ".join(f"{r.fix_hint} {r.detail}" for r in run_all_checks() if r.status == "warn")
        assert {e for e in extras if f"[{e}]" in said} == extras

    def test_optional_extras_hints_are_shell_quoted(self):
        # zsh (default on macOS since 10.15) treats unquoted square brackets
        # as glob patterns and refuses the command. Every optional fix_hint
        # that mentions a pip extras spec must wrap the package in quotes
        # so copy-paste works on Mac out of the box.
        results = run_all_checks()
        for r in results:
            if r.tier != "optional":
                continue
            # Only hints carrying an extras spec ("[...]") need quoting; a
            # plain `pip install mcap` is safe on zsh as-is.
            if "pip install" not in r.fix_hint or "[" not in r.fix_hint:
                continue
            assert "'rosbag-resurrector[" in r.fix_hint, (
                f"optional check {r.name!r} prints unquoted pip extras: "
                f"{r.fix_hint!r} — will fail on zsh"
            )


class TestOptionalExtraCommands:
    """The optional rows' fixes add the extra to this install.

    Would catch: `pip install 'rosbag-resurrector[x]'` shown to a uv tool
    install (that pip reaches another environment), a full-path command cut
    with "…" by a table cell, and the [bridge-live] extra offered as if pip
    could install rclpy.
    """

    MODULES = ("cv2", "sentence_transformers", "rclpy", "zarr", "lerobot", "tensorflow")

    @pytest.fixture
    def uv_tool(self, tmp_path, monkeypatch):
        from resurrector.core import invocation

        prefix = tmp_path / "My Tools" / "rosbag-resurrector"
        prefix.mkdir(parents=True)
        (prefix / "uv-receipt.toml").write_text(
            '[tool]\nrequirements = [{ name = "rosbag-resurrector", extras = ["watch"] }]\n')
        monkeypatch.setenv("UV_TOOL_DIR", str(prefix.parent))
        monkeypatch.delenv("PIPX_HOME", raising=False)
        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setattr(sys, "prefix", str(prefix))
        monkeypatch.setattr(sys, "base_prefix", str(tmp_path / "base"))
        monkeypatch.setattr(invocation, "WINDOWS", False)
        for name in self.MODULES:
            monkeypatch.setitem(sys.modules, name, None)
        return lambda extra: f"uv tool install 'rosbag-resurrector[{','.join(sorted({extra, 'watch'}))}]'"

    def test_rows_name_this_installs_command(self, uv_tool):
        rows = {r.name: r for r in run_all_checks() if r.tier == "optional"}
        for feature, extra in (("Video export", "vision-lite"), ("CLIP semantic search", "vision"),
                               ("Zarr export", "all-exports")):
            assert rows[feature].fix_hint == uv_tool(extra), feature
        # Would catch: a row for watchdog, which nothing here imports.
        assert not [name for name in rows if "watch" in name.lower()]
        assert "ROS 2" in rows["Live ROS 2 bridge"].fix_hint
        assert "bridge-live" not in rows["Live ROS 2 bridge"].fix_hint
        if sys.version_info >= (3, 12):
            assert rows["LeRobot export"].fix_hint == uv_tool("lerobot")

    def test_lerobot_floor_keeps_its_message_and_lets_uv_switch_python(self, uv_tool, monkeypatch):
        from resurrector.cli import doctor

        monkeypatch.setattr(doctor.sys, "version_info", (3, 11, 15))
        r = doctor._check_lerobot()
        assert r.detail == "needs Python 3.12+ (this is 3.11)"
        assert r.fix_hint == "uv tool install --python 3.12 'rosbag-resurrector[lerobot,watch]'"

    def test_lerobot_floor_in_a_venv_says_to_switch_first(self, tmp_path, monkeypatch):
        from resurrector.cli import doctor
        from resurrector.core import invocation

        monkeypatch.setattr(invocation, "install_kind", lambda: "venv")
        monkeypatch.setattr(invocation, "WINDOWS", False)
        monkeypatch.setattr(doctor.sys, "version_info", (3, 11, 15))
        assert doctor._check_lerobot().fix_hint == "Use Python 3.12+, then: pip install 'rosbag-resurrector[lerobot]'"

    def test_fixes_print_whole_under_the_table_at_80_columns(self, uv_tool, monkeypatch):
        import resurrector.cli.doctor as doc

        rows = [r for r in run_all_checks() if r.tier == "optional" and r.status != "pass"]
        buf = io.StringIO()
        monkeypatch.setattr(doc, "Console", lambda *a, **k: Console(file=buf, width=80, force_terminal=False))
        render(rows)
        lines = buf.getvalue().splitlines()
        for r in rows:
            assert "    " + r.fix_hint in lines, r.fix_hint
        assert not any("…" in line for line in lines)

    def test_note_prints_once(self, tmp_path, monkeypatch):
        """uvx runs a temporary copy: say so once, not on every row."""
        import resurrector.cli.doctor as doc
        from resurrector.core import invocation

        monkeypatch.setattr(sys, "prefix", str(tmp_path / ".cache" / "uv" / "archive-v0" / "Xy12"))
        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setattr(invocation, "installed_extras", lambda: [])
        for name in self.MODULES:
            monkeypatch.setitem(sys.modules, name, None)
        rows = [r for r in run_all_checks() if r.tier == "optional"]
        assert next(r for r in rows if r.name == "Video export").fix_hint == (
            "uvx --from 'rosbag-resurrector[vision-lite]' resurrector")
        buf = io.StringIO()
        monkeypatch.setattr(doc, "Console", lambda *a, **k: Console(file=buf, width=200, force_terminal=False))
        render(rows)
        assert buf.getvalue().count("runs a temporary copy") == 1


class TestOptionalExportChecks:
    def test_lerobot_and_rlds_rows_present(self):
        from resurrector.cli.doctor import run_all_checks
        rows = {r.name: r for r in run_all_checks()}
        assert "LeRobot export" in rows and rows["LeRobot export"].tier == "optional"
        assert "RLDS export (tensorflow)" in rows

    def test_lerobot_row_explains_python_floor(self, monkeypatch):
        """Would catch: a Python 3.11 user who installed [lerobot] (which
        installs nothing there) being told only 'not installed'."""
        from resurrector.cli import doctor
        monkeypatch.setattr(doctor.sys, "version_info", (3, 11, 15))
        r = doctor._check_lerobot()
        assert r.status == "warn"
        assert "3.12" in r.detail and "3.11" in r.detail



class TestOnPath:
    """`resurrector on PATH`: is the command this install, and what fixes it for this kind of install.

    Would catch: a pass when a different install shadows this one or when
    uvx / `uv run` put a temporary copy on PATH for one command, a fix that
    names the wrong tool or can't change PATH order, and a fix cut off or
    broken by the characters in a path.
    """

    @pytest.fixture
    def install(self, tmp_path, monkeypatch):
        import sys

        from resurrector.core import invocation
        from tests.fixtures.console_script import write_console_script

        prefix = tmp_path / "prefix"
        exe = write_console_script(prefix / "bin")
        state = {"exe": exe, "prefix": prefix}
        monkeypatch.setattr(invocation, "this_executable", lambda: state["exe"])
        monkeypatch.setattr(invocation, "WINDOWS", False)
        monkeypatch.delattr(sys, "frozen", raising=False)
        monkeypatch.setattr(sys, "prefix", str(prefix))
        monkeypatch.setattr(sys, "base_prefix", str(prefix))
        for var in ("UV_TOOL_DIR", "PIPX_HOME", "UV", "ZDOTDIR"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setenv("PATH", os.pathsep.join(["/usr/bin", "/bin"]))
        monkeypatch.setenv("SHELL", "/bin/zsh")

        def at(new_prefix, exe_path=None, venv=False):
            new_prefix.mkdir(parents=True, exist_ok=True)
            monkeypatch.setattr(sys, "prefix", str(new_prefix))
            monkeypatch.setattr(sys, "base_prefix", str(tmp_path / "base") if venv else str(new_prefix))
            state["prefix"] = new_prefix
            if exe_path is not None:
                state["exe"] = exe_path
            return state["exe"]

        state["at"] = at
        return state

    @staticmethod
    def check():
        from resurrector.cli.doctor import _check_on_path

        return _check_on_path()

    def test_pass_when_path_finds_this_install(self, install, monkeypatch):
        monkeypatch.setenv("PATH", str(install["exe"].parent))
        r = self.check()
        assert r.status == "pass" and r.detail == str(install["exe"]) and r.tier == "setup"

    # --- fixes when the command is missing ---

    @pytest.mark.parametrize("shell", ["zsh", "bash"])
    def test_plain_install_fix_puts_the_folder_on_path_when_run(self, install, tmp_path, monkeypatch, shell):
        """Runs the printed fix in a real shell with a sandbox HOME, then checks a new shell's PATH."""
        import shutil as sh
        import subprocess

        exe_shell = sh.which(shell)
        if exe_shell is None:
            pytest.skip(f"{shell} not installed")
        folder = tmp_path / 'My "Tools" $5 `x`' / "bin"
        install["at"](tmp_path / "prefix", write_console_script_at(folder))
        monkeypatch.setenv("SHELL", exe_shell)
        r = self.check()
        assert r.status == "warn" and f"this install is {install['exe']}" in r.detail
        home = tmp_path / "home"
        home.mkdir()
        env = {"HOME": str(home), "PATH": "/usr/bin:/bin"}
        subprocess.run([exe_shell, "-c", r.fix_hint], env=env, check=True)
        rc = {"zsh": ".zshrc", "bash": ".bash_profile" if sys.platform == "darwin" else ".bashrc"}[shell]
        out = subprocess.run([exe_shell, "-c", f'. "$HOME/{rc}"; printf %s "$PATH"'], env=env,
                             capture_output=True, text=True, check=True).stdout
        assert out.split(":")[0] == str(folder)
        assert not (tmp_path / "x").exists()  # the backtick didn't run anything

    def test_zsh_fix_honours_zdotdir(self, install, monkeypatch):
        assert '"${ZDOTDIR:-$HOME}/.zshrc"' in self.check().fix_hint

    def test_fish_uses_fish_add_path(self, install, monkeypatch):
        monkeypatch.setenv("SHELL", "/usr/local/bin/fish")
        assert self.check().fix_hint == f"fish_add_path --move {install['exe'].parent}"

    @pytest.mark.parametrize("shell,script", [("zsh", "activate"), ("fish", "activate.fish"), ("tcsh", "activate.csh")])
    def test_venv_activates_for_this_shell(self, install, tmp_path, monkeypatch, shell, script):
        install["at"](install["prefix"], venv=True)
        monkeypatch.setenv("SHELL", f"/bin/{shell}")
        r = self.check()
        assert r.fix_hint == f"source {install['exe'].parent / script}"
        assert "pipx or uv tool" in r.note

    @pytest.mark.parametrize("parts,receipt,fix", [
        ((".local", "share", "uv", "tools", "rosbag-resurrector"), True, "uv tool update-shell"),
        (("Library", "Application Support", "pipx", "venvs", "rosbag-resurrector"), False, "pipx ensurepath"),
        ((".cache", "uv", "archive-v0", "Xy12"), False,
         "uv tool install rosbag-resurrector && uv tool update-shell"),
        ((".local", "pipx", ".cache", "d059dc3"), False, "pipx install rosbag-resurrector && pipx ensurepath"),
        ((".cache", "uv", "builds-v0", ".tmpA2cW"), False,
         "uv tool install rosbag-resurrector && uv tool update-shell"),
    ], ids=["uv tool", "pipx", "uvx", "pipx run", "uv run --with"])
    def test_tool_installers_name_their_own_fix(self, install, tmp_path, parts, receipt, fix):
        prefix = tmp_path.joinpath(*parts)
        install["at"](prefix, venv=True)
        if receipt:
            (prefix / "uv-receipt.toml").write_text("")
        assert self.check().fix_hint == fix

    def test_a_venv_under_uv_tools_without_a_receipt_is_a_venv(self, install, tmp_path):
        install["at"](tmp_path / "code" / "uv" / "tools" / "myvenv", venv=True)
        assert self.check().fix_hint.startswith("source ")

    def test_custom_tool_homes(self, install, tmp_path, monkeypatch):
        monkeypatch.setenv("UV_TOOL_DIR", str(tmp_path / "mytools"))
        install["at"](tmp_path / "mytools" / "rosbag-resurrector", venv=True)
        assert self.check().fix_hint == "uv tool update-shell"
        monkeypatch.delenv("UV_TOOL_DIR")
        monkeypatch.setenv("PIPX_HOME", str(tmp_path / "apps"))
        install["at"](tmp_path / "apps" / "venvs" / "rosbag-resurrector", venv=True)
        assert self.check().fix_hint == "pipx ensurepath"

    def test_conda_envs(self, install, tmp_path):
        named = tmp_path / "miniconda3" / "envs" / "ros"
        (named / "conda-meta").mkdir(parents=True)
        install["at"](named)
        assert self.check().fix_hint == "conda activate ros"
        root = tmp_path / "miniconda3"
        (root / "conda-meta").mkdir()
        (root / "condabin").mkdir()
        install["at"](root)
        assert self.check().fix_hint == "conda activate base"
        by_path = tmp_path / "proj" / "env"
        (by_path / "conda-meta").mkdir(parents=True)
        install["at"](by_path)
        assert self.check().fix_hint == f"conda activate {by_path}"

    def test_pixi_env_says_pixi_shell(self, install, tmp_path):
        env = tmp_path / "rosproj" / ".pixi" / "envs" / "default"
        (env / "conda-meta").mkdir(parents=True)
        install["at"](env)
        assert self.check().fix_hint == f"cd {tmp_path / 'rosproj'} && pixi shell"

    def test_macos_app_gets_a_symlink_into_usr_local_bin(self, install, tmp_path, monkeypatch):
        import shlex

        app_exe = tmp_path / "RosBag Resurrector.app" / "Contents" / "MacOS" / "resurrector"
        app_exe.parent.mkdir(parents=True)
        app_exe.write_text("")
        install["at"](tmp_path, app_exe)
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        r = self.check()
        assert r.fix_hint == ("sudo mkdir -p /usr/local/bin && sudo ln -sf "
                              f"{shlex.quote(str(app_exe))} /usr/local/bin/resurrector")
        assert "Install Command" in r.note

    def test_frozen_binary_already_in_usr_local_bin_is_never_linked_to_itself(self, install, monkeypatch):
        """`ln -sf X X` on macOS replaces the binary with a link to itself."""
        from resurrector.cli.doctor import _path_fix

        monkeypatch.setattr(sys, "frozen", True, raising=False)
        fix, _ = _path_fix(Path("/usr/local/bin/resurrector"))
        assert "ln" not in fix and "/usr/local/bin" in fix

    def test_windows_fixes_escape_apostrophes(self, install, tmp_path, monkeypatch):
        from resurrector.core import invocation

        monkeypatch.setattr(invocation, "WINDOWS", True)
        install["at"](install["prefix"], write_console_script_at(tmp_path / "O'Brien" / "Scripts"))
        fix = self.check().fix_hint
        assert fix.startswith("[Environment]::SetEnvironmentVariable('Path', '")
        assert "O''Brien" in fix
        install["at"](install["prefix"], venv=True)
        assert "O''Brien" in self.check().fix_hint

    def test_source_checkout_fix_is_quoted(self, install, monkeypatch):
        import shlex

        install["exe"] = None
        monkeypatch.setattr(sys, "executable", "/Users/v/AI projects/repo/.venv/bin/python")
        r = self.check()
        assert r.status == "warn"
        assert shlex.split(r.fix_hint) == ["/Users/v/AI projects/repo/.venv/bin/python", "-m", "resurrector", "--help"]

    # --- PATH as a new terminal sees it ---

    def test_uvx_temporary_copy_on_path_is_not_a_pass(self, install, tmp_path, monkeypatch):
        prefix = tmp_path / ".cache" / "uv" / "archive-v0" / "Xy12"
        exe = write_console_script_at(prefix / "bin")
        install["at"](prefix, exe, venv=True)
        monkeypatch.setenv("PATH", os.pathsep.join([str(prefix / "bin"), "/usr/bin", "/bin"]))
        monkeypatch.setenv("UV", "/opt/homebrew/bin/uv")
        r = self.check()
        assert r.status == "warn" and r.fix_hint == "uv tool install rosbag-resurrector && uv tool update-shell"

    def test_uv_run_with_temporary_copy_on_path_is_not_a_pass(self, install, tmp_path, monkeypatch):
        """`uv run --with rosbag-resurrector` puts its overlay and the cache env under it on PATH."""
        from resurrector.core import invocation

        overlay = tmp_path / ".cache" / "uv" / "builds-v0" / ".tmpA2cW"
        archive = tmp_path / ".cache" / "uv" / "archive-v0" / "UXPh"
        write_console_script_at(archive / "bin")
        (archive / "pyvenv.cfg").write_text("")
        monkeypatch.setattr(invocation, "_package_root", lambda: archive / "lib" / "python3.13" / "site-packages")
        install["at"](overlay, write_console_script_at(overlay / "bin"), venv=True)
        monkeypatch.setenv("PATH", os.pathsep.join([str(overlay / "bin"), str(archive / "bin"), "/usr/bin"]))
        monkeypatch.setenv("UV", "/opt/homebrew/bin/uv")
        r = self.check()
        assert r.status == "warn" and r.fix_hint == "uv tool install rosbag-resurrector && uv tool update-shell"
        assert "uv run --with runs a temporary copy" in r.note

    def test_uv_run_with_on_a_project_venv_is_not_a_pass(self, install, tmp_path, monkeypatch):
        """Resurrector in the project's venv, run as `uv run --with X resurrector doctor`.

        Would catch: a pass because uv put the project's .venv/bin on PATH
        (after the overlay and the --with env) for this one command.
        uv 0.11 PATH: [overlay/bin, --with env/bin, <extends-environment>/bin, ...].
        """
        from resurrector.core import invocation

        project_venv = tmp_path / "proj" / ".venv"
        exe = write_console_script_at(project_venv / "bin")
        (project_venv / "pyvenv.cfg").write_text("")
        monkeypatch.setattr(invocation, "_package_root", lambda: project_venv / "lib" / "python3.13" / "site-packages")
        overlay = tmp_path / ".cache" / "uv" / "builds-v0" / ".tmpA2cW"
        with_env = tmp_path / ".cache" / "uv" / "archive-v0" / "UXPh"
        (overlay / "bin").mkdir(parents=True)
        (with_env / "bin").mkdir(parents=True)
        (overlay / "pyvenv.cfg").write_text(f"home = /usr/bin\nextends-environment = {project_venv}\n")
        install["at"](overlay, exe, venv=True)
        monkeypatch.setenv("UV", "/opt/homebrew/bin/uv")
        uv_added = [str(overlay / "bin"), str(with_env / "bin"), str(project_venv / "bin")]
        monkeypatch.setenv("PATH", os.pathsep.join([*uv_added, "/usr/bin", "/bin"]))
        r = self.check()
        assert r.status == "warn" and r.fix_hint == f"source {project_venv / 'bin' / 'activate'}"
        # Activated as well: still on PATH after uv run.
        monkeypatch.setenv("PATH", os.pathsep.join([*uv_added, str(project_venv / "bin"), "/usr/bin"]))
        assert self.check().status == "pass"

    def test_uv_run_puts_the_venv_first_for_one_command(self, install, monkeypatch):
        install["at"](install["prefix"], venv=True)
        venv_bin = str(install["exe"].parent)
        monkeypatch.setenv("UV", "/opt/homebrew/bin/uv")
        monkeypatch.setenv("PATH", os.pathsep.join([venv_bin, "/usr/bin", "/bin"]))
        assert self.check().status == "warn"
        # Activated as well: still on PATH after uv run.
        monkeypatch.setenv("PATH", os.pathsep.join([venv_bin, venv_bin, "/usr/bin"]))
        assert self.check().status == "pass"

    # --- another install comes first ---

    @pytest.mark.parametrize("parts,receipt", [
        ((".local", "share", "uv", "tools", "rosbag-resurrector"), True),
        (("Library", "Application Support", "pipx", "venvs", "rosbag-resurrector"), False),
    ], ids=["uv tool", "pipx"])
    def test_shadowed_tool_install_gets_a_prepend_not_a_noop(self, install, tmp_path, monkeypatch, parts, receipt):
        """update-shell / ensurepath do nothing when their folder is already on PATH."""
        prefix = tmp_path.joinpath(*parts)
        install["at"](prefix, venv=True)
        if receipt:
            (prefix / "uv-receipt.toml").write_text("")
        other = write_console_script_at(tmp_path / "other" / "bin")
        monkeypatch.setenv("PATH", os.pathsep.join([str(other.parent), str(install["exe"].parent)]))
        r = self.check()
        assert r.status == "warn"
        assert f"{other} comes first on PATH, not this install ({install['exe']})" in r.detail
        assert "update-shell" not in r.fix_hint and "ensurepath" not in r.fix_hint
        assert str(install["exe"].parent) in r.fix_hint and '"${ZDOTDIR:-$HOME}/.zshrc"' in r.fix_hint

    @pytest.mark.parametrize("parts,fix", [
        ((".cache", "uv", "archive-v0", "Xy12"), "uv tool install rosbag-resurrector && uv tool update-shell"),
        ((".local", "pipx", ".cache", "d059dc3"), "pipx install rosbag-resurrector && pipx ensurepath"),
    ], ids=["uvx", "pipx run"])
    def test_a_temporary_copy_never_goes_on_path_for_good(self, install, tmp_path, monkeypatch, parts, fix):
        # Would catch: `echo 'export PATH=~/.cache/pipx/d059dc3/bin...' >> ~/.zshrc`, a folder pipx deletes later.
        install["at"](tmp_path.joinpath(*parts), venv=True)
        other = write_console_script_at(tmp_path / "other" / "bin")
        monkeypatch.setenv("PATH", str(other.parent))
        r = self.check()
        assert r.status == "warn" and r.fix_hint == fix
        assert r.detail.startswith(f"{other} comes first on PATH, not this temporary copy ({install['exe']})")

    def test_shadowed_venv_says_activate(self, install, tmp_path, monkeypatch):
        install["at"](install["prefix"], venv=True)
        other = write_console_script_at(tmp_path / "other" / "bin")
        monkeypatch.setenv("PATH", os.pathsep.join([str(other.parent), str(install["exe"].parent)]))
        assert self.check().fix_hint == f"source {install['exe'].parent / 'activate'}"

    @pytest.mark.parametrize("other,fix", [
        ((".local", "share", "pipx", "venvs", "rosbag-resurrector", "bin"), "pipx uninstall rosbag-resurrector"),
        ((".local", "share", "uv", "tools", "rosbag-resurrector", "bin"), "uv tool uninstall rosbag-resurrector"),
        (("apps", "venvs", "rosbag-resurrector", "bin"), "pipx uninstall rosbag-resurrector"),
        (None, ""),
    ], ids=["pipx", "uv tool", "custom PIPX_HOME", "pip --user"])
    def test_shadowed_deb_install_never_puts_usr_bin_first(self, install, tmp_path, monkeypatch, other, fix):
        """The .deb installs /usr/bin/resurrector.

        Would catch: `export PATH=/usr/bin:"$PATH"`, which also puts python3,
        pip and every other system command ahead of conda, pyenv,
        /usr/local/bin and ~/.local/bin.
        """
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setenv("PIPX_HOME", str(tmp_path / "apps"))
        install["exe"] = Path("/usr/bin/resurrector")
        user_bin = tmp_path / ".local" / "bin"
        if other:  # pipx and uv tool link their venv's script into ~/.local/bin
            user_bin.mkdir(parents=True)
            (user_bin / "resurrector").symlink_to(write_console_script_at(tmp_path.joinpath(*other)))
        else:
            write_console_script_at(user_bin)
        monkeypatch.setenv("SHELL", "/bin/bash")
        monkeypatch.setenv("PATH", os.pathsep.join([str(user_bin), "/usr/local/bin", "/usr/bin", "/bin"]))
        r = self.check()
        assert r.status == "warn"
        assert r.detail.startswith(
            f"{user_bin / 'resurrector'} comes first on PATH, not this install (/usr/bin/resurrector)")
        assert "put this one first" not in r.detail
        assert r.fix_hint == fix
        assert "/usr/bin" not in r.fix_hint

    def test_version_manager_shim_is_a_pass(self, install, tmp_path, monkeypatch):
        """Never suggest putting one interpreter's bin ahead of pyenv's shims."""
        shim = write_console_script_at(tmp_path / ".pyenv" / "shims")
        monkeypatch.setenv("PATH", os.pathsep.join([str(shim.parent), "/usr/bin"]))
        r = self.check()
        assert r.status == "pass" and "shim" in r.detail and r.fix_hint == ""

    # --- rendering ---

    def test_fix_prints_whole_at_80_columns(self, install):
        """A table cell would cut a long path with an ellipsis; the fix has to copy whole."""
        import io

        from rich.console import Console

        from resurrector.cli import doctor

        r = self.check()
        assert r.status == "warn" and len(r.fix_hint) > 60
        buf = io.StringIO()
        original = doctor.Console
        doctor.Console = lambda *a, **k: Console(file=buf, width=80)
        try:
            render([CheckResult("Python", "pass", "3.12"), r])
        finally:
            doctor.Console = original
        lines = buf.getvalue().splitlines()
        assert "    " + r.fix_hint in lines
        assert not any("…" in line for line in lines if "resurrector" in line)

    def test_listed_in_its_own_tier_not_counted_as_core(self, install):
        import io

        from rich.console import Console

        from resurrector.cli import doctor

        r = next(r for r in run_all_checks() if r.name == "resurrector on PATH")
        assert r.tier == "setup" and r.status == "warn"
        buf = io.StringIO()
        original = doctor.Console
        doctor.Console = lambda *a, **k: Console(file=buf, width=200)
        try:
            passed, warned, failed = render([CheckResult("Python", "pass", "3.12"), r])
        finally:
            doctor.Console = original
        assert (passed, warned, failed) == (1, 0, 0)
        assert "Command line" in buf.getvalue() and "Core install looks good" in buf.getvalue()

    def test_what_to_do_after_the_command_comes_after_it(self, monkeypatch):
        """Would have caught: "then open a new terminal" printed above the command to run first."""
        buf = io.StringIO()
        monkeypatch.setattr("resurrector.cli.doctor.Console", lambda *a, **k: Console(file=buf, width=200))
        render([CheckResult("resurrector on PATH", "warn", "not on PATH", "pipx ensurepath", tier="setup",
                            note="then open a new terminal")])
        out = buf.getvalue()
        assert 0 < out.index("pipx ensurepath") < out.index("Then open a new terminal.")


class TestBagConverters:
    """Would have caught: "Install mcap only if you need to convert legacy bags",
    which reads like the mcap Python package every install already has."""

    @pytest.fixture
    def nothing(self, monkeypatch, tmp_path):
        from resurrector.ingest import convert

        monkeypatch.setattr(convert, "ROS_INSTALL_ROOT", tmp_path / "ros")
        monkeypatch.setattr("resurrector.cli.doctor.shutil.which", lambda name, **kw: None)
        find = importlib.util.find_spec
        monkeypatch.setattr(importlib.util, "find_spec", lambda n, *a: None if n == "rosbags" else find(n, *a))
        return tmp_path / "ros"

    @staticmethod
    def rows():
        return {r.name: r for r in run_all_checks()}

    def test_ros1_names_the_extra_and_the_tool_that_isnt_the_python_package(self, nothing):
        r = self.rows()["ROS 1 .bag files"]
        assert r.status == "warn" and "[ros1]" in r.fix_hint
        assert "https://mcap.dev/guides/cli" in r.note and "not the mcap Python package" in r.note

    def test_ros2_says_source_it_when_it_is_installed(self, nothing):
        r = self.rows()["ROS 2 .db3 bags"]
        assert "rosbags" in r.fix_hint + r.note and "--dst-storage mcap" in r.fix_hint + r.note
        assert "--src-typestore" in r.note and "https://docs.ros.org" in r.note
        (nothing / "humble").mkdir(parents=True)
        (nothing / "humble" / "setup.bash").write_text("")
        assert self.rows()["ROS 2 .db3 bags"].fix_hint == f"source {nothing}/humble/setup.bash"

    def test_a_ros2_that_cant_write_mcap_gets_the_plugins_name(self, nothing, monkeypatch):
        monkeypatch.setattr("resurrector.cli.doctor.shutil.which",
                            lambda name, **kw: "/opt/ros/humble/bin/ros2" if name == "ros2" else None)
        monkeypatch.setenv("AMENT_PREFIX_PATH", str(nothing / "humble"))
        monkeypatch.setenv("ROS_DISTRO", "humble")
        r = self.rows()["ROS 2 .db3 bags"]
        assert (r.status, r.fix_hint) == ("warn", "sudo apt install ros-humble-rosbag2-storage-mcap")
        (nothing / "humble" / "share" / "rosbag2_storage_mcap").mkdir(parents=True)
        assert self.rows()["ROS 2 .db3 bags"].status == "pass"


    @pytest.mark.skipif(sys.platform == "win32", reason="a shell script")
    @pytest.mark.parametrize("storages,status", [
        ("{sqlite3,my_test_plugin}", "warn"), ("{mcap,sqlite3}", "pass"), ("STORAGE", "pass")])
    def test_a_ros2_that_isnt_sourced_here_is_asked(self, nothing, monkeypatch, tmp_path, storages, status):
        # Would catch: "ROS 2 .db3 bags OK" for a `ros2` that runs in a container without the MCAP
        # plugin: AMENT_PREFIX_PATH isn't set here, and opening a .db3 then fails.
        ros2 = tmp_path / "ros2"
        ros2.write_text(f"#!/bin/sh\necho 'usage: ros2 bag record [-h] [-a] [-s {storages}] [-f {{s,a}}]'\n")
        ros2.chmod(0o755)
        monkeypatch.setattr("resurrector.cli.doctor.shutil.which",
                            lambda name, **kw: str(ros2) if name == "ros2" else None)
        monkeypatch.delenv("AMENT_PREFIX_PATH", raising=False)
        assert self.rows()["ROS 2 .db3 bags"].status == status


def write_console_script_at(folder):
    from tests.fixtures.console_script import write_console_script

    return write_console_script(folder)
