"""No test reads or writes the real ``~/.resurrector``: its index, its cache of
health checks, its bags. A test about the default place sets or clears
``RESURRECTOR_HOME`` itself.

Command output is plain text here, on GitHub's runners too."""

import os

import pytest

# Typer reads these once, when it is imported, and then colours everything it
# prints: "--after" comes out as "-", an escape, "-after", and no test finds it.
for _name in ("GITHUB_ACTIONS", "FORCE_COLOR", "PY_COLORS"):
    os.environ.pop(_name, None)


@pytest.fixture(scope="session", autouse=True)
def _own_resurrector_home(tmp_path_factory):
    before = {name: os.environ.pop(name, None) for name in ("RESURRECTOR_HOME", "RESURRECTOR_DB_PATH")}
    os.environ["RESURRECTOR_HOME"] = str(tmp_path_factory.mktemp("resurrector-home"))
    yield
    del os.environ["RESURRECTOR_HOME"]
    os.environ.update({name: value for name, value in before.items() if value is not None})
