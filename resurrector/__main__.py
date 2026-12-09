"""``python -m resurrector``: the ``resurrector`` command, through this interpreter.

Works whether or not the console script is on PATH, so it's the fallback
:func:`resurrector.core.invocation.self_command` names when this process
wasn't started by the script.
"""

if __name__ == "__main__":  # importing this module (e.g. PyInstaller's submodule scan) runs nothing
    from resurrector.cli.main import app

    app(prog_name="resurrector")
