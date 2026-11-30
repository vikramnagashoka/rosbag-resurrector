"""Resurrector for coding agents: bounded, typed tools over bag files.

- :mod:`resurrector.agent.tools`: the tools and :func:`~resurrector.agent.tools.call`.
- :mod:`resurrector.agent.budget`: the output contract (results bounded in bytes).
- :mod:`resurrector.agent.cache`: whole-bag passes cached on disk.
- :mod:`resurrector.agent.server`: ``resurrector mcp``.

Example::

    from resurrector.agent.tools import call
    call("bag_summary", {"bag": "run.mcap"})
"""
