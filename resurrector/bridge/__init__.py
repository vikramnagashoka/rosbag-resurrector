"""Resurrector Bridge — stream bag data over WebSocket for live visualization.

Speaks PlotJuggler's bridge protocol (3.16 and newer) and flat JSON on the same
address, and includes a built-in web viewer.

Modes:
- Playback: replay recorded MCAP bags at configurable speed
- Live: relay ROS 2 topics in real time (needs a shell with ROS 2 sourced)

Usage:
    resurrector bridge playback experiment.mcap --port 9090
    resurrector bridge live --port 9090
"""
