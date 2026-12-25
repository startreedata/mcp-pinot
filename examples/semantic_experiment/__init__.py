"""Offline harness for the six-arm semantic layer experiment.

It plans the trials of the 140-case benchmark (and an optional partner set), collects
final answers as text from an approved offline runner or from a recorded file, and
analyses them with the scorer of ``mcp_pinot.semantic.evaluation``. It makes no network
or model call of its own. See docs/semantic-experiment.md.
"""
