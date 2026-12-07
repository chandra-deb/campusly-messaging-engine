"""Read-only adapters for the frozen F3.1 collectors.

The F3.1 scripts are historical evidence inputs.  This module imports them by
path instead of editing or vendoring them, so a telemetry change cannot alter
the accepted F3.1 harness.  Only pure parser/fact helpers are used here; the
F3.1 ``main`` functions are never called.

Loading a file whose directory name contains a dot (``scripts/f3.1``) is not
possible with a normal import statement, hence ``importlib``.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[3]


def _load(relative: str, name: str) -> ModuleType:
    path = ROOT / relative
    if not path.is_file():
        raise RuntimeError(f"missing frozen F3.1 helper: {relative}")
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load frozen F3.1 helper: {relative}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


COLLECT_METRICS = _load("scripts/f3.1/collect_metrics.py", "_f32_f31_collect_metrics")
HOST_QUALIFY = _load("scripts/host_qualify.py", "_f32_f31_host_qualify")

# Stable public helpers from the F3.1 collector.
cpu_times = COLLECT_METRICS.cpu_times
swap_counters = COLLECT_METRICS.swap_counters
parse_env = COLLECT_METRICS.parse_env
parse_size = COLLECT_METRICS.parse_size
prometheus_values = COLLECT_METRICS.prometheus_values


def host_qualify() -> ModuleType:
    """Return the frozen host-qualification module for fact/check reuse."""

    return HOST_QUALIFY
