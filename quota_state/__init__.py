"""Quota state machine for staged training pipelines.

The package is a local, event-driven simulator of GPU / CPU / object-storage
quota reservations.  It never connects to a cluster, scheduler, GPU driver or
object-storage service; all state is an in-process event log.

Public entry points
-------------------
:class:`QuotaStateMachine`
    Event-driven quota state machine.
:func:`build_report`
    Compute per-stage startable resources, leaked quota, blocked stages and
    the recovery order.
:func:`apply_recovery`
    Execute the reclaim phase of a recovery plan (release leaked holds).
:func:`load_event_file` / :func:`main`
    JSON event-log command line interface.
"""

from .analysis import apply_recovery, build_report, find_leaks, topological_order
from .cli import load_event_file, main, run_event_file
from .machine import QuotaStateMachine
from .model import (
    STANDARD_RESOURCES,
    AttemptStatus,
    InvalidReleaseError,
    InvalidTransitionError,
    QuotaStateError,
    ReleaseResult,
    ReserveResult,
    ReservationStatus,
    StageStatus,
    UnknownResourceError,
)

__version__ = "1.0.0"

__all__ = [
    "QuotaStateMachine",
    "build_report",
    "find_leaks",
    "topological_order",
    "apply_recovery",
    "load_event_file",
    "main",
    "run_event_file",
    "STANDARD_RESOURCES",
    "StageStatus",
    "AttemptStatus",
    "ReservationStatus",
    "QuotaStateError",
    "UnknownResourceError",
    "InvalidTransitionError",
    "InvalidReleaseError",
    "ReserveResult",
    "ReleaseResult",
    "__version__",
]
