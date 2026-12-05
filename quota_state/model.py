"""Domain model, enums and error types for the quota state machine.

Compatibility: Python 3.8.2+.  Only the standard library is used.

Quota amounts are non-negative integers expressed in caller-chosen units
(number of GPUs, CPU cores, object-storage GiB, ...).  Integer arithmetic
keeps reservation accounting exact and makes leaked-quota assertions
deterministic.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


RESOURCE_GPU = "gpu"
RESOURCE_CPU = "cpu"
RESOURCE_OBJECT_STORAGE = "object_storage"

#: Resource kinds understood out of the box (a quota file may add more).
STANDARD_RESOURCES = (RESOURCE_GPU, RESOURCE_CPU, RESOURCE_OBJECT_STORAGE)


class QuotaStateError(Exception):
    """Base class for all quota state machine errors."""


class UnknownResourceError(QuotaStateError):
    """An event references a resource kind that has no quota capacity."""


class InvalidTransitionError(QuotaStateError):
    """An event is not allowed for the current stage/attempt state."""


class InvalidReleaseError(QuotaStateError):
    """A release requests more quota than the reservation currently holds."""


class StageStatus(str, Enum):
    """Lifecycle status of a pipeline stage."""

    REGISTERED = "registered"
    READY = "ready"
    RESERVED = "reserved"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


class AttemptStatus(str, Enum):
    """Lifecycle status of one stage attempt (a retry creates a new attempt)."""

    PENDING = "pending"
    RESERVED = "reserved"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    SUPERSEDED = "superseded"


class ReservationStatus(str, Enum):
    """Accounting status of one reservation record."""

    ACTIVE = "active"
    PARTIALLY_RELEASED = "partially_released"
    RELEASED = "released"


def normalize_amounts(amounts: Optional[Dict[str, Any]]) -> Dict[str, int]:
    """Validate and normalise a resource->amount mapping.

    Returns a fresh dict containing only positive integer amounts.  ``None``
    is treated as an empty mapping.  Booleans are rejected because ``bool``
    is an ``int`` subclass and would silently become 0/1 quota.
    """
    if amounts is None:
        return {}
    if not isinstance(amounts, dict):
        raise QuotaStateError("resource amounts must be a mapping of resource -> integer")
    normalized: Dict[str, int] = {}
    for resource, value in amounts.items():
        if isinstance(value, bool) or not isinstance(value, int):
            raise QuotaStateError(
                "amount for resource %r must be an integer, got %r" % (resource, value)
            )
        if value < 0:
            raise QuotaStateError("amount for resource %r must be non-negative" % resource)
        if value > 0:
            normalized[str(resource)] = value
    return normalized


@dataclass
class Attempt:
    """One execution attempt of a stage (retries allocate a new number)."""

    number: int
    status: AttemptStatus = AttemptStatus.PENDING
    reservation_ids: List[str] = field(default_factory=list)
    actual: Dict[str, int] = field(default_factory=dict)
    created_seq: int = 0
    ended_seq: Optional[int] = None
    note: Optional[str] = None


@dataclass
class Reservation:
    """A quota hold owned by one stage attempt.

    ``requested`` is what the stage asked for, ``granted`` is what the pool
    could give at reserve time (may be smaller -> partial reservation), and
    ``held`` is the amount still occupied after partial/full releases.
    """

    id: str
    stage_id: str
    attempt: int
    requested: Dict[str, int]
    granted: Dict[str, int]
    held: Dict[str, int]
    released: Dict[str, int]
    status: ReservationStatus
    seq: int
    partial: bool = False
    note: Optional[str] = None


@dataclass
class Stage:
    """A pipeline stage with its dependency list and all attempts."""

    id: str
    depends_on: List[str]
    requested: Dict[str, int]
    status: StageStatus
    registered_seq: int
    current_attempt: int = 0
    attempts: Dict[int, Attempt] = field(default_factory=dict)
    actual: Dict[str, int] = field(default_factory=dict)


@dataclass
class ReserveResult:
    """Outcome of a ``reserve`` event."""

    reservation_id: Optional[str]
    stage_id: str
    attempt: int
    requested: Dict[str, int]
    granted: Dict[str, int]
    shortfall: Dict[str, int]
    partial: bool
    seq: int


@dataclass
class ReleaseResult:
    """Outcome of a ``release`` event."""

    stage_id: Optional[str]
    reservation_id: Optional[str]
    released: Dict[str, int]
    applied: List[Dict[str, Any]]
    duplicate: bool
    idempotent_skip: bool
    seq: int
