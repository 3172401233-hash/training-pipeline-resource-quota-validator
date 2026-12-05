"""Event-driven quota state machine.

The machine owns three pieces of state:

* ``capacity`` -- total cluster quota per resource kind (configuration);
* ``reservations`` -- every reservation record, including released ones, so
  duplicate releases can be detected and audited;
* ``stages`` -- pipeline stages, their dependencies and all attempts.

Accounting invariant::

    held[resource] == sum(reservation.held[resource] for active reservations)
    0 <= held[resource] <= capacity[resource]

The machine is intentionally faithful to a buggy event stream: a ``fail``
event never releases a reservation and a ``retry`` never touches old holds.
Leaked holds are therefore visible to :mod:`quota_state.analysis` and can be
reclaimed through explicit ``release`` / ``rollback`` events or the recovery
plan.  The machine itself never mutates history to hide the leak.
"""

import threading
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from .model import (
    Attempt,
    AttemptStatus,
    InvalidReleaseError,
    InvalidTransitionError,
    QuotaStateError,
    ReleaseResult,
    ReserveResult,
    Reservation,
    ReservationStatus,
    Stage,
    StageStatus,
    UnknownResourceError,
    normalize_amounts,
)


class QuotaStateMachine:
    """Process pipeline quota events and keep reservation accounting."""

    def __init__(
        self,
        quota: Mapping[str, int],
        stages: Optional[Iterable[Mapping[str, Any]]] = None,
    ) -> None:
        if not isinstance(quota, Mapping) or not quota:
            raise QuotaStateError("quota must be a non-empty mapping of resource -> capacity")

        self.capacity: Dict[str, int] = {}
        for resource, capacity in quota.items():
            if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 0:
                raise QuotaStateError(
                    "quota capacity for %r must be a non-negative integer" % resource
                )
            self.capacity[str(resource)] = capacity

        #: Currently occupied quota per resource (single source of truth is the
        #: reservation records; ``check_invariants`` verifies both agree).
        self.held: Dict[str, int] = {resource: 0 for resource in self.capacity}

        self.stages: Dict[str, Stage] = {}
        self.reservations: Dict[str, Reservation] = {}

        self.seq: int = 0
        self.event_log: List[Dict[str, Any]] = []

        # Observability counters used by reports and tests.
        self.duplicate_release_events: int = 0
        self.idempotent_release_skips: int = 0
        self.partial_reservation_count: int = 0
        self.rollback_count: int = 0

        self._release_id_index: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()

        for spec in stages or ():
            if not isinstance(spec, Mapping) or "stage_id" not in spec:
                raise QuotaStateError("stage spec must be a mapping with stage_id")
            self.register_stage(
                spec["stage_id"],
                depends_on=spec.get("depends_on"),
                requested=spec.get("requested"),
            )

    # ------------------------------------------------------------------
    # Basic helpers
    # ------------------------------------------------------------------

    def _next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def _log(self, event_type: str, payload: Dict[str, Any]) -> None:
        record = {"seq": self.seq, "type": event_type}
        record.update(payload)
        self.event_log.append(record)

    def _require_stage(self, stage_id: str) -> Stage:
        stage = self.stages.get(str(stage_id))
        if stage is None:
            raise QuotaStateError("unknown stage: %r" % stage_id)
        return stage

    def free(self, resource: Optional[str] = None) -> Dict[str, int]:
        """Return free quota, either for one resource or for all resources."""
        if resource is not None:
            resource = str(resource)
            if resource not in self.capacity:
                raise UnknownResourceError("quota has no resource %r" % resource)
            return {resource: self.capacity[resource] - self.held[resource]}
        return {r: self.capacity[r] - self.held[r] for r in self.capacity}

    def check_invariants(self) -> None:
        """Raise :class:`QuotaStateError` if accounting invariants break."""
        with self._lock:
            totals: Dict[str, int] = {r: 0 for r in self.capacity}
            for reservation in self.reservations.values():
                for resource, amount in reservation.held.items():
                    if amount < 0:
                        raise QuotaStateError(
                            "reservation %s holds negative %s=%d"
                            % (reservation.id, resource, amount)
                        )
                    totals[resource] = totals.get(resource, 0) + amount

                    granted = reservation.granted.get(resource, 0)
                    accounted = reservation.held.get(resource, 0) + reservation.released.get(
                        resource, 0
                    )
                    if accounted != granted:
                        raise QuotaStateError(
                            "reservation %s resource %s accounting mismatch: "
                            "granted=%d held=%d released=%d"
                            % (
                                reservation.id,
                                resource,
                                granted,
                                reservation.held.get(resource, 0),
                                reservation.released.get(resource, 0),
                            )
                        )

            for resource, total in totals.items():
                if self.held.get(resource, 0) != total:
                    raise QuotaStateError(
                        "held mismatch for %s: counter=%d reservations=%d"
                        % (resource, self.held.get(resource, 0), total)
                    )
                if total < 0 or total > self.capacity.get(resource, 0):
                    raise QuotaStateError(
                        "quota overflow for %s: held=%d capacity=%d"
                        % (resource, total, self.capacity.get(resource, 0))
                    )

    # ------------------------------------------------------------------
    # Stage registration
    # ------------------------------------------------------------------

    def register_stage(
        self,
        stage_id: str,
        depends_on: Optional[Iterable[str]] = None,
        requested: Optional[Mapping[str, int]] = None,
    ) -> Stage:
        """Register (or update) a stage with dependencies and quota request."""
        with self._lock:
            stage_id = str(stage_id)
            deps = [str(dep) for dep in (depends_on or [])]
            request = normalize_amounts(requested)

            stage = self.stages.get(stage_id)
            if stage is None:
                stage = Stage(
                    id=stage_id,
                    depends_on=deps,
                    requested=request,
                    status=StageStatus.REGISTERED,
                    registered_seq=self._next_seq(),
                )
                self.stages[stage_id] = stage
            else:
                if depends_on is not None:
                    stage.depends_on = deps
                if requested is not None:
                    stage.requested = request

            self._log(
                "register_stage",
                {
                    "stage_id": stage_id,
                    "depends_on": list(stage.depends_on),
                    "requested": dict(stage.requested),
                },
            )
            return stage

    # ------------------------------------------------------------------
    # Reservation lifecycle
    # ------------------------------------------------------------------

    def reserve(
        self,
        stage_id: str,
        amounts: Optional[Mapping[str, int]] = None,
        reservation_id: Optional[str] = None,
        attempt: Optional[int] = None,
    ) -> ReserveResult:
        """Reserve quota for a stage attempt.

        Grants ``min(requested, free)`` per resource, so an over-committed
        pool produces a *partial reservation* instead of failing the whole
        event.  A zero grant for every resource is recorded as a reservation
        with empty ``granted`` and the stage stays queued.
        """
        with self._lock:
            stage = self._require_stage(stage_id)
            requested = normalize_amounts(
                stage.requested if amounts is None else amounts
            )
            for resource in requested:
                if resource not in self.capacity:
                    raise UnknownResourceError(
                        "resource %r is not configured in quota %s"
                        % (resource, sorted(self.capacity))
                    )

            seq = self._next_seq()
            if attempt is None:
                attempt_number = stage.current_attempt if stage.current_attempt > 0 else 1
            else:
                attempt_number = int(attempt)

            attempt_record = stage.attempts.get(attempt_number)
            if attempt_record is None:
                attempt_record = Attempt(
                    number=attempt_number,
                    status=AttemptStatus.RESERVED,
                    created_seq=seq,
                )
                stage.attempts[attempt_number] = attempt_record
                if attempt_number > stage.current_attempt:
                    stage.current_attempt = attempt_number
            attempt_record.status = AttemptStatus.RESERVED

            granted: Dict[str, int] = {}
            shortfall: Dict[str, int] = {}
            for resource, wanted in requested.items():
                available = self.capacity[resource] - self.held[resource]
                grant = min(wanted, max(available, 0))
                if grant > 0:
                    granted[resource] = grant
                if grant < wanted:
                    shortfall[resource] = wanted - grant

            res_id = str(reservation_id) if reservation_id else (
                "%s--a%d--r%d" % (stage.id, attempt_number, seq)
            )
            if res_id in self.reservations:
                raise QuotaStateError("reservation id already exists: %s" % res_id)

            partial = bool(shortfall)
            reservation = Reservation(
                id=res_id,
                stage_id=stage.id,
                attempt=attempt_number,
                requested=dict(requested),
                granted=dict(granted),
                held=dict(granted),
                released={resource: 0 for resource in granted},
                status=ReservationStatus.ACTIVE,
                seq=seq,
                partial=partial,
            )
            self.reservations[res_id] = reservation
            attempt_record.reservation_ids.append(res_id)

            for resource, amount in granted.items():
                self.held[resource] += amount

            if partial:
                self.partial_reservation_count += 1

            if stage.status in (
                StageStatus.REGISTERED,
                StageStatus.READY,
                StageStatus.FAILED,
            ):
                stage.status = StageStatus.RESERVED

            self._log(
                "reserve",
                {
                    "stage_id": stage.id,
                    "reservation_id": res_id,
                    "attempt": attempt_number,
                    "requested": requested,
                    "granted": granted,
                    "shortfall": shortfall,
                    "partial": partial,
                },
            )
            return ReserveResult(
                reservation_id=res_id,
                stage_id=stage.id,
                attempt=attempt_number,
                requested=dict(requested),
                granted=dict(granted),
                shortfall=dict(shortfall),
                partial=partial,
                seq=seq,
            )

    def _find_stage_reservation(
        self,
        stage: Stage,
        reservation_id: Optional[str],
        active_only: bool = False,
    ) -> Optional[Reservation]:
        if reservation_id is not None:
            reservation = self.reservations.get(str(reservation_id))
            if reservation is None:
                raise QuotaStateError(
                    "unknown reservation: %r" % reservation_id
                )
            if reservation.stage_id != stage.id:
                raise QuotaStateError(
                    "reservation %s belongs to stage %s, not %s"
                    % (reservation.id, reservation.stage_id, stage.id)
                )
            if active_only and reservation.status == ReservationStatus.RELEASED:
                raise InvalidTransitionError(
                    "reservation %s is already released" % reservation.id
                )
            return reservation

        candidates = [
            res
            for res in self.reservations.values()
            if res.stage_id == stage.id
            and (not active_only or res.status != ReservationStatus.RELEASED)
        ]
        current = [res for res in candidates if res.attempt == stage.current_attempt]
        pool = current or candidates
        if not pool:
            return None
        return sorted(pool, key=lambda res: res.seq, reverse=True)[0]

    def start(
        self, stage_id: str, reservation_id: Optional[str] = None
    ) -> Reservation:
        """Mark a stage (and its reservation) as running."""
        with self._lock:
            stage = self._require_stage(stage_id)
            reservation = self._find_stage_reservation(
                stage, reservation_id, active_only=True
            )
            if reservation is None:
                raise InvalidTransitionError(
                    "stage %s cannot start without an active reservation" % stage.id
                )

            stage.status = StageStatus.RUNNING
            attempt_record = stage.attempts.get(reservation.attempt)
            if attempt_record is not None:
                attempt_record.status = AttemptStatus.RUNNING

            self._log(
                "start",
                {
                    "stage_id": stage.id,
                    "reservation_id": reservation.id,
                    "attempt": reservation.attempt,
                },
            )
            return reservation

    def record_usage(
        self, stage_id: str, actual: Mapping[str, int]
    ) -> Dict[str, int]:
        """Record actual resource usage reported by a running stage.

        Usage is informational for quota accounting (reservations remain the
        occupancy source of truth) but is exposed in the report so reserved
        versus consumed amounts can be compared.
        """
        with self._lock:
            stage = self._require_stage(stage_id)
            usage = normalize_amounts(actual)
            for resource in usage:
                if resource not in self.capacity:
                    raise UnknownResourceError(
                        "usage references unconfigured resource %r" % resource
                    )
            stage.actual.update(usage)
            attempt_record = stage.attempts.get(stage.current_attempt)
            if attempt_record is not None:
                attempt_record.actual.update(usage)
            self._log(
                "usage",
                {"stage_id": stage.id, "actual": dict(stage.actual)},
            )
            return dict(stage.actual)

    def complete(self, stage_id: str) -> Dict[str, Any]:
        """Mark a stage attempt completed.

        Completion does **not** release quota itself: the pipeline emits a
        separate ``release`` event (matching the real event stream this
        machine validates).  Repeated completion is idempotent.
        """
        with self._lock:
            stage = self._require_stage(stage_id)
            seq = self._next_seq()
            if stage.status == StageStatus.COMPLETED:
                self._log(
                    "complete", {"stage_id": stage.id, "idempotent": True}
                )
                return {
                    "stage_id": stage.id,
                    "status": stage.status.value,
                    "idempotent": True,
                    "seq": seq,
                }
            if stage.status not in (StageStatus.RESERVED, StageStatus.RUNNING):
                raise InvalidTransitionError(
                    "stage %s cannot complete from status %s"
                    % (stage.id, stage.status.value)
                )

            stage.status = StageStatus.COMPLETED
            attempt_record = stage.attempts.get(stage.current_attempt)
            if attempt_record is not None:
                attempt_record.status = AttemptStatus.COMPLETED
                attempt_record.ended_seq = seq

            self._log("complete", {"stage_id": stage.id})
            return {
                "stage_id": stage.id,
                "status": stage.status.value,
                "idempotent": False,
                "seq": seq,
            }

    def fail(self, stage_id: str, reason: Optional[str] = None) -> Dict[str, Any]:
        """Mark the current attempt failed.

        Reservation holds are deliberately left untouched -- this is the
        faulty behaviour that produces leaks and blocked downstream stages.
        """
        with self._lock:
            stage = self._require_stage(stage_id)
            if stage.status in (StageStatus.COMPLETED, StageStatus.ROLLED_BACK):
                raise InvalidTransitionError(
                    "stage %s cannot fail from terminal status %s"
                    % (stage.id, stage.status.value)
                )
            seq = self._next_seq()
            stage.status = StageStatus.FAILED
            attempt_record = stage.attempts.get(stage.current_attempt)
            if attempt_record is not None:
                attempt_record.status = AttemptStatus.FAILED
                attempt_record.ended_seq = seq
                attempt_record.note = reason
            self._log(
                "fail",
                {"stage_id": stage.id, "reason": reason, "attempt": stage.current_attempt},
            )
            return {
                "stage_id": stage.id,
                "status": stage.status.value,
                "attempt": stage.current_attempt,
                "seq": seq,
            }

    def retry(self, stage_id: str) -> Attempt:
        """Open a new attempt after failure.

        The previous attempt and all of its reservations stay recorded and
        occupied; the new attempt starts in ``ready`` state and the caller is
        expected to emit a fresh ``reserve`` event.
        """
        with self._lock:
            stage = self._require_stage(stage_id)
            seq = self._next_seq()
            previous_number = stage.current_attempt
            previous = stage.attempts.get(previous_number) if previous_number else None
            if previous is not None and previous.status in (
                AttemptStatus.PENDING,
                AttemptStatus.RESERVED,
                AttemptStatus.RUNNING,
            ):
                previous.status = AttemptStatus.SUPERSEDED
                previous.ended_seq = seq

            new_number = max(stage.attempts.keys(), default=0) + 1
            attempt = Attempt(
                number=new_number,
                status=AttemptStatus.PENDING,
                created_seq=seq,
            )
            stage.attempts[new_number] = attempt
            stage.current_attempt = new_number
            stage.status = StageStatus.READY

            self._log(
                "retry",
                {
                    "stage_id": stage.id,
                    "attempt": new_number,
                    "previous_attempt": previous_number,
                },
            )
            return attempt

    def rollback(
        self, stage_id: str, reason: Optional[str] = None
    ) -> Dict[str, Any]:
        """Roll a stage back and release every hold owned by the stage.

        This reclaims both the current reservation and any orphaned
        reservations from earlier attempts.  Repeated rollback is a no-op
        for accounting and is reported as idempotent.
        """
        with self._lock:
            stage = self._require_stage(stage_id)
            seq = self._next_seq()
            released_total: Dict[str, int] = {}
            applied: List[Dict[str, Any]] = []

            active = [
                reservation
                for reservation in self.reservations.values()
                if reservation.stage_id == stage.id
                and reservation.status != ReservationStatus.RELEASED
                and any(amount > 0 for amount in reservation.held.values())
            ]
            for reservation in sorted(active, key=lambda res: res.seq):
                released = {
                    resource: amount
                    for resource, amount in reservation.held.items()
                    if amount > 0
                }
                self._apply_release(reservation, released)
                for resource, amount in released.items():
                    released_total[resource] = released_total.get(resource, 0) + amount
                applied.append(
                    {"reservation_id": reservation.id, "released": released}
                )

            already_rolled_back = stage.status == StageStatus.ROLLED_BACK
            stage.status = StageStatus.ROLLED_BACK
            for attempt_record in stage.attempts.values():
                if attempt_record.status != AttemptStatus.COMPLETED:
                    attempt_record.status = AttemptStatus.ROLLED_BACK
                    if attempt_record.ended_seq is None:
                        attempt_record.ended_seq = seq

            if not already_rolled_back:
                self.rollback_count += 1

            self._log(
                "rollback",
                {
                    "stage_id": stage.id,
                    "reason": reason,
                    "released": released_total,
                    "applied": applied,
                    "idempotent": already_rolled_back,
                },
            )
            return {
                "stage_id": stage.id,
                "status": stage.status.value,
                "released": released_total,
                "applied": applied,
                "idempotent": already_rolled_back,
                "seq": seq,
            }

    # ------------------------------------------------------------------
    # Release handling (full / partial / duplicate / idempotent key)
    # ------------------------------------------------------------------

    def _resolve_release_targets(
        self,
        stage_id: Optional[str],
        reservation_id: Optional[str],
        amounts: Optional[Mapping[str, int]],
    ) -> List[Tuple[Reservation, Optional[Dict[str, int]]]]:
        if reservation_id is not None:
            reservation = self.reservations.get(str(reservation_id))
            if reservation is None:
                raise QuotaStateError(
                    "unknown reservation: %r" % reservation_id
                )
            if stage_id is not None and reservation.stage_id != str(stage_id):
                raise QuotaStateError(
                    "reservation %s belongs to stage %s"
                    % (reservation.id, reservation.stage_id)
                )
            wanted = normalize_amounts(amounts) if amounts is not None else None
            return [(reservation, wanted)]

        if stage_id is None:
            raise QuotaStateError(
                "release event must specify stage_id or reservation_id"
            )

        stage = self._require_stage(stage_id)
        active = sorted(
            (
                reservation
                for reservation in self.reservations.values()
                if reservation.stage_id == stage.id
                and reservation.status != ReservationStatus.RELEASED
                and any(amount > 0 for amount in reservation.held.values())
            ),
            key=lambda res: res.seq,
        )

        if amounts is None:
            return [(reservation, None) for reservation in active]

        wanted = normalize_amounts(amounts)
        remaining = dict(wanted)
        targets: List[Tuple[Reservation, Dict[str, int]]] = []
        for reservation in active:  # FIFO across the stage's holds
            per_reservation: Dict[str, int] = {}
            for resource, need in list(remaining.items()):
                take = min(need, reservation.held.get(resource, 0))
                if take > 0:
                    per_reservation[resource] = take
                    remaining[resource] = need - take
            if per_reservation:
                targets.append((reservation, per_reservation))

        if any(amount > 0 for amount in remaining.values()):
            raise InvalidReleaseError(
                "release amounts %s exceed active reservations of stage %s"
                % ({r: a for r, a in remaining.items() if a > 0}, stage.id)
            )
        return targets

    @staticmethod
    def _release_amounts(
        reservation: Reservation, wanted: Optional[Dict[str, int]]
    ) -> Dict[str, int]:
        if wanted is None:
            return {
                resource: amount
                for resource, amount in reservation.held.items()
                if amount > 0
            }
        released: Dict[str, int] = {}
        for resource, amount in wanted.items():
            current = reservation.held.get(resource, 0)
            if amount > current:
                raise InvalidReleaseError(
                    "cannot release %d %s from reservation %s holding %d"
                    % (amount, resource, reservation.id, current)
                )
            if amount > 0:
                released[resource] = amount
        return released

    def _apply_release(
        self, reservation: Reservation, released: Mapping[str, int]
    ) -> None:
        for resource, amount in released.items():
            reservation.held[resource] = reservation.held.get(resource, 0) - amount
            reservation.released[resource] = (
                reservation.released.get(resource, 0) + amount
            )
            self.held[resource] -= amount

        if all(amount == 0 for amount in reservation.held.values()):
            reservation.status = ReservationStatus.RELEASED
        else:
            reservation.status = ReservationStatus.PARTIALLY_RELEASED

    def release(
        self,
        stage_id: Optional[str] = None,
        reservation_id: Optional[str] = None,
        amounts: Optional[Mapping[str, int]] = None,
        release_id: Optional[str] = None,
        reason: str = "release",
    ) -> ReleaseResult:
        """Release quota.

        * Full release (no ``amounts``) frees the whole hold.
        * Partial release with ``amounts`` reduces the hold by exactly those
          amounts; repeated partial releases are additive.
        * Releasing an already-released reservation is a safe no-op counted as
          a duplicate release (quota is never freed twice).
        * A repeated ``release_id`` is deduplicated entirely (idempotent key).
        """
        with self._lock:
            seq = self._next_seq()
            if release_id is not None and release_id in self._release_id_index:
                self.idempotent_release_skips += 1
                self._log(
                    "release",
                    {"release_id": release_id, "idempotent_skip": True},
                )
                cached = self._release_id_index[release_id]
                return ReleaseResult(
                    stage_id=stage_id,
                    reservation_id=reservation_id,
                    released=dict(cached["released"]),
                    applied=[dict(item) for item in cached["applied"]],
                    duplicate=False,
                    idempotent_skip=True,
                    seq=seq,
                )

            targets = self._resolve_release_targets(stage_id, reservation_id, amounts)
            total_released: Dict[str, int] = {}
            applied: List[Dict[str, Any]] = []
            duplicate = False

            for reservation, wanted in targets:
                already_empty = (
                    reservation.status == ReservationStatus.RELEASED
                    or not any(amount > 0 for amount in reservation.held.values())
                )
                if already_empty:
                    self.duplicate_release_events += 1
                    duplicate = True
                    applied.append(
                        {
                            "reservation_id": reservation.id,
                            "released": {},
                            "duplicate": True,
                        }
                    )
                    continue

                released = self._release_amounts(reservation, wanted)
                if not released:
                    self.duplicate_release_events += 1
                    duplicate = True
                    applied.append(
                        {
                            "reservation_id": reservation.id,
                            "released": {},
                            "duplicate": True,
                        }
                    )
                    continue

                self._apply_release(reservation, released)
                for resource, amount in released.items():
                    total_released[resource] = (
                        total_released.get(resource, 0) + amount
                    )
                applied.append(
                    {
                        "reservation_id": reservation.id,
                        "released": dict(released),
                        "duplicate": False,
                    }
                )

            total_released = {
                resource: amount
                for resource, amount in total_released.items()
                if amount > 0
            }
            if release_id is not None:
                self._release_id_index[release_id] = {
                    "released": dict(total_released),
                    "applied": [dict(item) for item in applied],
                }

            self._log(
                "release",
                {
                    "stage_id": stage_id,
                    "reservation_id": reservation_id,
                    "amounts": dict(amounts) if amounts is not None else None,
                    "release_id": release_id,
                    "reason": reason,
                    "released": dict(total_released),
                    "applied": applied,
                    "duplicate": duplicate,
                },
            )
            return ReleaseResult(
                stage_id=stage_id,
                reservation_id=reservation_id,
                released=total_released,
                applied=applied,
                duplicate=duplicate,
                idempotent_skip=False,
                seq=seq,
            )

    # ------------------------------------------------------------------
    # Dict event input (JSON event logs)
    # ------------------------------------------------------------------

    def handle_dict(self, event: Mapping[str, Any]) -> Any:
        """Apply one event given as a plain mapping (as loaded from JSON)."""
        if not isinstance(event, Mapping):
            raise QuotaStateError("event must be a mapping, got %r" % type(event))
        event_type = str(event.get("type") or event.get("event") or "").strip()
        stage_id = event.get("stage_id") or event.get("stage")

        if event_type in ("register_stage", "register"):
            return self.register_stage(
                event.get("stage_id") or event.get("stage"),
                depends_on=event.get("depends_on") or event.get("dependencies"),
                requested=event.get("requested") or event.get("resources"),
            )

        if stage_id is None:
            raise QuotaStateError("event %r is missing stage_id" % event_type)

        if event_type in ("reserve", "reservation", "reserve_quota"):
            amounts = (
                event.get("amounts")
                or event.get("resources")
                or event.get("requested")
            )
            return self.reserve(
                stage_id,
                amounts=amounts,
                reservation_id=event.get("reservation_id"),
                attempt=event.get("attempt"),
            )

        if event_type in ("start", "start_stage"):
            return self.start(stage_id, reservation_id=event.get("reservation_id"))

        if event_type in ("usage", "record_usage", "actual_usage"):
            actual = event.get("actual") or event.get("usage") or event.get("resources")
            return self.record_usage(stage_id, actual or {})

        if event_type in ("complete", "complete_stage", "succeed"):
            return self.complete(stage_id)

        if event_type in ("fail", "failure", "failed"):
            return self.fail(stage_id, reason=event.get("reason"))

        if event_type in ("retry", "retry_stage"):
            return self.retry(stage_id)

        if event_type in ("rollback", "rollback_stage"):
            return self.rollback(stage_id, reason=event.get("reason"))

        if event_type in ("release", "release_quota"):
            return self.release(
                stage_id=stage_id,
                reservation_id=event.get("reservation_id"),
                amounts=event.get("amounts") or event.get("resources"),
                release_id=event.get("release_id") or event.get("idempotency_key"),
                reason=event.get("reason", "release"),
            )

        raise QuotaStateError("unknown event type: %r" % event_type)

    def apply_events(self, events: Iterable[Mapping[str, Any]]) -> List[Any]:
        """Apply a sequence of dict events in order; return per-event results."""
        return [self.handle_dict(event) for event in events]
