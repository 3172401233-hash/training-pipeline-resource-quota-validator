"""Analysis over a processed :class:`QuotaStateMachine`.

This module turns the raw event state into the three outputs required by the
task:

* ``leaked_quota`` / ``leaks`` -- quota still held by dead or superseded
  attempts (the failure-retry leak);
* ``blocked_stages`` -- stages that cannot make progress, with concrete
  dependency and per-resource shortage reasons;
* ``recovery_order`` -- an ordered, phase-grouped action plan that reclaims
  leaks first, retries failed stages in dependency order and then schedules
  waiting stages.

Everything here is read-only except :func:`apply_recovery`, which executes
the reclaim phase against the machine.
"""

from typing import Any, Dict, List, Optional, Tuple

from .machine import QuotaStateMachine
from .model import STANDARD_RESOURCES, AttemptStatus, ReservationStatus, Stage, StageStatus


def _resource_order_key(resource: str):
    """Canonical resource ordering: standard kinds first, then alphabetical."""
    try:
        return (0, STANDARD_RESOURCES.index(resource))
    except ValueError:
        return (1, resource)


def ordered_resource_dict(values: Dict[str, Any]) -> Dict[str, Any]:
    """Return a copy of ``values`` ordered by canonical resource order."""
    return {
        resource: values[resource]
        for resource in sorted(values, key=_resource_order_key)
    }


# Reason codes used in reports and recovery plans (stable public strings).
REASON_DEPENDENCY_WAITING = "dependency_waiting"
REASON_DEPENDENCY_FAILED = "dependency_failed"
REASON_STAGE_FAILED = "stage_failed_needs_retry"
REASON_QUOTA_SHORTAGE = "quota_shortage"
REASON_STAGE_ROLLED_BACK = "stage_rolled_back"


def topological_order(machine: QuotaStateMachine) -> List[str]:
    """Return stage ids in dependency-first order (deterministic).

    Ties are broken by registration sequence.  Unknown dependencies are
    ignored for ordering; cycles fall back to registration order rather than
    raising, so analysis stays available for malformed event logs.
    """
    ids = list(machine.stages.keys())
    indegree = {stage_id: 0 for stage_id in ids}
    children: Dict[str, List[str]] = {stage_id: [] for stage_id in ids}

    for stage_id, stage in machine.stages.items():
        for dependency in stage.depends_on:
            if dependency in machine.stages:
                indegree[stage_id] += 1
                children[dependency].append(stage_id)

    def registration_key(stage_id: str) -> int:
        return machine.stages[stage_id].registered_seq

    ready = sorted(
        (stage_id for stage_id in ids if indegree[stage_id] == 0),
        key=registration_key,
    )
    order: List[str] = []
    while ready:
        stage_id = ready.pop(0)
        order.append(stage_id)
        for child in sorted(children[stage_id], key=registration_key):
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
                ready.sort(key=registration_key)

    if len(order) < len(ids):  # cycle or missing bookkeeping -> stable fallback
        order.extend(stage_id for stage_id in ids if stage_id not in order)
    return order


def stage_current_hold(machine: QuotaStateMachine, stage: Stage) -> Dict[str, int]:
    """Sum active reservation holds belonging to the stage's current attempt."""
    totals: Dict[str, int] = {}
    for reservation in machine.reservations.values():
        if reservation.stage_id != stage.id:
            continue
        if reservation.attempt != stage.current_attempt:
            continue
        if reservation.status == ReservationStatus.RELEASED:
            continue
        for resource, amount in reservation.held.items():
            if amount > 0:
                totals[resource] = totals.get(resource, 0) + amount
    return totals


def stage_startable_resources(
    machine: QuotaStateMachine, stage: Stage
) -> Tuple[Dict[str, int], bool]:
    """Compute the resources the stage can start with right now.

    Returns ``(resources, reserved)`` where ``reserved`` is True when the
    answer comes from an existing active reservation of the current attempt
    and False when it is a prospective allocation against free quota.
    """
    hold = stage_current_hold(machine, stage)
    if hold:
        return dict(hold), True

    prospective: Dict[str, int] = {}
    for resource, wanted in stage.requested.items():
        available = machine.capacity.get(resource, 0) - machine.held.get(resource, 0)
        prospective[resource] = min(wanted, max(available, 0))
    return prospective, False


def find_leaks(machine: QuotaStateMachine) -> List[Dict[str, Any]]:
    """Find active reservations whose quota is no longer legitimately owned.

    A hold is leaked when its attempt is dead (failed / rolled back /
    superseded by a retry / completed without a release) or the owning stage
    is in a terminal failure-like state.  Reservations of running or
    reserved current attempts are legitimate and are not reported.
    """
    leaks: List[Dict[str, Any]] = []
    for reservation in machine.reservations.values():
        if reservation.status == ReservationStatus.RELEASED:
            continue
        amounts = {
            resource: amount
            for resource, amount in reservation.held.items()
            if amount > 0
        }
        if not amounts:
            continue

        reasons: List[str] = []
        stage = machine.stages.get(reservation.stage_id)
        if stage is None:
            reasons.append("unknown_stage")
        else:
            attempt = stage.attempts.get(reservation.attempt)
            if stage.status == StageStatus.FAILED:
                reasons.append("stage_failed")
            if stage.status == StageStatus.ROLLED_BACK:
                reasons.append("stage_rolled_back")
            if attempt is not None:
                if attempt.status == AttemptStatus.FAILED:
                    reasons.append("attempt_failed_unreleased")
                elif attempt.status == AttemptStatus.ROLLED_BACK:
                    reasons.append("attempt_rolled_back_unreleased")
                elif attempt.status == AttemptStatus.SUPERSEDED:
                    reasons.append("attempt_superseded_by_retry")
                elif attempt.status == AttemptStatus.COMPLETED:
                    reasons.append("attempt_completed_unreleased")
            if stage.current_attempt != reservation.attempt:
                reasons.append("old_attempt_hold")
            if stage.status == StageStatus.COMPLETED:
                reasons.append("completed_stage_hold")

        if reasons:
            # Deduplicate while preserving order.
            unique_reasons = list(dict.fromkeys(reasons))
            leaks.append(
                {
                    "reservation_id": reservation.id,
                    "stage_id": reservation.stage_id,
                    "attempt": reservation.attempt,
                    "seq": reservation.seq,
                    "amounts": amounts,
                    "requested": dict(reservation.requested),
                    "granted": dict(reservation.granted),
                    "reasons": unique_reasons,
                }
            )
    return leaks


def aggregate_quota(items: List[Dict[str, Any]], key: str = "amounts") -> Dict[str, int]:
    """Sum per-resource amounts across leak/blocking records."""
    total: Dict[str, int] = {}
    for item in items:
        for resource, amount in item.get(key, {}).items():
            total[resource] = total.get(resource, 0) + int(amount)
    return ordered_resource_dict(total)


def _dependency_status(machine: QuotaStateMachine, dependency: str) -> Dict[str, str]:
    stage = machine.stages.get(dependency)
    if stage is None:
        return {"stage": dependency, "status": "missing"}
    return {"stage": dependency, "status": stage.status.value}


def analyze_stages(
    machine: QuotaStateMachine, order: List[str]
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Build per-stage snapshots and the blocked-stage list."""
    stage_reports: List[Dict[str, Any]] = []
    blocked: List[Dict[str, Any]] = []

    for stage_id in order:
        stage = machine.stages[stage_id]
        startable, reserved = stage_startable_resources(machine, stage)
        for resource in stage.requested:
            startable.setdefault(resource, 0)

        shortfall = {
            resource: max(0, stage.requested.get(resource, 0) - startable.get(resource, 0))
            for resource in stage.requested
        }
        shortfall = {r: amount for r, amount in shortfall.items() if amount > 0}

        unmet_dependencies = [
            _dependency_status(machine, dep)
            for dep in stage.depends_on
            if machine.stages.get(dep) is None
            or machine.stages[dep].status != StageStatus.COMPLETED
        ]

        reasons: List[str] = []
        if unmet_dependencies:
            if any(
                item["status"] in ("failed", "rolled_back", "missing")
                for item in unmet_dependencies
            ):
                reasons.append(REASON_DEPENDENCY_FAILED)
            else:
                reasons.append(REASON_DEPENDENCY_WAITING)

        if stage.status == StageStatus.FAILED:
            reasons.append(REASON_STAGE_FAILED)

        if stage.status == StageStatus.ROLLED_BACK:
            reasons.append(REASON_STAGE_ROLLED_BACK)

        if stage.status not in (
            StageStatus.RUNNING,
            StageStatus.COMPLETED,
            StageStatus.FAILED,
            StageStatus.ROLLED_BACK,
        ) and shortfall:
            reasons.append(REASON_QUOTA_SHORTAGE)

        attempt_summaries = [
            {
                "attempt": attempt.number,
                "status": attempt.status.value,
                "reservation_ids": list(attempt.reservation_ids),
                "actual": dict(attempt.actual),
                "note": attempt.note,
            }
            for attempt in sorted(stage.attempts.values(), key=lambda item: item.number)
        ]

        report = {
            "stage_id": stage.id,
            "status": stage.status.value,
            "depends_on": list(stage.depends_on),
            "requested": dict(stage.requested),
            "reserved_current": stage_current_hold(machine, stage),
            "actual_usage": dict(stage.actual),
            "startable_resources": ordered_resource_dict(startable),
            "startable_from_reservation": reserved,
            "shortfall": shortfall,
            "unmet_dependencies": unmet_dependencies,
            "reasons": list(dict.fromkeys(reasons)),
            "attempts": attempt_summaries,
        }
        stage_reports.append(report)

        if reasons and stage.status != StageStatus.COMPLETED:
            blocked.append(report)

    return stage_reports, blocked


def build_recovery_order(
    machine: QuotaStateMachine,
    leaks: List[Dict[str, Any]],
    order: List[str],
) -> List[Dict[str, Any]]:
    """Construct the ordered recovery plan.

    Phase 1 reclaims every leaked reservation (dependency-first ordering so
    upstream leaks are freed first).  Phase 2 retries failed stages in
    topological order.  Phase 3 schedules dependency-ready stages or waits
    on unfinished dependencies.
    """
    topo_index = {stage_id: index for index, stage_id in enumerate(order)}
    actions: List[Dict[str, Any]] = []

    def add_action(**payload: Any) -> None:
        actions.append({"order": len(actions) + 1, **payload})

    sorted_leaks = sorted(
        leaks,
        key=lambda leak: (
            topo_index.get(leak["stage_id"], len(order) + leak["seq"]),
            leak["seq"],
        ),
    )
    for leak in sorted_leaks:
        add_action(
            action="release_reservation",
            phase="reclaim",
            reservation_id=leak["reservation_id"],
            stage_id=leak["stage_id"],
            attempt=leak["attempt"],
            amounts=leak["amounts"],
            reasons=leak["reasons"],
            instruction=(
                "Release the orphaned hold %s so its quota returns to the pool"
                % leak["reservation_id"]
            ),
        )

    for stage_id in order:
        stage = machine.stages[stage_id]
        if stage.status == StageStatus.FAILED:
            add_action(
                action="retry_stage",
                phase="retry",
                stage_id=stage_id,
                next_attempt=stage.current_attempt + 1,
                instruction=(
                    "Open a fresh attempt for %s after its leaked holds are reclaimed"
                    % stage_id
                ),
            )

    for stage_id in order:
        stage = machine.stages[stage_id]
        if stage.status in (
            StageStatus.COMPLETED,
            StageStatus.RUNNING,
            StageStatus.FAILED,
            StageStatus.ROLLED_BACK,
        ):
            continue

        unfinished = [
            dependency
            for dependency in stage.depends_on
            if machine.stages.get(dependency) is None
            or machine.stages[dependency].status != StageStatus.COMPLETED
        ]
        if unfinished:
            add_action(
                action="wait_for_dependencies",
                phase="schedule",
                stage_id=stage_id,
                dependencies=unfinished,
                instruction="Keep %s queued until %s complete"
                % (stage_id, ", ".join(unfinished)),
            )
            continue

        hold = stage_current_hold(machine, stage)
        missing = {
            resource: max(0, wanted - hold.get(resource, 0))
            for resource, wanted in stage.requested.items()
        }
        missing = {r: amount for r, amount in missing.items() if amount > 0}
        if missing:
            add_action(
                action="reserve_stage",
                phase="schedule",
                stage_id=stage_id,
                requested=dict(stage.requested),
                current_hold=dict(hold),
                shortfall=missing,
                instruction=(
                    "Reserve %s (partial grants are acceptable; release the partial "
                    "hold and re-reserve if the workload needs the full request)"
                    % stage_id
                ),
            )
        else:
            add_action(
                action="start_stage",
                phase="schedule",
                stage_id=stage_id,
                resources=dict(hold),
                instruction="All dependencies met and quota reserved; start %s" % stage_id,
            )

    return actions


def build_report(machine: QuotaStateMachine) -> Dict[str, Any]:
    """Build the full JSON-serialisable analysis report."""
    leaks = find_leaks(machine)
    leaked_quota = aggregate_quota(leaks)
    order = topological_order(machine)
    stages, blocked = analyze_stages(machine, order)
    recovery_order = build_recovery_order(machine, leaks, order)

    active_reservations = sum(
        1
        for reservation in machine.reservations.values()
        if reservation.status != ReservationStatus.RELEASED
        and any(amount > 0 for amount in reservation.held.values())
    )

    return {
        "status": "ok",
        "event_seq": machine.seq,
        "pipeline_order": order,
        "quota": {
            "capacity": ordered_resource_dict(machine.capacity),
            "held": ordered_resource_dict(machine.held),
            "free": ordered_resource_dict(machine.free()),
        },
        "summary": {
            "stage_count": len(machine.stages),
            "reservation_count": len(machine.reservations),
            "active_reservation_count": active_reservations,
            "partial_reservation_count": machine.partial_reservation_count,
            "duplicate_release_events": machine.duplicate_release_events,
            "idempotent_release_skips": machine.idempotent_release_skips,
            "rollback_count": machine.rollback_count,
            "leak_count": len(leaks),
            "leaked_quota": leaked_quota,
            "blocked_stage_count": len(blocked),
            "recovery_action_count": len(recovery_order),
        },
        "stages": stages,
        "leaked_quota": leaked_quota,
        "leaks": leaks,
        "blocked_stages": blocked,
        "recovery_order": recovery_order,
    }


def apply_recovery(
    machine: QuotaStateMachine, report: Optional[Dict[str, Any]] = None
) -> List[Dict[str, Any]]:
    """Execute the reclaim phase of a recovery plan.

    Releases every leaked reservation found in ``report`` (or a fresh report
    when omitted).  The retry/schedule phases are left to the caller so the
    event stream stays explicit; this function returns one record per release
    actually attempted.
    """
    if report is None:
        report = build_report(machine)

    executed: List[Dict[str, Any]] = []
    for leak in report.get("leaks", []):
        result = machine.release(
            reservation_id=leak["reservation_id"], reason="recovery_order"
        )
        executed.append(
            {
                "reservation_id": leak["reservation_id"],
                "stage_id": leak["stage_id"],
                "released": dict(result.released),
                "duplicate": result.duplicate,
            }
        )
    return executed
