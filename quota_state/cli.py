"""Command line interface for the quota state machine.

Usage::

    python -m quota_state examples/failure_retry.json
    python -m quota_state events.json --output report.json
    cat events.json | python -m quota_state

The CLI is purely local: it reads a JSON event log, runs the in-process
state machine and prints the analysis report as JSON.  It never connects to
any cluster or external service.
"""

import argparse
import dataclasses
import json
import sys
from enum import Enum
from typing import Any, Dict, List, Optional, TextIO

from .analysis import apply_recovery, build_report
from .machine import QuotaStateMachine
from .model import QuotaStateError


def load_event_file(path: str) -> Dict[str, Any]:
    """Load and validate the top-level structure of a JSON event file."""
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise QuotaStateError("event file must contain a JSON object")
    if "quota" not in data or not isinstance(data["quota"], dict):
        raise QuotaStateError("event file must contain a 'quota' object")
    events = data.get("events", [])
    if not isinstance(events, list):
        raise QuotaStateError("'events' must be a list")
    return data


def run_event_file(
    data: Dict[str, Any],
    *,
    apply_recovery_if_requested: bool = False,
) -> Dict[str, Any]:
    """Build a machine from event-file data, process events and report."""
    machine = QuotaStateMachine(quota=data["quota"], stages=data.get("stages"))
    results: List[Any] = []
    for index, event in enumerate(data.get("events", [])):
        try:
            results.append(machine.handle_dict(event))
        except QuotaStateError as exc:
            raise QuotaStateError(
                "event #%d (%s) failed: %s"
                % (index, event.get("type") if isinstance(event, dict) else "?", exc)
            ) from exc

    report = build_report(machine)
    report["event_results"] = [_result_summary(result) for result in results]
    if apply_recovery_if_requested:
        report["recovery_executed"] = apply_recovery(machine, report)
        report["post_recovery_report"] = build_report(machine)
    return report


def _result_summary(result: Any) -> Dict[str, Any]:
    """Best-effort JSON-friendly summary of a handler return value."""
    if result is None or isinstance(result, (str, int, float, bool)):
        return {"result": result}
    if hasattr(result, "__dict__"):
        return {
            "result": {
                key: value
                for key, value in vars(result).items()
                if not key.startswith("_")
            }
        }
    if isinstance(result, dict):
        return {"result": result}
    return {"result": str(result)}


def json_default(obj: Any) -> Any:
    """JSON fallback for dataclasses and enums embedded in event results."""
    if isinstance(obj, Enum):
        return obj.value
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return dataclasses.asdict(obj)
    if hasattr(obj, "value") and isinstance(obj.value, (str, int, float, bool)):
        return obj.value
    raise TypeError("Object of type %s is not JSON serializable" % type(obj).__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m quota_state",
        description=(
            "Local quota state machine for staged training pipelines. "
            "Reads JSON events and reports leaked quota, blocked stages and "
            "the recovery order. No cluster connection is made."
        ),
    )
    parser.add_argument(
        "event_file",
        nargs="?",
        help="path to the JSON event log (omit to read JSON from stdin)",
    )
    parser.add_argument(
        "--output", "-o",
        help="write the JSON report to this file instead of stdout",
    )
    parser.add_argument(
        "--apply-recovery",
        action="store_true",
        help="after analysis, execute the reclaim phase and include the "
        "post-recovery report",
    )
    return parser


def main(argv: Optional[List[str]] = None, stdin: Optional[TextIO] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    stdin = stdin if stdin is not None else sys.stdin

    try:
        if args.event_file:
            data = load_event_file(args.event_file)
        else:
            data = json.load(stdin)
        report = run_event_file(data, apply_recovery_if_requested=args.apply_recovery)
    except (OSError, ValueError, QuotaStateError) as exc:
        print("quota_state: error: %s" % exc, file=sys.stderr)
        return 2

    text = (
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
            sort_keys=False,
            default=json_default,
        )
        + "\n"
    )
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text)
        print("report written to %s" % args.output, file=sys.stderr)
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
