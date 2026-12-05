"""Tests for the training-pipeline quota state machine.

Run from the repository root with::

    python -m unittest -v

The suite is fully local and deterministic (apart from the threaded
concurrency test, which only exercises locked accounting).
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest

from quota_state import (
    QuotaStateMachine,
    apply_recovery,
    build_report,
    find_leaks,
    load_event_file,
    run_event_file,
)
from quota_state.model import (
    InvalidReleaseError,
    QuotaStateError,
    ReservationStatus,
    StageStatus,
    UnknownResourceError,
)

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXAMPLE_FAILURE_RETRY = os.path.join(REPO_ROOT, "examples", "failure_retry.json")
EXAMPLE_HAPPY_PATH = os.path.join(REPO_ROOT, "examples", "happy_path.json")
README_PATH = os.path.join(REPO_ROOT, "README.md")


def build_failure_retry_machine():
    """Recreate the headline bug: train fails, retries, old hold leaks."""
    machine = QuotaStateMachine(
        quota={"gpu": 8, "cpu": 64, "object_storage": 2000}
    )
    machine.register_stage(
        "data_prep", [], {"cpu": 8, "object_storage": 200}
    )
    data_reservation = machine.reserve("data_prep")
    machine.start("data_prep", data_reservation.reservation_id)
    machine.record_usage("data_prep", {"cpu": 6, "object_storage": 180})
    machine.complete("data_prep")
    machine.release("data_prep")

    machine.register_stage(
        "train",
        ["data_prep"],
        {"gpu": 4, "cpu": 16, "object_storage": 500},
    )
    first = machine.reserve("train", reservation_id="train-attempt-1")
    machine.start("train", "train-attempt-1")
    machine.record_usage("train", {"gpu": 4, "cpu": 14, "object_storage": 420})
    machine.fail("train", reason="OOM on GPU 3")

    machine.retry("train")
    second = machine.reserve("train", reservation_id="train-attempt-2")
    machine.start("train", "train-attempt-2")
    machine.record_usage("train", {"gpu": 4, "cpu": 15, "object_storage": 430})

    machine.register_stage(
        "eval", ["train"], {"gpu": 4, "cpu": 16, "object_storage": 200}
    )
    machine.register_stage("publish", ["eval"], {"object_storage": 100})
    return machine, first, second


class FailureRetryRecoveryTests(unittest.TestCase):
    def test_failure_retry_leaks_old_reservation(self):
        machine, first, second = build_failure_retry_machine()
        self.assertEqual(first.reservation_id, "train-attempt-1")
        self.assertEqual(second.reservation_id, "train-attempt-2")

        report = build_report(machine)
        self.assertEqual(report["summary"]["leak_count"], 1)
        self.assertEqual(
            report["leaked_quota"],
            {"gpu": 4, "cpu": 16, "object_storage": 500},
        )
        leak = report["leaks"][0]
        self.assertEqual(leak["reservation_id"], "train-attempt-1")
        self.assertEqual(leak["stage_id"], "train")
        self.assertEqual(leak["attempt"], 1)
        self.assertIn("attempt_failed_unreleased", leak["reasons"])
        self.assertIn("old_attempt_hold", leak["reasons"])

        # The new attempt's reservation is a legitimate active hold.
        self.assertEqual(machine.held["gpu"], 8)  # 4 leaked + 4 current
        machine.check_invariants()

    def test_blocked_stages_report_dependency_and_quota_reasons(self):
        machine, _, _ = build_failure_retry_machine()
        report = build_report(machine)
        blocked = {item["stage_id"]: item for item in report["blocked_stages"]}

        self.assertIn("eval", blocked)
        eval_report = blocked["eval"]
        self.assertIn("dependency_waiting", eval_report["reasons"])
        self.assertIn("quota_shortage", eval_report["reasons"])
        self.assertEqual(eval_report["shortfall"], {"gpu": 4})
        self.assertEqual(eval_report["startable_resources"]["gpu"], 0)
        self.assertEqual(
            eval_report["unmet_dependencies"],
            [{"stage": "train", "status": "running"}],
        )

        # publish waits on eval (which is itself queued).
        self.assertIn("publish", blocked)
        self.assertIn("dependency_waiting", blocked["publish"]["reasons"])

    def test_recovery_order_reclaims_leaks_first(self):
        machine, _, _ = build_failure_retry_machine()
        report = build_report(machine)
        plan = report["recovery_order"]

        self.assertEqual(plan[0]["action"], "release_reservation")
        self.assertEqual(plan[0]["phase"], "reclaim")
        self.assertEqual(plan[0]["reservation_id"], "train-attempt-1")
        self.assertEqual(plan[0]["amounts"]["gpu"], 4)

        phases = [action["phase"] for action in plan]
        reclaim_indices = [i for i, phase in enumerate(phases) if phase == "reclaim"]
        schedule_indices = [i for i, phase in enumerate(phases) if phase == "schedule"]
        self.assertEqual(reclaim_indices, [0])
        self.assertTrue(schedule_indices)
        self.assertLess(max(reclaim_indices), min(schedule_indices))

        wait_actions = {
            action["stage_id"]: action
            for action in plan
            if action["action"] == "wait_for_dependencies"
        }
        self.assertIn("eval", wait_actions)
        self.assertIn("publish", wait_actions)

    def test_apply_recovery_reclaims_and_pipeline_can_finish(self):
        machine, _, _ = build_failure_retry_machine()
        report = build_report(machine)

        executed = apply_recovery(machine, report)
        self.assertEqual(
            [item["reservation_id"] for item in executed], ["train-attempt-1"]
        )
        self.assertEqual(executed[0]["released"], {"gpu": 4, "cpu": 16, "object_storage": 500})
        self.assertEqual(machine.held["gpu"], 4)  # only train-attempt-2 remains
        machine.check_invariants()

        # Duplicate release of the reclaimed reservation is a safe no-op.
        duplicate = machine.release(reservation_id="train-attempt-1")
        self.assertTrue(duplicate.duplicate)
        self.assertEqual(machine.duplicate_release_events, 1)
        self.assertEqual(machine.held["gpu"], 4)

        # Quota shortage for eval is gone after reclaim; only the running
        # upstream stage keeps it blocked.
        recovered_report = build_report(machine)
        blocked = {item["stage_id"]: item for item in recovered_report["blocked_stages"]}
        self.assertIn("eval", blocked)
        self.assertEqual(blocked["eval"]["reasons"], ["dependency_waiting"])
        self.assertEqual(blocked["eval"]["shortfall"], {})
        self.assertEqual(recovered_report["summary"]["leak_count"], 0)

        # Finish the healthy retry attempt and release it.
        machine.complete("train")
        machine.release(reservation_id="train-attempt-2")
        self.assertEqual(machine.held, {"gpu": 0, "cpu": 0, "object_storage": 0})

        # Eval now has all dependencies met and quota available: full grant.
        eval_reservation = machine.reserve("eval")
        self.assertFalse(eval_reservation.partial)
        self.assertEqual(
            eval_reservation.granted,
            {"gpu": 4, "cpu": 16, "object_storage": 200},
        )
        machine.start("eval", eval_reservation.reservation_id)
        machine.record_usage("eval", {"gpu": 4, "cpu": 15, "object_storage": 190})
        machine.complete("eval")
        machine.release("eval")

        publish_reservation = machine.reserve("publish")
        self.assertEqual(publish_reservation.granted, {"object_storage": 100})
        machine.start("publish", publish_reservation.reservation_id)
        machine.complete("publish")
        machine.release("publish")
        machine.check_invariants()

        final_report = build_report(machine)
        self.assertEqual(final_report["summary"]["leak_count"], 0)
        self.assertEqual(final_report["summary"]["blocked_stage_count"], 0)
        self.assertEqual(final_report["quota"]["held"], {"gpu": 0, "cpu": 0, "object_storage": 0})
        self.assertEqual(
            {stage["stage_id"]: stage["status"] for stage in final_report["stages"]},
            {
                "data_prep": "completed",
                "train": "completed",
                "eval": "completed",
                "publish": "completed",
            },
        )


class PartialAndReleaseTests(unittest.TestCase):
    def test_partial_reservation_is_reported_as_shortage(self):
        machine = QuotaStateMachine(
            quota={"gpu": 5, "cpu": 16, "object_storage": 100}
        )
        machine.register_stage(
            "partial-stage", [], {"gpu": 8, "cpu": 16, "object_storage": 100}
        )
        result = machine.reserve("partial-stage")

        self.assertTrue(result.partial)
        self.assertEqual(result.granted, {"gpu": 5, "cpu": 16, "object_storage": 100})
        self.assertEqual(result.shortfall, {"gpu": 3})

        report = build_report(machine)
        stage_report = next(
            stage for stage in report["stages"] if stage["stage_id"] == "partial-stage"
        )
        self.assertEqual(stage_report["startable_resources"]["gpu"], 5)
        self.assertEqual(stage_report["shortfall"], {"gpu": 3})
        self.assertIn("quota_shortage", stage_report["reasons"])
        self.assertEqual(report["summary"]["partial_reservation_count"], 1)
        machine.check_invariants()

    def test_partial_release_then_full_release_and_duplicate(self):
        machine = QuotaStateMachine(quota={"gpu": 5})
        machine.register_stage("p", [], {"gpu": 5})
        result = machine.reserve("p")
        reservation_id = result.reservation_id
        reservation = machine.reservations[reservation_id]

        partial = machine.release(reservation_id=reservation_id, amounts={"gpu": 2})
        self.assertEqual(partial.released, {"gpu": 2})
        self.assertEqual(reservation.held["gpu"], 3)
        self.assertEqual(reservation.released["gpu"], 2)
        self.assertEqual(reservation.status, ReservationStatus.PARTIALLY_RELEASED)
        self.assertEqual(machine.held["gpu"], 3)

        full = machine.release(reservation_id=reservation_id)
        self.assertEqual(full.released, {"gpu": 3})
        self.assertEqual(reservation.status, ReservationStatus.RELEASED)
        self.assertEqual(machine.held["gpu"], 0)

        duplicate = machine.release(reservation_id=reservation_id)
        self.assertTrue(duplicate.duplicate)
        self.assertEqual(machine.duplicate_release_events, 1)
        self.assertEqual(machine.held["gpu"], 0)
        machine.check_invariants()

    def test_release_id_is_idempotent_key(self):
        machine = QuotaStateMachine(quota={"gpu": 4})
        machine.register_stage("s", [], {"gpu": 4})
        result = machine.reserve("s")

        first = machine.release(
            reservation_id=result.reservation_id, release_id="rel-001"
        )
        self.assertEqual(first.released, {"gpu": 4})

        second = machine.release(
            reservation_id=result.reservation_id, release_id="rel-001"
        )
        self.assertTrue(second.idempotent_skip)
        self.assertEqual(machine.idempotent_release_skips, 1)
        self.assertEqual(machine.held["gpu"], 0)

        third = machine.release(reservation_id=result.reservation_id)
        self.assertTrue(third.duplicate)
        self.assertEqual(machine.duplicate_release_events, 1)

    def test_stage_level_partial_release_fifo(self):
        machine = QuotaStateMachine(quota={"gpu": 8})
        machine.register_stage("stage", [], {"gpu": 4})
        first = machine.reserve("stage", reservation_id="hold-1")
        machine.fail("stage")
        machine.retry("stage")
        second = machine.reserve("stage", reservation_id="hold-2")
        self.assertEqual(machine.held["gpu"], 8)

        # Stage-level partial release of 5 GPUs consumes the oldest hold first
        # (4 from hold-1) then 1 from hold-2.
        result = machine.release(stage_id="stage", amounts={"gpu": 5})
        self.assertEqual(result.released, {"gpu": 5})
        self.assertEqual(machine.reservations["hold-1"].status, ReservationStatus.RELEASED)
        self.assertEqual(machine.reservations["hold-2"].held["gpu"], 3)
        self.assertEqual(machine.held["gpu"], 3)

        with self.assertRaises(InvalidReleaseError):
            machine.release(stage_id="stage", amounts={"gpu": 99})
        machine.check_invariants()

    def test_over_release_against_reservation_rejected(self):
        machine = QuotaStateMachine(quota={"gpu": 2})
        machine.register_stage("s", [], {"gpu": 2})
        result = machine.reserve("s")
        with self.assertRaises(InvalidReleaseError):
            machine.release(reservation_id=result.reservation_id, amounts={"gpu": 3})
        self.assertEqual(machine.held["gpu"], 2)

    def test_unknown_resource_rejected(self):
        machine = QuotaStateMachine(quota={"gpu": 1})
        machine.register_stage("s", [], {"tpu": 1})
        with self.assertRaises(UnknownResourceError):
            machine.reserve("s")

    def test_unknown_event_type_raises(self):
        machine = QuotaStateMachine(quota={"gpu": 1})
        with self.assertRaises(QuotaStateError):
            machine.handle_dict({"type": "teleport"})


class ConcurrentStageTests(unittest.TestCase):
    def test_interleaved_concurrent_stages_share_quota(self):
        machine = QuotaStateMachine(
            quota={"gpu": 8, "cpu": 64, "object_storage": 2000}
        )
        machine.register_stage("A", [], {"gpu": 4, "cpu": 16, "object_storage": 500})
        machine.register_stage("B", [], {"gpu": 4, "cpu": 16, "object_storage": 500})
        machine.register_stage("C", [], {"gpu": 2, "cpu": 8, "object_storage": 100})

        reservation_a = machine.reserve("A")
        reservation_b = machine.reserve("B")
        machine.start("A", reservation_a.reservation_id)
        machine.record_usage("A", {"gpu": 4, "cpu": 15, "object_storage": 480})
        machine.start("B", reservation_b.reservation_id)
        machine.record_usage("B", {"gpu": 4, "cpu": 15, "object_storage": 480})

        self.assertEqual(machine.held, {"gpu": 8, "cpu": 32, "object_storage": 1000})
        self.assertEqual(build_report(machine)["summary"]["leak_count"], 0)
        self.assertEqual(machine.stages["A"].status, StageStatus.RUNNING)
        self.assertEqual(machine.stages["B"].status, StageStatus.RUNNING)

        # Pool is full on GPU: C gets a zero-GPU partial grant.
        partial_c = machine.reserve("C")
        self.assertTrue(partial_c.partial)
        self.assertEqual(partial_c.granted.get("gpu", 0), 0)
        self.assertEqual(partial_c.shortfall["gpu"], 2)

        # A finishes and reclaims its GPU; C's partial hold is replaced.
        machine.complete("A")
        machine.release(reservation_id=reservation_a.reservation_id)
        self.assertEqual(machine.held["gpu"], 4)  # B holds 4; C holds no GPU

        machine.release(reservation_id=partial_c.reservation_id)
        full_c = machine.reserve("C")
        self.assertFalse(full_c.partial)
        self.assertEqual(full_c.granted["gpu"], 2)
        machine.start("C", full_c.reservation_id)

        # B is still running concurrently while C starts.
        self.assertEqual(machine.stages["B"].status, StageStatus.RUNNING)
        self.assertEqual(machine.stages["C"].status, StageStatus.RUNNING)

        machine.complete("B")
        machine.release(reservation_id=reservation_b.reservation_id)
        machine.complete("C")
        machine.release(stage_id="C")

        self.assertEqual(machine.held, {"gpu": 0, "cpu": 0, "object_storage": 0})
        machine.check_invariants()
        report = build_report(machine)
        self.assertEqual(report["summary"]["leak_count"], 0)
        self.assertEqual(report["summary"]["blocked_stage_count"], 0)

    def test_threaded_stage_events_keep_accounting_consistent(self):
        machine = QuotaStateMachine(quota={"gpu": 4, "cpu": 16})
        errors = []
        barrier = threading.Barrier(4)

        def worker(index):
            try:
                stage_id = "worker-%d" % index
                machine.register_stage(stage_id, [], {"gpu": 1, "cpu": 4})
                barrier.wait(timeout=10)
                reservation = machine.reserve(stage_id)
                machine.start(stage_id, reservation.reservation_id)
                machine.record_usage(stage_id, {"gpu": 1, "cpu": 3})
                machine.complete(stage_id)
                machine.release(stage_id)
            except Exception as exc:  # pragma: no cover - reported as failure
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(errors, [])
        self.assertEqual(machine.held, {"gpu": 0, "cpu": 0})
        machine.check_invariants()
        self.assertEqual(build_report(machine)["summary"]["leak_count"], 0)


class RollbackAndOrderTests(unittest.TestCase):
    def test_rollback_releases_all_attempt_holds(self):
        machine = QuotaStateMachine(quota={"gpu": 8})
        machine.register_stage("job", [], {"gpu": 4})
        machine.reserve("job", reservation_id="job-a1")
        machine.fail("job", reason="bad data")
        machine.retry("job")
        machine.reserve("job", reservation_id="job-a2")

        self.assertEqual(
            [leak["reservation_id"] for leak in find_leaks(machine)], ["job-a1"]
        )

        outcome = machine.rollback("job", reason="pipeline aborted")
        self.assertEqual(outcome["released"], {"gpu": 8})
        self.assertEqual(machine.held["gpu"], 0)
        self.assertEqual(machine.stages["job"].status, StageStatus.ROLLED_BACK)
        self.assertEqual(find_leaks(machine), [])
        machine.check_invariants()

        repeated = machine.rollback("job")
        self.assertTrue(repeated["idempotent"])
        self.assertEqual(machine.held["gpu"], 0)

    def test_recovery_order_is_topological_for_multiple_leaks(self):
        machine = QuotaStateMachine(quota={"gpu": 8})
        machine.register_stage("A", [], {"gpu": 2})
        machine.register_stage("B", ["A"], {"gpu": 2})
        machine.register_stage("C", ["B"], {"gpu": 2})

        machine.reserve("A", reservation_id="A-old")
        machine.fail("A")
        machine.retry("A")
        machine.reserve("A", reservation_id="A-new")  # current legitimate hold

        machine.reserve("B", reservation_id="B-hold")
        machine.start("B", "B-hold")
        machine.complete("B")  # completed but release missing -> leak

        machine.reserve("C", reservation_id="C-hold")
        machine.start("C", "C-hold")
        machine.complete("C")  # completed but release missing -> leak

        report = build_report(machine)
        release_actions = [
            action["reservation_id"]
            for action in report["recovery_order"]
            if action["action"] == "release_reservation"
        ]
        self.assertEqual(release_actions, ["A-old", "B-hold", "C-hold"])
        self.assertEqual(report["leaked_quota"], {"gpu": 6})

        executed = apply_recovery(machine, report)
        self.assertEqual(
            sorted(item["reservation_id"] for item in executed),
            ["A-old", "B-hold", "C-hold"],
        )
        # Only A's current attempt hold (A-new, 2 GPUs) remains.
        self.assertEqual(machine.held["gpu"], 2)
        machine.check_invariants()

    def test_completed_without_release_is_a_leak(self):
        machine = QuotaStateMachine(quota={"gpu": 2})
        machine.register_stage("done", [], {"gpu": 2})
        reservation = machine.reserve("done")
        machine.start("done", reservation.reservation_id)
        machine.complete("done")

        leaks = find_leaks(machine)
        self.assertEqual(len(leaks), 1)
        self.assertIn("attempt_completed_unreleased", leaks[0]["reasons"])
        self.assertEqual(build_report(machine)["leaked_quota"], {"gpu": 2})

        machine.release("done")
        self.assertEqual(find_leaks(machine), [])


class EventFileAndCliTests(unittest.TestCase):
    def test_example_failure_retry_file_report(self):
        data = load_event_file(EXAMPLE_FAILURE_RETRY)
        report = run_event_file(data)

        self.assertEqual(report["summary"]["leak_count"], 1)
        self.assertEqual(report["leaked_quota"]["gpu"], 4)
        self.assertEqual(report["leaks"][0]["reservation_id"], "train-attempt-1")
        blocked_ids = {stage["stage_id"] for stage in report["blocked_stages"]}
        self.assertEqual(blocked_ids, {"eval", "publish"})
        self.assertEqual(report["recovery_order"][0]["action"], "release_reservation")
        self.assertEqual(
            report["recovery_order"][0]["reservation_id"], "train-attempt-1"
        )

    def test_example_happy_path_has_no_leaks_or_blocked(self):
        data = load_event_file(EXAMPLE_HAPPY_PATH)
        report = run_event_file(data)
        self.assertEqual(report["summary"]["leak_count"], 0)
        self.assertEqual(report["summary"]["blocked_stage_count"], 0)
        self.assertEqual(report["quota"]["held"], {"gpu": 0, "cpu": 0, "object_storage": 0})
        self.assertTrue(
            all(stage["status"] == "completed" for stage in report["stages"])
        )

    def test_cli_prints_json_report(self):
        process = subprocess.run(
            [sys.executable, "-m", "quota_state", EXAMPLE_FAILURE_RETRY],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        report = json.loads(process.stdout)
        self.assertEqual(report["status"], "ok")
        self.assertEqual(report["summary"]["leak_count"], 1)

    def test_cli_apply_recovery_writes_post_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_path = os.path.join(temp_dir, "report.json")
            process = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "quota_state",
                    EXAMPLE_FAILURE_RETRY,
                    "--output",
                    output_path,
                    "--apply-recovery",
                ],
                cwd=REPO_ROOT,
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(process.returncode, 0, process.stderr)
            with open(output_path, "r", encoding="utf-8") as handle:
                saved = json.load(handle)
            self.assertEqual(saved["summary"]["leak_count"], 1)
            self.assertEqual(saved["post_recovery_report"]["summary"]["leak_count"], 0)
            self.assertEqual(saved["post_recovery_report"]["quota"]["held"]["gpu"], 4)

    def test_cli_reads_events_from_stdin(self):
        with open(EXAMPLE_HAPPY_PATH, "r", encoding="utf-8") as handle:
            payload = handle.read()
        process = subprocess.run(
            [sys.executable, "-m", "quota_state"],
            cwd=REPO_ROOT,
            input=payload,
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        report = json.loads(process.stdout)
        self.assertEqual(report["summary"]["leak_count"], 0)

    def test_readme_documents_local_no_cluster(self):
        with open(README_PATH, "r", encoding="utf-8") as handle:
            readme = handle.read()
        self.assertIn("python -m unittest", readme)
        self.assertIn("不连接", readme)


if __name__ == "__main__":
    unittest.main(verbosity=2)
