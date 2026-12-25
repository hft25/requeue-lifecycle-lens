from __future__ import annotations

import unittest
from dataclasses import replace

from lens import invariants
from lens.fuzz import FuzzFailure, LensSim, replay, run_fuzz
from lens.model import Guards, SampleKey, World, begin_run, depart_queue, finish_run, snapshot_requeue_state


class FuzzTests(unittest.TestCase):
    def test_random_interleavings_keep_all_invariants(self):
        report = run_fuzz(seeds=60, steps=180)
        self.assertTrue(report.ok, report.first_failure)
        self.assertEqual(report.failures, 0)
        self.assertGreater(report.events, 500)
        self.assertGreater(report.closes, 30)
        # every accept outcome except unknown is exercised by the walk
        for outcome in ("accepted", "already_pending", "stale", "closed"):
            self.assertGreater(report.outcomes[outcome], 0, outcome)
        # withdraw, un-cancel and abandon all occur
        for op in ("cancel_queued", "uncancel", "cancel_before_start", "abandon", "discard"):
            self.assertGreater(report.ops[op], 0, op)

    def test_fuzz_is_deterministic(self):
        first = run_fuzz(seeds=5, steps=120)
        second = run_fuzz(seeds=5, steps=120)
        self.assertEqual(first.events, second.events)
        self.assertEqual(first.ops, second.ops)
        self.assertEqual(first.outcomes, second.outcomes)
        self.assertEqual(replay(3, 120), replay(3, 120))

    def test_disabled_disarm_guard_is_caught(self):
        report = run_fuzz(seeds=120, steps=200,
                          guards=replace(Guards(), disarm_on_withdraw=False),
                          stop_on_first=True)
        self.assertFalse(report.ok)
        failure = report.first_failure
        self.assertIsInstance(failure, FuzzFailure)
        self.assertTrue(failure.violations)

    def test_disabled_stale_guard_is_caught(self):
        report = run_fuzz(seeds=120, steps=200,
                          guards=replace(Guards(), stale_guard=False),
                          stop_on_first=True)
        self.assertFalse(report.ok)
        self.assertIsInstance(report.first_failure, FuzzFailure)

    def test_disabled_closed_rollback_is_caught(self):
        report = run_fuzz(seeds=120, steps=200,
                          guards=replace(Guards(), closed_rollback=False),
                          stop_on_first=True)
        self.assertFalse(report.ok)
        self.assertIsInstance(report.first_failure, FuzzFailure)

    def test_witness_trace_replays_to_same_failure(self):
        report = run_fuzz(seeds=200, steps=200,
                          guards=replace(Guards(), disarm_on_withdraw=False),
                          stop_on_first=True)
        failure = report.first_failure
        self.assertIsNotNone(failure)
        # replay the witness seed from scratch and confirm the same operation fails
        sim = LensSim(failure.seed)
        sim.world.guards = replace(Guards(), disarm_on_withdraw=False)
        caught = None
        try:
            for _ in range(200):
                op, _a, _o = sim.step()
                if op == "idle":
                    break
                bad = invariants.check(sim.world)
                if bad:
                    caught = (op, bad)
                    break
        except AssertionError as exc:  # pragma: no cover - defensive
            self.fail(f"unexpected assertion: {exc}")
        self.assertIsNotNone(caught)
        self.assertEqual(caught[0], failure.op)
        self.assertTrue(caught[1])


class InvariantSensitivityTests(unittest.TestCase):
    def test_detects_negative_counter(self):
        world = World()
        world.seed([(0, 1, "q0")])
        world.counters["completed"] = -1
        bad = invariants.check(world)
        self.assertTrue(any("completed < 0" in v for v in bad), bad)

    def test_detects_counter_above_total(self):
        world = World()
        world.seed([(0, 1, "q0")])
        world.counters["error"] = 2
        bad = invariants.check(world)
        self.assertTrue(any("exceed total" in v for v in bad), bad)

    def test_detects_unretracted_progress_score(self):
        world = World()
        world.seed([(0, 1, "q0"), (1, 1, "q1")])
        run = world.scheduler.seeds[0]
        begin_run(world, run)
        depart_queue(world, run)
        finish_run(world, run, "error", {"acc": 0.0})
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        world.progress_results[(0, 1)] = {"acc": 0.0}
        bad = invariants.check(world)
        self.assertTrue(any("still has superseded progress score" in v for v in bad), bad)

    def test_detects_terminal_rerun_still_owning_key(self):
        world = World()
        world.seed([(0, 1, "q0"), (1, 1, "q1")])
        run = world.scheduler.seeds[0]
        begin_run(world, run)
        depart_queue(world, run)
        finish_run(world, run, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        depart_queue(world, entry)
        finish_run(world, entry, "completed", {"acc": 1.0})
        self.assertEqual(invariants.check(world), [])
        world.requeue._current_run[SampleKey("q0", 1)] = entry
        bad = invariants.check(world)
        self.assertTrue(any("not its live pending entry" in v for v in bad), bad)

    def test_detects_pending_leak_after_fanout_stopped(self):
        world = World()
        world.seed([(0, 1, "q0"), (1, 1, "q1")])
        run = world.scheduler.seeds[0]
        begin_run(world, run)
        depart_queue(world, run)
        finish_run(world, run, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        world.scheduler.running = False
        bad = invariants.check(world)
        self.assertTrue(any("pending requeues remain" in v for v in bad), bad)

    def test_detects_owner_never_arrived(self):
        world = World()
        world.seed([(0, 1, "q0")])
        world.requeue._current_run[SampleKey("q0", 1)] = world.scheduler.seeds[0]
        bad = invariants.check(world)
        self.assertTrue(any("never stamped arrived" in v for v in bad), bad)

    def test_clean_after_normal_walk(self):
        world = World()
        world.seed([(0, 1, "q0")])
        run = world.scheduler.seeds[0]
        begin_run(world, run)
        depart_queue(world, run)
        finish_run(world, run, "completed", {"acc": 1.0})
        world.scheduler.close()
        self.assertEqual(invariants.check(world), [])


if __name__ == "__main__":
    unittest.main()
