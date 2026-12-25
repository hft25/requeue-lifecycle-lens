from __future__ import annotations

import unittest

from lens import invariants
from lens.model import (
    Guards,
    PriorRecord,
    SampleKey,
    SampleRun,
    World,
    begin_run,
    depart_queue,
    discard_run,
    finish_run,
    snapshot_requeue_state,
)
from tests._helpers import activate, finish_seed, make_world, park


class AcceptOutcomeTests(unittest.TestCase):
    def test_accept_closed_before_start_rolls_back_pending(self):
        world = make_world([(0, 1, "q0")])
        finish_seed(world, 0, "completed", {"acc": 1.0})  # fanout drained
        prior = PriorRecord(id="q0", epoch=1, uuid="u0", status="error")
        before = snapshot_requeue_state(world)
        self.assertEqual(world.requeue.accept(prior, "error"), "closed")
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(invariants.check(world), [])

    def test_accept_closed_after_drain_no_mutation(self):
        world = make_world([(0, 1, "q0")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        before = snapshot_requeue_state(world)
        self.assertEqual(world.requeue.accept(prior, "error"), "closed")
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(invariants.check(world), [])

    def test_accept_unknown_id_returns_unknown(self):
        world = make_world([(0, 1, "q0")])
        park(world, 0)
        before = snapshot_requeue_state(world)
        ghost = PriorRecord(id="ghost", epoch=1, uuid="u?", status="error")
        self.assertEqual(world.requeue.accept(ghost, "error"), "unknown")
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(invariants.check(world), [])

    def test_accept_accepted_reconciles_counters_and_progress(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", {"acc": 0.0})
        prior = world.records[("q0", 1)]
        self.assertEqual(world.counters, {"completed": 0, "error": 1, "cancelled": 0})
        self.assertEqual(world.error_count, 1)
        self.assertIn((0, 1), world.progress_results)
        self.assertEqual(world.results[(0, 1)], {"acc": 0.0})

        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        self.assertEqual(world.counters, {"completed": 0, "error": 0, "cancelled": 0})
        self.assertEqual(world.error_count, 0)
        # score retracted from live progress, but the logged result dict is untouched
        self.assertNotIn((0, 1), world.progress_results)
        self.assertEqual(world.results[(0, 1)], {"acc": 0.0})
        self.assertIn(prior.uuid, world.requeue._accepted_uuids)
        pending = world.requeue._pending[SampleKey("q0", 1)]
        self.assertEqual(pending.popped_score, {"acc": 0.0})
        self.assertEqual(pending.prior_status, "error")
        self.assertEqual(pending.superseded_run, world.scheduler.seeds[0])
        self.assertEqual(invariants.check(world), [])

    def test_double_accept_is_already_pending_and_noop(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        before = snapshot_requeue_state(world)
        self.assertEqual(world.requeue.accept(prior, "error"), "already_pending")
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(invariants.check(world), [])

    def test_stale_after_full_cycle(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", {"acc": 0.0})
        old = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(old, "error"), "accepted")
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        depart_queue(world, entry)
        finish_run(world, entry, "completed", {"acc": 1.0})
        self.assertEqual(world.requeue.pending_keys(), frozenset())
        before = snapshot_requeue_state(world)
        self.assertEqual(world.requeue.accept(old, "error"), "stale")
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(invariants.check(world), [])

    def test_fresh_record_after_second_failure_is_requeueable(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        old = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(old, "error"), "accepted")
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        depart_queue(world, entry)
        finish_run(world, entry, "error", None)

        fresh = world.records[("q0", 1)]
        self.assertNotEqual(fresh.uuid, old.uuid)
        self.assertEqual(world.requeue.accept(old, "error"), "stale")
        self.assertEqual(world.requeue.accept(fresh, "error"), "accepted")
        self.assertEqual(world.error_count, 0)
        self.assertEqual(invariants.check(world), [])

    def test_stale_guard_disabled_is_caught(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")], guards=Guards(stale_guard=False))
        finish_seed(world, 0, "error", {"acc": 0.0})
        old = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(old, "error"), "accepted")
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        depart_queue(world, entry)
        finish_run(world, entry, "completed", {"acc": 1.0})
        self.assertEqual(world.requeue.accept(old, "error"), "accepted")
        self.assertEqual(world.duplicate_prior_accepts, 1)
        self.assertTrue(any("stale prior accepted" in v for v in invariants.check(world)))

    def test_accept_int_sample_id_keeps_typed_id_in_view(self):
        world = make_world([(0, 1, 7), (1, 1, 8)])
        run = park(world, 0)
        # dataset-typed id captured at arrival
        self.assertEqual(world.requeue.sample_view("7", 1).typed_id, 7)
        depart_queue(world, run)
        finish_run(world, run, "error", None)
        prior = world.records[("7", 1)]
        self.assertEqual(prior.id, 7)
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        view = world.requeue.sample_view("7", 1)
        self.assertTrue(view.pending)
        self.assertEqual(view.typed_id, 7)
        self.assertEqual(view.prior_status, "error")
        self.assertEqual(invariants.check(world), [])

    def test_underflow_guard_warns_without_corrupting_bucket(self):
        world = make_world([(0, 1, "q0")])
        world.record_sample_requeued("error")
        self.assertEqual(world.counters["error"], 0)
        self.assertTrue(any("underflow" in w for w in world.warnings))

    def test_requeue_after_withdrawable_error_restores_bucket(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        world.requeue.cancel_queued("q0", 1)
        self.assertEqual(world.counters["error"], 1)
        self.assertEqual(world.error_count, 1)
        self.assertEqual(invariants.check(world), [])


if __name__ == "__main__":
    unittest.main()
