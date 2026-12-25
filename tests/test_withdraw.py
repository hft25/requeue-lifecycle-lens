from __future__ import annotations

import unittest

from lens import invariants
from lens.model import (
    Guards,
    SampleKey,
    begin_run,
    depart_queue,
    discard_run,
    finish_run,
    snapshot_requeue_state,
)
from tests._helpers import finish_seed, make_world, park


class WithdrawTests(unittest.TestCase):
    def test_withdraw_restores_state_exactly_for_scored_error(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", {"acc": 0.0})
        prior = world.records[("q0", 1)]
        before = snapshot_requeue_state(world)
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        self.assertNotEqual(snapshot_requeue_state(world), before)
        world.requeue.cancel_queued("q0", 1)
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(world.counters["error"], 1)
        self.assertEqual(world.error_count, 1)
        self.assertEqual(world.progress_results[(0, 1)], {"acc": 0.0})
        self.assertNotIn(prior.uuid, world.requeue._accepted_uuids)
        self.assertEqual(invariants.check(world), [])

    def test_withdraw_restores_state_exactly_for_cancelled_unscored(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "cancelled", None)
        prior = world.records[("q0", 1)]
        before = snapshot_requeue_state(world)
        self.assertEqual(world.requeue.accept(prior, "cancelled"), "accepted")
        world.requeue.cancel_queued("q0", 1)
        self.assertEqual(snapshot_requeue_state(world), before)
        self.assertEqual(world.error_count, 0)
        self.assertEqual(invariants.check(world), [])

    def test_same_prior_is_requeueable_again_after_withdraw(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        world.requeue.cancel_queued("q0", 1)
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        self.assertEqual(invariants.check(world), [])
        self.assertTrue(world.requeue.sample_view("q0", 1).pending)

    def test_withdrawn_zombie_discard_does_not_touch_fresh_pending(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        zombie = world.scheduler.pending[0]
        world.requeue.cancel_queued("q0", 1)
        self.assertTrue(zombie.cancelled)
        self.assertIsNone(zombie.on_terminal)

        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        fresh = world.scheduler.pending[-1]
        self.assertIsNot(fresh, zombie)
        self.assertEqual(world.scheduler.dispatch(), zombie)
        begin_run(world, zombie)
        discard_run(world, zombie)
        self.assertEqual(world.requeue.pending_keys(), frozenset({SampleKey("q0", 1)}))
        self.assertTrue(world.requeue.sample_view("q0", 1).pending)
        self.assertEqual(invariants.check(world), [])

        fresh = world.scheduler.dispatch()
        begin_run(world, fresh)
        depart_queue(world, fresh)
        finish_run(world, fresh, "completed", {"acc": 1.0})
        self.assertEqual(world.requeue.pending_keys(), frozenset())
        self.assertEqual(world.counters["completed"], 1)
        self.assertEqual(invariants.check(world), [])

    def test_disarm_guard_disabled_is_caught(self):
        world = make_world(
            [(0, 1, "q0"), (1, 1, "q1")],
            guards=Guards(disarm_on_withdraw=False),
        )
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        zombie = world.scheduler.pending[0]
        world.requeue.cancel_queued("q0", 1)
        world.requeue.accept(prior, "error")
        self.assertIs(world.scheduler.dispatch(), zombie)
        begin_run(world, zombie)
        discard_run(world, zombie)
        # the armed zombie's callback wrongly popped the fresh pending key
        self.assertFalse(world.requeue.sample_view("q0", 1).pending)
        bad = invariants.check(world)
        self.assertTrue(any("leaks" in v or "owner" in v for v in bad), bad)

    def test_cancel_queued_requires_pending_entry(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        with self.assertRaises(AssertionError):
            world.requeue.cancel_queued("q0", 1)
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        depart_queue(world, entry)
        with self.assertRaises(AssertionError):
            world.requeue.cancel_queued("q0", 1)

    def test_pending_departed_view(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        view = world.requeue.sample_view("q0", 1)
        self.assertTrue(view.pending)
        self.assertFalse(view.pending_departed)
        self.assertEqual(view.queue, "arrived")
        was_cancelled = depart_queue(world, entry)
        self.assertFalse(was_cancelled)
        view = world.requeue.sample_view("q0", 1)
        self.assertTrue(view.pending)
        self.assertTrue(view.pending_departed)
        self.assertEqual(view.queue, "departed")
        finish_run(world, entry, "error", None)
        self.assertEqual(world.requeue.pending_keys(), frozenset())
        self.assertEqual(invariants.check(world), [])

    def test_pending_withdraw_via_scheduler_teardown_fires_callback(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        self.assertEqual(len(world.scheduler.pending), 1)
        world.scheduler.teardown()
        self.assertEqual(world.requeue.pending_keys(), frozenset())
        self.assertEqual(world.requeue._current_run[SampleKey("q0", 1)], world.scheduler.seeds[0])
        # uuid stays consumed -> a repeat directive for this prior is stale, not a duplicate run
        self.assertEqual(world.requeue.accept(prior, "error"), "stale")


if __name__ == "__main__":
    unittest.main()
