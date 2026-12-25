from __future__ import annotations

import unittest

from lens import invariants
from lens.model import (
    SampleKey,
    SampleRun,
    World,
    begin_run,
    depart_queue,
    discard_run,
    finish_run,
    snapshot_requeue_state,
)
from tests._helpers import finish_seed, make_world, park


class QueuedCancelTests(unittest.TestCase):
    def test_cancel_before_start_lifecycle_parked_then_discarded(self):
        world = make_world([(0, 1, "q0")])
        run = park(world, 0)
        self.assertEqual(world.requeue.sample_view("q0", 1).queue, "arrived")
        world.requeue.cancel_before_start("q0", 1)
        view = world.requeue.sample_view("q0", 1)
        self.assertEqual(view.cancelled, "parked")
        self.assertEqual(world.counters["cancelled"], 1)
        self.assertEqual(world.requeue.cancelled_keys(), frozenset({SampleKey("q0", 1)}))

        was_cancelled = depart_queue(world, run)
        self.assertTrue(was_cancelled)
        view = world.requeue.sample_view("q0", 1)
        self.assertEqual(view.queue, "departed")
        self.assertEqual(view.cancelled, "discarded")
        discard_run(world, run)
        # discard does NOT record again and writes no log record / result
        self.assertEqual(world.counters["cancelled"], 1)
        self.assertEqual(world.records, {})
        self.assertEqual(world.results, {})
        self.assertEqual(invariants.check(world), [])

    def test_uncancel_restores_parked_run_and_it_completes(self):
        world = make_world([(0, 1, "q0")])
        run = park(world, 0)
        world.requeue.cancel_before_start("q0", 1)
        world.requeue.uncancel("q0", 1)
        view = world.requeue.sample_view("q0", 1)
        self.assertIsNone(view.cancelled)
        self.assertEqual(world.counters["cancelled"], 0)
        self.assertEqual(world.requeue.cancelled_keys(), frozenset())
        self.assertFalse(depart_queue(world, run))
        finish_run(world, run, "completed", {"acc": 1.0})
        self.assertEqual(world.counters, {"completed": 1, "error": 0, "cancelled": 0})
        self.assertEqual(world.records[("q0", 1)].status, "completed")
        self.assertEqual(invariants.check(world), [])

    def test_uncancel_requires_parked_cancelled(self):
        world = make_world([(0, 1, "q0")])
        run = park(world, 0)
        with self.assertRaises(AssertionError):
            world.requeue.uncancel("q0", 1)  # not cancelled
        world.requeue.cancel_before_start("q0", 1)
        depart_queue(world, run)
        with self.assertRaises(AssertionError):
            world.requeue.uncancel("q0", 1)  # already departed (discarded path)

    def test_cancel_before_start_requires_at_the_queue(self):
        world = make_world([(0, 1, "q0")])
        with self.assertRaises(AssertionError):
            world.requeue.cancel_before_start("q0", 1)  # spawned, not arrived
        run = park(world, 0)
        world.requeue.cancel_before_start("q0", 1)
        with self.assertRaises(AssertionError):
            world.requeue.cancel_before_start("q0", 1)  # already cancelled
        world.requeue.uncancel("q0", 1)
        depart_queue(world, run)
        with self.assertRaises(AssertionError):
            world.requeue.cancel_before_start("q0", 1)  # departed

    def test_queue_abandoned_stamps_key_based_run_only(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        run = park(world, 0)
        world.requeue.queue_abandoned(run)
        self.assertTrue(run.cancelled and run.departed)
        view = world.requeue.sample_view("q0", 1)
        self.assertEqual(view.cancelled, "discarded")
        self.assertEqual(world.counters["cancelled"], 1)
        self.assertTrue(depart_queue(world, run))
        discard_run(world, run)
        self.assertEqual(world.counters["cancelled"], 1)
        self.assertEqual(world.records, {})
        self.assertEqual(invariants.check(world), [])

    def test_queue_abandoned_ignores_rerun_entry(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        entry = world.scheduler.pending[0]
        world.requeue.queue_abandoned(entry)
        self.assertFalse(entry.cancelled)
        self.assertFalse(entry.departed)
        self.assertEqual(invariants.check(world), [])

    def test_queue_arrive_refuses_cancelled_rerun(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        finish_seed(world, 0, "error", None)
        seed_run = world.scheduler.seeds[0]
        prior = world.records[("q0", 1)]
        world.requeue.accept(prior, "error")
        entry = world.scheduler.pending[0]
        world.requeue.cancel_queued("q0", 1)
        world.requeue.queue_arrive("q0", 1, entry)
        self.assertFalse(entry.arrived)
        self.assertIsNone(entry.typed_id)
        self.assertIs(world.requeue._current_run[SampleKey("q0", 1)], seed_run)
        self.assertFalse(world.requeue.sample_view("q0", 1).pending)
        self.assertEqual(invariants.check(world), [])

    def test_retry_repark_overwrites_departure(self):
        world = make_world([(0, 1, "q0"), (1, 1, "q1")])
        run = park(world, 0)
        self.assertFalse(depart_queue(world, run))
        self.assertEqual(world.requeue.sample_view("q0", 1).queue, "departed")
        # retry_on_error recursion re-parks the same coroutine at the back of the queue
        world.requeue.queue_arrive("q0", 1, run)
        view = world.requeue.sample_view("q0", 1)
        self.assertEqual(view.queue, "arrived")
        self.assertIsNone(view.cancelled)
        self.assertEqual(invariants.check(world), [])
        # and a re-parked sample is cancellable again
        world.requeue.cancel_before_start("q0", 1)
        self.assertEqual(world.requeue.sample_view("q0", 1).cancelled, "parked")
        self.assertEqual(world.counters["cancelled"], 1)

    def test_holds_keep_fanout_open_with_zero_outstanding(self):
        world = make_world([(0, 1, "q0")])
        finish_seed(world, 0, "error", None)
        self.assertEqual(world.scheduler.outstanding, 0)
        self.assertFalse(world.scheduler.open)
        world.scheduler.holds += 1
        self.assertTrue(world.scheduler.open)
        prior = world.records[("q0", 1)]
        self.assertEqual(world.requeue.accept(prior, "error"), "accepted")
        self.assertEqual(world.scheduler.outstanding, 1)
        self.assertEqual(invariants.check(world), [])
        world.scheduler.holds -= 1
        entry = world.scheduler.dispatch()
        begin_run(world, entry)
        depart_queue(world, entry)
        finish_run(world, entry, "completed", {"acc": 1.0})
        world.scheduler.close()
        self.assertFalse(world.scheduler.running)

    def test_requeue_rejected_when_closed(self):
        world = make_world([(0, 1, "q0")])
        finish_seed(world, 0, "completed", {"acc": 1.0})
        world.scheduler.close()
        before = snapshot_requeue_state(world)
        run = SampleRun(sample_index=0, epoch=1)
        self.assertFalse(world.scheduler.requeue(run))
        self.assertEqual(snapshot_requeue_state(world), before)

    def test_cancel_before_start_does_not_touch_other_seed_views(self):
        world = World()
        world.seed([(0, 1, 7), (1, 1, "q1")])
        r0 = park(world, 0)
        r1 = park(world, 1)
        world.requeue.cancel_before_start("7", 1)
        v0 = world.requeue.sample_view("7", 1)
        v1 = world.requeue.sample_view("q1", 1)
        self.assertEqual((v0.cancelled, v0.typed_id), ("parked", 7))
        self.assertEqual((v1.cancelled, v1.queue), (None, "arrived"))
        self.assertEqual(invariants.check(world), [])


if __name__ == "__main__":
    unittest.main()
