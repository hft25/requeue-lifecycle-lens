"""Executable model of inspect_ai's live sample queue lifecycle.

Faithful, zero-dependency transcription of the *bookkeeping* half of
``src/inspect_ai/_eval/task/scheduler.py`` (commit ``1a5908e``):

* ``SampleScheduler``      -> :class:`SchedulerModel`
* ``_SampleRun``           -> :class:`SampleRun`
* ``_PendingRequeue``      -> :class:`PendingRequeue`
* ``SampleQueueView``      -> :meth:`SampleRequeueModel.sample_view`
* ``SampleRequeue``        -> :class:`SampleRequeueModel`
* ``DISCARDED``            -> :data:`DISCARDED`

What is modelled: the five-state requeue accept outcome, the pending set,
the ``_accepted_uuids`` staleness guard, key ownership (``_current_run``),
counter / fail-on-error reconciliation, progress-score retraction and
restoration, the un-requeue (``cancel_queued``) inverse, cancel-before-start
/ un-cancel, and the deferred discard rule ("a discard never writes").

What is NOT modelled: anyio scheduling, real log I/O, checkpoints, the
control-channel resolver gates.  A small simulation layer on top of this
module (:mod:`lens.fuzz`) drives runs through spawned -> parked -> active
-> done and asserts the invariants after every single event.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, NamedTuple

# Sentinel returned instead of a result when a run is abandoned without
# recording anything.  ``run_one`` checks ``is DISCARDED`` before writing
# into the keyed results dict.
DISCARDED = object()


class SampleKey(NamedTuple):
    """String-normalized ``(sample_id, epoch)`` bookkeeping key."""

    sample_id: str
    epoch: int


@dataclass
class PriorRecord:
    """The parts of an ``EvalSample`` the requeue path reasons about."""

    id: str | int
    epoch: int
    uuid: str | None
    status: str = "error"  # "error" | "cancelled" | "completed"
    score: dict[str, Any] | None = None


@dataclass
class SampleRun:
    """One sample-run coroutine's identity and queue lifecycle.

    Queue-lifecycle flags live on the run object itself (never in a keyed
    map) so a stamp can never alias another coroutine for the same key.
    ``phase`` / ``terminal`` are simulation-only bookkeeping and are not
    part of the upstream state.
    """

    sample_index: int
    epoch: int
    prior: PriorRecord | None = None
    on_terminal: Callable[[], None] | None = None
    cancelled: bool = False
    arrived: bool = False
    departed: bool = False
    typed_id: str | int | None = None
    # --- simulation-only bookkeeping ---
    run_id: int = 0
    phase: str = "spawned"  # "queued"|"spawned"|"parked"|"active"|"done"
    terminal: bool = False


@dataclass
class PendingRequeue:
    """Bookkeeping for one accepted, not-yet-terminal requeue."""

    entry: SampleRun
    sample_id: str | int
    prior_status: str
    prior_uuid: str | None
    popped_score: dict[str, Any] | None = None
    superseded_run: SampleRun | None = None


class SampleQueueView(NamedTuple):
    """One key's queue/requeue lifecycle, snapshotted synchronously."""

    pending: bool
    prior_status: str | None
    pending_departed: bool
    queue: str | None  # "arrived" | "departed" | None
    cancelled: str | None  # "parked" | "discarded" | None
    typed_id: str | int


@dataclass
class Guards:
    """Review the three guards by turning them off one at a time.

    ``python -m lens break`` disables each guard and expects the fuzzer to
    catch a concrete invariant violation -- a witness for *why* the upstream
    code needs that line.
    """

    disarm_on_withdraw: bool = True  # cancel_queued: entry.on_terminal = None
    stale_guard: bool = True  # accept: prior.uuid in _accepted_uuids -> stale
    closed_rollback: bool = True  # accept: requeue() False -> pop pending


class World:
    """Shared mutable state: counters, log records, scores, runs."""

    def __init__(self, guards: Guards | None = None) -> None:
        self.guards = guards or Guards()
        self.plan: list[tuple[int, int]] = []
        self.sample_index: dict[str, int] = {}
        self.sample_typed_id: dict[int, str | int] = {}
        self.total = 0
        # terminal buckets, as EvalState keeps them
        self.counters: dict[str, int] = {"completed": 0, "error": 0, "cancelled": 0}
        # SampleErrorHandler.error_count (fail_on_error tally)
        self.error_count = 0
        # live progress scores behind the running metrics / partial eval_results
        self.progress_results: dict[tuple[int, int], dict[str, Any]] = {}
        # scheduler's returned results dict, keyed by (sample_index, epoch)
        self.results: dict[tuple[int, int], Any] = {}
        # latest record per (sample_id, epoch) -- "the log"
        self.records: dict[tuple[str, int], PriorRecord] = {}
        # every record ever visible to a reader, including superseded ones
        # (what a resolver whose reads straddled a re-run cycle may hold)
        self.prior_history: list[PriorRecord] = []
        self.superseded_uuids: set[str] = set()
        self.recorded_uuids: set[str] = set()
        self.warnings: list[str] = []
        self.duplicate_prior_accepts = 0
        self._uuid_seq = 0
        self.runs: list[SampleRun] = []
        self.scheduler = SchedulerModel(self)
        self.requeue = SampleRequeueModel(self)

    # -- record / counter helpers -----------------------------------------
    def new_record(self, sample_id: str | int, epoch: int, status: str,
                   score: dict[str, Any] | None) -> PriorRecord:
        self._uuid_seq += 1
        uuid = f"u{self._uuid_seq}"
        rec = PriorRecord(id=sample_id, epoch=epoch, uuid=uuid, status=status, score=score)
        self.records[(str(sample_id), epoch)] = rec
        self.recorded_uuids.add(uuid)
        self.prior_history.append(rec)
        return rec

    def bump_bucket(self, status: str) -> None:
        self.counters[status] += 1
        if status == "error":
            self.error_count += 1

    def record_sample_requeued(self, prior_status: str) -> None:
        """Retract the prior terminal outcome's bucket (never below zero)."""
        bucket = "error" if prior_status == "error" else "cancelled"
        if self.counters[bucket] <= 0:
            # upstream: loud warning instead of corrupting the histogram
            self.warnings.append(f"record_sample_requeued underflow on {bucket}")
            return
        self.counters[bucket] -= 1

    def record_sample_unrequeued(self, prior_status: str) -> None:
        bucket = "error" if prior_status == "error" else "cancelled"
        self.counters[bucket] += 1

    def on_accept(self, sample_id: str | int, epoch: int) -> dict[str, Any] | None:
        """Retract the superseded score from live results; return it."""
        index = self.sample_index[str(sample_id)]
        return self.progress_results.pop((index, epoch), None)

    def on_withdraw(self, sample_id: str | int, epoch: int,
                    popped_score: dict[str, Any] | None) -> None:
        """Re-insert the retracted score when a requeue is withdrawn."""
        if popped_score is not None:
            index = self.sample_index[str(sample_id)]
            self.progress_results[(index, epoch)] = popped_score

    # -- simulation-level run lifecycle -----------------------------------
    def add_run(self, run: SampleRun) -> SampleRun:
        run.run_id = len(self.runs)
        self.runs.append(run)
        return run

    def seed(self, entries: list[tuple[int, int, str | int]]) -> None:
        """Start the fanout with the initial ``(index, epoch, sample_id)`` plan."""
        self.plan = [(i, e) for i, e, _ in entries]
        self.total = len(self.plan)
        for i, _, sid in entries:
            self.sample_index[str(sid)] = i
            self.sample_typed_id[i] = sid
        self.scheduler.start(self.plan)
        for i, e, sid in entries:
            run = self.add_run(SampleRun(sample_index=i, epoch=e, typed_id=sid, phase="spawned"))
            self.scheduler.seeds.append(run)


class SchedulerModel:
    """The live sample fanout: initialseeds plus mid-run entries."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.plan: list[tuple[int, int]] = []
        self.outstanding = 0
        self.holds = 0
        self.pending: list[SampleRun] = []
        self.running = False
        self.seeds: list[SampleRun] = []

    @property
    def open(self) -> bool:
        return self.running and (self.outstanding > 0 or self.holds > 0)

    def start(self, plan: list[tuple[int, int]]) -> None:
        self.plan = list(plan)
        self.outstanding = len(plan)
        self.running = True

    def requeue(self, rerun: SampleRun) -> bool:
        if not self.open:
            return False
        self.outstanding += 1
        self.pending.append(rerun)
        return True

    def dispatch(self) -> SampleRun | None:
        """Dispatcher pops the head of the pending list (FIFO)."""
        if not self.pending:
            return None
        run = self.pending.pop(0)
        run.phase = "spawned"
        return run

    def close(self) -> None:
        """Normal fanout exit: only legal once nothing is outstanding."""
        assert self.outstanding == 0, "fanout closed with outstanding work"
        assert not self.pending, "fanout closed with pending entries"
        self.running = False

    def teardown(self) -> None:
        """Exception-path ``finally``: drain pending entries' callbacks."""
        self.running = False
        while self.pending:
            entry = self.pending.pop()
            if entry.on_terminal is not None:
                entry.on_terminal()


class SampleRequeueModel:
    """Attempt-scoped requeue capability (the bookkeeping of SampleRequeue)."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.scheduler = world.scheduler
        self._pending: dict[SampleKey, PendingRequeue] = {}
        self._accepted_uuids: set[str] = set()
        self._current_run: dict[SampleKey, SampleRun] = {}

    # -- read surface ------------------------------------------------------
    @property
    def open(self) -> bool:
        return self.scheduler.open

    def sample_view(self, sample_id: str, epoch: int) -> SampleQueueView:
        key = SampleKey(sample_id, epoch)
        pending = self._pending.get(key)
        run = self._current_run.get(key)
        queue: str | None = None
        cancelled: str | None = None
        if run is not None and run.arrived:
            queue = "departed" if run.departed else "arrived"
        if run is not None and run.cancelled and run.prior is None:
            cancelled = "discarded" if run.departed else "parked"
        if pending is not None:
            typed_id: str | int = pending.sample_id
        elif run is not None and run.typed_id is not None:
            typed_id = run.typed_id
        else:
            typed_id = sample_id
        return SampleQueueView(
            pending=pending is not None,
            prior_status=pending.prior_status if pending is not None else None,
            pending_departed=pending is not None and pending.entry.departed,
            queue=queue,
            cancelled=cancelled,
            typed_id=typed_id,
        )

    def pending_keys(self) -> frozenset[SampleKey]:
        return frozenset(self._pending)

    def cancelled_keys(self) -> frozenset[SampleKey]:
        return frozenset(
            key
            for key, run in self._current_run.items()
            if run.cancelled and run.prior is None
        )

    # -- accept path -------------------------------------------------------
    def accept(self, prior: PriorRecord, prior_status: str) -> str:
        """Accept one re-run of ``prior``'s ``(id, epoch)``.

        Returns one of ``accepted / already_pending / stale / closed / unknown``.
        """
        world = self.world
        key = SampleKey(str(prior.id), prior.epoch)
        if key in self._pending:
            return "already_pending"
        if prior.uuid is not None and prior.uuid in self._accepted_uuids:
            if world.guards.stale_guard:
                return "stale"
            # broken guard: the same stale prior is accepted a second time
            world.duplicate_prior_accepts += 1
        sample_index = world.sample_index.get(str(prior.id))
        if sample_index is None:
            return "unknown"

        superseded = self._current_run.get(key)

        def discard_pending() -> None:
            self._pending.pop(key, None)
            self._restore_owner(key, superseded)

        entry = SampleRun(
            sample_index=sample_index,
            epoch=prior.epoch,
            prior=prior,
            on_terminal=discard_pending,
            phase="queued",  # waiting in SampleScheduler._pending for the dispatcher
        )
        world.add_run(entry)
        pending = PendingRequeue(
            entry=entry,
            sample_id=prior.id,
            prior_status=prior_status,
            prior_uuid=prior.uuid,
            superseded_run=superseded,
        )
        self._pending[key] = pending
        if not self.scheduler.requeue(entry):
            if world.guards.closed_rollback:
                self._pending.pop(key, None)
            return "closed"
        if prior.uuid is not None:
            self._accepted_uuids.add(prior.uuid)
        world.record_sample_requeued(prior_status)
        if prior_status == "error":
            world.error_count -= 1
        pending.popped_score = world.on_accept(prior.id, prior.epoch)
        return "accepted"

    # -- queued-run cancel / un-requeue -----------------------------------
    def cancel_queued(self, sample_id: str, epoch: int) -> None:
        world = self.world
        key = SampleKey(sample_id, epoch)
        pending = self._pending.get(key)
        assert pending is not None, f"no requeue pending for {key}"
        assert not pending.entry.departed, f"re-run for {key} has left the queue"
        pending.entry.cancelled = True
        if world.guards.disarm_on_withdraw:
            pending.entry.on_terminal = None
        del self._pending[key]
        self._restore_owner(key, pending.superseded_run)
        if pending.prior_uuid is not None:
            self._accepted_uuids.discard(pending.prior_uuid)
        world.record_sample_unrequeued(pending.prior_status)
        if pending.prior_status == "error":
            world.error_count += 1
        world.on_withdraw(pending.sample_id, epoch, pending.popped_score)

    # -- queue lifecycle stamps -------------------------------------------
    def queue_arrive(self, sample_id: str | int, epoch: int, run: SampleRun) -> None:
        if run.cancelled:
            return
        run.arrived = True
        run.departed = False
        run.typed_id = sample_id
        self._current_run[SampleKey(str(sample_id), epoch)] = run

    def queue_depart(self, run: SampleRun) -> bool:
        run.departed = True
        return run.cancelled

    def queue_abandoned(self, run: SampleRun) -> None:
        if run.prior is not None:
            return
        run.cancelled = True
        run.departed = True
        # the drain records the cancel in the counters (no log record)
        self.world.counters["cancelled"] += 1

    def cancel_before_start(self, sample_id: str, epoch: int) -> None:
        key = SampleKey(sample_id, epoch)
        run = self._current_run.get(key)
        assert run is not None and run.prior is None and run.arrived and not run.departed, (
            f"{key} is not at the queue"
        )
        assert not run.cancelled, f"{key} is already cancelled"
        run.cancelled = True
        self.world.counters["cancelled"] += 1

    def uncancel(self, sample_id: str, epoch: int) -> None:
        key = SampleKey(sample_id, epoch)
        run = self._current_run.get(key)
        assert run is not None and run.cancelled and not run.departed, (
            f"{key} is not parked-cancelled"
        )
        run.cancelled = False
        self.world.record_sample_requeued("cancelled")

    def _restore_owner(self, key: SampleKey, superseded: SampleRun | None) -> None:
        if superseded is not None:
            self._current_run[key] = superseded
        else:
            self._current_run.pop(key, None)


# ---------------------------------------------------------------------------
# Simulation-level transitions (what the runner coroutines / run_one do)
# ---------------------------------------------------------------------------

def begin_run(world: World, run: SampleRun) -> None:
    """Coroutine starts: cancelled re-run discards at its top check; others stamp arrival."""
    assert run.phase == "spawned"
    if run.cancelled:
        # run_sample's top-of-function check: cancelled before the first await
        run.phase = "active"
        return
    sid = run.prior.id if run.prior is not None else world.sample_typed_id[run.sample_index]
    world.requeue.queue_arrive(sid, run.epoch, run)
    run.phase = "parked"


def depart_queue(world: World, run: SampleRun) -> bool:
    """Queue-exit stamp; returns True when the run is a cancelled zombie."""
    assert run.phase == "parked"
    was_cancelled = world.requeue.queue_depart(run)
    run.phase = "active"
    return was_cancelled


def discard_run(world: World, run: SampleRun) -> None:
    """run_one: result is DISCARDED -- never write results, never record."""
    assert run.phase == "active" and not run.terminal
    run.phase = "done"
    run.terminal = True
    # run_one's finally: callback fires unconditionally when still armed
    if run.on_terminal is not None:
        run.on_terminal()
    world.scheduler.outstanding -= 1


def finish_run(world: World, run: SampleRun, status: str,
               score: dict[str, Any] | None) -> None:
    """Terminal outcome of a live (uncancelled) run: record, score, callback."""
    assert run.phase == "active" and not run.cancelled and not run.terminal
    key = (str(run.prior.id) if run.prior is not None
           else str(world.sample_typed_id[run.sample_index]), run.epoch)
    if run.prior is not None and run.prior.uuid is not None:
        world.superseded_uuids.add(run.prior.uuid)
    sid = run.prior.id if run.prior is not None else world.sample_typed_id[run.sample_index]
    world.new_record(sid, run.epoch, status, score)
    world.bump_bucket(status)
    world.results[(run.sample_index, run.epoch)] = score if score is not None else None
    if score is not None:
        world.progress_results[(run.sample_index, run.epoch)] = score
    run.phase = "done"
    run.terminal = True
    if run.on_terminal is not None:
        run.on_terminal()
    world.scheduler.outstanding -= 1


def snapshot_requeue_state(world: World) -> dict[str, Any]:
    """Observable state an un-requeue must restore verbatim."""
    return {
        "counters": dict(world.counters),
        "error_count": world.error_count,
        "progress": {k: dict(v) for k, v in sorted(world.progress_results.items())},
        "results": dict(sorted(world.results.items(), key=lambda kv: str(kv[0]))),
        "records": {
            k: (r.uuid, r.status, r.score) for k, r in sorted(world.records.items())
        },
        "accepted_uuids": frozenset(world.requeue._accepted_uuids),
        "pending": frozenset(world.requeue._pending),
        "owners": {k: id(v) for k, v in world.requeue._current_run.items()},
    }
