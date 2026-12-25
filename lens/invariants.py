"""Invariants for the sample-queue lifecycle model.

Every predicate here is a concrete claim the upstream bookkeeping makes.
``check(world)`` returns human-readable violations (empty == healthy).
"""

from __future__ import annotations

from .model import SampleKey, World


def check(world: World) -> list[str]:
    bad: list[str] = []
    sched = world.scheduler
    rq = world.requeue

    # 1. counters: never negative, never above the plan, fail tally == erorred bucket
    for bucket, value in world.counters.items():
        if value < 0:
            bad.append(f"counter {bucket} < 0: {value}")
    if world.error_count < 0:
        bad.append(f"error_count < 0: {world.error_count}")
    total_terminal = sum(world.counters.values())
    if total_terminal > world.total:
        bad.append(f"terminal counters {world.counters} exceed total {world.total}")
    if world.error_count != world.counters["error"]:
        bad.append(
            f"error_count {world.error_count} != errored bucket {world.counters['error']}"
        )

    # 2. scheduler arithmetic
    if sched.outstanding < 0:
        bad.append(f"outstanding < 0: {sched.outstanding}")
    if sched.holds < 0:
        bad.append(f"holds < 0: {sched.holds}")
    if sched.outstanding < len(sched.pending):
        bad.append(
            f"outstanding {sched.outstanding} < pending entries {len(sched.pending)}"
        )
    if sched.open != (sched.running and (sched.outstanding > 0 or sched.holds > 0)):
        bad.append("open != running and (outstanding > 0 or holds > 0)")

    # 3. pending set wiring: each pending key has a live armed entry and shares its prior
    for key, pending in rq._pending.items():
        entry = pending.entry
        if entry.terminal:
            bad.append(f"pending key {key} points at a terminal entry")
        if entry.cancelled:
            bad.append(f"pending key {key} entry is flagged cancelled")
        if entry.on_terminal is None:
            bad.append(f"pending key {key} entry has on_terminal disarmed")
        if pending.prior_uuid is not None and pending.prior_uuid not in rq._accepted_uuids:
            bad.append(f"pending key {key} prior uuid {pending.prior_uuid} not accepted")
        view = rq.sample_view(str(key.sample_id), key.epoch)
        if not view.pending or view.prior_status != pending.prior_status:
            bad.append(f"sample_view({key}) disagrees with pending set: {view}")

    # 4. accepted uuid set: only pending priors or priors superseded by a fresh record
    pending_uuids = {p.prior_uuid for p in rq._pending.values() if p.prior_uuid}
    for uuid in rq._accepted_uuids:
        if uuid not in pending_uuids and uuid not in world.superseded_uuids:
            bad.append(f"stale-guard uuid {uuid} leaks (no pending entry, not superseded)")

    # 5. key ownership: a re-run owns its key only while it is a live pending entry
    for key, run in rq._current_run.items():
        if not run.arrived:
            bad.append(f"owner for {key} was never stamped arrived")
        if run.prior is not None:
            pending = rq._pending.get(key)
            if pending is None or pending.entry is not run:
                bad.append(
                    f"key {key} owned by re-run {run.run_id} that is not its live pending entry"
                )
        else:
            view = rq.sample_view(str(key.sample_id), key.epoch)
            expected = ("discarded" if run.departed else "parked") if run.cancelled else None
            if view.cancelled != expected:
                bad.append(
                    f"key {key} cancelled view {view.cancelled!r} != expected {expected!r}"
                )
            expected_queue = "departed" if run.departed else "arrived"
            if view.queue != expected_queue:
                bad.append(f"key {key} queue view {view.queue!r} != {expected_queue!r}")

    # 6. pending requeue retracts prior progress; withdraw restores it (checked by tests)
    for key, pending in rq._pending.items():
        prior = pending.entry.prior
        index = world.sample_index[str(key.sample_id)]
        slot = (index, key.epoch)
        if prior is not None and prior.score is not None:
            if pending.popped_score != prior.score:
                bad.append(f"pending {key} popped_score {pending.popped_score} != prior score")
            if slot in world.progress_results:
                bad.append(f"pending {key} still has superseded progress score")

    # 7. results dict keys stay inside the plan; progress stays keyed by sample index
    plan_keys = set(world.plan)
    for slot in world.results:
        if slot not in plan_keys:
            bad.append(f"results key {slot} not in plan")
    for slot in world.progress_results:
        if slot not in plan_keys:
            bad.append(f"progress key {slot} not in plan")

    # 8. no duplicate accept of an already-consumed prior (staleness guard)
    if world.duplicate_prior_accepts:
        bad.append(f"stale prior accepted {world.duplicate_prior_accepts} extra time(s)")

    # 9. whenever the fanout is closed / not yet running, no pending requeue may exist
    if not sched.running and rq._pending:
        bad.append(f"fanout not running but pending requeues remain: {sorted(rq._pending)}")

    # 10. a pending entry with prior is not parked-active unless dispatched; sanity on phases
    for run in world.runs:
        if run.terminal and run.phase != "done":
            bad.append(f"run {run.run_id} terminal but phase {run.phase}")
    return bad


def assert_clean(world: World, context: str = "") -> None:
    violations = check(world)
    if violations:
        prefix = f"[{context}] " if context else ""
        raise AssertionError(prefix + "; ".join(violations))
