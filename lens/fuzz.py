"""Deterministic random-walk fuzzer over the sample-queue lifecycle model.

The driver only performs *legal* driver moves (a coroutine only departs when
parked, a re-run is only dispatched when queued, ...).  What is being fuzzed
is the *interleaving*: arbitrary sequences of accept / withdraw / cancel /
un-cancel / abandon / finish events over a 3-sample fanout.  After every
event the invariants in :mod:`lens.invariants` are checked.

Because the fuzzer never injects illegal moves, any invariant violation is
a real bookkeeping defect (or, with a guard disabled via :class:`Guards`,
the expected witness that the guard is load-bearing).
"""

from __future__ import annotations

import random
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from . import invariants
from .model import (
    Guards,
    SampleKey,
    SampleRun,
    World,
    begin_run,
    depart_queue,
    discard_run,
    finish_run,
)


class FuzzFailure(AssertionError):
    """Raised when an invariant breaks; carries a replayable witness."""

    def __init__(self, seed: int, step: int, op: str, events: list[str],
                 violations: list[str], guards: Guards) -> None:
        self.seed = seed
        self.step = step
        self.op = op
        self.events = events
        self.violations = violations
        self.guards = guards
        super().__init__(
            f"seed={seed} step={step} op={op} violations={violations}"
        )


@dataclass
class FuzzReport:
    seeds: int
    steps: int
    events: int = 0
    invariant_checks: int = 0
    ops: Counter = field(default_factory=Counter)
    outcomes: Counter = field(default_factory=Counter)
    closes: int = 0
    failures: int = 0
    first_failure: FuzzFailure | None = None
    total_accepted_checks: int = 0

    @property
    def ok(self) -> bool:
        return self.failures == 0


class LensSim:
    """One replayable interleaving over ``n_samples`` seeds (1 epoch each)."""

    def __init__(self, seed: int, n_samples: int = 3) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.world = World()
        entries = [(i, 1, i + 1) for i in range(n_samples)]
        self.world.seed(entries)
        self.events: list[str] = []

    # -- candidate moves ---------------------------------------------------
    def _candidates(self) -> list[tuple[str, Any]]:
        w = self.world
        s = w.scheduler
        rq = w.requeue
        out: list[tuple[str, Any]] = []
        if s.pending:
            out.append(("dispatch", None))
        for run in w.runs:
            if run.terminal:
                continue
            if run.phase == "spawned":
                out.append(("begin", run))
            elif run.phase == "parked":
                out.append(("depart", run))
                if run.prior is None and not run.cancelled and run.arrived and not run.departed:
                    out.append(("cancel_before_start", run))
                    out.append(("abandon", run))
                if run.prior is None and run.cancelled and not run.departed:
                    out.append(("uncancel", run))
            elif run.phase == "active":
                out.append(("discard" if run.cancelled else "finish", run))
        if s.running:
            eligible = [r for r in w.prior_history if r.status in ("error", "cancelled")]
            if eligible:
                out.append(("accept", None))
            for key, pending in list(rq._pending.items()):
                if not pending.entry.departed and not pending.entry.cancelled:
                    out.append(("cancel_queued", key))
            if s.outstanding == 0 and not s.pending and s.holds == 0:
                out.append(("close", None))
        return out

    def step(self) -> tuple[str, Any, str | None]:
        """Perform one random legal move. Returns (op, arg, accept_outcome)."""
        cands = self._candidates()
        if not cands:
            return ("idle", None, None)
        op, arg = self.rng.choice(cands)
        w = self.world
        rq = w.requeue
        outcome: str | None = None

        if op == "dispatch":
            run = w.scheduler.dispatch()
            assert run is not None
            self.events.append(f"dispatch(run={run.run_id})")
        elif op == "begin":
            begin_run(w, arg)
            self.events.append(f"begin(run={arg.run_id})")
        elif op == "depart":
            cancelled = depart_queue(w, arg)
            self.events.append(f"depart(run={arg.run_id},cancelled={cancelled})")
        elif op == "finish":
            r = self.rng.random()
            if r < 0.45:
                status = "completed"
                score = {"acc": round(self.rng.uniform(0.0, 1.0), 3)}
            elif r < 0.85:
                status = "error"
                score = {"acc": 0.0} if self.rng.random() < 0.5 else None
            else:
                status = "cancelled"
                score = None
            finish_run(w, arg, status, score)
            self.events.append(f"finish(run={arg.run_id},status={status},scored={score is not None})")
        elif op == "discard":
            discard_run(w, arg)
            self.events.append(f"discard(run={arg.run_id})")
        elif op == "cancel_before_start":
            rq.cancel_before_start(str(arg.typed_id), arg.epoch)
            self.events.append(f"cancel_before_start(run={arg.run_id})")
        elif op == "uncancel":
            rq.uncancel(str(arg.typed_id), arg.epoch)
            self.events.append(f"uncancel(run={arg.run_id})")
        elif op == "abandon":
            rq.queue_abandoned(arg)
            arg.phase = "active"
            self.events.append(f"abandon(run={arg.run_id})")
        elif op == "accept":
            eligible = [r for r in w.prior_history if r.status in ("error", "cancelled")]
            prior = self.rng.choice(eligible)
            outcome = rq.accept(prior, prior.status)
            self.events.append(
                f"accept(prior={prior.id},uuid={prior.uuid},status={prior.status})->{outcome}"
            )
        elif op == "cancel_queued":
            key: SampleKey = arg
            rq.cancel_queued(str(key.sample_id), key.epoch)
            self.events.append(f"cancel_queued(key={key})")
        elif op == "close":
            w.scheduler.close()
            self.events.append("close()")
        return (op, arg, outcome)

    def run(self, max_steps: int) -> None:
        for step in range(max_steps):
            op, _arg, outcome = self.step()
            if op == "idle":
                return
            violations = invariants.check(self.world)
            if violations:
                raise FuzzFailure(
                    seed=self.seed,
                    step=step,
                    op=op,
                    events=list(self.events),
                    violations=violations,
                    guards=self.world.guards,
                )
            if op == "close" and not self.world.scheduler.running:
                return


def run_fuzz(seeds: int = 200, steps: int = 160, guards: Guards | None = None,
             stop_on_first: bool = False, n_samples: int = 3) -> FuzzReport:
    guards = guards or Guards()
    report = FuzzReport(seeds=seeds, steps=steps)
    for seed in range(seeds):
        sim = LensSim(seed, n_samples=n_samples)
        sim.world.guards = guards
        try:
            for _ in range(steps):
                op, _arg, outcome = sim.step()
                if op == "idle":
                    break
                report.events += 1
                report.ops[op] += 1
                if outcome is not None:
                    report.outcomes[outcome] += 1
                report.invariant_checks += 1
                violations = invariants.check(sim.world)
                if violations:
                    raise FuzzFailure(seed=seed, step=report.events - 1, op=op,
                                      events=list(sim.events), violations=violations,
                                      guards=guards)
                if op == "close" and not sim.world.scheduler.running:
                    report.closes += 1
                    break
            if sim.world.requeue._accepted_uuids:
                report.total_accepted_checks += 1
        except FuzzFailure as failure:
            report.failures += 1
            if report.first_failure is None:
                report.first_failure = failure
            if stop_on_first:
                break
    return report


def replay(seed: int, max_steps: int = 200, guards: Guards | None = None) -> list[str]:
    """Replay a seed and return the event trace (for failure reports)."""
    sim = LensSim(seed)
    if guards is not None:
        sim.world.guards = guards
    try:
        sim.run(max_steps)
    except FuzzFailure:
        pass
    return sim.events
