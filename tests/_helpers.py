"""Shared builders for the lifecycle tests."""

from __future__ import annotations

from lens import invariants
from lens.model import (
    Guards,
    World,
    begin_run,
    depart_queue,
    finish_run,
)


def make_world(entries=None, guards: Guards | None = None) -> World:
    world = World(guards)
    entries = entries if entries is not None else [(0, 1, "q0"), (1, 1, "q1"), (2, 1, "q2")]
    world.seed(entries)
    return world


def park(world: World, i: int = 0):
    run = world.scheduler.seeds[i]
    begin_run(world, run)
    return run


def activate(world: World, i: int = 0):
    run = park(world, i)
    depart_queue(world, run)
    return run


def finish_seed(world: World, i: int = 0, status: str = "error", score=None):
    run = activate(world, i)
    finish_run(world, run, status, score)
    return run


def finish_rerun(world: World, entry, status: str = "completed", score=None):
    begin_run(world, entry)
    depart_queue(world, entry)
    finish_run(world, entry, status, score)
