"""Command line interface for the requeue lifecycle lens."""

from __future__ import annotations

import argparse
import sys
import time
from dataclasses import replace

from .fuzz import FuzzFailure, LensSim, run_fuzz
from .model import (
    Guards,
    begin_run,
    depart_queue,
    discard_run,
    finish_run,
    snapshot_requeue_state,
)
from .report import render_table


# ---------------------------------------------------------------------------
# demo
# ---------------------------------------------------------------------------
def _state_cells(world) -> list[str]:
    c = world.counters
    return [
        f"{c['completed']}/{c['error']}/{c['cancelled']}",
        str(world.error_count),
        str(len(world.progress_results)),
        str(len(world.requeue._pending)),
    ]


def demo() -> int:
    from .model import World

    world = World()
    world.seed([(0, 1, "q0"), (1, 1, "q1"), (2, 1, "q2")])
    for run in world.scheduler.seeds:
        begin_run(world, run)
    rows: list[list[str]] = []

    def row(step: str, event: str, outcome: str) -> None:
        view = world.requeue.sample_view("q0", 1)
        v = (
            f"pending={view.pending} queue={view.queue} "
            f"cancelled={view.cancelled} typed={view.typed_id!r}"
        )
        rows.append([step, event, outcome, *_state_cells(world), v])

    q0 = world.scheduler.seeds[0]
    depart_queue(world, q0)
    finish_run(world, q0, "error", {"acc": 0.0})
    row("1", "q0 finishes error (score_on_error)", "recorded")
    prior0 = world.records[("q0", 1)]

    out = world.requeue.accept(prior0, "error")
    row("2", "requeue.accept(q0 prior)", out)
    out = world.requeue.accept(prior0, "error")
    row("3", "requeue.accept(q0 prior) again", out)

    entry = world.scheduler.dispatch()
    assert entry is not None
    begin_run(world, entry)
    row("4", "dispatch + arrive of re-run", "parked")
    depart_queue(world, entry)
    finish_run(world, entry, "completed", {"acc": 1.0})
    row("5", "re-run finishes completed", "pending cleared")

    out = world.requeue.accept(prior0, "error")
    row("6", "accept same stale prior0", out)

    # withdraw / un-requeue round trip on q1
    q1 = world.scheduler.seeds[1]
    depart_queue(world, q1)
    finish_run(world, q1, "cancelled", None)
    prior1 = world.records[("q1", 1)]
    before = snapshot_requeue_state(world)
    out = world.requeue.accept(prior1, "cancelled")
    row("7", "accept(q1 cancelled prior)", out)
    world.requeue.cancel_queued("q1", 1)
    after = snapshot_requeue_state(world)
    same = before == after
    row("8", "cancel_queued(q1) withdraw", f"state_restored={same}")
    zombie = world.scheduler.pending[0]
    out = world.requeue.accept(prior1, "cancelled")
    row("9", "re-accept same prior after withdraw", out)
    fresh = world.scheduler.pending[-1]
    zombie = world.scheduler.dispatch()
    assert zombie is not None and zombie is not fresh
    begin_run(world, zombie)  # cancelled → discards at top of run_sample
    discard_run(world, zombie)
    row("10", "withdrawn zombie discards", f"live_requeue_pending={world.requeue.sample_view('q1', 1).pending}")
    entry = world.scheduler.dispatch()
    assert entry is not None and entry is fresh
    begin_run(world, entry)
    depart_queue(world, entry)
    finish_run(world, entry, "completed", {"acc": 1.0})
    row("11", "fresh re-run completes", "pending cleared")

    # drive the last sample to terminal, then accept on a drained fanout
    q2 = world.scheduler.seeds[2]
    depart_queue(world, q2)
    finish_run(world, q2, "error", None)
    row("12", "q2 finishes error", "outstanding=0")
    prior2 = world.records[("q2", 1)]
    out = world.requeue.accept(prior2, "error")
    row("13", "accept fresh q2 prior while drained", out)
    world.scheduler.close()
    row("14", "close()", "fanout closed")

    headers = ["步骤", "事件", "返回/结果", "终端c/e/x", "error_cnt", "progress", "pending", "view(q0)"]
    aligns = ["left", "left", "left", "center", "center", "center", "center", "left"]
    print("Requeue Lifecycle Lens · 3-sample walkthrough (c/e/x = completed/error/cancelled)")
    print(render_table(headers, rows, aligns))
    print("\n关键观察：")
    print("  · 第 3 步 already_pending：pending 集合把并发二次 requeue 变成幂等 no-op。")
    print("  · 第 6 步 stale：同一 prior 记录被消费后，即使 pending 已清空也拒绝再消费。")
    print("  · 第 8 步 state_restored=True：un-requeue 是 accept 的完整逆操作（计数器/分数/归属全复原）。")
    print("  · 第 10 步被撤回的僵尸 run 丢弃时，不会误清第 9 步新受理的 pending 键。")
    print("  · 第 13 步 closed：fanout 排空后受理窗口关闭，不留下悬空 pending。")
    return 0


# ---------------------------------------------------------------------------
# fuzz / break / bench
# ---------------------------------------------------------------------------
def cmd_fuzz(args: argparse.Namespace) -> int:
    guards = Guards()
    report = run_fuzz(seeds=args.seeds, steps=args.steps, guards=guards)
    rows = [
        ["seed 数", str(report.seeds)],
        ["合法事件总数", str(report.events)],
        ["不变量检查次数", str(report.invariant_checks)],
        ["正常关闭次数", str(report.closes)],
        ["accept 结果分布", ", ".join(f"{k}={v}" for k, v in sorted(report.outcomes.items()))],
        ["方程分布", ", ".join(f"{k}={v}" for k, v in sorted(report.ops.items()))],
        ["失败数", str(report.failures)],
    ]
    print(f"Fuzz · guards=ON · seeds={args.seeds} steps={args.steps}")
    print(render_table(["指标", "值"], rows))
    if report.first_failure is not None:
        f = report.first_failure
        print(f"\nFAIL seed={f.seed} step={f.step} op={f.op}")
        for v in f.violations:
            print("  -", v)
        return 1
    print("\n结果：OK —— 所有随机交错下 10 条不变量成立")
    return 0


def cmd_break(args: argparse.Namespace) -> int:
    cases = [
        ("disarm_on_withdraw", "撤回时不解除旧 entry 的 on_terminal"),
        ("stale_guard", "不记录已消费 prior 的 uuid"),
        ("closed_rollback", "fanout 已关闭时不回滚 pending"),
    ]
    rows = []
    all_caught = True
    for name, desc in cases:
        broken = replace(Guards(), **{name: False})
        failed: FuzzFailure | None = None
        searched = 0
        for seed in range(args.seeds):
            sim = LensSim(seed)
            sim.world.guards = broken
            searched += 1
            events = 0
            try:
                for _ in range(args.steps):
                    op, _arg, _out = sim.step()
                    if op == "idle":
                        break
                    events += 1
                    from . import invariants

                    bad = invariants.check(sim.world)
                    if bad:
                        raise FuzzFailure(seed=seed, step=events, op=op,
                                          events=list(sim.events), violations=bad,
                                          guards=broken)
            except FuzzFailure as failure:
                failed = failure
                break
        if failed is None:
            all_caught = False
            rows.append([name, desc, "未捕获", "-", "-"])
        else:
            rows.append([
                name,
                desc,
                f"seed={failed.seed}",
                f"step={failed.step} op={failed.op}",
                failed.violations[0][:72],
            ])
    print(f"Guard mutation · 逐个关闭守卫，期望 fuzzer 用不变量违例抓出（最多 {args.seeds} seeds × {args.steps} 步）")
    print(render_table(["守卫", "说明", "捕获 seed", "事件", "首条违例"], rows))
    if all_caught:
        print("\n结果：3/3 守卫均有可复现的违例见证 —— 这三行代码都是承重的")
        return 0
    print("\n结果：存在未被捕获的守卫（搜索预算不足或守卫无效）")
    return 1


def cmd_bench(args: argparse.Namespace) -> int:
    from .model import World

    n = args.cycles
    world = World()
    world.seed([(0, 1, "q0"), (1, 1, "q1")])  # q1 keeps the fanout open
    run = world.scheduler.seeds[0]
    begin_run(world, run)
    depart_queue(world, run)
    finish_run(world, run, "error", {"acc": 0.0})
    prior = world.records[("q0", 1)]
    t0 = time.perf_counter()
    for _ in range(n):
        assert world.requeue.accept(prior, "error") == "accepted"
        world.requeue.cancel_queued("q0", 1)
        # the withdrawn entry is still dispatched as a zombie and discarded
        zombie = world.scheduler.dispatch()
        assert zombie is not None
        begin_run(world, zombie)
        discard_run(world, zombie)
        assert world.scheduler.outstanding == 1
    t1 = time.perf_counter()
    accept_withdraw = (t1 - t0) / (5 * n)

    t0 = time.perf_counter()
    report = run_fuzz(seeds=args.seeds, steps=args.steps)
    t1 = time.perf_counter()
    fuzz_rate = report.events / (t1 - t0) if t1 > t0 else 0.0

    rows = [
        ["accept→withdraw→僵尸丢弃（5 步）", f"{accept_withdraw * 1e6:.2f} µs/op", f"{n} 轮"],
        ["fuzz 吞吐（含每条不变量检查）", f"{fuzz_rate:,.0f} events/s", f"{report.events} events in {t1 - t0:.2f}s"],
        ["fuzz 健康状态", "OK" if report.ok else "FAIL", f"{report.seeds} seeds"],
    ]
    print("Bench · 纯标准库模型开销（含 10 条不变量）")
    print(render_table(["基准", "结果", "规模"], rows))
    return 0 if report.ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m lens", description="inspect_ai requeue/queued-cancel lifecycle model")
    sub = parser.add_subparsers(dest="command")

    sub.add_parser("demo", help="3 样本逐步走查：accept/幂等/stale/withdraw/closed")
    p_fuzz = sub.add_parser("fuzz", help="随机合法交错 + 不变量检查")
    p_fuzz.add_argument("--seeds", type=int, default=200)
    p_fuzz.add_argument("--steps", type=int, default=160)
    p_fuzz.set_defaults(func=cmd_fuzz)

    p_break = sub.add_parser("break", help="逐个关闭守卫，验证不变量能抓出对应缺陷")
    p_break.add_argument("--seeds", type=int, default=200)
    p_break.add_argument("--steps", type=int, default=200)
    p_break.set_defaults(func=cmd_break)

    p_bench = sub.add_parser("bench", help="模型开销与 fuzz 吞吐基准")
    p_bench.add_argument("--cycles", type=int, default=20000)
    p_bench.add_argument("--seeds", type=int, default=100)
    p_bench.add_argument("--steps", type=int, default=160)
    p_bench.set_defaults(func=cmd_bench)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 2
    if args.command == "demo":
        return demo()
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
