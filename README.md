# Requeue Lifecycle Lens · 给「样本重跑 / 排队中取消」做可执行状态机模型与不变量模糊测试的零依赖验证器

我写的一个小工具：不启动评测框架、不连模型、不起 anyio 事件循环，只用标准库把一套「运行中样本重排队（requeue）+ 排队样本取消（queued-sample cancel）」的记账逻辑还原成一个可执行的同步状态机，然后用**随机合法交错 + 10 条不变量**在每个事件后逐条核对。

> 定位：面向评测框架 / 调度系统开发者的**生命周期验证器**——回答的不是「功能有没有」，而是「并发指令乱序到达时，计数器、分数、日志、归属关系还对不对；某行防御代码删掉会不会出事」。

## 为什么做这个

一个「重跑失败样本」的指令，表面看只是把协程重新丢进队列；真正难的是它在单线程事件循环里同时要维护五套账：

- **五态受理结果不是随便起的名字**：`accepted / already_pending / stale / closed / unknown`。`pending` 集合负责「重复指令是幂等 no-op」，而 `_accepted_uuids` 负责另一件不同的事——请求读到的 prior 记录跨越了「受理 → 重跑 → 再次终态」一整轮时，同一个旧记录必须被拒为 `stale`；否则会把已完成的样本再跑一遍，并把计数器二次递减。
- **撤回（un-requeue）必须撤销得干干净净**：`accept` 会递减 prior 的终态桶、减 `error_count`、把 prior 的分数从实时进度里摘掉、在 pending 表里登记、消费 prior uuid。`cancel_queued` 要逐项做逆操作（恢复桶、`error_count`、进度分数、键归属、把 uuid 放回可用集合），还要把旧 entry 的 `on_terminal` **解除武装**——因为被撤回的僵尸协程稍后仍会被调度器以 `DISCARDED` 收尾。
- **「丢弃不写盘」是一条硬规则**：被撤回的僵尸、被取消的未启动样本都返回 `DISCARDED` 哨兵而不是 `None`；写一个 `None` 会把上一次 `score_on_error` 留下的结果键覆盖掉，让日志和指标对不上。
- **三行守卫都是承重的**：`on_terminal = None`（防僵尸误清新的 pending 键）、`_accepted_uuids` 检查（防旧记录重复消费）、关闭时 `pending.pop` 回滚（防悬空 pending）。这类防御代码在异步框架里极难靠手写测试穷尽，但删掉任何一行都能被不变量立刻抓出来。

所以做了这个工具：**把记账逻辑抽成可执行模型 → 用确定性 fuzzer 铺开事件交错 → 每条事件后跑不变量 → 再用守卫变异证明这些不变量真的有效**，全程零第三方依赖。

## 核心能力

- **忠实可执行模型（`lens/model.py`）**：逐字段对应 `SampleScheduler`、`_SampleRun`、`_PendingRequeue`、`SampleQueueView`、`SampleRequeue`、`DISCARDED`；实现 `accept` 五态、`cancel_queued`、`queue_arrive / queue_depart / queue_abandoned`、`cancel_before_start / uncancel`、`_restore_owner`，以及 `run_one` 侧的到达→停车→离开→终态/丢弃模拟。
- **10 条不变量（`lens/invariants.py`）**：计数器非负且不超过计划总数、`error_count == errored 桶`、`outstanding ≥ pending 条目数`、pending 表↔entry 武装状态↔`sample_view` 三向一致、`_accepted_uuids` 无泄漏、重跑只在存活 pending 期间拥有键、pending 必须已摘除 prior 进度分、结果键不出计划、`stale prior` 零重复消费、fanout 停止后不允许残留 pending。
- **确定性词法模糊测试（`lens/fuzz.py`）**：每个 seed 驱动 3 样本 fanout，随机执行 10 类合法事件（dispatch / begin / depart / finish / discard / cancel_before_start / uncancel / abandon / accept / cancel_queued / close），**每条事件后检查全部不变量**；失败时给出可重放 `(seed, step, op)` 与事件轨迹。
- **守卫变异实验（`python -m lens break`）**：逐个关闭三行守卫再跑 fuzzer，期望不变量抓出违例并给出最早 witness——反向证明「这行代码不能删」。
- **逐步演示（`python -m lens demo`）**：3 样本 14 步走查，覆盖已受理重跑 → 幂等 `already_pending` → 重跑终态 → 旧记录 `stale` → 撤回并还原状态 → 同记录再次受理 → 僵尸丢弃不误伤新 pending → 排空后 `closed`。
- **CJK 等宽表格**：按 `unicodedata.east_asian_width` 计算显示宽度对齐中英文混排表格（`lens/report.py`）。
- **纯标准库 + unittest**：52 个用例覆盖五态、撤回恒等性、取消/撤销、abandon、重入队、边界断言、不变量灵敏度、CLI 与表格宽度。

## ✨ 改进点 (My Contributions)

- **把异步调度记账抽成 56k events/s 的同步可执行模型**：模型只保留状态与转移，不依赖 anyio / 真实日志 / 沙箱；`accept→withdraw→僵尸丢弃` 5 步完整周期约 **1.2 µs/事件**（含不变量检查的 fuzz 吞吐约 **56,000 events/s**，20,000 轮基准）。
- **用不变量取代「挑几条路径写测试」**：10 条可读断言覆盖计数器、归属、分数摘除、uuid 防重、pending 残留等横切性质；**1000 seeds × 约 24,000 个合法事件交错 0 违例**，同时命中 `accepted=1965 / already_pending=1583 / stale=221 / closed=454` 四种结果（`unknown` 由单测覆盖）。
- **给出「撤回即恒等」的可机检证据**：对带 `score_on_error` 的 error 记录与 unscored cancelled 记录分别做 `snapshot_requeue_state` 前后比对——计数器、`error_count`、进度分数、结果字典、日志记录、已消费 uuid 集合、pending 集合、键归属**逐项恢复**；`cancel_queued` 不是「大致还原」而是完整逆映射。
- **守卫变异实验把防御代码变成可证伪命题**：关闭 `on_terminal` 解除武装 → seed=1 step=18 捕获 `stale-guard uuid leaks`；关闭 `_accepted_uuids` 记录 → seed=1 step=41 捕获 `error_count < 0`；关闭关闭时 pending 回滚 → seed=2 step=22 捕获 `pending ... prior uuid not accepted`。3/3 守卫生成可复现 witness。
- **复现了僵尸反向破坏场景**：撤回后立即用**同一条 prior** 再次受理（uuid 已放回可重填），让旧僵尸先被 `DISCARDED`，验证新 pending 仍存活且后续重跑正常落账——这是「解除武装」那行最容易被误解为冗余的原因。
- **显式建模了未启动样本的整条生命周期**：`parked → discarded` 视图、`cancel_before_start` 立即计 `cancelled` 但队列出口不重复计数、`uncancel` 恢复并使同一协程直接开跑、`retry_on_error` 重停车覆盖 `departed` 回到 `arrived`、`queue_abandoned` 只标记 key-based run 而忽略重跑 entry。
- **确定性可重放**：fuzzer 完全由 seed 驱动（`random.Random(seed)` + 固定候选顺序），同一 seed 两次运行事件、结果分布逐一相等；CLI 退出码 0/1 区分健康与违例。
- **零依赖、可审计的代码规模**：`lens/` 5 个模块约 1k 行、`tests/` 5 个文件 52 个 unittest；`python -m lens demo/fuzz/break/bench` 四条命令开箱即用。

## 快速开始

环境要求：Python ≥ 3.10；运行时零第三方依赖。

```bash
# 1) 14 步走查（打印每步返回、计数器、progress、pending 与 sample_view）
python -m lens demo

# 2) 随机交错 + 不变量检查（默认 200 seeds × 160 步）
python -m lens fuzz --seeds 1000 --steps 200

# 3) 守卫变异：逐个关闭三行守卫，看 fuzzer 如何抓出违例
python -m lens break --seeds 300 --steps 200

# 4) 模型开销与 fuzz 吞吐
python -m lens bench --cycles 20000 --seeds 100 --steps 160

# 5) 单元测试
python -m unittest discover -s tests -t .
```

`break` 输出示例（3/3 守卫均有 witness）：

```text
Guard mutation · 逐个关闭守卫，期望 fuzzer 用不变量违例抓出（最多 300 seeds × 200 步）
守卫                说明                                 捕获 seed  事件                首条违例
------------------  -----------------------------------  ---------  ------------------  ------------------------------------------------------------------------
disarm_on_withdraw  撤回时不解除旧 entry 的 on_terminal  seed=1     step=18 op=discard  stale-guard uuid u1 leaks (no pending entry, not superseded)
stale_guard         不记录已消费 prior 的 uuid           seed=1     step=41 op=accept   error_count < 0: -1
closed_rollback     fanout 已关闭时不回滚 pending        seed=2     step=22 op=accept   pending key SampleKey(sample_id='3', epoch=1) prior uuid u2 not accepted

结果：3/3 守卫均有可复现的违例见证 —— 这三行代码都是承重的
```

`demo` 输出示例（节选）：

```text
步骤  事件                                 返回/结果                  终端c/e/x  error_cnt  progress  pending
----  -----------------------------------  -------------------------  ---------  ---------  --------  -------
2     requeue.accept(q0 prior)             accepted                     0/0/0        0         0         1
3     requeue.accept(q0 prior) again       already_pending              0/0/0        0         0         1
5     re-run finishes completed            pending cleared              1/0/0        0         1         0
6     accept same stale prior0             stale                        1/0/0        0         1         0
8     cancel_queued(q1) withdraw           state_restored=True           1/0/1        0         1         0
10    withdrawn zombie discards            live_requeue_pending=True    1/0/0        0         1         1
13    accept fresh q2 prior while drained  closed                       2/1/0        1         2         0
```

## 建模边界

**已建模**：`SampleRequeue` 的全部记账（五态 `accept`、`_pending`、`_accepted_uuids`、`_current_run` 归属、`pending_keys / cancelled_keys / sample_view`、`cancel_queued`、`cancel_before_start / uncancel`、`queue_arrive / queue_depart / queue_abandoned`、`_restore_owner`），`SampleScheduler` 的 `open / outstanding / pending / requeue / dispatch / close / teardown`，以及 `run_one` 侧的 `DISCARDED` 不写结果、`on_terminal` 无论武装与否都会被 `finally` 触发、终态落账与进度分数补回。

**未建模**（有意留白，避免模型变成第二个框架）：anyio 任务组与真实并发、`Semaphore`/`max_samples` 重调、日志 ZIP 写入、checkpoint 续跑、`EvalState` 锁与 HTTP resolver 的前置闸门（如 task 已结束、dry-run、`_is_planned`）。这些是「控制器外壳」；模型聚焦它们最终都会落到的那套共享记账，正是最容易出错的部分。

## 目录结构

```text
requeue-lifecycle-lens/
├── lens/
│   ├── model.py        # 可执行状态机：SampleRun / PendingRequeue / SchedulerModel / SampleRequeueModel + 运行器转移
│   ├── invariants.py   # 10 条不变量检查
│   ├── fuzz.py         # 确定性合法交错 fuzzer + 失败 witness
│   ├── report.py       # CJK 显示宽度表格
│   └── cli.py          # demo / fuzz / break / bench
├── tests/
│   ├── test_accept.py          # 五态受理、pending 幂等、stale、uuid 与 typed id
│   ├── test_withdraw.py        # 撤回恒等性、僵尸不误伤、关闭/拆除回调
│   ├── test_queued_cancel.py   # parked/discarded、uncancel、abandon、重停车、holds
│   ├── test_fuzz_invariants.py # fuzz 回归、三个守卫变异、不变量灵敏度
│   └── test_cli_report.py      # CLI 退出码、demo/fuzz/break/bench、CJK 对齐
├── LICENSE
└── README.md
```

## 已知局限

- 模型是上游语义的**手工转写**而非直接执行上游代码；若上游后续改动 `SampleRequeue` 的字段或顺序，需要同步更新模型（`lens/model.py` 顶部注明了对照的 commit）。
- fuzz 只产生「合法驱动事件 + 任意交错」，不模拟 resolver 的 awaits 窗口与 HTTP 层竞态；`unknown` 在模型层由 `accept` 直接返回，未在随机游走中主动构造。
- `teardown()` 只覆盖「pending 里尚未派发的 entry 被 `finally` 回调」这一种异常路径；已被派发但仍在 seeding 等待中的重跑不在模型范围内（真实框架由 `run_sample` 顶部检查 `entry.cancelled` 处理，演示第 10 步单独走查了这条路径）。
