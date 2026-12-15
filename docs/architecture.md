# Architecture

This document explains how `kflow` achieves O(1) OS stack depth, lazy reuse,
scoped timeouts, and race-free channel handoffs.

## Two-phase design: `PlanNode` and `StepOperator`

`kflow` splits every pipeline into two representations (both declared in
`include/kflow/trampoline.hpp` and implemented in `src/trampoline.cpp`):

1. **`PlanNode` (immutable blueprint DAG)**:
   - Every `Pipe<T>` holds a `std::shared_ptr<PlanNode>` with one of five node
     kinds: `Leaf`, `Unary`, `Binary`, `Nary`, or `WithBudget`.
   - `PlanNode` is never mutated after construction, which makes copying and
     branching `Pipe<T>` O(1) and thread-safe.
   - `PlanNode::~PlanNode()` destroys unshared subtrees iteratively using an
     explicit heap stack so releasing a chain of thousands of stages cannot
     overflow the OS stack.

2. **`StepOperator` (mutable execution tree)**:
   - Terminals call `PlanNode::materialize(root, outer_budget)` to build a
     fresh `std::unique_ptr<StepOperator>` tree iteratively (also O(1) OS
     stack).
   - `MaterializeCtx` carries the active `MemoryContext` top-down, enforcing
     outer-wins scoping across nested `WithBudget` nodes.
   - `drop_operator(root)` destroys materialized operator trees iteratively in
     post-order using an explicit worklist.

## The `PullDriver` heap-stack trampoline

Rather than letting operators recursively call `co_await child->next_chunk()`,
`PullDriver` owns an explicit `std::vector<Frame>` on the heap. Each call to
`PullDriver::next_chunk()` loops on the top frame's `StepOperator::step(input)`
and interprets the returned `StepAction`:

| `StepActionKind` | Trampoline behavior |
| --- | --- |
| `PullChild` | Calls `take_child(slot)` on the current operator and pushes the child frame. |
| `PullChildGuarded` | Attaches a `StepGuard` deadline to the current frame, then pushes the child frame. |
| `PushSub` | Pushes a dynamically materialized sub-operator (used by `flat_map` / `eval_flat_map`). |
| `Await` | Suspends on a `StepFuture` coroutine (racing against the earliest active `StepGuard` if any). |
| `Emit` | Pops the completed frame, restores it into its parent via `put_child` (or hands back a sub-op), and delivers `StepInput::from_chunk` / `from_sub_chunk`. At stack depth 1, returns the chunk to the terminal. |
| `Fail` | Pops the failed frame, restores or drops it, and delivers `StepInput::from_error` to the parent. At stack depth 1, unwinds the stack and returns the error. |

Because every parent-to-child pull and child-to-parent emit happens inside a
flat `for (;;)` loop in `PullDriver::next_chunk()`, pipelines with thousands of
chained operators (verified in `tests/test_stack_safety.cpp`) execute in O(1)
OS stack space.

## Scoped deadline guards (`StepGuard`)

When `TimeoutOp` handles `StepInputKind::Start`, it returns
`StepAction::pull_child_guarded(0, StepGuard{now + duration})`. Whenever any
descendant issues `StepActionKind::Await`, `PullDriver` scans `stack_` for the
earliest active `StepGuard` and awaits
`Runtime::current()->race_deadline(future, earliest_deadline)`.

If that deadline expires first:
1. `PullDriver` unwinds all frames strictly above the guarded frame (restoring
   child slots and iteratively dropping dynamic sub-operators).
2. The guard is cleared and `StepInput::from_error(PipeError::timeout())` is
   delivered to the guarded frame.

## Formal verification of `Channel<T>`

`models/channel_runtime.qnt` specifies the bounded async channel handoff
protocol in Quint across concurrent producers, a consumer, `close()`, and
`CancelToken` cancellation. The model checks:

- Buffer length stays within `[0, CAPACITY]`.
- No lost wakeups when a sender and receiver race on buffer fill/drain.
- No capacity violations during direct handoff or woken-sender refill.
- Clean termination under concurrent `close()` and `cancel()`.

In `include/kflow/channel.hpp`, each waiter pairs an atomic `settled` flag with
an `arm()` / `trigger_resume()` lock so a coroutine handle is resumed at most
once and never resumed before `await_suspend` finishes arming.
