#ifndef KFLOW_TRAMPOLINE_HPP
#define KFLOW_TRAMPOLINE_HPP

#include "kflow/budget.hpp"
#include "kflow/error.hpp"
#include "kflow/result.hpp"
#include "kflow/runtime.hpp"

#include <cstddef>
#include <cstdlib>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace kflow {

/// Base type for type-erased element chunks passed between StepOperators.
struct ChunkBase {
  virtual ~ChunkBase() = default;
};

/// Typed chunk payload storing a contiguous vector of elements.
template <class T>
struct TypedChunk final : ChunkBase {
  std::vector<T> items;
  explicit TypedChunk(std::vector<T> v) : items(std::move(v)) {}
};

using AnyChunk = std::unique_ptr<ChunkBase>;

template <class T>
AnyChunk pack_chunk(std::vector<T> chunk) {
  return std::make_unique<TypedChunk<T>>(std::move(chunk));
}

template <class T>
std::vector<T> unpack_chunk(AnyChunk chunk) {
  return std::move(static_cast<TypedChunk<T> *>(chunk.get())->items);
}

using StepFuture = Task<Result<std::optional<AnyChunk>, PipeError>>;

/// Scoped deadline guard attached to a PullDriver frame.
struct StepGuard {
  Runtime::TimePoint deadline;
};

enum class StepInputKind {
  Start,
  Chunk,
  SubChunk,
  Error,
};

class StepOperator;

/// Input delivered to StepOperator::step.
struct StepInput {
  StepInputKind kind;
  std::optional<AnyChunk> chunk;
  std::unique_ptr<StepOperator> sub_op;
  std::optional<PipeError> error;

  static StepInput start() { return StepInput{StepInputKind::Start, std::nullopt, {}, std::nullopt}; }

  static StepInput from_chunk(std::optional<AnyChunk> c) {
    return StepInput{StepInputKind::Chunk, std::move(c), {}, std::nullopt};
  }

  static StepInput from_sub_chunk(AnyChunk c, std::unique_ptr<StepOperator> sub) {
    return StepInput{StepInputKind::SubChunk, std::move(c), std::move(sub), std::nullopt};
  }

  static StepInput from_error(PipeError e) {
    return StepInput{StepInputKind::Error, std::nullopt, {}, std::move(e)};
  }
};

enum class StepActionKind {
  PullChild,
  PullChildGuarded,
  PushSub,
  Await,
  Emit,
  Fail,
};

/// Action returned by StepOperator::step to the PullDriver trampoline.
struct StepAction {
  StepActionKind kind;
  std::size_t slot = 0;
  std::optional<StepGuard> guard;
  std::unique_ptr<StepOperator> sub_op;
  StepFuture future;
  std::optional<AnyChunk> chunk;
  std::optional<PipeError> error;

  static StepAction pull_child(std::size_t slot) {
    StepAction a;
    a.kind = StepActionKind::PullChild;
    a.slot = slot;
    return a;
  }

  static StepAction pull_child_guarded(std::size_t slot, StepGuard guard) {
    StepAction a;
    a.kind = StepActionKind::PullChildGuarded;
    a.slot = slot;
    a.guard.emplace(guard);
    return a;
  }

  static StepAction push_sub(std::unique_ptr<StepOperator> sub) {
    StepAction a;
    a.kind = StepActionKind::PushSub;
    a.sub_op = std::move(sub);
    return a;
  }

  static StepAction await_fut(StepFuture fut) {
    StepAction a;
    a.kind = StepActionKind::Await;
    a.future = std::move(fut);
    return a;
  }

  static StepAction emit(std::optional<AnyChunk> chunk) {
    StepAction a;
    a.kind = StepActionKind::Emit;
    a.chunk = std::move(chunk);
    return a;
  }

  static StepAction fail(PipeError err) {
    StepAction a;
    a.kind = StepActionKind::Fail;
    a.error.emplace(std::move(err));
    return a;
  }
};

/// Non-recursive internal pull operator driven iteratively by PullDriver.
class StepOperator {
 public:
  virtual ~StepOperator() = default;

  /// Advances this operator one trampoline transition given input and returns the next StepAction.
  virtual StepAction step(StepInput input) = 0;

  /// Moves out the child operator at slot so PullDriver can push it onto the heap stack.
  virtual std::unique_ptr<StepOperator> take_child(std::size_t) { return nullptr; }

  /// Restores a previously taken child operator back into slot after its pull finishes.
  virtual void put_child(std::size_t, std::unique_ptr<StepOperator>) { std::abort(); }

  /// Transfers all owned child operators into out for iterative post-order destruction.
  virtual void drain_children(std::vector<std::unique_ptr<StepOperator>> &) {}
};

/// Iteratively destroys a StepOperator tree in post-order using O(1) OS stack.
void drop_operator(std::unique_ptr<StepOperator> root) noexcept;

/// Context passed top-down while materializing a PlanNode graph.
struct MaterializeCtx {
  std::shared_ptr<MemoryContext> budget;
};

using LeafFactory = std::function<std::unique_ptr<StepOperator>(const MaterializeCtx &)>;
using UnaryFactory =
    std::function<std::unique_ptr<StepOperator>(std::unique_ptr<StepOperator>, const MaterializeCtx &)>;
using BinaryFactory = std::function<std::unique_ptr<StepOperator>(
    std::unique_ptr<StepOperator>, std::unique_ptr<StepOperator>, const MaterializeCtx &)>;
using NaryFactory = std::function<std::unique_ptr<StepOperator>(
    std::vector<std::unique_ptr<StepOperator>>, const MaterializeCtx &)>;

/// Shared immutable blueprint graph with iterative drop and materialization.
class PlanNode {
 public:
  enum class Kind {
    Leaf,
    Unary,
    Binary,
    Nary,
    WithBudget,
  };

  ~PlanNode();

  static std::shared_ptr<PlanNode> leaf(LeafFactory build);
  static std::shared_ptr<PlanNode> unary(std::shared_ptr<PlanNode> upstream, UnaryFactory build);
  static std::shared_ptr<PlanNode> binary(std::shared_ptr<PlanNode> left,
                                          std::shared_ptr<PlanNode> right, BinaryFactory build);
  static std::shared_ptr<PlanNode> nary(std::vector<std::shared_ptr<PlanNode>> inputs,
                                        NaryFactory build);
  static std::shared_ptr<PlanNode> with_budget(std::shared_ptr<PlanNode> upstream,
                                               std::shared_ptr<MemoryContext> ctx);

  /// Returns the MemoryContext attached directly to root, if root is a WithBudget node.
  static std::shared_ptr<MemoryContext> root_budget(const std::shared_ptr<PlanNode> &root);

  /// Iteratively materializes a PlanNode graph into a StepOperator tree in O(1) OS stack.
  /// Enforces outer-wins MemoryContext scoping across nested WithBudget nodes.
  static std::unique_ptr<StepOperator> materialize(
      const std::shared_ptr<PlanNode> &root, std::shared_ptr<MemoryContext> outer_budget = {});

 private:
  explicit PlanNode(Kind kind) : kind_(kind) {}

  void take_children(std::vector<std::shared_ptr<PlanNode>> &out);

  Kind kind_;
  LeafFactory leaf_build_;
  UnaryFactory unary_build_;
  BinaryFactory binary_build_;
  NaryFactory nary_build_;
  std::shared_ptr<PlanNode> upstream_;
  std::shared_ptr<PlanNode> left_;
  std::shared_ptr<PlanNode> right_;
  std::vector<std::shared_ptr<PlanNode>> inputs_;
  std::shared_ptr<MemoryContext> budget_ctx_;
};

/// Heap-stack trampoline driving a materialized StepOperator tree in O(1) OS stack.
class PullDriver {
 public:
  explicit PullDriver(std::unique_ptr<StepOperator> root);
  ~PullDriver();

  PullDriver(PullDriver &&) noexcept = default;
  PullDriver &operator=(PullDriver &&) noexcept = default;
  PullDriver(const PullDriver &) = delete;
  PullDriver &operator=(const PullDriver &) = delete;

  /// Pulls the next type-erased chunk from the root operator, std::nullopt at EOF, or PipeError.
  StepFuture next_chunk();

 private:
  enum class FrameOrigin {
    Root,
    ChildSlot,
    Sub,
  };

  struct Frame {
    std::unique_ptr<StepOperator> op;
    FrameOrigin origin = FrameOrigin::Root;
    std::size_t slot = 0;
    std::optional<StepGuard> guard;
  };

  void unwind_above(std::size_t target_idx);
  void unwind_all();

  std::vector<Frame> stack_;
  bool finished_ = false;
};

}

#endif
