#include "lazyflow/trampoline.hpp"

namespace lazyflow {

void drop_operator(std::unique_ptr<StepOperator> root) noexcept {
  if (!root) {
    return;
  }
  struct WorkItem {
    std::unique_ptr<StepOperator> op;
    bool drained;
  };
  std::vector<WorkItem> worklist;
  worklist.push_back(WorkItem{std::move(root), false});
  std::vector<std::unique_ptr<StepOperator>> children;

  while (!worklist.empty()) {
    WorkItem item = std::move(worklist.back());
    worklist.pop_back();
    if (item.drained) {
      item.op.reset();
      continue;
    }
    item.op->drain_children(children);
    if (children.empty()) {
      item.op.reset();
    } else {
      worklist.push_back(WorkItem{std::move(item.op), true});
      for (auto &child : children) {
        worklist.push_back(WorkItem{std::move(child), false});
      }
      children.clear();
    }
  }
}

void PlanNode::take_children(std::vector<std::shared_ptr<PlanNode>> &out) {
  switch (kind_) {
    case Kind::Leaf:
      break;
    case Kind::Unary:
    case Kind::WithBudget:
      if (upstream_) {
        out.push_back(std::move(upstream_));
      }
      break;
    case Kind::Binary:
      if (right_) {
        out.push_back(std::move(right_));
      }
      if (left_) {
        out.push_back(std::move(left_));
      }
      break;
    case Kind::Nary:
      for (auto &in : inputs_) {
        if (in) {
          out.push_back(std::move(in));
        }
      }
      inputs_.clear();
      break;
  }
}

PlanNode::~PlanNode() {
  std::vector<std::shared_ptr<PlanNode>> stack;
  take_children(stack);
  while (!stack.empty()) {
    auto node = std::move(stack.back());
    stack.pop_back();
    if (node && node.use_count() == 1) {
      node->take_children(stack);
    }
  }
}

std::shared_ptr<PlanNode> PlanNode::leaf(LeafFactory build) {
  auto node = std::shared_ptr<PlanNode>(new PlanNode(Kind::Leaf));
  node->leaf_build_ = std::move(build);
  return node;
}

std::shared_ptr<PlanNode> PlanNode::unary(std::shared_ptr<PlanNode> upstream, UnaryFactory build) {
  auto node = std::shared_ptr<PlanNode>(new PlanNode(Kind::Unary));
  node->upstream_ = std::move(upstream);
  node->unary_build_ = std::move(build);
  return node;
}

std::shared_ptr<PlanNode> PlanNode::binary(std::shared_ptr<PlanNode> left,
                                           std::shared_ptr<PlanNode> right, BinaryFactory build) {
  auto node = std::shared_ptr<PlanNode>(new PlanNode(Kind::Binary));
  node->left_ = std::move(left);
  node->right_ = std::move(right);
  node->binary_build_ = std::move(build);
  return node;
}

std::shared_ptr<PlanNode> PlanNode::nary(std::vector<std::shared_ptr<PlanNode>> inputs,
                                         NaryFactory build) {
  auto node = std::shared_ptr<PlanNode>(new PlanNode(Kind::Nary));
  node->inputs_ = std::move(inputs);
  node->nary_build_ = std::move(build);
  return node;
}

std::shared_ptr<PlanNode> PlanNode::with_budget(std::shared_ptr<PlanNode> upstream,
                                                std::shared_ptr<MemoryContext> ctx) {
  auto node = std::shared_ptr<PlanNode>(new PlanNode(Kind::WithBudget));
  node->upstream_ = std::move(upstream);
  node->budget_ctx_ = std::move(ctx);
  return node;
}

std::shared_ptr<MemoryContext> PlanNode::root_budget(const std::shared_ptr<PlanNode> &root) {
  if (root && root->kind_ == Kind::WithBudget) {
    return root->budget_ctx_;
  }
  return {};
}

std::unique_ptr<StepOperator> PlanNode::materialize(const std::shared_ptr<PlanNode> &root,
                                                    std::shared_ptr<MemoryContext> outer_budget) {
  enum class BuildKind {
    Visit,
    AssembleUnary,
    AssembleBinary,
    AssembleNary,
    PopBudget,
  };
  struct BuildTask {
    BuildKind kind;
    const PlanNode *node = nullptr;
    std::size_t count = 0;
  };

  std::vector<BuildTask> tasks;
  tasks.push_back(BuildTask{BuildKind::Visit, root.get(), 0});
  std::vector<std::unique_ptr<StepOperator>> built;
  std::vector<std::shared_ptr<MemoryContext>> budget_stack;
  if (outer_budget) {
    budget_stack.push_back(std::move(outer_budget));
  }

  auto current_ctx = [&budget_stack]() -> MaterializeCtx {
    if (budget_stack.empty()) {
      return MaterializeCtx{};
    }
    return MaterializeCtx{budget_stack.back()};
  };

  while (!tasks.empty()) {
    BuildTask task = tasks.back();
    tasks.pop_back();
    switch (task.kind) {
      case BuildKind::Visit: {
        const PlanNode *n = task.node;
        switch (n->kind_) {
          case Kind::Leaf:
            built.push_back(n->leaf_build_(current_ctx()));
            break;
          case Kind::Unary:
            tasks.push_back(BuildTask{BuildKind::AssembleUnary, n, 0});
            tasks.push_back(BuildTask{BuildKind::Visit, n->upstream_.get(), 0});
            break;
          case Kind::Binary:
            tasks.push_back(BuildTask{BuildKind::AssembleBinary, n, 0});
            tasks.push_back(BuildTask{BuildKind::Visit, n->right_.get(), 0});
            tasks.push_back(BuildTask{BuildKind::Visit, n->left_.get(), 0});
            break;
          case Kind::Nary:
            tasks.push_back(BuildTask{BuildKind::AssembleNary, n, n->inputs_.size()});
            for (std::size_t i = n->inputs_.size(); i > 0; --i) {
              tasks.push_back(BuildTask{BuildKind::Visit, n->inputs_[i - 1].get(), 0});
            }
            break;
          case Kind::WithBudget:
            if (budget_stack.empty() && n->budget_ctx_) {
              budget_stack.push_back(n->budget_ctx_);
              tasks.push_back(BuildTask{BuildKind::PopBudget, nullptr, 0});
            }
            tasks.push_back(BuildTask{BuildKind::Visit, n->upstream_.get(), 0});
            break;
        }
        break;
      }
      case BuildKind::AssembleUnary: {
        auto child = std::move(built.back());
        built.pop_back();
        built.push_back(task.node->unary_build_(std::move(child), current_ctx()));
        break;
      }
      case BuildKind::AssembleBinary: {
        auto right = std::move(built.back());
        built.pop_back();
        auto left = std::move(built.back());
        built.pop_back();
        built.push_back(task.node->binary_build_(std::move(left), std::move(right), current_ctx()));
        break;
      }
      case BuildKind::AssembleNary: {
        std::size_t start = built.size() - task.count;
        std::vector<std::unique_ptr<StepOperator>> children;
        children.reserve(task.count);
        for (std::size_t i = start; i < built.size(); ++i) {
          children.push_back(std::move(built[i]));
        }
        built.resize(start);
        built.push_back(task.node->nary_build_(std::move(children), current_ctx()));
        break;
      }
      case BuildKind::PopBudget:
        budget_stack.pop_back();
        break;
    }
  }

  return std::move(built.back());
}

PullDriver::PullDriver(std::unique_ptr<StepOperator> root) {
  if (root) {
    stack_.push_back(Frame{std::move(root), FrameOrigin::Root, 0, std::nullopt});
  } else {
    finished_ = true;
  }
}

PullDriver::~PullDriver() { unwind_all(); }

void PullDriver::unwind_above(std::size_t target_idx) {
  while (stack_.size() > target_idx + 1) {
    Frame frame = std::move(stack_.back());
    stack_.pop_back();
    if (frame.origin == FrameOrigin::ChildSlot) {
      stack_.back().op->put_child(frame.slot, std::move(frame.op));
    } else {
      drop_operator(std::move(frame.op));
    }
  }
}

void PullDriver::unwind_all() {
  while (!stack_.empty()) {
    Frame frame = std::move(stack_.back());
    stack_.pop_back();
    drop_operator(std::move(frame.op));
  }
}

StepFuture PullDriver::next_chunk() {
  if (finished_ || stack_.empty()) {
    co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
  }

  StepInput input = StepInput::start();

  for (;;) {
    StepAction action = stack_.back().op->step(std::move(input));
    switch (action.kind) {
      case StepActionKind::PullChild: {
        auto child = stack_.back().op->take_child(action.slot);
        stack_.push_back(Frame{std::move(child), FrameOrigin::ChildSlot, action.slot, std::nullopt});
        input = StepInput::start();
        break;
      }
      case StepActionKind::PullChildGuarded: {
        stack_.back().guard = action.guard;
        auto child = stack_.back().op->take_child(action.slot);
        stack_.push_back(Frame{std::move(child), FrameOrigin::ChildSlot, action.slot, std::nullopt});
        input = StepInput::start();
        break;
      }
      case StepActionKind::PushSub: {
        stack_.push_back(Frame{std::move(action.sub_op), FrameOrigin::Sub, 0, std::nullopt});
        input = StepInput::start();
        break;
      }
      case StepActionKind::Await: {
        std::optional<std::pair<std::size_t, Runtime::TimePoint>> earliest;
        for (std::size_t i = 0; i < stack_.size(); ++i) {
          if (stack_[i].guard.has_value()) {
            auto dl = stack_[i].guard->deadline;
            if (!earliest.has_value() || dl < earliest->second) {
              earliest.emplace(i, dl);
            }
          }
        }

        Result<std::optional<AnyChunk>, PipeError> awaited =
            earliest.has_value()
                ? co_await Runtime::current()->race_deadline(std::move(action.future),
                                                             earliest->second)
                : co_await std::move(action.future);

        if (!awaited && earliest.has_value() && awaited.error().kind() == PipeErrorKind::Timeout) {
          unwind_above(earliest->first);
          stack_.back().guard.reset();
          input = StepInput::from_error(PipeError::timeout());
        } else if (awaited) {
          input = StepInput::from_chunk(std::move(awaited).value());
        } else {
          input = StepInput::from_error(std::move(awaited).error());
        }
        break;
      }
      case StepActionKind::Emit: {
        stack_.back().guard.reset();
        if (stack_.size() == 1) {
          if (!action.chunk.has_value()) {
            finished_ = true;
            unwind_all();
          }
          co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::move(action.chunk));
        }

        Frame completed = std::move(stack_.back());
        stack_.pop_back();
        if (completed.origin == FrameOrigin::ChildSlot) {
          stack_.back().op->put_child(completed.slot, std::move(completed.op));
          input = StepInput::from_chunk(std::move(action.chunk));
        } else {
          if (action.chunk.has_value()) {
            input = StepInput::from_sub_chunk(std::move(*action.chunk), std::move(completed.op));
          } else {
            drop_operator(std::move(completed.op));
            input = StepInput::from_chunk(std::nullopt);
          }
        }
        break;
      }
      case StepActionKind::Fail: {
        stack_.back().guard.reset();
        PipeError err = std::move(*action.error);
        if (stack_.size() == 1) {
          finished_ = true;
          unwind_all();
          co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(err));
        }
        Frame failed = std::move(stack_.back());
        stack_.pop_back();
        if (failed.origin == FrameOrigin::ChildSlot) {
          stack_.back().op->put_child(failed.slot, std::move(failed.op));
        } else {
          drop_operator(std::move(failed.op));
        }
        input = StepInput::from_error(std::move(err));
        break;
      }
    }
  }
}

}
