#ifndef LAZYFLOW_PIPE_HPP
#define LAZYFLOW_PIPE_HPP

#include "lazyflow/budget.hpp"
#include "lazyflow/cancel.hpp"
#include "lazyflow/error.hpp"
#include "lazyflow/pipe_ops.hpp"
#include "lazyflow/result.hpp"
#include "lazyflow/runtime.hpp"
#include "lazyflow/trampoline.hpp"

#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace lazyflow {

/// Lazy, cloneable, pull-based, back-pressured async stream blueprint.
template <class T>
class Pipe {
 public:
  explicit Pipe(std::shared_ptr<PlanNode> plan) : plan_(std::move(plan)) {}

  const std::shared_ptr<PlanNode> &plan() const noexcept { return plan_; }

  static Pipe<T> empty() {
    return Pipe<T>(PlanNode::leaf(
        [](const MaterializeCtx &) { return std::make_unique<detail::EmptySource>(); }));
  }

  static Pipe<T> once(T value) {
    auto shared = std::make_shared<T>(std::move(value));
    return Pipe<T>(PlanNode::leaf([shared](const MaterializeCtx &) {
      return std::make_unique<detail::OnceSource<T>>(*shared);
    }));
  }

  static Pipe<T> from_vec(std::vector<T> items) {
    auto shared = std::make_shared<const std::vector<T>>(std::move(items));
    return Pipe<T>(PlanNode::leaf([shared](const MaterializeCtx &) {
      return std::make_unique<detail::VecSource<T>>(shared);
    }));
  }

  template <class Iter>
  static Pipe<T> from_iter(Iter first, Iter last) {
    return from_vec(std::vector<T>(first, last));
  }

  template <class F>
  static Pipe<T> iterate(T init, F step) {
    auto init_ptr = std::make_shared<T>(std::move(init));
    auto fn_ptr = std::make_shared<F>(std::move(step));
    return Pipe<T>(PlanNode::leaf([init_ptr, fn_ptr](const MaterializeCtx &) {
      return std::make_unique<detail::IterateSource<T, F>>(*init_ptr, *fn_ptr);
    }));
  }

  template <class S, class F>
  static Pipe<T> unfold(S seed, F step) {
    auto seed_ptr = std::make_shared<S>(std::move(seed));
    auto fn_ptr = std::make_shared<F>(std::move(step));
    return Pipe<T>(PlanNode::leaf([seed_ptr, fn_ptr](const MaterializeCtx &) {
      return std::make_unique<detail::UnfoldSource<T, S, F>>(*seed_ptr, *fn_ptr);
    }));
  }

  template <class Factory>
  static Pipe<T> from_pull(Factory factory) {
    auto f = std::make_shared<Factory>(std::move(factory));
    return Pipe<T>(PlanNode::leaf([f](const MaterializeCtx &) {
      std::shared_ptr<PullOperator<T>> op((*f)().release());
      return std::make_unique<detail::PullAdapterOp<T>>(std::move(op));
    }));
  }

  static Pipe<T> merge(std::vector<Pipe<T>> pipes) {
    std::vector<std::shared_ptr<PlanNode>> nodes;
    nodes.reserve(pipes.size());
    for (auto &p : pipes) {
      nodes.push_back(p.plan());
    }
    return Pipe<T>(PlanNode::nary(
        std::move(nodes),
        [](std::vector<std::unique_ptr<StepOperator>> children, const MaterializeCtx &) {
          return std::make_unique<detail::MergeOp<T>>(std::move(children));
        }));
  }

  template <class A, class B>
  static Pipe<std::pair<A, B>> zip(Pipe<A> left, Pipe<B> right) {
    return Pipe<std::pair<A, B>>(PlanNode::binary(
        left.plan(), right.plan(),
        [](std::unique_ptr<StepOperator> l, std::unique_ptr<StepOperator> r,
           const MaterializeCtx &) {
          return std::make_unique<detail::ZipOp<A, B>>(std::move(l), std::move(r));
        }));
  }

  template <class F>
  auto map(F fn) const {
    using U = std::decay_t<std::invoke_result_t<F &, T>>;
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::MapOp<T, U, F>>(std::move(child), *f);
        }));
  }

  template <class F>
  auto try_map(F fn) const {
    using Res = std::invoke_result_t<F &, T>;
    using U = std::decay_t<decltype(std::declval<Res>().value())>;
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::TryMapOp<T, U, F>>(std::move(child), *f);
        }));
  }

  template <class P>
  Pipe<T> filter(P pred) const {
    auto p = std::make_shared<P>(std::move(pred));
    return Pipe<T>(PlanNode::unary(
        plan_, [p](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::FilterOp<T, P>>(std::move(child), *p);
        }));
  }

  template <class F>
  auto filter_map(F fn) const {
    using Opt = std::invoke_result_t<F &, T>;
    using U = typename std::decay_t<Opt>::value_type;
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::FilterMapOp<T, U, F>>(std::move(child), *f);
        }));
  }

  template <class F>
  auto try_filter_map(F fn) const {
    using Res = std::invoke_result_t<F &, T>;
    using Opt = std::decay_t<decltype(std::declval<Res>().value())>;
    using U = typename Opt::value_type;
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::TryFilterMapOp<T, U, F>>(std::move(child), *f);
        }));
  }

  template <class F>
  auto flat_map(F fn) const {
    using SubPipe = std::decay_t<std::invoke_result_t<F &, T>>;
    auto f = std::make_shared<F>(std::move(fn));
    return SubPipe(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &ctx) {
          return std::make_unique<detail::FlatMapOp<T, F>>(std::move(child), *f, ctx.budget);
        }));
  }

  template <class S, class F>
  auto scan(S init, F fn) const {
    using Pair = std::decay_t<std::invoke_result_t<F &, S, T>>;
    using U = typename Pair::second_type;
    auto init_ptr = std::make_shared<S>(std::move(init));
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [init_ptr, f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::ScanOp<T, U, S, F>>(std::move(child), *init_ptr, *f);
        }));
  }

  Pipe<T> take(std::size_t n) const {
    return Pipe<T>(PlanNode::unary(
        plan_, [n](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::TakeOp<T>>(std::move(child), n);
        }));
  }

  Pipe<T> drop(std::size_t n) const {
    return Pipe<T>(PlanNode::unary(
        plan_, [n](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::DropOp<T>>(std::move(child), n);
        }));
  }

  Pipe<T> skip(std::size_t n) const { return drop(n); }

  template <class P>
  Pipe<T> take_while(P pred) const {
    auto p = std::make_shared<P>(std::move(pred));
    return Pipe<T>(PlanNode::unary(
        plan_, [p](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::TakeWhileOp<T, P>>(std::move(child), *p);
        }));
  }

  Pipe<std::vector<T>> chunks(std::size_t size) const {
    return Pipe<std::vector<T>>(PlanNode::unary(
        plan_, [size](std::unique_ptr<StepOperator> child, const MaterializeCtx &ctx) {
          return std::make_unique<detail::ChunksOp<T>>(std::move(child), size, ctx.budget);
        }));
  }

  Pipe<std::pair<std::size_t, T>> enumerate() const {
    return Pipe<std::pair<std::size_t, T>>(PlanNode::unary(
        plan_, [](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::EnumerateOp<T>>(std::move(child));
        }));
  }

  Pipe<T> with_cancel(CancelToken token) const {
    return Pipe<T>(PlanNode::unary(
        plan_, [token](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::CancelOp>(std::move(child), token);
        }));
  }

  Pipe<T> with_memory_budget(std::shared_ptr<MemoryContext> ctx) const {
    return Pipe<T>(PlanNode::with_budget(plan_, std::move(ctx)));
  }

  template <class F>
  auto eval_map(F fn) const {
    using TaskType = std::invoke_result_t<F &, T>;
    using Res = decltype(std::declval<TaskType>().operator co_await().await_resume());
    using U = std::decay_t<decltype(std::declval<Res>().value())>;
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::EvalMapOp<T, U, F>>(std::move(child), *f);
        }));
  }

  template <class F>
  Pipe<T> eval_filter(F fn) const {
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<T>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::EvalFilterOp<T, F>>(std::move(child), *f);
        }));
  }

  template <class F>
  auto eval_filter_map(F fn) const {
    using TaskType = std::invoke_result_t<F &, T>;
    using Res = decltype(std::declval<TaskType>().operator co_await().await_resume());
    using Opt = std::decay_t<decltype(std::declval<Res>().value())>;
    using U = typename Opt::value_type;
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::EvalFilterMapOp<T, U, F>>(std::move(child), *f);
        }));
  }

  template <class F>
  auto eval_flat_map(F fn) const {
    using TaskType = std::invoke_result_t<F &, T>;
    using Res = decltype(std::declval<TaskType>().operator co_await().await_resume());
    using SubPipe = std::decay_t<decltype(std::declval<Res>().value())>;
    auto f = std::make_shared<F>(std::move(fn));
    return SubPipe(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &ctx) {
          return std::make_unique<detail::EvalFlatMapOp<T, F>>(std::move(child), *f, ctx.budget);
        }));
  }

  template <class S, class F>
  auto eval_scan(S init, F fn) const {
    using TaskType = std::invoke_result_t<F &, S, T>;
    using Res = decltype(std::declval<TaskType>().operator co_await().await_resume());
    using Pair = std::decay_t<decltype(std::declval<Res>().value())>;
    using U = typename Pair::second_type;
    auto init_ptr = std::make_shared<S>(std::move(init));
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<U>(PlanNode::unary(
        plan_, [init_ptr, f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::EvalScanOp<T, U, S, F>>(std::move(child), *init_ptr, *f);
        }));
  }

  template <class F>
  Pipe<T> eval_take_while(F fn) const {
    auto f = std::make_shared<F>(std::move(fn));
    return Pipe<T>(PlanNode::unary(
        plan_, [f](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::EvalTakeWhileOp<T, F>>(std::move(child), *f);
        }));
  }

  template <class Rep, class Period>
  Pipe<T> timeout(std::chrono::duration<Rep, Period> duration) const {
    auto dur = std::chrono::duration_cast<Runtime::Duration>(duration);
    return Pipe<T>(PlanNode::unary(
        plan_, [dur](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::TimeoutOp>(std::move(child), dur);
        }));
  }

  template <class Rep, class Period>
  Pipe<T> delay_by(std::chrono::duration<Rep, Period> duration) const {
    auto dur = std::chrono::duration_cast<Runtime::Duration>(duration);
    return Pipe<T>(PlanNode::unary(
        plan_, [dur](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::DelayByOp<T>>(std::move(child), dur);
        }));
  }

  template <class Rep, class Period>
  Pipe<T> throttle(std::chrono::duration<Rep, Period> interval) const {
    auto dur = std::chrono::duration_cast<Runtime::Duration>(interval);
    return Pipe<T>(PlanNode::unary(
        plan_, [dur](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::ThrottleOp<T>>(std::move(child), dur);
        }));
  }

  template <class Rep, class Period>
  Pipe<T> debounce(std::chrono::duration<Rep, Period> quiet) const {
    auto dur = std::chrono::duration_cast<Runtime::Duration>(quiet);
    return Pipe<T>(PlanNode::unary(
        plan_, [dur](std::unique_ptr<StepOperator> child, const MaterializeCtx &) {
          return std::make_unique<detail::DebounceOp<T>>(std::move(child), dur);
        }));
  }

  template <class Rep, class Period>
  Pipe<std::vector<T>> chunks_timeout(std::size_t max_size,
                                      std::chrono::duration<Rep, Period> max_wait) const {
    auto dur = std::chrono::duration_cast<Runtime::Duration>(max_wait);
    return Pipe<std::vector<T>>(PlanNode::unary(
        plan_, [max_size, dur](std::unique_ptr<StepOperator> child, const MaterializeCtx &ctx) {
          return std::make_unique<detail::ChunksTimeoutOp<T>>(std::move(child), max_size, dur,
                                                              ctx.budget);
        }));
  }

  Task<Result<std::vector<T>, PipeError>> collect() const {
    auto root = plan_;
    auto budget = PlanNode::root_budget(root);
    PullDriver driver(PlanNode::materialize(root));
    ChargeGuard guard(budget);
    Sizer<T> sizer = budget ? budget->template sizer_for<T>() : Sizer<T>{};
    std::vector<T> out;
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<std::vector<T>, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      auto charged = guard.charge(sizer.size_of_slice(chunk));
      if (!charged) {
        co_return Result<std::vector<T>, PipeError>::err(std::move(charged).error());
      }
      for (auto &item : chunk) {
        out.push_back(std::move(item));
      }
    }
    co_return Result<std::vector<T>, PipeError>::ok(std::move(out));
  }

  template <class S, class F>
  Task<Result<S, PipeError>> fold(S init, F fn) const {
    auto root = plan_;
    PullDriver driver(PlanNode::materialize(root));
    S acc = std::move(init);
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<S, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      for (auto &item : chunk) {
        acc = fn(std::move(acc), std::move(item));
      }
    }
    co_return Result<S, PipeError>::ok(std::move(acc));
  }

  template <class S, class F>
  Task<Result<S, PipeError>> eval_fold(S init, F fn) const {
    auto root = plan_;
    PullDriver driver(PlanNode::materialize(root));
    S acc = std::move(init);
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<S, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      for (auto &item : chunk) {
        auto next = co_await fn(std::move(acc), std::move(item));
        if (!next) {
          co_return Result<S, PipeError>::err(std::move(next).error());
        }
        acc = std::move(next).value();
      }
    }
    co_return Result<S, PipeError>::ok(std::move(acc));
  }

  Task<Result<std::optional<T>, PipeError>> first() const {
    auto root = plan_;
    PullDriver driver(PlanNode::materialize(root));
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<std::optional<T>, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        co_return Result<std::optional<T>, PipeError>::ok(std::nullopt);
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      if (!chunk.empty()) {
        co_return Result<std::optional<T>, PipeError>::ok(std::move(chunk.front()));
      }
    }
  }

  Task<Result<std::size_t, PipeError>> count() const {
    auto root = plan_;
    PullDriver driver(PlanNode::materialize(root));
    std::size_t total = 0;
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<std::size_t, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      total += chunk.size();
    }
    co_return Result<std::size_t, PipeError>::ok(total);
  }

  template <class F>
  Task<Result<void, PipeError>> for_each(F fn) const {
    auto root = plan_;
    PullDriver driver(PlanNode::materialize(root));
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<void, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      for (auto &item : chunk) {
        fn(std::move(item));
      }
    }
    co_return Result<void, PipeError>::ok();
  }

  template <class F>
  Task<Result<void, PipeError>> eval_for_each(F fn) const {
    auto root = plan_;
    PullDriver driver(PlanNode::materialize(root));
    for (;;) {
      auto res = co_await driver.next_chunk();
      if (!res) {
        co_return Result<void, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        break;
      }
      auto chunk = unpack_chunk<T>(std::move(*res.value()));
      for (auto &item : chunk) {
        auto step_res = co_await fn(std::move(item));
        if (!step_res) {
          co_return Result<void, PipeError>::err(std::move(step_res).error());
        }
      }
    }
    co_return Result<void, PipeError>::ok();
  }

 private:
  std::shared_ptr<PlanNode> plan_;
};

}

#endif
