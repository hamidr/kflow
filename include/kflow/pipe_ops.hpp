#ifndef KFLOW_PIPE_OPS_HPP
#define KFLOW_PIPE_OPS_HPP

#include "kflow/budget.hpp"
#include "kflow/cancel.hpp"
#include "kflow/channel.hpp"
#include "kflow/error.hpp"
#include "kflow/result.hpp"
#include "kflow/runtime.hpp"
#include "kflow/trampoline.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <deque>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace kflow {

/// Public extension point for custom async pull-based sources.
/// Wrap a factory returning std::unique_ptr<PullOperator<T>> with Pipe<T>::from_pull().
template <class T>
class PullOperator {
 public:
  virtual ~PullOperator() = default;

  /// Produces the next non-empty chunk of elements, std::nullopt on end-of-stream,
  /// or a PipeError on failure.
  virtual Task<Result<std::optional<std::vector<T>>, PipeError>> next_chunk() = 0;
};

namespace detail {

inline constexpr std::size_t kSourceChunkSize = 256;
inline constexpr std::size_t kLazyChunkSize = 64;

class UnaryStepOp : public StepOperator {
 public:
  explicit UnaryStepOp(std::unique_ptr<StepOperator> child) : child_(std::move(child)) {}

  std::unique_ptr<StepOperator> take_child(std::size_t) override { return std::move(child_); }

  void put_child(std::size_t, std::unique_ptr<StepOperator> child) override {
    child_ = std::move(child);
  }

  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    if (child_) {
      out.push_back(std::move(child_));
    }
  }

 protected:
  std::unique_ptr<StepOperator> child_;
};

template <class T>
class VecSource final : public StepOperator {
 public:
  explicit VecSource(std::shared_ptr<const std::vector<T>> data) : data_(std::move(data)) {}

  StepAction step(StepInput) override {
    if (!data_ || offset_ >= data_->size()) {
      return StepAction::emit(std::nullopt);
    }
    std::size_t end = std::min(offset_ + kSourceChunkSize, data_->size());
    std::vector<T> chunk;
    chunk.reserve(end - offset_);
    for (std::size_t i = offset_; i < end; ++i) {
      chunk.push_back((*data_)[i]);
    }
    offset_ = end;
    return StepAction::emit(pack_chunk(std::move(chunk)));
  }

 private:
  std::shared_ptr<const std::vector<T>> data_;
  std::size_t offset_ = 0;
};

class EmptySource final : public StepOperator {
 public:
  StepAction step(StepInput) override { return StepAction::emit(std::nullopt); }
};

template <class T>
class OnceSource final : public StepOperator {
 public:
  explicit OnceSource(T value) : value_(std::move(value)) {}

  StepAction step(StepInput) override {
    if (!value_.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    std::vector<T> chunk;
    chunk.push_back(std::move(*value_));
    value_.reset();
    return StepAction::emit(pack_chunk(std::move(chunk)));
  }

 private:
  std::optional<T> value_;
};

template <class T, class F>
class IterateSource final : public StepOperator {
 public:
  IterateSource(T init, F fn) : current_(std::move(init)), fn_(std::move(fn)) {}

  StepAction step(StepInput) override {
    std::vector<T> chunk;
    chunk.reserve(kLazyChunkSize);
    for (std::size_t i = 0; i < kLazyChunkSize; ++i) {
      chunk.push_back(current_);
      current_ = fn_(current_);
    }
    return StepAction::emit(pack_chunk(std::move(chunk)));
  }

 private:
  T current_;
  F fn_;
};

template <class T, class S, class F>
class UnfoldSource final : public StepOperator {
 public:
  UnfoldSource(S seed, F fn) : state_(std::move(seed)), fn_(std::move(fn)) {}

  StepAction step(StepInput) override {
    if (!state_.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    std::vector<T> chunk;
    chunk.reserve(kLazyChunkSize);
    for (std::size_t i = 0; i < kLazyChunkSize; ++i) {
      auto next = fn_(std::move(*state_));
      if (!next.has_value()) {
        state_.reset();
        break;
      }
      chunk.push_back(std::move(next->first));
      state_.emplace(std::move(next->second));
    }
    if (chunk.empty()) {
      return StepAction::emit(std::nullopt);
    }
    return StepAction::emit(pack_chunk(std::move(chunk)));
  }

 private:
  std::optional<S> state_;
  F fn_;
};

template <class T>
class PullAdapterOp final : public StepOperator {
 public:
  explicit PullAdapterOp(std::shared_ptr<PullOperator<T>> inner) : inner_(std::move(inner)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      auto op = inner_;
      return StepAction::await_fut([](std::shared_ptr<PullOperator<T>> p) -> StepFuture {
        auto res = co_await p->next_chunk();
        if (!res) {
          co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
        }
        if (!res.value().has_value()) {
          co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
        }
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(
            pack_chunk(std::move(*res.value())));
      }(std::move(op)));
    }
    if (input.kind == StepInputKind::Chunk) {
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    std::abort();
  }

 private:
  std::shared_ptr<PullOperator<T>> inner_;
};

template <class A, class B, class F>
class MapOp final : public UnaryStepOp {
 public:
  MapOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::move(fn)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<A>(std::move(*input.chunk));
    std::vector<B> out;
    out.reserve(in.size());
    for (auto &item : in) {
      out.push_back(fn_(std::move(item)));
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  F fn_;
};

template <class A, class B, class F>
class TryMapOp final : public UnaryStepOp {
 public:
  TryMapOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::move(fn)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<A>(std::move(*input.chunk));
    std::vector<B> out;
    out.reserve(in.size());
    for (auto &item : in) {
      auto mapped = fn_(std::move(item));
      if (!mapped) {
        return StepAction::fail(std::move(mapped).error());
      }
      out.push_back(std::move(mapped).value());
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  F fn_;
};

template <class T, class P>
class FilterOp final : public UnaryStepOp {
 public:
  FilterOp(std::unique_ptr<StepOperator> child, P pred)
      : UnaryStepOp(std::move(child)), pred_(std::move(pred)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<T>(std::move(*input.chunk));
    std::vector<T> out;
    for (auto &item : in) {
      if (pred_(item)) {
        out.push_back(std::move(item));
      }
    }
    if (out.empty()) {
      return StepAction::pull_child(0);
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  P pred_;
};

template <class A, class B, class F>
class FilterMapOp final : public UnaryStepOp {
 public:
  FilterMapOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::move(fn)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<A>(std::move(*input.chunk));
    std::vector<B> out;
    for (auto &item : in) {
      auto opt = fn_(std::move(item));
      if (opt.has_value()) {
        out.push_back(std::move(*opt));
      }
    }
    if (out.empty()) {
      return StepAction::pull_child(0);
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  F fn_;
};

template <class A, class B, class F>
class TryFilterMapOp final : public UnaryStepOp {
 public:
  TryFilterMapOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::move(fn)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<A>(std::move(*input.chunk));
    std::vector<B> out;
    for (auto &item : in) {
      auto res = fn_(std::move(item));
      if (!res) {
        return StepAction::fail(std::move(res).error());
      }
      if (res.value().has_value()) {
        out.push_back(std::move(*res.value()));
      }
    }
    if (out.empty()) {
      return StepAction::pull_child(0);
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  F fn_;
};

template <class A, class F>
class FlatMapOp final : public UnaryStepOp {
 public:
  FlatMapOp(std::unique_ptr<StepOperator> child, F fn, std::shared_ptr<MemoryContext> budget)
      : UnaryStepOp(std::move(child)), fn_(std::move(fn)), budget_(std::move(budget)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (input.kind == StepInputKind::SubChunk) {
      active_sub_ = std::move(input.sub_op);
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Start) {
      if (active_sub_) {
        return StepAction::push_sub(std::move(active_sub_));
      }
      if (!pending_.empty()) {
        return start_next_sub();
      }
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Chunk) {
      if (waiting_sub_eof_) {
        waiting_sub_eof_ = false;
        if (!pending_.empty()) {
          return start_next_sub();
        }
        return StepAction::pull_child(0);
      }
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto items = unpack_chunk<A>(std::move(*input.chunk));
      for (auto &item : items) {
        pending_.push_back(std::move(item));
      }
      if (pending_.empty()) {
        return StepAction::pull_child(0);
      }
      return start_next_sub();
    }
    std::abort();
  }

  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    UnaryStepOp::drain_children(out);
    if (active_sub_) {
      out.push_back(std::move(active_sub_));
    }
  }

 private:
  StepAction start_next_sub() {
    A next = std::move(pending_.front());
    pending_.pop_front();
    auto sub_plan = fn_(std::move(next)).plan();
    waiting_sub_eof_ = true;
    return StepAction::push_sub(PlanNode::materialize(sub_plan, budget_));
  }

  F fn_;
  std::shared_ptr<MemoryContext> budget_;
  std::deque<A> pending_;
  std::unique_ptr<StepOperator> active_sub_;
  bool waiting_sub_eof_ = false;
};

template <class A, class B, class S, class F>
class ScanOp final : public UnaryStepOp {
 public:
  ScanOp(std::unique_ptr<StepOperator> child, S init, F fn)
      : UnaryStepOp(std::move(child)), state_(std::move(init)), fn_(std::move(fn)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<A>(std::move(*input.chunk));
    std::vector<B> out;
    out.reserve(in.size());
    for (auto &item : in) {
      auto pair = fn_(std::move(state_), std::move(item));
      state_ = std::move(pair.first);
      out.push_back(std::move(pair.second));
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  S state_;
  F fn_;
};

template <class T>
class TakeOp final : public UnaryStepOp {
 public:
  TakeOp(std::unique_ptr<StepOperator> child, std::size_t n)
      : UnaryStepOp(std::move(child)), remaining_(n) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      if (remaining_ == 0) {
        return StepAction::emit(std::nullopt);
      }
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<T>(std::move(*input.chunk));
    if (in.size() > remaining_) {
      in.erase(in.begin() + static_cast<std::ptrdiff_t>(remaining_), in.end());
      remaining_ = 0;
    } else {
      remaining_ -= in.size();
    }
    return StepAction::emit(pack_chunk(std::move(in)));
  }

 private:
  std::size_t remaining_;
};

template <class T>
class DropOp final : public UnaryStepOp {
 public:
  DropOp(std::unique_ptr<StepOperator> child, std::size_t n)
      : UnaryStepOp(std::move(child)), to_drop_(n) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<T>(std::move(*input.chunk));
    if (to_drop_ == 0) {
      return StepAction::emit(pack_chunk(std::move(in)));
    }
    if (in.size() <= to_drop_) {
      to_drop_ -= in.size();
      return StepAction::pull_child(0);
    }
    std::vector<T> rest;
    rest.reserve(in.size() - to_drop_);
    for (std::size_t i = to_drop_; i < in.size(); ++i) {
      rest.push_back(std::move(in[i]));
    }
    to_drop_ = 0;
    return StepAction::emit(pack_chunk(std::move(rest)));
  }

 private:
  std::size_t to_drop_;
};

template <class T, class P>
class TakeWhileOp final : public UnaryStepOp {
 public:
  TakeWhileOp(std::unique_ptr<StepOperator> child, P pred)
      : UnaryStepOp(std::move(child)), pred_(std::move(pred)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      if (stopped_) {
        return StepAction::emit(std::nullopt);
      }
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<T>(std::move(*input.chunk));
    std::vector<T> out;
    for (auto &item : in) {
      if (!pred_(item)) {
        stopped_ = true;
        break;
      }
      out.push_back(std::move(item));
    }
    if (out.empty()) {
      return StepAction::emit(std::nullopt);
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  P pred_;
  bool stopped_ = false;
};

template <class T>
class ChunksOp final : public UnaryStepOp {
 public:
  ChunksOp(std::unique_ptr<StepOperator> child, std::size_t size,
           std::shared_ptr<MemoryContext> budget)
      : UnaryStepOp(std::move(child)),
        size_(size == 0 ? 1 : size),
        guard_(budget),
        sizer_(budget ? budget->template sizer_for<T>() : Sizer<T>{}) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      if (eof_) {
        return StepAction::emit(std::nullopt);
      }
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      eof_ = true;
      if (buf_.empty()) {
        return StepAction::emit(std::nullopt);
      }
      std::vector<std::vector<T>> out;
      out.push_back(std::move(buf_));
      buf_.clear();
      guard_.release_all();
      return StepAction::emit(pack_chunk(std::move(out)));
    }
    auto in = unpack_chunk<T>(std::move(*input.chunk));
    std::vector<std::vector<T>> batches;
    for (auto &item : in) {
      std::size_t item_bytes = sizer_.size_of(item);
      auto charged = guard_.charge(item_bytes);
      if (!charged) {
        buf_.clear();
        guard_.release_all();
        return StepAction::fail(std::move(charged).error());
      }
      buf_.push_back(std::move(item));
      if (buf_.size() == size_) {
        batches.push_back(std::move(buf_));
        buf_.clear();
        guard_.release_all();
      }
    }
    if (batches.empty()) {
      return StepAction::pull_child(0);
    }
    return StepAction::emit(pack_chunk(std::move(batches)));
  }

 private:
  std::size_t size_;
  std::vector<T> buf_;
  ChargeGuard guard_;
  Sizer<T> sizer_;
  bool eof_ = false;
};

template <class T>
class EnumerateOp final : public UnaryStepOp {
 public:
  explicit EnumerateOp(std::unique_ptr<StepOperator> child) : UnaryStepOp(std::move(child)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (!input.chunk.has_value()) {
      return StepAction::emit(std::nullopt);
    }
    auto in = unpack_chunk<T>(std::move(*input.chunk));
    std::vector<std::pair<std::size_t, T>> out;
    out.reserve(in.size());
    for (auto &item : in) {
      out.emplace_back(index_++, std::move(item));
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

 private:
  std::size_t index_ = 0;
};

class CancelOp final : public UnaryStepOp {
 public:
  CancelOp(std::unique_ptr<StepOperator> child, CancelToken token)
      : UnaryStepOp(std::move(child)), token_(std::move(token)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      if (token_.is_cancelled()) {
        return StepAction::emit(std::nullopt);
      }
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    return StepAction::emit(std::move(input.chunk));
  }

 private:
  CancelToken token_;
};

template <class A, class B>
class ZipOp final : public StepOperator {
 public:
  ZipOp(std::unique_ptr<StepOperator> left, std::unique_ptr<StepOperator> right)
      : left_(std::move(left)), right_(std::move(right)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        done_ = true;
        return StepAction::emit(std::nullopt);
      }
      if (pulling_left_) {
        auto items = unpack_chunk<A>(std::move(*input.chunk));
        for (auto &x : items) {
          left_buf_.push_back(std::move(x));
        }
      } else {
        auto items = unpack_chunk<B>(std::move(*input.chunk));
        for (auto &x : items) {
          right_buf_.push_back(std::move(x));
        }
      }
    }
    if (done_) {
      return StepAction::emit(std::nullopt);
    }
    if (left_buf_.empty()) {
      pulling_left_ = true;
      return StepAction::pull_child(0);
    }
    if (right_buf_.empty()) {
      pulling_left_ = false;
      return StepAction::pull_child(1);
    }
    std::size_t count = std::min(left_buf_.size(), right_buf_.size());
    std::vector<std::pair<A, B>> out;
    out.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      out.emplace_back(std::move(left_buf_.front()), std::move(right_buf_.front()));
      left_buf_.pop_front();
      right_buf_.pop_front();
    }
    return StepAction::emit(pack_chunk(std::move(out)));
  }

  std::unique_ptr<StepOperator> take_child(std::size_t slot) override {
    return slot == 0 ? std::move(left_) : std::move(right_);
  }

  void put_child(std::size_t slot, std::unique_ptr<StepOperator> child) override {
    if (slot == 0) {
      left_ = std::move(child);
    } else {
      right_ = std::move(child);
    }
  }

  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    if (left_) {
      out.push_back(std::move(left_));
    }
    if (right_) {
      out.push_back(std::move(right_));
    }
  }

 private:
  std::unique_ptr<StepOperator> left_;
  std::unique_ptr<StepOperator> right_;
  std::deque<A> left_buf_;
  std::deque<B> right_buf_;
  bool pulling_left_ = true;
  bool done_ = false;
};

template <class T>
class MergeOp final : public StepOperator {
 public:
  explicit MergeOp(std::vector<std::unique_ptr<StepOperator>> children)
      : children_(std::move(children)) {}

  ~MergeOp() override {
    if (cancel_.has_value()) {
      cancel_->cancel();
    }
    if (chan_) {
      chan_->close();
    }
  }

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (input.kind == StepInputKind::Chunk) {
      return StepAction::emit(std::move(input.chunk));
    }
    if (!started_) {
      started_ = true;
      if (children_.empty()) {
        return StepAction::emit(std::nullopt);
      }
      cancel_.emplace();
      chan_ = Channel<Result<AnyChunk, PipeError>>::create(children_.size() * 2);
      auto remaining = std::make_shared<std::atomic<std::size_t>>(children_.size());
      auto rt = Runtime::current();
      for (auto &child : children_) {
        auto driver = std::make_shared<PullDriver>(std::move(child));
        auto ch = chan_;
        auto tok = *cancel_;
        rt->spawn([](std::shared_ptr<PullDriver> drv,
                     std::shared_ptr<Channel<Result<AnyChunk, PipeError>>> c,
                     std::shared_ptr<std::atomic<std::size_t>> rem,
                     CancelToken cancel_tok) -> Task<void> {
          for (;;) {
            if (cancel_tok.is_cancelled()) {
              break;
            }
            auto res = co_await drv->next_chunk();
            if (!res) {
              co_await c->send(Result<AnyChunk, PipeError>::err(std::move(res).error()),
                               cancel_tok);
              cancel_tok.cancel();
              break;
            }
            if (!res.value().has_value()) {
              break;
            }
            auto sent =
                co_await c->send(Result<AnyChunk, PipeError>::ok(std::move(*res.value())),
                                 cancel_tok);
            if (!sent) {
              break;
            }
          }
          if (rem->fetch_sub(1, std::memory_order_acq_rel) == 1) {
            c->close();
          }
          co_return;
        }(std::move(driver), std::move(ch), remaining, tok));
      }
      children_.clear();
    }

    auto ch = chan_;
    return StepAction::await_fut(
        [](std::shared_ptr<Channel<Result<AnyChunk, PipeError>>> c) -> StepFuture {
          auto msg = co_await c->recv();
          if (!msg) {
            co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(msg).error());
          }
          if (!msg.value().has_value()) {
            co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
          }
          auto inner = std::move(*msg.value());
          if (!inner) {
            co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(inner).error());
          }
          co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::move(inner).value());
        }(std::move(ch)));
  }

  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    for (auto &c : children_) {
      if (c) {
        out.push_back(std::move(c));
      }
    }
    children_.clear();
  }

 private:
  std::vector<std::unique_ptr<StepOperator>> children_;
  bool started_ = false;
  std::optional<CancelToken> cancel_;
  std::shared_ptr<Channel<Result<AnyChunk, PipeError>>> chan_;
};

template <class A, class B, class F>
class EvalMapOp final : public UnaryStepOp {
 public:
  EvalMapOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::make_shared<F>(std::move(fn))) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (waiting_eval_) {
      waiting_eval_ = false;
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<A>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    A next = std::move(pending_.front());
    pending_.pop_front();
    waiting_eval_ = true;
    auto f = fn_;
    return StepAction::await_fut([](std::shared_ptr<F> fn_ptr, A item) -> StepFuture {
      auto res = co_await (*fn_ptr)(std::move(item));
      if (!res) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
      }
      std::vector<B> out;
      out.push_back(std::move(res).value());
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(std::move(f), std::move(next)));
  }

 private:
  std::shared_ptr<F> fn_;
  std::deque<A> pending_;
  bool waiting_eval_ = false;
};

template <class T, class F>
class EvalFilterOp final : public UnaryStepOp {
 public:
  EvalFilterOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::make_shared<F>(std::move(fn))) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (waiting_eval_) {
      waiting_eval_ = false;
      if (input.chunk.has_value()) {
        return StepAction::emit(std::move(input.chunk));
      }
    } else if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<T>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    T next = std::move(pending_.front());
    pending_.pop_front();
    waiting_eval_ = true;
    auto f = fn_;
    return StepAction::await_fut([](std::shared_ptr<F> fn_ptr, T item) -> StepFuture {
      auto res = co_await (*fn_ptr)(item);
      if (!res) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
      }
      if (!res.value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
      }
      std::vector<T> out;
      out.push_back(std::move(item));
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(std::move(f), std::move(next)));
  }

 private:
  std::shared_ptr<F> fn_;
  std::deque<T> pending_;
  bool waiting_eval_ = false;
};

template <class A, class B, class F>
class EvalFilterMapOp final : public UnaryStepOp {
 public:
  EvalFilterMapOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::make_shared<F>(std::move(fn))) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (waiting_eval_) {
      waiting_eval_ = false;
      if (input.chunk.has_value()) {
        return StepAction::emit(std::move(input.chunk));
      }
    } else if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<A>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    A next = std::move(pending_.front());
    pending_.pop_front();
    waiting_eval_ = true;
    auto f = fn_;
    return StepAction::await_fut([](std::shared_ptr<F> fn_ptr, A item) -> StepFuture {
      auto res = co_await (*fn_ptr)(std::move(item));
      if (!res) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
      }
      if (!res.value().has_value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
      }
      std::vector<B> out;
      out.push_back(std::move(*res.value()));
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(std::move(f), std::move(next)));
  }

 private:
  std::shared_ptr<F> fn_;
  std::deque<A> pending_;
  bool waiting_eval_ = false;
};

template <class A, class F>
class EvalFlatMapOp final : public UnaryStepOp {
 public:
  EvalFlatMapOp(std::unique_ptr<StepOperator> child, F fn, std::shared_ptr<MemoryContext> budget)
      : UnaryStepOp(std::move(child)),
        fn_(std::make_shared<F>(std::move(fn))),
        budget_(std::move(budget)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (input.kind == StepInputKind::SubChunk) {
      active_sub_ = std::move(input.sub_op);
      return StepAction::emit(std::move(input.chunk));
    }
    if (waiting_eval_) {
      waiting_eval_ = false;
      auto plans = unpack_chunk<std::shared_ptr<PlanNode>>(std::move(*input.chunk));
      waiting_sub_eof_ = true;
      return StepAction::push_sub(PlanNode::materialize(plans[0], budget_));
    }
    if (input.kind == StepInputKind::Start) {
      if (active_sub_) {
        return StepAction::push_sub(std::move(active_sub_));
      }
      if (!pending_.empty()) {
        return eval_next();
      }
      return StepAction::pull_child(0);
    }
    if (input.kind == StepInputKind::Chunk) {
      if (waiting_sub_eof_) {
        waiting_sub_eof_ = false;
        if (!pending_.empty()) {
          return eval_next();
        }
        return StepAction::pull_child(0);
      }
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<A>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
      if (pending_.empty()) {
        return StepAction::pull_child(0);
      }
      return eval_next();
    }
    std::abort();
  }

  void drain_children(std::vector<std::unique_ptr<StepOperator>> &out) override {
    UnaryStepOp::drain_children(out);
    if (active_sub_) {
      out.push_back(std::move(active_sub_));
    }
  }

 private:
  StepAction eval_next() {
    A next = std::move(pending_.front());
    pending_.pop_front();
    waiting_eval_ = true;
    auto f = fn_;
    return StepAction::await_fut([](std::shared_ptr<F> fn_ptr, A item) -> StepFuture {
      auto res = co_await (*fn_ptr)(std::move(item));
      if (!res) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
      }
      std::vector<std::shared_ptr<PlanNode>> plans;
      plans.push_back(res.value().plan());
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(plans)));
    }(std::move(f), std::move(next)));
  }

  std::shared_ptr<F> fn_;
  std::shared_ptr<MemoryContext> budget_;
  std::deque<A> pending_;
  std::unique_ptr<StepOperator> active_sub_;
  bool waiting_eval_ = false;
  bool waiting_sub_eof_ = false;
};

template <class A, class B, class S, class F>
class EvalScanOp final : public UnaryStepOp {
 public:
  EvalScanOp(std::unique_ptr<StepOperator> child, S init, F fn)
      : UnaryStepOp(std::move(child)),
        state_(std::make_shared<S>(std::move(init))),
        fn_(std::make_shared<F>(std::move(fn))) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (waiting_eval_) {
      waiting_eval_ = false;
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<A>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    A next = std::move(pending_.front());
    pending_.pop_front();
    waiting_eval_ = true;
    auto f = fn_;
    auto st = state_;
    return StepAction::await_fut(
        [](std::shared_ptr<F> fn_ptr, std::shared_ptr<S> acc, A item) -> StepFuture {
          auto res = co_await (*fn_ptr)(std::move(*acc), std::move(item));
          if (!res) {
            co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
          }
          *acc = std::move(res.value().first);
          std::vector<B> out;
          out.push_back(std::move(res.value().second));
          co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
        }(std::move(f), std::move(st), std::move(next)));
  }

 private:
  std::shared_ptr<S> state_;
  std::shared_ptr<F> fn_;
  std::deque<A> pending_;
  bool waiting_eval_ = false;
};

template <class T, class F>
class EvalTakeWhileOp final : public UnaryStepOp {
 public:
  EvalTakeWhileOp(std::unique_ptr<StepOperator> child, F fn)
      : UnaryStepOp(std::move(child)), fn_(std::make_shared<F>(std::move(fn))) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (stopped_) {
      return StepAction::emit(std::nullopt);
    }
    if (waiting_eval_) {
      waiting_eval_ = false;
      if (!input.chunk.has_value()) {
        stopped_ = true;
        return StepAction::emit(std::nullopt);
      }
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<T>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    T next = std::move(pending_.front());
    pending_.pop_front();
    waiting_eval_ = true;
    auto f = fn_;
    return StepAction::await_fut([](std::shared_ptr<F> fn_ptr, T item) -> StepFuture {
      auto res = co_await (*fn_ptr)(item);
      if (!res) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(res).error());
      }
      if (!res.value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
      }
      std::vector<T> out;
      out.push_back(std::move(item));
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(std::move(f), std::move(next)));
  }

 private:
  std::shared_ptr<F> fn_;
  std::deque<T> pending_;
  bool waiting_eval_ = false;
  bool stopped_ = false;
};

class TimeoutOp final : public UnaryStepOp {
 public:
  TimeoutOp(std::unique_ptr<StepOperator> child, Runtime::Duration duration)
      : UnaryStepOp(std::move(child)), duration_(duration) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Start) {
      return StepAction::pull_child_guarded(0, StepGuard{Runtime::Clock::now() + duration_});
    }
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    return StepAction::emit(std::move(input.chunk));
  }

 private:
  Runtime::Duration duration_;
};

template <class T>
class DelayByOp final : public UnaryStepOp {
 public:
  DelayByOp(std::unique_ptr<StepOperator> child, Runtime::Duration duration)
      : UnaryStepOp(std::move(child)), duration_(duration) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (waiting_delay_) {
      waiting_delay_ = false;
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<T>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    T next = std::move(pending_.front());
    pending_.pop_front();
    waiting_delay_ = true;
    auto dur = duration_;
    return StepAction::await_fut([](Runtime::Duration d, T item) -> StepFuture {
      co_await Runtime::current()->sleep_for(d);
      std::vector<T> out;
      out.push_back(std::move(item));
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(dur, std::move(next)));
  }

 private:
  Runtime::Duration duration_;
  std::deque<T> pending_;
  bool waiting_delay_ = false;
};

template <class T>
class ThrottleOp final : public UnaryStepOp {
 public:
  ThrottleOp(std::unique_ptr<StepOperator> child, Runtime::Duration interval)
      : UnaryStepOp(std::move(child)), interval_(interval) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (waiting_sleep_) {
      waiting_sleep_ = false;
      return StepAction::emit(std::move(input.chunk));
    }
    if (input.kind == StepInputKind::Chunk) {
      if (!input.chunk.has_value()) {
        return StepAction::emit(std::nullopt);
      }
      auto in = unpack_chunk<T>(std::move(*input.chunk));
      for (auto &x : in) {
        pending_.push_back(std::move(x));
      }
    }
    if (pending_.empty()) {
      return StepAction::pull_child(0);
    }
    T next = std::move(pending_.front());
    pending_.pop_front();
    auto now = Runtime::Clock::now();
    if (!next_allowed_.has_value() || now >= *next_allowed_) {
      next_allowed_ = now + interval_;
      std::vector<T> out;
      out.push_back(std::move(next));
      return StepAction::emit(pack_chunk(std::move(out)));
    }
    auto target = *next_allowed_;
    next_allowed_ = target + interval_;
    waiting_sleep_ = true;
    return StepAction::await_fut([](Runtime::TimePoint tp, T item) -> StepFuture {
      co_await Runtime::current()->sleep_until(tp);
      std::vector<T> out;
      out.push_back(std::move(item));
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(target, std::move(next)));
  }

 private:
  Runtime::Duration interval_;
  std::optional<Runtime::TimePoint> next_allowed_;
  std::deque<T> pending_;
  bool waiting_sleep_ = false;
};

template <class T>
struct ChannelBridge {
  std::shared_ptr<Channel<Result<T, PipeError>>> chan;
  CancelToken cancel;

  static std::shared_ptr<ChannelBridge<T>> start(std::unique_ptr<StepOperator> child) {
    auto bridge = std::make_shared<ChannelBridge<T>>();
    bridge->chan = Channel<Result<T, PipeError>>::create(32);
    auto drv = std::make_shared<PullDriver>(std::move(child));
    Runtime::current()->spawn([](std::shared_ptr<PullDriver> d,
                                 std::shared_ptr<ChannelBridge<T>> b) -> Task<void> {
      for (;;) {
        if (b->cancel.is_cancelled()) {
          break;
        }
        auto res = co_await d->next_chunk();
        if (!res) {
          co_await b->chan->send(Result<T, PipeError>::err(std::move(res).error()), b->cancel);
          break;
        }
        if (!res.value().has_value()) {
          break;
        }
        auto items = unpack_chunk<T>(std::move(*res.value()));
        for (auto &item : items) {
          auto sent = co_await b->chan->send(Result<T, PipeError>::ok(std::move(item)), b->cancel);
          if (!sent) {
            b->chan->close();
            co_return;
          }
        }
      }
      b->chan->close();
      co_return;
    }(std::move(drv), bridge));
    return bridge;
  }

  ~ChannelBridge() {
    cancel.cancel();
    if (chan) {
      chan->close();
    }
  }
};

template <class T>
class DebounceOp final : public UnaryStepOp {
 public:
  DebounceOp(std::unique_ptr<StepOperator> child, Runtime::Duration quiet)
      : UnaryStepOp(std::move(child)), quiet_(quiet) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (input.kind == StepInputKind::Chunk) {
      return StepAction::emit(std::move(input.chunk));
    }
    if (!bridge_) {
      bridge_ = ChannelBridge<T>::start(std::move(child_));
    }
    auto b = bridge_;
    auto q = quiet_;
    return StepAction::await_fut([](std::shared_ptr<ChannelBridge<T>> br,
                                    Runtime::Duration quiet) -> StepFuture {
      auto first = co_await br->chan->recv();
      if (!first) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(first).error());
      }
      if (!first.value().has_value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
      }
      if (!first.value()->has_value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(*first.value()).error());
      }
      T latest = std::move(*first.value()).value();

      for (;;) {
        auto deadline = Runtime::Clock::now() + quiet;
        auto next = co_await Runtime::current()->race_deadline(br->chan->recv(), deadline);
        if (!next) {
          if (next.error().kind() == PipeErrorKind::Timeout) {
            std::vector<T> out;
            out.push_back(std::move(latest));
            co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
          }
          co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(next).error());
        }
        if (!next.value().has_value()) {
          std::vector<T> out;
          out.push_back(std::move(latest));
          co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
        }
        if (!next.value()->has_value()) {
          co_return Result<std::optional<AnyChunk>, PipeError>::err(
              std::move(*next.value()).error());
        }
        latest = std::move(*next.value()).value();
      }
    }(std::move(b), q));
  }

 private:
  Runtime::Duration quiet_;
  std::shared_ptr<ChannelBridge<T>> bridge_;
};

template <class T>
class ChunksTimeoutOp final : public UnaryStepOp {
 public:
  ChunksTimeoutOp(std::unique_ptr<StepOperator> child, std::size_t max_size,
                  Runtime::Duration max_wait, std::shared_ptr<MemoryContext> budget)
      : UnaryStepOp(std::move(child)),
        max_size_(max_size == 0 ? 1 : max_size),
        max_wait_(max_wait),
        budget_(std::move(budget)) {}

  StepAction step(StepInput input) override {
    if (input.kind == StepInputKind::Error) {
      return StepAction::fail(std::move(*input.error));
    }
    if (input.kind == StepInputKind::Chunk) {
      return StepAction::emit(std::move(input.chunk));
    }
    if (!bridge_) {
      bridge_ = ChannelBridge<T>::start(std::move(child_));
    }
    auto b = bridge_;
    auto max_n = max_size_;
    auto wait = max_wait_;
    auto budget = budget_;
    return StepAction::await_fut([](std::shared_ptr<ChannelBridge<T>> br, std::size_t n,
                                    Runtime::Duration dur,
                                    std::shared_ptr<MemoryContext> ctx) -> StepFuture {
      ChargeGuard guard(ctx);
      Sizer<T> sizer = ctx ? ctx->template sizer_for<T>() : Sizer<T>{};
      auto first = co_await br->chan->recv();
      if (!first) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(first).error());
      }
      if (!first.value().has_value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::ok(std::nullopt);
      }
      if (!first.value()->has_value()) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(*first.value()).error());
      }
      std::vector<T> batch;
      T first_val = std::move(*first.value()).value();
      auto ch0 = guard.charge(sizer.size_of(first_val));
      if (!ch0) {
        co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(ch0).error());
      }
      batch.push_back(std::move(first_val));

      auto deadline = Runtime::Clock::now() + dur;
      while (batch.size() < n) {
        auto next = co_await Runtime::current()->race_deadline(br->chan->recv(), deadline);
        if (!next) {
          if (next.error().kind() == PipeErrorKind::Timeout) {
            break;
          }
          co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(next).error());
        }
        if (!next.value().has_value()) {
          break;
        }
        if (!next.value()->has_value()) {
          co_return Result<std::optional<AnyChunk>, PipeError>::err(
              std::move(*next.value()).error());
        }
        T val = std::move(*next.value()).value();
        auto ch = guard.charge(sizer.size_of(val));
        if (!ch) {
          co_return Result<std::optional<AnyChunk>, PipeError>::err(std::move(ch).error());
        }
        batch.push_back(std::move(val));
      }

      std::vector<std::vector<T>> out;
      out.push_back(std::move(batch));
      co_return Result<std::optional<AnyChunk>, PipeError>::ok(pack_chunk(std::move(out)));
    }(std::move(b), max_n, wait, std::move(budget)));
  }

 private:
  std::size_t max_size_;
  Runtime::Duration max_wait_;
  std::shared_ptr<MemoryContext> budget_;
  std::shared_ptr<ChannelBridge<T>> bridge_;
};

}
}

#endif
