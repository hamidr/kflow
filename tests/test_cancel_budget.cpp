#include "check.hpp"
#include "lazyflow/budget.hpp"
#include "lazyflow/cancel.hpp"

#include <atomic>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace {

class AtomicBudget final : public lazyflow::MemoryBudget {
 public:
  explicit AtomicBudget(std::size_t cap) : cap_(cap) {}

  lazyflow::Result<void, lazyflow::MemoryExceeded> charge(std::size_t bytes) override {
    std::size_t cur = used_.load(std::memory_order_relaxed);
    for (;;) {
      if (bytes > cap_ || cur > cap_ - bytes) {
        return lazyflow::Result<void, lazyflow::MemoryExceeded>::err(lazyflow::MemoryExceeded{});
      }
      if (used_.compare_exchange_weak(cur, cur + bytes, std::memory_order_acq_rel,
                                      std::memory_order_relaxed)) {
        return lazyflow::Result<void, lazyflow::MemoryExceeded>::ok();
      }
    }
  }

  void release(std::size_t bytes) noexcept override {
    used_.fetch_sub(bytes, std::memory_order_acq_rel);
  }

  std::size_t used() const noexcept { return used_.load(std::memory_order_acquire); }

 private:
  std::size_t cap_;
  std::atomic<std::size_t> used_{0};
};

void given_cancel_token_when_cancelled_then_clones_observe_and_waiters_fire() {
  lazyflow::CancelToken token;
  lazyflow::CancelToken clone = token;
  CHECK(!token.is_cancelled());
  CHECK(!clone.is_cancelled());

  int fired = 0;
  auto reg = token.on_cancel([&]() { ++fired; });
  CHECK(fired == 0);

  clone.cancel();
  CHECK(token.is_cancelled());
  CHECK(clone.is_cancelled());
  CHECK(fired == 1);

  int late_fired = 0;
  auto late_reg = token.on_cancel([&]() { ++late_fired; });
  CHECK(late_fired == 1);
}

void given_cancel_registration_when_dropped_before_cancel_then_callback_not_called() {
  lazyflow::CancelToken token;
  int fired = 0;
  {
    auto reg = token.on_cancel([&]() { ++fired; });
  }
  token.cancel();
  CHECK(fired == 0);
}

void given_memory_context_when_custom_sizers_registered_then_sizes_containers() {
  auto budget = std::make_shared<AtomicBudget>(1024);
  auto ctx = std::make_shared<lazyflow::MemoryContext>(budget);
  ctx->with_sizer<std::string>([](const std::string &s) { return sizeof(std::string) + s.size(); })
      .with_vec_sizer<std::string>()
      .with_pair_sizer<std::string, int>();

  auto s_sizer = ctx->sizer_for<std::string>();
  std::string hello = "hello";
  CHECK(s_sizer.size_of(hello) == sizeof(std::string) + 5);

  auto v_sizer = ctx->sizer_for<std::vector<std::string>>();
  std::vector<std::string> vec{"ab", "cde"};
  CHECK(v_sizer.size_of(vec) == sizeof(std::vector<std::string>) + 2 * sizeof(std::string) + 5);

  auto p_sizer = ctx->sizer_for<std::pair<std::string, int>>();
  std::pair<std::string, int> pair{"xy", 10};
  CHECK(p_sizer.size_of(pair) == sizeof(std::string) + 2 + sizeof(int));
}

void given_charge_guard_when_exceeding_cap_or_dropping_then_enforces_and_releases() {
  auto budget = std::make_shared<AtomicBudget>(100);
  auto ctx = std::make_shared<lazyflow::MemoryContext>(budget);
  {
    lazyflow::ChargeGuard guard(ctx);
    CHECK(guard.charge(60).has_value());
    CHECK(budget->used() == 60);

    auto over = guard.charge(50);
    CHECK(!over.has_value());
    CHECK(over.error().kind() == lazyflow::PipeErrorKind::MemoryExceeded);
    CHECK(budget->used() == 60);

    CHECK(guard.set_bytes(25).has_value());
    CHECK(budget->used() == 25);
  }
  CHECK(budget->used() == 0);
}

}

int main() {
  RUN(given_cancel_token_when_cancelled_then_clones_observe_and_waiters_fire);
  RUN(given_cancel_registration_when_dropped_before_cancel_then_callback_not_called);
  RUN(given_memory_context_when_custom_sizers_registered_then_sizes_containers);
  RUN(given_charge_guard_when_exceeding_cap_or_dropping_then_enforces_and_releases);
  return check::finish("test_cancel_budget");
}
