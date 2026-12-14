#include "check.hpp"
#include "lazyflow/lazyflow.hpp"

#include <pthread.h>
#include <cstddef>
#include <vector>

namespace {

using namespace lazyflow;

struct StackResult {
  bool ok = false;
  int value = 0;
};

void *run_deep_pipeline(void *arg) {
  auto *out = static_cast<StackResult *>(arg);
  auto pipe = Pipe<int>::from_vec({1, 2, 3});
  constexpr int stages = 5000;
  for (int i = 0; i < stages; ++i) {
    pipe = pipe.map([](int x) { return x + 1; });
  }
  Runtime rt(2);
  auto res = rt.block_on(pipe.collect());
  if (res.has_value() && res.value().size() == 3 && res.value()[0] == 1 + stages &&
      res.value()[2] == 3 + stages) {
    out->ok = true;
    out->value = res.value()[0];
  }
  return nullptr;
}

void given_5000_nested_stages_on_small_thread_stack_then_executes_and_drops_safely() {
  pthread_attr_t attr;
  CHECK(pthread_attr_init(&attr) == 0);
  std::size_t stack_bytes = 256 * 1024;
  CHECK(pthread_attr_setstacksize(&attr, stack_bytes) == 0);

  StackResult result;
  pthread_t tid;
  CHECK(pthread_create(&tid, &attr, run_deep_pipeline, &result) == 0);
  CHECK(pthread_join(tid, nullptr) == 0);
  CHECK(pthread_attr_destroy(&attr) == 0);

  CHECK(result.ok);
  CHECK(result.value == 5001);
}

void given_deep_flat_map_chain_then_executes_and_drops_without_stack_overflow() {
  auto pipe = Pipe<int>::once(0);
  constexpr int depth = 1000;
  for (int i = 0; i < depth; ++i) {
    pipe = pipe.flat_map([](int x) { return Pipe<int>::once(x + 1); });
  }
  Runtime rt(2);
  auto res = rt.block_on(pipe.first());
  CHECK(res.has_value());
  CHECK(res.value().has_value() && *res.value() == depth);
}

}

int main() {
  RUN(given_5000_nested_stages_on_small_thread_stack_then_executes_and_drops_safely);
  RUN(given_deep_flat_map_chain_then_executes_and_drops_without_stack_overflow);
  return check::finish("test_stack_safety");
}
