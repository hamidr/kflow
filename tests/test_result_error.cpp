#include "check.hpp"
#include "lazyflow/error.hpp"
#include "lazyflow/result.hpp"

#include <memory>
#include <string>

namespace {

struct StagePayload {
  int code;
  std::string detail;
};

void given_result_value_when_inspected_then_returns_value() {
  auto r = lazyflow::Result<int, lazyflow::PipeError>::ok(42);
  CHECK(r.has_value());
  CHECK(static_cast<bool>(r));
  CHECK(r.value() == 42);
}

void given_result_move_only_when_moved_then_transfers_ownership() {
  auto ptr = std::make_unique<int>(99);
  auto r = lazyflow::Result<std::unique_ptr<int>, lazyflow::PipeError>::ok(std::move(ptr));
  CHECK(r.has_value());
  auto out = std::move(r).value();
  CHECK(out != nullptr);
  CHECK(*out == 99);
}

void given_result_error_when_inspected_then_returns_error() {
  auto r = lazyflow::Result<int, lazyflow::PipeError>::err(lazyflow::PipeError::timeout());
  CHECK(!r.has_value());
  CHECK(!static_cast<bool>(r));
  CHECK(r.error().kind() == lazyflow::PipeErrorKind::Timeout);
}

void given_void_result_when_ok_or_err_then_reports_state() {
  auto ok = lazyflow::Result<void, lazyflow::PipeError>::ok();
  CHECK(ok.has_value());

  auto err = lazyflow::Result<void, lazyflow::PipeError>::err(lazyflow::PipeError::closed());
  CHECK(!err.has_value());
  CHECK(err.error().kind() == lazyflow::PipeErrorKind::Closed);
}

void given_custom_error_when_downcast_then_recovers_typed_payload() {
  auto err = lazyflow::PipeError::custom<StagePayload>(StagePayload{7, "negative"}, "stage failed");
  CHECK(err.kind() == lazyflow::PipeErrorKind::Custom);
  CHECK(err.message() == "stage failed");

  const auto *payload = err.downcast_ref<StagePayload>();
  CHECK(payload != nullptr);
  if (payload != nullptr) {
    CHECK(payload->code == 7);
    CHECK(payload->detail == "negative");
  }

  CHECK(err.downcast_ref<int>() == nullptr);
}

void given_standard_pipe_errors_when_formatted_then_have_distinct_kinds() {
  CHECK(lazyflow::PipeError::io("eof").kind() == lazyflow::PipeErrorKind::Io);
  CHECK(lazyflow::PipeError::closed().kind() == lazyflow::PipeErrorKind::Closed);
  CHECK(lazyflow::PipeError::retry_exhausted().kind() == lazyflow::PipeErrorKind::RetryExhausted);
  CHECK(lazyflow::PipeError::timeout().kind() == lazyflow::PipeErrorKind::Timeout);
  CHECK(lazyflow::PipeError::memory_exceeded().kind() == lazyflow::PipeErrorKind::MemoryExceeded);
  CHECK(lazyflow::PipeError::cancelled().kind() == lazyflow::PipeErrorKind::Cancelled);
  CHECK(lazyflow::PipeError::custom_message("boom").kind() == lazyflow::PipeErrorKind::Custom);
  CHECK(lazyflow::PipeError::custom_message("boom").message() == "boom");
}

}

int main() {
  RUN(given_result_value_when_inspected_then_returns_value);
  RUN(given_result_move_only_when_moved_then_transfers_ownership);
  RUN(given_result_error_when_inspected_then_returns_error);
  RUN(given_void_result_when_ok_or_err_then_reports_state);
  RUN(given_custom_error_when_downcast_then_recovers_typed_payload);
  RUN(given_standard_pipe_errors_when_formatted_then_have_distinct_kinds);
  return check::finish("test_result_error");
}
