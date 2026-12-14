#include "check.hpp"
#include "kflow/error.hpp"
#include "kflow/result.hpp"

#include <memory>
#include <string>

namespace {

struct StagePayload {
  int code;
  std::string detail;
};

void given_result_value_when_inspected_then_returns_value() {
  auto r = kflow::Result<int, kflow::PipeError>::ok(42);
  CHECK(r.has_value());
  CHECK(static_cast<bool>(r));
  CHECK(r.value() == 42);
}

void given_result_move_only_when_moved_then_transfers_ownership() {
  auto ptr = std::make_unique<int>(99);
  auto r = kflow::Result<std::unique_ptr<int>, kflow::PipeError>::ok(std::move(ptr));
  CHECK(r.has_value());
  auto out = std::move(r).value();
  CHECK(out != nullptr);
  CHECK(*out == 99);
}

void given_result_error_when_inspected_then_returns_error() {
  auto r = kflow::Result<int, kflow::PipeError>::err(kflow::PipeError::timeout());
  CHECK(!r.has_value());
  CHECK(!static_cast<bool>(r));
  CHECK(r.error().kind() == kflow::PipeErrorKind::Timeout);
}

void given_void_result_when_ok_or_err_then_reports_state() {
  auto ok = kflow::Result<void, kflow::PipeError>::ok();
  CHECK(ok.has_value());

  auto err = kflow::Result<void, kflow::PipeError>::err(kflow::PipeError::closed());
  CHECK(!err.has_value());
  CHECK(err.error().kind() == kflow::PipeErrorKind::Closed);
}

void given_custom_error_when_downcast_then_recovers_typed_payload() {
  auto err = kflow::PipeError::custom<StagePayload>(StagePayload{7, "negative"}, "stage failed");
  CHECK(err.kind() == kflow::PipeErrorKind::Custom);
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
  CHECK(kflow::PipeError::io("eof").kind() == kflow::PipeErrorKind::Io);
  CHECK(kflow::PipeError::closed().kind() == kflow::PipeErrorKind::Closed);
  CHECK(kflow::PipeError::retry_exhausted().kind() == kflow::PipeErrorKind::RetryExhausted);
  CHECK(kflow::PipeError::timeout().kind() == kflow::PipeErrorKind::Timeout);
  CHECK(kflow::PipeError::memory_exceeded().kind() == kflow::PipeErrorKind::MemoryExceeded);
  CHECK(kflow::PipeError::cancelled().kind() == kflow::PipeErrorKind::Cancelled);
  CHECK(kflow::PipeError::custom_message("boom").kind() == kflow::PipeErrorKind::Custom);
  CHECK(kflow::PipeError::custom_message("boom").message() == "boom");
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
