#include "lazyflow/error.hpp"

namespace lazyflow {

PipeError PipeError::io(std::string message) {
  return PipeError(PipeErrorKind::Io, std::move(message));
}

PipeError PipeError::closed() { return PipeError(PipeErrorKind::Closed, "channel closed"); }

PipeError PipeError::retry_exhausted() {
  return PipeError(PipeErrorKind::RetryExhausted, "retry exhausted");
}

PipeError PipeError::timeout() { return PipeError(PipeErrorKind::Timeout, "timeout"); }

PipeError PipeError::memory_exceeded() {
  return PipeError(PipeErrorKind::MemoryExceeded, "memory budget exceeded");
}

PipeError PipeError::cancelled() { return PipeError(PipeErrorKind::Cancelled, "pipe cancelled"); }

PipeError PipeError::custom_message(std::string message) {
  return PipeError(PipeErrorKind::Custom, std::move(message));
}

}
