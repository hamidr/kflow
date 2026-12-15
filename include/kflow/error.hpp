#ifndef KFLOW_ERROR_HPP
#define KFLOW_ERROR_HPP

#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace kflow {

namespace detail {

template <class T>
inline const void *type_tag() noexcept {
  static const char tag = 0;
  return &tag;
}

struct ErrorPayload {
  const void *tag;
  std::shared_ptr<void> data;
};

}

/// Discriminant for PipeError variants.
enum class PipeErrorKind {
  Io,
  Closed,
  RetryExhausted,
  Timeout,
  MemoryExceeded,
  Cancelled,
  Custom,
};

/// Error type propagated across pipe stages and terminals.
/// Supports typed custom payloads retrievable via downcast_ref<T>() without RTTI.
class PipeError {
 public:
  /// Creates an I/O error with a descriptive message.
  static PipeError io(std::string message);

  /// Creates an error indicating a closed Channel.
  static PipeError closed();

  /// Creates an error indicating all retry attempts were exhausted.
  static PipeError retry_exhausted();

  /// Creates an error indicating a deadline or timeout elapsed.
  static PipeError timeout();

  /// Creates an error indicating a MemoryBudget rejected a charge.
  static PipeError memory_exceeded();

  /// Creates an error indicating cooperative cancellation via CancelToken.
  static PipeError cancelled();

  /// Creates a Custom error carrying only a message and no typed payload.
  static PipeError custom_message(std::string message);

  /// Creates a Custom error carrying a typed payload of decayed type T.
  template <class T>
  static PipeError custom(T payload, std::string message = "custom error") {
    using Decayed = std::decay_t<T>;
    auto holder = std::make_shared<Decayed>(std::move(payload));
    return PipeError(PipeErrorKind::Custom, std::move(message),
                     detail::ErrorPayload{detail::type_tag<Decayed>(), std::move(holder)});
  }

  /// Returns the error category discriminant.
  PipeErrorKind kind() const noexcept { return kind_; }

  /// Returns a human-readable diagnostic message.
  std::string_view message() const noexcept { return message_; }

  /// Returns a pointer to the stored custom payload if kind() is Custom and its
  /// decayed type matches T; otherwise returns nullptr.
  template <class T>
  const T *downcast_ref() const noexcept {
    using Decayed = std::decay_t<T>;
    if (kind_ != PipeErrorKind::Custom || !payload_.data ||
        payload_.tag != detail::type_tag<Decayed>()) {
      return nullptr;
    }
    return static_cast<const Decayed *>(payload_.data.get());
  }

 private:
  PipeError(PipeErrorKind kind, std::string message, detail::ErrorPayload payload = {nullptr, {}})
      : kind_(kind), message_(std::move(message)), payload_(std::move(payload)) {}

  PipeErrorKind kind_;
  std::string message_;
  detail::ErrorPayload payload_;
};

}

#endif
