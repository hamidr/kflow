#ifndef LAZYFLOW_ERROR_HPP
#define LAZYFLOW_ERROR_HPP

#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace lazyflow {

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
class PipeError {
 public:
  static PipeError io(std::string message);
  static PipeError closed();
  static PipeError retry_exhausted();
  static PipeError timeout();
  static PipeError memory_exceeded();
  static PipeError cancelled();
  static PipeError custom_message(std::string message);

  template <class T>
  static PipeError custom(T payload, std::string message = "custom error") {
    using Decayed = std::decay_t<T>;
    auto holder = std::make_shared<Decayed>(std::move(payload));
    return PipeError(PipeErrorKind::Custom, std::move(message),
                     detail::ErrorPayload{detail::type_tag<Decayed>(), std::move(holder)});
  }

  PipeErrorKind kind() const noexcept { return kind_; }

  std::string_view message() const noexcept { return message_; }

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
