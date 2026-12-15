#ifndef KFLOW_RESULT_HPP
#define KFLOW_RESULT_HPP

#include <cstdlib>
#include <type_traits>
#include <utility>
#include <variant>

namespace kflow {

namespace detail {

template <class T>
struct OkBox {
  T value;
};

template <class E>
struct ErrBox {
  E error;
};

}

/// Value-or-error return type compatible with exception-free C++20 builds.
/// Accessing value() on an error or error() on a value calls std::abort().
template <class T, class E>
class Result {
 public:
  /// Constructs a successful Result holding value.
  static Result ok(T value) { return Result(detail::OkBox<T>{std::move(value)}); }

  /// Constructs a failed Result holding error.
  static Result err(E error) { return Result(detail::ErrBox<E>{std::move(error)}); }

  /// Returns true if this Result holds a value rather than an error.
  bool has_value() const noexcept { return std::holds_alternative<detail::OkBox<T>>(storage_); }

  /// Equivalent to has_value().
  explicit operator bool() const noexcept { return has_value(); }

  /// Returns a mutable reference to the stored value; aborts if in error state.
  T &value() & noexcept {
    if (!has_value()) {
      std::abort();
    }
    return std::get<detail::OkBox<T>>(storage_).value;
  }

  /// Returns a const reference to the stored value; aborts if in error state.
  const T &value() const & noexcept {
    if (!has_value()) {
      std::abort();
    }
    return std::get<detail::OkBox<T>>(storage_).value;
  }

  /// Moves out the stored value; aborts if in error state.
  T &&value() && noexcept {
    if (!has_value()) {
      std::abort();
    }
    return std::move(std::get<detail::OkBox<T>>(storage_).value);
  }

  /// Returns a mutable reference to the stored error; aborts if in value state.
  E &error() & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

  /// Returns a const reference to the stored error; aborts if in value state.
  const E &error() const & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

  /// Moves out the stored error; aborts if in value state.
  E &&error() && noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::move(std::get<detail::ErrBox<E>>(storage_).error);
  }

 private:
  explicit Result(detail::OkBox<T> ok_box) : storage_(std::move(ok_box)) {}
  explicit Result(detail::ErrBox<E> err_box) : storage_(std::move(err_box)) {}

  std::variant<detail::OkBox<T>, detail::ErrBox<E>> storage_;
};

/// Specialization of Result for operations with no return value.
template <class E>
class Result<void, E> {
 public:
  /// Constructs a successful empty Result.
  static Result ok() { return Result(std::monostate{}); }

  /// Constructs a failed Result holding error.
  static Result err(E error) { return Result(detail::ErrBox<E>{std::move(error)}); }

  /// Returns true if this Result represents success.
  bool has_value() const noexcept { return std::holds_alternative<std::monostate>(storage_); }

  /// Equivalent to has_value().
  explicit operator bool() const noexcept { return has_value(); }

  /// Returns a mutable reference to the stored error; aborts if in ok state.
  E &error() & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

  /// Returns a const reference to the stored error; aborts if in ok state.
  const E &error() const & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

  /// Moves out the stored error; aborts if in ok state.
  E &&error() && noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::move(std::get<detail::ErrBox<E>>(storage_).error);
  }

 private:
  explicit Result(std::monostate ok_tag) : storage_(ok_tag) {}
  explicit Result(detail::ErrBox<E> err_box) : storage_(std::move(err_box)) {}

  std::variant<std::monostate, detail::ErrBox<E>> storage_;
};

}

#endif
