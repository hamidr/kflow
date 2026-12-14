#ifndef LAZYFLOW_RESULT_HPP
#define LAZYFLOW_RESULT_HPP

#include <cstdlib>
#include <type_traits>
#include <utility>
#include <variant>

namespace lazyflow {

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
template <class T, class E>
class Result {
 public:
  static Result ok(T value) { return Result(detail::OkBox<T>{std::move(value)}); }

  static Result err(E error) { return Result(detail::ErrBox<E>{std::move(error)}); }

  bool has_value() const noexcept { return std::holds_alternative<detail::OkBox<T>>(storage_); }

  explicit operator bool() const noexcept { return has_value(); }

  T &value() & noexcept {
    if (!has_value()) {
      std::abort();
    }
    return std::get<detail::OkBox<T>>(storage_).value;
  }

  const T &value() const & noexcept {
    if (!has_value()) {
      std::abort();
    }
    return std::get<detail::OkBox<T>>(storage_).value;
  }

  T &&value() && noexcept {
    if (!has_value()) {
      std::abort();
    }
    return std::move(std::get<detail::OkBox<T>>(storage_).value);
  }

  E &error() & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

  const E &error() const & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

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
  static Result ok() { return Result(std::monostate{}); }

  static Result err(E error) { return Result(detail::ErrBox<E>{std::move(error)}); }

  bool has_value() const noexcept { return std::holds_alternative<std::monostate>(storage_); }

  explicit operator bool() const noexcept { return has_value(); }

  E &error() & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

  const E &error() const & noexcept {
    if (has_value()) {
      std::abort();
    }
    return std::get<detail::ErrBox<E>>(storage_).error;
  }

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
