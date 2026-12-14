#ifndef LAZYFLOW_TESTS_CHECK_HPP
#define LAZYFLOW_TESTS_CHECK_HPP

#include <cstdio>
#include <cstdlib>

namespace check {

inline int failures = 0;

inline void report(const char *file, int line, const char *what) {
  std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", file, line, what);
  ++failures;
}

inline int finish(const char *suite) {
  if (failures != 0) {
    std::fprintf(stderr, "%s: %d check(s) failed\n", suite, failures);
    return 1;
  }
  std::printf("%s: all checks passed\n", suite);
  return 0;
}

}

#define CHECK(cond)                                  \
  do {                                               \
    if (!(cond)) {                                   \
      check::report(__FILE__, __LINE__, #cond);      \
    }                                                \
  } while (0)

#define RUN(test)                     \
  do {                                \
    std::printf("test %s\n", #test);  \
    test();                           \
  } while (0)

#endif
