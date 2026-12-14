cmake_minimum_required(VERSION 3.20)
project(kflow VERSION 0.1.0 LANGUAGES CXX)

option(KFLOW_BUILD_TESTS "Build kflow test suite" ON)
option(KFLOW_SANITIZE "Enable ASan and UBSan" OFF)
option(KFLOW_NO_EXCEPTIONS "Compile library and tests with -fno-exceptions" ON)
set(KFLOW_KLISP_DIR "" CACHE PATH "Optional path to klisp-capi directory for bridge tests")

add_library(kflow STATIC
  src/error.cpp
  src/cancel.cpp
  src/runtime.cpp
  src/trampoline.cpp
)
add_library(kflow::kflow ALIAS kflow)

target_include_directories(kflow
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)

target_compile_features(kflow PUBLIC cxx_std_20)
set_target_properties(kflow PROPERTIES
  CXX_STANDARD 20
  CXX_STANDARD_REQUIRED ON
  CXX_EXTENSIONS OFF
)

find_package(Threads REQUIRED)
target_link_libraries(kflow PUBLIC Threads::Threads)

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(kflow PRIVATE -Wall -Wextra -Wpedantic)
  if(KFLOW_NO_EXCEPTIONS)
    target_compile_options(kflow PRIVATE -fno-exceptions)
  endif()
  if(KFLOW_SANITIZE)
    target_compile_options(kflow PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
    target_link_options(kflow PUBLIC -fsanitize=address,undefined)
  endif()
endif()

if(KFLOW_BUILD_TESTS)
  enable_testing()

  function(kflow_add_test name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE kflow::kflow)
    target_compile_features(${name} PRIVATE cxx_std_20)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
      target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic)
      if(KFLOW_NO_EXCEPTIONS)
        target_compile_options(${name} PRIVATE -fno-exceptions)
      endif()
    endif()
    add_test(NAME ${name} COMMAND ${name})
  endfunction()

  kflow_add_test(test_result_error tests/test_result_error.cpp)
  kflow_add_test(test_cancel_budget tests/test_cancel_budget.cpp)
  kflow_add_test(test_runtime_channel tests/test_runtime_channel.cpp)
  kflow_add_test(test_trampoline tests/test_trampoline.cpp)
  kflow_add_test(test_pipe_core tests/test_pipe_core.cpp)
  kflow_add_test(test_pipe_async_time tests/test_pipe_async_time.cpp)
  kflow_add_test(test_stack_safety tests/test_stack_safety.cpp)

  if(KFLOW_KLISP_DIR)
    find_library(KLISP_CAPI_LIB
      NAMES klisp_capi klisp
      PATHS
        "${KFLOW_KLISP_DIR}/target/release"
        "${KFLOW_KLISP_DIR}/target/debug"
        "${KFLOW_KLISP_DIR}/build"
      NO_DEFAULT_PATH
      REQUIRED
    )
    add_executable(test_klisp_bridge tests/test_klisp_bridge.cpp)
    target_include_directories(test_klisp_bridge PRIVATE "${KFLOW_KLISP_DIR}/include")
    target_link_libraries(test_klisp_bridge PRIVATE kflow::kflow "${KLISP_CAPI_LIB}")
    target_compile_features(test_klisp_bridge PRIVATE cxx_std_20)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
      target_compile_options(test_klisp_bridge PRIVATE -Wall -Wextra -Wpedantic)
      if(KFLOW_NO_EXCEPTIONS)
        target_compile_options(test_klisp_bridge PRIVATE -fno-exceptions)
      endif()
    endif()
    add_test(NAME test_klisp_bridge COMMAND test_klisp_bridge)
  endif()
endif()

include(GNUInstallDirs)
install(TARGETS kflow ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY include/kflow DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
