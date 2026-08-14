# Package

version = "0.3.0"
author = "fox0430"
description = "Asynchronous file I/O for chronos"
license = "MIT"

# Dependencies

requires "nim >= 2.0.16"
requires "chronos >= 4.2.0"

# The opt-in io_uring backend (`-d:chronosFileUring`, Linux 5.6+) additionally
# needs the `iori` library; it is deliberately NOT a hard dependency so
# the default (thread-pool) build stays dependency-light and cross-platform.

# Tasks

task test, "Run the test suite":
  exec "nim c -r tests/test_chronos_file.nim"

task testUring, "Run the test suite with the io_uring backend":
  # Needs Linux 5.6+ and iori
  exec "nim c -r -d:chronosFileUring tests/test_chronos_file.nim"

task testThreadPool, "Run the test suite with the thread-pool backend forced":
  exec "nim c -r -d:chronosFileThreadPool -d:chronosFileNoUring tests/test_chronos_file.nim"

task testSync, "Run the test suite with every suspending backend opted out":
  exec "nim c -r -d:chronosFileNoThreadPool -d:chronosFileNoUring tests/test_chronos_file.nim"

task testUringPool, "Run the test suite with both io_uring and thread-pool compiled in":
  exec "nim c -r -d:chronosFileUring -d:chronosFileThreadPool tests/test_chronos_file.nim"

task testThreadPoolStress, "Run the thread-pool stress test (not part of `test`)":
  exec "nim c -r -d:chronosFileThreadPool -d:chronosFileNoUring tests/test_thread_pool_stress.nim"

task testThreadPoolFallback,
  "Run the thread-pool runtime-fallback test (not part of `test`)":
  exec "nim c -r -d:chronosFileThreadPool -d:chronosFileNoUring tests/test_thread_pool_fallback.nim"

task testAll, "Run the all test suite include io_uring and thread-pool backends":
  exec "nim c -r tests/test_chronos_file.nim"
  # Needs Linux 5.6+ and iori
  exec "nim c -r -d:chronosFileUring tests/test_chronos_file.nim"
  exec "nim c -r -d:chronosFileThreadPool -d:chronosFileNoUring tests/test_chronos_file.nim"
  exec "nim c -r -d:chronosFileUring -d:chronosFileThreadPool tests/test_chronos_file.nim"
  exec "nim c -r -d:chronosFileNoThreadPool -d:chronosFileNoUring tests/test_chronos_file.nim"
