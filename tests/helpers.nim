## Shared helpers for the `chronos_file` test submodules.
##
## Split out alongside the per-submodule test files (`test_common`,
## `test_posix_handle`, `test_posix_io`, `test_posix_flush_close`) so each can
## `import ./helpers` for the temp-path and byte-conversion utilities. The
## `counter` lives here, so the temp paths stay unique across every submodule
## that shares it.

import std/[os, strutils]
export os, strutils

import ../chronos_file/[uring_io, thread_pool_io]
# Re-exported so a test can name a single backend without repeating the
# conditional import. Both modules are compile-time stubs when their backend is
# off, so this costs nothing.
export uring_io, thread_pool_io

# `seekSeamSuspends`: true when a suspending backend (io_uring or the thread
# pool) is compiled in. Taken from the library rather than recomputed here, so
# tests and `closeImpl`'s guard cannot drift. Compile-time only — see
# `seekSeamAvailable` for the runtime half.
from ../chronos_file/posix_handle import seekSeamSuspends
export seekSeamSuspends

proc seekSeamAvailable*(): bool =
  ## True when a compiled-in suspending backend is actually usable on this
  ## thread. When false with `seekSeamSuspends` true (old kernel, sandbox,
  ## thread-spawn failure) the seam degrades to the inline `pread`/`pwrite`, so
  ## the suspending tests must `skip()`.
  ##
  ## **Not a passive query**: the probes are the backends' lazy constructors, so
  ## the first call on a thread builds whatever is compiled in (spawning pool
  ## workers, held until `closePool`/process exit) and latches the result.
  uringAvailable() or threadPoolAvailable()

proc poolWins*(): bool =
  ## True when a seekable op on this build really is dispatched to the thread
  ## pool: compiled in, not pre-empted by a usable io_uring, and the pool
  ## actually started. Shared here so the pool tests cannot drift on what "the
  ## pool wins" means. Same lazy-construction caveat as `seekSeamAvailable`.
  when not threadPoolCompiled:
    false
  else:
    when uringCompiled:
      if uringAvailable():
        return false
    threadPoolAvailable()

var counter = 0

proc tempPath*(suffix: string): string =
  inc counter
  getTempDir() / ("chronos_file_test_" & $counter & suffix)

proc realFsPath*(suffix: string): string =
  ## Scratch path for the fsync-backed pool tests, kept out of the repo root.
  ##
  ## Assumes the cache dir is a real filesystem, so fsync takes real time and
  ## the flush wall holds the workers. `$XDG_CACHE_HOME` (Linux/macOS) pointing
  ## at a tmpfs would make fsync a no-op and the tests degrade to a skip or a
  ## vacuous pass.
  let dir = getCacheDir() / "chronos_file_tests"
  createDir(dir)
  result = dir / suffix
  removeFile(result)

proc toBytes*(s: string): seq[byte] =
  result = newSeq[byte](s.len)
  for i, c in s:
    result[i] = byte(c)

template withFakeFile*(f, ctor, body: untyped) =
  ## Run `body` against a hand-built invalid-fd `AsyncFile` (`ctor`, bound to `f`),
  ## always clearing `opened` afterwards so the destructor never closes/unregister2
  ## the fake fd while unwinding. (Unregistering an fd that was never registered
  ## aborts the dispatcher, so were a regression to make `body` raise, an unwinding
  ## destructor on a still-`opened` handle would mask the test failure.)
  ##
  ## Used by the white-box peek/refill-failure tests, which need a handle in a
  ## specific buffer/pushback state but with no real descriptor. `ctor`/`body` are
  ## untyped and expand at the call site, so this needs no `chronos_file` import.
  var f = ctor
  try:
    body
  finally:
    f.opened = false
