## Runtime-fallback test for the thread-pool backend.
##
## Deliberately **not** part of the umbrella runner (`test_chronos_file.nim`):
## it caps the process's thread budget with `RLIMIT_NPROC` to make the pool's
## `createThread` fail, and that cap is process-wide, so it must run in its own
## binary (`nimble testThreadPoolFallback`).
##
## It pins the escape hatch the functional suite cannot reach: every other pool
## test gates on `poolWins()`, which *skips* when the pool fails to start — so a
## regression breaking pool construction would turn the suite green instead of
## red. Here the pool is provably down and the assertions run anyway, covering
## `threadPoolFailure()` carrying the latched error and the seam degrading to
## the inline synchronous tail (future finished on return) rather than hanging.
##
## Linux-only: `RLIMIT_NPROC` is the mechanism, and a privileged process
## (CAP_SYS_RESOURCE) ignores it — the test detects that and skips.

import pkg/chronos/unittest2/asynctests

import ../chronos_file
import helpers

when defined(linux) and threadPoolCompiled:
  import std/posix

  const rlimitNproc = cint(6)
    ## Linux's `RLIMIT_NPROC`; `std/posix` only exports `RLIMIT_NOFILE` and
    ## `RLIMIT_STACK`, so the constant is supplied here.

suite "chronos_file: thread-pool runtime fallback":
  teardown:
    checkLeaks()

  asyncTest "a pool that cannot spawn workers degrades to the sync tail":
    when not (defined(linux) and threadPoolCompiled):
      skip()
      return
    else:
      var oldLim: RLimit
      if getrlimit(rlimitNproc, oldLim) != 0:
        skip()
        return
      var lim = oldLim
      lim.rlim_cur = 1
        # Below any real UID's live process count, so the workers' `createThread`
        # fails with EAGAIN and `newThreadPool` raises. A privileged process
        # ignores the cap; the guard below turns that into a skip.
      if setrlimit(rlimitNproc, lim) != 0:
        skip()
        return
      try:
        if threadPoolAvailable():
          # The cap did not bite (privileged): the fallback cannot be provoked.
          skip()
          return
        check threadPoolFailure() != ""

        # The seam fell through to the inline synchronous tail: I/O still works
        # and completes at the call site instead of suspending — what separates
        # the fallback from a pool that merely queued the op.
        let path = tempPath(".bin")
        let f = openAsync(path, fmReadWrite)
        let w = f.write(@[byte 1, 2, 3, 4])
        check w.finished() # sync tail completes inline; no worker is involved
        await w
        check (await f.readAt(0, 4)) == @[byte 1, 2, 3, 4]
        f.close()
        removeFile(path)
      finally:
        discard setrlimit(rlimitNproc, oldLim)
