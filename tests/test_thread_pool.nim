## Tests for the thread-pool backend (`chronos_file/thread_pool_io`).
##
## The pool runs the same syscalls as the synchronous tail, but on a worker
## thread, so the seam *suspends*. Functionally it is indistinguishable from the
## sync backend — the backend-agnostic suites already cover the results — so this
## pins only what this backend does: concurrent in-flight ops, drain-on-cancel of
## an unabortable syscall, `closeWait` draining the worker, and `flush` via a
## pooled worker.
##
## Every test is skipped unless the pool actually wins the seam (`poolWins()`):
## it is second in the io_uring -> pool -> sync order, so a usable ring or a
## pool that failed to start never reaches it.

import std/[monotimes, times]

import pkg/chronos/unittest2/asynctests

import ../chronos_file
import ../chronos_file/posix_handle # seekFuts / seekOpInFlight: drain-set white-box
import helpers # `poolWins()`: the combined compile-time + runtime gate

suite "chronos_file: thread-pool backend":
  teardown:
    checkLeaks()

  asyncTest "seekable reads and writes round-trip through the pool":
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)

    # Both the implicit-offset and the positioned surface funnel through the same
    # two seams, so covering one op of each pins every caller above them.
    let w = f.write(@[byte 0, 1, 2, 3, 4, 5, 6, 7])
    check not w.finished() # dispatched to a worker rather than run inline
    await w

    f.setFilePos(0)
    check (await f.read(8)) == @[byte 0, 1, 2, 3, 4, 5, 6, 7]
    check (await f.readAt(4, 4)) == @[byte 4, 5, 6, 7]
    await f.writeAt(2, @[byte 0xAA, 0xBB])
    check (await f.readAt(2, 2)) == @[byte 0xAA, 0xBB]

    # fsync and fdatasync take the third job kind; on a platform without
    # `fdatasync` the worker substitutes `fsync`, which is why both must succeed.
    await f.flush()
    await f.flush(flushDataOnly)

    f.close()
    removeFile(path)

  asyncTest "threadPoolFailure is empty while the pool is usable":
    if not poolWins():
      skip()
      return
    check threadPoolFailure() == ""

  asyncTest "positioned reads run concurrently in flight":
    # The point of the backend: several ops are genuinely outstanding at once.
    # Positioned reads touch no shared handle state (no offset slot), so four can
    # be submitted before any completes — on the sync backend each would have
    # finished at its call, making the `not finished()` checks impossible.
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)
    await f.write(@[byte 0, 1, 2, 3, 4, 5, 6, 7])

    let futs = @[f.readAt(0, 2), f.readAt(2, 2), f.readAt(4, 2), f.readAt(6, 2)]
    for fut in futs:
      check not fut.finished() # all four in flight simultaneously
    check f.seekFuts.len == 4 # ...and all four are in the drain set

    check (await futs[0]) == @[byte 0, 1]
    check (await futs[1]) == @[byte 2, 3]
    check (await futs[2]) == @[byte 4, 5]
    check (await futs[3]) == @[byte 6, 7]
    check f.seekFuts.len == 0 # each settle callback excised its own entry

    f.close()
    removeFile(path)

  asyncTest "completions are delivered by the signal, not the backstop tick":
    # The coalesced completion signal (`fireSync`) wakes the dispatcher promptly;
    # the always-armed 50 ms backstop only covers a signal that never gets
    # through. Merely awaiting ops cannot tell the two apart — with the fire path
    # dead every op still settles, just up to a tick late. This pins the
    # difference: sequential round-trips each pay the delivery latency, so a live
    # signal keeps the total far below one tick per op while a dead signal pushes
    # each op toward it. The bound is generous per op yet far below the 50 ms
    # tick, and summing many ops averages out scheduling spikes.
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)
    await f.write(@[byte 1, 2, 3, 4])

    const
      ops = 100
      boundPerOpMs = 10 # live wake is well under; the backstop tick is 50 ms

    let start = getMonoTime()
    for _ in 0 ..< ops:
      check (await f.readAt(0, 4)) == @[byte 1, 2, 3, 4]
    let elapsedMs = (getMonoTime() - start).inMilliseconds
    check elapsedMs < ops * boundPerOpMs

    f.close()
    removeFile(path)

  asyncTest "cancelling a low-level read drains the worker before settling":
    # Drain-on-cancel (the zero-copy contract). A syscall on a worker cannot be
    # aborted, so the public future — built with `OwnCancelSchedule` — stays
    # pending until the worker returns, and only then settles `Cancelled`. The
    # caller is blocked inside `cancelAndWait` for that whole window, which is
    # what keeps its buffer alive while the kernel may still be writing into it.
    # Were the future force-finished on cancel instead, `dst` could be freed
    # under an in-flight `pread`: a use-after-free this test is the guard for.
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)
    await f.write(@[byte 1, 2, 3, 4])

    var dst = newSeq[byte](4)
    let fut = f.readBufferAt(0, addr dst[0], dst.len)
    check not fut.finished()
    await fut.cancelAndWait() # returns only once the worker's pread is done
    check fut.cancelled()
    check f.seekFuts.len == 0 # settled, so no longer in the drain set

    # The handle is untouched by the cancellation: the next op works normally.
    check (await f.readAt(0, 4)) == @[byte 1, 2, 3, 4]

    f.close()
    removeFile(path)

  asyncTest "cancel settles only after the worker drains the op, not before":
    # The positive half of the zero-copy contract: `cancelAndWait` returning must
    # mean the worker's syscall has already finished with the caller's buffer. To
    # make that observable, the read is queued *behind* a wall of flushes
    # saturating every worker, so at cancellation it has provably not run yet. A
    # force-cancel implementation would settle right there with `dst` untouched;
    # drain-on-cancel keeps the future pending until a worker runs the `pread`,
    # so `dst` holds the file's bytes when `cancelAndWait` returns. Checking the
    # buffer — not just `cancelled()` — is what tells the two apart.
    #
    # The file lives on the working directory's filesystem, not `getTempDir()`:
    # the wall of flushes only holds the workers back while fsync takes real
    # time, which tmpfs does not. A real filesystem is what makes a force-cancel
    # regression get *caught*.
    if not poolWins():
      skip()
      return
    let path = getCurrentDir() / "chronos_file_test_drain_order.bin"
    let f = openAsync(path, fmReadWrite)
    await f.write(@[byte 1, 2, 3, 4])

    # Saturate every worker with a flush (fsync on a real filesystem takes
    # milliseconds), so the read below queues behind them all. Sized off the live
    # pool — one flush per worker — so a pinned pool size still saturates.
    let wall =
      when threadPoolCompiled:
        workerCount(threadPoolInstance())
      else:
        32 # unreachable: poolWins() is false when the pool is compiled out
    var flushes: seq[Future[void].Raising([AsyncFileError])]
    for _ in 0 ..< wall:
      flushes.add(f.flush())

    var dst = newSeq[byte](4)
    let fut = f.readBufferAt(0, addr dst[0], dst.len)
    await fut.cancelAndWait() # returns only once the worker's pread is done
    check fut.cancelled()
    # The drain guarantee: the pread ran to completion before the future settled,
    # so the buffer carries the file's content. A force-cancel settle would have
    # returned from `cancelAndWait` with `dst` still all zero.
    check dst == @[byte 1, 2, 3, 4]

    for fl in flushes:
      try:
        await fl
      except AsyncFileError:
        discard
    f.close()
    removeFile(path)

  asyncTest "closeWait drains an in-flight pooled write":
    # `closeWait` must not close the fd while a worker still holds it: the fd
    # could be reused and the worker would write into an unrelated file. It
    # cancels every tracked op and awaits the drain (here, waiting for the
    # worker's syscall to return).
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)

    let w = f.write(@[byte 9, 8, 7, 6])
    check not w.finished()
    await f.closeWait()
    check w.finished() # drained, not abandoned
    check f.isClosed()

    removeFile(path)

  asyncTest "flush is dispatched to the pool, not a per-call thread":
    # `flush` behaves identically on every backend by design, and the
    # per-call-thread fallback suspends just like the pool — so no black-box
    # check can tell the branches apart, and the branch gets a white-box pin: a
    # pending flush must show up as a job in the pool's inflight count. Also
    # pinned: it suspends, is not cancellable, and the data is durable
    # afterwards.
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)
    await f.write(@[byte 1, 2, 3, 4])

    let fut = f.flush()
    check not fut.finished()
    when threadPoolCompiled:
      # Nothing else is in flight, so the count is exactly this flush's job; a
      # per-call thread would leave the pool empty. Deterministic: the loop
      # thread cannot settle the job between two of its own statements.
      check threadPoolInstance().inflightJobs() == 1
    await fut

    # `flush` defers cancellation (`noCancel`), so a cancel cannot make it raise.
    let fut2 = f.flush(flushDataOnly)
    fut2.cancelSoon()
    await fut2

    check readFile(path) == "\x01\x02\x03\x04"
    f.close()
    removeFile(path)

  asyncTest "a failed pooled op reports the syscall's errno":
    # The worker stores `errno` and the loop side turns it into the same
    # `AsyncFileError` the sync path raises, so error handling is backend-blind.
    # A read-only handle makes the worker's `pwrite` fail with EBADF.
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    block:
      let w = openAsync(path, fmWrite)
      await w.write(@[byte 1, 2, 3, 4])
      w.close()

    let f = openAsync(path, fmRead)
    expect(AsyncFileError):
      await f.writeAt(0, @[byte 9])
    f.close()
    removeFile(path)

  # `threadPoolInstance`/`closePool` only exist when the backend is compiled in,
  # so unlike the tests above (which merely `skip()` at runtime) this one has to
  # be compiled out entirely on a build without it.
  when threadPoolCompiled:
    asyncTest "closePool fails a queued flush instead of cancelling it":
      # `flush` awaits its pooled fsync under `noCancel`, which `raiseAssert`s (a
      # Defect) if the inner future settles as Cancelled — so `closePool` must
      # *fail* a still-queued fsync job rather than cancel it. Submit twice as
      # many flushes as workers so some are still queued at teardown; each must
      # settle with success or `AsyncFileError` — under the old cancel path this
      # died with a Defect.
      #
      # The file lives on the working directory's filesystem, not `getTempDir()`:
      # on tmpfs fsync is a no-op, so workers drain every job before the sweep
      # and the fail-not-cancel path never runs — the test then skips.
      if not poolWins():
        skip()
        return
      let path = getCurrentDir() / "chronos_file_test_flush_sweep.bin"
      let f = openAsync(path, fmReadWrite)
      await f.write(@[byte 1, 2, 3])

      let p = threadPoolInstance()
      check not p.isNil
      # Twice the live worker count, so half the flushes are still on the
      # submit queue when the pool is torn down at any pinned pool size.
      var flushes: seq[Future[void].Raising([AsyncFileError])]
      for _ in 0 ..< workerCount(p) * 2:
        flushes.add(f.flush())
      closePool(p)

      var failCount = 0
      for fut in flushes:
        try:
          await fut
        except AsyncFileError:
          inc failCount
      f.close()
      removeFile(path)
      if failCount == 0:
        skip() # the queue was drained before the sweep: path not exercised here

    asyncTest "closePool cancels queued read/write jobs, not fails them":
      # The submit-queue sweep in `closePool` has two branches: fsync jobs are
      # *failed* (tested above) because `flush` awaits under `noCancel`, while
      # read/write jobs are settled with `cancelAndSchedule`. This pins the
      # latter.
      #
      # The writes are enqueued behind a wall of flushes saturating every worker,
      # so they are on the submit queue when the sweep runs regardless of host
      # speed. Where fsync is a no-op (tmpfs) the wall holds nobody and the
      # writes drain first; the test then skips.
      if not poolWins():
        skip()
        return
      let path = getCurrentDir() / "chronos_file_test_rw_sweep.bin"
      let f = openAsync(path, fmReadWrite)
      await f.write(@[byte 1, 2, 3])

      let p = threadPoolInstance()
      check not p.isNil
      # Saturate: one flush per worker, sized off the live pool so a pinned
      # `-d:chronosFileThreadPoolSize=N` above the default max still blocks
      # every worker in fsync before the writes are enqueued.
      var flushes: seq[Future[void].Raising([AsyncFileError])]
      for _ in 0 ..< workerCount(p):
        flushes.add(f.flush())
      var writes: seq[Future[void].Raising([AsyncFileError, CancelledError])]
      for i in 0 ..< 64:
        writes.add(f.writeAt(i.int64 * 4, @[byte i.uint8, 0, 0, 0]))
      closePool(p)

      var cancelCount = 0
      var failCount = 0
      for fut in writes:
        try:
          await fut
        except CancelledError:
          inc cancelCount
        except AsyncFileError:
          inc failCount # a swept write is cancelled, never failed
      for fut in flushes:
        try:
          await fut
        except AsyncFileError:
          discard
      f.close()
      removeFile(path)
      if failCount == 0 and cancelCount == 0:
        skip() # the queue was drained before the sweep: path not exercised here
      check failCount == 0

    asyncTest "closePool releases the pool and the next use rebuilds it":
      # Teardown path. It stops and joins every worker, cancels queued jobs,
      # closes the signal and deinits the locks — then clears the thread's cached
      # instance so the *next* op lazily builds a fresh pool. Kept last so the
      # rebuild, not the teardown, is what any later suite inherits.
      if not poolWins():
        skip()
        return
      let p = threadPoolInstance()
      check not p.isNil
      closePool(p)
      # Idempotent, like every other close here. A second call must not re-enter
      # the teardown: it would `acquire` a deinit-ed mutex and `close` an
      # already-freed `ThreadSignalPtr` (a heap UAF that ASan sees).
      closePool(p)

      let p2 = threadPoolInstance()
      check not p2.isNil
      check p2 != p # a genuinely new pool, not the destroyed one

      # And it works: a full round-trip through the rebuilt pool.
      let path = tempPath(".bin")
      let f = openAsync(path, fmReadWrite)
      await f.write(@[byte 5, 6])
      check (await f.readAt(0, 2)) == @[byte 5, 6]
      f.close()
      removeFile(path)
