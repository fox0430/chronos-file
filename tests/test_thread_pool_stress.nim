## Stress / soak test for the thread-pool backend.
##
## Deliberately **not** part of the umbrella runner (`test_chronos_file.nim`):
## it issues tens of thousands of syscalls and its runtime depends on the host,
## so it is a standalone binary run on demand (`nimble testThreadPoolStress`).
##
## It guards the cross-thread machinery — the submit/completion queues, the
## coalesced completion signal, the drain loop and the manual job allocation —
## which is exactly the code that passes a handful of ops and falls over under
## load. A refcount or lifetime mistake shows up here as a crash, a hang or a
## wrong byte.
##
## Timings are printed, never asserted — they are for eyeballing a regression.

import std/[monotimes, times]

import pkg/chronos/unittest2/asynctests

import ../chronos_file
import helpers # `poolWins()`: same gate as `test_thread_pool.nim`

const
  Ops = 10_000
  ChunkSize = 512

proc pattern(i: int): seq[byte] =
  ## Chunk contents keyed by index, so a read-back proves that *this* chunk's
  ## job landed at *this* chunk's offset — a queue mix-up under load would
  ## otherwise read as a successful run.
  result = newSeq[byte](ChunkSize)
  for j in 0 ..< ChunkSize:
    result[j] = byte((i + j) and 0xFF)

suite "chronos_file: thread-pool stress":
  teardown:
    checkLeaks()

  asyncTest "10k concurrent positioned writes then reads round-trip intact":
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)

    # All `Ops` writes are submitted before the first is awaited, so the submit
    # queue is deep and every worker is saturated — the state the coalescing
    # completion signal has to survive.
    let wStart = getMonoTime()
    var writes = newSeq[Future[void]](Ops)
    for i in 0 ..< Ops:
      writes[i] = f.writeAt(int64(i) * ChunkSize, pattern(i))
    await allFutures(writes)
    let wElapsed = getMonoTime() - wStart
    for fut in writes:
      check fut.completed()

    let rStart = getMonoTime()
    var reads = newSeq[Future[seq[byte]]](Ops)
    for i in 0 ..< Ops:
      reads[i] = f.readAt(int64(i) * ChunkSize, ChunkSize)
    await allFutures(reads)
    let rElapsed = getMonoTime() - rStart

    var mismatches = 0
    for i in 0 ..< Ops:
      if reads[i].read() != pattern(i):
        inc mismatches
    check mismatches == 0
    check f.getFileSize() == int64(Ops) * ChunkSize

    echo "  ",
      Ops, " writes in ", wElapsed.inMilliseconds, " ms, ", Ops, " reads in ",
      rElapsed.inMilliseconds, " ms (", ChunkSize, "-byte chunks)"

    f.close()
    removeFile(path)

  asyncTest "cancelling half of a large batch leaves the rest correct":
    # Drain-on-cancel under load: every cancelled op still has to come back
    # through the completion queue (the syscall cannot be aborted), so this
    # interleaves the cancel path with the normal one at scale. A job freed
    # early, or one whose future never settles, hangs or crashes here.
    if not poolWins():
      skip()
      return
    let path = tempPath(".bin")
    let f = openAsync(path, fmReadWrite)

    const Batch = 2_000
    for i in 0 ..< Batch:
      await f.writeAt(int64(i) * ChunkSize, pattern(i))

    var reads = newSeq[Future[seq[byte]]](Batch)
    for i in 0 ..< Batch:
      reads[i] = f.readAt(int64(i) * ChunkSize, ChunkSize)
    # Cancel the odd half while the whole batch is still in flight.
    for i in countup(1, Batch - 1, 2):
      reads[i].cancelSoon()
    await allFutures(reads)

    for i in 0 ..< Batch:
      check reads[i].finished()
      if (i and 1) == 0:
        # The even half was never cancelled and must be intact.
        check reads[i].completed()
        check reads[i].read() == pattern(i)
      else:
        # A cancel that lost the race with its own completion still completes
        # normally — both outcomes are correct, an unsettled future is not.
        check (reads[i].cancelled() or reads[i].completed())

    f.close()
    removeFile(path)
