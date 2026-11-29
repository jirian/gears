package gears.async.io
package uring

import gears.async.Async
import gears.async.AsyncOperations
import gears.async.Future
import gears.async.io.flow.Batch

import java.nio.ByteBuffer
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

class BatchReleaseSuite extends munit.FunSuite {
  override def munitTimeout: Duration = 180.seconds

  private def ops = UringOps

  private def onPool[T](workers: Int)(program: Io[UringOps.type] ?=> Async.Spawn ?=> T): T =
    UringBackend.runOn(workers)(program)

  private def connection()(using io: Io[UringOps.type], spawn: Async.Spawn): (ConnectionHandle, ConnectionHandle) = {
    val listener = Slot[ListenerHandle]()
    io.perform(ops.listen(IpSocketAddress(IpAddress.IPv4Loopback, 0), listener))
    val l = listener.clear()
    val accepted = Slot[ConnectionHandle]()
    val accepting = Future(io.perform(ops.accept(l, accepted)))
    val client = Slot[ConnectionHandle]()
    io.perform(ops.connect(ops.localAddress(l).asInstanceOf[IpSocketAddress], client))
    accepting.await
    io.perform(ops.close(l))
    (client.clear(), accepted.clear())
  }

  private final case class Seen(timedOut: Boolean, letGo: Boolean, stage: Command.Stage) {
    def kernelMayOwn: Boolean = !letGo && (stage == Command.Stage.Submitted || stage == Command.Stage.Prepared)
  }

  private def batchTimesOut(op: Command)(using io: Io[UringOps.type], async: Async): Seen = {
    val batch = Batch(io)
    batch.add(op.asInstanceOf[io.Op], null, 50.millis)
    batch.perform()
    val timedOut = batch.failure(0).isInstanceOf[TimeoutException]
    val seen = Seen(timedOut, op.hasLetGo, op.state)
    batch.close()
    seen
  }

  private def performTimesOut(op: Command)(using io: Io[UringOps.type], async: Async): Seen = {
    val timedOut =
      try { io.perform(op.asInstanceOf[io.Op], 50.millis); false }
      catch case _: TimeoutException => true
    Seen(timedOut, op.hasLetGo, op.state)
  }

  for (name, viaBatch) <- List(("a batch", true), ("perform", false)) do {
    def timesOut(op: Command)(using Io[UringOps.type], Async): Seen =
      if viaBatch then batchTimesOut(op) else performTimesOut(op)

    test(s"$name: a write timed out on a full socket has been let go of when it returns") {
      val seen = onPool(1) {
        val io = summon[Io[UringOps.type]]
        val (client, server) = connection()
        val chunk = ByteBuffer.allocateDirect(1 << 20)
        var seen = Seen(false, false, Command.Stage.Idle)
        var tries = 0
        while !seen.timedOut && tries < 10_000 do {
          chunk.clear()
          seen = timesOut(ops.write(client, chunk).asInstanceOf[Command])
          tries += 1
        }
        io.perform(ops.close(client))
        io.perform(ops.close(server))
        seen
      }
      assert(seen.timedOut, seen)
      assert(!seen.kernelMayOwn, s"the kernel may still own the buffer: $seen")
    }

    test(s"$name: a read timed out on an idle socket has been let go of when it returns") {
      assume(!Receive.enabled, "a multishot receive reads into its own buffers: run with GEARS_IO_URING_MULTISHOT=false")
      val seen = onPool(1) {
        val io = summon[Io[UringOps.type]]
        val (client, server) = connection()
        val op = ops.read(server, ByteBuffer.allocateDirect(64)).asInstanceOf[Command]
        val seen = timesOut(op)
        io.perform(ops.close(client))
        io.perform(ops.close(server))
        seen
      }
      assert(seen.timedOut, seen)
      assert(!seen.kernelMayOwn, s"the kernel may still own the buffer: $seen")
    }
  }

  for workers <- List(1, 4) do
    test(s"a batch closed on $workers workers with a write in flight has been let go of when it returns") {
      val seen = onPool(workers) {
        val io = summon[Io[UringOps.type]]
        val (client, server) = connection()
        ops.setOption(client, SocketOption.SendBuffer, 4096)
        ops.setOption(server, SocketOption.ReceiveBuffer, 4096)
        val chunk = ByteBuffer.allocateDirect(64 << 10)
        var full = false
        while !full do {
          chunk.clear()
          full =
            try { io.perform(ops.write(client, chunk), 50.millis); false }
            catch case _: TimeoutException => true
        }
        val reply = Future {
          AsyncOperations.sleep(20)
          io.perform(ops.write(server, ByteBuffer.wrap(Array[Byte](1))))
        }
        chunk.clear()
        val write = ops.write(client, chunk).asInstanceOf[Command]
        val read = ops.read(client, ByteBuffer.allocateDirect(1)).asInstanceOf[Command]
        val batch = Batch(io)
        batch.add(write.asInstanceOf[io.Op])
        batch.add(read.asInstanceOf[io.Op])
        var readDone = false
        while !readDone do {
          val n = batch.perform()
          var i = 0
          while i < n do { if batch.isOp(i, read.asInstanceOf[io.Op]) then readDone = true; i += 1 }
        }
        val before = Seen(false, write.hasLetGo, write.state)
        batch.close()
        val after = Seen(true, write.hasLetGo, write.state)
        reply.await
        io.perform(ops.close(client))
        io.perform(ops.close(server))
        (before, after)
      }
      assert(seen._1.kernelMayOwn || seen._1.stage == Command.Stage.Parked, s"the write was not in flight: $seen")
      assert(!seen._2.kernelMayOwn, s"the kernel may still own the buffer: $seen")
      println(s"close-probe $workers: $seen")
    }

  test("a batch closed from another worker than its ring's, 4 workers: how often the kernel may own a buffer after") {
    assume(shareable.WorkpoolScheduler.pinned, "a future is moved by placing one on another worker: run with GEARS_POOL_PIN=1")
    val (moved, owned, tries, corrupted) = onPool(4) {
      val io = summon[Io[UringOps.type]]
      var moved = 0
      var owned = 0
      var corrupted = 0
      val tries = 200
      for t <- 1 to tries do {
        val (client, server) = connection()
        ops.setOption(client, SocketOption.SendBuffer, 4096)
        ops.setOption(server, SocketOption.ReceiveBuffer, 4096)
        val chunk = ByteBuffer.allocateDirect(64 << 10)
        var full = false
        while !full do {
          chunk.clear()
          full =
            try { io.perform(ops.write(client, chunk), 5.millis); false }
            catch case _: TimeoutException => true
        }
        chunk.clear()
        while chunk.hasRemaining do chunk.put('A'.toByte)
        chunk.clear()
        val write = ops.write(client, chunk).asInstanceOf[Command]
        val batch = Batch(io)
        val poke = ops.write(server, ByteBuffer.wrap(Array[Byte](1)))
        batch.add(write.asInstanceOf[io.Op])
        batch.add(poke.asInstanceOf[io.Op])
        var poked = false
        while !poked do {
          val n = batch.perform()
          var i = 0
          while i < n do { if batch.isOp(i, poke.asInstanceOf[io.Op]) then poked = true; i += 1 }
        }
        val here = write.owner.nn
        val elsewhere = (0 until 4).find(i => !shareable.WorkpoolScheduler.placeOn(i)(Future(here.isCurrent)).await)
        shareable.WorkpoolScheduler.placeOn(elsewhere.getOrElse(1))(Future(())).await
        val ring = write.owner
        if ring != null && !ring.isCurrent then moved += 1
        batch.close()
        if !write.hasLetGo && (write.state == Command.Stage.Submitted || write.state == Command.Stage.Prepared) then
          owned += 1
        chunk.clear()
        while chunk.hasRemaining do chunk.put('B'.toByte)
        val one = ByteBuffer.allocateDirect(1)
        while one.hasRemaining do io.perform(ops.read(client, one))
        io.perform(ops.close(client))
        val drained = ByteBuffer.allocateDirect(64 << 10)
        var ended = false
        var sawB = false
        while !ended do {
          drained.clear()
          io.perform(ops.read(server, drained))
          if drained.position() == 0 then ended = true
          else {
            var i = 0
            while i < drained.position() do { if drained.get(i) == 'B'.toByte then sawB = true; i += 1 }
          }
        }
        if sawB then corrupted += 1
        io.perform(ops.close(server))
      }
      (moved, owned, tries, corrupted)
    }
    println(s"closed-elsewhere: $moved of $tries closed off the ring's worker, $owned with the kernel still owning, $corrupted sent bytes written after close")
    assert(owned == 0 && corrupted == 0, s"$owned of $tries owned, $corrupted corrupted ($moved closed off the ring's worker)")
  }
}
