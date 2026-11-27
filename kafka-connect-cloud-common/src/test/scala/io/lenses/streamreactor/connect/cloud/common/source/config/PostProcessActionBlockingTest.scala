/*
 * Copyright 2017-2026 Lenses.io Ltd
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.lenses.streamreactor.connect.cloud.common.source.config

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.implicits.catsSyntaxEitherId
import io.lenses.streamreactor.connect.cloud.common.model.location.CloudLocation
import io.lenses.streamreactor.connect.cloud.common.model.location.CloudLocationValidator
import io.lenses.streamreactor.connect.cloud.common.storage.FileCreateError
import io.lenses.streamreactor.connect.cloud.common.storage.FileDeleteError
import io.lenses.streamreactor.connect.cloud.common.storage.FileMetadata
import io.lenses.streamreactor.connect.cloud.common.storage.FileMoveError
import io.lenses.streamreactor.connect.cloud.common.storage.StorageInterface
import io.lenses.streamreactor.connect.cloud.common.utils.SampleData
import org.mockito.MockitoSugar
import org.mockito.invocation.InvocationOnMock
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration

/**
 * Post-process storage calls can take seconds to minutes (a GCS MOVE waits for a multi-call
 * rewrite). They must run on the blocking pool, so they never hold one of the few compute threads
 * that every task in the plugin shares. Each test runs the action on a runtime with a single
 * compute thread, blocks the storage call, and checks that other work still runs on that runtime.
 */
class PostProcessActionBlockingTest extends AnyFlatSpec with Matchers with MockitoSugar {

  private implicit val cloudLocationValidator: CloudLocationValidator = SampleData.cloudLocationValidator

  private val Wait:      FiniteDuration = 5.seconds
  private val HoldLimit: FiniteDuration = 60.seconds
  private val bucket   = "bucket"
  private val path     = "dir/file"
  private val location = CloudLocation(bucket, path = Some(path))

  "MovePostProcessAction" should "leave the compute pool free while the move runs" in {
    val storage = mock[StorageInterface[FileMetadata]]
    val gate    = new Gate
    when(storage.mvFile(bucket, path, "archive", path, None)).thenAnswer { (_: InvocationOnMock) =>
      gate.block()
      ().asRight[FileMoveError]
    }

    withSingleComputeThread { rt =>
      runWhileBlocked(rt, gate)(moveAction.run(storage, new DirectoryCache(storage), location))
    }
  }

  it should "fail with the storage exception when the move fails" in {
    val storage = mock[StorageInterface[FileMetadata]]
    val boom    = new RuntimeException("move failed")
    when(storage.mvFile(bucket, path, "archive", path, None)).thenReturn(FileMoveError(boom, path, path).asLeft)

    withSingleComputeThread { rt =>
      val result = moveAction.run(storage, new DirectoryCache(storage), location).attempt.unsafeToFuture()(rt)
      Await.result(result, Wait).left.toOption.get should be theSameInstanceAs boom
    }
  }

  "DeletePostProcessAction" should "leave the compute pool free while the delete runs" in {
    val storage = mock[StorageInterface[FileMetadata]]
    val gate    = new Gate
    when(storage.deleteFiles(bucket, Seq(path))).thenAnswer { (_: InvocationOnMock) =>
      gate.block()
      ().asRight[FileDeleteError]
    }

    withSingleComputeThread { rt =>
      runWhileBlocked(rt, gate)(new DeletePostProcessAction(false).run(storage, new DirectoryCache(storage), location))
    }
  }

  it should "leave the compute pool free while it creates the retained directory" in {
    val storage = mock[StorageInterface[FileMetadata]]
    val gate    = new Gate
    when(storage.createDirectoryIfNotExists(bucket, "dir")).thenAnswer { (_: InvocationOnMock) =>
      gate.block()
      ().asRight[FileCreateError]
    }
    when(storage.deleteFiles(bucket, Seq(path))).thenReturn(().asRight)

    withSingleComputeThread { rt =>
      runWhileBlocked(rt, gate)(new DeletePostProcessAction(true).run(storage, new DirectoryCache(storage), location))
    }
  }

  it should "fail with the storage exception when the delete fails" in {
    val storage = mock[StorageInterface[FileMetadata]]
    val boom    = new RuntimeException("delete failed")
    when(storage.deleteFiles(bucket, Seq(path))).thenReturn(FileDeleteError(boom, path).asLeft)

    withSingleComputeThread { rt =>
      val result =
        new DeletePostProcessAction(false).run(storage, new DirectoryCache(storage), location).attempt.unsafeToFuture()(
          rt,
        )
      Await.result(result, Wait).left.toOption.get should be theSameInstanceAs boom
    }
  }

  private def moveAction: MovePostProcessAction =
    MovePostProcessAction(retainDirs         = false,
                          originalPrefix     = None,
                          newBucket          = "archive",
                          newPrefix          = "archived",
                          processLateArrival = false,
    )

  /** Lets a test hold a storage call until it has checked the runtime. */
  private final class Gate {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)

    def block(): Unit = {
      entered.countDown()
      // Hold well past `Wait`, so the check times out rather than racing this call's own timeout.
      // The test always releases the gate first; the bound only stops a broken test from hanging.
      val _ = release.await(HoldLimit.toMillis, TimeUnit.MILLISECONDS)
    }
  }

  /**
   * Starts `action`, waits until its storage call is blocked, then requires an unrelated effect on
   * the same runtime to complete. Without the blocking pool the single compute thread is stuck in
   * the storage call and the unrelated effect times out.
   */
  private def runWhileBlocked(rt: IORuntime, gate: Gate)(action: IO[Unit]): Unit = {
    val running = action.unsafeToFuture()(rt)
    try {
      gate.entered.await(Wait.toMillis, TimeUnit.MILLISECONDS) shouldBe true
      noException should be thrownBy Await.result(IO.unit.unsafeToFuture()(rt), Wait)
    } finally gate.release.countDown()
    Await.result(running, Wait)
  }

  private def withSingleComputeThread[A](test: IORuntime => A): A = {
    val compute  = Executors.newSingleThreadExecutor(daemonThreads("post-process-test-compute"))
    val blocking = Executors.newCachedThreadPool(daemonThreads("post-process-test-blocking"))
    val runtime = IORuntime
      .builder()
      .setCompute(ExecutionContext.fromExecutor(compute), () => shutdown(compute))
      .setBlocking(ExecutionContext.fromExecutor(blocking), () => shutdown(blocking))
      .build()
    try test(runtime)
    finally runtime.shutdown()
  }

  private def shutdown(pool: ExecutorService): Unit = {
    val _ = pool.shutdownNow()
  }

  private def daemonThreads(name: String): ThreadFactory = (r: Runnable) => {
    val thread = new Thread(r, name)
    thread.setDaemon(true)
    thread
  }
}
