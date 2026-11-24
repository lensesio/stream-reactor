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
package io.lenses.streamreactor.connect.gcp.storage

import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import com.google.cloud.storage.Storage.BlobSourceOption
import com.google.cloud.storage.StorageBatch
import com.google.cloud.storage.StorageBatchResult
import com.google.cloud.storage.StorageException
import io.lenses.streamreactor.connect.cloud.common.config.ConnectorTaskId
import io.lenses.streamreactor.connect.cloud.common.storage.ConditionalDelete
import io.lenses.streamreactor.connect.cloud.common.storage.DeleteOutcome
import io.lenses.streamreactor.connect.cloud.common.storage.DeletePreconditionFailedException
import io.lenses.streamreactor.connect.cloud.common.storage.FileDeleteError
import io.lenses.streamreactor.connect.gcp.storage.storage.GCPStorageStorageInterface
import org.mockito.Mockito
import org.mockito.invocation.InvocationOnMock
import org.mockito.stubbing.OngoingStubbing
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable

/**
 * Conditional deletes on GCS.
 *
 * `deleteFilesIfMatch` queues one `StorageBatch.delete(blobId, ifGenerationMatch)` per object, with
 * the token read as the generation, submits the batch once, and maps each object's own result handle
 * to an outcome. `deleteFile` stays one conditional `storage.delete(blobId, ifGenerationMatch)`.
 *
 * The client and the batch are recording stubs: every call lands in one shared log, in call order,
 * as (target.method, arguments with varargs flattened).
 */
class GCPStorageConditionalDeleteTest extends AnyFunSuite with Matchers with EitherValues {

  private val bucket = "bucket"

  private type Handle = StorageBatchResult[java.lang.Boolean]

  /**
   * A `Storage` stub.
   *  - `storage.delete(blobId, option)` answers from `deletes` by object name.
   *  - `storage.batch()` throws `batchFailure` if set, or returns a `StorageBatch` stub.
   *  - `batch.delete(blobId, options*)` answers with the next entry of `handles`; an entry may throw.
   *  - `batch.submit()` throws `submitFailure` if set.
   */
  private final class StubStorage(
    deletes:       Map[String, () => Boolean] = Map.empty,
    handles:       Seq[() => Handle]          = Seq.empty,
    batchFailure:  Option[Throwable]          = None,
    submitFailure: Option[Throwable]          = None,
  ) {
    val calls: mutable.Buffer[(String, Seq[Any])] = mutable.Buffer.empty
    private val pendingHandles = mutable.Queue(handles: _*)

    val batch: StorageBatch = recordingMock(classOf[StorageBatch], "batch") {
      case ("delete", Seq(_: BlobId, _*)) =>
        if (pendingHandles.isEmpty) throw new UnsupportedOperationException("no handle left for batch.delete")
        pendingHandles.dequeue()()
      case ("submit", Seq()) =>
        submitFailure.foreach(ex => throw ex)
        null
    }

    val client: Storage = recordingMock(classOf[Storage], "storage") {
      case ("batch", Seq()) =>
        batchFailure.foreach(ex => throw ex)
        batch
      case ("delete", Seq(id: BlobId, _)) =>
        val answer = deletes.getOrElse(id.getName, throw new UnsupportedOperationException(s"storage.delete $id"))
        Boolean.box(answer())
    }

    private def recordingMock[T](
      cls:    Class[T],
      target: String,
    )(answer: PartialFunction[(String, Seq[Any]), AnyRef],
    ): T =
      Mockito.mock(
        cls,
        (invocation: InvocationOnMock) => {
          val method = invocation.getMethod.getName
          if (method == "toString") s"$target stub"
          else {
            val args = invocation.getArguments.toSeq.flatMap {
              case options: Array[_] => options.toSeq
              case other => Seq(other)
            }
            calls += s"$target.$method" -> args
            answer.applyOrElse(
              method -> args,
              (_: (String, Seq[Any])) => throw new UnsupportedOperationException(invocation.getMethod.toString),
            )
          }
        },
      )
  }

  private def storage(client: Storage) =
    new GCPStorageStorageInterface(ConnectorTaskId("connector", 1, 1), client, Option.empty)

  private def fails(code: Int): () => Boolean = () => throw new StorageException(code, s"status $code")

  private def conditional(pairs: (String, String)*): Seq[ConditionalDelete] =
    pairs.map { case (path, token) => ConditionalDelete(path, token) }

  /** The call log of one batch: open it, queue each conditional delete in order, submit once. */
  private def oneBatch(queued: (String, Long)*): Seq[(String, Seq[Any])] =
    ("storage.batch" -> Seq.empty) +: queuedDeletes(queued: _*) :+ ("batch.submit" -> Seq.empty)

  private def queuedDeletes(queued: (String, Long)*): Seq[(String, Seq[Any])] =
    queued.map {
      case (path, generation) =>
        "batch.delete" -> Seq(BlobId.of(bucket, path), BlobSourceOption.generationMatch(generation))
    }

  /**
   * Result handles, as the SDK leaves them after submit(). Each one is built when the test builds its
   * stub, not while the batch stub is answering. An incomplete handle's get() throws, as the SDK's does.
   */
  private def handle(completed: Boolean)(stubGet: OngoingStubbing[java.lang.Boolean] => Any): () => Handle = {
    val h = Mockito.mock(classOf[StorageBatchResult[java.lang.Boolean]])
    Mockito.when(h.completed()).thenReturn(completed)
    stubGet(Mockito.when(h.get()))
    () => h
  }
  private def deleted: () => Handle = handle(completed = true)(_.thenReturn(java.lang.Boolean.TRUE))
  private def missing: () => Handle = handle(completed = true)(_.thenReturn(java.lang.Boolean.FALSE))
  private def erred(ex:   Throwable): () => Handle = handle(completed = true)(_.thenThrow(ex))
  private def erred(code: Int):       () => Handle = erred(new StorageException(code, s"status $code"))
  private def incomplete: () => Handle =
    handle(completed = false)(_.thenThrow(new IllegalStateException("Batch has not been completed yet")))
  private def queueingThrows(ex: Throwable): () => Handle = () => throw ex

  private def failedWith(ex: Throwable, path: String): DeleteOutcome = DeleteOutcome.Failed(FileDeleteError(ex, path))

  private def notAGeneration(outcome: DeleteOutcome, path: String) =
    outcome match {
      case DeleteOutcome.Failed(error) =>
        error.fileName shouldBe path
        error.exception shouldBe an[IllegalArgumentException]
      case other => fail(s"expected a failure for a malformed token, got $other")
    }

  test("deleteFilesIfMatch sends one batch of conditional deletes and maps each handle in input order") {
    val forbidden = new StorageException(403, "forbidden")
    val stub      = new StubStorage(handles = Seq(deleted, missing, erred(412), erred(404), erred(forbidden)))
    val si        = storage(stub.client)
    si.conditionalDeleteIsBatched shouldBe true

    val outcomes =
      si.deleteFilesIfMatch(bucket, conditional("a" -> "1", "b" -> "2", "c" -> "3", "d" -> "4", "e" -> "5"))

    // One batch, one conditional delete per object under its own generation, one submit; no storage.delete.
    stub.calls.toSeq shouldBe oneBatch("a" -> 1L, "b" -> 2L, "c" -> 3L, "d" -> 4L, "e" -> 5L)
    outcomes shouldBe Seq(
      DeleteOutcome.Deleted,
      DeleteOutcome.NotFound,
      DeleteOutcome.PreconditionFailed,
      DeleteOutcome.NotFound,
      failedWith(forbidden, "e"),
    )
  }

  test("a malformed token fails that object without queueing it, and the other objects are still batched") {
    val stub = new StubStorage(handles = Seq(deleted, missing))
    val outcomes =
      storage(stub.client).deleteFilesIfMatch(bucket, conditional("a" -> "1", "b" -> "\"etag\"", "c" -> "3"))

    stub.calls.toSeq shouldBe oneBatch("a" -> 1L, "c" -> 3L)
    outcomes should have size 3
    outcomes(0) shouldBe DeleteOutcome.Deleted
    notAGeneration(outcomes(1), "b")
    outcomes(2) shouldBe DeleteOutcome.NotFound
  }

  test("when every token is malformed each object fails and no batch is opened") {
    val stub     = new StubStorage()
    val outcomes = storage(stub.client).deleteFilesIfMatch(bucket, conditional("a" -> "\"etag\"", "b" -> "12x"))

    stub.calls shouldBe empty
    outcomes should have size 2
    notAGeneration(outcomes(0), "a")
    notAGeneration(outcomes(1), "b")
  }

  test("empty input gives an empty result and sends nothing") {
    val stub = new StubStorage()
    storage(stub.client).deleteFilesIfMatch(bucket, Seq.empty) shouldBe empty
    stub.calls shouldBe empty
  }

  test("when submit fails partway each completed handle keeps its own outcome and only the incomplete ones fail") {
    val submitFailure = new StorageException(0, "batch response could not be read")
    val forbidden     = new StorageException(403, "forbidden")
    val stub = new StubStorage(
      handles       = Seq(deleted, incomplete, erred(412), incomplete, erred(forbidden), missing),
      submitFailure = Some(submitFailure),
    )

    val outcomes = storage(stub.client).deleteFilesIfMatch(
      bucket,
      conditional("a" -> "1", "b" -> "2", "c" -> "3", "d" -> "4", "e" -> "5", "f" -> "6"),
    )

    stub.calls.toSeq shouldBe oneBatch("a" -> 1L, "b" -> 2L, "c" -> 3L, "d" -> 4L, "e" -> 5L, "f" -> 6L)
    // Exceptions compare by identity, so each Failed below carries that very exception.
    outcomes shouldBe Seq(
      DeleteOutcome.Deleted,
      failedWith(submitFailure, "b"),
      DeleteOutcome.PreconditionFailed,
      failedWith(submitFailure, "d"),
      failedWith(forbidden, "e"),
      DeleteOutcome.NotFound,
    )
  }

  test("a handle left without a result after a clean submit fails that object") {
    val stub     = new StubStorage(handles = Seq(deleted, incomplete))
    val outcomes = storage(stub.client).deleteFilesIfMatch(bucket, conditional("a" -> "1", "b" -> "2"))

    stub.calls.toSeq shouldBe oneBatch("a" -> 1L, "b" -> 2L)
    outcomes should have size 2
    outcomes(0) shouldBe DeleteOutcome.Deleted
    outcomes(1) match {
      case DeleteOutcome.Failed(error) =>
        error.exception shouldBe an[IllegalStateException]
        error.fileName shouldBe "b"
      case other => fail(s"expected a failure for a handle without a result, got $other")
    }
  }

  Seq(412, 404).foreach { code =>
    test(s"a $code thrown by submit itself fails every incomplete handle rather than naming an object outcome") {
      val submitFailure = new StorageException(code, s"batch request status $code")
      val stub = new StubStorage(
        handles       = Seq(incomplete, incomplete, incomplete),
        submitFailure = Some(submitFailure),
      )

      val outcomes = storage(stub.client).deleteFilesIfMatch(bucket, conditional("a" -> "1", "b" -> "2", "c" -> "3"))

      stub.calls.toSeq shouldBe oneBatch("a" -> 1L, "b" -> 2L, "c" -> 3L)
      outcomes shouldBe Seq("a", "b", "c").map(failedWith(submitFailure, _))
    }
  }

  test(
    "when the batch cannot be opened every valid object fails, malformed ones keep their own error, and nothing throws",
  ) {
    val batchFailure = new UnsupportedOperationException("batch is not supported")
    val stub         = new StubStorage(batchFailure = Some(batchFailure))

    val outcomes = storage(stub.client).deleteFilesIfMatch(bucket, conditional("a" -> "1", "b" -> "oops", "c" -> "3"))

    stub.calls.toSeq shouldBe Seq("storage.batch" -> Seq.empty)
    outcomes should have size 3
    outcomes(0) shouldBe failedWith(batchFailure, "a")
    notAGeneration(outcomes(1), "b")
    outcomes(2) shouldBe failedWith(batchFailure, "c")
  }

  test("when queueing a delete throws the batch is not submitted and every valid object fails") {
    val queueFailure = new IllegalStateException("cannot queue")
    val stub         = new StubStorage(handles = Seq(deleted, queueingThrows(queueFailure), deleted))

    val outcomes = storage(stub.client).deleteFilesIfMatch(
      bucket,
      conditional("a" -> "1", "b" -> "oops", "c" -> "2", "d" -> "3"),
    )

    // The batch is opened and queueing reaches the throwing call; whether it goes on queueing is not pinned.
    stub.calls.take(3).toSeq shouldBe ("storage.batch" -> Seq.empty) +: queuedDeletes("a" -> 1L, "c" -> 2L)
    stub.calls.map(_._1) should not contain "batch.submit"
    stub.calls.map(_._1) should not contain "storage.delete"
    outcomes should have size 4
    outcomes(0) shouldBe failedWith(queueFailure, "a")
    notAGeneration(outcomes(1), "b")
    outcomes(2) shouldBe failedWith(queueFailure, "c")
    outcomes(3) shouldBe failedWith(queueFailure, "d")
  }

  test("the same path under two generations queues two conditional deletes with positional outcomes") {
    val stub     = new StubStorage(handles = Seq(erred(412), deleted))
    val outcomes = storage(stub.client).deleteFilesIfMatch(bucket, conditional("a" -> "1", "a" -> "2"))

    stub.calls.toSeq shouldBe oneBatch("a" -> 1L, "a" -> 2L)
    outcomes shouldBe Seq(DeleteOutcome.PreconditionFailed, DeleteOutcome.Deleted)
  }

  test("deleteFile is conditional: success on a match or a missing blob, a precondition failure otherwise") {
    val stub = new StubStorage(deletes = Map("a" -> (() => true), "b" -> (() => false), "c" -> fails(412)))
    val si   = storage(stub.client)

    si.deleteFile(bucket, "a", "1") shouldBe Right(())
    si.deleteFile(bucket, "b", "2") shouldBe Right(())
    si.deleteFile(bucket, "c", "3").left.value.exception shouldBe a[DeletePreconditionFailedException]
    stub.calls.map(_._2.last) shouldBe Seq(1L, 2L, 3L).map(BlobSourceOption.generationMatch)
  }
}
