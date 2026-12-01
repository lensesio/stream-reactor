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
package io.lenses.streamreactor.connect.gcp.storage.storage

import ch.qos.logback.classic.{ Level => LogbackLevel }
import ch.qos.logback.classic.{ Logger => LogbackLogger }
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import cats.data.NonEmptyList
import com.google.cloud.storage.Storage
import com.google.cloud.storage.Storage.BlobListOption
import com.typesafe.scalalogging.LazyLogging
import io.lenses.streamreactor.connect.cloud.common.config.ConnectorTaskId
import io.lenses.streamreactor.connect.cloud.common.model.Offset
import io.lenses.streamreactor.connect.cloud.common.model.Topic
import io.lenses.streamreactor.connect.cloud.common.model.TopicPartition
import io.lenses.streamreactor.connect.cloud.common.model.UploadableFile
import io.lenses.streamreactor.connect.cloud.common.model.UploadableString
import io.lenses.streamreactor.connect.cloud.common.sink.FatalCloudSinkError
import io.lenses.streamreactor.connect.cloud.common.sink.SinkError
import io.lenses.streamreactor.connect.cloud.common.sink.seek.CopyOperation
import io.lenses.streamreactor.connect.cloud.common.sink.seek.DeleteOperation
import io.lenses.streamreactor.connect.cloud.common.sink.seek.FileOperation
import io.lenses.streamreactor.connect.cloud.common.sink.seek.IndexFile
import io.lenses.streamreactor.connect.cloud.common.sink.seek.NoOverwriteExistingObject
import io.lenses.streamreactor.connect.cloud.common.sink.seek.ObjectWithETag
import io.lenses.streamreactor.connect.cloud.common.sink.seek.PendingOperationsProcessors
import io.lenses.streamreactor.connect.cloud.common.sink.seek.PendingState
import io.lenses.streamreactor.connect.cloud.common.sink.seek.UploadOperation
import io.lenses.streamreactor.connect.cloud.common.storage.ConditionalDelete
import io.lenses.streamreactor.connect.cloud.common.storage.DeleteOutcome
import io.lenses.streamreactor.connect.cloud.common.storage.DeletePreconditionFailedException
import io.lenses.streamreactor.connect.cloud.common.storage.UploadError
import io.lenses.streamreactor.connect.gcp.common.auth.GCPConnectionConfig
import io.lenses.streamreactor.connect.gcp.common.auth.mode.AuthMode
import io.lenses.streamreactor.connect.gcp.common.auth.mode.CredentialsAuthMode
import io.lenses.streamreactor.connect.gcp.common.auth.mode.DefaultAuthMode
import io.lenses.streamreactor.connect.gcp.common.auth.mode.FileAuthMode
import io.lenses.streamreactor.connect.gcp.storage.auth.GCPStorageClientCreator
import org.apache.kafka.common.config.types.Password
import org.scalatest.Args
import org.scalatest.BeforeAndAfterAll
import org.scalatest.ConfigMap
import org.scalatest.EitherValues
import org.scalatest.Status
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import java.nio.file.Files
import java.nio.file.Paths
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.util.Try

/**
 * Conditional deletes through the real `GCPStorageStorageInterface` against real Google Cloud
 * Storage. The target comes from ScalaTest config-map arguments, passed after `--` on the sbt
 * command line (`-Dgcs.bucket=my-test-bucket`); each one falls back to an env var. See
 * [[ConditionalDeleteRealCloudIT.Usage]]. Without a bucket every test is canceled and no client is
 * built.
 *
 * A granular commit's chain (upload to a temp path, copy to the final path; the move removes the
 * temp, and a legacy chain's Delete is checked separately) also runs through
 * `PendingOperationsProcessors`, carrying the upload's generation into the copy as `Writer.commit`
 * does. A batch moved by two owners checks the take-over: the new owner replays the recorded batch
 * and the old owner's lock write is refused.
 *
 * `mvFile` is checked against real preconditions, which the GCS emulator ignores: a normal move, a
 * replay onto an existing destination, a stale source generation (refused fast copy, WARN, the
 * current source moved) and both objects missing.
 *
 * The client is built by `GCPStorageClientCreator` with the connector's own auth modes:
 *  - `gcs.credentials.file`: `FileAuthMode`, a service-account key file;
 *  - `gcs.credentials.json`: `CredentialsAuthMode`, the key file's JSON inline;
 *  - neither: `DefaultAuthMode`, Application Default Credentials.
 * The project is `gcs.project.id`, else the key file's `project_id` or the ADC project.
 *
 * Every object lives under a per-run `conditional-delete-it/<uuid>/` prefix, and `afterAll`
 * removes what is left there on a best-effort basis. The bucket is never created or deleted.
 */
class ConditionalDeleteRealCloudIT
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with BeforeAndAfterAll
    with LazyLogging {

  import ConditionalDeleteRealCloudIT._

  private val runPrefix = s"conditional-delete-it/${UUID.randomUUID()}"

  private var configMap:        ConfigMap      = ConfigMap.empty
  private var configuredBucket: Option[String] = None
  private var storage:          Storage        = _

  // The config map is only known here; beforeAll runs inside super.run.
  override def run(testName: Option[String], args: Args): Status = {
    configMap = args.configMap
    super.run(testName, args)
  }

  override def beforeAll(): Unit =
    resolveTarget(configMap) match {
      case Left(error) => throw new IllegalArgumentException(error)
      case Right(None) => ()
      case Right(Some(target)) =>
        logger.info(
          s"Conditional delete IT on GCS: bucket ${target.bucket}, project ${target.projectId.getOrElse("<from credentials>")}, " +
            s"auth ${target.authDescription}, prefix $runPrefix",
        )
        val config = GCPConnectionConfig.builder()
          .projectId(target.projectId.orNull)
          .host(target.host.orNull)
          .authMode(target.authMode)
          .build()
        storage = buildClient(target.authDescription, showMessages = target.authMode.isInstanceOf[DefaultAuthMode])(
          GCPStorageClientCreator.make(config),
        )
        configuredBucket = Some(target.bucket)
    }

  override def afterAll(): Unit =
    Option(storage).foreach { s =>
      try configuredBucket.foreach { b =>
        Try {
          val blobs = s.list(b, BlobListOption.prefix(s"$runPrefix/")).iterateAll().asScala.map(_.getBlobId).toSeq
          if (blobs.nonEmpty) { val _ = s.delete(blobs.asJava) }
        }.failed.foreach(ex => logger.warn(s"Conditional delete IT: cleanup of $b/$runPrefix/ failed", ex))
      } finally { val _ = Try(s.close()) }
    }

  /** The bucket under test; cancels the test when none is configured. */
  private def bucket: String = {
    assume(configuredBucket.isDefined, Usage)
    configuredBucket.get
  }

  private def si = new GCPStorageStorageInterface(ConnectorTaskId("conditional-delete-it", 1, 0), storage, None)

  private def key(relative: String): String = s"$runPrefix/$relative"

  /** Writes `key` and returns the generation the store reports for it. */
  private def put(b: String, key: String, content: String): String = {
    si.writeStringToFile(b, key, UploadableString(content)).value
    si.getBlobAsStringAndEtag(b, key).value._2
  }

  /** Writes `key` at v1, takes its generation, then rewrites it at v2: the generation returned is stale. */
  private def staleToken(b: String, key: String): String = {
    val stale = put(b, key, "v1")
    val _     = put(b, key, "v2")
    stale
  }

  private def exists(b: String, key: String): Boolean = si.pathExists(b, key).value

  test("GCS: the generation writeBlobToFile returns is the one the delete accepts") {
    val b       = bucket
    val k       = key("written")
    val written = si.writeBlobToFile(b, k, NoOverwriteExistingObject("v1")).value.eTag
    si.getBlobAsStringAndEtag(b, k).value._2 shouldBe written
    si.deleteFilesIfMatch(b, Seq(ConditionalDelete(k, written))) shouldBe Seq(DeleteOutcome.Deleted)
    exists(b, k) shouldBe false
  }

  test(
    "GCS: several objects in one call get one outcome each, in order, and deleteFile at the current generation deletes",
  ) {
    val b       = bucket
    val prefix  = key("several")
    val matched = put(b, s"$prefix/matched", "v1")
    val stale   = staleToken(b, s"$prefix/changed")

    val outcomes = si.deleteFilesIfMatch(
      b,
      Seq(
        ConditionalDelete(s"$prefix/matched", matched),
        ConditionalDelete(s"$prefix/changed", stale),
        ConditionalDelete(s"$prefix/missing", matched),
      ),
    )
    info(s"GCS outcomes (match, stale, missing): $outcomes")

    outcomes shouldBe Seq(DeleteOutcome.Deleted, DeleteOutcome.PreconditionFailed, DeleteOutcome.NotFound)
    exists(b, s"$prefix/matched") shouldBe false
    si.getBlobAsString(b, s"$prefix/changed").value shouldBe "v2"

    val single  = key("delete-file/current")
    val current = put(b, single, "v1")
    si.deleteFile(b, single, current) shouldBe Right(())
    exists(b, single) shouldBe false
  }

  test(
    "GCS: a call larger than one batch request reports stale and missing objects in input order and deletes only the matching ones",
  ) {
    val b       = bucket
    val prefix  = key("large-batch")
    val present = 150
    // Two of each below and two above the 100-delete request boundary of the SDK.
    val staleIndices    = Set(20, 70, 110, 140)
    val missingPosition = Set(10, 60, 105, 150)

    val oldGenerations = (0 until present).map { i =>
      val path = s"$prefix/o$i"
      val gen  = put(b, path, "v1")
      if (staleIndices(i)) { val _ = put(b, path, "v2") }
      gen
    }

    val remaining = (0 until present).iterator
    val entries = (0 until present + missingPosition.size).map { position =>
      if (missingPosition(position)) (ConditionalDelete(s"$prefix/missing-$position", "1"), DeleteOutcome.NotFound)
      else {
        val i        = remaining.next()
        val expected = if (staleIndices(i)) DeleteOutcome.PreconditionFailed else DeleteOutcome.Deleted
        (ConditionalDelete(s"$prefix/o$i", oldGenerations(i)), expected)
      }
    }

    val outcomes = si.deleteFilesIfMatch(b, entries.map(_._1))
    info(
      s"GCS outcomes over ${entries.size} entries: ${outcomes.count(_ == DeleteOutcome.Deleted)} deleted, " +
        s"${outcomes.count(_ == DeleteOutcome.PreconditionFailed)} precondition failed, " +
        s"${outcomes.count(_ == DeleteOutcome.NotFound)} not found",
    )

    outcomes shouldBe entries.map(_._2)
    (0 until present).foreach { i =>
      val path = s"$prefix/o$i"
      if (staleIndices(i)) si.getBlobAsString(b, path).value shouldBe "v2"
      else exists(b, path) shouldBe false
    }

    // A write conditioned on a deleted object's old generation is refused.
    val deletedPath = s"$prefix/o0"
    si.writeBlobToFile(b, deletedPath, ObjectWithETag("again", oldGenerations(0))).isLeft shouldBe true
    exists(b, deletedPath) shouldBe false
  }

  test("GCS: deleteFile at a stale generation fails with DeletePreconditionFailedException") {
    val b     = bucket
    val k     = key("delete-file/stale")
    val stale = staleToken(b, k)
    val error = si.deleteFile(b, k, stale).left.value
    error.exception shouldBe a[DeletePreconditionFailedException]
    si.getBlobAsString(b, k).value shouldBe "v2"
  }

  test("GCS: the commit chain uploads to a temp path and copies it to the final path; the move removes the temp") {
    val b         = bucket
    val prefix    = key("commit-chain")
    val temp      = s"$prefix/.temp-upload/${UUID.randomUUID()}"
    val finalPath = s"$prefix/final/records.json"
    val content   = s"commit chain ${UUID.randomUUID()}"
    val local     = Files.createTempFile("commit-chain-it", ".json")
    var uploaded  = Option.empty[String]
    implicit val taskId: ConnectorTaskId = ConnectorTaskId("conditional-delete-it", 1, 0)
    // The real interface; only records the token its upload returns.
    val si = new GCPStorageStorageInterface(taskId, storage, None) {
      override def uploadFile(source: UploadableFile, b: String, path: String): Either[UploadError, String] = {
        val result = super.uploadFile(source, b, path)
        uploaded = result.toOption
        result
      }
    }
    val tp              = Topic("conditional-delete-it").withPartition(0)
    val committed       = Offset(41)
    val pending         = Offset(42)
    val updates         = ListBuffer.empty[(Option[Offset], Option[PendingState])]
    var tempAfterUpload = Option.empty[Boolean]
    val fnIndexUpdate: (TopicPartition, Option[Offset], Option[PendingState]) => Either[SinkError, Option[Offset]] =
      (_, offset, state) => {
        if (updates.isEmpty) tempAfterUpload = Some(exists(b, temp))
        updates += offset -> state
        Right(offset)
      }
    try {
      Files.write(local, content.getBytes(StandardCharsets.UTF_8))
      val ops = NonEmptyList.of[FileOperation](
        UploadOperation(b, local.toFile, temp),
        CopyOperation(b, temp, finalPath, "placeholder"),
      )

      val result = new PendingOperationsProcessors(si).processPendingOperations(
        tp,
        Some(committed),
        PendingState(pending, ops),
        fnIndexUpdate,
        escalateOnCancel = true,
        stagingFile      = Some(local.toFile),
      )

      val token = uploaded.getOrElse(fail("the upload returned no token"))
      info(s"GCS upload generation carried into the copy: $token")
      result shouldBe Right(Some(pending))
      tempAfterUpload shouldBe Some(true)
      si.getBlobAsString(b, finalPath).value shouldBe content
      exists(b, temp) shouldBe false
      updates.toList shouldBe List(
        Some(committed) -> Some(PendingState(pending,
                                             NonEmptyList.of[FileOperation](CopyOperation(b, temp, finalPath, token)),
        )),
        Some(pending) -> None,
      )
    } finally { val _ = Try(Files.deleteIfExists(local)) }
  }

  test("GCS: a legacy [Upload, Copy, Delete] chain still resolves") {
    val b         = bucket
    val prefix    = key("legacy-commit-chain")
    val temp      = s"$prefix/.temp-upload/${UUID.randomUUID()}"
    val finalPath = s"$prefix/final/records.json"
    val content   = s"commit chain ${UUID.randomUUID()}"
    val local     = Files.createTempFile("commit-chain-it", ".json")
    var uploaded  = Option.empty[String]
    implicit val taskId: ConnectorTaskId = ConnectorTaskId("conditional-delete-it", 1, 0)
    // The real interface; only records the token its upload returns.
    val si = new GCPStorageStorageInterface(taskId, storage, None) {
      override def uploadFile(source: UploadableFile, b: String, path: String): Either[UploadError, String] = {
        val result = super.uploadFile(source, b, path)
        uploaded = result.toOption
        result
      }
    }
    val tp              = Topic("conditional-delete-it").withPartition(0)
    val committed       = Offset(41)
    val pending         = Offset(42)
    val updates         = ListBuffer.empty[(Option[Offset], Option[PendingState])]
    var tempAfterUpload = Option.empty[Boolean]
    val fnIndexUpdate: (TopicPartition, Option[Offset], Option[PendingState]) => Either[SinkError, Option[Offset]] =
      (_, offset, state) => {
        if (updates.isEmpty) tempAfterUpload = Some(exists(b, temp))
        updates += offset -> state
        Right(offset)
      }
    try {
      Files.write(local, content.getBytes(StandardCharsets.UTF_8))
      val ops = NonEmptyList.of[FileOperation](
        UploadOperation(b, local.toFile, temp),
        CopyOperation(b, temp, finalPath, "placeholder"),
        DeleteOperation(b, temp, "placeholder"),
      )

      val result = new PendingOperationsProcessors(si).processPendingOperations(
        tp,
        Some(committed),
        PendingState(pending, ops),
        fnIndexUpdate,
        escalateOnCancel = true,
        stagingFile      = Some(local.toFile),
      )

      val token = uploaded.getOrElse(fail("the upload returned no token"))
      info(s"GCS upload generation carried into the copy and the delete: $token")
      result shouldBe Right(Some(pending))
      tempAfterUpload shouldBe Some(true)
      si.getBlobAsString(b, finalPath).value shouldBe content
      exists(b, temp) shouldBe false
      updates.toList shouldBe List(
        Some(committed) -> Some(
          PendingState(pending,
                       NonEmptyList.of[FileOperation](CopyOperation(b, temp, finalPath, token),
                                                      DeleteOperation(b, temp, token),
                       ),
          ),
        ),
        Some(committed) -> Some(PendingState(pending, NonEmptyList.of[FileOperation](DeleteOperation(b, temp, token)))),
        Some(pending)   -> None,
      )
    } finally { val _ = Try(Files.deleteIfExists(local)) }
  }
  test("GCS: a takeover mid-batch replays through the move and fences the old task") {
    val b         = bucket
    val prefix    = key("takeover")
    val temp1     = s"$prefix/.temp-upload/${UUID.randomUUID()}/1.json"
    val temp2     = s"$prefix/.temp-upload/${UUID.randomUUID()}/2.json"
    val final1    = s"$prefix/final/1.json"
    val final2    = s"$prefix/final/2.json"
    val lockPath  = s"$prefix/.locks/0.lock"
    val content1  = s"batch file 1 ${UUID.randomUUID()}"
    val content2  = s"batch file 2 ${UUID.randomUUID()}"
    val tp        = Topic("conditional-delete-it").withPartition(0)
    val committed = Offset(9)
    val pending   = Offset(20)
    val local1    = Files.createTempFile("takeover-it", ".json")
    val local2    = Files.createTempFile("takeover-it", ".json")
    implicit val taskId: ConnectorTaskId = ConnectorTaskId("conditional-delete-it", 1, 0)

    /**
     * Writes the lock the way a commit chain does: conditional on the token this owner last saw,
     * stamped with its owner and epoch. A refused write is kept in `refused` and fails the chain.
     */
    final class Owner(name: String, epoch: Long, var token: String) {
      var refused: Option[UploadError] = None
      val fnIndexUpdate: (TopicPartition, Option[Offset], Option[PendingState]) => Either[SinkError, Option[Offset]] =
        (topicPartition, offset, state) =>
          si.writeBlobToFile(b, lockPath, ObjectWithETag(IndexFile(name, offset, state, Some(epoch)), token)) match {
            case Right(written) =>
              token = written.eTag
              Right(offset)
            case Left(error) =>
              refused = Some(error)
              Left(FatalCloudSinkError(error.message(), error.toExceptionOption, topicPartition))
          }
    }

    def lock: (IndexFile, String) = {
      val (json, generation) = si.getBlobAsStringAndEtag(b, lockPath).value
      io.circe.parser.decode[IndexFile](json).value -> generation
    }

    try {
      Files.write(local1, content1.getBytes(StandardCharsets.UTF_8))
      Files.write(local2, content2.getBytes(StandardCharsets.UTF_8))
      val generation1 = si.uploadFile(UploadableFile(local1.toFile), b, temp1).value
      val generation2 = si.uploadFile(UploadableFile(local2.toFile), b, temp2).value
      val copy1       = CopyOperation(b, temp1, final1, generation1)
      val copy2       = CopyOperation(b, temp2, final2, generation2)
      val batch       = PendingState(pending, NonEmptyList.of[FileOperation](copy1, copy2))

      // 1. Owner A records the batch, as the batch commit's CAS does before any copy runs.
      val ownerA =
        new Owner("A",
                  1L,
                  si.writeBlobToFile(b,
                                     lockPath,
                                     NoOverwriteExistingObject(IndexFile("A", Some(committed), Some(batch), Some(1L))),
                  ).value.eTag,
        )

      // 2. A moves the first file, then stops before its next lock write.
      si.mvFile(b, temp1, b, final1, Some(generation1)).value shouldBe (())

      // 3. Owner B takes the partition over: the ownership bump is conditional on the version it
      //    read, then B replays the recorded batch under its own token.
      val (seen, seenGeneration) = lock
      val ownerB = new Owner(
        "B",
        2L,
        si.writeBlobToFile(b,
                           lockPath,
                           ObjectWithETag(seen.copy(owner = "B", epoch = Some(2L)), seenGeneration),
        ).value.eTag,
      )
      val replay = new PendingOperationsProcessors(si).processPendingOperations(
        tp,
        seen.committedOffset,
        seen.pendingState.getOrElse(fail("the batch was not recorded")),
        ownerB.fnIndexUpdate,
      )
      replay shouldBe Right(Some(pending))
      val (afterB, generationAfterB) = lock

      // 4. A resumes the rest of its in-memory chain with its old token.
      val resumed = new PendingOperationsProcessors(si).processPendingOperations(
        tp,
        Some(committed),
        PendingState(pending, NonEmptyList.of[FileOperation](copy2)),
        ownerA.fnIndexUpdate,
      )

      // A is fenced at its lock write and changes nothing.
      resumed.isLeft shouldBe true
      ownerA.refused.flatMap(_.toExceptionOption) match {
        case Some(se: com.google.cloud.storage.StorageException) => se.getCode shouldBe 412
        case other => fail(s"A's lock write was not refused on its precondition: $other")
      }
      lock shouldBe (afterB -> generationAfterB)
      afterB shouldBe IndexFile("B", Some(pending), None, Some(2L))
      ownerB.refused shouldBe None

      // Every record is written once: one object per file, with the bytes that were uploaded.
      si.getBlobAsString(b, final1).value shouldBe content1
      si.getBlobAsString(b, final2).value shouldBe content2
      storage.list(b, BlobListOption.prefix(s"$prefix/final/")).iterateAll().asScala.map(_.getName).toSet shouldBe
        Set(final1, final2)
      exists(b, temp1) shouldBe false
      exists(b, temp2) shouldBe false
    } finally {
      val _ = Try(Files.deleteIfExists(local1))
      val _ = Try(Files.deleteIfExists(local2))
    }
  }

  private val GenerationWarning = "mvFile: source generation differs from the recorded one"

  /** Runs `f` and returns the WARN messages the GCS storage interface logged meanwhile. */
  private def warningsDuring(f: => Any): Seq[String] = {
    val gcsLogger = LoggerFactory.getLogger(classOf[GCPStorageStorageInterface]).asInstanceOf[LogbackLogger]
    val appender  = new ListAppender[ILoggingEvent]()
    appender.start()
    gcsLogger.addAppender(appender)
    try { val _ = f }
    finally { val _ = gcsLogger.detachAppender(appender) }
    appender.list.asScala.toSeq.filter(_.getLevel == LogbackLevel.WARN).map(_.getFormattedMessage)
  }

  test("GCS: mvFile with the upload's generation moves the object") {
    val b           = bucket
    val source      = key("move/normal/.temp-upload/source.json")
    val destination = key("move/normal/final/destination.json")
    val generation  = put(b, source, "normal move")

    val warnings = warningsDuring(si.mvFile(b, source, b, destination, Some(generation)).value shouldBe (()))

    si.getBlobAsString(b, destination).value shouldBe "normal move"
    exists(b, source) shouldBe false
    warnings.filter(_.startsWith(GenerationWarning)) shouldBe empty
  }

  test("GCS: mvFile settles a replay where the destination already exists") {
    val b           = bucket
    val source      = key("move/replay/.temp-upload/source.json")
    val destination = key("move/replay/final/destination.json")
    val generation  = put(b, source, "replayed move")
    // An earlier attempt's copy landed, but its delete did not run.
    val _ = put(b, destination, "replayed move")

    si.mvFile(b, source, b, destination, Some(generation)).value shouldBe (())

    si.getBlobAsString(b, destination).value shouldBe "replayed move"
    exists(b, source) shouldBe false
  }

  test("GCS: mvFile with a stale source generation copies the current source and returns Right") {
    val b           = bucket
    val source      = key("move/stale/.temp-upload/source.json")
    val destination = key("move/stale/final/destination.json")
    val stale       = staleToken(b, source)

    // GCS refuses the fast copy on the source generation; only the lookups log this WARN, so the
    // test fails if the source precondition is ever dropped from the fast copy.
    val warnings = warningsDuring(si.mvFile(b, source, b, destination, Some(stale)).value shouldBe (()))

    si.getBlobAsString(b, destination).value shouldBe "v2"
    exists(b, source) shouldBe false
    val mismatch = warnings.filter(_.startsWith(GenerationWarning))
    mismatch should have size 1
    mismatch.head should include(s"recorded=$stale")
  }

  test("GCS: mvFile returns FileMoveError when source and destination are both missing") {
    val b           = bucket
    val source      = key("move/missing/.temp-upload/source.json")
    val destination = key("move/missing/final/destination.json")

    val error = si.mvFile(b, source, b, destination, Some("1")).left.value

    error.message() should include("both missing")
    exists(b, destination) shouldBe false
  }

}

object ConditionalDeleteRealCloudIT {

  val Usage: String =
    "pass -Dgcs.bucket=<bucket> after `--` (or set CONDITIONAL_DELETE_IT_GCS_BUCKET) to run against GCS; " +
      "optional: -Dgcs.credentials.file=<service-account key file> or -Dgcs.credentials.json=<key JSON> " +
      "(neither: Application Default Credentials), -Dgcs.project.id=<project>, -Dgcs.host=<endpoint>"

  private val BucketArg          = "gcs.bucket"
  private val ProjectIdArg       = "gcs.project.id"
  private val HostArg            = "gcs.host"
  private val CredentialsFileArg = "gcs.credentials.file"
  private val CredentialsJsonArg = "gcs.credentials.json"

  final case class Target(
    bucket:          String,
    projectId:       Option[String],
    host:            Option[String],
    authMode:        AuthMode,
    authDescription: String,
  ) {
    // The auth mode may hold a credential; never render it.
    override def toString: String = s"Target($bucket, $projectId, $host, $authDescription)"
  }

  /**
   * The target from the config map, each setting falling back to its env var: `gcs.bucket` to
   * `CONDITIONAL_DELETE_IT_GCS_BUCKET`, and so on. `Right(None)` when no bucket is set; `Left`
   * when the settings are given but unusable. The credentials come from the config map when it
   * names any, otherwise from the env vars. No message carries a credential.
   */
  def resolveTarget(configMap: ConfigMap): Either[String, Option[Target]] = {
    val fromArgs: String => Option[String] = arg(configMap, _)
    val fromEnv:  String => Option[String] = name => env(envName(name))
    def setting(name: String, extraEnv: String*): Option[String] =
      fromArgs(name).orElse(fromEnv(name)).orElse(extraEnv.view.flatMap(env).headOption)

    setting(BucketArg) match {
      case None =>
        val passed = configMap.keys.filter(_.startsWith("gcs.")).toSeq.sorted
        if (passed.isEmpty) Right(None)
        else Left(s"${passed.mkString(", ")} given without $BucketArg. $Usage")
      case Some(bucket) =>
        val auth =
          if (fromArgs(CredentialsFileArg).isDefined || fromArgs(CredentialsJsonArg).isDefined) authMode(fromArgs)
          else authMode(fromEnv)
        auth.map {
          case (mode, description) =>
            Some(Target(bucket, setting(ProjectIdArg, "GOOGLE_CLOUD_PROJECT"), setting(HostArg), mode, description))
        }
    }
  }

  private def authMode(source: String => Option[String]): Either[String, (AuthMode, String)] =
    (source(CredentialsFileArg), source(CredentialsJsonArg)) match {
      case (Some(_), Some(_)) =>
        Left(s"set only one of $CredentialsFileArg and $CredentialsJsonArg")
      case (Some(path), None) =>
        if (Files.isRegularFile(Paths.get(path)) && Files.isReadable(Paths.get(path)))
          Right(new FileAuthMode(path) -> s"service-account key file $path")
        else Left(s"$CredentialsFileArg: credentials file not found or not readable: $path")
      case (None, Some(json)) =>
        Right(new CredentialsAuthMode(new Password(json)) -> s"inline service-account JSON ($CredentialsJsonArg)")
      case (None, None) =>
        Right(new DefaultAuthMode() -> "Application Default Credentials")
    }

  /**
   * Runs the connector's client creator. With a key file or inline JSON, a failure reports only
   * the exception types: a credentials parser may quote the key material it failed on.
   */
  private def buildClient[A](authDescription: String, showMessages: Boolean)(make: => Either[Throwable, A]): A =
    make.fold(
      e => {
        val causes = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(10).map { c =>
          if (showMessages) s"${c.getClass.getName}: ${c.getMessage}" else c.getClass.getName
        }.mkString(" caused by ")
        val note = if (showMessages) "" else " (messages omitted, they may quote the credentials)"
        throw new IllegalStateException(s"could not build the GCS client with $authDescription: $causes$note")
      },
      identity,
    )

  private def envName(arg: String): String = "CONDITIONAL_DELETE_IT_" + arg.toUpperCase.replace('.', '_')

  private def arg(configMap: ConfigMap, name: String): Option[String] =
    configMap.get(name).map(_.toString.trim).filter(_.nonEmpty)

  private def env(name: String): Option[String] = sys.env.get(name).map(_.trim).filter(_.nonEmpty)
}
